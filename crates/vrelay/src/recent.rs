// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The memory of the ephemeral events (kinds 20000–29999): each one that
//! came is kept `PRESENCE_EPHEMERAL_SECS` from when it came (or until its
//! `expiration`, if sooner), so a question within that time gets it, as
//! strfry kept them for `ephemeralEventsLifetimeSeconds` (the recorded
//! reference: a REQ after the EVENT finds it). Never stored, never queued.
//!
//! An event is filed under each of its live keys (author, id, indexed
//! tags), in the shard of that key; a question looks under the keys its
//! filter listens on ([`Filter::listen`]), and a filter of no key (a
//! peer's) walks everything. Every shard holds its part of
//! `PRESENCE_MAX_ENTRIES` entries; a full shard lets go of its oldest.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, MutexGuard};

use vrelay_config::Presence as Section;
use vrelay_proto::{Class, Event, Filter, Listen, LiveKey};

struct Entry {
    until: u64,
    key: LiveKey,
    event: Arc<Event>,
}

#[derive(Default)]
struct Shard {
    /// Every entry by the time it came, so by the time it dies.
    order: VecDeque<Entry>,
    by_key: HashMap<LiveKey, VecDeque<(u64, Arc<Event>)>>,
}

impl Shard {
    fn pop(&mut self) {
        let Some(e) = self.order.pop_front() else { return };
        if let Some(list) = self.by_key.get_mut(&e.key) {
            list.pop_front();
            if list.is_empty() {
                self.by_key.remove(&e.key);
            }
        }
    }

    fn sweep(&mut self, now: u64) {
        while self.order.front().is_some_and(|e| e.until <= now) {
            self.pop();
        }
    }
}

/// The memory. `Send + Sync`: share it as `Arc<Recent>`.
pub struct Recent {
    shard_of: RandomState,
    shards: Box<[Mutex<Shard>]>,
    life_secs: u64,
    bound: usize,
    /// `LIMITS_MAX_INDEXED_TAGS`: the served tags an event is filed under.
    max_indexed: usize,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// The keys an ephemeral event is filed under: its author, its id and its
/// first `most` served tags (`vrelay_config::served::tags`), each once (a
/// review: every one-letter tag, uncapped: one kind 20009 with 2 000 `t`
/// tags pushed out the typing of everyone else at `PRESENCE_MAX_ENTRIES`).
fn keys_of(e: &Event, most: usize) -> Vec<LiveKey> {
    let mut keys = vec![LiveKey::Author(*e.pubkey()), LiveKey::Id(*e.id())];
    for (name, value) in vrelay_config::served::tags(e.indexed_tags(), most) {
        keys.push(match name {
            b'p' => match vrelay_proto::PubKey::from_hex(value) {
                Some(k) => LiveKey::P(k),
                None => continue,
            },
            b'h' => LiveKey::H(value.into()),
            _ => LiveKey::Tag(name, value.into()),
        });
    }
    keys
}

impl Recent {
    /// The memory of `cfg`, filing an event under at most `max_indexed`
    /// of its served tags, as the index and the store do.
    pub fn new(cfg: &Section, max_indexed: usize) -> Recent {
        let shards = cfg.shards.max(1);
        Recent {
            shard_of: RandomState::new(),
            shards: (0..shards).map(|_| Mutex::new(Shard::default())).collect(),
            life_secs: cfg.ephemeral_secs.as_secs(),
            bound: (cfg.max_entries / shards).max(1),
            max_indexed: max_indexed.max(1),
        }
    }

    fn shard(&self, k: &LiveKey) -> &Mutex<Shard> {
        &self.shards[(self.shard_of.hash_one(k) % self.shards.len() as u64) as usize]
    }

    /// Keeps an ephemeral event that came at `now`; anything else, or with
    /// a lifetime of 0, is not kept.
    pub fn put(&self, event: Arc<Event>, now: u64) {
        if self.life_secs == 0 || event.class() != Class::Ephemeral {
            return;
        }
        let lived = now.saturating_add(self.life_secs);
        let until = event.expiration().map_or(lived, |x| x.min(lived));
        if until <= now {
            return;
        }
        for key in keys_of(&event, self.max_indexed) {
            let mut s = lock(self.shard(&key));
            s.sweep(now);
            while s.order.len() >= self.bound {
                s.pop();
            }
            s.by_key.entry(key.clone()).or_default().push_back((until, event.clone()));
            s.order.push_back(Entry { until, key, event: event.clone() });
        }
    }

    /// The events kept that `f` matches and that are alive at `now`,
    /// newest first (at a tie the lower id), at most `cap`.
    pub fn query(&self, f: &Filter, now: u64, cap: usize) -> Vec<Arc<Event>> {
        if cap == 0 || f.never() || !f.can_give_ephemeral() {
            return Vec::new();
        }
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        let mut take = |until: u64, e: &Arc<Event>| {
            if until > now && f.matches(e) && seen.insert(*e.id()) {
                out.push(e.clone());
            }
        };
        match f.listen() {
            Listen::Keys(keys) => {
                for k in keys {
                    let s = lock(self.shard(&k));
                    if let Some(list) = s.by_key.get(&k) {
                        for (until, e) in list {
                            take(*until, e);
                        }
                    }
                }
            }
            Listen::Everything => {
                for s in self.shards.iter() {
                    for e in &lock(s).order {
                        take(e.until, &e.event);
                    }
                }
            }
        }
        newest_first(&mut out);
        out.truncate(cap);
        out
    }

    /// Lets go of what is dead at `now`, in every shard.
    pub fn sweep(&self, now: u64) {
        for s in self.shards.iter() {
            lock(s).sweep(now);
        }
    }

    /// Entries held: an event once for each of its keys.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| lock(s).order.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// `created_at` descending, at a tie the lower id first (NIP-01).
pub fn newest_first(v: &mut [Arc<Event>]) {
    v.sort_unstable_by(|a, b| b.created_at().cmp(&a.created_at()).then_with(|| a.id().cmp(b.id())));
}

/// What a filter can give of the kinds kept in memory.
pub trait MemoryKinds {
    /// It names no kinds, or an ephemeral one.
    fn can_give_ephemeral(&self) -> bool;
}

impl MemoryKinds for Filter {
    fn can_give_ephemeral(&self) -> bool {
        self.kinds().is_none_or(|ks| ks.iter().any(|k| Class::of(*k) == Class::Ephemeral))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use vrelay_proto::FilterLimits;

    fn cfg(max_entries: usize, secs: u64) -> Section {
        Section {
            kinds: vec![30315],
            lifetime_secs: Duration::from_secs(300),
            max_entries,
            ephemeral_secs: Duration::from_secs(secs),
            shards: 4,
            ..vrelay_config::Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap().presence
        }
    }

    fn ev(n: u8, kind: u16, created_at: u64, p: &str) -> Arc<Event> {
        let json = format!(
            r#"{{"id":"{}","pubkey":"{}","created_at":{created_at},"kind":{kind},"tags":[["p","{p}"]],"content":"","sig":"{}"}}"#,
            format!("{n:02x}").repeat(32),
            "11".repeat(32),
            "00".repeat(64)
        );
        Arc::new(Event::parse(&json).unwrap())
    }

    fn filter(text: &str) -> Filter {
        Filter::parse(text, &FilterLimits { max_tag_names: 3 }).unwrap()
    }

    #[test]
    fn kept_for_the_lifetime_from_when_it_came() {
        let r = Recent::new(&cfg(1000, 300), 64);
        let p = "22".repeat(32);
        r.put(ev(1, 21059, 100, &p), 1000);
        r.put(ev(2, 21059, 200, &p), 1100);
        r.put(ev(3, 1059, 200, &p), 1100);
        let f = filter(&format!(r##"{{"kinds":[21059],"#p":["{p}"]}}"##));
        let got: Vec<u16> = r.query(&f, 1200, 10).iter().map(|e| e.kind()).collect();
        assert_eq!(got, [21059, 21059], "a regular one is not kept");
        assert_eq!(r.query(&f, 1200, 10)[0].created_at(), 200, "newest first");
        assert_eq!(r.query(&f, 1350, 10).len(), 1, "the first died at 1300");
        assert_eq!(r.query(&f, 1200, 1).len(), 1);
        assert!(r.query(&filter(r#"{"kinds":[1]}"#), 1200, 10).is_empty());
        assert_eq!(r.query(&filter(r#"{"kinds":[21059]}"#), 1200, 10).len(), 2, "a peer's walk");
        r.sweep(2000);
        assert!(r.is_empty());
    }

    /// A review: an ephemeral event was filed under every one-letter tag of
    /// it: one beat with 2 000 `h` tags pushed out the beats of everyone
    /// else at the bound. It is filed under `LIMITS_MAX_INDEXED_TAGS` of them.
    #[test]
    fn an_event_of_many_tags_takes_its_share_of_the_memory() {
        let mut c = cfg(200, 300);
        c.shards = 1;
        let r = Recent::new(&c, 64);
        let p = "22".repeat(32);
        r.put(ev(1, 20009, 100, &p), 1000);
        let tags: Vec<String> = (0..2000).map(|i| format!(r#"["h","g{i}"]"#)).collect();
        let json = format!(
            r#"{{"id":"{}","pubkey":"{}","created_at":100,"kind":20009,"tags":[{}],"content":"","sig":"{}"}}"#,
            "77".repeat(32),
            "33".repeat(32),
            tags.join(","),
            "00".repeat(64)
        );
        r.put(Arc::new(Event::parse(&json).unwrap()), 1000);
        let f = filter(&format!(r##"{{"kinds":[20009],"#p":["{p}"]}}"##));
        assert_eq!(r.query(&f, 1000, 10).len(), 1, "the other beat stays");
        assert!(r.len() <= 3 + 2 + 64, "the other under 3 keys, the flood under its author, its id and 64 tags: {}", r.len());
    }

    #[test]
    fn bounded_and_off_at_zero() {
        let r = Recent::new(&cfg(4, 300), 64);
        let p = "22".repeat(32);
        for i in 0..10 {
            r.put(ev(i, 20009, 100, &p), 1000);
        }
        assert!(r.len() <= 3 * 4, "each shard keeps its part");
        let off = Recent::new(&cfg(4, 0), 64);
        off.put(ev(1, 20009, 100, &p), 1000);
        assert!(off.is_empty());
    }
}
