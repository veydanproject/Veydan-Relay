// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The presence memory (spec/design.md, section 1, step 2; spec/compat.md,
//! section 6): the last event of each address (key, kind, `d`) of the
//! addressable kinds of `PRESENCE_KINDS` (30315), held by every relay in
//! place of the store, so a late subscriber gets it as if it were stored.
//!
//! An event lives until its `expiration` or `created_at` +
//! `PRESENCE_LIFETIME_SECS`, whichever comes first; the ephemeral kinds of
//! the list are never kept (they are live only). `PRESENCE_MAX_ENTRIES`
//! bounds the memory: the entries are kept in shards by key, each holding
//! its part of the bound, and a shard that is full lets go of the entry
//! that dies first (at a tie the one put first): the oldest beat.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashMap};
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, MutexGuard};

use vrelay_proto::{replaces, Event, Filter, PubKey};

struct Entry {
    event: Arc<Event>,
    /// The first second it is no more given out.
    until: u64,
    seq: u64,
}

#[derive(Default)]
struct Shard {
    by_author: HashMap<PubKey, Vec<Entry>>,
    /// Every entry by the time it dies: what goes first.
    order: BTreeSet<(u64, u64, PubKey)>,
    seq: u64,
}

impl Shard {
    fn take(&mut self, at: (u64, u64, PubKey)) {
        self.order.remove(&at);
        let (_, seq, pk) = at;
        if let Some(list) = self.by_author.get_mut(&pk) {
            list.retain(|e| e.seq != seq);
            if list.is_empty() {
                self.by_author.remove(&pk);
            }
        }
    }

    /// Lets go of what is dead at `now`.
    fn sweep(&mut self, now: u64) {
        while let Some(first) = self.order.first().copied() {
            if first.0 > now {
                break;
            }
            self.take(first);
        }
    }

    /// Puts `event` (alive until `until`); false when an equal or newer
    /// one of its address is there, or the bound let go of it at once.
    fn put(&mut self, event: Arc<Event>, until: u64, bound: usize) -> bool {
        let pk = *event.pubkey();
        self.seq += 1;
        let seq = self.seq;
        let list = self.by_author.entry(pk).or_default();
        if let Some(old) = list.iter_mut().find(|x| x.event.kind() == event.kind() && x.event.d() == event.d()) {
            if !replaces(&event, &old.event) {
                return false;
            }
            let was = (old.until, old.seq, pk);
            *old = Entry { event, until, seq };
            self.order.remove(&was);
            self.order.insert((until, seq, pk));
            return true;
        }
        list.push(Entry { event, until, seq });
        self.order.insert((until, seq, pk));
        let mut kept = true;
        while self.order.len() > bound {
            let Some(first) = self.order.first().copied() else {
                break;
            };
            kept &= first.1 != seq;
            self.take(first);
        }
        kept
    }
}

/// The presence memory of a relay. `Send + Sync`: share it as
/// `Arc<Presence>`.
pub struct Presence {
    shard_of: RandomState,
    shards: Box<[Mutex<Shard>]>,
    /// The addressable kinds of `PRESENCE_KINDS`.
    kinds: Vec<u16>,
    lifetime_secs: u64,
    /// The part of `PRESENCE_MAX_ENTRIES` of one shard.
    bound: usize,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Presence {
    /// An empty memory by the section `presence` of the settings, in
    /// `shards` shards (at least 1). It holds at most `max_entries` (or
    /// one a shard, when there are more shards than that).
    pub fn new(cfg: &vrelay_config::Presence, shards: usize) -> Presence {
        let shards = shards.max(1);
        let kinds = cfg.addressable_kinds();
        Presence {
            shard_of: RandomState::new(),
            shards: (0..shards).map(|_| Mutex::new(Shard::default())).collect(),
            kinds,
            lifetime_secs: cfg.lifetime_secs.as_secs(),
            bound: (cfg.max_entries / shards).max(1),
        }
    }

    fn shard(&self, pk: &PubKey) -> &Mutex<Shard> {
        &self.shards[self.shard_index(pk)]
    }

    fn shard_index(&self, pk: &PubKey) -> usize {
        (self.shard_of.hash_one(pk) % self.shards.len() as u64) as usize
    }

    /// The kinds kept here.
    pub fn kinds(&self) -> &[u16] {
        &self.kinds
    }

    /// Whether events of `kind` are kept here.
    pub fn keeps(&self, kind: u16) -> bool {
        self.kinds.binary_search(&kind).is_ok()
    }

    /// The first second `e` is no more given out.
    pub fn until(&self, e: &Event) -> u64 {
        let lived = e.created_at().saturating_add(self.lifetime_secs);
        e.expiration().map_or(lived, |x| x.min(lived))
    }

    /// Keeps `event` as the last of its address. True when it is kept now:
    /// the first of its address, or newer than the one kept (`created_at`,
    /// at a tie the lower id: [`vrelay_proto::replaces`]). False for a kind
    /// not kept, an event dead at `now`, one not newer than the one kept,
    /// and one the bound let go of at once (it died first of all).
    pub fn put(&self, event: Arc<Event>, now: u64) -> bool {
        if !self.keeps(event.kind()) {
            return false;
        }
        let until = self.until(&event);
        if until <= now {
            return false;
        }
        let mut s = lock(self.shard(event.pubkey()));
        s.sweep(now);
        s.put(event, until, self.bound)
    }

    /// What a store would answer `f` with: the events kept that it
    /// matches and that are alive at `now`, newest first (at a tie the
    /// lower id), at most its `limit` and `cap` (`LIMITS_MAX_FILTER_LIMIT`).
    /// By `authors` a look at each; without them a walk of all (a peer's
    /// question: rare).
    pub fn query(&self, f: &Filter, now: u64, cap: usize) -> Vec<Arc<Event>> {
        let limit = f.limit().map_or(cap, |l| usize::try_from(l).unwrap_or(usize::MAX).min(cap));
        if limit == 0 || f.never() || f.kinds().is_some_and(|ks| !ks.iter().any(|k| self.keeps(*k))) {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut take = |list: &[Entry]| {
            for e in list {
                if e.until > now && f.matches(&e.event) {
                    out.push(e.event.clone());
                }
            }
        };
        match f.authors() {
            Some(authors) => {
                let mut by_shard: Vec<(usize, &PubKey)> = authors.iter().map(|a| (self.shard_index(a), a)).collect();
                by_shard.sort_unstable();
                for group in by_shard.chunk_by(|a, b| a.0 == b.0) {
                    let s = lock(&self.shards[group[0].0]);
                    for (_, a) in group {
                        if let Some(list) = s.by_author.get(*a) {
                            take(list);
                        }
                    }
                }
            }
            None => {
                for s in self.shards.iter() {
                    for list in lock(s).by_author.values() {
                        take(list);
                    }
                }
            }
        }
        out.sort_unstable_by(|a, b| b.created_at().cmp(&a.created_at()).then_with(|| a.id().cmp(b.id())));
        out.truncate(limit);
        out
    }

    /// Lets go of every entry dead at `now` (a put does it for its shard;
    /// a timer calls this so a quiet shard gives its memory back too).
    pub fn sweep(&self, now: u64) {
        for s in self.shards.iter() {
            lock(s).sweep(now);
        }
    }

    /// Entries held (alive or not yet swept).
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| lock(s).order.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
