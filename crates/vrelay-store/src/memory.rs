// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A store in memory for the tests of the other crates: the semantics of
//! the Cassandra store (the contract suite runs against both), in the
//! plainest code. Built only with the feature `memory`, which a crate names
//! in its dev-dependencies, so the program never holds it.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use vrelay_proto::{kind, replaces, Event, EventId, Filter, PubKey};

use crate::plan::{self, Plan};
use crate::stamp::{end_of_second, write_time};
use crate::{DayRow, Doomed, Keep, Put, Queued, Scan, Store, StoreError};

/// One kept event and when it goes (its `Keep`).
struct Held {
    event: Event,
    gone_at: Option<Instant>,
    /// The write time of its rows, microseconds: the time the queue took it,
    /// as Cassandra writes them; a version of an address at its stamp.
    written_us: i64,
}

impl Held {
    fn live(&self) -> bool {
        self.gone_at.is_none_or(|t| Instant::now() < t)
    }
}

/// The clock of this process, microseconds since the epoch.
fn now_us() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX)).unwrap_or(0)
}

type AddressKey = (PubKey, u16, String);

#[derive(Default)]
struct State {
    events: HashMap<EventId, Held>,
    /// The version kept of each address.
    latest: HashMap<AddressKey, EventId>,
    /// Ids deleted by `e`: known, never stored again.
    deleted: HashSet<EventId>,
    /// Deleted addresses: no version whose write time ([`write_time`]) is
    /// this or less is taken.
    deleted_upto: HashMap<AddressKey, i64>,
}

/// A row of `stats_day`: `(node, epoch, day)`.
type DayKey = (String, u64, u64);
/// Its sketch, when it was written (unix ms), when it goes.
type DayValue = (Vec<u8>, i64, Instant);

/// The statistics kept, with when each goes.
#[derive(Default)]
struct StatsState {
    days: HashMap<DayKey, DayValue>,
    /// A key → its time and when it goes; the larger time wins, as
    /// `USING TIMESTAMP` makes Cassandra keep the newest.
    last_seen: HashMap<[u8; 32], (u64, Instant)>,
    /// Keys forgotten, and the second: a write of a time not after it is
    /// lost, as a tombstone of Cassandra wins over it.
    forgotten: HashMap<[u8; 32], u64>,
    /// Writes of either, from the start.
    writes: u64,
}

/// The store in memory.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
    stats: Mutex<StatsState>,
    /// `LIMITS_MAX_INDEXED_TAGS` (none: every served tag), as Cassandra
    /// indexes them: a tag past it does not find its event.
    max_indexed: Option<usize>,
}

impl MemoryStore {
    pub fn new() -> MemoryStore {
        MemoryStore::default()
    }

    /// With the limits of the settings that shape what is found
    /// (`LIMITS_MAX_INDEXED_TAGS`).
    pub fn with_config(c: &vrelay_config::Config) -> MemoryStore {
        MemoryStore { max_indexed: Some(c.limits.max_indexed_tags.max(1)), ..MemoryStore::default() }
    }

    fn stats_lock(&self) -> std::sync::MutexGuard<'_, StatsState> {
        self.stats.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The writes of statistics so far, rows of days and of last seen
    /// alike (for the tests: the endpoint off writes none).
    pub fn stats_writes(&self) -> u64 {
        self.stats_lock().writes
    }

    /// The rows of days and of last seen kept now.
    pub fn stats_rows(&self) -> (usize, usize) {
        let s = self.stats_lock();
        (s.days.len(), s.last_seen.len())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn walk(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        self.walk_written(filter, cap, now, i64::MIN)
    }

    fn walk_written(&self, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        self.walk_page(filter, cap, now, since_us, None, usize::MAX).map(|(events, _)| events)
    }

    /// The walk, after `after`, at most `cap` events and `bytes` of their
    /// text (one at least): only the events of the page are copied, as
    /// Cassandra holds only a page. Whether it was cut.
    fn walk_page(&self, filter: &Filter, cap: usize, now: u64, since_us: i64, after: Option<crate::After>, bytes: usize) -> Result<(Vec<Event>, bool), StoreError> {
        let plan = Plan::of(filter)?;
        if plan == Plan::Nothing {
            return Ok((Vec::new(), false));
        }
        let authors_only = matches!(plan, Plan::Authors { .. });
        let most = self.max_indexed.unwrap_or(usize::MAX);
        // By a tag: only an event indexed under one of its values.
        let indexed = |e: &Event| match &plan {
            Plan::Tag { name, values, .. } => {
                vrelay_config::served::tags(e.indexed_tags(), most).iter().any(|(n, v)| n == name && values.iter().any(|x| x.as_ref() == *v))
            }
            _ => true,
        };
        let state = self.lock();
        let mut found: Vec<&Event> = state
            .events
            .values()
            .filter(|h| h.live() && h.written_us >= since_us && !h.event.expired_at(now) && filter.matches(&h.event))
            .filter(|h| !authors_only || !plan::NOT_BY_AUTHOR.contains(&h.event.kind()))
            .filter(|h| indexed(&h.event))
            .filter(|h| after.is_none_or(|a| a.before(h.event.created_at(), h.event.id())))
            .map(|h| &h.event)
            .collect();
        found.sort_by(|a, b| plan::order((a.created_at(), a.id()), (b.created_at(), b.id())));
        let need = plan::need(filter, cap);
        let mut out = Vec::new();
        let mut held = 0usize;
        for e in found.iter().take(need) {
            if !out.is_empty() && held.saturating_add(e.json().len()) > bytes {
                return Ok((out, true));
            }
            held += e.json().len();
            out.push((*e).clone());
        }
        Ok((out, found.len() > need))
    }

    fn address_key(e: &Event) -> Option<AddressKey> {
        e.address().map(|a| (*a.pubkey, a.kind, a.d.to_string()))
    }

    fn remove(state: &mut State, id: &EventId) {
        if let Some(h) = state.events.remove(id) {
            if let Some(key) = Self::address_key(&h.event) {
                if state.latest.get(&key) == Some(id) {
                    state.latest.remove(&key);
                }
            }
        }
    }

    /// No version of `key` up to the write time `upto` is taken any more.
    fn close(state: &mut State, key: AddressKey, upto: i64) {
        let t = state.deleted_upto.entry(key).or_insert(i64::MIN);
        *t = (*t).max(upto);
    }
}

impl MemoryStore {
    /// A put; `look` whether a regular event is there first. A deleted one
    /// is never kept again: unlooked, it is `Stored` and stays deleted, as
    /// a copy queued before its deletion is in Cassandra.
    fn put_with(&self, event: &Event, keep: Keep, look: bool, at_us: i64) -> Put {
        let mut state = self.lock();
        let written_us = match Self::address_key(event) {
            Some(_) => write_time(event.created_at(), event.id()),
            None => at_us,
        };
        let id = *event.id();
        let regular = Self::address_key(event).is_none();
        if regular && !look {
            if !state.deleted.contains(&id) {
                let gone_at = keep.secs.map(|s| Instant::now() + Duration::from_secs(s));
                state.events.insert(id, Held { event: event.clone(), gone_at, written_us });
            }
            return Put::Stored;
        }
        if state.deleted.contains(&id) {
            return Put::Deleted;
        }
        if state.events.get(&id).is_some_and(Held::live) {
            return Put::Duplicate;
        }
        if let Some(key) = Self::address_key(event) {
            if state.deleted_upto.get(&key).is_some_and(|t| write_time(event.created_at(), &id) <= *t) {
                return Put::Deleted;
            }
            if let Some(old) = state.latest.get(&key).copied() {
                match state.events.get(&old) {
                    // An expired one still refuses what is older than it,
                    // as the mark Cassandra keeps of it does (lib.rs).
                    Some(h) if !replaces(event, &h.event) => return Put::Older,
                    _ => Self::remove(&mut state, &old),
                }
            }
            state.latest.insert(key, id);
        }
        let gone_at = keep.secs.map(|s| Instant::now() + Duration::from_secs(s));
        state.events.insert(id, Held { event: event.clone(), gone_at, written_us });
        Put::Stored
    }

    /// The live events `by` names by `e` and may delete.
    fn named(state: &State, by: &Event) -> Vec<EventId> {
        if by.kind() != kind::DELETION {
            return Vec::new();
        }
        let mut out = Vec::new();
        for v in by.values("e") {
            let Some(id) = EventId::from_hex(v) else { continue };
            if out.contains(&id) {
                continue;
            }
            let Some(h) = state.events.get(&id).filter(|h| h.live()) else { continue };
            if h.event.pubkey() != by.pubkey() || h.event.kind() == kind::DELETION {
                continue;
            }
            out.push(id);
        }
        out
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn put(&self, event: &Event, keep: Keep) -> Result<Put, StoreError> {
        Ok(self.put_with(event, keep, true, now_us()))
    }

    async fn put_queued(&self, event: &Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        Ok(self.put_with(event, keep, !q.first, q.at_us))
    }

    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError> {
        let state = self.lock();
        let now = Instant::now();
        Ok(Self::named(&state, by)
            .into_iter()
            .filter_map(|id| state.events.get(&id).map(|h| (id, h)))
            .filter(|(_, h)| h.event.class() == vrelay_proto::Class::Regular)
            .map(|(id, h)| Doomed { id, keep: Keep { secs: h.gone_at.map(|t| t.saturating_duration_since(now).as_secs().max(1)) } })
            .collect())
    }

    async fn delete(&self, by: &Event) -> Result<u32, StoreError> {
        if by.kind() != kind::DELETION {
            return Ok(0);
        }
        let mut state = self.lock();
        let mut removed = 0;
        for id in Self::named(&state, by) {
            let Some(h) = state.events.get(&id) else { continue };
            // The current version of an address deleted by its id: the older
            // ones stay out too, as the tombstone of Cassandra keeps them.
            let upto = write_time(h.event.created_at(), &id);
            if let Some(key) = Self::address_key(&h.event).filter(|k| state.latest.get(k) == Some(&id)) {
                Self::close(&mut state, key, upto);
            }
            Self::remove(&mut state, &id);
            state.deleted.insert(id);
            removed += 1;
        }
        for v in by.values("a") {
            let Some((k, pubkey, d)) = crate::cassandra::a_tag(v) else { continue };
            if pubkey != *by.pubkey() || !vrelay_proto::Class::of(k).is_replaced() {
                continue;
            }
            let key = (pubkey, k, d.to_string());
            if let Some(id) = state.latest.get(&key).copied() {
                let hit = state.events.get(&id).is_some_and(|h| h.live() && h.event.created_at() <= by.created_at());
                if hit {
                    Self::remove(&mut state, &id);
                    removed += 1;
                }
            }
            Self::close(&mut state, key, end_of_second(by.created_at()));
        }
        Ok(removed)
    }

    async fn query(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        self.walk(filter, cap, now)
    }

    async fn query_arrived(&self, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        self.walk_written(filter, cap, now, since_us)
    }

    /// One datacenter, every name: the store itself.
    async fn query_in(&self, _dc: &str, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        self.walk(filter, cap, now)
    }

    async fn query_arrived_in(&self, _dc: &str, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        self.walk_written(filter, cap, now, since_us)
    }

    async fn page(&self, filter: &Filter, now: u64, ask: &crate::PageAsk) -> Result<crate::Page, StoreError> {
        let mut f = filter.clone();
        f.set_limit(None);
        let since = ask.arrived_us.unwrap_or(i64::MIN);
        let (mut events, more) = self.walk_page(&f, ask.rows.max(1), now, since, ask.after, ask.bytes)?;
        // Each row against the budget of the question, as Cassandra's walk.
        for i in 0..events.len() {
            if !crate::budget::row(events[i].json().len())? {
                events.truncate(i + 1);
                return Ok(crate::Page { events, more: false });
            }
        }
        Ok(crate::Page { events, more })
    }

    async fn items(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        let items: Vec<(u64, EventId)> = self.walk(filter, cap, now)?.iter().map(|e| (e.created_at(), *e.id())).collect();
        // The rows of a sync are bounded as Cassandra's walk bounds them:
        // past them the sync fails, never a part of its items.
        for _ in &items {
            if !crate::budget::row(0)? {
                return Err(StoreError::Unsupported("a sync of more rows than STORE_MAX_SYNC_ROWS_SCANNED".into()));
            }
        }
        Ok(items)
    }

    /// By id; the cursor is the last id of the page before.
    async fn scan(&self, cursor: Option<Vec<u8>>, page: usize) -> Result<Scan, StoreError> {
        let after = match cursor {
            None => None,
            Some(c) => Some(EventId(<[u8; 32]>::try_from(c.as_slice()).map_err(|_| StoreError::Other("not a cursor of this store".into()))?)),
        };
        let state = self.lock();
        let mut ids: Vec<&EventId> = state.events.iter().filter(|(id, h)| h.live() && after.is_none_or(|a| **id > a)).map(|(id, _)| id).collect();
        ids.sort_unstable();
        let page = page.max(1);
        let more = ids.len() > page;
        ids.truncate(page);
        let events: Vec<Event> = ids.iter().filter_map(|id| state.events.get(id)).map(|h| h.event.clone()).collect();
        let next = if more { events.last().map(|e| e.id().as_bytes().to_vec()) } else { None };
        Ok(Scan { events, next })
    }

    async fn ready(&self) -> Result<(), StoreError> {
        Ok(())
    }

    async fn stats_day_put(&self, node: &str, epoch: u64, day: u64, sketch: &[u8], ttl_secs: u64) -> Result<(), StoreError> {
        let mut s = self.stats_lock();
        s.writes += 1;
        let at = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis())).unwrap_or(i64::MAX);
        s.days.insert((node.to_string(), epoch, day), (sketch.to_vec(), at, Instant::now() + Duration::from_secs(ttl_secs)));
        Ok(())
    }

    async fn stats_days(&self, node: &str, epoch: u64, from: u64, to: u64) -> Result<Vec<DayRow>, StoreError> {
        let s = self.stats_lock();
        let now = Instant::now();
        let mut out: Vec<DayRow> = s
            .days
            .iter()
            .filter(|((n, e, d), (_, _, gone))| n == node && *e == epoch && (from..=to).contains(d) && *gone > now)
            .map(|((_, _, d), (sketch, at, _))| DayRow { day: *d, sketch: sketch.clone(), updated_at_ms: *at })
            .collect();
        out.sort_by_key(|r| r.day);
        Ok(out)
    }

    async fn last_seen_put(&self, pubkey: &[u8; 32], seen_at: u64, ttl_secs: u64) -> Result<(), StoreError> {
        let mut s = self.stats_lock();
        s.writes += 1;
        let now = Instant::now();
        let gone = now + Duration::from_secs(ttl_secs);
        if s.forgotten.get(pubkey).is_some_and(|f| seen_at <= *f) {
            return Ok(());
        }
        match s.last_seen.get(pubkey) {
            Some((t, g)) if *g > now && *t > seen_at => {}
            _ => {
                s.last_seen.insert(*pubkey, (seen_at, gone));
            }
        }
        Ok(())
    }

    async fn last_seen_forget(&self, keys: &[[u8; 32]]) -> Result<(), StoreError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let mut s = self.stats_lock();
        s.writes += 1;
        for k in keys {
            s.last_seen.remove(k);
            s.forgotten.insert(*k, now);
        }
        Ok(())
    }

    async fn last_seen(&self, keys: &[[u8; 32]]) -> Result<Vec<([u8; 32], u64)>, StoreError> {
        let s = self.stats_lock();
        let now = Instant::now();
        Ok(keys.iter().filter_map(|k| s.last_seen.get(k).filter(|(_, g)| *g > now).map(|(t, _)| (*k, *t))).collect())
    }
}
