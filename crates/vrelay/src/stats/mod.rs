// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The numbers of the users: who is signed in on this
//! process, the sketches of today, the last seen, and the endpoint that
//! tells them to the agent of the server (endpoint.rs).
//!
//! [`Users`] is there only with an endpoint (`STATS_LISTEN`) and the key of
//! the network (`STATS_KEY_FILE`): without them a connection costs a branch
//! and nothing about a user is kept or written.
//!
//! - A sign-in (an `AUTH` accepted: one key a connection, the policy
//!   refuses a second) puts its key in the map of the keys connected (a
//!   shard a key, behind its own lock) with the hashes of the key under
//!   the periods of today, and adds them to today's sketches. The HMACs
//!   are made outside of every lock; no store is written in line: a write
//!   of last seen goes to a queue.
//! - The last close of a key queues its exact time. The key stays in the
//!   map, offline, until its write is `STATS_LAST_SEEN_EVERY_SECS` old: a
//!   key that comes back within that is not written again at its sign-in.
//! - A sweep each `STATS_LAST_SEEN_SWEEP_SECS` queues the keys still
//!   connected whose last write is that old, as many as the rate allows
//!   till the next sweep (the others wait for it: `last_seen_deferred`),
//!   and forgets the offline ones written that long ago.
//! - One task writes the queue at `STATS_LAST_SEEN_WRITES_PER_SEC`; past
//!   `STATS_LAST_SEEN_QUEUE` the oldest is dropped (`last_seen_dropped`).
//! - The tick (every `STATS_FLUSH_SECS`, and at 00:00 UTC by the clock):
//!   the turn of the day when the clock passed midnight (the sketches of
//!   the day that ends wait for their last write, the new day's get every
//!   key connected), then the write of every sketch that changed. A sketch
//!   is read from the store and merged before its first write (what this
//!   node wrote before a restart is kept).

mod endpoint;
mod hist;

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Notify;
use tracing::warn;
use vrelay_config::Config;
use vrelay_policy::Bucket;
use vrelay_proto::stats::{day_of, epochs_of_day, KeyHasher, Sketch, DAY_SECS};
use vrelay_store::Store;

use crate::metrics::{add, add_n, Counters};
use crate::relay::Relay;

pub use endpoint::{refuse, NodeInfo, WriteEndpoint};
pub(crate) use endpoint::ServeEndpoint;
pub(crate) use hist::Window;

/// The clock of the statistics, unix seconds: the system's, or a test's.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The clock of the system.
pub fn system_clock() -> Clock {
    Arc::new(|| SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0))
}

/// The 32 bytes of the key of the network from its 64 hex.
pub fn key_bytes(hex: &str) -> Option<[u8; 32]> {
    let b = hex.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        *o = u8::from_str_radix(std::str::from_utf8(&b[2 * i..2 * i + 2]).ok()?, 16).ok()?;
    }
    Some(out)
}

/// What the counting takes of `STATS_*`.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    pub every_secs: u64,
    /// `STATS_LAST_SEEN_FIRST_SECS`.
    pub first_secs: u64,
    pub writes_per_sec: u32,
    pub seen_keep_secs: u64,
    pub day_keep_secs: u64,
    pub sweep: Duration,
    pub flush: Duration,
    pub queue: usize,
    /// `STATS_LAST_SEEN_NEW_PER_ADDR_PER_MIN`.
    pub new_per_addr: u32,
    /// The addresses whose rate of new keys is kept in a minute at most
    /// (`NET_MAX_CONNECTIONS`).
    pub addrs_most: usize,
    pub concurrency: usize,
    pub read_keys: usize,
    pub shards: usize,
    pub stop: Duration,
}

impl Settings {
    pub(crate) fn from_config(c: &Config) -> Settings {
        let s = &c.stats;
        Settings {
            every_secs: s.last_seen_every_secs.as_secs(),
            first_secs: s.last_seen_first_secs.as_secs(),
            writes_per_sec: s.last_seen_writes_per_sec.max(1),
            seen_keep_secs: s.last_seen_keep_days.as_secs(),
            day_keep_secs: s.day_keep_days.as_secs(),
            sweep: s.last_seen_sweep_secs,
            flush: s.flush_secs,
            queue: s.last_seen_queue.max(1),
            new_per_addr: s.last_seen_new_per_addr_per_min.max(1),
            addrs_most: c.net.max_connections.max(1),
            concurrency: s.last_seen_concurrency.max(1),
            read_keys: s.last_seen_read_keys.max(1),
            shards: s.shards.max(1),
            stop: s.stop_ms,
        }
    }
}

/// A key in the map.
#[derive(Clone, Copy, Debug)]
struct Entry {
    /// Its connections open here; 0: offline, kept until `written` is old.
    conns: u32,
    /// When its last seen was last queued (unix seconds); 0: never.
    written: u64,
    /// Never written by this process: its first write waits for one of its
    /// connections to ask or write something, or to live
    /// `STATS_LAST_SEEN_FIRST_SECS` (from this sign-in, unix seconds).
    waiting: Option<u64>,
    /// One of its connections asked or wrote something past its sign-in.
    active: bool,
    /// The address of its last sign-in (`NET_IP6_PREFIX_BITS`), whose rate
    /// of new keys its first write takes from.
    addr: IpAddr,
    /// The first period its hashes are of, and how many (1 or 2).
    epoch0: u64,
    n: u8,
    hashes: [u64; 2],
}

/// One shard of the map of the keys.
type Shard = Mutex<HashMap<[u8; 32], Entry>>;

/// The hashers of the periods of one day.
struct Hashers {
    /// A turn of the day makes the next.
    gen: u64,
    day: u64,
    list: Vec<KeyHasher>,
}

impl Hashers {
    fn of(key: &[u8; 32], gen: u64, day: u64) -> Hashers {
        Hashers { gen, day, list: epochs_of_day(day).into_iter().map(|e| KeyHasher::new(key, e)).collect() }
    }

    /// The hashes of `pk` under these periods.
    fn hash(&self, pk: &[u8; 32]) -> (u64, u8, [u64; 2]) {
        let mut h = [0u64; 2];
        for (slot, hasher) in h.iter_mut().zip(&self.list) {
            *slot = hasher.hash(pk);
        }
        (self.list.first().map_or(0, KeyHasher::epoch), self.list.len() as u8, h)
    }

    fn matches(&self, e: &Entry) -> bool {
        self.list.first().map(KeyHasher::epoch) == Some(e.epoch0) && usize::from(e.n) == self.list.len()
    }
}

/// One sketch of a day under one period.
#[derive(Clone, Debug)]
pub(crate) struct DaySketch {
    pub day: u64,
    pub epoch: u64,
    pub sketch: Sketch,
    /// Changed since its last write.
    dirty: bool,
    /// What the store had of it is merged in (or there was none).
    loaded: bool,
}

/// The sketches of today, and of the day that ended until their last
/// write is done.
struct Days {
    gen: u64,
    today: Vec<DaySketch>,
    ending: Vec<DaySketch>,
}

/// Who is signed in, today's sketches and the queue of last seen.
pub struct Users {
    key: [u8; 32],
    node: String,
    clock: Clock,
    s: Settings,
    shards: Box<[Shard]>,
    hashers: RwLock<Arc<Hashers>>,
    days: Mutex<Days>,
    /// The writes waiting, each with whether its key is new (never written
    /// here before): past the bound a new one goes first.
    queue: Mutex<SeenQueue>,
    /// The first writes of keys new to this process, by address
    /// (`STATS_LAST_SEEN_NEW_PER_ADDR_PER_MIN`).
    new_by_addr: Mutex<HashMap<IpAddr, Bucket>>,
    queued: Notify,
    /// Writes of last seen running now.
    writing: AtomicU64,
    /// Told after each round of writes of last seen.
    drained: Notify,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Users {
    pub(crate) fn new(key: [u8; 32], node: String, clock: Clock, s: Settings) -> Users {
        let day = day_of(clock());
        let hashers = Hashers::of(&key, 0, day);
        let today = hashers.list.iter().map(|h| DaySketch { day, epoch: h.epoch(), sketch: Sketch::new(), dirty: false, loaded: false }).collect();
        Users {
            shards: (0..s.shards).map(|_| Mutex::new(HashMap::new())).collect(),
            hashers: RwLock::new(Arc::new(hashers)),
            days: Mutex::new(Days { gen: 0, today, ending: Vec::new() }),
            queue: Mutex::new(SeenQueue::default()),
            new_by_addr: Mutex::new(HashMap::new()),
            queued: Notify::new(),
            writing: AtomicU64::new(0),
            drained: Notify::new(),
            key,
            node,
            clock,
            s,
        }
    }

    pub(crate) fn now(&self) -> u64 {
        (self.clock)()
    }

    pub(crate) fn node(&self) -> &str {
        &self.node
    }

    pub(crate) fn settings(&self) -> &Settings {
        &self.s
    }

    fn shard(&self, pk: &[u8; 32]) -> MutexGuard<'_, HashMap<[u8; 32], Entry>> {
        // The key is a hash already: its last bytes spread it.
        let n = u64::from_le_bytes([pk[24], pk[25], pk[26], pk[27], pk[28], pk[29], pk[30], pk[31]]);
        lock(&self.shards[(n % self.shards.len() as u64) as usize])
    }

    fn hashers(&self) -> Arc<Hashers> {
        self.hashers.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// A connection signed in with `pk` (an `AUTH` accepted), from `addr`
    /// (the address of the limits, `NET_IP6_PREFIX_BITS`).
    pub(crate) fn signed_in(&self, pk: &[u8; 32], addr: IpAddr, c: &Counters) {
        let now = self.now();
        let hs = self.hashers();
        let (epoch0, n, hashes) = hs.hash(pk);
        let due = {
            let mut m = self.shard(pk);
            let e = m.entry(*pk).or_insert(Entry { conns: 0, written: 0, waiting: None, active: false, addr, epoch0, n, hashes });
            e.conns = e.conns.saturating_add(1);
            e.addr = addr;
            (e.epoch0, e.n, e.hashes) = (epoch0, n, hashes);
            if e.written == 0 && self.s.first_secs > 0 {
                // A sign-in that does nothing else, or not for long, adds no
                // row (a security review: throwaway keys at the rate of the
                // writes; a second: 43 M rows a day of keys that asked once).
                e.waiting.get_or_insert(now);
                false
            } else if e.written == 0 {
                e.written = now;
                true
            } else {
                let due = e.conns == 1 && e.written.saturating_add(self.s.every_secs) <= now;
                if due {
                    e.written = now;
                }
                due
            }
        };
        if due {
            self.push(pk, now, false, c);
        }
        let mut d = lock(&self.days);
        // A turn of the day came between: the hashes of its periods.
        let hashes = if d.gen == hs.gen { hashes } else { self.hashers().hash(pk).2 };
        for (s, h) in d.today.iter_mut().zip(hashes) {
            if s.sketch.insert_hash(h) {
                s.dirty = true;
            }
        }
    }

    /// Whether a key never written here, waiting since `since`, is due its
    /// first write now: one of its connections has lived
    /// `STATS_LAST_SEEN_FIRST_SECS` and asked or wrote something, and its
    /// address has a first write left this minute.
    fn first_due(&self, e: &Entry, since: u64, now: u64) -> bool {
        if !e.active || since.saturating_add(self.s.first_secs) > now {
            return false;
        }
        let mut by = lock(&self.new_by_addr);
        if by.len() >= self.s.addrs_most && !by.contains_key(&e.addr) {
            // A flood of addresses: the table of the minute starts again.
            by.clear();
        }
        let at = std::time::Instant::now();
        let per_min = u64::from(self.s.new_per_addr);
        let b = by.entry(e.addr).or_insert_with(|| Bucket::with_burst(per_min, per_min));
        b.take(at)
    }

    /// A connection signed in with `pk` asked or wrote something past its
    /// sign-in: a key never written here is written now if it has lived
    /// long enough (else at its close or by the sweep).
    pub(crate) fn active(&self, pk: &[u8; 32], c: &Counters) {
        let now = self.now();
        let first = {
            let mut m = self.shard(pk);
            match m.get_mut(pk) {
                Some(e) => {
                    e.active = true;
                    match e.waiting {
                        Some(since) if self.first_due(e, since, now) => {
                            e.waiting = None;
                            e.written = now;
                            true
                        }
                        _ => false,
                    }
                }
                None => false,
            }
        };
        if first {
            self.push(pk, now, true, c);
        }
    }

    /// `keys` forgotten (`/stats/v1/forget`): out of the queue, and out of
    /// the map unless connected now (a key online is written again by the
    /// sweep: it is online).
    pub(crate) fn forget(&self, keys: &[[u8; 32]], c: &Counters) {
        for pk in keys {
            let mut m = self.shard(pk);
            match m.get_mut(pk) {
                Some(e) if e.conns > 0 => {
                    e.written = self.now();
                    e.waiting = None;
                }
                _ => {
                    m.remove(pk);
                }
            }
        }
        lock(&self.queue).forget(keys);
        add_n(&c.last_seen_forgotten, keys.len() as u64);
    }

    /// A connection signed in with `pk` closed.
    pub(crate) fn closed(&self, pk: &[u8; 32], c: &Counters) {
        let now = self.now();
        let last = {
            let mut m = self.shard(pk);
            let (last, forget) = match m.get_mut(pk) {
                Some(e) if e.conns > 0 => {
                    e.conns -= 1;
                    match (e.conns, e.waiting) {
                        // Never written: only when it lived long enough and
                        // did something, within its address's rate.
                        (0, Some(since)) if self.first_due(e, since, now) => {
                            e.waiting = None;
                            e.written = now;
                            (Some(true), false)
                        }
                        (0, Some(_)) => (None, true),
                        (0, None) => {
                            e.written = now;
                            (Some(false), false)
                        }
                        _ => (None, false),
                    }
                }
                _ => (None, false),
            };
            if forget {
                m.remove(pk);
                add(&c.last_seen_skipped);
            }
            last
        };
        if let Some(new) = last {
            self.push(pk, now, new, c);
        }
    }

    /// A write of last seen to the queue (`new`: of a key never written
    /// here): once a key (a key queued already keeps its place, its time
    /// the later); past its bound the oldest write of a new key goes first,
    /// or, with none queued, a new one is not queued: the keys seen before
    /// keep their place against a flood of keys signed in once. Each in
    /// constant time (a security review: a removal from the middle of a
    /// queue of 100 000 under its lock).
    fn push(&self, pk: &[u8; 32], at: u64, new: bool, c: &Counters) {
        let dropped = lock(&self.queue).push(*pk, at, new, self.s.queue);
        add_n(&c.last_seen_dropped, dropped);
        self.queued.notify_one();
    }

    /// Writes of last seen waiting.
    pub(crate) fn queue_len(&self) -> usize {
        lock(&self.queue).len()
    }

    /// The connections signed in here, and the distinct keys of them.
    pub(crate) fn counts(&self) -> (u64, u64) {
        let (mut conns, mut keys) = (0u64, 0u64);
        for s in self.shards.iter() {
            for e in lock(s).values().filter(|e| e.conns > 0) {
                conns += u64::from(e.conns);
                keys += 1;
            }
        }
        (conns, keys)
    }

    /// The sketch of the keys connected now under the period `epoch`.
    pub(crate) fn online_sketch(&self, epoch: u64) -> Sketch {
        let mut out = Sketch::new();
        let mut other: Option<KeyHasher> = None;
        for s in self.shards.iter() {
            for (pk, e) in lock(s).iter().filter(|(_, e)| e.conns > 0) {
                let h = if e.epoch0 == epoch {
                    e.hashes[0]
                } else if e.n == 2 && e.epoch0 + 1 == epoch {
                    e.hashes[1]
                } else {
                    other.get_or_insert_with(|| KeyHasher::new(&self.key, epoch)).hash(pk)
                };
                out.insert_hash(h);
            }
        }
        out
    }

    /// Of `pk` here: whether it is connected, and when its last seen was
    /// last queued (0: never, or forgotten).
    pub(crate) fn here(&self, pk: &[u8; 32]) -> (bool, u64) {
        self.shard(pk).get(pk).map_or((false, 0), |e| (e.conns > 0, e.written))
    }

    /// The sketches this process holds of `day` under `epoch`: today's, or
    /// a day that ended whose last write is not done; with whether it is
    /// today's.
    pub(crate) fn held(&self, day: u64, epoch: u64) -> Option<DaySketch> {
        let d = lock(&self.days);
        d.today.iter().chain(&d.ending).find(|s| s.day == day && s.epoch == epoch).cloned()
    }

    /// The day the sketches in memory are of.
    pub(crate) fn day(&self) -> u64 {
        self.hashers().day
    }

    /// The keys connected and their hashes under the periods of `hs`, a
    /// shard at a time; the hashes of a key made anew when its periods are
    /// not those.
    fn turn(&self, day: u64) {
        let new = {
            let mut d = lock(&self.days);
            let old = self.hashers();
            if day <= old.day {
                return;
            }
            let ended = std::mem::take(&mut d.today);
            // An empty sketch never loaded has nothing to write.
            d.ending.extend(ended.into_iter().filter(|s| s.dirty || !s.sketch.is_empty()));
            let new = Arc::new(Hashers::of(&self.key, old.gen + 1, day));
            d.today = new.list.iter().map(|h| DaySketch { day, epoch: h.epoch(), sketch: Sketch::new(), dirty: true, loaded: true }).collect();
            d.gen = new.gen;
            *self.hashers.write().unwrap_or_else(|p| p.into_inner()) = new.clone();
            new
        };
        // Every key connected is active on the new day.
        for s in self.shards.iter() {
            let hashes: Vec<[u64; 2]> = {
                let mut m = lock(s);
                m.iter_mut()
                    .filter(|(_, e)| e.conns > 0)
                    .map(|(pk, e)| {
                        if !new.matches(e) {
                            (e.epoch0, e.n, e.hashes) = new.hash(pk);
                        }
                        e.hashes
                    })
                    .collect()
            };
            let mut d = lock(&self.days);
            if d.gen != new.gen {
                return;
            }
            for h in hashes {
                for (s, h) in d.today.iter_mut().zip(h) {
                    s.sketch.insert_hash(h);
                }
            }
        }
    }

    /// The turn of the day if the clock passed midnight, then the writes
    /// of the sketches that changed.
    pub(crate) async fn tick(self: &Arc<Self>, store: &dyn Store, c: &Counters) {
        let day = day_of(self.now());
        if day > self.day() {
            let me = self.clone();
            let _ = tokio::task::spawn_blocking(move || me.turn(day)).await;
        }
        self.flush(store, c).await;
    }

    /// Every sketch that changed, written whole; one not yet merged with
    /// what the store has of it is read first. A sketch of the day that
    /// ended goes once written.
    pub(crate) async fn flush(&self, store: &dyn Store, c: &Counters) {
        let unloaded: Vec<(u64, u64)> = {
            let d = lock(&self.days);
            d.today.iter().chain(&d.ending).filter(|s| !s.loaded).map(|s| (s.day, s.epoch)).collect()
        };
        for (day, epoch) in unloaded {
            match store.stats_days(&self.node, epoch, day, day).await {
                Ok(rows) => {
                    let stored = rows.iter().find(|r| r.day == day).and_then(|r| Sketch::from_bytes(&r.sketch).ok());
                    let mut d = lock(&self.days);
                    let Days { today, ending, .. } = &mut *d;
                    if let Some(s) = today.iter_mut().chain(ending.iter_mut()).find(|s| s.day == day && s.epoch == epoch) {
                        if let Some(stored) = stored {
                            // What the store has and memory lacks is written back.
                            let mut mine = stored.clone();
                            mine.merge(&s.sketch);
                            if mine != stored {
                                s.dirty = true;
                            }
                            s.sketch = mine;
                        } else if !s.sketch.is_empty() {
                            s.dirty = true;
                        }
                        s.loaded = true;
                    }
                }
                Err(e) => {
                    add(&c.stats_flush_failed);
                    vrelay_config::rare!(warn, "the sketch of a day was not read from the store: {e}");
                }
            }
        }
        let jobs: Vec<(u64, u64, Vec<u8>)> = {
            let mut d = lock(&self.days);
            let Days { today, ending, .. } = &mut *d;
            today
                .iter_mut()
                .chain(ending.iter_mut())
                .filter(|s| s.loaded && s.dirty)
                .map(|s| {
                    s.dirty = false;
                    (s.day, s.epoch, s.sketch.to_bytes())
                })
                .collect()
        };
        for (day, epoch, bytes) in jobs {
            match store.stats_day_put(&self.node, epoch, day, &bytes, self.s.day_keep_secs).await {
                Ok(()) => add(&c.stats_flushes),
                Err(e) => {
                    add(&c.stats_flush_failed);
                    vrelay_config::rare!(warn, "the sketch of a day was not written to the store: {e}");
                    let mut d = lock(&self.days);
                    let Days { today, ending, .. } = &mut *d;
                    if let Some(s) = today.iter_mut().chain(ending.iter_mut()).find(|s| s.day == day && s.epoch == epoch) {
                        s.dirty = true;
                    }
                }
            }
        }
        // A day that ended, written and loaded, is the store's alone now.
        lock(&self.days).ending.retain(|s| s.dirty || !s.loaded);
    }

    /// The sweep of the map: the keys still connected whose last seen is
    /// `STATS_LAST_SEEN_EVERY_SECS` old are queued, as many as the rate
    /// writes till the next sweep; the offline ones written that long ago
    /// are forgotten.
    pub(crate) fn sweep(&self, c: &Counters) {
        let now = self.now();
        let room = u64::from(self.s.writes_per_sec).saturating_mul(self.s.sweep.as_secs().max(1));
        let mut budget = room.saturating_sub(self.queue_len() as u64);
        let mut due: Vec<[u8; 32]> = Vec::new();
        let mut fresh: Vec<[u8; 32]> = Vec::new();
        let mut deferred = 0u64;
        for s in self.shards.iter() {
            let mut m = lock(s);
            m.retain(|pk, e| {
                if let Some(since) = e.waiting {
                    // Its first write: when a connection of it has lived long
                    // enough and done something, within its address's rate.
                    if e.conns > 0 && budget > 0 && self.first_due(e, since, now) {
                        budget -= 1;
                        e.waiting = None;
                        e.written = now;
                        fresh.push(*pk);
                    }
                    return e.conns > 0;
                }
                let old = e.written.saturating_add(self.s.every_secs) <= now;
                if e.conns == 0 {
                    return !old;
                }
                if old {
                    if budget > 0 {
                        budget -= 1;
                        e.written = now;
                        due.push(*pk);
                    } else {
                        deferred += 1;
                    }
                }
                true
            });
        }
        add_n(&c.last_seen_deferred, deferred);
        for pk in due {
            self.push(&pk, now, false, c);
        }
        for pk in fresh {
            self.push(&pk, now, true, c);
        }
    }

    /// The writer of the queue of last seen, at the rate of the settings.
    pub(crate) async fn write_seen(self: Arc<Self>, relay: Arc<Relay>) {
        let (store, c) = (&relay.store, &relay.counters);
        let rate = f64::from(self.s.writes_per_sec);
        let mut tokens = rate.min(self.s.concurrency as f64);
        let mut at = tokio::time::Instant::now();
        loop {
            let now = tokio::time::Instant::now();
            tokens = (tokens + now.duration_since(at).as_secs_f64() * rate).min(rate.max(1.0));
            at = now;
            if tokens < 1.0 {
                tokio::time::sleep(Duration::from_secs_f64((1.0 - tokens) / rate)).await;
                continue;
            }
            let take = (tokens as usize).min(self.s.concurrency);
            let batch: Vec<([u8; 32], u64)> = lock(&self.queue).take(take);
            if batch.is_empty() {
                self.queued.notified().await;
                continue;
            }
            tokens -= batch.len() as f64;
            self.writing.fetch_add(batch.len() as u64, Ordering::Relaxed);
            let keep = self.s.seen_keep_secs;
            let done = futures_util::future::join_all(batch.iter().map(|(pk, t)| store.last_seen_put(pk, *t, keep))).await;
            self.writing.fetch_sub(batch.len() as u64, Ordering::Relaxed);
            self.drained.notify_waiters();
            for r in done {
                match r {
                    Ok(()) => add(&c.last_seen_written),
                    Err(e) => {
                        add(&c.last_seen_failed);
                        vrelay_config::rare!(warn, "a last seen was not written: {e}");
                    }
                }
            }
        }
    }

    /// The tick on its timer: every `STATS_FLUSH_SECS`, and at 00:00 UTC.
    pub(crate) async fn ticks(self: Arc<Self>, relay: Arc<Relay>) {
        loop {
            let now = self.now();
            let midnight = (day_of(now) + 1) * DAY_SECS;
            // Never 0: `midnight` is after `now`.
            let wait = self.s.flush.min(Duration::from_secs(midnight.saturating_sub(now)));
            tokio::time::sleep(wait).await;
            self.tick(&*relay.store, &relay.counters).await;
        }
    }

    /// The sweep on its timer.
    pub(crate) async fn sweeps(self: Arc<Self>, relay: Arc<Relay>) {
        let mut every = tokio::time::interval(self.s.sweep);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        every.tick().await;
        loop {
            every.tick().await;
            self.sweep(&relay.counters);
        }
    }

    /// A clean stop: the sketches written, and the queue of last seen for
    /// `STATS_STOP_MS` at most (its writer still running).
    pub(crate) async fn stop(self: &Arc<Self>, store: &dyn Store, c: &Counters) {
        self.tick(store, c).await;
        let until = tokio::time::Instant::now() + self.s.stop;
        loop {
            let round = self.drained.notified();
            tokio::pin!(round);
            round.as_mut().enable();
            if self.queue_len() == 0 && self.writing.load(Ordering::Relaxed) == 0 {
                break;
            }
            if tokio::time::timeout_at(until, round).await.is_err() {
                break;
            }
        }
        let left = self.queue_len();
        if left > 0 {
            warn!(left, "the stop came before every last seen was written");
        }
    }
}

/// The writes of last seen waiting: a key once (its latest time), in the
/// order they came, the writes of new keys besides in their own order so
/// the oldest of them goes first at the bound; every step in constant time
/// (the lists keep a stale place of a key taken out, passed over and
/// trimmed when they hold twice the keys).
#[derive(Default)]
struct SeenQueue {
    order: VecDeque<(u64, [u8; 32])>,
    news: VecDeque<(u64, [u8; 32])>,
    /// A key: its place, its time, whether it is new.
    map: HashMap<[u8; 32], (u64, u64, bool)>,
    seq: u64,
}

impl SeenQueue {
    fn len(&self) -> usize {
        self.map.len()
    }

    /// Queues a write of `pk`; the writes dropped for room.
    fn push(&mut self, pk: [u8; 32], at: u64, new: bool, most: usize) -> u64 {
        if let Some(e) = self.map.get_mut(&pk) {
            e.1 = e.1.max(at);
            e.2 &= new;
            return 0;
        }
        let mut dropped = 0;
        while self.map.len() >= most.max(1) {
            if !Self::pop_live(&mut self.news, &mut self.map, true) {
                if new {
                    return dropped + 1;
                }
                if !Self::pop_live(&mut self.order, &mut self.map, false) {
                    break;
                }
            }
            dropped += 1;
        }
        self.seq += 1;
        self.map.insert(pk, (self.seq, at, new));
        self.order.push_back((self.seq, pk));
        if new {
            self.news.push_back((self.seq, pk));
        }
        self.trim();
        dropped
    }

    /// Takes out the first key of `list` still queued at that place (a
    /// new one, for `news`); whether there was one.
    fn pop_live(list: &mut VecDeque<(u64, [u8; 32])>, map: &mut HashMap<[u8; 32], (u64, u64, bool)>, news: bool) -> bool {
        while let Some((seq, k)) = list.pop_front() {
            if map.get(&k).is_some_and(|e| e.0 == seq && (!news || e.2)) {
                map.remove(&k);
                return true;
            }
        }
        false
    }

    /// The first `n` writes, in their order.
    fn take(&mut self, n: usize) -> Vec<([u8; 32], u64)> {
        let mut out = Vec::new();
        while out.len() < n {
            let Some((seq, k)) = self.order.pop_front() else { break };
            if self.map.get(&k).is_some_and(|e| e.0 == seq) {
                if let Some((_, at, _)) = self.map.remove(&k) {
                    out.push((k, at));
                }
            }
        }
        self.trim();
        out
    }

    fn forget(&mut self, keys: &[[u8; 32]]) {
        for k in keys {
            self.map.remove(k);
        }
        self.trim();
    }

    fn trim(&mut self) {
        let live = |map: &HashMap<[u8; 32], (u64, u64, bool)>, (seq, k): &(u64, [u8; 32])| map.get(k).is_some_and(|e| e.0 == *seq);
        if self.order.len() > 2 * self.map.len() + 64 {
            let map = &self.map;
            self.order.retain(|x| live(map, x));
        }
        if self.news.len() > 2 * self.map.len() + 64 {
            let map = &self.map;
            self.news.retain(|x| live(map, x) && map.get(&x.1).is_some_and(|e| e.2));
        }
    }

    /// The keys queued, in their order (the tests).
    #[cfg(test)]
    fn keys(&self) -> Vec<[u8; 32]> {
        self.order.iter().filter(|x| self.map.get(&x.1).is_some_and(|e| e.0 == x.0)).map(|x| x.1).collect()
    }

    /// Every write queued taken as of a key seen before (the tests).
    #[cfg(test)]
    fn all_old(&mut self) {
        for e in self.map.values_mut() {
            e.2 = false;
        }
        self.news.clear();
    }
}

/// The counting of a running `serve`, for the tests and the tools: the
/// tick and the sweep at once, rather than on their timers.
#[derive(Clone)]
pub struct StatsHandle {
    pub(crate) users: Arc<Users>,
    pub(crate) relay: Arc<Relay>,
}

impl StatsHandle {
    /// The turn of the day if the clock passed midnight, and the writes of
    /// the sketches that changed.
    pub async fn tick(&self) {
        self.users.tick(&*self.relay.store, &self.relay.counters).await;
    }

    /// The sweep of the keys connected.
    pub fn sweep(&self) {
        self.users.sweep(&self.relay.counters);
    }

    /// Writes of last seen waiting.
    pub fn queued(&self) -> usize {
        self.users.queue_len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> Settings {
        let c = Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap();
        Settings::from_config(&c)
    }

    fn pk(n: u64) -> [u8; 32] {
        let mut k = [0u8; 32];
        k[..8].copy_from_slice(&n.to_le_bytes());
        k[24..].copy_from_slice(&n.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
        k
    }

    fn users(at: Arc<AtomicU64>, s: Settings) -> Users {
        Users::new([7; 32], "n".into(), Arc::new(move || at.load(Ordering::Relaxed)), s)
    }

    const ADDR: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 1));

    fn addr(n: u8) -> IpAddr {
        IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 1, n))
    }

    #[test]
    fn a_key_back_within_the_interval_is_not_written_and_the_sweep_keeps_to_the_rate() {
        let t = Arc::new(AtomicU64::new(1_795_339_800));
        let s = Settings { writes_per_sec: 2, sweep: Duration::from_secs(1), first_secs: 0, ..settings() };
        let u = users(t.clone(), s.clone());
        let c = Counters::default();
        for n in 0..5 {
            u.signed_in(&pk(n), addr(n as u8), &c);
            u.active(&pk(n), &c);
        }
        assert_eq!(u.queue_len(), 5, "with no first wait, a first sign-in is written");
        u.closed(&pk(0), &c);
        assert_eq!(u.queue_len(), 5, "the last close of a key queued already: once, its later time");
        u.signed_in(&pk(0), ADDR, &c);
        assert_eq!(u.queue_len(), 5, "back within the interval: not written again");
        lock(&u.queue).take(usize::MAX);
        // Half an hour on: every key is due, two a second are written a sweep.
        t.fetch_add(s.every_secs, Ordering::Relaxed);
        u.sweep(&c);
        assert_eq!((u.queue_len(), c.last_seen_deferred.load(Ordering::Relaxed)), (2, 3));
        lock(&u.queue).take(usize::MAX);
        u.sweep(&c);
        assert_eq!(u.queue_len(), 2, "the deferred ones at the next sweep");
        // An offline key is forgotten once its write is old.
        u.closed(&pk(1), &c);
        t.fetch_add(s.every_secs, Ordering::Relaxed);
        u.sweep(&c);
        assert_eq!(u.here(&pk(1)), (false, 0));
        assert_eq!(u.counts(), (4, 4));
    }

    /// F12 of two security reviews: throwaway sign-ins at the full rate of
    /// the writes pushed the keys seen before out of the queue, then wrote
    /// 43 M rows a day. A key never written here is written only when one of
    /// its connections has lived `STATS_LAST_SEEN_FIRST_SECS` and asked or
    /// wrote something, within `STATS_LAST_SEEN_NEW_PER_ADDR_PER_MIN` of its
    /// address; one that signs in and goes, or asks once and goes, adds no
    /// row; a full queue drops a new key's write first.
    #[test]
    fn a_new_key_is_written_only_when_it_lived_and_did_something() {
        let t = Arc::new(AtomicU64::new(1_795_339_800));
        let s = Settings { queue: 4, first_secs: 300, new_per_addr: 2, ..settings() };
        let u = users(t.clone(), s.clone());
        let c = Counters::default();
        u.signed_in(&pk(1), ADDR, &c);
        u.active(&pk(1), &c);
        u.closed(&pk(1), &c);
        assert_eq!((u.queue_len(), u.here(&pk(1)), c.last_seen_skipped.load(Ordering::Relaxed)), (0, (false, 0), 1), "asked once and gone: nothing");
        // Lived 300 s but did nothing: nothing; lived and did: written.
        u.signed_in(&pk(2), ADDR, &c);
        u.signed_in(&pk(3), ADDR, &c);
        u.active(&pk(3), &c);
        assert_eq!(u.queue_len(), 0, "active, not long enough yet");
        t.fetch_add(300, Ordering::Relaxed);
        u.closed(&pk(2), &c);
        u.sweep(&c);
        assert_eq!(lock(&u.queue).keys(), vec![pk(3)], "the one that did something");
        // Two new keys of one address a minute: the third waits.
        lock(&u.queue).take(usize::MAX);
        for n in 10..13 {
            u.signed_in(&pk(n), addr(7), &c);
            u.active(&pk(n), &c);
        }
        t.fetch_add(300, Ordering::Relaxed);
        u.sweep(&c);
        assert_eq!(u.queue_len(), 2, "the rate of new keys of the address");
        // Two keys seen before, then a flood of new ones: the new go first.
        lock(&u.queue).take(usize::MAX);
        let s = Settings { queue: 4, first_secs: 1, ..settings() };
        let u = users(t.clone(), s);
        for n in [20, 21] {
            u.signed_in(&pk(n), ADDR, &c);
        }
        t.fetch_add(1, Ordering::Relaxed);
        for n in [20, 21] {
            u.active(&pk(n), &c);
        }
        let known = lock(&u.queue).keys();
        assert_eq!(known.len(), 2);
        lock(&u.queue).all_old();
        for n in 100..200 {
            u.signed_in(&pk(n), addr((n % 200) as u8), &c);
        }
        t.fetch_add(1, Ordering::Relaxed);
        for n in 100..200 {
            u.active(&pk(n), &c);
        }
        let q = lock(&u.queue).keys();
        assert_eq!(q.len(), 4);
        assert!(known.iter().all(|k| q.contains(k)), "the keys seen before stay");
    }

    #[test]
    fn the_queue_drops_its_oldest_and_keeps_a_key_once() {
        let mut q = SeenQueue::default();
        for n in 0..5 {
            q.push(pk(n), 10 + n, false, 3);
        }
        assert_eq!((q.len(), q.keys()), (3, vec![pk(2), pk(3), pk(4)]));
        assert_eq!(q.push(pk(3), 99, false, 3), 0, "a key queued already keeps its place");
        assert_eq!(q.take(1), vec![(pk(2), 12)]);
        assert_eq!(q.take(5), vec![(pk(3), 99), (pk(4), 14)], "with its later time");
        // A hundred thousand pushes and takes stay in constant time and
        // their lists trimmed.
        for n in 0..100_000u64 {
            q.push(pk(n % 1000), n, n % 2 == 0, 500);
            if n % 3 == 0 {
                q.take(1);
            }
        }
        assert!(q.len() <= 500 && q.order.len() <= 2 * q.len() + 64 + 1 && q.news.len() <= 2 * q.len() + 64 + 1);
    }

    /// The cost a sign-in and a close add, with 200 000 keys connected:
    /// `cargo test --release -p vrelay --lib stats -- --ignored --nocapture`.
    #[test]
    #[ignore = "a benchmark: run it with --release --ignored --nocapture"]
    fn bench_a_sign_in_and_a_close() {
        let t = Arc::new(AtomicU64::new(1_795_339_800));
        let n: u64 = 200_000;
        let u = users(t, Settings { queue: 1 << 24, ..settings() });
        let c = Counters::default();
        let started = std::time::Instant::now();
        for i in 0..n {
            u.signed_in(&pk(i), ADDR, &c);
        }
        let sign_in = started.elapsed();
        let started = std::time::Instant::now();
        let sketch = u.online_sketch(230);
        let online = started.elapsed();
        let started = std::time::Instant::now();
        for i in 0..n {
            u.closed(&pk(i), &c);
        }
        let close = started.elapsed();
        let hasher = KeyHasher::new(&[7; 32], 230);
        let started = std::time::Instant::now();
        let mut x = 0u64;
        for i in 0..n {
            x ^= hasher.hash(&pk(i));
        }
        let hmac = started.elapsed();
        eprintln!(
            "{n} keys (two periods: the overlap): sign-in {:.2} µs, close {:.2} µs, one HMAC {:.2} µs, the online sketch {:?} ({} registers set) {x}",
            sign_in.as_secs_f64() * 1e6 / n as f64,
            close.as_secs_f64() * 1e6 / n as f64,
            hmac.as_secs_f64() * 1e6 / n as f64,
            online,
            sketch.registers().iter().filter(|r| **r > 0).count()
        );
    }
}
