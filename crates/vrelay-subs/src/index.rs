// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The index: who of this relay's connections waits for a live event.
//!
//! A subscription is filed under the live keys its filters listen on
//! ([`Filter::listen`]); an event is looked up by its own keys (the
//! author, the id, each indexed tag), and [`Filter::matches`] is run on
//! the subscriptions found there only. A filter that names no key (a
//! peer's) goes to a list of its own that every event is run against.
//!
//! The postings are split into shards by the hash of the key, each behind
//! a read-write lock; the subscriptions of a connection are kept in shards
//! by the connection, behind a mutex. A change of one connection takes its
//! connection's shard and, one at a time and in ascending order, the
//! shards of its keys; a match takes the shards of the event's keys for
//! reading, in ascending order too, so no two can wait on each other.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use vrelay_proto::{Event, Filter, Listen, LiveKey, SubId};

use crate::key::{event_views, tag_bit, Key, Lookup, View, AUTHOR_BIT, CLOSED_BIT, EVERYTHING_BIT, ID_BIT};

/// A connection of this process. The net crate numbers its connections
/// (a counter is enough): the index only compares and hashes the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnId(pub u64);

/// What the bus must start and stop hearing after a change of the index:
/// the keys whose count of subscriptions went from 0 to 1 (`listen`) and
/// from 1 to 0 (`unlisten`). Disjoint; each key once.
///
/// Two connections can change one key at once, and their answers can reach
/// the bus in either order: give them to [`Listened::settle`] in one task,
/// which asks the index what is true now (spec of the crate, "Interest").
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Interest {
    pub listen: Vec<LiveKey>,
    pub unlisten: Vec<LiveKey>,
}

impl Interest {
    pub fn is_empty(&self) -> bool {
        self.listen.is_empty() && self.unlisten.is_empty()
    }

    /// Every key of both lists: what [`Listened::settle`] takes.
    pub fn changed(self) -> impl Iterator<Item = LiveKey> {
        self.listen.into_iter().chain(self.unlisten)
    }
}

/// An open subscription.
pub(crate) struct Sub {
    pub(crate) conn: ConnId,
    pub(crate) id: SubId,
    filters: Arc<[Filter]>,
    /// The fields its keys are of ([`View::bit`]), [`EVERYTHING_BIT`]
    /// when a filter names none, and [`CLOSED_BIT`] once it is replaced or
    /// closed: a match that still finds it passes it by, so a replaced one
    /// and its successor are never both given one event.
    mask: AtomicU64,
    /// The first check of a subscription of one filter, held here: no
    /// pointer to follow for the kinds and the times.
    pre: Option<Pre>,
}

/// Kinds a [`Pre`] holds: the shapes of the apps name 1 to 4.
const PRE_KINDS: usize = 4;
const ANY_KIND: u8 = u8::MAX;

/// The kinds, `since` and `until` of a subscription's one filter, and
/// whether they are all that is left to check once it is found under a
/// key: so when the filter names nothing but the field it listens on.
/// Found under key `k` of that field, the event has `k` and the filter
/// asks for `k`, which is the whole of that field's condition.
#[derive(Debug, Clone, Copy)]
struct Pre {
    kinds: [u16; PRE_KINDS],
    /// How many of `kinds` hold, or [`ANY_KIND`].
    kinds_len: u8,
    whole: bool,
    since: u64,
    until: u64,
}

impl Pre {
    /// For filter `f` that listens on the field of `listened` (a bit of
    /// [`View::bit`], or [`EVERYTHING_BIT`]); None when its kinds do not
    /// fit.
    fn new(f: &Filter, listened: u64) -> Option<Pre> {
        let mut kinds = [0u16; PRE_KINDS];
        let kinds_len = match f.kinds() {
            None => ANY_KIND,
            Some(ks) if ks.len() <= PRE_KINDS => {
                kinds[..ks.len()].copy_from_slice(ks);
                ks.len() as u8
            }
            Some(_) => return None,
        };
        let mut named = f.tag_names().fold(0, |m, n| m | tag_bit(n));
        if f.ids().is_some() {
            named |= ID_BIT;
        }
        if f.authors().is_some() {
            named |= AUTHOR_BIT;
        }
        let whole = named == listened || (named == 0 && listened == EVERYTHING_BIT);
        Some(Pre { kinds, kinds_len, whole, since: f.since().unwrap_or(0), until: f.until().unwrap_or(u64::MAX) })
    }

    fn passes(&self, e: &Event) -> bool {
        let t = e.created_at();
        (self.kinds_len == ANY_KIND || self.kinds[..self.kinds_len as usize].contains(&e.kind())) && self.since <= t && t <= self.until
    }
}

impl Sub {
    /// Whether any of its filters takes `e`. `limit` takes no part: it
    /// bounds the stored answer only.
    fn takes(&self, e: &Event) -> bool {
        match &self.pre {
            Some(p) => p.passes(e) && (p.whole || self.filters[0].matches(e)),
            None => self.filters.iter().any(|f| f.matches(e)),
        }
    }

    /// Marks it closed. Relaxed is enough: the shard locks order it (a
    /// match that holds the shard of the successor sees the mark).
    fn close(&self) {
        self.mask.fetch_or(CLOSED_BIT, Ordering::Relaxed);
    }
}

/// The subscriptions under one key. One is the usual case (`#p [me]`).
enum Postings {
    One(Arc<Sub>),
    Many(Vec<Arc<Sub>>),
}

impl Postings {
    fn as_slice(&self) -> &[Arc<Sub>] {
        match self {
            Postings::One(s) => std::slice::from_ref(s),
            Postings::Many(v) => v,
        }
    }

    fn push(&mut self, s: Arc<Sub>) {
        match self {
            Postings::One(_) => {
                let Postings::One(first) = std::mem::replace(self, Postings::Many(Vec::new())) else {
                    unreachable!()
                };
                *self = Postings::Many(vec![first, s]);
            }
            Postings::Many(v) => v.push(s),
        }
    }

    /// Takes `s` out; true when none is left.
    fn remove(&mut self, s: &Arc<Sub>) -> bool {
        match self {
            Postings::One(only) => Arc::ptr_eq(only, s),
            Postings::Many(v) => {
                // From the end: the ones that come and go soon (a replaced
                // REQ, a reconnect) are the last added.
                if let Some(i) = v.iter().rposition(|x| Arc::ptr_eq(x, s)) {
                    v.swap_remove(i);
                }
                match v.len() {
                    0 => true,
                    1 => {
                        let last = v.pop().expect("one left");
                        *self = Postings::One(last);
                        false
                    }
                    _ => {
                        // Give back what a crowd that left took (a ratio
                        // of growth, no setting).
                        if v.capacity() / 4 > v.len() {
                            v.shrink_to(v.len() * 2);
                        }
                        false
                    }
                }
            }
        }
    }
}

type Shard = HashMap<Key, Postings>;
type ConnShard = HashMap<ConnId, Vec<Arc<Sub>>>;

/// The open subscriptions of this process, by live key. `Send + Sync`:
/// share it as `Arc<Index>`.
pub struct Index {
    /// Picks the shard of a key; apart from the hashers of the maps, so a
    /// shard's keys spread over its map.
    shard_of: RandomState,
    keys: Box<[RwLock<Shard>]>,
    everything: RwLock<Vec<Arc<Sub>>>,
    conns: Box<[Mutex<ConnShard>]>,
    subs: AtomicUsize,
    /// Distinct keys filed now (a subscription of the bus each).
    keys_n: AtomicUsize,
    /// `LIMITS_MAX_INDEXED_TAGS`: the tags of an event looked up, as the bus
    /// carries it.
    max_indexed: usize,
}

/// What a filter listens on: [`Filter::listen`] of the filter without the
/// tags no question may name a key by (`vrelay_config::served`; they are
/// neither indexed nor published live, so a key of them would hear
/// nothing). Every event the filter takes carries one of these keys, as the
/// bus carries it.
pub fn listen_of(f: &Filter) -> Listen {
    if f.tag_names().all(vrelay_config::served::tag) {
        return f.listen();
    }
    let mut g = f.clone();
    for name in f.tag_names().filter(|n| !vrelay_config::served::tag(*n)) {
        // A tag of the filter is a letter: set_tag takes it.
        let _ = g.set_tag(name, None);
    }
    g.listen()
}

/// The live keys the filters of one subscription listen on, each once, and
/// whether one of them listens on everything.
pub fn keys_of(filters: &[Filter]) -> (usize, bool) {
    let mut keys = HashSet::new();
    let mut everything = false;
    for f in filters.iter().filter(|f| !f.never()) {
        match listen_of(f) {
            Listen::Keys(ks) => keys.extend(ks.into_iter().map(Key::new)),
            Listen::Everything => everything = true,
        }
    }
    (keys.len(), everything)
}

fn read<T>(l: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    l.read().unwrap_or_else(|p| p.into_inner())
}
fn write<T>(l: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(|p| p.into_inner())
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Index {
    /// An empty index of `shards` shards (at least 1) for the keys and as
    /// many for the connections. Measured (tests/bench.rs, 16 threads, 8
    /// changing while 2 match): changes 43 000/s at 1 shard, 31 000 at 16,
    /// 154 000 at 64, 427 000 at 256, 661 000 at 1024, with matches as
    /// fast or faster; a shard costs a lock and an empty map. A setting of
    /// the caller (1024 is the measured choice).
    pub fn new(shards: usize) -> Index {
        Index::with_indexed(shards, usize::MAX)
    }

    /// [`Index::new`] looking up at most `max_indexed` served tags of an event
    /// (`LIMITS_MAX_INDEXED_TAGS`, as the bus publishes it).
    pub fn with_indexed(shards: usize, max_indexed: usize) -> Index {
        let shards = shards.max(1);
        Index {
            shard_of: RandomState::new(),
            keys: (0..shards).map(|_| RwLock::new(HashMap::new())).collect(),
            everything: RwLock::new(Vec::new()),
            conns: (0..shards).map(|_| Mutex::new(HashMap::new())).collect(),
            subs: AtomicUsize::new(0),
            keys_n: AtomicUsize::new(0),
            max_indexed: max_indexed.max(1),
        }
    }

    fn key_shard(&self, k: &dyn Lookup) -> usize {
        (self.shard_of.hash_one(k) % self.keys.len() as u64) as usize
    }

    fn conn_shard(&self, c: ConnId) -> &Mutex<ConnShard> {
        &self.conns[(self.shard_of.hash_one(c) % self.conns.len() as u64) as usize]
    }

    /// The keys of a subscription's filters, each once, sorted by shard;
    /// and whether one of them names no key. A filter that can match
    /// nothing ([`Filter::never`]) listens on nothing.
    fn keys_of(&self, filters: &[Filter]) -> (Vec<(usize, Key)>, bool) {
        let mut keys = Vec::new();
        let mut everything = false;
        for f in filters.iter().filter(|f| !f.never()) {
            match listen_of(f) {
                Listen::Keys(ks) => keys.extend(ks.into_iter().map(|k| {
                    let k = Key::new(k);
                    (self.key_shard(&k), k)
                })),
                Listen::Everything => everything = true,
            }
        }
        keys.sort_unstable();
        keys.dedup_by(|a, b| a.1 == b.1);
        (keys, everything)
    }

    /// Opens subscription `id` of `conn` with `filters`, in place of an
    /// open one of the same id (NIP-01). The answer says which keys the
    /// bus must start hearing, and, for a replaced one, stop hearing.
    ///
    /// Register before the stored answer is asked: an event that comes
    /// between the two is then live, not lost.
    pub fn add(&self, conn: ConnId, id: SubId, filters: impl Into<Arc<[Filter]>>) -> Interest {
        let filters = filters.into();
        let (keys, everything) = self.keys_of(&filters);
        let mask = keys.iter().fold(if everything { EVERYTHING_BIT } else { 0 }, |m, (_, k)| m | k.bit());
        let pre = match &*filters {
            [f] if !f.never() => Pre::new(f, mask),
            _ => None,
        };
        let sub = Arc::new(Sub { conn, id, filters, mask: AtomicU64::new(mask), pre });
        let mut interest = Interest::default();
        let mut conns = lock(self.conn_shard(conn));
        let list = conns.entry(conn).or_default();
        let old = match list.iter().position(|s| s.id == sub.id) {
            Some(i) => {
                list[i].close();
                Some(std::mem::replace(&mut list[i], sub.clone()))
            }
            None => {
                list.push(sub.clone());
                self.subs.fetch_add(1, Ordering::Relaxed);
                None
            }
        };
        // The new one first: a key both share never seems to have none.
        self.file(&sub, keys, everything, &mut interest.listen);
        if let Some(old) = old {
            self.unfile(&old, &mut interest.unlisten);
        }
        interest
    }

    /// Closes subscription `id` of `conn` (an unknown one: nothing).
    pub fn remove(&self, conn: ConnId, id: &SubId) -> Interest {
        let mut interest = Interest::default();
        let mut conns = lock(self.conn_shard(conn));
        let Some(list) = conns.get_mut(&conn) else {
            return interest;
        };
        let Some(i) = list.iter().position(|s| s.id == *id) else {
            return interest;
        };
        let sub = list.swap_remove(i);
        if list.is_empty() {
            conns.remove(&conn);
        }
        self.subs.fetch_sub(1, Ordering::Relaxed);
        self.unfile(&sub, &mut interest.unlisten);
        interest
    }

    /// Closes every subscription of `conn`: it went away.
    pub fn remove_conn(&self, conn: ConnId) -> Interest {
        let mut interest = Interest::default();
        let mut conns = lock(self.conn_shard(conn));
        let Some(list) = conns.remove(&conn) else {
            return interest;
        };
        self.subs.fetch_sub(list.len(), Ordering::Relaxed);
        for sub in &list {
            self.unfile(sub, &mut interest.unlisten);
        }
        interest
    }

    fn file(&self, sub: &Arc<Sub>, keys: Vec<(usize, Key)>, everything: bool, listen: &mut Vec<LiveKey>) {
        let mut keys = keys.into_iter().peekable();
        while let Some((shard, key)) = keys.next() {
            let mut map = write(&self.keys[shard]);
            let mut put = |key: Key| match map.get_mut(&key) {
                Some(p) => p.push(sub.clone()),
                None => {
                    listen.push(key.0.clone());
                    self.keys_n.fetch_add(1, Ordering::Relaxed);
                    map.insert(key, Postings::One(sub.clone()));
                }
            };
            put(key);
            while let Some((_, key)) = keys.next_if(|(s, _)| *s == shard) {
                put(key);
            }
        }
        if everything {
            write(&self.everything).push(sub.clone());
        }
    }

    fn unfile(&self, sub: &Arc<Sub>, unlisten: &mut Vec<LiveKey>) {
        sub.close();
        let (keys, everything) = self.keys_of(&sub.filters);
        let mut keys = keys.into_iter().peekable();
        while let Some((shard, key)) = keys.next() {
            let mut map = write(&self.keys[shard]);
            let mut take = |key: Key| {
                if map.get_mut(&key).is_some_and(|p| p.remove(sub)) {
                    map.remove(&key);
                    self.keys_n.fetch_sub(1, Ordering::Relaxed);
                    unlisten.push(key.0);
                }
            };
            take(key);
            while let Some((_, key)) = keys.next_if(|(s, _)| *s == shard) {
                take(key);
            }
        }
        if everything {
            let mut all = write(&self.everything);
            if let Some(i) = all.iter().rposition(|x| Arc::ptr_eq(x, sub)) {
                all.swap_remove(i);
            }
        }
    }

    /// Calls `visit` once for every open subscription that takes `e`, and
    /// answers how many. The subscriptions are found by the event's keys
    /// and checked with [`Filter::matches`]; a subscription reached by two
    /// keys is checked once.
    ///
    /// `visit` runs under the read locks of the event's shards: it must be
    /// short (a `try_send`, a push), never wait.
    pub fn matches(&self, e: &Event, mut visit: impl FnMut(ConnId, &SubId)) -> usize {
        let mut views: Vec<(usize, View<'_>)> = event_views(e, self.max_indexed).map(|v| (self.key_shard(&v), v)).collect();
        views.sort_unstable_by_key(|(s, _)| *s);
        let mut guards: Vec<(usize, RwLockReadGuard<'_, Shard>)> = Vec::new();
        for (s, _) in &views {
            if guards.last().is_none_or(|(g, _)| g != s) {
                guards.push((*s, read(&self.keys[*s])));
            }
        }
        let all = read(&self.everything);
        // The lists that hold anyone, each with the bit of its field.
        let mut lists: Vec<(u64, &[Arc<Sub>])> = Vec::new();
        let mut g = 0;
        for (s, v) in &views {
            while guards[g].0 != *s {
                g += 1;
            }
            if let Some(p) = guards[g].1.get(v as &dyn Lookup) {
                lists.push((v.bit(), p.as_slice()));
            }
        }
        if !all.is_empty() {
            lists.push((EVERYTHING_BIT, &all));
        }
        // A subscription can be in two lists only when it listens on the
        // fields of both: the fields of the lists after each one, and of
        // those before, say whom to remember and whom to look up.
        let mut after = vec![0u64; lists.len()];
        for i in (1..lists.len()).rev() {
            after[i - 1] = after[i] | lists[i].0;
        }
        let mut before = 0u64;
        let mut seen: HashSet<*const Sub> = HashSet::new();
        let mut n = 0;
        for (i, (bit, list)) in lists.iter().enumerate() {
            for sub in list.iter() {
                let mask = sub.mask.load(Ordering::Relaxed);
                if mask & CLOSED_BIT != 0 || (mask & before != 0 && seen.contains(&Arc::as_ptr(sub))) {
                    continue;
                }
                if mask & after[i] != 0 {
                    seen.insert(Arc::as_ptr(sub));
                }
                if sub.takes(e) {
                    visit(sub.conn, &sub.id);
                    n += 1;
                }
            }
            before |= bit;
        }
        n
    }

    /// [`Index::matches`] as a list, for a caller that wants to own it.
    pub fn matching(&self, e: &Event) -> Vec<(ConnId, SubId)> {
        let mut out = Vec::new();
        self.matches(e, |c, s| out.push((c, s.clone())));
        out
    }

    /// Whether any open subscription listens on `key` now.
    pub fn listening(&self, key: &LiveKey) -> bool {
        let key = Key::new(key.clone());
        read(&self.keys[self.key_shard(&key)]).contains_key(&key)
    }

    /// Distinct keys listened on now, without a walk of the shards.
    pub fn keys_len(&self) -> usize {
        self.keys_n.load(Ordering::Relaxed)
    }

    /// Open subscriptions.
    pub fn len(&self) -> usize {
        self.subs.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether an open subscription listens on everything (a peer's filter
    /// that names no key): the bus must hear every live event.
    pub fn listens_everything(&self) -> bool {
        !read(&self.everything).is_empty()
    }

    /// Every key listened on now, a shard at a time (each shard's lock held
    /// only while it is copied): what [`Listened::reconcile`] compares with.
    pub fn keys(&self) -> Vec<LiveKey> {
        let mut out = Vec::with_capacity(self.keys_len());
        for s in self.keys.iter() {
            out.extend(read(s).keys().map(|k| k.0.clone()));
        }
        out
    }

    /// Keys listened on (the subjects the bus hears), and subscriptions
    /// that listen on everything.
    pub fn key_count(&self) -> (usize, usize) {
        (self.keys.iter().map(|s| read(s).len()).sum(), read(&self.everything).len())
    }
}

/// The keys the bus hears, held by the one task that tells the bus.
///
/// [`Index::add`] and the removals answer what changed as they saw it;
/// two connections that change one key at once can have their answers
/// reach the bus in the wrong order (a stop after a start: the bus deaf to
/// a key someone waits on). So the answers are not obeyed but settled:
/// for each key named the index is asked what is true now, and the bus is
/// told only the difference from what it hears. A key is settled after
/// its last change, so the end is always right.
#[derive(Debug, Default)]
pub struct Listened {
    keys: HashSet<LiveKey>,
}

impl Listened {
    pub fn new() -> Listened {
        Listened::default()
    }

    /// What to tell the bus for the keys `changed` (from [`Interest`]s, in
    /// any order, any number of times).
    pub fn settle(&mut self, index: &Index, changed: impl IntoIterator<Item = LiveKey>) -> Interest {
        let mut out = Interest::default();
        for k in changed {
            let k = key_of(&k);
            let want = index.listening(&k);
            if want && !self.keys.contains(&k) {
                self.keys.insert(k.clone());
                out.listen.push(k);
            } else if !want && self.keys.remove(&k) {
                out.unlisten.push(k);
            }
        }
        out
    }

    /// What to tell the bus so that it hears what the index listens on now,
    /// by a walk of both: for a caller whose list of changed keys grew past
    /// its bound and was let go (the index is the truth).
    pub fn reconcile(&mut self, index: &Index) -> Interest {
        let now: HashSet<LiveKey> = index.keys().into_iter().collect();
        let mut out = Interest::default();
        self.keys.retain(|k| {
            let keep = now.contains(k);
            if !keep {
                out.unlisten.push(k.clone());
            }
            keep
        });
        for k in now {
            if !self.keys.contains(&k) {
                self.keys.insert(k.clone());
                out.listen.push(k);
            }
        }
        out
    }

    /// Whether the bus hears `key`.
    pub fn hears(&self, key: &LiveKey) -> bool {
        self.keys.contains(&key_of(key))
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

fn key_of(k: &LiveKey) -> LiveKey {
    Key::new(k.clone()).0
}
