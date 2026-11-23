// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! `serve`: one connection's frames through the policy to the store, the
//! bus and the index, in the steps the crate documentation of vrelay-policy
//! gives ("The connection task").
//!
//! - A connection is a [`Conn`] (its task's own state: the frames held for
//!   a sign-in, the open syncs, the tasks of the stored answers) and a
//!   [`Shared`] that other tasks reach it by (the queue out, the policy's
//!   session, the subscriptions whose stored answer is still on its way).
//! - A REQ: the subscription is put in the index first, so a live event
//!   that comes meanwhile is caught; it is held back in its [`Catch`]
//!   until the stored answer and `EOSE` are out, then sent unless it was
//!   among the stored ones. The stored answer runs in a task of its own,
//!   so the connection keeps reading.
//! - An EVENT: ephemeral ones and presence to the live subjects and the
//!   memories of this relay, answered at once; the rest to the queue,
//!   answered when its writer's word comes back (`acks`, in `tasks.rs`), or
//!   at once when the queue knows it already (a duplicate, a deleted id).
//!   Its own live copy, should one of its subscriptions take it, is held
//!   until the `OK` is out ([`Shared::send_ok`]): the old stack always sent
//!   the `OK` first, and the writer's word and the live event come by two
//!   ways of NATS that keep no order between them.
//!
//! The locks: `Shared::ops` (one change of a connection's subscriptions
//! at a time) is taken before the index; `Shared::catching` is taken
//! after the index's own locks (the fan-out runs under them) and never
//! held while the index is called; `Shared::own` is taken last of all
//! (after `catching` too) and holds no other.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ring::rand::{SecureRandom, SystemRandom};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio::task::AbortHandle;
use vrelay_bus::{Bus, BusError, RelayName, Submit};
use vrelay_config::{Config, Live};
use vrelay_net::{close, End, Flow, Handler, Instant, Outbound, Peer, Role as NetRole};
use vrelay_policy::{judge_with, words, Action, Asked, Bucket, Frame, Lists, Role, Run, Session, Settings};
use vrelay_proto::{peek_verb, Class, Event, EventId, Filter, Listen, RelayMsg, SubId};
use vrelay_store::{LimitSettings, Limiter, Store, StoreError};
use vrelay_subs::{ConnId, Index, Interest, Presence};

use crate::answer::{Looked, Places};
use crate::catchup::Heard;
use crate::metrics::{add, add_n, Counters};
use crate::reads::Failed;
use crate::recent::Recent;
use crate::shares::{Addr, Addrs, Holder, Room};
use crate::stats::{Users, Window};
use crate::tasks::{Pending, Term};

/// The time now, unix seconds.
pub(crate) fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// A frame of the policy as the bytes of a text frame.
pub(crate) fn frame_bytes(f: &Frame) -> Bytes {
    let mut out = Vec::new();
    f.write(&mut out);
    Bytes::from(out)
}

pub(crate) fn msg_bytes(m: RelayMsg<'_>) -> Bytes {
    let mut out = Vec::new();
    m.write(&mut out);
    Bytes::from(out)
}

/// Whether a filter names no live key: a peer's, served live only.
pub(crate) fn keyless(f: &Filter) -> bool {
    !f.never() && matches!(vrelay_subs::listen_of(f), Listen::Everything)
}

/// What the task of the writers' answers is told.
pub(crate) enum AckCmd {
    /// A connection waits for the word on this event (told before the
    /// submit, so before the word).
    Wait { id: EventId, out: Outbound },
    /// The queue took it (or knew it): the word comes, however late; past
    /// its term it is waited for no more (tasks.rs, [`crate::tasks::Term`]).
    Queued { id: EventId, conn: u64, term: crate::tasks::Term },
    /// The queue did not take it (or knew it): the connection waits no more.
    Cancel { id: EventId, conn: u64 },
    /// How long the oldest event the queue took has waited for its word.
    Oldest(oneshot::Sender<Option<Duration>>),
    /// The ids of the events the queue took that wait for their word.
    Waiting(oneshot::Sender<Vec<EventId>>),
    /// These are stored (found in the store): answered `OK true` now.
    Stored(Vec<EventId>),
    /// Told when no connection waits for a word any more (a stop).
    Drained(oneshot::Sender<()>),
}

/// The receivers of the tasks of [`Relay`].
pub(crate) struct Receivers {
    pub acks: mpsc::UnboundedReceiver<AckCmd>,
}

/// A subscription whose stored answer is on its way: the live frames that
/// came meanwhile, with the id of their event.
pub(crate) struct Catch {
    pub(crate) gen: u64,
    pub(crate) held: Vec<(EventId, Bytes)>,
    /// Their bytes: past `NET_CLIENT_QUEUE_BYTES` the rest are not held
    /// either (`spilled`).
    pub(crate) held_bytes: usize,
    /// When its store was asked (unix ms).
    pub(crate) asked_ms: u64,
    /// More came than `NET_CLIENT_QUEUE_FRAMES`: the rest were not held,
    /// and what came since `asked_ms` is asked of the store again after
    /// the answer (`Relay::answer`).
    pub(crate) spilled: bool,
    total: HeldTotal,
}

/// The bytes of the live frames held behind every stored answer on its way
/// (`SUBS_HELD_BYTES`), counted by each [`Catch`] and given back with it.
pub(crate) type HeldTotal = Arc<AtomicUsize>;

impl Catch {
    /// A subscription whose stored answer is asked now.
    pub(crate) fn new(gen: u64, asked_ms: u64, total: &HeldTotal) -> Catch {
        Catch { gen, held: Vec::new(), held_bytes: 0, asked_ms, spilled: false, total: total.clone() }
    }

    /// Holds a live frame, within its own bounds and `most` bytes of the
    /// process: whether it was (else the answer asks the store again).
    pub(crate) fn hold(&mut self, id: EventId, frame: Bytes, frames: usize, bytes: usize, most: usize) -> bool {
        let len = frame.len();
        let own = self.held.len() < frames && (self.held.is_empty() || self.held_bytes.saturating_add(len) <= bytes);
        if !own || self.total.load(Ordering::Relaxed).saturating_add(len) > most {
            return false;
        }
        self.total.fetch_add(len, Ordering::Relaxed);
        self.held_bytes += len;
        self.held.push((id, frame));
        true
    }

    /// The frames held, taken out (to be sent).
    pub(crate) fn take_held(&mut self) -> Vec<(EventId, Bytes)> {
        self.total.fetch_sub(self.held_bytes.min(self.total.load(Ordering::Relaxed)), Ordering::Relaxed);
        self.held_bytes = 0;
        std::mem::take(&mut self.held)
    }
}

impl Drop for Catch {
    fn drop(&mut self) {
        self.take_held();
    }
}

/// An open subscription: its filters and when it was opened (unix ms).
pub(crate) type Opened = (Arc<[Filter]>, u64);

/// A connection as the other tasks reach it.
pub(crate) struct Shared {
    pub(crate) out: Outbound,
    pub(crate) peer: bool,
    session: Mutex<Session>,
    /// One change of the subscriptions at a time: index and maps agree.
    ops: Mutex<()>,
    pub(crate) catching: Mutex<HashMap<SubId, Catch>>,
    /// The open subscriptions, their filters and when each was opened (unix
    /// ms): what a catch-up after a gap asks.
    pub(crate) subs: Mutex<HashMap<SubId, Opened>>,
    gen: AtomicU64,
    /// It opened a subscription of no key once.
    everything: AtomicBool,
    /// Its events whose `OK` is not out yet, with the live frames of them
    /// held until it is; `own_n` how many (the fan-out looks at it first).
    own: Mutex<HashMap<EventId, Vec<Bytes>>>,
    own_n: AtomicUsize,
    /// Its turns of the store (`SUBS_READS_PER_CONN`; reads.rs).
    pub(crate) reads: Semaphore,
    /// Its lookups of the presence of the network in flight
    /// (`SUBS_READS_PER_CONN` of them, apart from its reads).
    recalls: Semaphore,
    /// Its stored answers in flight (`SUBS_ANSWERS_PER_CONN`).
    answers: Arc<Semaphore>,
    /// The live keys of each of its subscriptions, and their sum
    /// (`SUBS_MAX_KEYS_PER_CONN`), counted for its address and net too.
    sub_keys: Mutex<HashMap<SubId, usize>>,
    keys: AtomicUsize,
    /// Its rates of events (`LIMITS_*EVENTS*`, `LIMITS_EVENT_*_BYTES`).
    rates: Mutex<Rates>,
    /// The keys it may add (`SUBS_KEY_CHURN_*`).
    churn: Mutex<Bucket>,
    /// It asked or wrote something past its sign-in (the first write of a
    /// key's last seen waits for it: stats/mod.rs).
    active: AtomicBool,
    /// It, its address and its net, as the room of the answers and the
    /// shares of the keys and the turns count them (shares.rs).
    pub(crate) holder: Holder,
    /// The subscriptions whose second look waits, with what their live
    /// side sent since they were in the index; `looks_n` how many.
    pub(crate) looks: Mutex<HashMap<SubId, Looked>>,
    pub(crate) looks_n: AtomicUsize,
}

/// The rates of the events of one connection of a client.
struct Rates {
    /// Its events, by the budget of a connection signed in or not.
    events: Bucket,
    signed: bool,
    bytes: Bucket,
    /// The events of its key, every connection of it together.
    key: Option<Arc<Mutex<Bucket>>>,
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Shared {
    fn session(&self) -> MutexGuard<'_, Session> {
        lock(&self.session)
    }

    /// A subscription of it ends: its live keys are counted no more.
    fn forget_keys(&self, sub: &SubId) {
        if let Some(n) = lock(&self.sub_keys).remove(sub) {
            self.less_keys(n);
        }
    }

    fn less_keys(&self, n: usize) {
        self.keys.fetch_sub(n, Ordering::Relaxed);
        self.holder.addr.keys.fetch_sub(n, Ordering::Relaxed);
        self.holder.net.keys.fetch_sub(n, Ordering::Relaxed);
    }

    fn more_keys(&self, n: usize) {
        self.keys.fetch_add(n, Ordering::Relaxed);
        self.holder.addr.keys.fetch_add(n, Ordering::Relaxed);
        self.holder.net.keys.fetch_add(n, Ordering::Relaxed);
    }

    /// Its second look of `sub` (of the REQ `gen`) waits no more (or never
    /// will); that of a REQ that replaced it stays.
    pub(crate) fn forget_look(&self, sub: &SubId, gen: u64) {
        let mut looks = lock(&self.looks);
        if looks.get(sub).is_some_and(|l| l.gen == gen) && looks.remove(sub).is_some() {
            self.looks_n.store(looks.len(), Ordering::Relaxed);
        }
    }

    /// A live frame held behind a stored answer, after its `EOSE`: as
    /// [`Shared::send_live`], but queued as a part of the answer, never
    /// refused for room (the held ones are bounded by
    /// `NET_CLIENT_QUEUE_FRAMES` and `NET_CLIENT_QUEUE_BYTES`).
    pub(crate) fn send_held(&self, id: &EventId, frame: Bytes) {
        if self.own_n.load(Ordering::Relaxed) > 0 {
            let mut own = lock(&self.own);
            if let Some(held) = own.get_mut(id) {
                held.push(frame);
                return;
            }
        }
        let _ = self.out.push(frame);
    }

    /// An event of this connection waits for its `OK`.
    fn hold_own(&self, id: EventId) {
        let mut own = lock(&self.own);
        own.entry(id).or_default();
        self.own_n.store(own.len(), Ordering::Relaxed);
    }

    /// A live frame of the event `id`: held while the `OK` of the event is
    /// not out on this connection, else sent.
    pub(crate) fn send_live(&self, id: &EventId, frame: Bytes) {
        if self.own_n.load(Ordering::Relaxed) > 0 {
            let mut own = lock(&self.own);
            if let Some(held) = own.get_mut(id) {
                held.push(frame);
                return;
            }
        }
        let _ = self.out.try_send(frame);
    }

    /// Whether a live copy of its own event `id` waits behind its `OK`.
    pub(crate) fn holds_live(&self, id: &EventId) -> bool {
        self.own_n.load(Ordering::Relaxed) > 0 && lock(&self.own).get(id).is_some_and(|f| !f.is_empty())
    }

    /// Its own event `id` waited for no more: the live frames held for its
    /// `OK` go without it.
    pub(crate) fn release_own(&self, id: &EventId) {
        let mut own = lock(&self.own);
        let held = own.remove(id);
        self.own_n.store(own.len(), Ordering::Relaxed);
        for f in held.into_iter().flatten() {
            let _ = self.out.try_send(f);
        }
    }

    /// The `OK` of the event `id`, then its live frames held behind it.
    pub(crate) fn send_ok(&self, id: &EventId, ok: Bytes) {
        let mut own = lock(&self.own);
        let held = own.remove(id);
        self.own_n.store(own.len(), Ordering::Relaxed);
        let _ = self.out.try_send(ok);
        for f in held.into_iter().flatten() {
            let _ = self.out.try_send(f);
        }
    }
}

/// A place of the waiting room of the submits, given back when dropped.
struct Seat(Arc<Relay>);

impl Seat {
    fn take(r: &Arc<Relay>) -> Option<Seat> {
        let most = r.live.get().bus.submit_waiting;
        if r.submitting.fetch_add(1, Ordering::Relaxed) >= most {
            r.submitting.fetch_sub(1, Ordering::Relaxed);
            return None;
        }
        Some(Seat(r.clone()))
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.submitting.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The frames held while a question waits for the AUTH.
struct Held {
    frames: VecDeque<Bytes>,
    bytes: usize,
    /// No challenge is out yet: the first wake sends one.
    challenge: bool,
}

/// The place of one answer in the order of a connection's answers: the
/// one before it ends (its sender dropped) before this one is sent.
pub(crate) struct Turn {
    before: Option<oneshot::Receiver<()>>,
    mine: oneshot::Sender<()>,
}

impl Turn {
    /// Waits for the answer before; this one's end is the value kept (and
    /// dropped when this answer is out).
    pub(crate) async fn wait(self) -> oneshot::Sender<()> {
        if let Some(b) = self.before {
            let _ = b.await;
        }
        self.mine
    }
}

/// The state of one connection, owned by its task.
pub struct Conn {
    id: u64,
    sh: Arc<Shared>,
    held: Option<Held>,
    /// The open syncs and the items each holds; their sum
    /// (`LIMITS_MAX_SYNC_ITEMS_PER_CONN`).
    syncs: HashMap<SubId, (vrelay_neg::Sync, usize)>,
    sync_items: usize,
    /// The answers still running (aborted when the connection ends).
    tasks: Vec<AbortHandle>,
    /// The answer of each subscription id still running: a REQ that
    /// replaces the id stops it (a review: the old filter's events and its
    /// `EOSE` went on under the id after the new REQ).
    answers: HashMap<SubId, oneshot::Sender<()>>,
    /// The end of the last answer given to a task.
    turn: Option<oneshot::Receiver<()>>,
    /// Told when the last answer given to a task has its place among
    /// `SUBS_ANSWERS_PER_CONN`: the places are taken in the order asked (a
    /// later answer that took one first would wait for its turn behind an
    /// earlier one that waits for a place: none would end).
    placed: Option<oneshot::Receiver<()>>,
}

impl Conn {
    /// The next place in the order of the answers.
    fn next_turn(&mut self) -> Turn {
        let (mine, after) = oneshot::channel();
        Turn { before: self.turn.replace(after), mine }
    }

    /// Waits until every answer given to a task is out: what is answered
    /// here comes after them.
    async fn wait_turn(&mut self) {
        if let Some(t) = self.turn.take() {
            let _ = t.await;
        }
    }

    fn keep_task(&mut self, t: AbortHandle) {
        self.tasks.retain(|t| !t.is_finished());
        self.tasks.push(t);
    }

    /// A sync ends (closed, replaced, failed): its items are given back.
    fn drop_sync(&mut self, r: &Relay, sub: &SubId) {
        if let Some((_, n)) = self.syncs.remove(sub) {
            self.sync_items = self.sync_items.saturating_sub(n);
            r.sync_items.fetch_sub(n, Ordering::Relaxed);
        }
    }
}

/// One shard of the open connections, by id.
type ConnMap = HashMap<u64, Arc<Shared>>;

/// Everything `serve` shares between its connections and its tasks.
pub struct Relay {
    pub(crate) live: Arc<Live>,
    pub(crate) me: RelayName,
    pub(crate) store: Arc<dyn Store>,
    pub(crate) bus: Arc<dyn Bus>,
    pub(crate) index: Arc<Index>,
    pub(crate) presence: Arc<Presence>,
    pub(crate) recent: Arc<Recent>,
    lists: RwLock<Arc<Lists>>,
    policy: RwLock<Arc<Settings>>,
    conns: Box<[Mutex<ConnMap>]>,
    /// The keys whose subscriptions changed, for the task that tells the
    /// bus (tasks.rs): bounded, the index is the truth.
    pub(crate) pending: Pending,
    pub(crate) acks: mpsc::UnboundedSender<AckCmd>,
    pub(crate) counters: Counters,
    rng: SystemRandom,
    /// The turns of the store of the relay: a limit that follows the store,
    /// between `SUBS_READ_CONCURRENCY_FLOOR` and `SUBS_READ_CONCURRENCY`
    /// (vrelay-store `limit.rs`).
    pub(crate) reads: Arc<Limiter>,
    /// The ids of the live events heard lately (catchup.rs).
    pub(crate) heard: Heard,
    /// What the catch-ups sent each subscription while they are under way.
    pub(crate) caught: crate::catchup::Caught,
    /// Events being handed to the queue now (`BUS_SUBMIT_WAITING`).
    submitting: AtomicUsize,
    /// More than one region with peers (`REGION_NAME`, `REGION_PEERS`): the
    /// beats, the catch-ups of region gaps and the settle (catchup.rs).
    pub(crate) regions_on: bool,
    /// When the relay started, unix ms.
    pub(crate) started_ms: u64,
    /// The regions whose last gap ended within `REGION_SETTLE_SECS`: a
    /// stored answer is also read in their datacenter ([`Relay::stored`]).
    settle: RwLock<Arc<[Arc<Settle>]>>,
    /// The reads of another datacenter for the merge of the settle at once
    /// (`SUBS_GAP_QUERIES`).
    pub(crate) remote_reads: tokio::sync::Semaphore,
    /// The second looks reading at once (`REGION_SECOND_LOOKS`).
    pub(crate) second_looks: Semaphore,
    /// The answers that may be made at once in the process
    /// (`SUBS_ANSWERS_LIVE`).
    pub(crate) answers_live: Arc<Semaphore>,
    /// The relay stops: no new event is taken.
    pub(crate) stopping: AtomicBool,
    /// The bytes of the live frames held behind the stored answers on their
    /// way (`SUBS_HELD_BYTES`).
    pub(crate) live_held: HeldTotal,
    /// The users signed in, with the endpoint and the key of the network
    /// (stats/mod.rs); `None`: a connection costs one branch for them.
    pub(crate) users: Option<Arc<Users>>,
    /// The times from an EVENT to its stored answer, with the endpoint.
    pub(crate) stored_window: Option<Arc<Window>>,
    /// The lookups of the presence of the network in flight
    /// (`PRESENCE_RECALLS`).
    recalls: Semaphore,
    /// The turns of the heavy questions (`SUBS_HEAVY_READS`; reads.rs).
    pub(crate) heavy: Arc<Semaphore>,
    /// The bytes of stored answers read and not yet queued
    /// (`SUBS_ANSWER_BYTES` and its shares, shares.rs).
    pub(crate) room: Room,
    /// The addresses and nets with a connection, and the quiet ones whose
    /// buckets are not full again (shares.rs).
    pub(crate) addrs: Addrs,
    /// The holder of the relay's own reads (the catch-up of a region).
    pub(crate) own: Holder,
    /// The items the open syncs of every connection hold
    /// (`LIMITS_MAX_SYNC_ITEMS`).
    sync_items: AtomicUsize,
    /// The rates of the signed-in keys (`LIMITS_KEY_EVENTS_*`), kept after
    /// the last connection of a key until its bucket is full again: a key
    /// that connects anew starts from what it had left.
    key_rates: Mutex<HashMap<vrelay_proto::PubKey, Arc<Mutex<Bucket>>>>,
}

/// A region whose gap ended lately (spec/cluster.md 2.6): the copies of what
/// it took during the gap may not be in this datacenter yet.
pub(crate) struct Settle {
    /// The region, and its datacenter.
    pub(crate) region: String,
    /// The window of its gaps, unix ms: from the beginning less the margin
    /// and its backlog, to the end.
    pub(crate) from_ms: u64,
    pub(crate) to_ms: u64,
    /// Not read before this (unix ms): its datacenter failed lately.
    pub(crate) unreadable_until_ms: AtomicU64,
}

impl Relay {
    pub(crate) fn new(
        live: Arc<Live>,
        me: RelayName,
        store: Arc<dyn Store>,
        bus: Arc<dyn Bus>,
        users: Option<Arc<Users>>,
        stored_window: Option<Arc<Window>>,
    ) -> (Arc<Relay>, Receivers) {
        let c = live.get();
        let (acks, acks_rx) = mpsc::unbounded_channel();
        let own_at = std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
        let own = Holder { conn: 0, out: None, addr: Arc::new(Addr::new(own_at, &c)), net: Arc::new(Addr::new(own_at, &c)) };
        let relay = Relay {
            me,
            store,
            bus,
            index: Arc::new(Index::with_indexed(c.subs.shards, c.limits.max_indexed_tags)),
            presence: Arc::new(Presence::new(&c.presence, c.presence.shards)),
            recent: Arc::new(Recent::new(&c.presence, c.limits.max_indexed_tags)),
            lists: RwLock::new(Arc::new(Lists::load(&c))),
            policy: RwLock::new(Arc::new(Settings::from_config(&c))),
            conns: (0..c.subs.shards.max(1)).map(|_| Mutex::new(HashMap::new())).collect(),
            pending: Pending::default(),
            acks,
            counters: Counters::default(),
            rng: SystemRandom::new(),
            reads: Limiter::new(LimitSettings::reads(&c)),
            heard: Heard::new(),
            caught: crate::catchup::Caught::default(),
            submitting: AtomicUsize::new(0),
            regions_on: c.region.is_on() && !c.region.peer_list().is_empty(),
            started_ms: vrelay_bus::unix_ms(),
            settle: RwLock::new(Arc::from(Vec::new())),
            remote_reads: tokio::sync::Semaphore::new(c.subs.gap_queries.max(1)),
            second_looks: Semaphore::new(c.region.second_looks.max(1)),
            answers_live: Arc::new(Semaphore::new(c.subs.answers_live.max(1))),
            stopping: AtomicBool::new(false),
            live_held: HeldTotal::default(),
            users,
            stored_window,
            recalls: Semaphore::new(c.presence.recalls.max(1)),
            heavy: Arc::new(Semaphore::new(c.subs.heavy_reads.max(1))),
            room: Room::new(c.subs.answer_bytes).waking_every(c.subs.answer_page_bytes),
            addrs: Addrs::default(),
            own,
            sync_items: AtomicUsize::new(0),
            key_rates: Mutex::new(HashMap::new()),
            live,
        };
        (Arc::new(relay), Receivers { acks: acks_rx })
    }

    /// The counters of `serve`.
    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    /// The live keys listened on, and the subscriptions of no key.
    pub fn listening(&self) -> (usize, usize) {
        (self.index.keys_len(), self.index.key_count().1)
    }

    /// What is free of `SUBS_ANSWER_BYTES` now, in bytes.
    pub fn answer_bytes_free(&self) -> usize {
        self.room.free()
    }

    /// The bytes of the room of the answers held now: of the process, and
    /// of the small pages beside it.
    pub fn answer_bytes_held(&self) -> (usize, usize) {
        self.room.held()
    }

    /// The live keys of the connections of the address of `ip` (an IPv4
    /// address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`), when one is open
    /// or kept.
    pub fn addr_keys(&self, ip: std::net::IpAddr) -> Option<usize> {
        self.addrs.keys_of(vrelay_net::addr_group(ip, u32::try_from(self.live.get().net.ip6_prefix_bits).unwrap_or(128)))
    }

    /// The keys changed and not yet told to the bus.
    pub fn nudges_pending(&self) -> usize {
        self.pending.len()
    }

    /// The items the open syncs hold now.
    pub fn sync_items(&self) -> usize {
        self.sync_items.load(Ordering::Relaxed)
    }

    /// The limit of the stored reads now.
    pub fn reads_limit(&self) -> vrelay_store::LimitState {
        self.reads.state()
    }

    /// The lists now.
    pub fn lists(&self) -> Arc<Lists> {
        self.lists.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn policy(&self) -> Arc<Settings> {
        self.policy.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// The settings changed: the policy and the admins of the lists anew.
    pub fn settings_changed(&self, c: &Config) {
        *self.policy.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(Settings::from_config(c));
        let lists = self.lists().with_admins(c);
        *self.lists.write().unwrap_or_else(|p| p.into_inner()) = Arc::new(lists);
    }

    /// Looks at the files of the lists again (blocking: a blocking task).
    pub fn refresh_lists(&self) {
        let r = self.lists().refresh();
        tracing::debug!(?r, "the lists looked at");
        self.rejudge_members();
    }

    /// A team's member removed keeps no subscription: a connection signed in
    /// with a key that is no member (nor admin) any more has each of its
    /// subscriptions closed `restricted: not a member of this server`, as
    /// its next REQ would be (vguard judged a filter only at its REQ, and a
    /// removed member heard the live events until it reconnected). Its
    /// writes are refused by the policy already. A walk of the connections,
    /// on every look at the lists (members change by the file or the API).
    pub(crate) fn rejudge_members(&self) {
        if self.policy().mode != vrelay_config::AccessMode::Team {
            return;
        }
        let lists = self.lists();
        for (conn, sh) in self.all_conns() {
            if sh.peer {
                continue;
            }
            let Some(key) = sh.session().signed_in().map(|k| k.to_hex()) else { continue };
            if lists.admits(&key) {
                continue;
            }
            let subs: Vec<SubId> = lock(&sh.subs).keys().cloned().collect();
            for sub in subs {
                {
                    let _ops = lock(&sh.ops);
                    lock(&sh.catching).remove(&sub);
                    let filters = lock(&sh.subs).remove(&sub);
                    sh.forget_keys(&sub);
                    let interest = self.index.remove(ConnId(conn), &sub);
                    self.nudge(interest, filters.is_some_and(|(f, _)| f.iter().any(keyless)));
                    sh.session().close(&sub);
                }
                add(&self.counters.members_closed);
                let why = format!("restricted: {}", words::NOT_A_MEMBER);
                let _ = sh.out.try_send(frame_bytes(&Frame::closed(&sub, why)));
            }
        }
    }

    pub(crate) fn random16(&self) -> [u8; 16] {
        let mut b = [0u8; 16];
        if self.rng.fill(&mut b).is_err() {
            vrelay_config::rare!(warn, "the random of the system failed");
        }
        b
    }

    pub(crate) fn random8(&self) -> [u8; 8] {
        let mut b = [0u8; 8];
        let _ = self.rng.fill(&mut b);
        b
    }

    fn conn_shard(&self, id: u64) -> MutexGuard<'_, ConnMap> {
        lock(&self.conns[(id % self.conns.len() as u64) as usize])
    }

    pub(crate) fn conn(&self, id: u64) -> Option<Arc<Shared>> {
        self.conn_shard(id).get(&id).cloned()
    }

    /// The `OK` of an event to the connection that sent it, and what was
    /// held behind it ([`Shared::send_ok`]).
    pub(crate) fn send_ok(&self, out: &Outbound, id: &EventId, ok: Bytes) {
        match self.conn(out.conn_id()) {
            Some(sh) => sh.send_ok(id, ok),
            None => {
                let _ = out.try_send(ok);
            }
        }
    }

    /// An event to the queue, tried again while the queue is not there (no
    /// leader of its stream, no stream found, no answer, the connection
    /// lost, a try not answered in `BUS_SUBMIT_TRY_MS`), with a wait doubled
    /// from `BUS_SUBMIT_RETRY_FIRST_MS`, within `BUS_STORED_TIMEOUT_MS`. A try again is no second job: the queue
    /// knows the id (`Nats-Msg-Id`) within its window, and one that took it
    /// already answers `Duplicate`.
    ///
    /// Also whether a try went before the answer: a `Duplicate` then may be
    /// the queue's word on that try (taken, its answer lost to the time of
    /// a try), not on an earlier copy.
    pub(crate) async fn submit(&self, e: &Event) -> (Result<Submit, BusError>, bool) {
        let c = self.live.get();
        let until = Instant::now() + c.bus.stored_timeout_ms;
        let mut delay = c.bus.submit_retry_first_ms;
        let mut again = false;
        loop {
            let left = until.saturating_duration_since(Instant::now());
            let r = match tokio::time::timeout(left.min(c.bus.submit_try_ms), self.bus.submit(e, &self.me)).await {
                Ok(r) => r,
                Err(_) => Err(BusError::Unavailable("no answer of the queue in time".into())),
            };
            match r {
                Err(BusError::Unavailable(why)) if Instant::now() + delay < until => {
                    add(&self.counters.submit_retried);
                    vrelay_config::rare!(warn, "the queue is not there, an event is handed again: {why}");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(c.bus.submit_retry_max_ms);
                    again = true;
                }
                other => return (other, again),
            }
        }
    }

    /// What the store holds of an event the queue knew (a resend within the
    /// window of the queue): `OK true "duplicate:"` when it holds the event,
    /// `OK false "replaced:"` when it holds a newer version of its address
    /// (the writer's word on the first copy); `None` when neither, or when
    /// the store did not answer: the word of its job is waited for. One
    /// read of the event by its id (two for a version): resends are rare.
    pub(crate) async fn look_stored(&self, e: &Event) -> Option<Frame> {
        add(&self.counters.resend_looked);
        let now = unix_now();
        let turn = self.reads.acquire().await.ok()?;
        let mut by_id = Filter::new();
        by_id.set_ids(Some(vec![*e.id()]));
        match turn.call(self.store.query(&by_id, 1, now)).await {
            Ok(found) if !found.is_empty() => {
                add(&self.counters.ok_duplicate);
                return Some(words::duplicate(e.id()));
            }
            Ok(_) => {}
            Err(err) => {
                vrelay_config::rare!(warn, id = %e.id(), "an event the queue knew could not be looked for in the store: {err}");
                return None;
            }
        }
        let a = e.address()?;
        let mut f = Filter::new();
        f.set_authors(Some(vec![*a.pubkey]));
        f.set_kinds(Some(vec![a.kind]));
        if e.class() == Class::Addressable {
            f.set_tag(b'd', Some(vec![a.d.to_string()])).ok()?;
        }
        let newest = turn.call(self.store.query(&f, 1, now)).await.ok()?;
        let n = newest.first()?;
        let newer = n.created_at() > e.created_at() || (n.created_at() == e.created_at() && n.id() < e.id());
        newer.then(|| {
            add(&self.counters.ok_older);
            words::older(e.id())
        })
    }

    /// How long the oldest event the queue took has waited for its
    /// writer's word, if one waits.
    pub(crate) async fn oldest_waiting(&self) -> Option<Duration> {
        let (tx, rx) = oneshot::channel();
        self.acks.send(AckCmd::Oldest(tx)).ok()?;
        rx.await.ok().flatten()
    }

    /// Its own event `id` waited for no more on the connection of `out`.
    pub(crate) fn release_own(&self, out: &Outbound, id: &EventId) {
        if let Some(sh) = self.conn(out.conn_id()) {
            sh.release_own(id);
        }
    }

    /// Every connection open now.
    pub(crate) fn all_conns(&self) -> Vec<(u64, Arc<Shared>)> {
        self.conns.iter().flat_map(|s| lock(s).iter().map(|(k, v)| (*k, v.clone())).collect::<Vec<_>>()).collect()
    }

    /// The connections signed in now and the distinct keys of them, by a
    /// walk over the connections (the endpoint without the key of the
    /// network, which keeps no map of the keys).
    pub(crate) fn signed_in_counts(&self) -> (u64, u64) {
        let mut keys = HashSet::new();
        let mut conns = 0u64;
        for (_, sh) in self.all_conns() {
            if let Some(k) = sh.session().signed_in() {
                conns += 1;
                keys.insert(*k);
            }
        }
        (conns, keys.len() as u64)
    }

    /// The buckets kept with no connection that are full again, let go:
    /// of the keys and of the addresses.
    pub(crate) fn sweep_shares(&self) {
        let at = StdInstant::now();
        lock(&self.key_rates).retain(|_, b| Arc::strong_count(b) > 1 || !lock(b).is_full(at));
        self.addrs.sweep();
    }

    /// Connections open now.
    pub fn conn_count(&self) -> usize {
        self.conns.iter().map(|s| lock(s).len()).sum()
    }

    fn nudge(&self, interest: Interest, everything: bool) {
        if !interest.is_empty() || everything {
            self.pending.add(interest, self.live.get().subs.max_keys_per_net);
        }
    }

    /// The presence beats of the authors of `f` that every relay keeps
    /// (`PRESENCE_SHARED`), into the memory of this one: a beat another
    /// relay took is answered here at once. One request for all its
    /// authors; not answered in `PRESENCE_LOOKUP_MS`, the memory of this
    /// relay answers alone.
    ///
    /// Bounded (a security review: one REQ of 240 KB asked 13 GB):
    /// at most `PRESENCE_RECALL_MAX_SUBJECTS` addresses (authors × kinds ×
    /// `d`), else this relay's memory alone; one of the `PRESENCE_RECALLS`
    /// lookups of the process and one of the `SUBS_READS_PER_CONN` of its
    /// connection, each waited for within `PRESENCE_LOOKUP_MS` at most.
    pub(crate) async fn recall_presence(&self, sh: &Shared, f: &Filter, now: u64) {
        let c = self.live.get();
        if !c.presence.shared {
            return;
        }
        let Some(authors) = f.authors() else { return };
        let kinds: Vec<u16> = match f.kinds() {
            Some(ks) => ks.iter().copied().filter(|k| self.presence.keeps(*k)).collect(),
            None => self.presence.kinds().to_vec(),
        };
        if kinds.is_empty() || authors.is_empty() {
            return;
        }
        let ds: Option<Vec<String>> = f.tag(b'd').map(|v| v.iter().map(|d| d.to_string()).collect());
        let subjects = authors.len().saturating_mul(kinds.len()).saturating_mul(ds.as_ref().map_or(1, Vec::len));
        if subjects > c.presence.recall_max_subjects {
            add(&self.counters.presence_recall_broad);
            vrelay_config::rare!(warn, subjects, "a question of presence asks more addresses than PRESENCE_RECALL_MAX_SUBJECTS: this relay's memory answers it");
            return;
        }
        let turns = tokio::time::timeout(c.presence.lookup_ms, async { (sh.recalls.acquire().await, self.recalls.acquire().await) }).await;
        let Ok((Ok(_mine), Ok(_all))) = turns else {
            add(&self.counters.presence_recall_busy);
            return;
        };
        add(&self.counters.presence_recalls);
        match self.bus.recall(authors, &kinds, ds.as_deref()).await {
            Ok(beats) => {
                add_n(&self.counters.presence_recalled, beats.len() as u64);
                for e in beats {
                    self.presence.put(Arc::new(e), now);
                }
            }
            Err(e) => {
                add(&self.counters.presence_recall_failed);
                vrelay_config::rare!(warn, "the presence every relay keeps was not read, this relay answers alone: {e}");
            }
        }
    }

    /// Whether a kind lives in the memories of the relay, never stored.
    pub(crate) fn memory_kind(&self, k: u16) -> bool {
        Class::of(k) == Class::Ephemeral || self.presence.keeps(k)
    }

    // ---- the stored answers ----

    /// The regions whose settle runs now.
    pub(crate) fn settling(&self) -> Vec<Arc<Settle>> {
        let settle = self.live.get().region.settle_secs;
        let now_ms = vrelay_bus::unix_ms();
        self
            .settle
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|s| now_ms < s.to_ms.saturating_add(u64::try_from(settle.as_millis()).unwrap_or(u64::MAX)))
            .cloned()
            .collect()
    }

    /// A gap of `region` ended (catchup.rs): its datacenter is asked beside
    /// this one's for `REGION_SETTLE_SECS`, for windows from `from_ms` less
    /// the margin and its backlog.
    pub(crate) fn settle_from(&self, region: &str, from_ms: u64, to_ms: u64, behind_ms: u64) {
        let c = self.live.get();
        let margin = u64::try_from(c.subs.gap_margin_secs.as_millis()).unwrap_or(u64::MAX).saturating_add(behind_ms);
        let settle = u64::try_from(c.region.settle_secs.as_millis()).unwrap_or(u64::MAX);
        let now_ms = vrelay_bus::unix_ms();
        let mut w = self.settle.write().unwrap_or_else(|p| p.into_inner());
        let mut from = from_ms.saturating_sub(margin);
        // A settle still running keeps its beginning.
        if let Some(old) = w.iter().find(|s| s.region == region && now_ms < s.to_ms.saturating_add(settle)) {
            from = from.min(old.from_ms);
        }
        let mut all: Vec<Arc<Settle>> = w.iter().filter(|s| s.region != region).cloned().collect();
        all.push(Arc::new(Settle { region: region.to_string(), from_ms: from, to_ms, unreadable_until_ms: AtomicU64::new(0) }));
        *w = Arc::from(all);
    }

    /// The datacenter of `region` failed a catch-up: no merge asks it for
    /// `wait`.
    pub(crate) fn unreadable(&self, region: &str, wait: Duration) {
        let until = vrelay_bus::unix_ms().saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        for s in self.settle.read().unwrap_or_else(|p| p.into_inner()).iter().filter(|s| s.region == region) {
            s.unreadable_until_ms.store(until, Ordering::Relaxed);
        }
    }

    /// The events a COUNT counts: each once over its filters.
    async fn count_of(&self, sh: &Shared, filters: &[Filter], now: u64) -> Result<u64, StoreError> {
        let cap = self.live.get().limits.max_count_limit;
        let mut ids: HashSet<EventId> = HashSet::new();
        for f in filters {
            if f.never() {
                continue;
            }
            let cap = f.limit().map_or(cap, |l| usize::try_from(l).unwrap_or(usize::MAX).min(cap));
            if cap == 0 {
                continue;
            }
            let mem_only = f.kinds().is_some_and(|ks| ks.iter().all(|k| self.memory_kind(*k)));
            let mut these: Vec<EventId> = Vec::new();
            if !mem_only {
                these.extend(self.store.items(f, cap, now).await?.into_iter().map(|(_, id)| id));
            }
            self.recall_presence(sh, f, now).await;
            these.extend(self.presence.query(f, now, cap).iter().map(|e| *e.id()));
            these.extend(self.recent.query(f, now, cap).iter().map(|e| *e.id()));
            these.truncate(cap);
            ids.extend(these);
        }
        Ok(ids.len() as u64)
    }

    /// Whether a question asks the store at all (not the memories only, not
    /// a peer's of no key).
    pub(crate) fn asks_store(&self, filters: &[Filter]) -> bool {
        filters.iter().any(|f| !f.never() && !keyless(f) && !f.kinds().is_some_and(|ks| ks.iter().all(|k| self.memory_kind(*k))))
    }

    /// A connection whose stored answer could not be read in time: closed
    /// `1013 try again later`, so the app comes back and asks again
    /// (reads.rs says why not a CLOSED).
    pub(crate) fn busy(&self, sh: &Shared, why: &str) {
        if !sh.out.is_closed() {
            add(&self.counters.closed_busy);
            vrelay_config::rare!(warn, "a connection closed to come back later: its stored answer was {why}");
            sh.out.close(close::TRY_AGAIN_LATER, "try again later");
        }
    }

    /// A stored answer that failed: the subscription ends with a CLOSED, or
    /// the connection is closed to come back later.
    pub(crate) async fn failed(&self, sh: &Shared, conn: u64, sub: &SubId, gen: u64, e: Failed) {
        let frame = match e {
            Failed::Unsupported(why) => words::unsupported(sub, &why, false),
            Failed::Busy(why) => return self.busy(sh, &why),
            Failed::Broken(other) => {
                add(&self.counters.read_failed);
                vrelay_config::rare!(warn, "a stored answer could not be read: {other}");
                words::not_read(sub, false)
            }
        };
        {
            let _ops = lock(&sh.ops);
            {
                let mut catching = lock(&sh.catching);
                if catching.get(sub).is_none_or(|c| c.gen != gen) {
                    return;
                }
                catching.remove(sub);
            }
            let filters = lock(&sh.subs).remove(sub);
            sh.forget_keys(sub);
            let interest = self.index.remove(ConnId(conn), sub);
            self.nudge(interest, filters.is_some_and(|(f, _)| f.iter().any(keyless)));
            sh.session().close(sub);
        }
        let _ = sh.out.send(frame_bytes(&frame)).await;
    }
}

/// The handler of the sockets: the relay seen from a connection.
pub struct Front(pub Arc<Relay>);

impl Front {
    /// An answer given here, after the answers still running; an `OK` (of
    /// an EVENT or an AUTH) at once.
    async fn send(c: &mut Conn, f: &Frame) {
        if matches!(f, Frame::Ok { .. }) {
            return Self::send_ok_now(c, f).await;
        }
        Self::send_bytes(c, frame_bytes(f)).await;
    }

    async fn send_bytes(c: &mut Conn, b: Bytes) {
        c.wait_turn().await;
        let _ = c.sh.out.send(b).await;
    }

    /// Ends a subscription (or a sync) of this connection without a frame.
    /// A stored answer still running is not stopped: it ends with its EOSE,
    /// as strfry's did, and nothing live is sent for it after.
    fn end_sub(&self, c: &mut Conn, sub: &SubId) {
        let r = &self.0;
        c.drop_sync(r, sub);
        let _ops = lock(&c.sh.ops);
        lock(&c.sh.catching).remove(sub);
        let filters = lock(&c.sh.subs).remove(sub);
        c.sh.forget_keys(sub);
        let interest = r.index.remove(ConnId(c.id), sub);
        r.nudge(interest, filters.is_some_and(|(f, _)| f.iter().any(keyless)));
    }

    /// One frame through the policy.
    async fn judge_one(&self, c: &mut Conn, text: Bytes) -> Flow {
        let r = &self.0;
        add(&r.counters.frames);
        let settings = r.policy();
        let lists = r.lists();
        let (action, signed_in) = {
            let sh = &c.sh;
            let mut spend = |e: &Event| Self::spend_unchecked(r, sh, e);
            let mut s = c.sh.session();
            let before = s.signed_in().is_none();
            let action = judge_with(&mut s, &settings, &lists, &text, &settings.msg, unix_now(), StdInstant::now(), &mut spend);
            // A key signed in by this frame (one a connection: the policy
            // refuses a second), for the numbers of the users.
            let signed_in = if before { s.signed_in().copied() } else { None };
            (action, signed_in)
        };
        if let Some(pk) = signed_in {
            self.signed_in(c, pk);
        }
        match action {
            Action::Reply(reply) => {
                if let Some(sub) = &reply.ends {
                    self.end_sub(c, sub);
                }
                for f in &reply.frames {
                    Self::send(c, f).await;
                }
            }
            Action::Hold { challenge } => {
                add(&r.counters.held);
                let cfg = r.live.get();
                let wait = if challenge { cfg.auth.challenge_wait_ms } else { cfg.auth.wait_ms };
                c.held = Some(Held { bytes: text.len(), frames: VecDeque::from([text]), challenge });
                c.sh.out.wake_after(wait);
            }
            Action::Close(sub) => self.end_sub(c, &sub),
            Action::CloseSync(sub) => c.drop_sync(r, &sub),
            Action::SyncMsg { sub, message } => self.sync_msg(c, sub, &message).await,
            Action::Take(e) => self.take(c, e).await,
            Action::Run(run) => match run.asked {
                Asked::Req => self.req(c, run).await,
                Asked::Count => self.count(c, run).await,
                Asked::Sync { .. } => self.sync_open(c, run).await,
            },
        }
        Flow::Continue
    }

    /// The wait is over: the held frames are judged again, in order.
    async fn release(&self, c: &mut Conn) {
        let Some(h) = c.held.take() else { return };
        c.sh.out.cancel_wake();
        c.sh.session().wait_over();
        for f in h.frames {
            self.judge_one(c, f).await;
        }
    }

    /// A REQ the policy passed. Its filters the same as one before them are
    /// asked once. The live keys it adds are bounded (a security review:
    /// `#t` × 2 000 × 200 subscriptions was millions of subscriptions of
    /// NATS from one connection; a second: 125 connections took all of
    /// `SUBS_MAX_KEYS`): a client's subscription at most
    /// `SUBS_MAX_KEYS_PER_SUB`, its connection `SUBS_MAX_KEYS_PER_CONN`
    /// (`SUBS_MAX_KEYS_PER_CONN_UNSIGNED` before a sign-in), its address
    /// and its net `SUBS_MAX_KEYS_PER_ADDR` and `SUBS_MAX_KEYS_PER_NET` (a
    /// REQ past them is `CLOSED "error: …"`), the process `SUBS_MAX_KEYS`
    /// (past it the connection is closed `1013`: the relay is full, the app
    /// comes back). The keys a connection and its address add a minute
    /// have a rate (`SUBS_KEY_CHURN_*`): past it the REQ waits, and the
    /// connection's frames with it. A connection's answers in flight wait
    /// for their place (`SUBS_ANSWERS_PER_CONN`), and its frames with them.
    async fn req(&self, c: &mut Conn, run: Run) {
        let r = &self.0;
        add(&r.counters.reqs);
        let sub = run.sub;
        let n = run.filters.len();
        let mut once = HashSet::with_capacity(n);
        let firsts: Vec<bool> = run.filters.iter().map(|f| once.insert(f)).collect();
        drop(once);
        let filters: Arc<[Filter]> = run.filters.into_iter().zip(firsts).filter(|(_, first)| *first).map(|(f, _)| f).collect();
        if filters.len() < n {
            crate::metrics::add_n(&r.counters.filters_collapsed, (n - filters.len()) as u64);
        }
        let cfg = r.live.get();
        let (keys, _) = vrelay_subs::keys_of(&filters);
        let before = lock(&c.sh.sub_keys).get(&sub).copied().unwrap_or(0);
        let mine = c.sh.keys.load(Ordering::Relaxed).saturating_sub(before).saturating_add(keys);
        let s = &cfg.subs;
        let signed = lock(&c.sh.rates).signed;
        let per_conn = if signed { s.max_keys_per_conn } else { s.max_keys_per_conn_unsigned.min(s.max_keys_per_conn) };
        let grown = |held: usize| held.saturating_sub(before).saturating_add(keys);
        let (addr, net) = (c.sh.holder.addr.keys.load(Ordering::Relaxed), c.sh.holder.net.keys.load(Ordering::Relaxed));
        let refusal = if c.sh.peer {
            None
        } else if keys > s.max_keys_per_sub {
            Some(words::TOO_MANY_KEYS_IN_ONE)
        } else if mine > per_conn {
            Some(words::TOO_MANY_KEYS)
        } else if keys > before && (grown(addr) > s.max_keys_per_addr || (c.sh.holder.net.ip.is_ipv6() && grown(net) > s.max_keys_per_net)) {
            add(&r.counters.keys_addr_refused);
            Some(words::TOO_MANY_KEYS_ADDR)
        } else {
            None
        };
        if let Some(why) = refusal {
            add(&r.counters.keys_refused);
            vrelay_config::rare!(warn, keys, "a REQ refused for its live keys: {why}");
            // As a refused replacement: the open one of the id ends.
            self.end_sub(c, &sub);
            c.sh.session().close(&sub);
            return Self::send(c, &Frame::closed(&sub, why)).await;
        }
        if r.index.keys_len().saturating_add(keys) > s.max_keys {
            add(&r.counters.keys_full);
            c.sh.session().close(&sub);
            return r.busy(&c.sh, "a REQ past SUBS_MAX_KEYS of the process");
        }
        if !c.sh.peer && keys > 0 {
            self.churn(c, keys).await;
        }
        // Its place among `SUBS_ANSWERS_PER_CONN` is waited for by its answer,
        // not here: a frame that waits is a connection not read, whose end is
        // not seen (a capacity test: 7 618 connections counted with no socket
        // open, each holding its answers and their room).
        let slots = Places { slots: c.sh.answers.clone(), live: r.answers_live.clone(), before: None, mine: None };
        if !c.sh.active.swap(true, Ordering::Relaxed) {
            self.active(c);
        }
        let everything = filters.iter().any(keyless);
        if everything {
            c.sh.everything.store(true, Ordering::Relaxed);
        }
        let gen = c.sh.gen.fetch_add(1, Ordering::Relaxed) + 1;
        // With one region too: the listen of its new keys reaches the bus a
        // moment after the answer is read (tasks.rs, `listen`), and what was
        // stored and told live meanwhile is in neither.
        let looks = !cfg.region.second_look_ms.is_zero();
        let fresh = {
            let _ops = lock(&c.sh.ops);
            let at = vrelay_bus::unix_ms();
            lock(&c.sh.catching).insert(sub.clone(), Catch::new(gen, at, &r.live_held));
            // What a catch-up sent the id before stands not for this answer.
            self.0.caught.forget(c.sh.out.conn_id(), &sub);
            let old = lock(&c.sh.subs).insert(sub.clone(), (filters.clone(), at));
            if let Some(n) = lock(&c.sh.sub_keys).insert(sub.clone(), keys) {
                c.sh.less_keys(n);
            }
            c.sh.more_keys(keys);
            if looks {
                // Before the index: every live frame it is given is noted.
                let mut l = lock(&c.sh.looks);
                l.insert(sub.clone(), Looked { gen, ..Looked::new(cfg.net.client_queue_frames) });
                c.sh.looks_n.store(l.len(), Ordering::Relaxed);
            }
            let interest = r.index.add(ConnId(c.id), sub.clone(), filters.clone());
            // A live event heard after this reached the subscription.
            let indexed_ms = vrelay_bus::unix_ms();
            let fresh = (!interest.listen.is_empty()).then_some(indexed_ms);
            r.nudge(interest, everything || old.is_some_and(|(f, _)| f.iter().any(keyless)));
            fresh
        };
        // A REQ that asks nothing stored (`limit 0`, the app's live-only
        // subscriptions) has its EOSE at once: no place, no room, no turn,
        // not behind the stored answers of its connection (a restart: the
        // cheap answers waited behind the costly ones).
        let quick = filters.iter().all(|f| f.never() || f.limit() == Some(0));
        let (turn, slots) = if quick {
            (None, None)
        } else {
            let turn = c.next_turn();
            let (placed, next) = oneshot::channel();
            (Some(turn), Some(Places { before: c.placed.replace(next), mine: Some(placed), ..slots }))
        };
        // No handle of the task is kept (a handle keeps the cell of a task
        // that ended, the size of its future: a capacity test, 14.6 KB a
        // connection at steady state): the answer ends with its connection
        // (`Outbound::closed`), or when the sender of its stop is dropped.
        c.answers.retain(|_, stop| !stop.is_closed());
        if c.answers.remove(&sub).is_some_and(|old| !old.is_closed()) {
            add(&r.counters.answers_replaced);
        }
        let (stop, stopped) = oneshot::channel();
        tokio::spawn(r.clone().answer(c.sh.clone(), c.id, sub.clone(), filters, gen, turn, fresh, slots, stopped));
        c.answers.insert(sub, stop);
    }

    /// `keys` new live keys of a connection and its address: past their
    /// rate the REQ waits for them (the attacker waits, not the others).
    async fn churn(&self, c: &Conn, keys: usize) {
        let n = keys as u64;
        let at = StdInstant::now();
        let wait = {
            let mine = lock(&c.sh.churn).wait_for(at, n);
            let addr = lock(&c.sh.holder.addr.buckets).churn.wait_for(at, n);
            mine.max(addr)
        };
        if !wait.is_zero() {
            add(&self.0.counters.keys_churn_waited);
            tokio::time::sleep(wait).await;
        }
        let at = StdInstant::now();
        lock(&c.sh.churn).spend(at, n);
        lock(&c.sh.holder.addr.buckets).churn.spend(at, n);
    }

    /// A COUNT: a peer's only (the policy refuses a client's, spec/compat.md
    /// 10), a heavy question.
    async fn count(&self, c: &mut Conn, run: Run) {
        let r = self.0.clone();
        add(&r.counters.counts);
        let sh = c.sh.clone();
        let Ok(slot) = sh.answers.clone().acquire_owned().await else { return };
        let turn = c.next_turn();
        let task = tokio::spawn(async move {
            let _slot = slot;
            let budget = vrelay_store::Budget::of_sync(&r.live.get());
            let counted = vrelay_store::budget::within(budget, r.read_heavy(&sh, || r.count_of(&sh, &run.filters, unix_now()))).await;
            let _mine = turn.wait().await;
            let frame = match counted {
                Ok(count) => Frame::Count { sub: run.sub, count },
                Err(Failed::Unsupported(why)) => words::unsupported(&run.sub, &why, false),
                Err(Failed::Busy(why)) => return r.busy(&sh, &why),
                Err(Failed::Broken(e)) => {
                    add(&r.counters.read_failed);
                    vrelay_config::rare!(warn, "a count could not be read: {e}");
                    words::not_read(&run.sub, false)
                }
            };
            let _ = sh.out.send(frame_bytes(&frame)).await;
        });
        c.keep_task(task.abort_handle());
    }

    /// A key signed in on this connection: its rate of events, shared by its
    /// connections to this process, and the numbers of the users.
    fn signed_in(&self, c: &mut Conn, pk: vrelay_proto::PubKey) {
        let r = &self.0;
        if !c.sh.peer {
            let l = &r.live.get().limits;
            // The bucket of the key: kept after its last connection until it
            // is full again, so a key that connects anew has what it left.
            let bucket = lock(&r.key_rates)
                .entry(pk)
                .or_insert_with(|| Arc::new(Mutex::new(Bucket::with_burst(u64::from(l.key_events_per_min), l.key_events_burst as u64))))
                .clone();
            let mut rates = lock(&c.sh.rates);
            rates.key = Some(bucket);
            if !rates.signed {
                rates.signed = true;
                rates.events = Bucket::with_burst(u64::from(l.events_per_min), l.events_burst as u64);
            }
        }
        if let Some(users) = &r.users {
            users.signed_in(&pk.0, c.sh.holder.addr.ip, &r.counters);
        }
    }

    /// The connection asked or wrote something past its sign-in: the first
    /// write of its key's last seen may go (stats/mod.rs).
    fn active(&self, c: &Conn) {
        let r = &self.0;
        if let (Some(users), Some(pk)) = (&r.users, c.sh.session().signed_in().copied()) {
            users.active(&pk.0, &r.counters);
        }
    }

    /// An EVENT of a client, before its id and signature are checked: every
    /// rate of [`Self::may_write`] is looked at, and one of the events of its
    /// connection and of its address (every connection of it, signed in or
    /// not) is spent. Spent whatever the signature: a flood of bad ones
    /// spends its budget, not a check of a signature each (the third
    /// security review, F-D). Past a rate: refused `rate-limited: slow
    /// down` unchecked, nothing spent.
    fn spend_unchecked(r: &Relay, sh: &Shared, e: &Event) -> bool {
        if sh.peer {
            return true;
        }
        let at = StdInstant::now();
        let bytes = e.json().len() as u64;
        let mut rates = lock(&sh.rates);
        let rates = &mut *rates;
        let mut key = rates.key.as_ref().map(|k| lock(k));
        let mut addr = lock(&sh.holder.addr.buckets);
        let ok = rates.events.has(at, 1)
            && rates.bytes.has(at, bytes)
            && key.as_mut().is_none_or(|k| k.has(at, 1))
            && addr.events.has(at, 1)
            && addr.bytes.has(at, bytes);
        if ok {
            rates.events.spend(at, 1);
            addr.events.spend(at, 1);
        } else {
            add(&r.counters.rate_limited_unchecked);
            vrelay_config::rare!(warn, "a connection writes faster than LIMITS_*EVENTS* or LIMITS_EVENT_*_BYTES: rate-limited before the check of the signature");
        }
        ok
    }

    /// Whether this connection may write `e` now (open mode or not, a peer
    /// always), its event counted already ([`Self::spend_unchecked`]): its
    /// bytes a minute, its key's events, and its address's bytes (a new
    /// connection or a throwaway key starts from what the address has
    /// left), each a bucket refilled evenly. Looked at before the check too,
    /// so a refusal here is rare (another connection of the key or the
    /// address spent them meanwhile), and costs none of these.
    fn may_write(&self, c: &Conn, e: &Event) -> bool {
        if c.sh.peer {
            return true;
        }
        let at = StdInstant::now();
        let bytes = e.json().len() as u64;
        let mut rates = lock(&c.sh.rates);
        let rates = &mut *rates;
        let mut key = rates.key.as_ref().map(|k| lock(k));
        let mut addr = lock(&c.sh.holder.addr.buckets);
        let ok = rates.bytes.has(at, bytes) && key.as_mut().is_none_or(|k| k.has(at, 1)) && addr.bytes.has(at, bytes);
        if ok {
            rates.bytes.spend(at, bytes);
            if let Some(k) = key.as_mut() {
                k.spend(at, 1);
            }
            addr.bytes.spend(at, bytes);
        }
        ok
    }

    /// The items of a sync as a REQ of its filter gives the events (a
    /// review: a group sync with a blocked member listed ids the app asked
    /// for and never received, at every sync): for a client none of a
    /// denied key or of a closed group ([`Lists::hands_out`]), read as the
    /// store's items of the filter narrowed to those keys and groups and
    /// left out; and those of the memories (presence, ephemeral) that the
    /// filter gives, as a stored answer merges them.
    async fn sync_items(&self, sh: &Shared, f: &Filter, most: usize) -> Result<Vec<(u64, EventId)>, Failed> {
        let r = &self.0;
        let now = unix_now();
        let mut items = r.read_heavy(sh, || r.store.items(f, most, now)).await?;
        let lists = r.lists();
        if !sh.peer && lists.denying() {
            let cfg = r.live.get();
            let mut gone: HashSet<EventId> = HashSet::new();
            let denied: Vec<vrelay_proto::PubKey> = lists
                .denied
                .items()
                .iter()
                .filter_map(|k| vrelay_proto::PubKey::from_hex(k))
                .filter(|k| f.authors().is_none_or(|a| a.contains(k)))
                .collect();
            for chunk in denied.chunks(cfg.limits.max_filter_authors.max(1)) {
                let mut q = f.clone();
                q.set_authors(Some(chunk.to_vec()));
                gone.extend(r.read_heavy(sh, || r.store.items(&q, most, now)).await?.into_iter().map(|(_, id)| id));
            }
            let closed: Vec<String> = lists.groups.items().into_iter().filter(|g| f.tag(b'h').is_none_or(|v| v.iter().any(|x| x.as_ref() == g.as_str()))).collect();
            for chunk in closed.chunks(cfg.limits.max_filter_tag_values.max(1)) {
                let mut q = f.clone();
                if q.set_tag(b'h', Some(chunk.to_vec())).is_ok() {
                    gone.extend(r.read_heavy(sh, || r.store.items(&q, most, now)).await?.into_iter().map(|(_, id)| id));
                }
            }
            items.retain(|(_, id)| !gone.contains(id));
        }
        let mut have: HashSet<EventId> = items.iter().map(|(_, id)| *id).collect();
        let mut memory = r.presence.query(f, now, most);
        memory.extend(r.recent.query(f, now, most));
        for e in memory {
            if (sh.peer || lists.hands_out(&e)) && have.insert(*e.id()) {
                items.push((e.created_at(), *e.id()));
            }
        }
        Ok(items)
    }

    /// A NEG-OPEN: the items of its filter, then the first answer. Awaited
    /// here: a NEG-MSG after it must find the sync open. A heavy question;
    /// its items are bounded by `LIMITS_MAX_SYNC_EVENTS`, by what is left of
    /// `LIMITS_MAX_SYNC_ITEMS_PER_CONN` on its connection and of
    /// `LIMITS_MAX_SYNC_ITEMS` in the process: past them `NEG-ERR "blocked:
    /// too many query results"`, and the app asks by a REQ.
    async fn sync_open(&self, c: &mut Conn, run: Run) {
        let r = &self.0;
        add(&r.counters.syncs);
        let Asked::Sync { message } = &run.asked else { return };
        let sub = run.sub.clone();
        c.drop_sync(r, &sub);
        let Some(f) = run.filters.first() else { return };
        let cfg = r.live.get();
        let max = cfg.limits.max_sync_events;
        let room = cfg
            .limits
            .max_sync_items_per_conn
            .saturating_sub(c.sync_items)
            .min(cfg.limits.max_sync_items.saturating_sub(r.sync_items.load(Ordering::Relaxed)));
        if room == 0 {
            return self.sync_refused(c, &sub).await;
        }
        if !c.sh.active.swap(true, Ordering::Relaxed) {
            self.active(c);
        }
        let sh = c.sh.clone();
        let most = max.min(room);
        // Its own bound of rows (`STORE_MAX_SYNC_ROWS_SCANNED`): past it the
        // sync fails, never a part of its items (it would reconcile wrong).
        let budget = vrelay_store::Budget::of_sync(&cfg);
        let read = vrelay_store::budget::within(budget, self.sync_items(&sh, f, most.saturating_add(1))).await;
        let items = match read {
            Ok(items) => items,
            Err(e) => {
                c.sh.session().close_sync(&sub);
                let frame = match e {
                    Failed::Unsupported(why) => {
                        add(&r.counters.questions_refused);
                        words::unsupported(&sub, &why, true)
                    }
                    // No turn in time: the sync is refused, not the
                    // connection (the app asks by a REQ, which waits).
                    Failed::Busy(why) => {
                        add(&r.counters.syncs_busy);
                        vrelay_config::rare!(warn, "a sync found no turn of the store in time: NEG-ERR ({why})");
                        Frame::neg_err(&sub, words::NEG_BUSY)
                    }
                    Failed::Broken(other) => {
                        add(&r.counters.read_failed);
                        vrelay_config::rare!(warn, "the items of a sync could not be read: {other}");
                        words::not_read(&sub, true)
                    }
                };
                return Self::send(c, &frame).await;
            }
        };
        if items.len() > room && room < max {
            return self.sync_refused(c, &sub).await;
        }
        let n = items.len();
        let frame_limit = cfg.net.max_frame_bytes.saturating_sub(cfg.limits.frame_overhead_bytes);
        // A million items take tens of milliseconds: off the runtime's threads.
        let message = message.clone();
        let opened = tokio::task::spawn_blocking(move || vrelay_neg::Sync::open(items, &message, frame_limit, max))
            .await
            .unwrap_or_else(|e| Err(vrelay_neg::NegError::Protocol(e.to_string())));
        match opened {
            Ok((sync, hex)) => {
                c.syncs.insert(sub.clone(), (sync, n));
                c.sync_items += n;
                r.sync_items.fetch_add(n, Ordering::Relaxed);
                Self::send_bytes(c, msg_bytes(RelayMsg::NegMsg { sub: &sub, message: &hex })).await;
            }
            Err(e) => {
                c.sh.session().close_sync(&sub);
                Self::send(c, &neg_error(&sub, &e)).await;
            }
        }
    }

    /// A sync past the items of its connection or of the process.
    async fn sync_refused(&self, c: &mut Conn, sub: &SubId) {
        add(&self.0.counters.syncs_refused);
        vrelay_config::rare!(warn, "a sync refused: its items would pass LIMITS_MAX_SYNC_ITEMS_PER_CONN or LIMITS_MAX_SYNC_ITEMS");
        c.sh.session().close_sync(sub);
        Self::send(c, &words::neg_too_many(sub)).await;
    }

    async fn sync_msg(&self, c: &mut Conn, sub: SubId, message: &str) {
        let Some((sync, _)) = c.syncs.get_mut(&sub) else {
            return Self::send(c, &words::neg_unknown(&sub)).await;
        };
        match sync.message(message) {
            Ok(hex) => {
                Self::send_bytes(c, msg_bytes(RelayMsg::NegMsg { sub: &sub, message: &hex })).await;
            }
            Err(e) => {
                if !matches!(e, vrelay_neg::NegError::BadHex(_)) {
                    c.drop_sync(&self.0, &sub);
                    c.sh.session().close_sync(&sub);
                }
                Self::send(c, &neg_error(&sub, &e)).await;
            }
        }
    }

    /// An event the policy took.
    async fn take(&self, c: &mut Conn, e: Event) {
        let r = &self.0;
        let now = unix_now();
        let e = Arc::new(e);
        let id = *e.id();
        if !self.may_write(c, &e) {
            add(&r.counters.rate_limited);
            vrelay_config::rare!(warn, "a connection writes faster than LIMITS_*EVENTS* or LIMITS_EVENT_*_BYTES: rate-limited");
            return Self::send_ok_now(c, &Frame::ok(id, false, words::SLOW_DOWN)).await;
        }
        if !c.sh.active.swap(true, Ordering::Relaxed) {
            self.active(c);
        }
        if e.class() == Class::Ephemeral {
            add(&r.counters.ephemeral);
            r.recent.put(e.clone(), now);
            return self.live_only(c, &e).await;
        }
        if r.presence.keeps(e.kind()) {
            add(&r.counters.presence);
            if r.presence.put(e.clone(), now) {
                return self.live_only(c, &e).await;
            }
            // Not newer than the one kept: as the store answers it.
            let kept = presence_of(&r.presence, &e, now);
            let frame = if kept.is_some_and(|k| k == id) { words::duplicate(&id) } else { words::older(&id) };
            return Self::send_ok_now(c, &frame).await;
        }
        if r.stopping.load(Ordering::Relaxed) {
            return Self::send_ok_now(c, &words::not_stored(&id)).await;
        }
        // The waiting room: a queue away for long costs no memory.
        let Some(seat) = Seat::take(r) else {
            add(&r.counters.submit_crowded);
            vrelay_config::rare!(warn, id = %id, "too many events wait for the queue: one refused at once");
            return Self::send_ok_now(c, &words::writer_refused(&id, vrelay_bus::words::QUEUE_FULL)).await;
        };
        c.sh.hold_own(id);
        let _ = r.acks.send(AckCmd::Wait { id, out: c.sh.out.clone() });
        let (r, out) = (r.clone(), c.sh.out.clone());
        tokio::spawn(async move {
            let (submitted, again) = r.submit(&e).await;
            drop(seat);
            let answer = match submitted {
                Ok(Submit::Queued) => {
                    add(&r.counters.submitted);
                    let _ = r.acks.send(AckCmd::Queued { id, conn: out.conn_id(), term: Term::Queued });
                    return;
                }
                // The queue knew the id: from an earlier job, which may be
                // stored, on its way, or refused by its writer (an `error:`
                // the app sends again within the window of the queue). Only
                // the store tells: what it holds is `duplicate:`, else the
                // word of that job is waited for. A try again the queue knew
                // may be this relay's own try before (its answer late): its
                // word comes here, waited for as a queued one.
                Ok(Submit::Duplicate) => {
                    if again {
                        add(&r.counters.submit_retry_known);
                    }
                    match r.look_stored(&e).await {
                        Some(frame) => frame,
                        None => {
                            add(&r.counters.resend_unknown);
                            let term = if again { Term::Queued } else { Term::Resent };
                            let _ = r.acks.send(AckCmd::Queued { id, conn: out.conn_id(), term });
                            return;
                        }
                    }
                }
                Ok(Submit::Deleted) => {
                    add(&r.counters.ok_refused);
                    words::writer_refused(&id, words::DELETED)
                }
                Err(err) => {
                    add(&r.counters.submit_failed);
                    vrelay_config::rare!(warn, id = %id, "the queue did not take an event: {err}");
                    match err {
                        BusError::Other(text) if text == vrelay_bus::words::QUEUE_FULL => words::writer_refused(&id, &text),
                        _ => words::not_stored(&id),
                    }
                }
            };
            let _ = r.acks.send(AckCmd::Cancel { id, conn: out.conn_id() });
            r.send_ok(&out, &id, frame_bytes(&answer));
        });
    }

    /// An ephemeral event or presence: to the live subjects, then `OK`, then
    /// its own live copy if it came meanwhile.
    async fn live_only(&self, c: &mut Conn, e: &Event) {
        c.sh.hold_own(*e.id());
        let frame = match self.0.bus.publish_live(e).await {
            Ok(()) => words::accepted(e.id()),
            Err(err) => {
                vrelay_config::rare!(warn, id = %e.id(), "the live bus did not take an event: {err}");
                words::not_stored(e.id())
            }
        };
        let r = &self.0;
        if r.presence.keeps(e.kind()) && r.live.get().presence.shared {
            // Before the OK: a question on another relay after it finds it.
            if let Err(err) = r.bus.remember(e, r.presence.until(e)).await {
                add(&r.counters.presence_remember_failed);
                vrelay_config::rare!(warn, id = %e.id(), "a presence beat was not kept for every relay: {err}");
            }
        }
        // Not after the stored answers still running (`send_ok_now`).
        c.sh.send_ok(e.id(), frame_bytes(&frame));
    }

    /// An `OK`, at once: not in the order of the stored answers. An `OK`
    /// answers no question (the `OK` of a stored event comes whenever its
    /// writer's word does, and the old stack's AUTH was answered by vguard
    /// ahead of strfry), and the connection is not read while a frame is
    /// handled: waiting here for the answers still running held every frame
    /// after it behind the store. A new client's AUTH and first beat come
    /// right after its ten REQs, so on a ramp its messages too waited for
    /// the store (measured in a load test: publish-OK p95 of seconds
    /// while clients were added, none at a steady state).
    async fn send_ok_now(c: &mut Conn, f: &Frame) {
        let _ = c.sh.out.send(frame_bytes(f)).await;
    }
}

/// The id of the presence kept for the address of `e`.
fn presence_of(p: &Presence, e: &Event, now: u64) -> Option<EventId> {
    let mut f = Filter::new();
    f.set_authors(Some(vec![*e.pubkey()]));
    f.set_kinds(Some(vec![e.kind()]));
    f.set_tag(b'd', Some(vec![e.d().to_string()])).ok()?;
    p.query(&f, now, usize::MAX).first().map(|k| *k.id())
}

/// The answer to a sync that failed, in strfry's words.
fn neg_error(sub: &SubId, e: &vrelay_neg::NegError) -> Frame {
    match e {
        vrelay_neg::NegError::Protocol(why) => {
            tracing::debug!(%sub, "a sync that does not read: {why}");
            words::neg_protocol(sub)
        }
        vrelay_neg::NegError::BadHex(why) => Frame::notice(format!("ERROR: negentropy error: {why}")),
        vrelay_neg::NegError::TooMany { .. } => words::neg_too_many(sub),
    }
}

/// An AUTH frame, by its verb.
fn is_auth(text: &[u8]) -> bool {
    std::str::from_utf8(text).ok().and_then(peek_verb).is_some_and(|(v, _)| v == "AUTH")
}

impl Handler for Front {
    type Conn = Conn;

    /// A stop: no new event is taken (`error:`, the app sends it again), and
    /// the events the queue took wait for their writers' words, so their
    /// OKs go out before the connections end (a review: the stop ended the
    /// connections at once and dropped them).
    async fn stopping(&self, until: Instant) {
        let r = &self.0;
        r.stopping.store(true, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        if r.acks.send(AckCmd::Drained(tx)).is_ok() && tokio::time::timeout_at(until, rx).await.is_err() {
            vrelay_config::rare!(warn, "the stop came before every event in the queue had its OK");
        }
    }

    fn open(&self, peer: &Peer, out: Outbound) -> Conn {
        let r = &self.0;
        let settings = r.policy();
        let role = match peer.role {
            NetRole::Client => Role::Client,
            NetRole::Peer => Role::Peer,
        };
        let cfg = r.live.get();
        let mut session = Session::new(role, &settings);
        if let Some(f) = session.connect(&settings, r.random16()) {
            let _ = out.try_send(frame_bytes(&f));
        }
        let (addr, net) = r.addrs.join(peer.addr, &cfg);
        let holder = Holder { conn: peer.conn_id, out: Some(out.clone()), addr, net };
        let sh = Arc::new(Shared {
            out,
            peer: role == Role::Peer,
            session: Mutex::new(session),
            ops: Mutex::new(()),
            catching: Mutex::new(HashMap::new()),
            subs: Mutex::new(HashMap::new()),
            gen: AtomicU64::new(0),
            everything: AtomicBool::new(false),
            own: Mutex::new(HashMap::new()),
            own_n: AtomicUsize::new(0),
            reads: Semaphore::new(cfg.subs.reads_per_conn.max(1)),
            recalls: Semaphore::new(cfg.subs.reads_per_conn.max(1)),
            answers: Arc::new(Semaphore::new(cfg.subs.answers_per_conn.max(1))),
            sub_keys: Mutex::new(HashMap::new()),
            keys: AtomicUsize::new(0),
            rates: Mutex::new(Rates {
                events: Bucket::with_burst(u64::from(cfg.limits.anon_events_per_min), cfg.limits.anon_events_burst as u64),
                signed: false,
                bytes: Bucket::with_burst(cfg.limits.event_rate_bytes as u64, cfg.limits.event_burst_bytes as u64),
                key: None,
            }),
            churn: Mutex::new(Bucket::with_burst(u64::from(cfg.subs.key_churn_per_min), cfg.subs.key_churn_burst as u64)),
            active: AtomicBool::new(false),
            holder,
            looks: Mutex::new(HashMap::new()),
            looks_n: AtomicUsize::new(0),
        });
        r.conn_shard(peer.conn_id).insert(peer.conn_id, sh.clone());
        Conn { id: peer.conn_id, sh, held: None, syncs: HashMap::new(), sync_items: 0, tasks: Vec::new(), answers: HashMap::new(), turn: None, placed: None }
    }

    async fn frame(&self, c: &mut Conn, text: Bytes) -> Flow {
        if c.held.is_some() {
            if is_auth(&text) {
                // The AUTH goes ahead of what waits for it; then the held
                // frames, whatever its answer.
                let flow = self.judge_one(c, text).await;
                self.release(c).await;
                return flow;
            }
            let cfg = self.0.live.get();
            let fits = c.held.as_ref().is_some_and(|h| {
                h.frames.len() < cfg.auth.max_held_frames && h.bytes.saturating_add(text.len()) <= cfg.auth.max_held_bytes
            });
            if let Some(h) = c.held.as_mut() {
                h.bytes += text.len();
                h.frames.push_back(text);
            }
            if !fits {
                self.release(c).await;
            }
            return Flow::Continue;
        }
        self.judge_one(c, text).await
    }

    fn binary(&self, c: &mut Conn) -> Flow {
        let _ = c.sh.out.try_send(frame_bytes(&words::binary_frame()));
        Flow::Continue
    }

    async fn wake(&self, c: &mut Conn) -> Flow {
        let Some(h) = c.held.as_mut() else { return Flow::Continue };
        if h.challenge {
            h.challenge = false;
            let r = &self.0;
            let settings = r.policy();
            let f = c.sh.session().challenge(&settings, r.random16());
            Self::send(c, &f).await;
            let wait = r.live.get().auth.wait_ms;
            if !wait.is_zero() {
                c.sh.out.wake_after(wait);
                return Flow::Continue;
            }
        }
        self.release(c).await;
        Flow::Continue
    }

    fn closed(&self, mut c: Conn, _end: End) {
        let r = &self.0;
        for t in std::mem::take(&mut c.tasks) {
            t.abort();
        }
        r.sync_items.fetch_sub(c.sync_items, Ordering::Relaxed);
        // The rate of its key, when no other connection of it is open, is
        // kept until it is full again (a new connection of the key does
        // not start from a full bucket); past `NET_MAX_CONNECTIONS` kept, gone.
        let key = lock(&c.sh.rates).key.take();
        if let Some(k) = key {
            let mut rates = lock(&r.key_rates);
            if let Some(pk) = c.sh.session().signed_in().copied() {
                let last = rates.get(&pk).is_some_and(|b| Arc::ptr_eq(b, &k) && Arc::strong_count(b) <= 2);
                if last && (lock(&k).is_full(StdInstant::now()) || rates.len() > r.live.get().net.max_connections) {
                    rates.remove(&pk);
                }
            }
        }
        let interest = {
            let _ops = lock(&c.sh.ops);
            lock(&c.sh.sub_keys).clear();
            let held = c.sh.keys.swap(0, Ordering::Relaxed);
            c.sh.holder.addr.keys.fetch_sub(held, Ordering::Relaxed);
            c.sh.holder.net.keys.fetch_sub(held, Ordering::Relaxed);
            r.index.remove_conn(ConnId(c.id))
        };
        r.addrs.leave(&c.sh.holder.addr, &c.sh.holder.net, &r.live.get());
        r.nudge(interest, c.sh.everything.load(Ordering::Relaxed));
        r.conn_shard(c.id).remove(&c.id);
        if let Some(users) = &r.users {
            let key = c.sh.session().signed_in().copied();
            if let Some(pk) = key {
                users.closed(&pk.0, &r.counters);
            }
        }
    }
}
