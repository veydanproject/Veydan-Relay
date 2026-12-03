// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A bus in memory, for the tests of the other crates: the promises of the
//! NATS bus (see the crate's documentation) in a few lines, one process.
//!
//! Compiled only with the feature `memory` (or in this crate's own tests);
//! the program does not turn it on, and with resolver 2 the feature a
//! dev-dependency turns on stays out of a normal build. So the release
//! binary has no way to it.
//!
//! What differs from NATS: a deleted id is kept for the life of the bus
//! ([`Bus::gone`], its term not counted; a submit of the same id again is
//! `Duplicate` within `BUS_DEDUP_WINDOW_SECS`, as in NATS); a dropped job
//! comes again at once (NATS: at once too, by a `-NAK`, or after the ack
//! wait when the writer died); there is no connection to
//! lose, so [`Gaps::reconnects`] grows only by
//! [`MemoryBus::simulate_reconnect`]. The time of a job is this machine's
//! clock, never twice the same. Every `jobs` of one part is a writer of it:
//! they share its window, as the writers of a consumer of NATS do. Two
//! buses [`MemoryBus::join`]ed are two regions: what one tells out comes to
//! the writers of the other at once (NATS: by the sources of its inbox).
//! Two buses [`MemoryBus::link`]ed share their live events and their beats
//! (NATS: the leaf link), until the [`Link`] is cut. A bus is the NATS of
//! its region and the connections of its relay: its NATS can go down and
//! come back ([`MemoryBus::simulate_nats_down`], each sender in a new
//! session), its relay's live connection be lost and back, and relays start
//! and stop beating on it.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::{mpsc, watch, Notify};
use vrelay_proto::{Event, EventId, LiveKey, PubKey};

use crate::regions::{BeatId, RegionWatch};

/// A sender of beats no other of this process has.
fn new_sender() -> BeatId {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    BeatId { sender: NEXT.fetch_add(1, Ordering::Relaxed), epoch: 0, seq: 0 }
}
use crate::{words, Ack, Bus, BusError, Done, Gaps, GoneNotice, Job, JobInfo, Outcome, RelayName, RemoteJob, Settings, Submit};

pub struct MemoryBus {
    shared: Arc<Shared>,
}

struct Shared {
    partitions: u32,
    window: usize,
    max_deliver: u32,
    queue_events: usize,
    state: Mutex<State>,
    gaps: Arc<watch::Sender<Gaps>>,
    /// The name of the region, once joined to another.
    name: Mutex<Option<String>>,
    /// `REGION_BEAT_MS`, `REGION_SILENCE_MS` and `REGION_MAX_SENDERS` of the settings, if any.
    beat_times: Option<(Duration, Duration, usize)>,
    /// The beats of the regions linked ([`MemoryBus::link`]), from `live`.
    watch: OnceLock<Arc<RegionWatch>>,
    /// Beats published ([`Bus::beat`]).
    beats: AtomicU64,
    /// Who beats on this bus: each `beat` is one of each of them
    /// ([`MemoryBus::simulate_new_relay`]).
    senders: Mutex<Vec<BeatId>>,
    /// The NATS of this region is down ([`MemoryBus::simulate_nats_down`]):
    /// what is published is lost, and no beat is sent.
    down: AtomicBool,
    /// The live connection of the relay of this bus is lost
    /// ([`MemoryBus::simulate_live_lost`]): nothing comes to it, and since
    /// when (unix ms).
    live_down: AtomicBool,
    lost_at: AtomicU64,
    /// Beats as the build before sent them: the backlog alone, no header.
    old_beats: AtomicBool,
    /// After a reconnect, the live subscriptions are held by the server
    /// this much later (ms; [`MemoryBus::simulate_resubscribe_after`]).
    resub_ms: AtomicU64,
    /// After its NATS is back, the live events of this bus cross the link
    /// this much later (ms) than its beats
    /// ([`MemoryBus::simulate_interest_lag`]), and from when (unix ms).
    lag_ms: AtomicU64,
    cross_from_ms: AtomicU64,
    /// The live publishes are held by the client of the writer
    /// ([`MemoryBus::simulate_publishes_held`]), and those held.
    holding: AtomicBool,
    held: Mutex<Vec<Event>>,
    /// `LIMITS_MAX_INDEXED_TAGS` of the settings (none: every served tag).
    max_indexed: usize,
    /// `BUS_DEDUP_WINDOW_SECS` (µs; none: the life of the bus).
    dedup_us: AtomicU64,
    /// The publishes NATS would make of the live events
    /// ([`crate::subject::published`]), and the subjects the lookups of
    /// presence asked, all and the most of one.
    live_publishes: AtomicU64,
    recall_subjects: AtomicU64,
    recall_most_subjects: AtomicU64,
}

#[derive(Default)]
struct State {
    parts: Vec<Part>,
    /// The ids submitted, and when (unix µs): a submit of one again within
    /// `BUS_DEDUP_WINDOW_SECS` is `Duplicate`, as JetStream's window of
    /// `Nats-Msg-Id` (a review: kept for the life of the bus, the tests never
    /// saw a resend after a refused job become a new job).
    submitted: HashMap<EventId, u64>,
    /// The size of `submitted` at which the ids past the window go.
    prune_at: usize,
    gone: HashSet<EventId>,
    /// The time of the last job taken, so that no two are the same.
    last_us: u64,
    /// The place of the last job taken.
    last_seq: u64,
    acks: HashMap<RelayName, mpsc::Sender<Ack>>,
    listened: HashSet<LiveKey>,
    all: bool,
    live: Option<mpsc::Sender<Arc<Event>>>,
    /// The presence beats remembered for every relay: the last of each
    /// address, and the second it goes.
    remembered: HashMap<(PubKey, u16, String), (Event, u64)>,
    /// The buses of the other regions ([`MemoryBus::join`]).
    peers: Vec<Weak<Shared>>,
    /// The buses of the regions linked live ([`MemoryBus::link`]), and
    /// whether that link is cut.
    linked: Vec<(Weak<Shared>, Arc<AtomicBool>)>,
    /// What the other regions told, not yet in a writer's hands.
    inbox: VecDeque<Tell>,
    inbox_notify: Arc<Notify>,
}

/// What another region told, in the inbox of this one.
struct Tell {
    what: TellWhat,
    from: String,
    deliveries: u32,
    /// When it came, and the place of the next job then: what it waits for
    /// is every job before.
    at_us: u64,
    seq: u64,
}

#[derive(Clone)]
enum TellWhat {
    Deletion(Box<Event>),
    Gone(EventId, Option<Duration>),
}

#[derive(Default)]
struct Part {
    queue: VecDeque<Entry>,
    /// The places of the jobs of the part in a writer's hands.
    in_hand: BTreeSet<u64>,
    notify: Arc<Notify>,
}

struct Entry {
    event: Event,
    from: RelayName,
    deliveries: u32,
    queued_at_us: u64,
    seq: u64,
}

/// Microseconds in a second.
const MICROS: u64 = 1_000_000;

fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX)).unwrap_or(0)
}

impl MemoryBus {
    /// The bus of `settings`: its parts, window, `max_deliver` and `queue_events`.
    /// With `REGION_*` set, the beat and the silence of the regions too.
    pub fn new(settings: &Settings) -> MemoryBus {
        let mut bus = MemoryBus::with(settings.partitions, settings.window, settings.max_deliver, settings.queue_events);
        if let Some(shared) = Arc::get_mut(&mut bus.shared) {
            shared.max_indexed = settings.max_indexed;
            shared.dedup_us = AtomicU64::new(u64::try_from(settings.duplicate_window.as_micros()).unwrap_or(u64::MAX));
            if let Some(r) = &settings.regions {
                shared.beat_times = Some((r.beat, r.silence, r.max_senders));
            }
        }
        bus
    }

    pub fn with(partitions: u32, window: u32, max_deliver: u32, queue_events: usize) -> MemoryBus {
        let partitions = partitions.max(1);
        let state = State { parts: (0..partitions).map(|_| Part::default()).collect(), ..State::default() };
        MemoryBus {
            shared: Arc::new(Shared {
                partitions,
                window: usize::try_from(window.max(1)).unwrap_or(usize::MAX),
                max_deliver,
                queue_events: queue_events.max(1),
                state: Mutex::new(state),
                gaps: Arc::new(watch::channel(Gaps::default()).0),
                name: Mutex::new(None),
                beat_times: None,
                watch: OnceLock::new(),
                beats: AtomicU64::new(0),
                senders: Mutex::new(vec![new_sender()]),
                down: AtomicBool::new(false),
                live_down: AtomicBool::new(false),
                lost_at: AtomicU64::new(0),
                old_beats: AtomicBool::new(false),
                resub_ms: AtomicU64::new(0),
                lag_ms: AtomicU64::new(0),
                cross_from_ms: AtomicU64::new(0),
                holding: AtomicBool::new(false),
                held: Mutex::new(Vec::new()),
                max_indexed: usize::MAX,
                dedup_us: AtomicU64::new(u64::MAX),
                live_publishes: AtomicU64::new(0),
                recall_subjects: AtomicU64::new(0),
                recall_most_subjects: AtomicU64::new(0),
            }),
        }
    }

    /// As if the connection to the bus came back: lost since
    /// [`MemoryBus::simulate_live_lost`], or now.
    pub fn simulate_reconnect(&self) {
        let now = crate::unix_ms();
        let was_down = self.shared.live_down.load(Ordering::SeqCst);
        let from = if was_down { self.shared.lost_at.load(Ordering::SeqCst) } else { now };
        let resub = Duration::from_millis(self.shared.resub_ms.load(Ordering::SeqCst));
        // As the live side tells it: back, its subscriptions sent; held by
        // the server only `resub` later (nothing comes meanwhile).
        if resub.is_zero() {
            self.shared.live_down.store(false, Ordering::SeqCst);
        }
        let mut told = 0;
        self.shared.gaps.send_modify(|g| {
            g.told(true, from);
            told = g.reconnects;
            if resub.is_zero() {
                g.resubscribed = g.reconnects;
                g.resubscribed_ms = now;
            }
        });
        if let Some(w) = self.shared.watch.get() {
            w.back(from);
        }
        if !resub.is_zero() {
            let shared = self.shared.clone();
            tokio::spawn(async move {
                tokio::time::sleep(resub).await;
                shared.live_down.store(false, Ordering::SeqCst);
                shared.gaps.send_modify(|g| {
                    g.resubscribed = g.resubscribed.max(told);
                    g.resubscribed_ms = crate::unix_ms();
                });
            });
        }
    }

    /// From now, after each reconnect the live subscriptions are held by
    /// the server `d` later: what is published meanwhile is not heard, and
    /// [`Gaps::resubscribed`] is told then.
    pub fn simulate_resubscribe_after(&self, d: Duration) {
        self.shared.resub_ms.store(u64::try_from(d.as_millis()).unwrap_or(u64::MAX), Ordering::SeqCst);
    }

    /// From now, after each restart of its NATS the interest of the other
    /// regions comes back `d` after the link: their beats cross at once,
    /// the live events of this bus only then.
    pub fn simulate_interest_lag(&self, d: Duration) {
        self.shared.lag_ms.store(u64::try_from(d.as_millis()).unwrap_or(u64::MAX), Ordering::SeqCst);
    }

    /// As if the connection of the writer to NATS were lost while the
    /// relay's is up: what it publishes live is held by its client (it is
    /// stored all the same), until [`MemoryBus::simulate_publishes_sent`].
    pub fn simulate_publishes_held(&self) {
        self.shared.holding.store(true, Ordering::SeqCst);
    }

    /// The writer's connection is back: what its client held goes out now,
    /// late (heard where it is listened to).
    pub fn simulate_publishes_sent(&self) {
        self.shared.holding.store(false, Ordering::SeqCst);
        let held = std::mem::take(&mut *self.shared.held.lock().unwrap_or_else(|e| e.into_inner()));
        for e in held {
            self.shared.hear_live(&e);
            for p in self.linked() {
                p.hear_live(&e);
            }
        }
    }

    /// As if the live connection of the relay were lost (until
    /// [`MemoryBus::simulate_reconnect`]): no live event and no beat comes
    /// to it, and the beats of the other regions are not judged meanwhile.
    pub fn simulate_live_lost(&self) {
        if !self.shared.live_down.swap(true, Ordering::SeqCst) {
            self.shared.lost_at.store(crate::unix_ms(), Ordering::SeqCst);
        }
        if let Some(w) = self.shared.watch.get() {
            w.lost();
        }
    }

    /// As if the NATS of this region went down (until
    /// [`MemoryBus::simulate_nats_up`]): what is published live is lost, no
    /// beat goes out (a client of NATS holds them, and they come whole after,
    /// in the session before), and the live connection of its relay is lost.
    pub fn simulate_nats_down(&self) {
        self.shared.down.store(true, Ordering::SeqCst);
        self.simulate_live_lost();
    }

    /// Its NATS is back: every client of it is in a new session (the beats
    /// tell it), and its relay's live connection comes back.
    pub fn simulate_nats_up(&self) {
        for s in self.shared.senders.lock().unwrap_or_else(|e| e.into_inner()).iter_mut() {
            s.epoch += 1;
        }
        let lag = self.shared.lag_ms.load(Ordering::SeqCst);
        self.shared.cross_from_ms.store(crate::unix_ms().saturating_add(lag), Ordering::SeqCst);
        self.shared.down.store(false, Ordering::SeqCst);
        self.simulate_reconnect();
    }

    /// The relays of this region beat as the build before did (no
    /// [`crate::regions::BEAT_HEADER`]: who beats is not told).
    pub fn simulate_previous_build(&self) {
        self.shared.old_beats.store(true, Ordering::SeqCst);
    }

    /// One more relay of this region beats from now (a `serve` started).
    pub fn simulate_new_relay(&self) {
        self.shared.senders.lock().unwrap_or_else(|e| e.into_inner()).push(new_sender());
    }

    /// The relay that beat first on this bus beats no more (it stopped, no
    /// goodbye); the others go on.
    pub fn simulate_relay_gone(&self) {
        let mut s = self.shared.senders.lock().unwrap_or_else(|e| e.into_inner());
        if s.len() > 1 {
            s.remove(0);
        }
    }

    /// The leaf link of two regions: a live event
    /// published on one reaches the relay of the other where it listens to
    /// one of its keys, and the beats of each ([`Bus::beat`]) reach the
    /// other, while the link is not [`Link::cut`]. The names are the
    /// regions', as [`MemoryBus::join`] takes them. Before `live` of either:
    /// a bus made of settings with `REGION_*` judges the beats from its
    /// `live` on.
    pub fn link(a: &MemoryBus, name_a: &str, b: &MemoryBus, name_b: &str) -> Link {
        let cut = Arc::new(AtomicBool::new(false));
        a.shared.lock().linked.push((Arc::downgrade(&b.shared), cut.clone()));
        b.shared.lock().linked.push((Arc::downgrade(&a.shared), cut.clone()));
        a.shared.name.lock().unwrap_or_else(|e| e.into_inner()).replace(name_a.to_string());
        b.shared.name.lock().unwrap_or_else(|e| e.into_inner()).replace(name_b.to_string());
        Link { cut }
    }

    /// The buses linked to this one, the link not cut.
    fn linked(&self) -> Vec<Arc<Shared>> {
        self.shared.lock().linked.iter().filter(|(_, cut)| !cut.load(Ordering::SeqCst)).filter_map(|(p, _)| p.upgrade()).collect()
    }

    /// As if the connection of the queue and the answers came back.
    pub fn simulate_answers_lost(&self) {
        self.shared.gaps.send_modify(|g| g.answers_lost += 1);
    }

    /// Two regions: what each tells out ([`Bus::tell_out`]) comes to the
    /// other's writers ([`Bus::remote_jobs`]), and a lookup of presence on
    /// one finds the beats of both. `name_a` and `name_b` are the regions,
    /// as their messages name them.
    pub fn join(a: &MemoryBus, name_a: &str, b: &MemoryBus, name_b: &str) {
        a.shared.lock().peers.push(Arc::downgrade(&b.shared));
        b.shared.lock().peers.push(Arc::downgrade(&a.shared));
        a.shared.name.lock().unwrap_or_else(|e| e.into_inner()).replace(name_a.to_string());
        b.shared.name.lock().unwrap_or_else(|e| e.into_inner()).replace(name_b.to_string());
    }

    /// The beats published on this bus ([`Bus::beat`]).
    pub fn beats_published(&self) -> u64 {
        self.shared.beats.load(Ordering::Relaxed)
    }

    /// The publishes NATS would have made of the live events so far.
    pub fn live_publishes(&self) -> u64 {
        self.shared.live_publishes.load(Ordering::Relaxed)
    }

    /// The subjects the lookups of presence asked so far, and the most one
    /// lookup asked.
    pub fn recall_subjects(&self) -> (u64, u64) {
        (self.shared.recall_subjects.load(Ordering::Relaxed), self.shared.recall_most_subjects.load(Ordering::Relaxed))
    }

    /// The live keys listened on now (a subscription of NATS each).
    pub fn listening(&self) -> usize {
        self.shared.lock().listened.len()
    }

    /// What waits in the inbox of the region, not in a writer's hands.
    pub fn remote_pending(&self) -> usize {
        self.shared.lock().inbox.len()
    }

    /// Jobs waiting in a part, and how many are in a writer's hands.
    pub fn pending(&self, part: u32) -> (usize, usize) {
        let st = self.shared.lock();
        st.parts.get(part as usize).map_or((0, 0), |p| (p.queue.len(), p.in_hand.len()))
    }
}

/// The leaf link of two buses in memory ([`MemoryBus::link`]).
pub struct Link {
    cut: Arc<AtomicBool>,
}

impl Link {
    /// Nothing crosses from now: neither live events nor beats.
    pub fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
    }

    /// The link is back.
    pub fn mend(&self) {
        self.cut.store(false, Ordering::SeqCst);
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A live event to the relay of this bus, if it listens to one of its keys.
    fn hear_live(&self, event: &Event) {
        if self.live_down.load(Ordering::SeqCst) {
            return;
        }
        let tx = {
            let st = self.lock();
            // The keys NATS would carry it under: its author, its id and its
            // served tags (`crate::subject::published`).
            let heard = st.all
                || st.listened.contains(&LiveKey::Author(*event.pubkey()))
                || st.listened.contains(&LiveKey::Id(*event.id()))
                || crate::subject::tag_keys(event, self.max_indexed).iter().any(|k| st.listened.contains(k));
            if !heard {
                return;
            }
            st.live.clone()
        };
        if let Some(tx) = tx {
            if let Err(mpsc::error::TrySendError::Full(_)) = tx.try_send(Arc::new(event.clone())) {
                self.gaps.send_modify(|g| {
                    g.told(false, crate::unix_ms());
                });
            }
        }
    }

    fn answer(&self, to: &RelayName, ack: Ack) {
        let tx = self.lock().acks.get(to).cloned();
        if let Some(tx) = tx {
            let _ = tx.try_send(ack);
        }
    }

    /// Takes the next entry of a part, unless its window is full.
    fn take(&self, part: usize) -> Option<(Entry, u64)> {
        let mut st = self.lock();
        let p = &mut st.parts[part];
        if p.in_hand.len() >= self.window {
            return None;
        }
        let e = p.queue.pop_front()?;
        p.in_hand.insert(e.seq);
        Some((e, p.queue.len() as u64))
    }

    /// The job at `seq` is out of hand; `back` goes first in its part again.
    fn release(&self, part: usize, seq: u64, back: Option<Entry>) {
        let notify = {
            let mut st = self.lock();
            let p = &mut st.parts[part];
            p.in_hand.remove(&seq);
            if let Some(e) = back {
                p.queue.push_front(e);
            }
            p.notify.clone()
        };
        notify.notify_waiters();
    }
}

struct MemoryDone {
    shared: Arc<Shared>,
    part: usize,
    entry: Option<Entry>,
}

#[async_trait]
impl Done for MemoryDone {
    async fn done(mut self: Box<Self>, outcome: Outcome) -> Result<(), BusError> {
        if let Some(e) = self.entry.take() {
            self.shared.answer(&e.from, Ack { id: *e.event.id(), outcome });
            self.shared.release(self.part, e.seq, None);
        }
        Ok(())
    }
}

impl Drop for MemoryDone {
    fn drop(&mut self) {
        if let Some(e) = self.entry.take() {
            self.shared.release(self.part, e.seq, Some(e));
        }
    }
}

async fn pump(shared: Arc<Shared>, part: usize, tx: mpsc::Sender<Job>) {
    loop {
        // Room for the job first: nothing is taken for a writer that left.
        let Ok(permit) = tx.reserve().await else {
            return;
        };
        let notify = shared.lock().parts[part].notify.clone();
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let (mut e, pending) = match shared.take(part) {
            Some(taken) => taken,
            None => {
                tokio::select! {
                    _ = &mut notified => {}
                    _ = tx.closed() => return,
                }
                continue;
            }
        };
        e.deliveries += 1;
        if e.deliveries > shared.max_deliver {
            tracing::error!(
                id = %e.event.id(), part, deliveries = e.deliveries - 1,
                "a job of the queue was given {} times and never finished: dropped, its relay told", e.deliveries - 1
            );
            shared.answer(&e.from, Ack { id: *e.event.id(), outcome: Outcome::Refused(words::POISONED.into()) });
            shared.release(part, e.seq, None);
            continue;
        }
        let info = JobInfo {
            attempt: e.deliveries,
            pending,
            queued_at_us: e.queued_at_us,
            part: u32::try_from(part).unwrap_or(u32::MAX),
            seq: e.seq,
            remote: false,
        };
        let job = Job {
            event: e.event.clone(),
            from: e.from.clone(),
            info,
            done: Box::new(MemoryDone { shared: shared.clone(), part, entry: Some(e) }),
        };
        // Dropped with the channel unread, the job is first in its part
        // again (and counts as given, as in NATS).
        permit.send(job);
    }
}

/// What another region told, in a writer's hands; dropped without `done`,
/// it is first in the inbox again.
struct MemoryRemoteDone {
    shared: Arc<Shared>,
    tell: Option<Tell>,
}

#[async_trait]
impl Done for MemoryRemoteDone {
    async fn done(mut self: Box<Self>, _outcome: Outcome) -> Result<(), BusError> {
        self.tell = None;
        Ok(())
    }
}

impl Drop for MemoryRemoteDone {
    fn drop(&mut self) {
        if let Some(t) = self.tell.take() {
            let notify = {
                let mut st = self.shared.lock();
                st.inbox.push_front(t);
                st.inbox_notify.clone()
            };
            notify.notify_waiters();
        }
    }
}

async fn remote_pump(shared: Arc<Shared>, tx: mpsc::Sender<RemoteJob>) {
    loop {
        let Ok(permit) = tx.reserve().await else {
            return;
        };
        let notify = shared.lock().inbox_notify.clone();
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let taken = {
            let mut st = shared.lock();
            st.inbox.pop_front().map(|t| (t, st.inbox.len() as u64))
        };
        let Some((mut t, pending)) = taken else {
            tokio::select! {
                _ = &mut notified => {}
                _ = tx.closed() => return,
            }
            continue;
        };
        t.deliveries += 1;
        if t.deliveries > shared.max_deliver {
            tracing::error!(from = %t.from, "a message of the inbox of the region was given {} times and never finished: dropped", t.deliveries - 1);
            continue;
        }
        let what = t.what.clone();
        let (from, info) = (t.from.clone(), JobInfo { attempt: t.deliveries, pending, queued_at_us: t.at_us, part: 0, seq: t.seq, remote: true });
        let done = Box::new(MemoryRemoteDone { shared: shared.clone(), tell: Some(t) });
        permit.send(match what {
            TellWhat::Deletion(event) => RemoteJob::Deletion(Box::new(Job { event: *event, from: RelayName(from.into()), info, done })),
            TellWhat::Gone(id, term) => RemoteJob::Gone(GoneNotice { id, term, from, done }),
        });
    }
}

#[async_trait]
impl Bus for MemoryBus {
    async fn submit(&self, event: &Event, from: &RelayName) -> Result<Submit, BusError> {
        let part = event.routing_key().part(self.shared.partitions) as usize;
        let notify = {
            let mut st = self.shared.lock();
            // As JetStream: the deleted ids before the window.
            if st.gone.contains(event.id()) {
                return Ok(Submit::Deleted);
            }
            let window = self.shared.dedup_us.load(Ordering::Relaxed);
            let t = now_us();
            if st.submitted.get(event.id()).is_some_and(|at| t.saturating_sub(*at) < window) {
                return Ok(Submit::Duplicate);
            }
            st.submitted.insert(*event.id(), t);
            if st.submitted.len() >= st.prune_at {
                st.submitted.retain(|_, at| t.saturating_sub(*at) < window);
                st.prune_at = 2 * st.submitted.len() + 1;
            }
            let at = now_us().max(st.last_us + 1);
            st.last_us = at;
            st.last_seq += 1;
            let seq = st.last_seq;
            let p = &mut st.parts[part];
            p.queue.push_back(Entry { event: event.clone(), from: from.clone(), deliveries: 0, queued_at_us: at, seq });
            p.notify.clone()
        };
        notify.notify_waiters();
        Ok(Submit::Queued)
    }

    async fn gone(&self, id: &EventId, _term: Option<Duration>) -> Result<(), BusError> {
        self.shared.lock().gone.insert(*id);
        Ok(())
    }

    async fn acks(&self, me: &RelayName) -> Result<mpsc::Receiver<Ack>, BusError> {
        let (tx, rx) = mpsc::channel(self.shared.queue_events);
        self.shared.lock().acks.insert(me.clone(), tx);
        Ok(rx)
    }

    async fn publish_live(&self, event: &Event) -> Result<(), BusError> {
        let n = crate::subject::published("-", crate::subject::STORED, event, self.shared.max_indexed).len();
        self.shared.live_publishes.fetch_add(n as u64, Ordering::Relaxed);
        if self.shared.holding.load(Ordering::SeqCst) {
            // The client of the writer holds it while its connection is
            // lost, and sends it when it is back.
            self.shared.held.lock().unwrap_or_else(|e| e.into_inner()).push(event.clone());
            return Ok(());
        }
        if self.shared.down.load(Ordering::SeqCst) {
            // Taken by the client, lost with the server.
            return Ok(());
        }
        self.shared.hear_live(event);
        // Across the leaf link, where the other side listens (and its
        // interest is back after a restart of this NATS).
        if crate::unix_ms() < self.shared.cross_from_ms.load(Ordering::SeqCst) {
            return Ok(());
        }
        for p in self.linked() {
            p.hear_live(event);
        }
        Ok(())
    }

    async fn beat(&self, behind: Duration) -> Result<(), BusError> {
        self.shared.beats.fetch_add(1, Ordering::Relaxed);
        let Some(name) = self.shared.name.lock().unwrap_or_else(|e| e.into_inner()).clone() else { return Ok(()) };
        if self.shared.down.load(Ordering::SeqCst) {
            return Ok(());
        }
        let text = behind.as_millis().to_string();
        let ids: Vec<BeatId> = self
            .shared
            .senders
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter_mut()
            .map(|s| {
                s.seq += 1;
                *s
            })
            .collect();
        // Heard here too, as this region's NATS gives it back; by a relay
        // whose live connection is up.
        let linked = self.linked();
        let hearers = std::iter::once(&self.shared).chain(linked.iter()).filter(|s| !s.live_down.load(Ordering::SeqCst));
        let old = self.shared.old_beats.load(Ordering::SeqCst);
        for to in hearers {
            if let Some(w) = to.watch.get() {
                for id in &ids {
                    w.heard(&name, text.as_bytes(), (!old).then(|| id.text()).as_deref().map(str::as_bytes));
                }
            }
        }
        Ok(())
    }

    async fn remember(&self, event: &Event, until: u64) -> Result<(), BusError> {
        let key = (*event.pubkey(), event.kind(), event.d().to_string());
        // As the stream: the last one put of an address.
        self.shared.lock().remembered.insert(key, (event.clone(), until));
        Ok(())
    }

    async fn recall(&self, authors: &[PubKey], kinds: &[u16], ds: Option<&[String]>) -> Result<Vec<Event>, BusError> {
        let n = (authors.len() * kinds.len() * ds.map_or(1, <[String]>::len)) as u64;
        self.shared.recall_subjects.fetch_add(n, Ordering::Relaxed);
        self.shared.recall_most_subjects.fetch_max(n, Ordering::Relaxed);
        let now = now_us() / MICROS;
        let of = |shared: &Shared| {
            let mut st = shared.lock();
            st.remembered.retain(|_, (_, until)| *until > now);
            st.remembered
                .iter()
                .filter(|((pk, k, d), _)| authors.contains(pk) && kinds.contains(k) && ds.is_none_or(|ds| ds.contains(d)))
                .map(|(_, (e, _))| e.clone())
                .collect::<Vec<_>>()
        };
        // Every region's, as the stream that sources the others' (the
        // caller keeps the newest of an address).
        let peers: Vec<Arc<Shared>> = self.shared.lock().peers.iter().filter_map(Weak::upgrade).collect();
        let mut out = of(&self.shared);
        for p in &peers {
            out.extend(of(p));
        }
        Ok(out)
    }

    async fn tell_out(&self, deletion: Option<&Event>, gone: &[(EventId, Option<Duration>)]) -> Result<(), BusError> {
        let (peers, from) = {
            let st = self.shared.lock();
            (st.peers.iter().filter_map(Weak::upgrade).collect::<Vec<_>>(), self.shared.name.lock().unwrap_or_else(|e| e.into_inner()).clone())
        };
        let from = from.unwrap_or_default();
        let mut what: Vec<TellWhat> = gone.iter().map(|(id, term)| TellWhat::Gone(*id, *term)).collect();
        what.extend(deletion.map(|e| TellWhat::Deletion(Box::new(e.clone()))));
        for p in peers {
            let notify = {
                let mut st = p.lock();
                let (at_us, seq) = (now_us().max(st.last_us), st.last_seq + 1);
                for w in &what {
                    st.inbox.push_back(Tell { what: w.clone(), from: from.clone(), deliveries: 0, at_us, seq });
                }
                st.inbox_notify.clone()
            };
            notify.notify_waiters();
        }
        Ok(())
    }

    async fn remote_jobs(&self) -> Result<Option<mpsc::Receiver<RemoteJob>>, BusError> {
        if self.shared.lock().peers.is_empty() {
            return Ok(None);
        }
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(remote_pump(self.shared.clone(), tx));
        Ok(Some(rx))
    }

    async fn listen(&self, keys: &[LiveKey]) -> Result<(), BusError> {
        self.shared.lock().listened.extend(keys.iter().cloned());
        Ok(())
    }

    async fn unlisten(&self, keys: &[LiveKey]) -> Result<(), BusError> {
        let mut st = self.shared.lock();
        for k in keys {
            st.listened.remove(k);
        }
        Ok(())
    }

    async fn listen_all(&self, on: bool) -> Result<(), BusError> {
        self.shared.lock().all = on;
        Ok(())
    }

    async fn live(&self) -> Result<mpsc::Receiver<Arc<Event>>, BusError> {
        let (tx, rx) = mpsc::channel(self.shared.queue_events);
        let peers: Vec<String> = {
            let mut st = self.shared.lock();
            st.live = Some(tx);
            st.linked.iter().filter_map(|(p, _)| p.upgrade()).filter_map(|p| p.name.lock().unwrap_or_else(|e| e.into_inner()).clone()).collect()
        };
        if let (Some((beat, silence, senders)), false) = (self.shared.beat_times, peers.is_empty()) {
            if self.shared.watch.get().is_none() {
                let own = self.shared.name.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let _ = self.shared.watch.set(RegionWatch::start(own.as_deref(), &peers, silence, beat, senders, self.shared.gaps.clone()));
            }
        }
        Ok(rx)
    }

    fn gaps(&self) -> watch::Receiver<Gaps> {
        self.shared.gaps.subscribe()
    }

    async fn jobs(&self, part: u32) -> Result<mpsc::Receiver<Job>, BusError> {
        if part >= self.shared.partitions {
            return Err(BusError::Other(format!("no part {part}: the queue has {}", self.shared.partitions)));
        }
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(pump(self.shared.clone(), part as usize, tx));
        Ok(rx)
    }

    async fn settled(&self, part: u32, seq: u64) -> Result<bool, BusError> {
        let st = self.shared.lock();
        let Some(p) = st.parts.get(part as usize) else {
            return Err(BusError::Other(format!("no part {part}: the queue has {}", self.shared.partitions)));
        };
        let earlier_in_hand = p.in_hand.range(..seq).next().is_some();
        Ok(!earlier_in_hand && !p.queue.iter().any(|e| e.seq < seq))
    }

    async fn settled_everywhere(&self, info: &JobInfo) -> Result<bool, BusError> {
        // One sequence over the parts: one question each.
        for part in 0..self.shared.partitions {
            if !self.settled(part, info.seq).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn ready(&self) -> Result<(), BusError> {
        Ok(())
    }
}
