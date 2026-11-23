// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! `vrelay-writer`: the loop of `vrelay write` (spec/design.md, 1, step 4).
//!
//! The jobs of every part it takes are handled side by side, as many puts
//! at once over all the parts as the limit of the store gives
//! ([`Settings::limit`]: it follows the store's latency and timeouts,
//! between `WRITE_CONCURRENCY_FLOOR` and `WRITE_CONCURRENCY`; a job waiting
//! for a place is in hand, and the bus keeps its heartbeat), each finished
//! on its own: there is no order among them, within a part or across parts
//! (spec/design.md, 3, "No order"), and other writers may hold jobs of the
//! same parts meanwhile. A job:
//!
//! 0. its id and its signature are checked (a kind 5 of another region's
//!    too): one that is false is refused `invalid: …`, nothing is looked
//!    for or written (the bus is no proof, spec/security.md 4.2);
//! 1. how long it is kept ([`keep`]): its `expiration` and the term of its
//!    kind, the shorter; already expired: refused as the relay refuses it;
//! 2. kind 5: first it waits until every job of its part queued before it
//!    is done ([`Bus::settled`], by any writer; it holds no place of the
//!    concurrency meanwhile), so that the event it names, sent before it
//!    to the same part, is stored when it looks for it. It looks
//!    (`store.deletes`); when an id it names is not found (its target may
//!    be in another part: a group message is routed by its `h`, the kind 5
//!    by its author), it waits again, until every job of every part queued
//!    before it is done ([`Bus::settled_everywhere`]), and looks again.
//!    Then the regular events it deletes are told to the queue
//!    (`bus.gone`: from then on it refuses them), then `store.delete`, then
//!    the put of the kind 5; any other: the put. The put is
//!    `store.put_queued` with the delivery and the time of the queue: the
//!    first delivery of a regular event is written without a look whether
//!    it is there (spec/design.md, 1, "Who decides");
//! 3. `Stored`: published to the live subjects, then `done(Stored)`.
//!    `Duplicate` (a store that looked: a delivery again, or a replaceable
//!    version it has): published again only when the job came a second
//!    time (an earlier writer may have stored it and died before it
//!    published: the live subscribers would never hear it). `Older`:
//!    answered, not published. `Deleted`: refused with strfry's
//!    `deleted: …`;
//! 4. the store not reached: no `done`; the job stays in hand (the bus keeps
//!    it from another writer), waits, and is tried again. While the store
//!    says it is down this goes on for as long as it is down; a job that
//!    fails while the store is up is tried `BUS_MAX_DELIVER` times and then
//!    refused `error: …`, loudly, so that one bad event does not hold a
//!    place for ever.
//!
//! With more than one region (spec/cluster.md 2.5): a kind 5 of this region
//! also goes to the outbox of the region with the ids it deletes, beside
//! the queue's gone marks and before the store removes them
//! ([`Bus::tell_out`]). What the other regions told comes by
//! [`Bus::remote_jobs`]: a kind 5 of another region waits for every part
//! here ([`Bus::settled_everywhere`] by the time it came), deletes what it
//! finds in this datacenter, tells this queue and the other regions the ids
//! (not itself again), is stored, and is published nowhere and answered to
//! nobody; an id another region deleted is told to this queue
//! ([`Bus::gone`]).
//!
//! A stop finishes the jobs in hand and pulls no more; a job waiting for the
//! store, or a deletion waiting for its part, is given back to the queue.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;
use tracing::warn;
use vrelay_bus::{Bus, BusError, GoneNotice, Job, JobInfo, Outcome, RemoteJob};
use vrelay_config::Config;
use vrelay_proto::{kind, Class, Event, EventId};
use vrelay_store::{Doomed, Keep, LimitSettings, Limiter, Place, Put, Queued, Store, StoreError};

/// The words of the refusals the writer gives. A local table for now: the
/// policy crate will hold the words of every answer, and these move there.
pub mod words {
    /// Past its `expiration` (NIP-40), as the relay answers it.
    pub const EXPIRED: &str = "invalid: event expired";
    /// Tried `BUS_MAX_DELIVER` times while the store was up, never stored.
    pub const NOT_STORED: &str = "error: the event could not be stored";
    /// Deleted by its author before it came (`Put::Deleted`): strfry's
    /// words, as `vrelay_policy::words::DELETED`.
    pub const DELETED: &str = "deleted: user requested deletion";
    /// Its id is not the hash of its fields, or its signature not its
    /// author's: what `serve` refuses, come by the queue all the same.
    pub const FORGED: &str = "invalid: the id or the signature of the event is false";
}

/// What the writer needs of the settings.
#[derive(Debug, Clone)]
pub struct Settings {
    /// The parts it takes: every part of the queue by default.
    pub parts: Vec<u32>,
    /// Puts at once, over all the parts: between `WRITE_CONCURRENCY_FLOOR`
    /// and `WRITE_CONCURRENCY`, by what the store does (vrelay-store
    /// `limit.rs`).
    pub limit: LimitSettings,
    /// The first wait after a failure of the store or the bus, doubled each
    /// time (`WRITE_RETRY_FIRST_MS`).
    pub retry_first: Duration,
    /// The longest wait (`WRITE_RETRY_MAX_MS`).
    pub retry_max: Duration,
    /// Tries of one job while the store is up (`BUS_MAX_DELIVER`).
    pub max_attempts: u32,
    /// `RETENTION_DAYS`: zero is for ever.
    pub retention: Duration,
    /// `RETENTION_KINDS`.
    pub retention_kinds: Vec<u16>,
    /// The longest a deletion waits for the jobs before it in its part:
    /// past it they are taken for stuck (a writer that dies on them again
    /// and again), and it goes on. Every delivery of such a job and its ack
    /// wait (`BUS_ACK_WAIT_MS` times `BUS_MAX_DELIVER` and one).
    pub settle_most: Duration,
    /// The id and the signature of every job are checked before anything
    /// is looked for or written: true in the program, whatever the
    /// settings; false only in tests of events made without a key.
    pub verify: bool,
}

impl Settings {
    pub fn from_config(c: &Config) -> Settings {
        let parts = u32::try_from(c.bus.partitions).unwrap_or(u32::MAX);
        let max_attempts = u32::try_from(c.bus.max_deliver).unwrap_or(u32::MAX);
        Settings {
            parts: (0..parts).collect(),
            limit: LimitSettings::writes(c),
            retry_first: c.write.retry_first_ms,
            retry_max: c.write.retry_max_ms,
            max_attempts,
            retention: c.retention.days,
            retention_kinds: c.retention.kinds.clone(),
            settle_most: c.bus.ack_wait_ms.saturating_mul(max_attempts.saturating_add(1)),
            verify: true,
        }
    }
}

/// How long an event is kept: from its `expiration` and, for a kind of
/// `RETENTION_KINDS`, the term counted from its `created_at` (as the old
/// retention job deleted by `created_at`); the shorter. An event past its
/// term is still stored, for a second, as strfry stored it before the job
/// ran. `Err` with the words of the refusal when it is already expired.
pub fn keep(e: &Event, now: u64, s: &Settings) -> Result<Keep, &'static str> {
    keep_for(e, now, s.retention, &s.retention_kinds)
}

/// [`keep`] by `RETENTION_DAYS` and `RETENTION_KINDS` alone.
pub fn keep_for(e: &Event, now: u64, retention: Duration, kinds: &[u16]) -> Result<Keep, &'static str> {
    if e.expired_at(now) {
        return Err(words::EXPIRED);
    }
    let by_expiration = e.expiration().map(|x| x - now);
    let by_kind = (!retention.is_zero() && kinds.contains(&e.kind()))
        .then(|| e.created_at().saturating_add(retention.as_secs()).saturating_sub(now).max(1));
    let secs = match (by_expiration, by_kind) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    Ok(Keep { secs })
}

/// The counters, as the admin crate reads them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub stored: u64,
    pub duplicate: u64,
    pub older: u64,
    pub refused: u64,
    /// Tries again of a job (the store or the bus not reached, or failing).
    pub retried: u64,
    /// Jobs refused after `max_attempts` tries with the store up.
    pub poisoned: u64,
    /// Duplicates of a job that came again, published to the live subjects.
    pub republished: u64,
    /// `done` that did not reach the bus (the job comes again).
    pub done_failed: u64,
    /// Jobs given back to the queue at a stop.
    pub given_back: u64,
    /// Deletions that waited for the jobs before them in their part.
    pub settle_waits: u64,
    /// Deletions that waited longer than `settle_most` and went on.
    pub settle_gave_up: u64,
    /// Deletions that did not find every id they name and waited for every
    /// part (their targets may be routed to another).
    pub settle_everywhere: u64,
    /// Of them, those that found more at the second look: a target that was
    /// in flight in another part.
    pub found_late: u64,
    /// Kind 5s of another region handled here (spec/cluster.md 2.5).
    pub remote_deletions: u64,
    /// Ids another region deleted, told to this region's queue.
    pub remote_gone: u64,
    /// Jobs whose id or signature was false, refused (spec/security.md 4.2).
    pub forged: u64,
    /// The limit of the store now: puts allowed at once, its ceiling
    /// (`WRITE_CONCURRENCY`), those in flight, why it is where it is, its
    /// cuts and its lowest since the start.
    pub limit: usize,
    pub limit_ceiling: usize,
    pub in_flight: usize,
    pub limit_reason: &'static str,
    pub limit_cuts: u64,
    pub limit_lowest: usize,
    pub store_calls: u64,
    pub store_time: Duration,
    pub bus_calls: u64,
    pub bus_time: Duration,
    pub parts: Vec<PartLag>,
}

/// How far behind a part is, as of its last job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartLag {
    pub part: u32,
    pub jobs: u64,
    /// Jobs waiting behind the last one taken.
    pub pending: u64,
    /// How long the last job waited in the queue.
    pub waited_ms: u64,
}

#[derive(Default)]
struct PartCounters {
    jobs: AtomicU64,
    pending: AtomicU64,
    waited_ms: AtomicU64,
}

#[derive(Default)]
struct Counters {
    stored: AtomicU64,
    duplicate: AtomicU64,
    older: AtomicU64,
    refused: AtomicU64,
    retried: AtomicU64,
    poisoned: AtomicU64,
    republished: AtomicU64,
    done_failed: AtomicU64,
    given_back: AtomicU64,
    settle_waits: AtomicU64,
    settle_gave_up: AtomicU64,
    settle_everywhere: AtomicU64,
    found_late: AtomicU64,
    remote_deletions: AtomicU64,
    remote_gone: AtomicU64,
    forged: AtomicU64,
    store_calls: AtomicU64,
    store_nanos: AtomicU64,
    bus_calls: AtomicU64,
    bus_nanos: AtomicU64,
}

fn add(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

fn timed(calls: &AtomicU64, nanos: &AtomicU64, since: Instant) {
    calls.fetch_add(1, Ordering::Relaxed);
    nanos.fetch_add(u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX), Ordering::Relaxed);
}

#[derive(Debug, thiserror::Error)]
pub enum WriterError {
    /// The bus did not give the jobs of a part.
    #[error("the jobs of the queue: {0}")]
    Bus(BusError),
}

/// The writer.
pub struct Writer {
    s: Settings,
    store: Arc<dyn Store>,
    bus: Arc<dyn Bus>,
    counters: Arc<Counters>,
    parts: Arc<Vec<(u32, PartCounters)>>,
    /// The puts at once (vrelay-store `limit.rs`).
    limiter: Arc<Limiter>,
}

/// The time now, in seconds since the epoch.
fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn unix_now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)).unwrap_or(0)
}

/// What a try of a job gave.
enum Step {
    Finished,
    /// A stop came while it waited: given back.
    Stopped,
}

impl Writer {
    pub fn new(s: Settings, store: Arc<dyn Store>, bus: Arc<dyn Bus>) -> Writer {
        let parts = Arc::new(s.parts.iter().map(|p| (*p, PartCounters::default())).collect());
        let limiter = Limiter::new(s.limit);
        Writer { s, store, bus, counters: Arc::new(Counters::default()), parts, limiter }
    }

    /// The counters now.
    pub fn snapshot(&self) -> Snapshot {
        let c = &self.counters;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let l = self.limiter.state();
        Snapshot {
            stored: get(&c.stored),
            duplicate: get(&c.duplicate),
            older: get(&c.older),
            refused: get(&c.refused),
            retried: get(&c.retried),
            poisoned: get(&c.poisoned),
            republished: get(&c.republished),
            done_failed: get(&c.done_failed),
            given_back: get(&c.given_back),
            settle_waits: get(&c.settle_waits),
            settle_gave_up: get(&c.settle_gave_up),
            settle_everywhere: get(&c.settle_everywhere),
            found_late: get(&c.found_late),
            remote_deletions: get(&c.remote_deletions),
            remote_gone: get(&c.remote_gone),
            forged: get(&c.forged),
            limit: l.limit,
            limit_ceiling: l.ceiling,
            in_flight: l.in_flight,
            limit_reason: l.reason.as_str(),
            limit_cuts: l.cuts,
            limit_lowest: l.lowest,
            store_calls: get(&c.store_calls),
            store_time: Duration::from_nanos(get(&c.store_nanos)),
            bus_calls: get(&c.bus_calls),
            bus_time: Duration::from_nanos(get(&c.bus_nanos)),
            parts: self
                .parts
                .iter()
                .map(|(part, p)| PartLag { part: *part, jobs: get(&p.jobs), pending: get(&p.pending), waited_ms: get(&p.waited_ms) })
                .collect(),
        }
    }

    /// Runs until `shutdown` completes: then finishes the jobs in hand and
    /// returns.
    pub async fn run(self: &Arc<Self>, shutdown: impl Future<Output = ()> + Send + 'static) -> Result<(), WriterError> {
        let (stop_tx, stop) = watch::channel(false);
        let mut receivers = Vec::with_capacity(self.s.parts.len());
        for part in &self.s.parts {
            receivers.push((*part, self.bus.jobs(*part).await.map_err(WriterError::Bus)?));
        }
        let remote = self.bus.remote_jobs().await.map_err(WriterError::Bus)?;
        let mut tasks = tokio::task::JoinSet::new();
        if let Some(rx) = remote {
            let (me, stop) = (self.clone(), stop.clone());
            tasks.spawn(async move { me.remote(rx, stop).await });
        }
        for (i, (part, mut rx)) in receivers.into_iter().enumerate() {
            let (me, mut stop) = (self.clone(), stop.clone());
            tasks.spawn(async move {
                // The jobs of this part in hand, each a task of its own.
                let mut jobs = tokio::task::JoinSet::new();
                loop {
                    while jobs.try_join_next().is_some() {}
                    let job = tokio::select! {
                        biased;
                        _ = stop.wait_for(|s| *s) => break,
                        j = rx.recv() => j,
                    };
                    let Some(job) = job else {
                        warn!(part, "the queue stopped giving the jobs of the part");
                        break;
                    };
                    me.note_part(i, &job);
                    let Some(job) = me.genuine(job).await else { continue };
                    if job.event.kind() == kind::DELETION {
                        // It waits for its part without a place of the
                        // concurrency: the jobs it waits for need them.
                        let (me, stop) = (me.clone(), stop.clone());
                        jobs.spawn(async move { me.deletion(job, &stop).await });
                        continue;
                    }
                    let place = tokio::select! {
                        biased;
                        // Not begun: given back to the queue.
                        _ = stop.wait_for(|s| *s) => break,
                        p = me.limiter.acquire() => p,
                    };
                    let Ok(place) = place else { break };
                    let (me, stop) = (me.clone(), stop.clone());
                    jobs.spawn(async move {
                        me.handle(job, Some(place), None, &stop).await;
                    });
                }
                while jobs.join_next().await.is_some() {}
            });
        }
        let stopper = tokio::spawn(async move {
            shutdown.await;
            let _ = stop_tx.send(true);
        });
        while tasks.join_next().await.is_some() {}
        stopper.abort();
        Ok(())
    }

    fn note_part(&self, i: usize, job: &Job) {
        let p = &self.parts[i].1;
        add(&p.jobs);
        p.pending.store(job.info.pending, Ordering::Relaxed);
        p.waited_ms.store(unix_now_ms().saturating_sub(u64::try_from(Duration::from_micros(job.info.queued_at_us).as_millis()).unwrap_or(u64::MAX)), Ordering::Relaxed);
    }

    async fn finish(&self, job: Job, outcome: Outcome) {
        let counter = match &outcome {
            Outcome::Stored => &self.counters.stored,
            Outcome::Duplicate => &self.counters.duplicate,
            Outcome::Older => &self.counters.older,
            Outcome::Refused(_) => &self.counters.refused,
        };
        let since = Instant::now();
        let r = job.done.done(outcome).await;
        timed(&self.counters.bus_calls, &self.counters.bus_nanos, since);
        match r {
            Ok(()) => add(counter),
            Err(e) => {
                add(&self.counters.done_failed);
                vrelay_config::rare!(warn, id = %job.event.id(), "the answer of a job did not reach the bus, the job comes again: {e}");
            }
        }
    }

    /// The job, if its event is what it says: its id the hash of its fields
    /// and its signature its author's. Else it is refused here, before
    /// anything is looked for, deleted or written, and logged loudly: the
    /// queue is no proof (a holder of serve's credential, a NATS or anyone
    /// on its path may put anything there), and neither is another
    /// region's outbox. `serve` checked it already: one schnorr
    /// verification more an event (about 27 µs, measured).
    async fn genuine(&self, job: Job) -> Option<Job> {
        if !self.s.verify || job.event.verify() {
            return Some(job);
        }
        add(&self.counters.forged);
        vrelay_config::rare!(
            error,
            id = %job.event.id(), from = %job.from.0, remote = job.info.remote,
            "a job whose id or signature is false: refused (a forged or broken publisher)"
        );
        self.finish(job, Outcome::Refused(words::FORGED.into())).await;
        None
    }

    /// Waits `delay` unless a stop comes first (then false).
    async fn pause(delay: Duration, stop: &watch::Receiver<bool>) -> bool {
        let mut stop = stop.clone();
        tokio::select! {
            _ = tokio::time::sleep(delay) => true,
            _ = stop.wait_for(|s| *s) => false,
        }
    }

    fn next_delay(&self, d: Duration) -> Duration {
        (d * 2).min(self.s.retry_max)
    }

    /// One try of the put of `e` in `place`; a deletion's targets as
    /// `doomed` says, else looked for.
    async fn store_once(&self, place: &Place, e: &Event, keep: Keep, queued: Queued, doomed: Option<Vec<Doomed>>, tell: Tell) -> Result<Put, StoreError> {
        let since = Instant::now();
        let r = place.call(put_with(&*self.store, Some(&*self.bus), tell, e, keep, queued, doomed)).await;
        timed(&self.counters.store_calls, &self.counters.store_nanos, since);
        r.map(|(put, _)| put)
    }

    /// Publishes to the live subjects until the bus takes it; false at a stop.
    async fn publish(&self, e: &Event, stop: &watch::Receiver<bool>) -> bool {
        let mut delay = self.s.retry_first;
        loop {
            let since = Instant::now();
            let r = self.bus.publish_live(e).await;
            timed(&self.counters.bus_calls, &self.counters.bus_nanos, since);
            match r {
                Ok(()) => return true,
                Err(err) => {
                    add(&self.counters.retried);
                    vrelay_config::rare!(warn, id = %e.id(), "the live bus did not take a stored event, trying again: {err}");
                    if !Writer::pause(delay, stop).await {
                        return false;
                    }
                    delay = self.next_delay(delay);
                }
            }
        }
    }

    /// A job, in `place` or the next free one; a deletion's targets as
    /// `doomed` says (its first try), else looked for. A place is held for
    /// a call of the store only: a try that failed gives it back while it
    /// waits, and the next try waits for a place again, so a cut of the
    /// limit holds back the tries as well as new jobs.
    async fn handle(&self, job: Job, mut place: Option<Place>, mut doomed: Option<Vec<Doomed>>, stop: &watch::Receiver<bool>) -> Step {
        let e = &job.event;
        if e.class() == Class::Ephemeral {
            // `serve` never queues one; should one come, it is only live.
            if !self.publish(e, stop).await {
                return self.give_back(job);
            }
            self.finish(job, Outcome::Stored).await;
            return Step::Finished;
        }
        let keep = match keep(e, unix_now(), &self.s) {
            Ok(k) => k,
            Err(words) => {
                self.finish(job, Outcome::Refused(words.into())).await;
                return Step::Finished;
            }
        };
        // A try again of a first delivery is the same write again: it does
        // not look either (what the try before wrote is no duplicate).
        let queued = Queued { first: job.info.attempt <= 1, at_us: i64::try_from(job.info.queued_at_us).unwrap_or(i64::MAX) };
        // A kind 5 of another region: its own region published it and
        // answered its relay, and told every region of it; this one tells
        // only what it deleted here.
        let remote = job.info.remote;
        let tell = if remote { Tell::GoneOnly } else { Tell::Deletion };
        let mut delay = self.s.retry_first;
        let mut failures = 0u32;
        loop {
            let here = match place.take() {
                Some(p) => p,
                None => match self.place(stop).await {
                    Some(p) => p,
                    None => return self.give_back(job),
                },
            };
            let r = self.store_once(&here, e, keep, queued, doomed.take(), tell).await;
            drop(here);
            match r {
                Ok(Put::Stored) => {
                    if !remote && !self.publish(e, stop).await {
                        return self.give_back(job);
                    }
                    self.finish(job, Outcome::Stored).await;
                    return Step::Finished;
                }
                Ok(Put::Duplicate) => {
                    if job.info.attempt > 1 && !remote {
                        if !self.publish(e, stop).await {
                            return self.give_back(job);
                        }
                        add(&self.counters.republished);
                    }
                    self.finish(job, Outcome::Duplicate).await;
                    return Step::Finished;
                }
                Ok(Put::Older) => {
                    self.finish(job, Outcome::Older).await;
                    return Step::Finished;
                }
                Ok(Put::Deleted) => {
                    self.finish(job, Outcome::Refused(words::DELETED.into())).await;
                    return Step::Finished;
                }
                Err(err) => {
                    add(&self.counters.retried);
                    let store_down = matches!(err, StoreError::Unavailable(_)) && self.store.ready().await.is_err();
                    if !store_down {
                        failures += 1;
                    }
                    if failures >= self.s.max_attempts {
                        vrelay_config::rare!(
                            error,
                            id = %e.id(), kind = e.kind(), tries = failures,
                            "an event failed every try while the store was up: refused, its part goes on: {err}"
                        );
                        add(&self.counters.poisoned);
                        self.finish(job, Outcome::Refused(words::NOT_STORED.into())).await;
                        return Step::Finished;
                    }
                    vrelay_config::rare!(warn, id = %e.id(), store_down, "the store did not take an event, trying again: {err}");
                    if !Writer::pause(delay, stop).await {
                        return self.give_back(job);
                    }
                    delay = self.next_delay(delay);
                }
            }
        }
    }

    /// A kind 5: it waits for the jobs before it in its part, looks for its
    /// targets, and when an id it names is not found, waits for the jobs
    /// before it in every part and looks again (a target routed to another
    /// part, in flight beside it); then it is handled with what it found.
    /// It holds no place while it waits: the jobs it waits for need them.
    async fn deletion(&self, job: Job, stop: &watch::Receiver<bool>) {
        let id = *job.event.id();
        if !self.settle(job.info, id, false, stop).await {
            self.give_back(job);
            return;
        }
        let Some(place) = self.place(stop).await else {
            self.give_back(job);
            return;
        };
        let since = Instant::now();
        let first = place.call(self.store.deletes(&job.event)).await;
        timed(&self.counters.store_calls, &self.counters.store_nanos, since);
        let found = match first {
            Ok(d) if names_all(&job.event, &d) => {
                self.handle(job, Some(place), Some(d), stop).await;
                return;
            }
            Ok(d) => d.len(),
            // Not known: as if not found.
            Err(_) => 0,
        };
        drop(place);
        add(&self.counters.settle_everywhere);
        if !self.settle(job.info, id, true, stop).await {
            self.give_back(job);
            return;
        }
        let Some(place) = self.place(stop).await else {
            self.give_back(job);
            return;
        };
        let since = Instant::now();
        let again = place.call(self.store.deletes(&job.event)).await;
        timed(&self.counters.store_calls, &self.counters.store_nanos, since);
        let doomed = again.ok().inspect(|d| {
            if d.len() > found {
                add(&self.counters.found_late);
            }
        });
        self.handle(job, Some(place), doomed, stop).await;
    }

    /// What the other regions tell (spec/cluster.md 2.5), each a task of its
    /// own, until a stop; then those in hand are finished or given back.
    async fn remote(self: Arc<Self>, mut rx: tokio::sync::mpsc::Receiver<RemoteJob>, stop: watch::Receiver<bool>) {
        let mut jobs = tokio::task::JoinSet::new();
        let mut halt = stop.clone();
        loop {
            while jobs.try_join_next().is_some() {}
            let next = tokio::select! {
                biased;
                _ = halt.wait_for(|s| *s) => break,
                j = rx.recv() => j,
            };
            let Some(next) = next else {
                warn!("the inbox of the region stopped giving what the other regions tell");
                break;
            };
            let (me, stop) = (self.clone(), stop.clone());
            match next {
                RemoteJob::Deletion(job) => jobs.spawn(async move { me.remote_deletion(*job, &stop).await }),
                RemoteJob::Gone(g) => jobs.spawn(async move { me.remote_gone(g, &stop).await }),
            };
        }
        while jobs.join_next().await.is_some() {}
    }

    /// A kind 5 another region took: it waits until every job of every part
    /// queued here before it came is done, looks for its targets in this
    /// datacenter, tells this region's queue of them and deletes them,
    /// stores itself, and tells the other regions only the ids it found
    /// (the kind 5 is not sent on: nothing loops). Published nowhere live,
    /// answered to no relay.
    async fn remote_deletion(&self, job: Job, stop: &watch::Receiver<bool>) {
        // Another region's word is no proof either: its signature first (the
        // author of each target is checked by the store's look, as here).
        let Some(job) = self.genuine(job).await else { return };
        let id = *job.event.id();
        if !self.settle(job.info, id, true, stop).await {
            self.give_back(job);
            return;
        }
        let Some(place) = self.place(stop).await else {
            self.give_back(job);
            return;
        };
        let since = Instant::now();
        let found = place.call(self.store.deletes(&job.event)).await;
        timed(&self.counters.store_calls, &self.counters.store_nanos, since);
        if matches!(self.handle(job, Some(place), found.ok(), stop).await, Step::Finished) {
            add(&self.counters.remote_deletions);
        }
    }

    /// An id another region deleted: from now on this region's queue
    /// refuses it too. Tried until the queue takes it, or a stop (then
    /// given back).
    async fn remote_gone(&self, g: GoneNotice, stop: &watch::Receiver<bool>) {
        let mut delay = self.s.retry_first;
        loop {
            let since = Instant::now();
            let r = self.bus.gone(&g.id, g.term).await;
            timed(&self.counters.bus_calls, &self.counters.bus_nanos, since);
            match r {
                Ok(()) => break,
                Err(err) => {
                    add(&self.counters.retried);
                    vrelay_config::rare!(warn, id = %g.id, from = %g.from, "the queue did not take an id another region deleted, trying again: {err}");
                    if !Writer::pause(delay, stop).await {
                        add(&self.counters.given_back);
                        return;
                    }
                    delay = self.next_delay(delay);
                }
            }
        }
        if let Err(e) = g.done.done(Outcome::Stored).await {
            add(&self.counters.done_failed);
            vrelay_config::rare!(warn, id = %g.id, "the acknowledgement of a gone notice of another region did not go, it comes again: {e}");
            return;
        }
        add(&self.counters.remote_gone);
    }

    /// Waits until every job queued before a deletion is done, of its part
    /// or of `everywhere`, or `settle_most` passes; false at a stop.
    async fn settle(&self, info: JobInfo, id: EventId, everywhere: bool, stop: &watch::Receiver<bool>) -> bool {
        let since = Instant::now();
        let mut delay = self.s.retry_first;
        let mut waited = false;
        loop {
            let asked = Instant::now();
            let r = if everywhere { self.bus.settled_everywhere(&info).await } else { self.bus.settled(info.part, info.seq).await };
            timed(&self.counters.bus_calls, &self.counters.bus_nanos, asked);
            match r {
                Ok(true) => {
                    if waited && !everywhere {
                        add(&self.counters.settle_waits);
                    }
                    return true;
                }
                Ok(false) => waited = true,
                Err(err) => vrelay_config::rare!(warn, %id, "the queue did not tell whether a deletion's part is settled: {err}"),
            }
            if since.elapsed() >= self.s.settle_most {
                add(&self.counters.settle_gave_up);
                vrelay_config::rare!(
                    warn,
                    %id, part = info.part, everywhere, waited_ms = since.elapsed().as_millis() as u64,
                    "a deletion waited for the jobs before it and goes on without them"
                );
                return true;
            }
            if !Writer::pause(delay, stop).await {
                return false;
            }
            delay = self.next_delay(delay);
        }
    }

    /// The next free place of the limit; `None` at a stop.
    async fn place(&self, stop: &watch::Receiver<bool>) -> Option<Place> {
        let mut stop = stop.clone();
        tokio::select! {
            biased;
            _ = stop.wait_for(|s| *s) => None,
            p = self.limiter.acquire() => p.ok(),
        }
    }

    fn give_back(&self, job: Job) -> Step {
        add(&self.counters.given_back);
        drop(job);
        Step::Stopped
    }
}

/// The put of one event as the writer makes it, the one way an event goes
/// into the store with all its rows (`vrelay import` takes it too, with no
/// queue). A kind 5 first takes the regular events it deletes (`doomed`,
/// or looked for: [`Store::deletes`]) and tells the queue of each
/// (`gone`, before the store forgets them: a copy queued meanwhile loses to
/// the deletion's write time; with no queue, none is told), removes what it
/// deletes ([`Store::delete`]), and is then put itself; any other event is
/// put. The put is [`Store::put_queued`] with `queued`. Beside the put, the
/// number of events a deletion removed.
///
/// It tells the other regions nothing: an import fills one region's store
/// with that region's own history.
pub async fn put_event(
    store: &dyn Store,
    gone: Option<&dyn Bus>,
    e: &Event,
    keep: Keep,
    queued: Queued,
    doomed: Option<Vec<Doomed>>,
) -> Result<(Put, u32), StoreError> {
    put_with(store, gone, Tell::Nobody, e, keep, queued, doomed).await
}

/// What a kind 5 tells the other regions (spec/cluster.md 2.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tell {
    Nobody,
    /// One this region took: itself and the ids it deletes here.
    Deletion,
    /// One of another region: the ids it deletes here only.
    GoneOnly,
}

/// [`put_event`], and of a kind 5 what `tell` says goes to the outbox of
/// the region with the queue's ids, before the store forgets them (so a
/// crash after is a delivery again that tells the same ids again).
async fn put_with(
    store: &dyn Store,
    gone: Option<&dyn Bus>,
    tell: Tell,
    e: &Event,
    keep: Keep,
    queued: Queued,
    doomed: Option<Vec<Doomed>>,
) -> Result<(Put, u32), StoreError> {
    let mut removed = 0;
    if e.kind() == kind::DELETION {
        let doomed = match doomed {
            Some(d) => d,
            None => store.deletes(e).await?,
        };
        if let Some(bus) = gone {
            let queue = |err: BusError| StoreError::Unavailable(format!("the queue: {err}"));
            let ids: Vec<(EventId, Option<Duration>)> = doomed.iter().map(|d| (d.id, d.keep.secs.map(Duration::from_secs))).collect();
            for (id, term) in &ids {
                bus.gone(id, *term).await.map_err(queue)?;
            }
            match tell {
                Tell::Nobody => {}
                Tell::Deletion => bus.tell_out(Some(e), &ids).await.map_err(queue)?,
                Tell::GoneOnly if !ids.is_empty() => bus.tell_out(None, &ids).await.map_err(queue)?,
                Tell::GoneOnly => {}
            }
        }
        removed = store.delete(e).await?;
    }
    Ok((store.put_queued(e, keep, queued).await?, removed))
}

/// Whether `doomed` holds every id the kind 5 `by` names by `e`.
fn names_all(by: &Event, doomed: &[Doomed]) -> bool {
    by.values("e").filter_map(EventId::from_hex).all(|id| doomed.iter().any(|d| d.id == id))
}

/// `vrelay write`: the writer of `config` until `shutdown`; the counters at
/// the end.
pub async fn run(
    config: &Config,
    store: Arc<dyn Store>,
    bus: Arc<dyn Bus>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<Snapshot, WriterError> {
    let w = Arc::new(Writer::new(Settings::from_config(config), store, bus));
    w.run(shutdown).await?;
    Ok(w.snapshot())
}
