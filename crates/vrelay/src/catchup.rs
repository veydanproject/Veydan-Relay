// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! After a gap of the live bus (its connection lost and back, or live
//! events dropped by a relay slower than the bus): every open subscription
//! catches up from the store on what it may have missed, and a client sees
//! nothing of it but events that come late (spec/design.md, 3, "After a
//! gap").
//!
//! - What is asked: every filter of every open subscription split into one
//!   question a key it listens on, its `limit` dropped (that is for the
//!   stored answer only, NIP-01), the same question of many subscriptions
//!   (the members of a group) asked once: the events whose rows were
//!   written since the gap began less `SUBS_GAP_MARGIN_SECS` and the age of
//!   the oldest event of this relay still waiting for its writer
//!   ([`vrelay_store::Store::query_arrived`]: the rows of a regular event
//!   are written at the time the queue took it, so a gift wrap dated two
//!   days back that came during the gap is found, and the old ones are
//!   not), up to `SUBS_GAP_MAX_EVENTS` a question and a subscription
//!   (`gap_capped`). By `created_at` the read goes `SUBS_GAP_LATE_SECS`
//!   back, as far as the kind can be dated (`SUBS_GAP_BACKDATED_*`), no
//!   further than the filter's `since`. A subscription opened within the
//!   window asks from its opening less the margin.
//! - What is sent: to the subscriptions that asked the question, each by
//!   its own filters and what the relay hands out, those this relay did not
//!   hear live ([`Heard`], the ids of the last `SUBS_GAP_HEARD_MAX` live
//!   events: a subscription had every live event the relay heard), and not
//!   sent it by a catch-up before ([`Caught`]). A frame waits for room to
//!   its client the time its bytes give it; a client that does not read is
//!   closed `1008 too slow`.
//! - The pace: `SUBS_GAP_QUERIES` questions at once and
//!   `SUBS_GAP_QUERIES_PER_SEC` a second, each read a place of the relay's
//!   limit of the store, out of the turns of the clients (reads.rs,
//!   `read_local`): the catch-up is the relay's duty, not a client's
//!   question (200 clients behind one address caught up eight reads at a
//!   time, 67 s in a test of two regions).
//! - A question that fails is left where it stopped, the others go on, and
//!   the next round asks the questions left from there; a catch-up given up
//!   closes the connections that asked what it could not read `1013`.
//! - No stored answer still on its way is left to itself in the first pass
//!   (it may have read the store during the gap); a subscription opened
//!   within the margin before the gap may get again an event of its stored
//!   answer: the client keeps events by id.
//!
//! After a gap of another region (spec/cluster.md 2.6: no beat of it heard
//! for `REGION_SILENCE_MS`, then its first beat), a round read in that
//! region's datacenter ([`vrelay_store::Store::query_arrived_in`],
//! `LOCAL_QUORUM` coordinated there): it holds what that region took during
//! the gap whether or not its copy has reached this datacenter.
//!
//! - It starts `REGION_CATCHUP_DELAY_MS` after the first beat: what was late
//!   with the beats (a slow link, not a cut) comes first and is heard.
//! - Question by question, not subscription by subscription: each filter of
//!   every subscription opened before the round began (those opened during
//!   the gap too: their stored answer was read here, where that region's
//!   events of the gap may not be yet) is split into one question a key it
//!   listens on, and the same question of many subscriptions (the members
//!   of a group) is asked once. What it gives goes, as the live events go,
//!   to every subscription of the round whose filter takes it ([`Index::matching`]).
//!   A cut of three minutes asked the other datacenter for 140 000 events
//!   one subscription at a time, and its reads timed out (measured in a
//!   load test). One opened after the round began has the merged stored
//!   answer (relay.rs, `REGION_SETTLE_SECS`, set before the round).
//! - Each question reads up to `REGION_CATCHUP_MAX_EVENTS` (the newest),
//!   and a subscription gets at most that many (`region_capped`).
//! - Its reads are out of this datacenter's turns, each page within
//!   `REGION_CATCHUP_READ_DEADLINE_MS` (reads.rs, `read_region`): a read
//!   across the ocean is slow by its round trips. A question whose read
//!   fails is left where it stopped (after which event, how many read) and
//!   the others go on; the round stops only after
//!   `REGION_CATCHUP_ROUND_FAILS` failures one after another with no page
//!   read between them (that datacenter does not answer). The next round
//!   asks only the questions left, each from where it stopped: after
//!   `REGION_CATCHUP_RETRY_FIRST_MS` when the round read anything, else
//!   that doubled, up to `REGION_CATCHUP_RETRY_EARLY_MAX_MS` for the first
//!   `REGION_CATCHUP_RETRY_EARLY_SECS` and `REGION_CATCHUP_RETRY_MAX_MS`
//!   after; it is given up after `REGION_CATCHUP_TRIES` rounds that read
//!   nothing, past the early time. (A load test: with the first failure
//!   ending the round, every question asked again from its newest event,
//!   and the waits doubling to a minute, a cut of three minutes was never
//!   caught up while the clients were there.) No round is tried while a
//!   gap of that region is open again (its datacenter is not reached
//!   across the cut; the close asks again). No client is closed for it. A
//!   gap that ends while a round waits joins it: every question is asked
//!   again from its newest event, and what an earlier try sent a
//!   subscription is not sent it again.
//! - What every catch-up sent each subscription ([`Caught`]: connection,
//!   subscription, id) is kept while any catch-up waits or runs: a round of
//!   the live bus, one of a region (their windows can overlap) and their
//!   trailing passes do not send a subscription an event twice, and an
//!   event one subscription had is still sent another. The ids heard live
//!   are the relay's ([`Heard`]); no catch-up adds to them.
//! - Each catch-up has a trailing pass (spec/cluster.md 2.6): its window
//!   read again once what it lacked can be in the store: an event taken
//!   around a restart, stored after the first read, and published live
//!   while the subscriptions were not held again. Of the live bus, once they
//!   are ([`Gaps::resubscribed`]); of a region, once they are, a beat of it
//!   came after the first pass, its writers are done with what its relays
//!   took until then ([`vrelay_bus::RegionGap::clear_ms`]), and
//!   `REGION_CATCHUP_TRAIL_MS` passed; at the latest
//!   `REGION_CATCHUP_RETRY_MAX_MS` after the first pass.
//!
//! [`Index::matching`]: vrelay_subs::Index::matching

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::Instant;
use tracing::{info, warn};
use vrelay_bus::Gaps;
use vrelay_policy::Lists;
use vrelay_proto::{Event, EventId, Filter, LiveKey, Listen, SubId};
use vrelay_store::{After, PageAsk, StoreError};

use crate::metrics::{add, add_n};
use crate::reads::Failed;
use crate::relay::{lock, unix_now, Relay, Settle};
use crate::shares::{Caps, Hold};

/// The key of an id in [`Heard`]: its first eight bytes (an id is a hash).
fn key(id: &EventId) -> u64 {
    let b = id.as_bytes();
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

/// The ids of the live events this relay heard lately, each with when it
/// was first heard (unix ms), the oldest going first past the most kept.
pub(crate) struct Heard {
    inner: Mutex<(HashMap<u64, u64>, VecDeque<u64>)>,
}

impl Heard {
    pub(crate) fn new() -> Heard {
        Heard { inner: Mutex::new((HashMap::new(), VecDeque::new())) }
    }

    pub(crate) fn note(&self, id: &EventId, most: usize) {
        let k = key(id);
        let now = vrelay_bus::unix_ms();
        let mut g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let (map, order) = &mut *g;
        if let std::collections::hash_map::Entry::Vacant(v) = map.entry(k) {
            v.insert(now);
            order.push_back(k);
        }
        while order.len() > most.max(1) {
            if let Some(old) = order.pop_front() {
                map.remove(&old);
            }
        }
    }

    pub(crate) fn had(&self, id: &EventId) -> bool {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).0.contains_key(&key(id))
    }

    /// When `id` was first heard, unix ms.
    pub(crate) fn heard_ms(&self, id: &EventId) -> Option<u64> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).0.get(&key(id)).copied()
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).1.len()
    }
}

/// A pace: one turn every `every`, in the order asked.
struct Pace {
    next: Mutex<Option<Instant>>,
    every: Duration,
}

impl Pace {
    fn of(relay: &Relay) -> Pace {
        let s = &relay.live.get().subs;
        // The time between two questions of the rate.
        Pace { next: Mutex::new(None), every: Duration::from_secs_f64(f64::from(s.gap_queries_per_sec.max(1)).recip()) }
    }

    async fn turn(&self) {
        let at = {
            let mut n = self.next.lock().unwrap_or_else(|p| p.into_inner());
            let now = Instant::now();
            let at = n.map_or(now, |t| t.max(now));
            *n = Some(at + self.every);
            at
        };
        tokio::time::sleep_until(at).await;
    }
}

/// Empty pages in a row of a question whose walk the store says is not
/// over, after which the question is left for the next round.
const EMPTY_PAGES_IN_ROW: usize = 3;

/// A subscription of a connection.
type SubKey = (u64, SubId);

/// The window of a round: what arrived since a time, by `created_at` no
/// further back than the kind can be dated.
struct Window {
    /// The rows written since this (µs) are asked.
    arrived_us: i64,
    /// By `created_at` from this (s), and so much further back for the
    /// kinds dated back.
    since: u64,
    back: u64,
    /// And so much further back for every kind (sent late).
    late: u64,
    backdated: Vec<u16>,
}

impl Window {
    /// From `from_ms` less `margin_ms`.
    fn of(relay: &Relay, from_ms: u64, margin_ms: u64) -> Window {
        let s = &relay.live.get().subs;
        let lo_ms = from_ms.saturating_sub(margin_ms);
        Window {
            arrived_us: i64::try_from(lo_ms.saturating_mul(1000)).unwrap_or(i64::MAX),
            since: lo_ms / 1000,
            back: s.gap_backdated_secs.as_secs(),
            late: s.gap_late_secs.as_secs(),
            backdated: s.gap_backdated_kinds.clone(),
        }
    }

    /// The question of a filter, or none (a peer's of no key, the memories').
    fn ask(&self, relay: &Relay, f: &Filter) -> Option<Filter> {
        if f.never() || matches!(vrelay_subs::listen_of(f), Listen::Everything) {
            return None;
        }
        if f.kinds().is_some_and(|ks| ks.iter().all(|k| relay.memory_kind(*k))) {
            return None;
        }
        let dated_back = f.kinds().is_none_or(|ks| ks.iter().any(|k| self.backdated.contains(k)));
        // The read is by arrival; `created_at` only bounds the partitions of
        // the store it walks (without it, every bucket back to the retention).
        // An event sent late with its first `created_at` (an outbox after an
        // outage) is reached `SUBS_GAP_LATE_SECS` back, a kind dated back by
        // its authors `SUBS_GAP_BACKDATED_SECS`.
        let floor = self.since.saturating_sub(if dated_back { self.back.max(self.late) } else { self.late });
        let mut q = f.clone();
        q.set_limit(None);
        q.set_since(Some(f.since().map_or(floor, |s| s.max(floor))));
        if f.until().is_some_and(|u| u < floor) {
            return None;
        }
        Some(q)
    }

    /// The question of a filter split into one a key it listens on: the
    /// same filter, its key narrowed to that one.
    fn ask_by_key(&self, relay: &Relay, f: &Filter) -> Vec<Filter> {
        let Some(q) = self.ask(relay, f) else { return Vec::new() };
        let Listen::Keys(keys) = vrelay_subs::listen_of(&q) else { return Vec::new() };
        keys.iter()
            .filter_map(|k| {
                let mut one = q.clone();
                match k {
                    LiveKey::P(pk) => one.set_tag(b'p', Some(vec![pk.to_hex()])).ok()?,
                    LiveKey::H(v) => one.set_tag(b'h', Some(vec![v.to_string()])).ok()?,
                    LiveKey::Tag(n, v) => one.set_tag(*n, Some(vec![v.to_string()])).ok()?,
                    LiveKey::Author(a) => one.set_authors(Some(vec![*a])),
                    LiveKey::Id(id) => one.set_ids(Some(vec![*id])),
                }
                Some(one)
            })
            .collect()
    }
}

/// What a round did.
#[derive(Default)]
struct Done {
    subs: usize,
    sent: usize,
    /// Subscriptions (or questions of a region) that reached the most a
    /// catch-up sends: older events may have been left (`gap_capped`,
    /// `region_capped`).
    capped: usize,
    /// A round of a region: questions left for the next round, pages read,
    /// and how long the reads of a page took (ms), sorted.
    left: usize,
    pages: usize,
    page_ms: Vec<u64>,
    /// The subscriptions that asked a question left.
    left_subs: Vec<SubKey>,
}

impl Done {
    /// The share `q` (0..=1) of the times of the pages read, ms.
    fn page_q(&self, q: f64) -> u64 {
        if self.page_ms.is_empty() {
            return 0;
        }
        let i = ((self.page_ms.len() - 1) as f64 * q).round() as usize;
        self.page_ms[i.min(self.page_ms.len() - 1)]
    }
}

/// Where a question of a region stopped: after which event, and how many
/// it had read.
type Cursor = (Option<After>, usize);

/// A catch-up of a region gap that waits for its round.
struct Pending {
    region: String,
    /// The window: from the beginning of the first gap it holds.
    from_ms: u64,
    to_ms: u64,
    behind_ms: u64,
    /// Rounds tried in all, and those of them that read nothing (a round
    /// that read a page is progress, whatever was left); when the next is;
    /// `None` while a gap of the region is open again (its datacenter is not
    /// reached across a cut, and the close asks every question anyway).
    rounds: usize,
    tries: usize,
    at: Option<Instant>,
    /// Since when it waits for a round asked by a gap or a break (none
    /// while a try's wait runs): the next ones put it off no further than
    /// `REGION_CATCHUP_COALESCE_MAX_MS` from then.
    waits_since: Option<Instant>,
    /// When its first round began: the waits stay short and it is not given
    /// up for `REGION_CATCHUP_RETRY_EARLY_SECS` from then.
    began: Option<Instant>,
    /// The questions finished by an earlier try (their text).
    done: Arc<Mutex<HashSet<String>>>,
    /// Where each question an earlier try did not finish stopped: the next
    /// round goes on from there (a round began again from the newest event
    /// of every question, and never got further than its first pages).
    cursors: Arc<Mutex<HashMap<String, Cursor>>>,
    /// The trailing pass of a catch-up done once (spec/cluster.md 2.6): the
    /// same window read again once what it lacked can be in the store;
    /// while `wait` is some, its round waits for that.
    trailing: bool,
    wait: Option<Trail>,
}

/// What a trailing pass waits for: this relay's live subscriptions held
/// again after the reconnect `reconnects`; for a region, a beat of it heard
/// after `after_ms` and its writers done with what its relays took before
/// the end of the window (`RegionGap::clear_ms`); then
/// `REGION_CATCHUP_TRAIL_MS` more, for the interest to cross. Past
/// `REGION_CATCHUP_RETRY_MAX_MS` from `since` it runs anyway.
#[derive(Clone, Copy)]
struct Trail {
    reconnects: u64,
    after_ms: u64,
    since: Instant,
}

impl Trail {
    fn now(relay: &Relay) -> Trail {
        Trail { reconnects: relay.bus.gaps().borrow().reconnects, after_ms: vrelay_bus::unix_ms(), since: Instant::now() }
    }

    /// Whether what it waits for came: the live subscriptions held, and for
    /// `region` (with `to_ms` the end of its window) the beats and writers.
    fn ready(&self, gaps: &Gaps, region: Option<(&str, u64)>) -> bool {
        if gaps.resubscribed < self.reconnects.max(gaps.reconnects) {
            return false;
        }
        match region {
            None => true,
            Some((name, to_ms)) => gaps.region(name).is_some_and(|g| !g.open && g.heard_ms > self.after_ms && g.clear_ms >= to_ms),
        }
    }
}

/// A catch-up of the live bus (its connection lost and back, live events
/// dropped), from this datacenter: its window, what its questions did over
/// its rounds, and its trailing pass.
struct LocalCatch {
    from_ms: u64,
    /// A subscription whose stored answer is on its way and was asked after
    /// this (unix ms) is left to it.
    fresh_ms: u64,
    /// Rounds that read nothing, and when the next is.
    tries: usize,
    at: Option<Instant>,
    began: Option<Instant>,
    done: Arc<Mutex<HashSet<String>>>,
    cursors: Arc<Mutex<HashMap<String, Cursor>>>,
    /// A reconnect is in its window: a trailing pass follows it.
    reconnect: bool,
    trailing: bool,
    wait: Option<Trail>,
}

impl LocalCatch {
    fn new(from_ms: u64, reconnect: bool, at: Instant) -> LocalCatch {
        LocalCatch {
            from_ms,
            // No stored answer is left to itself in the first pass: one asked
            // while the live side was lost read the store then (a review: a
            // REQ in flight at the reconnect missed the gap). Its trailing
            // pass leaves those asked after the subscriptions were held again.
            fresh_ms: u64::MAX,
            tries: 0,
            at: Some(at),
            began: None,
            done: Arc::default(),
            cursors: Arc::default(),
            reconnect,
            trailing: false,
            wait: None,
        }
    }
}

/// The ids sent each subscription while catch-ups are under way: by the
/// catch-ups (a round of the live bus, of a region, their trailing passes
/// and resumes), by stored answers and second looks then. One is never sent
/// an event twice by them, a live copy that comes late is not sent again
/// (tasks.rs, `deliver`), and an event sent one is still sent another (a
/// set of ids alone, as heard live, took what one subscription had for what
/// all had). Let go `SUBS_GAP_CAUGHT_KEEP_SECS` after no catch-up waits;
/// nothing is kept while none is under way.
#[derive(Default)]
pub(crate) struct Caught {
    sent: Mutex<HashMap<SubKey, HashSet<u64>>>,
    /// A catch-up waits or runs, or did within the keep: the sends are kept.
    active: std::sync::atomic::AtomicBool,
    /// Since when none waits or runs.
    idle_since: Mutex<Option<Instant>>,
}

impl Caught {
    /// Whether `id` goes to `sub` of `conn` now: not sent it before by a
    /// catch-up, a stored answer or a second look while catch-ups are under
    /// way (kept as sent). With none under way, always (nothing is kept).
    pub(crate) fn first(&self, conn: u64, sub: &SubId, id: &EventId) -> bool {
        if !self.active.load(Ordering::Acquire) {
            return true;
        }
        lock(&self.sent).entry((conn, sub.clone())).or_default().insert(key(id))
    }

    /// Whether a catch-up (or an answer while one is under way) sent `id`
    /// to `sub` of `conn`: its live copy, late, is not sent again.
    pub(crate) fn had(&self, conn: u64, sub: &SubId, id: &EventId) -> bool {
        self.active.load(Ordering::Acquire) && lock(&self.sent).get(&(conn, sub.clone())).is_some_and(|s| s.contains(&key(id)))
    }

    /// A REQ asks `sub` of `conn` anew: what was sent it under the id before
    /// does not stand for its new answer.
    pub(crate) fn forget(&self, conn: u64, sub: &SubId) {
        if self.active.load(Ordering::Acquire) {
            lock(&self.sent).remove(&(conn, sub.clone()));
        }
    }

    /// A catch-up begins: what is sent from now is kept.
    fn begin(&self) {
        self.active.store(true, Ordering::Release);
        *lock(&self.idle_since) = None;
    }

    /// No catch-up waits or runs: what they sent is kept
    /// `SUBS_GAP_CAUGHT_KEEP_SECS` more (a live copy the writer's client
    /// held while its connection was lost comes after the catch-up), then
    /// let go. When to look again, while it is kept.
    fn idle(&self, now: Instant, keep: Duration) -> Option<Instant> {
        if !self.active.load(Ordering::Acquire) {
            return None;
        }
        let since = *lock(&self.idle_since).get_or_insert(now);
        if now < since + keep {
            return Some(since + keep);
        }
        self.active.store(false, Ordering::Release);
        *lock(&self.sent) = HashMap::new();
        *lock(&self.idle_since) = None;
        None
    }

    /// A catch-up waits or runs: kept as long.
    fn busy(&self) {
        *lock(&self.idle_since) = None;
    }
}

async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The task of the gaps: a catch-up after each; a gap during one widens it
/// (from its own beginning). The gaps of the other regions too, one
/// catch-up of a region waiting at a time.
pub(crate) async fn gaps(relay: Arc<Relay>) {
    let mut gaps = relay.bus.gaps();
    let mut last = gaps.borrow_and_update().clone();
    let mut pending: Vec<Pending> = Vec::new();
    let mut local: Option<LocalCatch> = None;
    // While what the catch-ups sent is kept after the last: when to let it go.
    let mut keep_until: Option<Instant> = None;
    loop {
        let c = relay.live.get();
        let r = &c.region;
        // A trailing pass that waits runs at the latest past its cap.
        let cap = |w: &Trail| w.since + r.catchup_retry_max_ms;
        let next = pending
            .iter()
            .filter_map(|p| p.at.or(p.wait.as_ref().map(cap)))
            .chain(local.as_ref().and_then(|l| l.at.or(l.wait.as_ref().map(cap))))
            .chain(keep_until)
            .min();
        tokio::select! {
            changed = gaps.changed() => {
                if changed.is_err() {
                    return;
                }
                let now = gaps.borrow_and_update().clone();
                relay.counters.reconnects.store(now.reconnects, Ordering::Relaxed);
                relay.counters.resubscribed.store(now.resubscribed, Ordering::Relaxed);
                region_ends(&relay, &last, &now, &mut pending);
                region_breaks(&relay, &last, &now, &mut pending);
                let reconnected = now.reconnects != last.reconnects;
                let lost = reconnected || now.lost != last.lost;
                // The earliest beginning of every gap told since the last look,
                // not the latest alone (two during a round lost the first).
                let from = now.gaps_from(last.reconnects + last.lost, last.from_ms);
                last = now;
                if lost {
                    relay.caught.begin();
                    add(&relay.counters.gaps);
                    let from_ms = from.filter(|f| *f > 0).unwrap_or_else(vrelay_bus::unix_ms);
                    vrelay_config::rare!(warn, reconnects = last.reconnects, lost = last.lost, from_ms, "a gap of the live bus: the open subscriptions catch up from the store");
                    let at = Instant::now();
                    match local.as_mut() {
                        // One under way or waiting takes the gap in: its window
                        // widened, every question asked again (without what it
                        // sent), and a trailing pass of its own after.
                        Some(l) => {
                            l.from_ms = l.from_ms.min(from_ms);
                            l.fresh_ms = u64::MAX;
                            l.reconnect |= reconnected;
                            l.trailing = false;
                            l.wait = None;
                            l.tries = 0;
                            l.done = Arc::default();
                            l.cursors = Arc::default();
                            l.at = Some(at);
                        }
                        None => local = Some(LocalCatch::new(from_ms, reconnected, at)),
                    }
                }
            }
            _ = until(next) => {}
        }
        let now = Instant::now();
        let g = gaps.borrow().clone();
        // The trailing pass of the live bus is due once its subscriptions are
        // held again (what was published before is stored before).
        if let Some(l) = local.as_mut().filter(|l| l.at.is_none()) {
            if let Some(w) = l.wait {
                if w.ready(&g, None) || now >= cap(&w) {
                    l.wait = None;
                    l.fresh_ms = g.resubscribed_ms.max(w.after_ms);
                    l.at = Some(now);
                }
            }
        }
        if let Some(l) = local.take_if(|l| l.at.is_some_and(|at| at <= now)) {
            local = local_round(&relay, l).await;
        }
        // A trailing pass of a region whose wait is over is due after
        // REGION_CATCHUP_TRAIL_MS (the interest of this relay to cross).
        for p in pending.iter_mut().filter(|p| p.at.is_none()) {
            if let Some(w) = p.wait {
                if w.ready(&g, Some((&p.region, p.to_ms))) || now >= cap(&w) {
                    p.wait = None;
                    p.at = Some(now + r.catchup_trail_ms);
                }
            }
        }
        let (due, wait): (Vec<Pending>, Vec<Pending>) = pending.drain(..).partition(|p| p.at.is_some_and(|at| at <= now));
        pending = wait;
        for mut p in due {
            // A gap of that region open again: no round across the cut; its
            // close asks again (region_ends).
            if gaps.borrow().region(&p.region).is_some_and(|g| g.open) {
                p.at = None;
                pending.push(p);
                continue;
            }
            if let Some(again) = region_round(&relay, p).await {
                pending.push(again);
            }
        }
        // No catch-up waits: what they sent is kept a while (a late live
        // copy), then let go.
        keep_until = if pending.is_empty() && local.is_none() {
            relay.caught.idle(Instant::now(), c.subs.gap_caught_keep_secs)
        } else {
            relay.caught.busy();
            None
        };
    }
}

/// The gaps of other regions that ended since `last`: the counters, the
/// settle of the stored answers, a catch-up each (or joined to the one that
/// waits).
fn region_ends(relay: &Relay, last: &Gaps, now: &Gaps, pending: &mut Vec<Pending>) {
    if now.regions.is_empty() {
        return;
    }
    let (opened, closed) = now.regions.iter().fold((0, 0), |(o, c), g| (o + g.opened, c + g.closed));
    relay.counters.region_gaps_opened.store(opened, Ordering::Relaxed);
    relay.counters.region_gaps_closed.store(closed, Ordering::Relaxed);
    relay.counters.region_quiet.store(now.quiet, Ordering::Relaxed);
    for g in &now.regions {
        let before = last.region(&g.region);
        let seen = before.map_or(0, |b| b.closed);
        if g.closed <= seen {
            continue;
        }
        // More than one gap ended unseen: from the end of the one seen last
        // (or the start), a window that holds them all.
        let from_ms = if g.closed - seen == 1 { g.from_ms } else { before.map(|b| b.to_ms).filter(|t| *t > 0).unwrap_or(relay.started_ms).min(g.from_ms) };
        relay.settle_from(&g.region, from_ms, g.to_ms, g.behind_ms);
        queue(relay, pending, &g.region, from_ms, g.to_ms, g.behind_ms);
    }
}

/// The breaks of other regions shorter than the silence told since `last`
/// (spec/cluster.md 2.6): the counters, a catch-up each (or joined to the
/// one that waits). A jump is the link's, whose copies of the store may be
/// late too: the stored answers are merged as after a gap; an epoch or this
/// relay's own reconnect is a NATS's, and the datacenters' link is not
/// touched.
fn region_breaks(relay: &Relay, last: &Gaps, now: &Gaps, pending: &mut Vec<Pending>) {
    let (jumps, epochs, own) = now.regions.iter().fold((0, 0, 0), |(j, e, o), g| (j + g.jumps, e + g.epochs, o + g.own));
    relay.counters.region_breaks_jump.store(jumps, Ordering::Relaxed);
    relay.counters.region_breaks_epoch.store(epochs, Ordering::Relaxed);
    relay.counters.region_breaks_own.store(own, Ordering::Relaxed);
    for g in &now.regions {
        let before = last.region(&g.region);
        let seen = before.map_or(0, |b| b.breaks);
        if g.breaks <= seen {
            continue;
        }
        let new: Vec<&vrelay_bus::Break> = g.recent.iter().filter(|b| b.n > seen).collect();
        let Some(mut from_ms) = new.iter().map(|b| b.from_ms).min() else { continue };
        // More than the latest kept came unseen: those left out came after
        // the last seen, which began no earlier than they did.
        if usize::try_from(g.breaks - seen).unwrap_or(usize::MAX) > new.len() {
            from_ms = from_ms.min(before.and_then(|b| b.recent.last()).map_or(relay.started_ms, |b| b.from_ms));
        }
        let to_ms = new.iter().map(|b| b.to_ms).max().unwrap_or(from_ms);
        let behind_ms = new.iter().map(|b| b.behind_ms).max().unwrap_or(0);
        if new.iter().any(|b| b.kind == vrelay_bus::BreakKind::Jump) {
            relay.settle_from(&g.region, from_ms, to_ms, behind_ms);
        }
        queue(relay, pending, &g.region, from_ms, to_ms, behind_ms);
    }
}

/// A catch-up of `region` from `from_ms` to `to_ms`: one that waits takes
/// the window in (one waiting a region), else a new one.
fn queue(relay: &Relay, pending: &mut Vec<Pending>, region: &str, from_ms: u64, to_ms: u64, behind_ms: u64) {
    relay.caught.begin();
    let r = &relay.live.get().region;
    let now = Instant::now();
    // A moment first: what was late with the beats comes, is heard, and
    // is not sent again; put off by the next gap or break, but not past
    // REGION_CATCHUP_COALESCE_MAX_MS from when it began to wait.
    match pending.iter_mut().find(|p| p.region == region) {
        Some(p) => {
            add(&relay.counters.region_catchups_joined);
            p.from_ms = p.from_ms.min(from_ms);
            p.to_ms = p.to_ms.max(to_ms);
            p.behind_ms = p.behind_ms.max(behind_ms);
            p.tries = 0;
            p.began = None;
            // A wider window: every question is asked again from its
            // newest event, without what a try before sent.
            p.done = Arc::new(Mutex::new(HashSet::new()));
            p.cursors = Arc::new(Mutex::new(HashMap::new()));
            // A trailing pass that waited becomes a catch-up again, with a
            // trailing pass of its own after it.
            p.trailing = false;
            p.wait = None;
            let since = *p.waits_since.get_or_insert(now);
            p.at = Some((now + r.catchup_delay_ms).min(since + r.catchup_coalesce_max_ms).max(now));
        }
        None => {
            add(&relay.counters.region_catchups);
            pending.push(Pending {
                region: region.to_string(),
                from_ms,
                to_ms,
                behind_ms,
                rounds: 0,
                tries: 0,
                at: Some(now + r.catchup_delay_ms),
                waits_since: Some(now),
                began: None,
                done: Arc::new(Mutex::new(HashSet::new())),
                cursors: Arc::new(Mutex::new(HashMap::new())),
                trailing: false,
                wait: None,
            })
        }
    }
}

/// One round of the catch-up of a region gap; the catch-up again later
/// when its datacenter could not be read, `None` when it is over.
async fn region_round(relay: &Arc<Relay>, mut p: Pending) -> Option<Pending> {
    let c = relay.live.get();
    let r = &c.region;
    p.rounds += 1;
    p.waits_since = None;
    let began = *p.began.get_or_insert_with(Instant::now);
    add(&relay.counters.region_rounds);
    if p.trailing && p.rounds == 1 {
        add(&relay.counters.region_trailing);
    }
    let started = Instant::now();
    let (done, failed) = questions(relay, Spec::Region { dc: p.region.clone(), from_ms: p.from_ms, behind_ms: p.behind_ms }, &p.done, &p.cursors).await;
    if p.trailing {
        add_n(&relay.counters.region_trailing_sent, done.sent as u64);
    }
    let Some(failed) = failed else {
        info!(
            region = %p.region, subs = done.subs, sent = done.sent, capped = done.capped, rounds = p.rounds, trailing = p.trailing,
            took_ms = started.elapsed().as_millis() as u64, since_first_ms = began.elapsed().as_millis() as u64,
            pages = done.pages, page_p50_ms = done.page_q(0.5), page_p99_ms = done.page_q(0.99), page_max_ms = done.page_q(1.0),
            "the open subscriptions caught up after a gap of a region, from its datacenter"
        );
        if p.trailing {
            return None;
        }
        // Every question of the window is done, as the store held it then:
        // what its region's writers stored after (taken in the window, held
        // by a restart) was published live where the interest may not have
        // been back. The same window once more when it can all be there.
        return Some(Pending {
            region: p.region,
            from_ms: p.from_ms,
            // Its writers done with all its relays took until this round
            // ended, not only until the break did (taken during the time the
            // interest was not back, stored later).
            to_ms: p.to_ms.max(vrelay_bus::unix_ms()),
            behind_ms: p.behind_ms,
            rounds: 0,
            tries: 0,
            at: None,
            waits_since: None,
            began: None,
            done: Arc::new(Mutex::new(HashSet::new())),
            cursors: Arc::new(Mutex::new(HashMap::new())),
            trailing: true,
            wait: Some(Trail::now(relay)),
        });
    };
    add(&relay.counters.region_rounds_failed);
    // A round that read a page went forward: the next goes on at once. One
    // that read nothing counts as a try of that datacenter.
    let progress = done.pages > 0;
    if progress {
        p.tries = 0;
    } else {
        p.tries += 1;
    }
    let early = began.elapsed() < r.catchup_retry_early_secs;
    let settings = matches!(&failed, Failed::Broken(StoreError::Settings(_)));
    if settings || (p.tries >= r.catchup_tries && !early) {
        warn!(
            region = %p.region, rounds = p.rounds, tries = p.tries, sent = done.sent, left = done.left,
            "the catch-up after a gap of a region is given up: its datacenter could not be read ({failed}); the connections that missed it are closed to come back and ask again"
        );
        give_up(relay, &done.left_subs);
        return None;
    }
    let wait = if progress {
        r.catchup_retry_first_ms
    } else {
        let factor = u32::try_from(p.tries.saturating_sub(1)).ok().and_then(|n| 1u32.checked_shl(n)).unwrap_or(u32::MAX);
        let doubled = r.catchup_retry_first_ms.saturating_mul(factor);
        // The clients wait for what the cut kept from them: no wait of a
        // minute in the first minutes.
        let most = if early { r.catchup_retry_early_max_ms.min(r.catchup_retry_max_ms) } else { r.catchup_retry_max_ms };
        doubled.min(most)
    };
    if !progress {
        relay.unreadable(&p.region, wait);
    }
    warn!(
        region = %p.region, rounds = p.rounds, tries = p.tries, sent = done.sent, left = done.left, pages = done.pages,
        page_p50_ms = done.page_q(0.5), page_p99_ms = done.page_q(0.99), page_max_ms = done.page_q(1.0), wait_ms = wait.as_millis() as u64,
        "the datacenter of a region could not be read for all of its catch-up, the rest is asked again later from where it stopped: {failed}"
    );
    p.at = Some(Instant::now() + wait);
    Some(p)
}

/// What the questions of one round share: of a region (read in its
/// datacenter) or of the live bus (read here).
struct RegionRound {
    relay: Arc<Relay>,
    /// The datacenter read; `None`: this one (a catch-up of the live bus).
    dc: Option<String>,
    /// The most a question reads and a subscription is sent.
    most: usize,
    /// The subscriptions of the round, with their filters then.
    subs: HashMap<SubKey, Arc<[Filter]>>,
    /// Of the live bus: the subscriptions each question is asked for, the
    /// only ones its events go to (each by its own filter, as its own read
    /// would have given them). Of a region: none, its events go to every
    /// subscription of the round the index finds for them.
    serve: HashMap<String, Vec<SubKey>>,
    /// Of the live bus: the events of a question go to its askers alone.
    listed: bool,
    /// The questions left for the next round (failed, or not asked).
    left_texts: Mutex<Vec<String>>,
    /// Sent to each subscription in this round.
    counts: Mutex<HashMap<SubKey, usize>>,
    capped: Mutex<HashSet<SubKey>>,
    done: Arc<Mutex<HashSet<String>>>,
    cursors: Arc<Mutex<HashMap<String, Cursor>>>,
    sent_n: AtomicUsize,
    capped_questions: AtomicUsize,
    pace: Pace,
    at_once: Semaphore,
    /// The first read that failed, for the log; the round goes on with the
    /// other questions.
    failed: Mutex<Option<Failed>>,
    /// Questions left for the next round.
    left: AtomicUsize,
    /// Questions failed one after another, no page read between them; at
    /// `REGION_CATCHUP_ROUND_FAILS` the round stops (`stop`).
    fails_in_row: AtomicUsize,
    stop: std::sync::atomic::AtomicBool,
    /// The times of the pages read (ms).
    page_ms: Mutex<Vec<u64>>,
}

impl RegionRound {
    /// The question `text` stopped at `cursor` and is left for the next
    /// round; the round stops when too many failed one after another.
    fn failed(&self, text: &str, cursor: Cursor, why: Failed) {
        lock(&self.cursors).insert(text.to_string(), cursor);
        self.left.fetch_add(1, Ordering::Relaxed);
        lock(&self.left_texts).push(text.to_string());
        let most = self.relay.live.get().region.catchup_round_fails.max(1);
        if self.fails_in_row.fetch_add(1, Ordering::Relaxed) + 1 >= most {
            self.stop.store(true, Ordering::Relaxed);
        }
        lock(&self.failed).get_or_insert(why);
    }

    /// The question `text` is not asked in this round (the round stopped).
    fn not_asked(&self, text: &str) {
        self.left.fetch_add(1, Ordering::Relaxed);
        lock(&self.left_texts).push(text.to_string());
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    /// A page was read in `took`.
    fn page_read(&self, took: Duration) {
        self.fails_in_row.store(0, Ordering::Relaxed);
        lock(&self.page_ms).push(u64::try_from(took.as_millis()).unwrap_or(u64::MAX));
    }

    fn local(&self) -> bool {
        self.dc.is_none()
    }
}

/// What a round asks: of a region (its datacenter, from the beginning of
/// its gaps less the margin and the backlog its beats told), or of the live
/// bus (this datacenter, from the beginning of its gap less the margin and
/// this relay's own backlog; a stored answer asked after `fresh_ms` is left
/// to itself).
enum Spec {
    Region { dc: String, from_ms: u64, behind_ms: u64 },
    Local { from_ms: u64, fresh_ms: u64 },
}

/// The questions of a round, one a key a subscription listens on, the same
/// question of many subscriptions (the members of a group) asked once,
/// each asked of its datacenter a page at a time and what it gives handed
/// to the subscriptions of the round that take it.
async fn questions(relay: &Arc<Relay>, spec: Spec, done: &Arc<Mutex<HashSet<String>>>, cursors: &Arc<Mutex<HashMap<String, Cursor>>>) -> (Done, Option<Failed>) {
    let c = relay.live.get();
    add(&relay.counters.gap_rounds);
    let (dc, from_ms, behind) = match &spec {
        Spec::Region { dc, from_ms, behind_ms } => (Some(dc.clone()), *from_ms, Duration::from_millis(*behind_ms)),
        // The events of this relay wait for its writer.
        Spec::Local { from_ms, .. } => (None, *from_ms, relay.oldest_waiting().await.unwrap_or_default()),
    };
    let margin = u64::try_from((c.subs.gap_margin_secs + behind).as_millis()).unwrap_or(u64::MAX);
    let window = Window::of(relay, from_ms, margin);
    // The round begins after the settle of a region gap was set: a
    // subscription opened since has the merged stored answer.
    let started_ms = vrelay_bus::unix_ms();
    let finished = lock(done).clone();
    let mut subs: HashMap<SubKey, Arc<[Filter]>> = HashMap::new();
    let mut asks: HashMap<String, (Filter, i64)> = HashMap::new();
    let mut serve: HashMap<String, Vec<SubKey>> = HashMap::new();
    for (conn, sh) in relay.all_conns() {
        let catching = lock(&sh.catching);
        for (sub, (filters, opened)) in lock(&sh.subs).iter() {
            let arrived_us = match &spec {
                Spec::Region { .. } => {
                    if *opened >= started_ms {
                        continue;
                    }
                    window.arrived_us
                }
                Spec::Local { fresh_ms, .. } => {
                    // Its stored answer on its way, asked after: it has it all.
                    if catching.get(sub).is_some_and(|c| c.asked_ms >= *fresh_ms) {
                        continue;
                    }
                    // What came before it opened was its stored answer, or
                    // is not its.
                    window.arrived_us.max(i64::try_from(opened.saturating_sub(margin).saturating_mul(1000)).unwrap_or(i64::MAX))
                }
            };
            let mut any = false;
            for f in filters.iter() {
                for q in window.ask_by_key(relay, f) {
                    any = true;
                    let json = q.to_json();
                    let text = if arrived_us > window.arrived_us { format!("{arrived_us} {json}") } else { json };
                    if finished.contains(&text) {
                        continue;
                    }
                    {
                        let to = serve.entry(text.clone()).or_default();
                        if to.last().is_none_or(|k| *k != (conn, sub.clone())) {
                            to.push((conn, sub.clone()));
                        }
                    }
                    asks.entry(text).or_insert((q, arrived_us));
                }
            }
            if any {
                subs.insert((conn, sub.clone()), filters.clone());
            }
        }
    }
    let local = dc.is_none();
    let round = Arc::new(RegionRound {
        relay: relay.clone(),
        dc,
        most: if local { c.subs.gap_max_events } else { c.region.catchup_max_events }.max(1),
        subs,
        serve,
        listed: local,
        left_texts: Mutex::new(Vec::new()),
        counts: Mutex::new(HashMap::new()),
        capped: Mutex::new(HashSet::new()),
        done: done.clone(),
        cursors: cursors.clone(),
        sent_n: AtomicUsize::new(0),
        capped_questions: AtomicUsize::new(0),
        pace: Pace::of(relay),
        at_once: Semaphore::new(c.subs.gap_queries.max(1)),
        failed: Mutex::new(None),
        left: AtomicUsize::new(0),
        fails_in_row: AtomicUsize::new(0),
        stop: std::sync::atomic::AtomicBool::new(false),
        page_ms: Mutex::new(Vec::new()),
    });
    // At most `REGION_CATCHUP_MAX_QUESTIONS` reads a round, whatever the
    // keys of this relay (a security review: a gap cost a read a key of
    // every subscription); the rest are left to the next questions of the
    // clients, counted. The tasks are made as the pace and the turns let
    // them run, not all at once.
    let most = c.region.catchup_max_questions.max(1);
    if asks.len() > most {
        let left = asks.len() - most;
        round.capped_questions.fetch_add(left, Ordering::Relaxed);
        let capped = if local { &relay.counters.gap_capped } else { &relay.counters.region_capped };
        capped.fetch_add(left as u64, Ordering::Relaxed);
        vrelay_config::rare!(warn, left, "a catch-up has more questions than REGION_CATCHUP_MAX_QUESTIONS: the rest are left");
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (text, (q, arrived_us)) in asks.into_iter().take(most) {
        // No more tasks waiting than may read at once, and a few.
        while tasks.len() >= c.subs.gap_queries.max(1).saturating_mul(2) {
            let _ = tasks.join_next().await;
        }
        let ask = one_question(round.clone(), text, q, arrived_us);
        if local {
            // A question of this datacenter is one question of the store,
            // with its own budget (`STORE_MAX_*`), as a REQ is.
            tasks.spawn(vrelay_store::budget::within(vrelay_store::Budget::of(&c), ask));
        } else {
            tasks.spawn(ask);
        }
    }
    while tasks.join_next().await.is_some() {}
    let left = round.left.load(Ordering::Relaxed);
    let failed = lock(&round.failed).take();
    let mut page_ms = std::mem::take(&mut *lock(&round.page_ms));
    page_ms.sort_unstable();
    let done = Done {
        subs: round.subs.len(),
        sent: round.sent_n.load(Ordering::Relaxed),
        capped: lock(&round.capped).len() + round.capped_questions.load(Ordering::Relaxed),
        left,
        pages: page_ms.len(),
        page_ms,
        left_subs: {
            let mut subs: HashSet<SubKey> = HashSet::new();
            for t in lock(&round.left_texts).iter() {
                subs.extend(round.serve.get(t).into_iter().flatten().cloned());
            }
            subs.into_iter().collect()
        },
    };
    let failed = if left > 0 { Some(failed.unwrap_or_else(|| Failed::Busy("questions left".into()))) } else { None };
    (done, failed)
}

/// The room of the relay's own reads (a question serves every subscription
/// of its key): a quarter of `SUBS_ANSWER_BYTES`.
fn own_caps(relay: &Relay) -> Caps {
    let total = relay.room.total();
    let quarter = (total / 4).max(1);
    let c = relay.live.get();
    Caps {
        conn: quarter,
        addr: quarter,
        net: quarter,
        page: c.subs.answer_page_bytes.min(quarter).max(1),
        small: 0,
        small_at_once: 1,
        ahead_percent: c.subs.answer_ahead_percent,
        stuck: c.subs.answer_stuck_ms,
        stuck_bytes: c.subs.answer_stuck_bytes as u64,
    }
}

/// One question of a round, and what it gives to the subscriptions of the
/// round that take it: read a page at a time in the room of the relay's
/// own reads (a question held up to its most whole, 64 at once), out of the
/// turns of the clients, each event to every subscription that takes it
/// within the time its bytes give a client (one that does not read is
/// closed, not waited for by the others).
async fn one_question(round: Arc<RegionRound>, text: String, q: Filter, arrived_us: i64) {
    let relay = &round.relay;
    if round.stopped() {
        round.not_asked(&text);
        return;
    }
    round.pace.turn().await;
    let Ok(_turn) = round.at_once.acquire().await else {
        round.not_asked(&text);
        return;
    };
    if round.stopped() {
        round.not_asked(&text);
        return;
    }
    add(&relay.counters.gap_reasked);
    let c = relay.live.get();
    let caps = own_caps(relay);
    let mut hold = Hold::new(&relay.room, relay.own_holder());
    // From where an earlier round stopped: what it sent is not sent again
    // (`Caught`), and nothing before its last page is read again.
    let (after, mut got) = lock(&round.cursors).get(&text).copied().unwrap_or((None, 0));
    let mut ask = PageAsk { after, rows: round.most, bytes: 0, arrived_us: Some(arrived_us), dc: round.dc.clone() };
    let lists = relay.lists();
    let local = round.local();
    let mut addresses = HashSet::new();
    let mut empty_in_row = 0;
    loop {
        let rows = round.most.saturating_sub(got);
        if rows == 0 {
            // As many as asked: older ones may be left.
            round.capped_questions.fetch_add(1, Ordering::Relaxed);
            add(if local { &relay.counters.gap_capped } else { &relay.counters.region_capped });
            break;
        }
        let bytes = caps.page.min(rows.saturating_mul(c.limits.max_event_bytes)).max(1);
        if !hold.grow(bytes, &caps, Instant::now() + c.subs.read_wait_ms, &relay.counters).await {
            round.failed(&text, (ask.after, got), Failed::Busy("no room of the answers in time".into()));
            return;
        }
        ask.rows = rows;
        ask.bytes = bytes;
        let asked = Instant::now();
        let read = relay.store.page(&q, unix_now(), &ask);
        let page = match if local { relay.read_local(read).await } else { relay.read_region(read).await } {
            Ok(p) => p,
            Err(Failed::Unsupported(why)) => {
                // Asked again it is refused again: done, but counted and
                // told, never silent (its subscriptions miss what it held).
                add(&relay.counters.catchup_unsupported);
                vrelay_config::rare!(warn, question = %text, "a question of a catch-up the store refuses: {why}");
                hold.give(bytes);
                lock(&round.cursors).remove(&text);
                lock(&round.done).insert(text);
                return;
            }
            Err(e) => {
                add(if local { &relay.counters.gap_failed } else { &relay.counters.region_reads_failed });
                hold.give(bytes);
                round.failed(&text, (ask.after, got), e);
                return;
            }
        };
        round.page_read(asked.elapsed());
        let held: usize = page.events.iter().map(|e| e.json().len()).sum();
        hold.give(bytes.saturating_sub(held));
        got += page.events.len();
        let empty_more = page.more && page.events.is_empty();
        let more = page.more && !page.events.is_empty();
        if let Some(last) = page.events.last() {
            ask.after = Some(After::of(last));
        }
        for e in page.events {
            let n = e.json().len();
            // The newest version of an address alone, over every page of
            // the question (pages are newest first; with two regions a
            // later page can hold an older version).
            let newest = e.address().is_none_or(|a| addresses.insert((*a.pubkey, a.kind, a.d.to_string())));
            if newest && !relay.heard.had(e.id()) {
                let e = Arc::new(e);
                if round.listed {
                    for (conn, sub) in round.serve.get(&text).into_iter().flatten() {
                        send_one(&round, &lists, *conn, sub.clone(), &e).await;
                    }
                } else {
                    for (conn, sub) in relay.index.matching(&e) {
                        send_one(&round, &lists, conn.0, sub, &e).await;
                    }
                }
            }
            hold.give(n);
        }
        if empty_more {
            // An empty page whose walk is not over (the store stopped at
            // what it may read): never the end of the question. Asked again
            // a few times, then left for the next round, from here.
            add(&relay.counters.catchup_empty_pages);
            empty_in_row += 1;
            if empty_in_row >= EMPTY_PAGES_IN_ROW {
                round.failed(&text, (ask.after, got), Failed::Busy("pages of the store came back empty while it told more".into()));
                return;
            }
            continue;
        }
        empty_in_row = 0;
        if !more {
            break;
        }
        // The page is sent: a later round goes on after it.
        lock(&round.cursors).insert(text.clone(), (ask.after, got));
    }
    lock(&round.cursors).remove(&text);
    lock(&round.done).insert(text);
}

/// `e` to the subscription `sub` of `conn` if it is one of the round, as it
/// was, takes it, and did not have it from a catch-up; whether it went. A
/// client that does not take it within the time its bytes give it
/// (`NET_DRAIN_PER_MIB_SECS`) is closed `1008 too slow`.
async fn send_one(round: &RegionRound, lists: &Lists, conn: u64, sub: SubId, e: &Arc<Event>) -> bool {
    let k = (conn, sub);
    let Some(filters) = round.subs.get(&k) else { return false };
    let Some(sh) = round.relay.conn(conn) else { return false };
    // Asked anew meanwhile: its own answer has it.
    if !lock(&sh.subs).get(&k.1).is_some_and(|(now, _)| Arc::ptr_eq(now, filters)) {
        return false;
    }
    // Its own filters judge it, as its own read would have.
    if !filters.iter().any(|f| f.matches(e)) {
        return false;
    }
    if !sh.peer && !lists.hands_out(e) {
        return false;
    }
    let local = round.local();
    {
        let mut counts = lock(&round.counts);
        let n = counts.entry(k.clone()).or_default();
        if *n >= round.most {
            if lock(&round.capped).insert(k.clone()) {
                add(if local { &round.relay.counters.gap_capped } else { &round.relay.counters.region_capped });
            }
            return false;
        }
        if !round.relay.caught.first(conn, &k.1, e.id()) {
            return false;
        }
        *n += 1;
    }
    // A second look that runs after this round forgot what it caught leaves it out too.
    crate::answer::note_live(&sh, &k.1, e.id());
    let frame = crate::answer::msg(&k.1, e);
    let per_mib = round.relay.live.get().net.drain_per_mib_secs.as_secs_f64();
    let wait = round.relay.live.get().subs.catchup_send_ms + Duration::from_secs_f64(per_mib * frame.len() as f64 / (1u64 << 20) as f64);
    match tokio::time::timeout(wait, sh.out.send(frame)).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => return false,
        Err(_) => {
            add(&round.relay.counters.catchup_slow_closed);
            vrelay_config::rare!(warn, "a connection that did not read its catch-up closed as too slow");
            sh.out.close(vrelay_net::close::SLOW, "too slow");
            return false;
        }
    }
    round.sent_n.fetch_add(1, Ordering::Relaxed);
    add(&round.relay.counters.gap_sent);
    if !local {
        add(&round.relay.counters.region_sent);
    }
    true
}

/// One round of a catch-up of the live bus; the catch-up again later when
/// questions were left (each goes on from where it stopped), its trailing
/// pass after one that held a reconnect, `None` when it is over.
async fn local_round(relay: &Arc<Relay>, mut l: LocalCatch) -> Option<LocalCatch> {
    let c = relay.live.get();
    let r = &c.region;
    l.at = None;
    let began = *l.began.get_or_insert_with(Instant::now);
    if l.trailing && l.tries == 0 {
        add(&relay.counters.gap_trailing);
    }
    let started = Instant::now();
    let (done, failed) = questions(relay, Spec::Local { from_ms: l.from_ms, fresh_ms: l.fresh_ms }, &l.done, &l.cursors).await;
    if l.trailing {
        add_n(&relay.counters.gap_trailing_sent, done.sent as u64);
    }
    add_n(&relay.counters.gap_pages, done.pages as u64);
    let Some(failed) = failed else {
        info!(
            subs = done.subs, sent = done.sent, capped = done.capped, trailing = l.trailing, pages = done.pages,
            took_ms = started.elapsed().as_millis() as u64, since_first_ms = began.elapsed().as_millis() as u64,
            page_p50_ms = done.page_q(0.5), page_p99_ms = done.page_q(0.99),
            "the open subscriptions caught up after a gap of the live bus"
        );
        if l.trailing || !l.reconnect {
            return None;
        }
        // What was published while the subscriptions were not held again is
        // stored, but may be stored after this round read it: read once more
        // when they are (a dropped event has no such wait: nothing was
        // unheard after it).
        let mut t = LocalCatch::new(l.from_ms, false, Instant::now());
        t.at = None;
        t.trailing = true;
        t.wait = Some(Trail::now(relay));
        return Some(t);
    };
    let progress = done.pages > 0;
    if progress {
        l.tries = 0;
    } else {
        l.tries += 1;
    }
    let early = began.elapsed() < r.catchup_retry_early_secs;
    if l.tries >= r.catchup_tries && !early {
        warn!(tries = l.tries, sent = done.sent, left = done.left, "the catch-up of a gap of the live bus is given up: this datacenter could not be read ({failed}); the connections that missed it are closed to come back and ask again");
        give_up(relay, &done.left_subs);
        return None;
    }
    let factor = u32::try_from(l.tries.saturating_sub(1)).ok().and_then(|n| 1u32.checked_shl(n)).unwrap_or(u32::MAX);
    let wait = if progress { r.catchup_retry_first_ms } else { r.catchup_retry_first_ms.saturating_mul(factor).min(r.catchup_retry_early_max_ms) };
    warn!(tries = l.tries, sent = done.sent, left = done.left, pages = done.pages, wait_ms = wait.as_millis() as u64, "the catch-up of a gap of the live bus left questions, asked again from where they stopped: {failed}");
    l.at = Some(Instant::now() + wait);
    Some(l)
}

/// The beat of this region, every `REGION_BEAT_MS`, with the age of the
/// oldest event of this relay waiting for its writer (spec/cluster.md
/// 2.6). Started only with other regions.
pub(crate) async fn beats(relay: Arc<Relay>) {
    let mut t = tokio::time::interval(relay.live.get().region.beat_ms);
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut behind = Duration::ZERO;
    loop {
        t.tick().await;
        // Neither the answers of the writers (a busy task) nor a slow
        // client of the bus hold a beat back past the next: the backlog of
        // the beat before is told when the answers are late.
        let every = relay.live.get().region.beat_ms;
        if let Ok(b) = tokio::time::timeout(every, relay.oldest_waiting()).await {
            behind = b.unwrap_or_default();
        }
        match tokio::time::timeout(every, relay.bus.beat(behind)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => vrelay_config::rare!(warn, "the beat of the region was not published: {e}"),
            Err(_) => vrelay_config::rare!(warn, "the beat of the region was not published within REGION_BEAT_MS"),
        }
    }
}

/// The settle of a region, for a stored answer of `f` (relay.rs): whether
/// its window reaches into the gap.
pub(crate) fn reaches(s: &Settle, f: &Filter) -> bool {
    f.until().is_none_or(|u| u.saturating_mul(1000) >= s.from_ms)
}

/// A catch-up given up: the connections of the subscriptions that asked
/// what it could not read are closed `1013 try again later`, as a stored
/// answer that could not be read closes its own, so the app comes back and
/// asks again (a review: a failed question was dropped in silence, its
/// subscriptions open and never sent what they missed).
fn give_up(relay: &Relay, subs: &[SubKey]) {
    let conns: HashSet<u64> = subs.iter().map(|k| k.0).collect();
    for conn in conns {
        if let Some(sh) = relay.conn(conn) {
            if !sh.out.is_closed() {
                add(&relay.counters.catchup_given_up_closed);
            }
            relay.busy(&sh, "a catch-up after a gap that could not be read");
        }
    }
}
