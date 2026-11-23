// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The stored answer of a REQ, page by page, and everything else that
//! sends stored events to a subscription: what is asked again after a
//! spill, the second look, the catch-up of the live bus (catchup.rs).
//!
//! A second security review: each filter's whole result (500 events of 128
//! KB) was loaded before any room was asked, an answer waiting for the one
//! before it kept its events, and the questions asked again after an
//! answer were read whole outside the room, a filter at a time, the same
//! event once a filter. Now:
//!
//! - The store is read a page at a time ([`vrelay_store::Store::page`]),
//!   each page's bytes reserved in the [`Room`](crate::shares::Room) before
//!   it is read and given back as its events are queued to the connection.
//!   Before an answer's turn only a page that fits at once is read ahead;
//!   past it the answer waits for its turn, holding nothing more.
//! - The sources of a filter (the store here, the datacenter of a region
//!   that settles, the memories) are merged as they come: newest first, an
//!   event once, the newest version of an address, at most its `limit`.
//! - An event goes once in the whole question, whatever filter gives it,
//!   and the question sends at most `SUBS_ANSWER_MAX_EVENTS` (the same for
//!   what is asked again after it).
//! - Every read of it is counted against one budget of the store
//!   (`STORE_MAX_*`, vrelay-store budget.rs), every filter, page and try.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::time::Instant;
use vrelay_net::close;
use vrelay_policy::Lists;
use vrelay_proto::{Event, EventId, Filter, RelayMsg, SubId};
use vrelay_store::{After, PageAsk, StoreError};

use crate::metrics::add;
use crate::reads::Failed;
use crate::recent::newest_first;
use crate::relay::{keyless, lock, unix_now, Relay, Settle, Shared, Turn};
use crate::shares::{Caps, Hold, Holder};

/// Why an answer stopped.
pub(crate) enum Stop {
    /// The connection is gone (or was closed as too slow).
    Closed,
    /// No turn of the store in time: the connection is closed to come back
    /// later.
    Busy(String),
    /// The store refused or failed the question.
    Failed(Failed),
}

impl From<Failed> for Stop {
    fn from(f: Failed) -> Stop {
        match f {
            Failed::Busy(why) => Stop::Busy(why),
            other => Stop::Failed(other),
        }
    }
}

/// Which events a sending leaves out besides those it sent.
#[derive(Clone, Copy)]
pub(crate) enum Skip {
    Nothing,
    /// Those heard live after this time (unix ms): the second look of a
    /// subscription whose list of live ones overflowed.
    HeardAfter(u64),
}

/// One source of a filter: the store here or in another datacenter, read a
/// page at a time. Its events wait in `buf` with the room they hold.
struct Source {
    filter: Filter,
    dc: Option<String>,
    arrived_us: Option<i64>,
    after: Option<After>,
    more: bool,
    buf: VecDeque<(Arc<Event>, usize)>,
    /// The region that settles, whose datacenter this is.
    settle: Option<Arc<Settle>>,
    /// A heavy question (`SUBS_HEAVY_IDS`).
    heavy: bool,
    /// Pages read: the first is small (`SUBS_ANSWER_SMALL_BYTES`, one
    /// largest event at least), the rest `SUBS_ANSWER_PAGE_BYTES`.
    pages: u32,
    /// After the last event taken out of `buf`: where it is read again
    /// from when its page is given back ([`Source::rewind`]).
    sent: Option<After>,
}

impl Source {
    fn here(f: &Filter, arrived_us: Option<i64>, heavy: bool) -> Source {
        let mut filter = f.clone();
        filter.set_limit(None);
        Source { filter, dc: None, arrived_us, after: None, more: true, buf: VecDeque::new(), settle: None, heavy, pages: 0, sent: None }
    }

    /// Its page given back unsent, to be read again after what it sent: a
    /// merge of several sources never waits for room while it holds a page
    /// of another (a capacity test of a restart: answers held part of the
    /// room and waited for more, and none finished).
    fn rewind(&mut self, hold: &mut Hold<'_>) {
        if self.buf.is_empty() {
            return;
        }
        let held: usize = self.buf.drain(..).map(|(_, n)| n).sum();
        hold.give(held);
        self.after = self.sent;
        self.more = true;
    }
}

/// The order of the answers: whether `a` comes before `b`.
fn first(a: &Event, b: &Event) -> bool {
    a.created_at() > b.created_at() || (a.created_at() == b.created_at() && a.id() < b.id())
}

/// The sending of stored events to one subscription, within the room of
/// its connection, after the answer before it (`turn`), as one question.
pub(crate) struct Answer<'a> {
    r: &'a Relay,
    sh: &'a Shared,
    sub: &'a SubId,
    hold: Hold<'a>,
    caps: Caps,
    turn: Option<Turn>,
    _mine: Option<oneshot::Sender<()>>,
    /// Ids sent (or passed over as not handed out) in this question.
    pub(crate) sent: HashSet<EventId>,
    /// Events still to send in this question.
    pub(crate) left: usize,
    /// Events sent.
    pub(crate) count: usize,
    lists: Arc<Lists>,
    skip: Skip,
    /// A catch-up does not wait for a client that does not read: each
    /// frame within the time its bytes give it (`NET_DRAIN_PER_MIB_SECS`),
    /// past it the connection is closed `1008 too slow`.
    paced: Option<Instant>,
    /// Nothing is sent: the ids it would send are kept in `found` (the
    /// first read of a second look).
    pub(crate) dry: bool,
    pub(crate) found: Vec<EventId>,
}

impl<'a> Answer<'a> {
    pub(crate) fn new(r: &'a Relay, sh: &'a Shared, sub: &'a SubId, turn: Option<Turn>, left: usize) -> Answer<'a> {
        Answer {
            r,
            sh,
            sub,
            hold: Hold::new(&r.room, &sh.holder),
            caps: Caps::of(&r.live.get(), r.room.total()),
            turn,
            _mine: None,
            sent: HashSet::new(),
            left,
            count: 0,
            lists: r.lists(),
            skip: Skip::Nothing,
            paced: None,
            dry: false,
            found: Vec::new(),
        }
    }


    pub(crate) fn skipping(mut self, skip: Skip) -> Answer<'a> {
        self.skip = skip;
        self
    }

    /// The answer before this one is out.
    pub(crate) async fn wait_turn(&mut self) {
        if let Some(t) = self.turn.take() {
            self._mine = Some(t.wait().await);
        }
    }

    /// Room for `n` more bytes: before the turn only when it is there now
    /// (a page read ahead), else after the turn, waited for in the queue of
    /// its address for as long as its connection is open. A full share is
    /// no failure of the store (spec/compat.md 2): the REQ stays pending and
    /// goes on when room comes, as the readers before it give it back, and
    /// nobody reconnects to ask everything again (nostr-sdk comes back in
    /// 10 ± 3 s and asks all its REQs, which is more load, not less). One
    /// that waited past `SUBS_READ_WAIT_MS` is counted
    /// (`answer_bytes_busy`).
    async fn room(&mut self, n: usize) -> Result<(), Stop> {
        if self.turn.is_some() {
            if self.hold.try_grow(n, &self.caps, true) {
                return Ok(());
            }
            self.wait_turn().await;
        }
        if self.hold.try_grow(n, &self.caps, false) {
            return Ok(());
        }
        let wait = self.r.live.get().subs.read_wait_ms;
        let mut counted = false;
        loop {
            if self.hold.grow(n, &self.caps, Instant::now() + wait, &self.r.counters).await {
                return Ok(());
            }
            if self.sh.out.is_closed() {
                return Err(Stop::Closed);
            }
            if !counted {
                counted = true;
                add(&self.r.counters.answer_bytes_busy);
            }
        }
    }

    /// The next page of `s`, at most `rows` events, in its room. It never
    /// waits for room while another source of the merge holds a page: those
    /// pages are given back first, to be read again after what each sent.
    async fn page(&mut self, s: &mut Source, rows: usize, before: &mut [Source], after: &mut [Source]) -> Result<(), Stop> {
        let c = self.r.live.get();
        let rows = rows.max(1);
        // Most answers are a few events: the first page is reserved small
        // (and so never waits behind the room of others), the next whole.
        let page = if s.pages == 0 { self.caps.small.max(c.limits.max_event_bytes).min(self.caps.page) } else { self.caps.page };
        s.pages += 1;
        let bytes = page.min(rows.saturating_mul(c.limits.max_event_bytes)).max(1);
        let others = before.iter().chain(after.iter()).any(|o| !o.buf.is_empty());
        if !others {
            self.room(bytes).await?;
        } else if !self.hold.try_grow(bytes, &self.caps, self.turn.is_some()) {
            for o in before.iter_mut().chain(after.iter_mut()) {
                o.rewind(&mut self.hold);
            }
            add(&self.r.counters.answer_rewound);
            self.room(bytes).await?;
        }
        let ask = PageAsk { after: s.after, rows, bytes, arrived_us: s.arrived_us, dc: s.dc.clone() };
        let now = unix_now();
        let (r, sh) = (self.r, self.sh);
        let read = match &s.settle {
            None if s.heavy => r.read_heavy(sh, || r.store.page(&s.filter, now, &ask)).await,
            None => r.read(sh, || r.store.page(&s.filter, now, &ask)).await,
            Some(settle) => r.read_remote(sh, settle, &s.filter, now, &ask).await,
        };
        let page = match read {
            Ok(p) => p,
            Err(e) => {
                self.hold.give(bytes);
                s.more = false;
                if s.settle.is_some() {
                    // That datacenter is left: this one's answer stands.
                    return Ok(());
                }
                return Err(e.into());
            }
        };
        let held: usize = page.events.iter().map(|e| e.json().len()).sum();
        self.hold.give(bytes.saturating_sub(held));
        s.more = page.more && !page.events.is_empty();
        if let Some(last) = page.events.last() {
            s.after = Some(After::of(last));
        }
        s.buf.extend(page.events.into_iter().map(|e| {
            let n = e.json().len();
            (Arc::new(e), n)
        }));
        Ok(())
    }

    /// One filter: its sources and what the memories gave (newest first),
    /// merged as they come, at most `cap`.
    async fn merge(&mut self, mut sources: Vec<Source>, memory: Vec<Arc<Event>>, cap: usize, resent: bool) -> Result<(), Stop> {
        let mut memory: VecDeque<Arc<Event>> = memory.into();
        let mut ids = HashSet::new();
        let mut addresses = HashSet::new();
        let mut n = 0usize;
        let mut passed = 0usize;
        let out = loop {
            if n >= cap || self.left == 0 {
                break Ok(());
            }
            let mut err = None;
            for i in 0..sources.len() {
                if !(sources[i].buf.is_empty() && sources[i].more) {
                    continue;
                }
                let (before, rest) = sources.split_at_mut(i);
                let Some((s, after)) = rest.split_first_mut() else { break };
                if let Err(e) = self.page(s, cap - n, before, after).await {
                    err = Some(e);
                    break;
                }
            }
            if let Some(e) = err {
                break Err(e);
            }
            // The newest head of the sources and the memories.
            let mut best: Option<usize> = None;
            for (i, s) in sources.iter().enumerate() {
                if let Some((e, _)) = s.buf.front() {
                    if best.is_none_or(|b| first(e, &sources[b].buf[0].0)) {
                        best = Some(i);
                    }
                }
            }
            let mem_first = memory.front().is_some_and(|m| best.is_none_or(|b| first(m, &sources[b].buf[0].0)));
            let (e, held) = if mem_first {
                match memory.pop_front() {
                    Some(m) => (m, 0),
                    None => break Ok(()),
                }
            } else {
                let Some(b) = best else { break Ok(()) };
                match sources[b].buf.pop_front() {
                    Some(x) => {
                        sources[b].sent = Some(After::of(&x.0));
                        x
                    }
                    None => break Ok(()),
                }
            };
            let fresh = ids.insert(*e.id()) && e.address().is_none_or(|a| addresses.insert((*a.pubkey, a.kind, a.d.to_string())));
            if !fresh {
                self.hold.give(held);
                continue;
            }
            // Counted toward the filter's `limit` only when it is one of the
            // filter's answer for this client (a review: the events left out
            // for a blocked author were counted, and `limit N` gave fewer);
            // those left out at most `SUBS_ANSWER_MAX_EVENTS` a filter.
            match self.send(&e, held, resent).await {
                Ok(true) => n += 1,
                Ok(false) => {
                    passed += 1;
                    if passed >= self.r.live.get().subs.answer_max_events.max(1) {
                        break Ok(());
                    }
                }
                Err(e) => break Err(e),
            }
        };
        // What the sources read and did not send: its room back.
        for s in sources {
            for (_, held) in s.buf {
                self.hold.give(held);
            }
        }
        out
    }

    /// `e` to the subscription, unless this question sent it (or it is
    /// not handed out, or left out); its room given back once queued.
    async fn send(&mut self, e: &Arc<Event>, held: usize, resent: bool) -> Result<bool, Stop> {
        let skip = match self.skip {
            Skip::Nothing => false,
            Skip::HeardAfter(ms) => self.r.heard.heard_ms(e.id()).is_some_and(|t| t > ms),
        };
        if skip || (!self.sh.peer && !self.lists.hands_out(e)) {
            self.hold.give(held);
            return Ok(false);
        }
        // Sent for a filter before: one of this filter's answer all the same.
        if !self.sent.insert(*e.id()) {
            self.hold.give(held);
            return Ok(true);
        }
        // While catch-ups are under way, what one of them sent the
        // subscription is not sent again, and what this sends is kept for
        // them (an answer in flight at a reconnect, and its catch-up).
        if !self.dry && !self.r.caught.first(self.sh.out.conn_id(), self.sub, e.id()) {
            self.hold.give(held);
            return Ok(true);
        }
        if self.dry {
            self.found.push(*e.id());
            self.hold.give(held);
            self.left = self.left.saturating_sub(1);
            return Ok(true);
        }
        self.wait_turn().await;
        let frame = msg(self.sub, e);
        let len = frame.len();
        let r = match self.paced {
            None => self.sh.out.send(frame).await.map_err(|_| Stop::Closed),
            Some(until) => {
                // Its bytes give it more time: NET_DRAIN_PER_MIB_SECS a MiB.
                let per_mib = self.r.live.get().net.drain_per_mib_secs.as_secs_f64();
                let until = until + Duration::from_secs_f64(per_mib * len as f64 / (1u64 << 20) as f64);
                self.paced = Some(until);
                match tokio::time::timeout_at(until, self.sh.out.send(frame)).await {
                    Ok(r) => r.map_err(|_| Stop::Closed),
                    Err(_) => {
                        add(&self.r.counters.catchup_slow_closed);
                        vrelay_config::rare!(warn, "a connection that did not read its catch-up closed as too slow");
                        self.sh.out.close(close::SLOW, "too slow");
                        Err(Stop::Closed)
                    }
                }
            }
        };
        self.hold.give(held);
        r?;
        self.left = self.left.saturating_sub(1);
        self.count += 1;
        if resent {
            add(&self.r.counters.live_resent);
        }
        Ok(true)
    }

    /// What one filter gives of the store and the memories, as a stored
    /// answer: within `REGION_SETTLE_SECS` after a gap of another region,
    /// merged with what that region's datacenter took since the gap began.
    pub(crate) async fn stored(&mut self, f: &Filter) -> Result<(), Stop> {
        let r = self.r;
        let c = r.live.get();
        if f.never() {
            return Ok(());
        }
        let cap = f.limit().map_or(c.limits.max_filter_limit, |l| usize::try_from(l).unwrap_or(usize::MAX).min(c.limits.max_filter_limit));
        if cap == 0 {
            return Ok(());
        }
        let now = unix_now();
        let mem_only = f.kinds().is_some_and(|ks| ks.iter().all(|k| r.memory_kind(*k)));
        let mut sources = Vec::new();
        if !mem_only && !keyless(f) {
            let heavy = f.ids().is_some_and(|ids| ids.len() > c.subs.heavy_ids);
            sources.push(Source::here(f, None, heavy));
            if r.regions_on {
                for s in r.settling().into_iter().filter(|s| crate::catchup::reaches(s, f)) {
                    if vrelay_bus::unix_ms() < s.unreadable_until_ms.load(Ordering::Relaxed) {
                        continue;
                    }
                    let mut src = Source::here(f, Some(i64::try_from(s.from_ms.saturating_mul(1000)).unwrap_or(i64::MAX)), false);
                    src.dc = Some(s.region.clone());
                    src.settle = Some(s);
                    sources.push(src);
                }
            }
        }
        if sources.len() > 1 {
            add(&r.counters.region_merged);
        }
        r.recall_presence(self.sh, f, now).await;
        let mut memory = r.presence.query(f, now, cap);
        memory.extend(r.recent.query(f, now, cap));
        newest_first(&mut memory);
        self.merge(sources, memory, cap, false).await
    }

    /// What `filters` give of what came since `since_ms` (unix ms), as a
    /// catch-up asks it: the rows written since then less
    /// `SUBS_GAP_MARGIN_SECS` and the age of the oldest event still waiting
    /// for its writer, the memories by `created_at`; at most what is
    /// `left` of the question, every filter together.
    pub(crate) async fn arrived(&mut self, filters: &[Filter], since_ms: u64, resent: bool) -> Result<(), Stop> {
        let r = self.r;
        let c = r.live.get();
        let s = &c.subs;
        let behind = r.oldest_waiting().await.unwrap_or_default();
        let margin = u64::try_from((s.gap_margin_secs + behind).as_millis()).unwrap_or(u64::MAX);
        let lo_ms = since_ms.saturating_sub(margin);
        let arrived_us = i64::try_from(lo_ms.saturating_mul(1000)).unwrap_or(i64::MAX);
        let (floor, now) = (lo_ms / 1000, unix_now());
        for f in filters.iter().filter(|f| !f.never() && !keyless(f)) {
            if self.left == 0 {
                break;
            }
            if f.until().is_some_and(|u| u < floor) {
                continue;
            }
            let mut q = f.clone();
            q.set_limit(None);
            q.set_since(Some(f.since().map_or(floor, |x| x.max(floor))));
            let mut sources = Vec::new();
            if !q.kinds().is_some_and(|ks| ks.iter().all(|k| r.memory_kind(*k))) {
                // By `created_at` as far back as the kind can be dated: the
                // write time of its rows says what came since.
                let dated_back = f.kinds().is_none_or(|ks| ks.iter().any(|k| s.gap_backdated_kinds.contains(k)));
                let mut back = q.clone();
                if dated_back {
                    let low = floor.saturating_sub(s.gap_backdated_secs.as_secs());
                    back.set_since(Some(f.since().map_or(low, |x| x.max(low))));
                }
                let heavy = f.ids().is_some_and(|ids| ids.len() > s.heavy_ids);
                sources.push(Source::here(&back, Some(arrived_us), heavy));
            }
            let left = self.left;
            let mut memory = r.presence.query(&q, now, left);
            memory.extend(r.recent.query(&q, now, left));
            newest_first(&mut memory);
            self.merge(sources, memory, left, resent).await?;
        }
        Ok(())
    }
}

/// The place of one answer among `SUBS_ANSWERS_PER_CONN` of its
/// connection, taken by the answer itself (its REQ frame does not wait for
/// it), after the answer asked before it took its own: the places go in the
/// order asked, as the turns do.
pub(crate) struct Places {
    pub(crate) slots: Arc<tokio::sync::Semaphore>,
    /// The answers of the process that may be made (`SUBS_ANSWERS_LIVE`):
    /// asked after this connection's place, so one connection waits for
    /// one of them at a time and the connections take turns.
    pub(crate) live: Arc<tokio::sync::Semaphore>,
    /// Told when the answer before has its place (or ended).
    pub(crate) before: Option<oneshot::Receiver<()>>,
    /// Told when this one has its own.
    pub(crate) mine: Option<oneshot::Sender<()>>,
}

impl Places {
    async fn take(mut self) -> Option<Placed> {
        if let Some(b) = self.before.take() {
            let _ = b.await;
        }
        let slot = self.slots.clone().acquire_owned().await.ok()?;
        let live = self.live.clone().acquire_owned().await.ok()?;
        if let Some(m) = self.mine.take() {
            let _ = m.send(());
        }
        Some((slot, live))
    }
}

/// An answer's place among its connection's and among the process's.
pub(crate) type Placed = (tokio::sync::OwnedSemaphorePermit, tokio::sync::OwnedSemaphorePermit);

/// An EVENT frame of a subscription.
pub(crate) fn msg(sub: &SubId, e: &Event) -> Bytes {
    let mut out = Vec::new();
    RelayMsg::Event { sub, event: e }.write(&mut out);
    Bytes::from(out)
}

impl Relay {
    /// A read of a page in the datacenter of a region that settles, out of
    /// this datacenter's turns (a read across the ocean held a turn here for
    /// its round trips): a turn of its connection and one of
    /// `SUBS_GAP_QUERIES`, asked once. A datacenter that does not answer is
    /// not asked again for `REGION_CATCHUP_RETRY_FIRST_MS`.
    pub(crate) async fn read_remote(&self, sh: &Shared, s: &Settle, f: &Filter, now: u64, ask: &PageAsk) -> Result<vrelay_store::Page, Failed> {
        let Ok(_mine) = sh.reads.acquire().await else { return Err(Failed::Busy("the relay is stopping".into())) };
        let Ok(_slot) = self.remote_reads.acquire().await else { return Err(Failed::Busy("the relay is stopping".into())) };
        match self.store.page(f, now, ask).await {
            Ok(p) => Ok(p),
            Err(StoreError::Unsupported(why)) => Err(Failed::Unsupported(why)),
            Err(e) => {
                add(&self.counters.region_reads_failed);
                let wait = u64::try_from(self.live.get().region.catchup_retry_first_ms.as_millis()).unwrap_or(u64::MAX);
                s.unreadable_until_ms.store(vrelay_bus::unix_ms().saturating_add(wait), Ordering::Relaxed);
                vrelay_config::rare!(warn, region = %s.region, "a stored answer was not merged with the datacenter of a region after its gap, this one's alone: {e}");
                Err(Failed::Broken(e))
            }
        }
    }

    /// The holder of the room of the relay's own reads (a catch-up of a
    /// region, which serves every subscription of a key).
    pub(crate) fn own_holder(&self) -> &Holder {
        &self.own
    }
}

/// The ids a subscription's live side sent since it was in the index,
/// kept while its second look waits (`REGION_SECOND_LOOK_MS`): they are
/// left out by it exactly, not by the time they were heard (a live event
/// heard in the millisecond of the index, or before it and handed after,
/// was sent twice).
#[derive(Default)]
pub(crate) struct Looked {
    /// The REQ it is of (`Shared::gen`): a look of an answer replaced
    /// forgets nothing of the new one.
    pub(crate) gen: u64,
    pub(crate) ids: HashSet<EventId>,
    /// The most kept (`SUBS_ANSWER_MAX_EVENTS`).
    pub(crate) most: usize,
    /// More came than are kept: the time they were heard decides too.
    pub(crate) overflow: bool,
}

impl Looked {
    pub(crate) fn new(most: usize) -> Looked {
        Looked { gen: 0, ids: HashSet::new(), most: most.max(1), overflow: false }
    }

    pub(crate) fn note(&mut self, id: EventId) {
        if self.ids.len() >= self.most {
            self.overflow = true;
        } else {
            self.ids.insert(id);
        }
    }
}

/// Of the events a second look found, those to send: not sent by its
/// answer, not sent by its live side, and, when that list overflowed, not
/// heard live after the subscription was in the index.
pub(crate) fn left_for_second_look(found: &[EventId], answer: &HashSet<EventId>, live: &Looked, heard_after: impl Fn(&EventId) -> bool) -> Vec<EventId> {
    found.iter().filter(|id| !answer.contains(*id) && !live.ids.contains(*id) && !(live.overflow && heard_after(id))).copied().collect()
}

/// The live frame `id` reached the subscription `sub` of `sh`: its second
/// look leaves it out.
pub(crate) fn note_live(sh: &Shared, sub: &SubId, id: &EventId) {
    if sh.looks_n.load(Ordering::Relaxed) == 0 {
        return;
    }
    if let Some(l) = lock(&sh.looks).get_mut(sub) {
        l.note(*id);
    }
}

impl Relay {
    /// The stored answer of a REQ, `EOSE`, then the live events held
    /// meanwhile that were not among the stored ones. The answer goes out
    /// when the answer before it is out (`turn`), so the answers keep the
    /// order of the questions, as strfry's did; a page may be read ahead of
    /// it when the room is there at once. The filters are read and sent one
    /// after another, each newest first, an event once in the whole
    /// question (where it first came: the recorded `queries.order`). When
    /// more came meanwhile than was held (`Catch::spilled`), what came since
    /// the question is asked again after the `EOSE` (within
    /// `SUBS_ANSWER_MAX_EVENTS` in all), and again while that too
    /// overflows: the relay was behind, not the client, so no connection is
    /// closed for it.
    ///
    /// A REQ that made this relay listen to a key it
    /// did not hear before (`fresh`: when it was in the index, unix ms) is
    /// looked at once more ([`Relay::second_look`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn answer(
        self: Arc<Self>,
        sh: Arc<Shared>,
        conn: u64,
        sub: SubId,
        filters: Arc<[Filter]>,
        gen: u64,
        turn: Option<Turn>,
        fresh: Option<u64>,
        slots: Option<Places>,
        stopped: oneshot::Receiver<()>,
    ) {
        // It ends the moment its connection does, whatever it waits for (its
        // place, room, a turn of the store, the client's queue): what it
        // holds goes back by its drop (a capacity test: answers of
        // connections whose sockets were gone held the room of every other).
        let out = sh.out.clone();
        tokio::select! {
            biased;
            () = out.closed() => sh.forget_look(&sub, gen),
            // Asked anew under its id (the sender dropped): the REQ before it
            // stops (its look is the new one's, kept).
            _ = stopped => {}
            () = self.answer_whole(&sh, conn, &sub, &filters, gen, turn, fresh, slots) => {}
        }
    }

    /// [`Relay::answer`] while its connection is open: its place first
    /// (none for a REQ that asks nothing stored), then the answer. What
    /// waits for its place is small: the answer itself is made then, on the
    /// heap (a capacity test: 170 000 answers waiting after a restart, each
    /// the size of a whole answer, took serve to its MemoryMax).
    #[allow(clippy::too_many_arguments)]
    async fn answer_whole(
        &self,
        sh: &Arc<Shared>,
        conn: u64,
        sub: &SubId,
        filters: &Arc<[Filter]>,
        gen: u64,
        turn: Option<Turn>,
        fresh: Option<u64>,
        slots: Option<Places>,
    ) {
        let slot = match slots {
            Some(p) => match p.take().await {
                Some(s) => Some(s),
                None => return,
            },
            None => None,
        };
        let look = Box::pin(self.answered(sh.clone(), conn, sub.clone(), filters.clone(), gen, turn, fresh, slot)).await;
        // The answer gone (its future freed), the look waits in this small
        // task, made only when it runs.
        if let Some((sent, indexed_ms, wait)) = look {
            Box::pin(self.second_look(sh, sub, filters, sent, indexed_ms, wait)).await;
        }
        sh.forget_look(sub, gen);
    }

    /// The answer in its place: the stored events, `EOSE`, the live ones
    /// held meanwhile; what its second look needs, when it has one.
    #[allow(clippy::too_many_arguments)]
    async fn answered(
        &self,
        sh: Arc<Shared>,
        conn: u64,
        sub: SubId,
        filters: Arc<[Filter]>,
        gen: u64,
        turn: Option<Turn>,
        fresh: Option<u64>,
        slot: Option<Placed>,
    ) -> Option<(HashSet<EventId>, u64, Duration)> {
        let c = self.live.get();
        let budget = vrelay_store::Budget::of(&c);
        let sent = vrelay_store::budget::within(budget, self.answer_in(&sh, conn, &sub, &filters, gen, turn)).await;
        // Its place among `SUBS_ANSWERS_PER_CONN` ends with its `EOSE` (a
        // review: the second look held it for `REGION_SECOND_LOOK_MS` and a
        // read, and the ninth REQ of the app at its start held the reading
        // of the connection, its EVENTs and their OKs behind it).
        drop(slot);
        let sent = sent?;
        let wait = c.region.second_look_ms;
        match (fresh, !wait.is_zero() && self.asks_store(&filters)) {
            (Some(indexed_ms), true) => Some((sent, indexed_ms, wait)),
            _ => None,
        }
    }

    /// [`Relay::answer`] up to its second look: the ids it sent, or `None`
    /// when it ended otherwise.
    async fn answer_in(&self, sh: &Arc<Shared>, conn: u64, sub: &SubId, filters: &[Filter], gen: u64, turn: Option<Turn>) -> Option<HashSet<EventId>> {
        let most = self.live.get().subs.answer_max_events.max(1);
        let mut a = Answer::new(self, sh, sub, turn, most);
        for f in filters {
            if a.left == 0 {
                add(&self.counters.answer_capped);
                break;
            }
            match a.stored(f).await {
                Ok(()) => {}
                Err(Stop::Closed) => return None,
                Err(Stop::Busy(why)) => {
                    self.busy(sh, &why);
                    return None;
                }
                Err(Stop::Failed(e)) => {
                    a.wait_turn().await;
                    self.failed(sh, conn, sub, gen, e).await;
                    return None;
                }
            }
        }
        a.wait_turn().await;
        crate::metrics::add_n(&self.counters.stored_sent, a.count as u64);
        if sh.out.send(crate::relay::frame_bytes(&vrelay_policy::Frame::Eose(sub.clone()))).await.is_err() {
            return None;
        }
        // What may be asked again after the answer, every round together.
        let mut again = most;
        loop {
            let spilled_since = {
                // Under the lock, so a live event that comes now waits for these.
                let mut catching = lock(&sh.catching);
                let c = catching.get_mut(sub).filter(|c| c.gen == gen)?;
                let (held, since) = if c.spilled && again > 0 {
                    // Held anew from now while the store is asked again.
                    let since = c.asked_ms;
                    c.spilled = false;
                    c.asked_ms = vrelay_bus::unix_ms();
                    (c.take_held(), Some(since))
                } else {
                    if c.spilled {
                        add(&self.counters.answer_capped);
                    }
                    (catching.remove(sub).map(|mut c| c.take_held()).unwrap_or_default(), None)
                };
                for (id, frame) in held {
                    if a.sent.insert(id) && self.caught.first(sh.out.conn_id(), sub, &id) {
                        sh.send_held(&id, frame);
                    }
                }
                since
            };
            let Some(since_ms) = spilled_since else { return Some(std::mem::take(&mut a.sent)) };
            // More came meanwhile than was held: the store and the memories
            // have them all.
            add(&self.counters.live_reasked);
            a.left = again;
            match a.arrived(filters, since_ms, true).await {
                Ok(()) => {}
                Err(Stop::Closed) => return None,
                Err(Stop::Busy(why)) => {
                    self.busy(sh, &why);
                    return None;
                }
                Err(Stop::Failed(e)) => {
                    self.failed(sh, conn, sub, gen, e).await;
                    return None;
                }
            }
            again = a.left;
        }
    }

    /// The second look of a REQ that made this relay listen to a key it did
    /// not hear before (spec/cluster.md 2.6, "As built"): this relay's
    /// interest reaches the NATS of another region half a round trip after
    /// it reaches its own, and an event that region took in that time is
    /// not heard live here; nor was it in the stored answer when the copy
    /// of its rows had not come here yet. `REGION_SECOND_LOOK_MS` after the
    /// answer, what came since the question is asked of this datacenter
    /// again, and what neither the answer nor the live side gave is sent:
    /// not an event of the answer, not one the live side sent the
    /// subscription since it was in the index (its own list, [`Looked`]).
    /// What it finds is kept as ids only; `REGION_CATCHUP_DELAY_MS` later
    /// (one just stored here is published live in a moment) those still
    /// unsent are read by their ids and sent, in the room of the
    /// connection. It holds no place of its connection's answers; at most
    /// `REGION_SECOND_LOOKS` of the relay read at once.
    async fn second_look(&self, sh: &Arc<Shared>, sub: &SubId, filters: &Arc<[Filter]>, answered: HashSet<EventId>, indexed_ms: u64, wait: Duration) {
        tokio::time::sleep(wait).await;
        // At most `REGION_SECOND_LOOKS` of the relay read at once.
        let Ok(_place) = self.second_looks.acquire().await else { return };
        let c = self.live.get();
        let budget = vrelay_store::Budget::of(&c);
        vrelay_store::budget::within(budget, self.look(sh, sub, filters, answered, indexed_ms)).await;
    }

    async fn look(&self, sh: &Arc<Shared>, sub: &SubId, filters: &Arc<[Filter]>, answered: HashSet<EventId>, indexed_ms: u64) {
        if sh.out.is_closed() {
            return;
        }
        let same = || lock(&sh.subs).get(sub).filter(|(now, _)| Arc::ptr_eq(now, filters)).map(|(_, at)| *at);
        let Some(asked_ms) = same() else { return };
        add(&self.counters.second_looks);
        let c = self.live.get();
        let most = c.subs.answer_max_events.max(1);
        // The first read: what is there now that nobody sent, as ids.
        let found: Vec<EventId> = {
            let mut a = Answer::new(self, sh, sub, None, most).skipping(Skip::Nothing);
            a.sent = answered.clone();
            let live = lock(&sh.looks).get(sub).map(|l| (l.ids.clone(), l.overflow));
            if let Some((ids, _)) = &live {
                a.sent.extend(ids.iter().copied());
            }
            if live.as_ref().is_some_and(|(_, o)| *o) {
                a = a.skipping(Skip::HeardAfter(indexed_ms));
            }
            match self.found_since(&mut a, filters, asked_ms).await {
                Ok(ids) => ids,
                Err(e) => {
                    vrelay_config::rare!(warn, "the second look of a subscription could not be read: {e}");
                    return;
                }
            }
        };
        if found.is_empty() {
            return;
        }
        tokio::time::sleep(c.region.catchup_delay_ms).await;
        // Closed or asked anew meanwhile: its own answer has it.
        if same().is_none() {
            return;
        }
        let live = lock(&sh.looks).remove(sub).unwrap_or_default();
        let after = |id: &EventId| self.heard.heard_ms(id).is_some_and(|ms| ms > indexed_ms);
        let left = left_for_second_look(&found, &answered, &live, after);
        let most_ids = c.limits.max_filter_ids.max(1);
        let mut a = Answer::new(self, sh, sub, None, most);
        for chunk in left.chunks(most_ids) {
            let mut f = Filter::new();
            f.set_ids(Some(chunk.to_vec()));
            let before = a.count;
            // By their ids: each is one of the filters (it was found by them).
            match a.merge(vec![Source::here(&f, None, chunk.len() > c.subs.heavy_ids)], Vec::new(), chunk.len(), false).await {
                Ok(()) => crate::metrics::add_n(&self.counters.second_look_sent, (a.count - before) as u64),
                Err(_) => return,
            }
        }
    }

    /// The ids of what came since `since_ms` that `a` would send (its
    /// sent ones left out), read a page at a time and not sent.
    async fn found_since(&self, a: &mut Answer<'_>, filters: &[Filter], since_ms: u64) -> Result<Vec<EventId>, String> {
        a.dry = true;
        let r = a.arrived(filters, since_ms, false).await;
        a.dry = false;
        match r {
            Ok(()) => Ok(std::mem::take(&mut a.found)),
            Err(Stop::Closed) => Err("the connection closed".into()),
            Err(Stop::Busy(why)) => Err(why),
            Err(Stop::Failed(e)) => Err(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> EventId {
        EventId([n; 32])
    }

    /// The duplicate of a flaky test of the regions: an event heard in the
    /// millisecond the subscription was put in the index (or heard before it
    /// and handed to it after) passed the rule "heard after the index" and
    /// was sent again by the second look. The live side's own list decides.
    #[test]
    fn the_second_look_leaves_out_what_the_live_side_sent_whatever_its_time() {
        let indexed_ms = 1_000u64;
        // Heard at the very millisecond of the index, and sent live.
        let heard = |i: &EventId| if *i == id(1) { Some(indexed_ms) } else if *i == id(2) { Some(indexed_ms - 5) } else { None };
        let mut live = Looked::new(16);
        live.note(id(1));
        live.note(id(2));
        let found = [id(1), id(2), id(3)];
        let after = |i: &EventId| heard(i).is_some_and(|ms| ms > indexed_ms);
        assert_eq!(left_for_second_look(&found, &HashSet::new(), &live, after), vec![id(3)], "only the one nobody sent");
        let answer: HashSet<EventId> = [id(3)].into();
        assert!(left_for_second_look(&found, &answer, &live, after).is_empty());
        // An overflowed list falls back to the time as well.
        let mut full = Looked::new(16);
        for n in 0..=16 {
            full.note(EventId([(n % 251) as u8, (n / 251) as u8, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7]));
        }
        assert!(full.overflow);
        let late = |i: &EventId| *i == id(9);
        assert_eq!(left_for_second_look(&[id(9), id(8)], &HashSet::new(), &full, late), vec![id(8)]);
    }
}
