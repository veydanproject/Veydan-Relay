// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The tasks of `serve` beside the connections, one of each:
//!
//! - `acks`: the writers' words, to the connections that wait for them,
//!   however late (an event the queue took is never answered `error:`);
//! - `fan_out`: the live events of the bus to the subscriptions that take
//!   them (held back behind a stored answer still on its way);
//! - `listen`: owns [`Listened`] and tells the bus what to hear;
//! - `gaps` (catchup.rs): after a gap of the live bus the open
//!   subscriptions catch up from the store, after a gap of another region
//!   from that region's datacenter;
//! - `beats` (catchup.rs), with other regions only: the beat of this one;
//! - `timers`: the lists, the sweep of the memories, the line of counters;
//! - `settings`: a reload of the settings reaches the policy.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tracing::{info, warn};
use vrelay_bus::{Ack, Outcome};
use vrelay_net::{Handle, Outbound};
use vrelay_policy::words;
use vrelay_proto::{Event, EventId, Filter, LiveKey};
use vrelay_subs::{fan_out_subs, Listened};

use crate::metrics::{add, add_n};
use crate::relay::{frame_bytes, lock, unix_now, AckCmd, Relay};

/// One connection waiting for the word on an event.
struct Waiter {
    /// Its own number: a term of its wait ends this waiter, no other (two
    /// waiters of one id on one connection are a resend).
    n: u64,
    out: Outbound,
    since: Instant,
    /// The queue took it (or knew it): waited for until its term.
    queued: bool,
    /// At the end of its term it is answered `error:` (a resend the queue
    /// knew and the store does not hold: [`Term::Resent`]); else it is
    /// waited for no more, unanswered.
    fails: bool,
}

/// How long a waiter the queue took waits for its writer's word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Term {
    /// A job of this relay: `BUS_QUEUED_WAIT_SECS`, then unanswered.
    Queued,
    /// A resend the queue knew from an earlier job (its window is
    /// `BUS_DEDUP_WINDOW_SECS`) that the store does not hold: the job may be
    /// on its way, or its writer may have refused it, and no word of a
    /// refused job comes again. `BUS_STORED_TIMEOUT_MS`, then `error:`: the
    /// app sends again, and once the store holds it the resend is
    /// `duplicate:` (a review: such a resend was answered `OK true
    /// duplicate:` and never stored).
    Resent,
}

/// The ends of the terms, the soonest first, whatever the order they were
/// set in (a term of 8 s set after one of 120 s, or a reload of the
/// settings, ends first: a queue in the order of the sets kept it behind).
type Terms = BinaryHeap<Reverse<(Instant, u64, EventId)>>;

/// The writers' words to the connections that wait for them.
///
/// An event the queue took is never answered `error:` here: its word is
/// sent when it comes, however late (a writer behind, a writer that died
/// and gave its job back), and after `BUS_QUEUED_WAIT_SECS` it is waited
/// for no more, unanswered (a word lost with a connection of NATS; the
/// app's own resend is then looked for in the store, or is a new job after
/// the window of the queue). A word answers every connection that waits
/// for that event with it. The submit itself answers what the queue did
/// not take; a resend the queue knew and the store does not hold waits
/// [`Term::Resent`].
pub(crate) async fn acks(relay: Arc<Relay>, mut cmds: mpsc::UnboundedReceiver<AckCmd>, mut acks: mpsc::Receiver<Ack>) {
    let mut w = Waiting::default();
    let mut acks_open = true;
    loop {
        let next = [w.due.peek(), w.soon.peek()].into_iter().flatten().map(|Reverse((at, _, _))| *at).min();
        tokio::select! {
            // A wait is told before the submit, so before its answer.
            biased;
            cmd = cmds.recv() => match cmd {
                None => return,
                Some(cmd) => w.command(&relay, cmd),
            },
            ack = acks.recv(), if acks_open => match ack {
                None => {
                    warn!("the answers of the writers stopped coming");
                    acks_open = false;
                }
                Some(ack) => w.word(&relay, ack),
            },
            () = until(next), if next.is_some() => w.ends(&relay, Instant::now()),
        }
        if !w.drained.is_empty() && w.by_id.is_empty() {
            for tx in w.drained.drain(..) {
                let _ = tx.send(());
            }
        }
    }
}

/// The waiters of the acks task and the ends of their terms.
#[derive(Default)]
struct Waiting {
    by_id: HashMap<EventId, VecDeque<Waiter>>,
    /// The ends of the waits of queued events.
    due: Terms,
    /// At `BUS_STORED_TIMEOUT_MS` a queued event whose own live copy came
    /// back to its connection is stored (a writer publishes after the
    /// store): answered then, should its word be lost.
    soon: Terms,
    next_n: u64,
    /// Told when no waiter is left (a stop).
    drained: Vec<oneshot::Sender<()>>,
}

impl Waiting {
    fn command(&mut self, relay: &Relay, cmd: AckCmd) {
        match cmd {
            AckCmd::Wait { id, out } => {
                self.next_n += 1;
                let n = self.next_n;
                self.by_id.entry(id).or_default().push_back(Waiter { n, out, since: Instant::now(), queued: false, fails: false });
            }
            AckCmd::Queued { id, conn, term } => {
                // The waiter of this submit: of its connection, not queued yet
                // (a resend on the same connection is a second waiter).
                let Some(q) = self.by_id.get_mut(&id) else { return };
                // A resend of a job this relay waits for waits for the same
                // word, as long as that job.
                let term = if term == Term::Resent && q.iter().any(|w| w.queued) { Term::Queued } else { term };
                let Some(w) = q.iter_mut().find(|w| w.out.conn_id() == conn && !w.queued) else { return };
                w.queued = true;
                let b = &relay.live.get().bus;
                let end = match term {
                    Term::Queued => w.since + b.queued_wait_secs,
                    Term::Resent => {
                        w.fails = true;
                        w.since + b.stored_timeout_ms
                    }
                };
                self.due.push(Reverse((end, w.n, id)));
                self.soon.push(Reverse((w.since + b.stored_timeout_ms, w.n, id)));
            }
            AckCmd::Cancel { id, conn } => {
                self.remove(&id, |w| w.out.conn_id() == conn && !w.queued);
            }
            AckCmd::Oldest(tx) => {
                let oldest = self.by_id.values().flatten().filter(|w| w.queued).map(|w| w.since).min();
                let _ = tx.send(oldest.map(|t| t.elapsed()));
            }
            AckCmd::Waiting(tx) => {
                let _ = tx.send(self.by_id.iter().filter(|(_, q)| q.iter().any(|w| w.queued)).map(|(id, _)| *id).collect());
            }
            AckCmd::Drained(tx) => self.drained.push(tx),
            AckCmd::Stored(ids) => {
                for id in ids {
                    // Those the queue took; a submit still trying answers itself.
                    while let Some(w) = self.remove(&id, |w| w.queued) {
                        add(&relay.counters.ok_checked);
                        relay.send_ok(&w.out, &id, frame_bytes(&words::accepted(&id)));
                    }
                }
            }
        }
    }

    /// A writer's word: to every waiter of the event the queue took (a
    /// resend of it on another connection waits for the same job), else
    /// to the first (the word came before the submit was told taken).
    fn word(&mut self, relay: &Relay, ack: Ack) {
        let Some(q) = self.by_id.get_mut(&ack.id) else { return };
        let mut told: Vec<Waiter> = Vec::new();
        let mut i = 0;
        while i < q.len() {
            if q[i].queued {
                told.extend(q.remove(i));
            } else {
                i += 1;
            }
        }
        if told.is_empty() {
            told.extend(q.pop_front());
        }
        if q.is_empty() {
            self.by_id.remove(&ack.id);
        }
        let c = &relay.counters;
        for w in told {
            if w.since.elapsed() > relay.live.get().bus.stored_timeout_ms {
                add(&c.ok_late);
            }
            let frame = match &ack.outcome {
                Outcome::Stored => {
                    add(&c.ok_stored);
                    if let Some(w8) = &relay.stored_window {
                        w8.record(w.since.elapsed(), unix_now());
                    }
                    words::accepted(&ack.id)
                }
                Outcome::Duplicate => {
                    add(&c.ok_duplicate);
                    words::duplicate(&ack.id)
                }
                Outcome::Older => {
                    add(&c.ok_older);
                    words::older(&ack.id)
                }
                Outcome::Refused(text) => {
                    add(&c.ok_refused);
                    words::writer_refused(&ack.id, text)
                }
            };
            relay.send_ok(&w.out, &ack.id, frame_bytes(&frame));
        }
    }

    /// The terms that ended by `now`.
    fn ends(&mut self, relay: &Relay, now: Instant) {
        while self.soon.peek().is_some_and(|Reverse((at, _, _))| *at <= now) {
            let Some(Reverse((_, n, id))) = self.soon.pop() else { break };
            let Some(conn) = self.by_id.get(&id).and_then(|q| q.iter().find(|w| w.n == n)).map(|w| w.out.conn_id()) else { continue };
            if !relay.conn(conn).is_some_and(|sh| sh.holds_live(&id)) {
                continue;
            }
            if let Some(w) = self.remove(&id, |w| w.n == n) {
                add(&relay.counters.ok_seen);
                relay.send_ok(&w.out, &id, frame_bytes(&words::accepted(&id)));
            }
        }
        while self.due.peek().is_some_and(|Reverse((at, _, _))| *at <= now) {
            let Some(Reverse((_, n, id))) = self.due.pop() else { break };
            let Some(w) = self.remove(&id, |w| w.n == n) else { continue };
            if w.fails {
                add(&relay.counters.resend_unstored);
                relay.send_ok(&w.out, &id, frame_bytes(&words::not_stored_in_time(&id)));
            } else {
                add(&relay.counters.ok_unanswered);
                // Its own live copy, held for the OK, goes now.
                relay.release_own(&w.out, &id);
            }
        }
    }

    /// The first waiter of `id` that `which` takes, removed.
    fn remove(&mut self, id: &EventId, which: impl Fn(&Waiter) -> bool) -> Option<Waiter> {
        let q = self.by_id.get_mut(id)?;
        let w = q.iter().position(which).and_then(|i| q.remove(i));
        if q.is_empty() {
            self.by_id.remove(id);
        }
        w
    }
}

async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The live events of the bus to every subscription that takes them.
pub(crate) async fn fan_out(relay: Arc<Relay>, mut live: mpsc::Receiver<Arc<Event>>) {
    while let Some(e) = live.recv().await {
        add(&relay.counters.live_events);
        relay.heard.note(e.id(), relay.live.get().subs.gap_heard_max);
        // A beat heard live is kept here too: the next beat taken here is
        // judged against it, and a question answered with it should the
        // presence every relay keeps not answer.
        if relay.presence.keeps(e.kind()) {
            relay.presence.put(e.clone(), unix_now());
        }
        deliver(&relay, &e);
    }
    warn!("the live events of the bus stopped coming");
}

fn deliver(relay: &Relay, e: &Event) {
    let lists = relay.lists();
    let hands_out = lists.hands_out(e);
    let id = *e.id();
    let c = relay.live.get();
    let (cap, cap_bytes, held_most) = (c.net.client_queue_frames, c.net.client_queue_bytes, c.subs.held_bytes);
    let mut frames = 0u64;
    fan_out_subs(&relay.index, e, |conn, sub, frame| {
        let Some(sh) = relay.conn(conn.0) else { return };
        if !sh.peer && !hands_out {
            return;
        }
        // A catch-up sent it from the store before its live copy came (the
        // client of a writer held the copy while its connection was lost).
        if relay.caught.had(conn.0, sub, &id) {
            add(&relay.counters.live_caught);
            return;
        }
        frames += 1;
        crate::answer::note_live(&sh, sub, &id);
        {
            let mut catching = lock(&sh.catching);
            if let Some(c) = catching.get_mut(sub) {
                let bytes = frame.bytes();
                // Held by frames and by bytes (a security review: 256 frames
                // of 128 KB held a subscription, 32 MB), and within
                // `SUBS_HELD_BYTES` of the process (a capacity test of a
                // restart: 170 000 answers waiting, each holding the live
                // frames of its subscription, took serve to its MemoryMax).
                if c.hold(id, bytes, cap, cap_bytes, held_most) {
                    add(&relay.counters.live_held);
                } else {
                    // The relay is behind, not the client: the answer asks
                    // the store again for what came meanwhile (relay.rs,
                    // `answer`).
                    if !c.spilled {
                        add(&relay.counters.live_overflow);
                    }
                    c.spilled = true;
                }
                return;
            }
        }
        sh.send_live(&id, frame.bytes());
    });
    add_n(&relay.counters.live_frames, frames);
}

/// The keys whose subscriptions changed, for the one task that tells the
/// bus: a set, so a key changed a thousand times is one entry, and
/// bounded: past `SUBS_MAX_KEYS_PER_NET` keys the set is let go and the task sets
/// what the bus hears by a walk of the index (the index is the truth). A
/// slow NATS cannot grow it (a security review: the queue of changes was
/// unbounded while the task waited on NATS, each change holding its keys).
#[derive(Default)]
pub(crate) struct Pending {
    inner: std::sync::Mutex<PendingKeys>,
    notify: tokio::sync::Notify,
}

#[derive(Default)]
struct PendingKeys {
    keys: HashSet<LiveKey>,
    /// More changed than are kept: a walk of the index decides.
    overflow: bool,
}

impl Pending {
    /// Keys changed (an empty one: a subscription of no key changed).
    pub(crate) fn add(&self, interest: vrelay_subs::Interest, most: usize) {
        {
            let mut p = lock(&self.inner);
            if !p.overflow {
                for k in interest.changed() {
                    if p.keys.len() >= most {
                        p.overflow = true;
                        p.keys = HashSet::new();
                        break;
                    }
                    p.keys.insert(k);
                }
            }
        }
        self.notify.notify_one();
    }

    /// The keys held now.
    pub(crate) fn len(&self) -> usize {
        lock(&self.inner).keys.len()
    }

    async fn take(&self) -> (Vec<LiveKey>, bool) {
        self.notify.notified().await;
        let mut p = lock(&self.inner);
        let keys = std::mem::take(&mut p.keys).into_iter().collect();
        (keys, std::mem::take(&mut p.overflow))
    }
}

/// The one task that owns [`Listened`] and tells the bus.
pub(crate) async fn listen(relay: Arc<Relay>) {
    let mut listened = Listened::new();
    let mut all = false;
    loop {
        let (keys, overflow) = relay.pending.take().await;
        let change = if overflow {
            add(&relay.counters.nudges_reconciled);
            vrelay_config::rare!(warn, "more keys changed than are held for the bus: what it hears is set by a walk of the index");
            listened.reconcile(&relay.index)
        } else {
            listened.settle(&relay.index, keys)
        };
        if !change.listen.is_empty() {
            retry(&relay, "listen", || relay.bus.listen(&change.listen)).await;
        }
        if !change.unlisten.is_empty() {
            retry(&relay, "unlisten", || relay.bus.unlisten(&change.unlisten)).await;
        }
        let want = relay.index.listens_everything();
        if want != all {
            retry(&relay, "listen to everything", || relay.bus.listen_all(want)).await;
            all = want;
        }
    }
}

/// A call of the bus until it works: the order of the changes holds.
async fn retry<F, Fut>(relay: &Relay, what: &str, mut call: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), vrelay_bus::BusError>>,
{
    let c = relay.live.get();
    let mut delay = c.write.retry_first_ms;
    loop {
        match call().await {
            Ok(()) => return,
            Err(e) => {
                vrelay_config::rare!(warn, "the bus did not take a {what}, trying again: {e}");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(c.write.retry_max_ms);
            }
        }
    }
}

/// The lists, the sweep of the memories and the line of counters, each on
/// its own timer.
pub(crate) async fn timers(relay: Arc<Relay>, net: Handle) {
    let c = relay.live.get();
    let mut lists_at = Instant::now() + c.policy.reread_secs;
    let mut metrics_at = (!c.admin.metrics_secs.is_zero()).then(|| Instant::now() + c.admin.metrics_secs);
    loop {
        let next = metrics_at.map_or(lists_at, |m| m.min(lists_at));
        tokio::time::sleep_until(next).await;
        let c = relay.live.get();
        let now = Instant::now();
        if now >= lists_at {
            let r = relay.clone();
            let _ = tokio::task::spawn_blocking(move || r.refresh_lists()).await;
            let t = unix_now();
            relay.presence.sweep(t);
            relay.recent.sweep(t);
            relay.sweep_shares();
            lists_at = now + c.policy.reread_secs;
        }
        if metrics_at.is_some_and(|m| now >= m) {
            log_metrics(&relay, &net);
        }
        metrics_at = (!c.admin.metrics_secs.is_zero()).then(|| metrics_at.filter(|m| *m > now).unwrap_or(now + c.admin.metrics_secs));
    }
}

/// One line of every counter of `serve`.
pub fn log_metrics(relay: &Relay, net: &Handle) {
    let reads = relay.reads.state();
    let (keys, everything) = relay.index.key_count();
    let (addrs, nets) = relay.addrs.len();
    let (answer_bytes, answer_small_bytes) = relay.room.held();
    info!(
        target: "vrelay::metrics",
        "{} {} conns={} subs={} live_keys={keys} everything={everything} addrs={addrs} nets={nets} answer_bytes={answer_bytes} answer_small_bytes={answer_small_bytes} room_waiting={} keys_pending={} presence={} ephemeral={} heard={} read_limit={} read_limit_reason={:?} read_limit_cuts={} reads_in_flight={}",
        net.stats().line(),
        relay.counters.line(),
        relay.conn_count(),
        relay.index.len(),
        relay.room.waiting(),
        relay.pending.len(),
        relay.presence.len(),
        relay.recent.len(),
        relay.heard.len(),
        reads.limit,
        reads.reason.as_str(),
        reads.cuts,
        reads.in_flight,
    );
}

/// A reload of the settings, to the policy and the lists.
pub(crate) async fn settings(relay: Arc<Relay>) {
    let mut changes = relay.live.subscribe();
    while changes.changed().await.is_ok() {
        let c = changes.borrow_and_update().clone();
        relay.settings_changed(&c);
    }
}

/// After the connection of the queue and the answers came back: the words
/// of the writers sent meanwhile are lost, so the events that wait for one
/// are looked for in the store, and those there are answered `OK true`
/// (the rest are behind in the queue, and their word comes).
pub(crate) async fn answers_lost(relay: Arc<Relay>) {
    let mut gaps = relay.bus.gaps();
    let mut last = gaps.borrow_and_update().answers_lost;
    while gaps.changed().await.is_ok() {
        let now = gaps.borrow_and_update().answers_lost;
        if now == last {
            continue;
        }
        last = now;
        let (tx, rx) = oneshot::channel();
        if relay.acks.send(AckCmd::Waiting(tx)).is_err() {
            return;
        }
        let Ok(ids) = rx.await else { continue };
        let most = relay.live.get().limits.max_filter_limit.max(1);
        let mut found = 0;
        for chunk in ids.chunks(most) {
            let mut f = Filter::new();
            f.set_ids(Some(chunk.to_vec()));
            let Ok(turn) = relay.reads.acquire().await else { return };
            match turn.call(relay.store.query(&f, chunk.len(), unix_now())).await {
                Ok(there) => {
                    found += there.len();
                    let _ = relay.acks.send(AckCmd::Stored(there.iter().map(|e| *e.id()).collect()));
                }
                Err(e) => vrelay_config::rare!(warn, "the events that wait for a lost answer could not be looked for: {e}"),
            }
        }
        info!(waiting = ids.len(), found, "the answers of the writers may be lost: the events that wait were looked for in the store");
    }
}

/// The stream of the presence every relay keeps, at the start and after each
/// reconnect of NATS: in memory, a NATS restarted lost it, and the beats of
/// the network went unread until a `migrate` by hand (seen in a load
/// test). Made again as `migrate` makes it, where the user of serve
/// may (`Bus::keep_presence`); else told once a kind, and counted.
pub(crate) async fn presence_stream(relay: Arc<Relay>) {
    if !relay.live.get().presence.shared {
        return;
    }
    let mut gaps = relay.bus.gaps();
    loop {
        match relay.bus.keep_presence().await {
            Ok(true) => {
                add(&relay.counters.presence_stream_made);
                warn!("the stream of the presence of the network was not there (NATS restarted): made again");
            }
            Ok(false) => {}
            Err(e) => {
                add(&relay.counters.presence_stream_missing);
                vrelay_config::rare!(warn, "the stream of the presence of the network could not be looked at or made: {e}");
            }
        }
        let seen = gaps.borrow_and_update().reconnects;
        loop {
            if gaps.changed().await.is_err() {
                return;
            }
            if gaps.borrow_and_update().reconnects != seen {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// N3 of a second security review: while the task that tells the bus
    /// waited on a slow NATS, every change was queued with its keys, without
    /// a bound. The keys changed are a set (a key changed again and again is
    /// one), and past its bound the set is let go for a walk of the
    /// index: what is held never passes the bound, however slow the bus.
    #[test]
    fn the_keys_waiting_for_the_bus_are_bounded() {
        const MOST: usize = 100_000;
        let p = Pending::default();
        for round in 0..3 {
            for i in 0..1000u32 {
                p.add(vrelay_subs::Interest { listen: vec![LiveKey::H(format!("g{i}").into())], unlisten: vec![] }, MOST);
            }
            assert_eq!(p.len(), 1000, "round {round}: the same keys again are the same 1 000");
        }
        for i in 0..(MOST as u32 + 50_000) {
            p.add(vrelay_subs::Interest { listen: vec![LiveKey::H(format!("x{i}").into())], unlisten: vec![LiveKey::H(format!("y{i}").into())] }, MOST);
            assert!(p.len() <= MOST);
        }
        let inner = lock(&p.inner);
        assert!(inner.overflow && inner.keys.is_empty(), "past the bound: let go, the index decides");
    }
}
