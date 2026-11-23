// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The queue of the writes and the live subjects (spec/design.md, 1 and 3).
//! The bus of the program is NATS (`nats`: JetStream for the queue, plain
//! subjects for the rest); a bus in memory (`memory`, behind the feature of
//! that name) is for the tests of the other crates and is never a mode of
//! the program.
//!
//! What every bus promises (`tests/contract.rs` checks both):
//!
//! - `submit` returns once the event is durable in the queue; the same event
//!   again within the window of the queue is one job, and its second
//!   submitter is told [`Submit::Duplicate`].
//! - An id the writer told [`Bus::gone`] (a regular event its author
//!   deleted) is not queued again: `submit` tells [`Submit::Deleted`], within
//!   the window too, until the term given ends. The queue keeps these ids
//!   (spec/design.md, 1, "Who decides"): the writer puts the first delivery
//!   of a regular event without asking the store whether it is there.
//! - The jobs of one part come at most `window` at a time, to every writer
//!   of the part together: one more is given when one is done. Each job is
//!   given to one writer while that writer holds it, and is done on its
//!   own. There is no order among the jobs in hand (spec/design.md, 3,
//!   "No order"); [`Bus::settled`] tells a writer that every job of a part
//!   queued before one is done (a deletion waits for it).
//!   [`Bus::settled_everywhere`] tells it the same of every part (a deletion
//!   whose target may be routed to another).
//! - A job dropped without `done` comes again (to any writer of its part).
//! - A job given more than `max_deliver` times is not given again: its
//!   relay hears `Refused("error: …")`, the log says so loudly, and the part
//!   goes on.
//! - A presence beat [`Bus::remember`]ed is given by [`Bus::recall`] to every
//!   relay of the bus: the last of each address, until its time; with more
//!   than one region, to every relay of every region (the last of each
//!   address of each region: the caller keeps the newest).
//! - With more than one region, what a writer [`Bus::tell_out`]s comes to
//!   the writers of every other region by [`Bus::remote_jobs`], each once
//!   while in a writer's hands, again when dropped without `done`; one
//!   region tells nobody and has no inbox.
//! - A live event reaches a relay once, whatever number of its listened keys
//!   it carries. A relay slower than the bus loses live events rather than
//!   the memory of the process: [`Gaps::lost`] tells it to ask the store
//!   again, as [`Gaps::reconnects`] does after a lost connection.
//! - With more than one region, a relay that hears no [`Bus::beat`] of
//!   another region for `REGION_SILENCE_MS` is told a gap of that region
//!   ([`Gaps::regions`]), begun at the last beat heard, and its end at the
//!   first beat after. While the relay's own live connection is lost, or
//!   no beat of its own region is heard for `REGION_SILENCE_MS`
//!   ([`Gaps::quiet`]), the silence is its own: no gap of a region opens
//!   until `REGION_SILENCE_MS` after it is back. One region sends and
//!   hears no beat.
//! - A beat names its sender, the session of the sender's NATS connection
//!   and its place among the sender's beats. A break shorter than the
//!   silence is told as a [`Break`] of that region ([`RegionGap::recent`]):
//!   a beat of a known sender after a lost one (a jump), or in a new
//!   session (an epoch), and, for every peer, this relay's own live
//!   connection lost and back (own). A sender first heard is none.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{mpsc, watch};
use vrelay_proto::{Event, EventId, LiveKey, PubKey};

mod dedup;
mod live;
mod regions;
mod settings;
pub mod subject;
mod wire;

#[cfg(any(test, feature = "memory"))]
pub mod memory;
pub mod nats;

pub use settings::{Regions, Remote, Settings, SharedPresence, Told};

/// The name of one running `serve`: where its answers come back to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RelayName(pub Arc<str>);

/// What the writer made of an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Stored,
    Duplicate,
    /// A newer event of the same address is kept.
    Older,
    /// Not taken; the text is that of the `OK false`.
    Refused(String),
}

/// What became of a submit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Submit {
    /// The queue holds it: the writer's word comes by `acks`.
    Queued,
    /// The same event was submitted within the window of the queue: one
    /// job, whose word goes to the relay that took it first.
    Duplicate,
    /// Its author deleted it ([`Bus::gone`]): not queued.
    Deleted,
}

/// The writer's word to the relay that took the event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ack {
    pub id: EventId,
    pub outcome: Outcome,
}

#[derive(Debug, thiserror::Error)]
pub enum BusError {
    #[error("the bus is not reached: {0}")]
    Unavailable(String),
    #[error("{0}")]
    Other(String),
}

/// How a job is finished: the answer to the taking relay, then the
/// acknowledgement of the queue.
#[async_trait]
pub trait Done: Send {
    async fn done(self: Box<Self>, outcome: Outcome) -> Result<(), BusError>;
}

/// What the queue knows of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct JobInfo {
    /// Which delivery of the event this is: 1 the first. Above 1 an earlier
    /// writer took it and did not finish: it may have stored it and died
    /// before it told the live subjects.
    pub attempt: u32,
    /// Jobs waiting behind this one in its part.
    pub pending: u64,
    /// When the queue took the event, in microseconds since the epoch, by
    /// the clock of the queue: the write time of its rows in the store.
    pub queued_at_us: u64,
    /// The part of the queue it came from.
    pub part: u32,
    /// Its place in the queue: larger for a later submit to its part (the
    /// sequence of its stream). What [`Bus::settled`] is asked of.
    pub seq: u64,
    /// A kind 5 of another region ([`RemoteJob::Deletion`]): not of the
    /// queue. `part` and `seq` are of the inbox of this region, and
    /// `queued_at_us` is when it came there, the time
    /// [`Bus::settled_everywhere`] judges every part by.
    pub remote: bool,
}

/// What another region told this one (spec/cluster.md 2.5), taken by the
/// writers from the inbox of the region ([`Bus::remote_jobs`]).
pub enum RemoteJob {
    /// A kind 5 that region took: handled here as one of this region's,
    /// with [`JobInfo::remote`], but published nowhere live and answered to
    /// no relay (its own region did both). `done` takes it out of the inbox.
    Deletion(Box<Job>),
    /// An id that region deleted: told to this region's queue
    /// ([`Bus::gone`]), then `done`.
    Gone(GoneNotice),
}

/// An id another region deleted, for `term` more (`None`: for ever).
pub struct GoneNotice {
    pub id: EventId,
    pub term: Option<Duration>,
    /// The region that told it.
    pub from: String,
    pub done: Box<dyn Done>,
}

/// One event of the queue, in the writer's hands. Dropped without `done`:
/// the queue gives it again.
pub struct Job {
    pub event: Event,
    pub from: RelayName,
    pub info: JobInfo,
    pub done: Box<dyn Done>,
}

/// What a relay missed of the live bus, counted from the start of the
/// process. When a number grows, `serve` catches its open subscriptions up
/// from the store since [`Gaps::from_ms`] (spec/design.md, 3, "After a
/// gap"). Only the loss of the connection that hears the live subjects is
/// a gap: the queue and the answers of the writers go by another. With
/// more than one region, [`Gaps::regions`] tells the gaps of each other
/// region: its live events did not reach this one (spec/cluster.md 2.6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Gaps {
    /// The connection to the bus came back: what was published meanwhile is
    /// not heard.
    pub reconnects: u64,
    /// Live events dropped because the relay did not take them fast enough
    /// (its channel full, or the bus's own buffer of a subscription).
    pub lost: u64,
    /// The connection of the queue and the writers' answers came back (not a
    /// gap of the live side): the answers sent meanwhile are lost, and the
    /// events that wait for them are looked for in the store.
    pub answers_lost: u64,
    /// When the latest gap began, unix milliseconds: the last the lost
    /// connection was heard from, or the drop of an event. Nothing
    /// published before it was missed.
    pub from_ms: u64,
    /// The live subscriptions are held by the server again: `reconnects`
    /// as it was when the server answered a PING sent after them (what is
    /// published from then on is heard), and when, unix ms. Below
    /// `reconnects`, the subscriptions of the latest reconnect are not
    /// confirmed yet: what is published meanwhile is still missed.
    pub resubscribed: u64,
    pub resubscribed_ms: u64,
    /// The beginnings of the latest gaps of the live bus, at most
    /// [`RECENT_BREAKS`], the oldest first: each with its number
    /// (`reconnects + lost` once it was told) and `from_ms`. A reader busy
    /// when two came reads them both, not the latest alone (a review: the
    /// first of two gaps during one round was never caught up).
    pub recent_gaps: Vec<(u64, u64)>,
    /// One for each other region whose beats this relay hears, in the
    /// order of `REGION_PEERS`; empty with one region.
    pub regions: Vec<RegionGap>,
    /// Times no beat of this relay's own region was heard for
    /// `REGION_SILENCE_MS`: the stall was here (this region's NATS, the
    /// live connection, the process), and no gap of another region was
    /// judged until its beats came again.
    pub quiet: u64,
}

/// The gaps of one other region (spec/cluster.md 2.6): no beat of it heard
/// for `REGION_SILENCE_MS` opens one, its first beat after closes it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RegionGap {
    /// The name of the region (and of its datacenter).
    pub region: String,
    /// A gap is open now.
    pub open: bool,
    /// When the latest gap began, unix milliseconds: the last beat heard
    /// before the silence (or the start of the relay, if none was).
    pub from_ms: u64,
    /// When it ended: the first beat after it; 0 while it is open, or before
    /// the first gap.
    pub to_ms: u64,
    /// The age of the oldest event of that region still waiting for its
    /// writer, the most its beats told around the gap, ms: an event of it
    /// published live late by that much was missed too.
    pub behind_ms: u64,
    /// Gaps of it opened and closed since the start of the process.
    pub opened: u64,
    pub closed: u64,
    /// The breaks of its live stream shorter than the silence, each a
    /// catch-up from its datacenter ([`Break`]), since the start: all of
    /// them, and by kind.
    pub breaks: u64,
    pub jumps: u64,
    pub epochs: u64,
    pub own: u64,
    /// The latest of them, at most [`RECENT_BREAKS`], the oldest first.
    pub recent: Vec<Break>,
    /// When a beat of it was last heard, unix ms (0: none yet).
    pub heard_ms: u64,
    /// What its writers have done, as its beats tell: every event its
    /// relays took before this (unix ms) is stored and published live
    /// (each relay's last beat less the backlog it told; the least of
    /// them). 0: none heard yet.
    pub clear_ms: u64,
}

/// How many of the latest breaks of a region [`RegionGap::recent`] keeps:
/// more than a reader of [`Bus::gaps`] misses while it is busy.
pub const RECENT_BREAKS: usize = 32;

/// A break of the live stream of another region that no silence showed
/// (spec/cluster.md 2.6): what it sent from `from_ms` to `to_ms` (unix ms)
/// may not have reached this relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Break {
    /// Its number among the breaks of the region ([`RegionGap::breaks`]).
    pub n: u64,
    pub kind: BreakKind,
    pub from_ms: u64,
    pub to_ms: u64,
    /// The backlog the beats of the region told lately, ms.
    pub behind_ms: u64,
}

/// What showed a [`Break`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakKind {
    /// Beats of a relay of that region were lost on the way (its sequence
    /// jumped): the link, or the interest across it, failed for a moment.
    Jump,
    /// A relay of that region beats in a new session of its NATS (its
    /// connection was lost and made again): its NATS or the path to it
    /// failed, and what was in flight there is lost.
    Epoch,
    /// This relay's own live connection was lost and made again: nothing of
    /// any region came meanwhile.
    Own,
}

impl Gaps {
    /// A gap of the live bus begun at `from_ms`: the connection came back
    /// (`reconnect`), or live events were dropped.
    pub fn told(&mut self, reconnect: bool, from_ms: u64) {
        if reconnect {
            self.reconnects += 1;
        } else {
            self.lost += 1;
        }
        self.from_ms = from_ms;
        if self.recent_gaps.len() >= RECENT_BREAKS {
            self.recent_gaps.remove(0);
        }
        self.recent_gaps.push((self.reconnects + self.lost, from_ms));
    }

    /// The gaps of the live bus told after the `seen`-th: the earliest of
    /// their beginnings (none: no gap since). Of more than are kept, the
    /// latest seen gap's beginning bounds the ones left out.
    pub fn gaps_from(&self, seen: u64, seen_from_ms: u64) -> Option<u64> {
        let now = self.reconnects + self.lost;
        if now <= seen {
            return None;
        }
        let kept: Vec<u64> = self.recent_gaps.iter().filter(|(n, _)| *n > seen).map(|(_, f)| *f).collect();
        let earliest = kept.iter().copied().min().unwrap_or(self.from_ms);
        let all_kept = usize::try_from(now - seen).unwrap_or(usize::MAX) <= kept.len();
        Some(if all_kept { earliest } else { earliest.min(seen_from_ms) })
    }

    /// The gaps of the region `name`, if it is a peer.
    pub fn region(&self, name: &str) -> Option<&RegionGap> {
        self.regions.iter().find(|g| g.region == name)
    }
}

/// Whether an event that came over the bus is what it says (its id the
/// hash of its fields, its signature its author's), when `verify`: the
/// bus is no proof (a holder of the credential of serve, a NATS or
/// anyone on its path may put anything there). One that is not is
/// dropped and logged loudly.
pub(crate) fn checked(event: &Event, verify: bool) -> bool {
    if !verify || event.verify() {
        return true;
    }
    vrelay_config::rare!(error, id = %event.id(), "an event of the bus whose id or signature is false: dropped (a forged or broken publisher)");
    false
}

/// The time now, unix milliseconds.
pub fn unix_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)).unwrap_or(0)
}

#[async_trait]
pub trait Bus: Send + Sync + 'static {
    /// `serve`: an event to store, to the part of its routing key. Returns
    /// when the queue holds it durably, or knows it already.
    async fn submit(&self, event: &Event, from: &RelayName) -> Result<Submit, BusError>;

    /// `write`: a regular event its author deleted (NIP-09). From the return
    /// on, a submit of `id` is [`Submit::Deleted`] for `term` (the rest of
    /// the event's life; `None`: for ever). Telling it twice is harmless.
    async fn gone(&self, id: &EventId, term: Option<Duration>) -> Result<(), BusError>;

    /// `serve`: the answers of the writers to this relay.
    async fn acks(&self, me: &RelayName) -> Result<mpsc::Receiver<Ack>, BusError>;

    /// An event to the live subjects of its keys: `serve` for an ephemeral
    /// one and for presence, `write` after a `put`.
    async fn publish_live(&self, event: &Event) -> Result<(), BusError>;

    /// `serve`: a presence beat it took and kept, kept for every relay of
    /// the network too until `until` (unix seconds): the last of its
    /// address (author, kind, `d`). A bus that shares nothing keeps it not.
    async fn remember(&self, event: &Event, until: u64) -> Result<(), BusError> {
        let _ = (event, until);
        Ok(())
    }

    /// The stream of the presence every relay keeps (`PRESENCE_SHARED`) is
    /// there, or is made again as `migrate` makes it: it lives in memory, and
    /// a NATS restarted has lost it (seen in a load test: the beats of
    /// every relay unread until `vrelay migrate` by hand). `Ok(true)`: it was
    /// made now. Needs `$JS.API.STREAM.INFO` and `STREAM.CREATE` of that one
    /// stream; without them the error says so.
    async fn keep_presence(&self) -> Result<bool, BusError> {
        Ok(false)
    }

    /// `serve`: the beats kept for every relay of these authors and kinds
    /// (of these `d`s, or all), the last of each address; a few may be past
    /// their time (the caller's memory judges them).
    async fn recall(&self, authors: &[PubKey], kinds: &[u16], ds: Option<&[String]>) -> Result<Vec<Event>, BusError> {
        let _ = (authors, kinds, ds);
        Ok(Vec::new())
    }

    /// `serve`: start and stop hearing the live events of these keys. The
    /// caller counts who needs a key; a key is listened to once.
    async fn listen(&self, keys: &[LiveKey]) -> Result<(), BusError>;
    async fn unlisten(&self, keys: &[LiveKey]) -> Result<(), BusError>;

    /// `serve`, for a peer's filter that names no key
    /// (`vrelay_proto::Listen::Everything`): hear every live event, or stop.
    async fn listen_all(&self, on: bool) -> Result<(), BusError> {
        let _ = on;
        Err(BusError::Other("this bus does not hear every event".into()))
    }

    /// `serve`: the live events of the keys listened to, each once. A
    /// second call takes the place of the first.
    async fn live(&self) -> Result<mpsc::Receiver<Arc<Event>>, BusError>;

    /// `serve`, more than one region: the beat of this region
    /// (spec/cluster.md 2.6), with the age of the oldest event of this relay
    /// still waiting for its writer, and who beats (the sender, the session
    /// of its connection, the number of the beat). A bus of one region
    /// sends nothing.
    async fn beat(&self, behind: Duration) -> Result<(), BusError> {
        let _ = behind;
        Ok(())
    }

    /// `serve`: what was missed of the live bus (see [`Gaps`]).
    fn gaps(&self) -> watch::Receiver<Gaps> {
        static NEVER: OnceLock<watch::Sender<Gaps>> = OnceLock::new();
        NEVER.get_or_init(|| watch::channel(Gaps::default()).0).subscribe()
    }

    /// `write`: the jobs of one part of the queue, up to the window of the
    /// part at once (shared with every other writer of it).
    async fn jobs(&self, part: u32) -> Result<mpsc::Receiver<Job>, BusError>;

    /// `write`: every job of `part` queued before the one at `seq` is done
    /// (finished, or ended as poisoned), by whichever writer had it.
    async fn settled(&self, part: u32, seq: u64) -> Result<bool, BusError>;

    /// `write`: every job of every part queued before the job `info` is
    /// done, by whichever writer had it: a deletion whose target may be
    /// routed to another part (a group message by its `h`, the kind 5 by
    /// its author). Of a part of another stream, by the time of the queue:
    /// every job queued before `BUS_CLOCK_SKEW_MS` after it. Of a kind 5 of
    /// another region ([`JobInfo::remote`]), every part so, its own too, by
    /// the time it came to this region.
    async fn settled_everywhere(&self, info: &JobInfo) -> Result<bool, BusError>;

    /// `write`: tells the other regions (spec/cluster.md 2.5) a kind 5 this
    /// region took (`deletion`; `None` for one of another region, which is
    /// not sent on) and the regular events it deletes here, each with the
    /// rest of its life (`None`: for ever). Telling it twice is harmless.
    /// A bus of one region tells nobody.
    async fn tell_out(&self, deletion: Option<&Event>, gone: &[(EventId, Option<Duration>)]) -> Result<(), BusError> {
        let _ = (deletion, gone);
        Ok(())
    }

    /// `write`: what the other regions told this one, shared by every
    /// writer of the region as the jobs of a part are; `None` where there
    /// is no other region.
    async fn remote_jobs(&self) -> Result<Option<mpsc::Receiver<RemoteJob>>, BusError> {
        Ok(None)
    }

    /// The bus answers and the queue is there.
    async fn ready(&self) -> Result<(), BusError>;

    /// `write`, once its writer stopped: the answers and acknowledgements
    /// of its last jobs, and the jobs it gave back, go out, and the
    /// connection is flushed (a review: at every stop they were lost with
    /// the process, the jobs came back after `BUS_ACK_WAIT_MS`, were stored
    /// again and published live twice, and their OKs came 10 s late).
    async fn finish(&self) -> Result<(), BusError> {
        Ok(())
    }
}

/// The words of a refusal the bus itself gives.
pub mod words {
    /// A job given `max_deliver` times and never finished.
    pub const POISONED: &str = "error: the event could not be stored";
    /// The queue is full.
    pub const QUEUE_FULL: &str = "error: the relay is busy, try again later";
}
