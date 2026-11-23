// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! What the relay and the writer ask of the store (spec/design.md, 2).
//! The store of the program is Cassandra (`cassandra`); a store in memory
//! (`memory`, behind the feature of that name) is for the tests of the
//! other crates and is never a mode of the program.
//!
//! What both stores do the same way, beyond the words of the trait:
//!
//! - A gift wrap (1059) is not found by its author: its key is a throwaway
//!   one (NIP-59), and an index of it would cost a row per message for a
//!   question nobody asks. `authors` alone never gives a wrap.
//! - A deleted event (NIP-09, by `e`) stays known by its id: put again it is
//!   `Deleted` and is not stored again. An address deleted by `a` takes no
//!   version up to the time of the deletion: such a put is `Deleted` too
//!   (strfry answered both `deleted: user requested deletion`).
//! - The writer puts what the queue gives with [`Store::put_queued`]: the
//!   first delivery of a regular event is written without a look whether
//!   it is there (the queue refuses a deleted id and takes the same event
//!   once in its window: spec/design.md, 1, "Who decides"), at the time the
//!   queue took it. A deletion is written later than that time for any copy
//!   queued before it, so such a copy, written after the deletion, stays
//!   deleted.
//! - The index rows of a replaceable or addressable version are found by
//!   `latest` alone: its version, or the time up to which it is deleted,
//!   answers `Duplicate`, `Older` and `Deleted`; `latest` is written last.
//!   Two versions of one address put at the same moment (two writers, or
//!   two jobs of one writer) end with the newest alone, its rows and none
//!   of the other's; the older is answered `Older` (or `Deleted`, against
//!   a deletion at the same moment) when the newer was there by the time
//!   it looked again after its write, else `Stored`, and is then replaced.
//! - A version older than one that expired (NIP-40) is `Older`: the
//!   expired one is handed out no more, and what is older than it stays
//!   out (strfry until its cleaner ran; Cassandra keeps the mark of the
//!   expired one, its TTL, over any write of an older time). One newer than
//!   it is stored.
//! - A stored answer holds one version of an address, the newest (NIP-01),
//!   also when the store still has an older one: two regions that put two
//!   versions at once leave the older's rows until the next version comes
//!   (spec/cluster.md 1.5).
//! - A filter with no `ids`, no `authors` and no tag is `Unsupported`: it is
//!   for a peer, served live only.

use async_trait::async_trait;
use vrelay_proto::{Event, EventId, Filter};

pub mod budget;
pub mod cassandra;
pub mod limit;
#[cfg(feature = "memory")]
pub mod memory;
mod plan;
mod stamp;

pub use budget::Budget;
pub use plan::NOT_BY_AUTHOR;
pub use limit::{LimitSettings, LimitState, Limiter, Place, Reason as LimitReason};
pub use stamp::write_time;

/// What became of a `put`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Put {
    /// Stored now.
    Stored,
    /// The store had this very event.
    Duplicate,
    /// A newer event of the same address is there: this one is not kept.
    Older,
    /// Its author deleted it (NIP-09): by its id, or by its address (`a`,
    /// or the `e` of the version that was current) up to its time. Not
    /// kept; strfry's `deleted: user requested deletion`.
    Deleted,
}

/// How long an event is kept: from its `expiration` and the term of its
/// kind, the shorter. `None`: for ever.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Keep {
    pub secs: Option<u64>,
}

/// What the queue tells of an event the writer puts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Queued {
    /// The queue gives it for the first time: a regular event is written
    /// without a look whether the store has it. A copy sent again later than
    /// the window of the queue is then written again (the same rows) and is
    /// `Stored`, not `Duplicate`.
    pub first: bool,
    /// When the queue took it, microseconds since 1970: the write time of
    /// the rows of a regular event.
    pub at_us: i64,
}

/// A regular event a deletion removes ([`Store::deletes`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Doomed {
    pub id: EventId,
    /// What was left of its life; `None`: for ever.
    pub keep: Keep,
}

/// Where a page of an answer starts: after the event of this `created_at`
/// and id, in the order of the answers (`created_at` descending, then the
/// id ascending).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct After {
    pub created_at: u64,
    pub id: EventId,
}

impl After {
    pub fn of(e: &Event) -> After {
        After { created_at: e.created_at(), id: *e.id() }
    }

    /// Whether an event of `created_at` and `id` comes after this one.
    pub fn before(&self, created_at: u64, id: &EventId) -> bool {
        created_at < self.created_at || (created_at == self.created_at && *id > self.id)
    }
}

/// What one page of [`Store::page`] asks.
#[derive(Debug, Clone, Default)]
pub struct PageAsk {
    /// After this event; `None`: from the newest.
    pub after: Option<After>,
    /// At most this many events (the filter's own `limit` is the caller's).
    pub rows: usize,
    /// At most this many bytes of their text together, one event at least:
    /// what the caller reserved for the page before it is read.
    pub bytes: usize,
    /// Only the events whose rows were written at this time or later
    /// (microseconds): [`Store::query_arrived`].
    pub arrived_us: Option<i64>,
    /// Read in this datacenter ([`Store::query_in`]); `None`: this one.
    pub dc: Option<String>,
}

/// One page of an answer.
#[derive(Debug, Clone, Default)]
pub struct Page {
    /// In the order of the answers, each after the cursor asked.
    pub events: Vec<Event>,
    /// The page stopped at its rows or its bytes: more may follow it (ask
    /// again after its last event). False: the walk is over.
    /// A page that says more follows holds one event at least (the callers
    /// go on after its last), so an empty page is the end.
    pub more: bool,
}

/// The events of `all` (in the order of the answers) after `ask.after`,
/// cut to its rows and bytes (one at least); `more` when cut or when `all`
/// itself was cut (`all_cut`).
pub fn cut_page(all: Vec<Event>, ask: &PageAsk, all_cut: bool) -> Page {
    let mut events = Vec::new();
    let mut bytes = 0usize;
    let mut more = all_cut;
    for e in all {
        if ask.after.is_some_and(|a| !a.before(e.created_at(), e.id())) {
            continue;
        }
        let len = e.json().len();
        if events.len() >= ask.rows.max(1) || (!events.is_empty() && bytes.saturating_add(len) > ask.bytes) {
            more = true;
            break;
        }
        bytes += len;
        events.push(e);
    }
    Page { events, more }
}

/// One page of [`Store::scan`].
#[derive(Debug, Clone, Default)]
pub struct Scan {
    pub events: Vec<Event>,
    /// Where the next page starts; `None`: this was the last.
    pub next: Option<Vec<u8>>,
}

/// One stored sketch of a day of a node (spec/stats.md 7, `stats_day`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DayRow {
    /// Days since 1970-01-01, UTC.
    pub day: u64,
    /// The 4098 bytes of the sketch, as written.
    pub sketch: Vec<u8>,
    /// When it was written, unix milliseconds.
    pub updated_at_ms: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The store did not answer: the caller may try again.
    #[error("the store is not reached: {0}")]
    Unavailable(String),
    /// A shape of filter the tables do not serve.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// The settings do not fit the store (a datacenter no node is in): no
    /// use trying again.
    #[error("{0}")]
    Settings(String),
    #[error("{0}")]
    Other(String),
}

#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// Stores an event that is checked already (form, id, signature,
    /// policy). The same event twice is the same write.
    async fn put(&self, event: &Event, keep: Keep) -> Result<Put, StoreError>;

    /// The put of the writer: an event of the queue, as [`Queued`] says.
    async fn put_queued(&self, event: &Event, keep: Keep, queued: Queued) -> Result<Put, StoreError>;

    /// The regular events stored that `by` (kind 5) names by `e` and its
    /// author wrote: what [`Store::delete`] will remove by their ids. The
    /// writer tells the queue of them first.
    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError>;

    /// NIP-09: removes the events `by` (kind 5) names and its author wrote.
    /// The number removed. Written later than the time of any copy of them
    /// the queue took before (`STORE_DELETE_MARGIN_MS` after the clock of
    /// this process).
    async fn delete(&self, by: &Event) -> Result<u32, StoreError>;

    /// The stored events a filter gives, the newest first (`created_at`
    /// descending, then the id ascending), at most `cap` and the filter's
    /// own `limit`; none that is expired at `now`.
    async fn query(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError>;

    /// What a subscription may have missed live since a time: the events of
    /// the filter whose rows were written at `since_us` (microseconds) or
    /// later, the newest first, at most `cap` and the filter's `limit`. The
    /// rows of a regular event are written at the time the queue took it,
    /// so this is "arrived since", whatever its `created_at` (a gift wrap
    /// dated two days back that came a second ago is in); a version of an
    /// address is written at its own time, so for it this is `created_at`.
    /// A store that keeps no write time gives the whole [`Store::query`].
    async fn query_arrived(&self, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        let _ = since_us;
        self.query(filter, cap, now).await
    }

    /// [`Store::query`] read in another datacenter `dc` of the cluster,
    /// coordinated there at `LOCAL_QUORUM`: it holds every event that
    /// datacenter's region took, whether or not its copy has reached this
    /// one (spec/cluster.md 2.6, a stored answer within `REGION_SETTLE_SECS`
    /// of a gap of that region, merged with this datacenter's by the
    /// caller). `dc` this datacenter: [`Store::query`]. A datacenter the
    /// keyspace keeps no copy in is [`StoreError::Settings`]; one not
    /// reached, [`StoreError::Unavailable`] (try again). A store of one
    /// datacenter gives [`Store::query`].
    async fn query_in(&self, dc: &str, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        let _ = dc;
        self.query(filter, cap, now).await
    }

    /// [`Store::query_arrived`] read in another datacenter `dc`, as
    /// [`Store::query_in`]: the catch-up after a gap of that region
    /// (spec/cluster.md 2.6), for what arrived there since `since_us`.
    async fn query_arrived_in(&self, dc: &str, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        let _ = dc;
        self.query_arrived(filter, cap, now, since_us).await
    }

    /// One page of [`Store::query`] (or of [`Store::query_arrived`], and in
    /// another datacenter, as `ask` says): the next events of the filter
    /// after `ask.after`, at most `ask.rows`, at most `ask.bytes` of text
    /// (one at least). The memory the store holds for it is about that page
    /// (a security review: an answer of 500 events of 128 KB was loaded
    /// whole before any room was asked). The filter's `limit` is the
    /// caller's to keep (`ask.rows`).
    ///
    /// This default reads by the other calls and cuts (a store of the
    /// tests); the stores of this crate read a page at a time.
    async fn page(&self, filter: &Filter, now: u64, ask: &PageAsk) -> Result<Page, StoreError> {
        let mut f = filter.clone();
        f.set_limit(None);
        if let Some(a) = ask.after {
            f.set_until(Some(f.until().map_or(a.created_at, |u| u.min(a.created_at))));
        }
        // The events of the second of the cursor before it come again: while
        // they fill the whole read, it is read again twice as wide (a review:
        // more than `rows + 64` events of one second gave an empty page that
        // said more follows).
        let mut cap = ask.rows.saturating_add(64);
        loop {
            let all = match (&ask.dc, ask.arrived_us) {
                (None, None) => self.query(&f, cap, now).await?,
                (None, Some(t)) => self.query_arrived(&f, cap, now, t).await?,
                (Some(dc), None) => self.query_in(dc, &f, cap, now).await?,
                (Some(dc), Some(t)) => self.query_arrived_in(dc, &f, cap, now, t).await?,
            };
            let full = all.len() >= cap;
            let page = cut_page(all, ask, full);
            if !page.events.is_empty() || !full || cap == usize::MAX {
                return Ok(page);
            }
            cap = cap.saturating_mul(2);
        }
    }

    /// The same walk for NIP-77: the time and the id of each, no bodies.
    async fn items(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError>;

    /// A walk over every event stored, a page at a time (`vrelay export`):
    /// in the order of the store, at most `page` events a page (a page may
    /// hold fewer and still not be the last). `cursor` is the `next` of the
    /// page before, `None` for the first. A deleted event is not given; a
    /// regular one past its `expiration` may be, until its TTL takes it.
    async fn scan(&self, cursor: Option<Vec<u8>>, page: usize) -> Result<Scan, StoreError> {
        let _ = (cursor, page);
        Err(StoreError::Unsupported("this store does not walk its events".into()))
    }

    /// The store answers and its tables are there.
    async fn ready(&self) -> Result<(), StoreError>;

    // ---- the statistics endpoint (spec/stats.md 7 and 8) ----

    /// Writes the sketch of `day` (days since 1970) of `node` under the
    /// period `epoch`, whole, living `ttl_secs`: a row a node, never shared.
    async fn stats_day_put(&self, node: &str, epoch: u64, day: u64, sketch: &[u8], ttl_secs: u64) -> Result<(), StoreError> {
        let _ = (node, epoch, day, sketch, ttl_secs);
        Err(StoreError::Unsupported("this store keeps no statistics".into()))
    }

    /// The sketches of `node` under `epoch` from the day `from` to `to`,
    /// both in, by day.
    async fn stats_days(&self, node: &str, epoch: u64, from: u64, to: u64) -> Result<Vec<DayRow>, StoreError> {
        let _ = (node, epoch, from, to);
        Err(StoreError::Unsupported("this store keeps no statistics".into()))
    }

    /// The last time `pubkey` was connected: `seen_at` (unix seconds),
    /// written at that very time (`USING TIMESTAMP`), so the newest wins
    /// whatever the order the writes come in; living `ttl_secs`.
    async fn last_seen_put(&self, pubkey: &[u8; 32], seen_at: u64, ttl_secs: u64) -> Result<(), StoreError> {
        let _ = (pubkey, seen_at, ttl_secs);
        Err(StoreError::Unsupported("this store keeps no statistics".into()))
    }

    /// The times stored for those of `keys` that have one.
    async fn last_seen(&self, keys: &[[u8; 32]]) -> Result<Vec<([u8; 32], u64)>, StoreError> {
        let _ = keys;
        Err(StoreError::Unsupported("this store keeps no statistics".into()))
    }

    /// The last seen of `keys` forgotten: deleted as of now, so a write
    /// that tells an earlier time is lost and a later sign-in is written
    /// again (spec/stats.md 8).
    async fn last_seen_forget(&self, keys: &[[u8; 32]]) -> Result<(), StoreError> {
        let _ = keys;
        Err(StoreError::Unsupported("this store keeps no statistics".into()))
    }

    /// The name of the cluster (`cluster_name` of `system.local`); `None`
    /// where there is none.
    async fn cluster_name(&self) -> Result<Option<String>, StoreError> {
        Ok(None)
    }
}
