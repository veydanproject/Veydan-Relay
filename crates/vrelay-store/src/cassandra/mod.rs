// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The store of the program: Apache Cassandra (5.0), by the `scylla` driver.
//! The tables are in `schema.rs`, the walk of the indexes in `walk.rs`.
//!
//! A `put` writes the rows of one event as separate statements, run
//! together, never as a batch: they are in different partitions (a logged
//! batch would write them twice through the batch log, an unlogged one makes
//! the coordinator fan them out with no atomicity either), and Cassandra
//! refuses a batch of more than 50 KiB, which one large event of three rows
//! passes. The row of `event` goes last: it is the duplicate check, so while
//! it is missing a delivery again writes everything again. A writer that
//! dies midway leaves index rows whose event a query by its id does not see
//! yet; the queue gives the event to another writer, which writes the same
//! rows (the same keys, values and, for `latest`, the same write time) and
//! then the row of `event`. Two writers with the same event at once write
//! the same rows: the race is harmless.
//!
//! The first delivery of a regular event from the queue reads nothing
//! (lib.rs): its rows are written at the time the queue took it; a
//! deletion's tombstones and marks are written `STORE_DELETE_MARGIN_MS`
//! after the clock of this process, so a copy queued before the deletion
//! loses to them whenever it is written. Any other put of a regular event
//! reads its row of `event` first.
//!
//! A replaceable or addressable event reads `latest` only (the point read
//! the version needs: `Duplicate`, `Older`, `Deleted`, and the index rows
//! of the version it replaces); `latest` is written last, so a version it
//! names has all its rows. Its rows (index and `event`) are written at its
//! stamp (stamp.rs), and removed at the later of the clock and that stamp,
//! so a removal wins whichever writer writes when.
//!
//! Two versions at once. Writers take the jobs of a part side by side, so
//! two versions of one address can be put at the same moment, each having
//! read the version before them. `latest` keeps the newer whatever the
//! order (its write time decides), but each would remove only the version
//! it read, and the older one's rows would stay. So a put also adds its
//! version to `seen` with its `latest` write, and reads `latest` once more
//! after it:
//!
//! - `latest` names another, newer one, or the address is deleted up to its
//!   time: it removes its own rows and leaves `seen` (`Older`, `Deleted`);
//! - it is the one kept: it removes every older version `seen` holds.
//!
//! A version replaced is taken out of `seen` only by a put that has removed
//! its rows (the version read before is removed by the put after it before
//! its `latest` write, which takes it out of `seen`). A writer that dies
//! midway leaves its version in `seen`; the job comes again and its first
//! read finds it there: replaced or deleted meanwhile, it removes its own
//! rows; kept, it removes the older ones it may have left. Of
//! two puts, the one whose `latest` write ends later reads after both
//! writes (quorum): if it is the newer it sees the older in `seen`, if it
//! is the older it sees the newer in `latest`. So every version but the
//! newest is removed by itself or by the newest. A deletion by `a` (or of
//! the current version by `e`) does the same after its tombstone: every
//! version in `seen` up to its time goes. The cost: one read more a put of
//! a replaceable or addressable event.
//!
//! Datacenters (spec/cluster.md 1.2, 2.6). Every connection of the store
//! is in this datacenter (`STORE_LOCAL_DC`): a host filter opens no pool to
//! a node of another, and no request fails over to one. The one exception
//! is a read of another region's datacenter (`Store::query_in`,
//! `Store::query_arrived_in`): a reader of its own, a session filtered to
//! that datacenter and `LOCAL_QUORUM` coordinated there, opened by its
//! first question. A stored answer keeps the newest version of an address
//! (`newest_only`): two regions putting two versions at once leave the
//! older's rows behind until the next version.
//!
//! The mark of a bucket (`tag_buckets`, `author_buckets`) is written once
//! per key, bucket, term and shards in the life of a writer
//! (`STORE_MARKS_REMEMBERED` of them remembered), not with every event: the
//! same mark again is the same row, the same value, the same write time.

mod schema;
mod stats;
mod walk;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::future::{try_join_all, BoxFuture};
use futures_util::{FutureExt, StreamExt};
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::client::PoolSize;
use scylla::errors::{DbError, ExecutionError, RequestAttemptError};
use scylla::policies::host_filter::DcHostFilter;
use scylla::policies::load_balancing::DefaultPolicy;
use scylla::policies::speculative_execution::SimpleSpeculativeExecutionPolicy;
use scylla::response::{PagingState, PagingStateResponse};
use scylla::statement::prepared::PreparedStatement;
use scylla::statement::Consistency;
use vrelay_config::Config;
use vrelay_proto::{kind, replaces, Class, Event, EventId, Filter, PubKey};

use crate::plan::{self, Plan};
use crate::stamp::{end_of_second, latest_json, latest_value, write_time};
use crate::{DayRow, Doomed, Keep, Put, Queued, Scan, Store, StoreError};
pub use schema::SCHEMA_VERSION;
use walk::{Merge, Range, Row, Table, Walk};

/// The longest TTL CQL takes: twenty years (a fact of Cassandra).
const TWENTY_YEARS: u64 = 630_720_000;

/// When a key is spread over more partitions (spec/design.md, 2: a hot
/// key). Off when not given: every key is one partition a bucket.
/// `VRELAY_STORE_SHARD_ROWS` (0: off), `VRELAY_STORE_MAX_SHARDS`,
/// `VRELAY_STORE_COUNTED_KEYS`: [`Options::from_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Split {
    /// Rows of one bucket and one shard before the key of a bucket is
    /// spread over twice as many shards.
    pub rows_per_shard: u32,
    /// The most shards of one key and bucket.
    pub max_shards: u32,
    /// The most keys a writer counts at once; past it the counts start
    /// again (a hot key is counted up again soon).
    pub max_counted_keys: usize,
}

/// What the store needs beyond vrelay-config. `Default`: no splitting, no
/// memory of marks, deletions at the clock of this process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Options {
    pub split: Option<Split>,
    /// Marks remembered as written (`STORE_MARKS_REMEMBERED`; 0: none).
    pub marks: usize,
    /// `STORE_DELETE_MARGIN_MS`.
    pub delete_margin: Duration,
}

impl Options {
    /// The options of the settings: splitting off while `STORE_SHARD_ROWS` is 0.
    pub fn from_config(c: &Config) -> Options {
        let s = &c.store;
        let split = (s.shard_rows > 0).then(|| Split {
            rows_per_shard: u32::try_from(s.shard_rows).unwrap_or(u32::MAX),
            max_shards: u32::try_from(s.max_shards).unwrap_or(u32::MAX),
            max_counted_keys: s.counted_keys,
        });
        Options { split, marks: s.marks_remembered, delete_margin: s.delete_margin_ms }
    }
}

/// A mark of a bucket as written: its key, bucket, `until` and shards.
type Mark = (Key, i32, i32, i32);

/// The marks this writer wrote: two halves, the older forgotten when the
/// newer is full; one found in the older is kept in the newer.
#[derive(Default)]
struct Marks {
    half: usize,
    new: HashSet<Mark>,
    old: HashSet<Mark>,
}

impl Marks {
    fn new(most: usize) -> Marks {
        Marks { half: most.div_ceil(2), ..Marks::default() }
    }

    fn has(&mut self, m: &Mark) -> bool {
        if self.new.contains(m) {
            return true;
        }
        match self.old.take(m) {
            Some(m) => {
                self.add(m);
                true
            }
            None => false,
        }
    }

    fn add(&mut self, m: Mark) {
        if self.half == 0 {
            return;
        }
        if self.new.len() >= self.half {
            self.old = std::mem::take(&mut self.new);
        }
        self.new.insert(m);
    }
}

/// The key of an index: a tag value or an author.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Tag(u8, Box<str>),
    Author(PubKey),
}

/// The parsed `a` tag of a deletion: `<kind>:<pubkey>:<d>`.
pub(crate) fn a_tag(v: &str) -> Option<(u16, PubKey, &str)> {
    let mut parts = v.splitn(3, ':');
    let k: u16 = parts.next()?.parse().ok()?;
    let pk = PubKey::from_hex(parts.next()?)?;
    Some((k, pk, parts.next().unwrap_or("")))
}

pub(crate) fn other(e: impl std::fmt::Display) -> StoreError {
    StoreError::Other(e.to_string())
}

/// The driver's error as the store's: a statement the server refuses, or
/// rows that do not read as the program reads them (a schema that drifted
/// from the program's), are a fault of the program, `Other`, its cause
/// logged; anything else the store not reached (a review: a decode error
/// was "not reached", so the writer tried it for ever, the limit of the
/// reads fell to its floor and the reads closed their connections 1013,
/// with no cause in the log).
pub(crate) fn fail(e: impl Into<Failure>) -> StoreError {
    match e.into() {
        Failure::Exec(ExecutionError::BadQuery(e)) => other(e),
        Failure::Exec(ExecutionError::PrepareError(e)) => other(e),
        Failure::Exec(ExecutionError::LastAttemptError(RequestAttemptError::DbError(db, text))) => match db {
            DbError::SyntaxError | DbError::Invalid | DbError::ConfigError | DbError::Unauthorized | DbError::AlreadyExists { .. } => {
                StoreError::Other(format!("{db}: {text}"))
            }
            _ => StoreError::Unavailable(format!("{db}: {text}")),
        },
        Failure::Exec(e) => StoreError::Unavailable(e.to_string()),
        Failure::Text(t) => StoreError::Unavailable(t),
        Failure::Shape(t) => {
            vrelay_config::rare!(error, "rows of the store do not read as this program reads them (the schema?): {t}");
            StoreError::Other(format!("rows that do not read: {t}"))
        }
    }
}

/// An error of the driver.
pub(crate) enum Failure {
    Exec(ExecutionError),
    /// The store not reached.
    Text(String),
    /// Rows that do not read: of the program, not of the store.
    Shape(String),
}

impl From<ExecutionError> for Failure {
    fn from(e: ExecutionError) -> Failure {
        Failure::Exec(e)
    }
}

impl From<scylla::errors::NextRowError> for Failure {
    fn from(e: scylla::errors::NextRowError) -> Failure {
        match e {
            scylla::errors::NextRowError::RowDeserializationError(_) => Failure::Shape(e.to_string()),
            _ => Failure::Text(e.to_string()),
        }
    }
}

macro_rules! failure_text {
    ($kind:ident: $($t:ty),+) => {$(
        impl From<$t> for Failure {
            fn from(e: $t) -> Failure {
                Failure::$kind(e.to_string())
            }
        }
    )+};
}
failure_text!(Text: scylla::errors::PagerExecutionError, scylla::errors::PrepareError, scylla::errors::NewSessionError);
failure_text!(
    Shape: scylla::errors::TypeCheckError,
    scylla::errors::IntoRowsResultError,
    scylla::errors::RowsError,
    scylla::errors::MaybeFirstRowError
);

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn consistency(c: vrelay_config::Consistency) -> Consistency {
    use vrelay_config::Consistency as C;
    match c {
        C::Any => Consistency::Any,
        C::One => Consistency::One,
        C::Two => Consistency::Two,
        C::Three => Consistency::Three,
        C::Quorum => Consistency::Quorum,
        C::All => Consistency::All,
        C::LocalQuorum => Consistency::LocalQuorum,
        C::EachQuorum => Consistency::EachQuorum,
        C::LocalOne => Consistency::LocalOne,
    }
}

/// The prepared statements.
pub(crate) struct Stmts {
    event_seen: PreparedStatement,
    event_get: PreparedStatement,
    event_json: PreparedStatement,
    event_put: PreparedStatement,
    event_drop: PreparedStatement,
    event_mark: PreparedStatement,
    by_tag_put: PreparedStatement,
    /// The rows past `STORE_INDEX_BODY_BYTES` of one event: no text.
    by_tag_put_bare: PreparedStatement,
    by_tag_drop: PreparedStatement,
    by_tag_read: PreparedStatement,
    by_tag_read_light: PreparedStatement,
    by_tag_read_arrived: PreparedStatement,
    addr_tag_put: PreparedStatement,
    addr_tag_put_bare: PreparedStatement,
    addr_tag_drop: PreparedStatement,
    addr_tag_read: PreparedStatement,
    addr_tag_read_light: PreparedStatement,
    addr_tag_read_arrived: PreparedStatement,
    by_author_put: PreparedStatement,
    by_author_put_bare: PreparedStatement,
    by_author_drop: PreparedStatement,
    by_author_read: PreparedStatement,
    by_author_read_light: PreparedStatement,
    by_author_read_arrived: PreparedStatement,
    tag_mark: PreparedStatement,
    tag_marks: PreparedStatement,
    tag_shards: PreparedStatement,
    author_mark: PreparedStatement,
    author_marks: PreparedStatement,
    author_shards: PreparedStatement,
    latest_get: PreparedStatement,
    latest_put: PreparedStatement,
    latest_put_over: PreparedStatement,
    latest_unsee: PreparedStatement,
    latest_kill: PreparedStatement,
    latest_all: PreparedStatement,
    latest_kinds: PreparedStatement,
    latest_kinds_d: PreparedStatement,
    meta_get: PreparedStatement,
    event_scan: PreparedStatement,
}

impl Stmts {
    /// The statements of `session`, its reads at `read`.
    async fn prepare(session: &Session, cfg: &Config, read: Consistency) -> Result<Stmts, StoreError> {
        let ks = &cfg.store.keyspace;
        let write = consistency(cfg.store.write_consistency);
        let page = i32::try_from(cfg.store.page_size).unwrap_or(i32::MAX);
        let p = |text: String, c: Consistency| async move {
            let mut st = session.prepare(text).await.map_err(|e| match e {
                // No node of the datacenter reached (one of another region away).
                scylla::errors::PrepareError::ConnectionPoolError(e) => StoreError::Unavailable(e.to_string()),
                e => StoreError::Other(format!("the tables of vrelay are not there or differ (migrate first): {e}")),
            })?;
            st.set_consistency(c);
            st.set_is_idempotent(true);
            st.set_page_size(page);
            Ok::<_, StoreError>(st)
        };
        let idx_cols = "created_at, id, kind, pubkey, expires";
        // The write time of a row: the time the queue took its event.
        let arrived_cols = format!("{idx_cols}, WRITETIME(kind)");
        let tag_read = |t: &str, cols: &str| {
            format!(
                "SELECT {cols} FROM {ks}.{t} WHERE name = ? AND value = ? AND bucket = ? AND shard = ? \
                 AND created_at >= ? AND created_at <= ?"
            )
        };
        let tag_put = |t: &str| {
            format!(
                "INSERT INTO {ks}.{t} (name, value, bucket, shard, created_at, id, kind, pubkey, expires, json) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ? AND TIMESTAMP ?"
            )
        };
        let tag_put_bare = |t: &str| {
            format!(
                "INSERT INTO {ks}.{t} (name, value, bucket, shard, created_at, id, kind, pubkey, expires) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ? AND TIMESTAMP ?"
            )
        };
        let tag_drop = |t: &str| {
            format!(
                "DELETE FROM {ks}.{t} USING TIMESTAMP ? \
                 WHERE name = ? AND value = ? AND bucket = ? AND shard = ? AND created_at = ? AND id = ?"
            )
        };
        let author_read = |cols: &str| {
            format!(
                "SELECT {cols} FROM {ks}.by_author WHERE pubkey = ? AND bucket = ? AND shard = ? \
                 AND created_at >= ? AND created_at <= ?"
            )
        };
        Ok(Stmts {
            event_seen: p(format!("SELECT kind, deleted FROM {ks}.event WHERE id = ?"), read).await?,
            event_get: p(format!("SELECT json, TTL(json) FROM {ks}.event WHERE id = ?"), read).await?,
            event_json: p(format!("SELECT json FROM {ks}.event WHERE id = ?"), read).await?,
            event_put: p(
                format!(
                    "INSERT INTO {ks}.event (id, pubkey, created_at, kind, json) VALUES (?, ?, ?, ?, ?) \
                     USING TTL ? AND TIMESTAMP ?"
                ),
                write,
            )
            .await?,
            event_drop: p(format!("DELETE FROM {ks}.event USING TIMESTAMP ? WHERE id = ?"), write).await?,
            event_mark: p(
                format!("UPDATE {ks}.event USING TTL ? AND TIMESTAMP ? SET json = null, deleted = true WHERE id = ?"),
                write,
            )
            .await?,
            by_tag_put: p(tag_put("by_tag"), write).await?,
            by_tag_put_bare: p(tag_put_bare("by_tag"), write).await?,
            by_tag_drop: p(tag_drop("by_tag"), write).await?,
            by_tag_read: p(tag_read("by_tag", &format!("{idx_cols}, json")), read).await?,
            by_tag_read_light: p(tag_read("by_tag", idx_cols), read).await?,
            by_tag_read_arrived: p(tag_read("by_tag", &arrived_cols), read).await?,
            addr_tag_put: p(tag_put("addr_tag"), write).await?,
            addr_tag_put_bare: p(tag_put_bare("addr_tag"), write).await?,
            addr_tag_drop: p(tag_drop("addr_tag"), write).await?,
            addr_tag_read: p(tag_read("addr_tag", &format!("{idx_cols}, json")), read).await?,
            addr_tag_read_light: p(tag_read("addr_tag", idx_cols), read).await?,
            addr_tag_read_arrived: p(tag_read("addr_tag", &arrived_cols), read).await?,
            by_author_put: p(
                format!(
                    "INSERT INTO {ks}.by_author (pubkey, bucket, shard, created_at, id, kind, expires, json) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TTL ? AND TIMESTAMP ?"
                ),
                write,
            )
            .await?,
            by_author_put_bare: p(
                format!(
                    "INSERT INTO {ks}.by_author (pubkey, bucket, shard, created_at, id, kind, expires) \
                     VALUES (?, ?, ?, ?, ?, ?, ?) USING TTL ? AND TIMESTAMP ?"
                ),
                write,
            )
            .await?,
            by_author_drop: p(
                format!(
                    "DELETE FROM {ks}.by_author USING TIMESTAMP ? \
                     WHERE pubkey = ? AND bucket = ? AND shard = ? AND created_at = ? AND id = ?"
                ),
                write,
            )
            .await?,
            by_author_read: p(author_read(&format!("{idx_cols}, json")), read).await?,
            by_author_read_light: p(author_read(idx_cols), read).await?,
            by_author_read_arrived: p(author_read(&arrived_cols), read).await?,
            tag_mark: p(
                format!(
                    "INSERT INTO {ks}.tag_buckets (name, value, bucket, until, shards) VALUES (?, ?, ?, ?, ?) \
                     USING TTL ? AND TIMESTAMP ?"
                ),
                write,
            )
            .await?,
            tag_marks: p(
                format!(
                    "SELECT bucket, shards FROM {ks}.tag_buckets WHERE name = ? AND value = ? AND bucket >= ? AND bucket <= ?"
                ),
                read,
            )
            .await?,
            tag_shards: p(format!("SELECT shards FROM {ks}.tag_buckets WHERE name = ? AND value = ? AND bucket = ?"), read).await?,
            author_mark: p(
                format!(
                    "INSERT INTO {ks}.author_buckets (pubkey, bucket, until, shards) VALUES (?, ?, ?, ?) \
                     USING TTL ? AND TIMESTAMP ?"
                ),
                write,
            )
            .await?,
            author_marks: p(
                format!("SELECT bucket, shards FROM {ks}.author_buckets WHERE pubkey = ? AND bucket >= ? AND bucket <= ?"),
                read,
            )
            .await?,
            author_shards: p(format!("SELECT shards FROM {ks}.author_buckets WHERE pubkey = ? AND bucket = ?"), read).await?,
            latest_get: p(format!("SELECT v, deleted_upto, seen FROM {ks}.latest WHERE pubkey = ? AND kind = ? AND d = ?"), read).await?,
            latest_put: p(
                format!("UPDATE {ks}.latest USING TTL ? AND TIMESTAMP ? SET v = ?, seen[?] = ? WHERE pubkey = ? AND kind = ? AND d = ?"),
                write,
            )
            .await?,
            latest_put_over: p(
                format!(
                    "UPDATE {ks}.latest USING TTL ? AND TIMESTAMP ? SET v = ?, seen[?] = ?, seen[?] = null \
                     WHERE pubkey = ? AND kind = ? AND d = ?"
                ),
                write,
            )
            .await?,
            latest_unsee: p(format!("DELETE seen[?] FROM {ks}.latest USING TIMESTAMP ? WHERE pubkey = ? AND kind = ? AND d = ?"), write)
                .await?,
            latest_kill: p(
                format!("UPDATE {ks}.latest USING TIMESTAMP ? SET v = null, deleted_upto = ? WHERE pubkey = ? AND kind = ? AND d = ?"),
                write,
            )
            .await?,
            latest_all: p(format!("SELECT v FROM {ks}.latest WHERE pubkey = ?"), read).await?,
            latest_kinds: p(format!("SELECT v FROM {ks}.latest WHERE pubkey = ? AND kind IN ?"), read).await?,
            latest_kinds_d: p(format!("SELECT v FROM {ks}.latest WHERE pubkey = ? AND kind IN ? AND d IN ?"), read).await?,
            meta_get: p(format!("SELECT value FROM {ks}.meta WHERE name = ?"), read).await?,
            // The whole table, by token: `vrelay export`.
            event_scan: p(format!("SELECT json FROM {ks}.event"), read).await?,
        })
    }
}

/// The counts of rows a writer put under each key and bucket, and the
/// shards it spreads them over.
#[derive(Default)]
struct Counts {
    map: HashMap<(Key, i32), (u32, i32)>,
}

pub(crate) struct Inner {
    session: Session,
    stmts: Stmts,
    bucket_secs: i64,
    page_size: usize,
    split: Option<Split>,
    counts: Mutex<Counts>,
    marks: Mutex<Marks>,
    /// `STORE_DELETE_MARGIN_MS`, in microseconds.
    margin_us: i64,
    statements: AtomicU64,
    /// `LIMITS_MAX_INDEXED_TAGS`.
    max_indexed: usize,
    /// `STORE_INDEX_BODY_BYTES`.
    body_bytes: usize,
    /// `STORE_MAX_ROWS_SCANNED`.
    max_scanned: usize,
    /// `STORE_POINT_READS`.
    point_reads: usize,
    /// `LIMITS_MAX_EVENT_BYTES`: the point reads of a page in flight.
    max_event: usize,
    /// The walks a question keeps for its next pages: one source of a
    /// filter a datacenter (`REGION_PEERS` and this one).
    carries: usize,
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// What `latest` holds of an address: the version it keeps, the write time
/// up to which the address is deleted, and the versions in `seen`.
#[derive(Default)]
struct Current {
    version: Option<Event>,
    upto: Option<i64>,
    seen: Vec<(EventId, i64)>,
}

/// The rows of one event: its keys, its TTL, its bucket.
struct Rows<'e> {
    event: &'e Event,
    bucket: i32,
    ttl: i32,
    /// The bucket after which a mark of this event may go (0: never).
    until: i32,
    mark_ttl: i32,
    tags: Vec<(u8, &'e str)>,
}

impl Inner {
    fn new(session: Session, stmts: Stmts, cfg: &Config, options: Options) -> Inner {
        Inner {
            session,
            stmts,
            bucket_secs: to_i64(cfg.store.mailbox_bucket_days.as_secs()).max(1),
            page_size: cfg.store.page_size,
            split: options.split,
            counts: Mutex::default(),
            marks: Mutex::new(Marks::new(options.marks)),
            margin_us: i64::try_from(options.delete_margin.as_micros()).unwrap_or(i64::MAX),
            statements: AtomicU64::new(0),
            max_indexed: cfg.limits.max_indexed_tags.max(1),
            body_bytes: cfg.store.index_body_bytes,
            max_scanned: cfg.store.max_rows_scanned.max(1),
            point_reads: cfg.store.point_reads.max(1),
            max_event: cfg.limits.max_event_bytes.max(1),
            carries: cfg.region.peers.len() + 1,
        }
    }

    fn count(&self) {
        self.statements.fetch_add(1, Ordering::Relaxed);
    }

    /// A statement of a read: counted, and against the budget of the
    /// question it is of (budget.rs).
    pub(crate) fn charge(&self) -> Result<(), StoreError> {
        crate::budget::statement()?;
        self.count();
        Ok(())
    }

    pub(crate) fn bucket_of(&self, t: i64) -> i32 {
        i32::try_from(t.max(0) / self.bucket_secs).unwrap_or(i32::MAX)
    }

    async fn exec(&self, st: &PreparedStatement, values: impl scylla::serialize::row::SerializeRow) -> Result<(), StoreError> {
        self.count();
        self.session.execute_unpaged(st, values).await.map_err(fail)?;
        Ok(())
    }

    async fn rows<R>(&self, st: &PreparedStatement, values: impl scylla::serialize::row::SerializeRow) -> Result<Vec<R>, StoreError>
    where
        R: for<'f, 'm> scylla::deserialize::row::DeserializeRow<'f, 'm>,
    {
        self.charge()?;
        let res = self.session.execute_unpaged(st, values).await.map_err(fail)?;
        let rows = res.into_rows_result().map_err(fail)?;
        let out = rows.rows::<R>().map_err(fail)?.collect::<Result<Vec<R>, _>>().map_err(|e| other(e.to_string()))?;
        Ok(out)
    }

    /// The marks of a key's buckets from `lo` to `hi`, newest first.
    pub(crate) async fn marks(&self, key: &Key, lo: i32, hi: i32) -> Result<Vec<(i32, Option<i32>)>, StoreError> {
        match key {
            Key::Tag(name, value) => {
                let name = char::from(*name).to_string();
                self.rows(&self.stmts.tag_marks, (name, value.as_ref(), lo, hi)).await
            }
            Key::Author(pk) => self.rows(&self.stmts.author_marks, (pk.as_bytes().as_slice(), lo, hi)).await,
        }
    }

    /// The shards a key has in a bucket, by its marks.
    async fn shards_of(&self, key: &Key, bucket: i32) -> Result<i32, StoreError> {
        let rows: Vec<(Option<i32>,)> = match key {
            Key::Tag(name, value) => {
                let name = char::from(*name).to_string();
                self.rows(&self.stmts.tag_shards, (name, value.as_ref(), bucket)).await?
            }
            Key::Author(pk) => self.rows(&self.stmts.author_shards, (pk.as_bytes().as_slice(), bucket)).await?,
        };
        Ok(rows.into_iter().filter_map(|r| r.0).max().unwrap_or(1).max(1))
    }

    /// The shards a new row of `key` in `bucket` is spread over: one, unless
    /// splitting is on and this writer has put many rows there.
    fn shards_for(&self, key: &Key, bucket: i32) -> i32 {
        let Some(split) = self.split else { return 1 };
        let mut counts = self.counts.lock().unwrap_or_else(|p| p.into_inner());
        if counts.map.len() >= split.max_counted_keys {
            counts.map.clear();
        }
        let e = counts.map.entry((key.clone(), bucket)).or_insert((0, 1));
        e.0 = e.0.saturating_add(1);
        let most = i32::try_from(split.max_shards).unwrap_or(i32::MAX).max(1);
        let full = u64::from(split.rows_per_shard) * u64::try_from(e.1).unwrap_or(1);
        if u64::from(e.0) > full && e.1 < most {
            e.1 = e.1.saturating_mul(2).min(most);
        }
        e.1
    }

    fn rows_of<'e>(&self, event: &'e Event, keep: Keep, now: u64) -> Rows<'e> {
        let ttl = keep
            .secs
            .map(|s| s.max(1))
            .filter(|s| *s <= TWENTY_YEARS && now.saturating_add(*s) <= i32::MAX as u64)
            .map_or(0, |s| s as i32);
        let bs = self.bucket_secs.max(1) as u64;
        let (until, mark_ttl) = if ttl == 0 {
            (0, 0)
        } else {
            let end = (now + ttl as u64).div_ceil(bs);
            let mark = end * bs - now;
            match (i32::try_from(end), i32::try_from(mark)) {
                (Ok(u), Ok(m)) if now + mark <= i32::MAX as u64 => (u, m),
                _ => (0, 0),
            }
        };
        // The served tags alone, each once, the first `LIMITS_MAX_INDEXED_TAGS`.
        let tags = vrelay_config::served::tags(event.indexed_tags(), self.max_indexed);
        Rows { event, bucket: self.bucket_of(to_i64(event.created_at())), ttl, until, mark_ttl, tags }
    }

    /// The index rows of an event, written at `at`, and the marks of their
    /// buckets this writer has not written yet, all at once.
    async fn write_index(&self, r: &Rows<'_>, at: i64) -> Result<(), StoreError> {
        let e = r.event;
        let replaced = e.class().is_replaced();
        let (id, pk) = (e.id().as_bytes().as_slice(), e.pubkey().as_bytes().as_slice());
        let (created, kind, expires) = (to_i64(e.created_at()), i32::from(e.kind()), e.expiration().map(to_i64));
        let json = e.json();
        // The keys and their shards first: the marks not written yet follow.
        let mut keys: Vec<(Key, i32)> = r.tags.iter().map(|(name, value)| (Key::Tag(*name, (*value).into()), 0)).collect();
        if plan::by_author(e.kind()) {
            keys.push((Key::Author(*e.pubkey()), 0));
        }
        for (key, shards) in &mut keys {
            *shards = self.shards_for(key, r.bucket);
        }
        let fresh: Vec<Mark> = {
            let mut marks = self.marks.lock().unwrap_or_else(|p| p.into_inner());
            keys.iter().map(|(k, shards)| (k.clone(), r.bucket, r.until, *shards)).filter(|m| !marks.has(m)).collect()
        };
        let mut jobs = Vec::new();
        // The text goes into the rows while their sum stays within
        // `STORE_INDEX_BODY_BYTES`; the rows after it are bare, and a read
        // finds the text by the id (`Inner::with_bodies`).
        let mut body_left = self.body_bytes;
        for (key, shards) in &keys {
            let shard = shard_of(e.id(), *shards);
            let with_body = json.len() <= body_left;
            if with_body {
                body_left -= json.len();
            }
            let job = match (key, with_body) {
                (Key::Tag(name, value), true) => {
                    let name = char::from(*name).to_string();
                    let st = if replaced { &self.stmts.addr_tag_put } else { &self.stmts.by_tag_put };
                    let row = (name, value.as_ref(), r.bucket, shard, created, id, kind, pk, expires, json, r.ttl, at);
                    Box::pin(self.exec(st, row)) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send + '_>>
                }
                (Key::Tag(name, value), false) => {
                    let name = char::from(*name).to_string();
                    let st = if replaced { &self.stmts.addr_tag_put_bare } else { &self.stmts.by_tag_put_bare };
                    let row = (name, value.as_ref(), r.bucket, shard, created, id, kind, pk, expires, r.ttl, at);
                    Box::pin(self.exec(st, row))
                }
                (Key::Author(_), true) => {
                    let row = (pk, r.bucket, shard, created, id, kind, expires, json, r.ttl, at);
                    Box::pin(self.exec(&self.stmts.by_author_put, row))
                }
                (Key::Author(_), false) => {
                    let row = (pk, r.bucket, shard, created, id, kind, expires, r.ttl, at);
                    Box::pin(self.exec(&self.stmts.by_author_put_bare, row))
                }
            };
            jobs.push(job);
        }
        for (key, bucket, until, shards) in &fresh {
            let timed = (*shards, r.mark_ttl, i64::from(*shards));
            match key {
                Key::Tag(name, value) => {
                    let mark = (char::from(*name).to_string(), value.as_ref(), *bucket, *until, timed.0, timed.1, timed.2);
                    jobs.push(Box::pin(self.exec(&self.stmts.tag_mark, mark)));
                }
                Key::Author(pk) => {
                    let mark = (pk.as_bytes().as_slice(), *bucket, *until, timed.0, timed.1, timed.2);
                    jobs.push(Box::pin(self.exec(&self.stmts.author_mark, mark)));
                }
            }
        }
        try_join_all(jobs).await?;
        if !fresh.is_empty() {
            let mut marks = self.marks.lock().unwrap_or_else(|p| p.into_inner());
            for m in fresh {
                marks.add(m);
            }
        }
        Ok(())
    }

    /// Removes the index rows of an event (every shard its bucket has),
    /// with tombstones of the write time `at`.
    async fn drop_index(&self, e: &Event, at: i64) -> Result<(), StoreError> {
        let bucket = self.bucket_of(to_i64(e.created_at()));
        let replaced = e.class().is_replaced();
        let (id, created) = (e.id().as_bytes().as_slice(), to_i64(e.created_at()));
        // Every row `rows_of` may have written under any setting: each served
        // tag of the event, not the first `LIMITS_MAX_INDEXED_TAGS` of today
        // (a cap lowered since would leave the rows past it, with their
        // text, served after the deletion: a row with a body is answered
        // without a look at `event`), and its author's row whatever its kind
        // (a gift wrap and a group event were indexed by author before). The
        // event's tags are bounded by `LIMITS_MAX_TAGS`.
        let tags = vrelay_config::served::tags(e.indexed_tags(), usize::MAX);
        let mut keys: Vec<Key> = tags.iter().map(|(n, v)| Key::Tag(*n, (*v).into())).collect();
        keys.push(Key::Author(*e.pubkey()));
        let shards = try_join_all(keys.iter().map(|k| self.shards_of(k, bucket))).await?;
        let mut jobs = Vec::new();
        for (key, n) in keys.iter().zip(shards) {
            for shard in 0..n {
                jobs.push(async move {
                    match key {
                        Key::Tag(name, value) => {
                            let st = if replaced { &self.stmts.addr_tag_drop } else { &self.stmts.by_tag_drop };
                            let name = char::from(*name).to_string();
                            self.exec(st, (at, name, value.as_ref(), bucket, shard, created, id)).await
                        }
                        Key::Author(pk) => {
                            self.exec(&self.stmts.by_author_drop, (at, pk.as_bytes().as_slice(), bucket, shard, created, id)).await
                        }
                    }
                });
            }
        }
        try_join_all(jobs).await?;
        Ok(())
    }

    async fn write_event(&self, r: &Rows<'_>, at: i64) -> Result<(), StoreError> {
        let e = r.event;
        let row = (
            e.id().as_bytes().as_slice(),
            e.pubkey().as_bytes().as_slice(),
            to_i64(e.created_at()),
            i32::from(e.kind()),
            e.json(),
            r.ttl,
            at,
        );
        self.exec(&self.stmts.event_put, row).await
    }

    /// What `latest` holds of an address.
    async fn current(&self, pk: &PubKey, kind: u16, d: &str) -> Result<Current, StoreError> {
        type Got = (Option<Vec<u8>>, Option<i64>, Option<HashMap<Vec<u8>, i64>>);
        let rows: Vec<Got> = self.rows(&self.stmts.latest_get, (pk.as_bytes().as_slice(), i32::from(kind), d)).await?;
        let Some((v, upto, seen)) = rows.into_iter().next() else { return Ok(Current::default()) };
        let version = v.as_deref().and_then(latest_json).map(Event::parse).transpose().map_err(other)?;
        let seen = seen
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(id, at)| <[u8; 32]>::try_from(id.as_slice()).ok().map(|b| (EventId(b), at)))
            .collect();
        Ok(Current { version, upto, seen })
    }

    /// Tombstones the address up to the write time `upto` (that version and
    /// every older one; a newer one stays), then removes every version
    /// `seen` holds up to that time: one put at the same moment, which
    /// `latest` did not name yet when the deletion looked, goes too.
    async fn kill(&self, pk: &PubKey, kind: u16, d: &str, upto: i64) -> Result<(), StoreError> {
        self.exec(&self.stmts.latest_kill, (upto, upto, pk.as_bytes().as_slice(), i32::from(kind), d)).await?;
        let after = self.current(pk, kind, d).await?;
        for (id, at) in after.seen.into_iter().filter(|(_, at)| *at <= upto) {
            if let Some((json, _)) = self.event_of(&id).await? {
                self.drop_version(&Event::parse(&json).map_err(other)?).await?;
            }
            self.unsee(pk, kind, d, &id, at).await?;
        }
        Ok(())
    }

    /// The text of a stored event and what is left of its TTL.
    async fn event_of(&self, id: &EventId) -> Result<Option<(String, Option<i32>)>, StoreError> {
        let rows: Vec<(Option<String>, Option<i32>)> = self.rows(&self.stmts.event_get, (id.as_bytes().as_slice(),)).await?;
        Ok(rows.into_iter().next().and_then(|(json, ttl)| json.map(|j| (j, ttl))))
    }

    /// The write time of the removal of a replaced version's rows: after
    /// its own (they are written at its stamp) and after any row written by
    /// a writer before schema 2 (at its clock, in the past). A copy of the
    /// version written again later stays removed.
    fn drop_time(e: &Event) -> i64 {
        now_us().max(write_time(e.created_at(), e.id()))
    }

    /// Removes a replaced (or losing) version of an address: its index rows
    /// and its row of `event`.
    async fn drop_version(&self, e: &Event) -> Result<(), StoreError> {
        let at = Self::drop_time(e);
        self.drop_index(e, at).await?;
        self.exec(&self.stmts.event_drop, (at, e.id().as_bytes().as_slice())).await
    }

    /// Takes a version out of `seen` (after its rows are removed).
    async fn unsee(&self, pk: &PubKey, kind: u16, d: &str, id: &EventId, at: i64) -> Result<(), StoreError> {
        let when = now_us().max(at);
        self.exec(&self.stmts.latest_unsee, (id.as_bytes().as_slice(), when, pk.as_bytes().as_slice(), i32::from(kind), d)).await
    }

    /// Removes an event found by its id: its index rows, then its row in
    /// `event` becomes a mark that lives as long as the event would have;
    /// all at the write time `at` (for a replaceable or addressable one, not
    /// before its own stamp, at which its rows are written).
    async fn remove(&self, e: &Event, ttl: Option<i32>, at: i64) -> Result<(), StoreError> {
        let at = if e.class().is_replaced() { at.max(write_time(e.created_at(), e.id())) } else { at };
        self.drop_index(e, at).await?;
        self.exec(&self.stmts.event_mark, (ttl.unwrap_or(0).max(0), at, e.id().as_bytes().as_slice())).await
    }

    /// A put: `look` whether a regular event is there first; its rows at the
    /// write time `at`.
    async fn put(&self, e: &Event, keep: Keep, look: bool, at: i64) -> Result<Put, StoreError> {
        let now = now_secs();
        let rows = self.rows_of(e, keep, now);
        let Some(addr) = e.address() else {
            if look {
                let id = e.id().as_bytes().as_slice();
                let seen: Vec<(Option<i32>, Option<bool>)> = self.rows(&self.stmts.event_seen, (id,)).await?;
                if let Some((_, deleted)) = seen.first() {
                    return Ok(if deleted.unwrap_or(false) { Put::Deleted } else { Put::Duplicate });
                }
            }
            self.write_index(&rows, at).await?;
            self.write_event(&rows, at).await?;
            return Ok(Put::Stored);
        };
        // `latest` alone answers: a version it names has all its rows (it is
        // written last), and a deleted one is under its `deleted_upto`.
        let stamp = write_time(e.created_at(), e.id());
        let (pk, kind, d) = (addr.pubkey, addr.kind, addr.d);
        let before = self.current(pk, kind, d).await?;
        let mine = before.seen.iter().any(|(id, _)| id == e.id());
        let deleted = before.upto.is_some_and(|t| stamp <= t);
        let old = before.version;
        let newer = old.as_ref().is_some_and(|o| o.id() != e.id() && !o.expired_at(now) && !replaces(e, o));
        if deleted || newer {
            if mine {
                // A put of this one died before it removed itself.
                self.drop_version(e).await?;
                self.unsee(pk, kind, d, e.id(), stamp).await?;
            }
            return Ok(if deleted { Put::Deleted } else { Put::Older });
        }
        if old.as_ref().is_some_and(|o| o.id() == e.id() && !o.expired_at(now)) {
            // Kept: a put of it that died midway may have left older ones.
            self.sweep(pk, kind, d, e, stamp, &before.seen).await?;
            return Ok(Put::Duplicate);
        }
        let old = old.filter(|o| o.id() != e.id() && !o.expired_at(now));
        // The rows of a version at its own stamp, so that a removal of them
        // wins whoever writes when (`drop_time`).
        self.write_index(&rows, stamp).await?;
        self.write_event(&rows, stamp).await?;
        // The version it replaces goes before it leaves `seen` with the
        // write of `latest`: whoever takes a version out of `seen` has
        // removed its rows (a writer that dies before does it all again).
        if let Some(o) = &old {
            self.drop_version(o).await?;
        }
        let v = latest_value(e.id(), e.json().as_bytes());
        let (id, pkb, k) = (e.id().as_bytes().as_slice(), pk.as_bytes().as_slice(), i32::from(kind));
        match &old {
            Some(o) => {
                let row = (rows.ttl, stamp, v, id, stamp, o.id().as_bytes().as_slice(), pkb, k, d);
                self.exec(&self.stmts.latest_put_over, row).await?
            }
            None => self.exec(&self.stmts.latest_put, (rows.ttl, stamp, v, id, stamp, pkb, k, d)).await?,
        }
        // Another version may have been put meanwhile, by another writer.
        let after = self.current(pk, kind, d).await?;
        let deleted = after.upto.is_some_and(|t| stamp <= t);
        let kept = after.version.as_ref().is_some_and(|v| v.id() == e.id());
        if deleted || !kept {
            // A newer one, or a deletion, came at the same moment: this one
            // is not kept, as if it had come after it.
            self.drop_version(e).await?;
            self.unsee(pk, kind, d, e.id(), stamp).await?;
            return Ok(if deleted { Put::Deleted } else { Put::Older });
        }
        // The newest: every older version put at the same moment goes.
        let others: Vec<(EventId, i64)> = after.seen.into_iter().filter(|(id, _)| old.as_ref().is_none_or(|o| o.id() != id)).collect();
        self.sweep(pk, kind, d, e, stamp, &others).await?;
        Ok(Put::Stored)
    }

    /// The version kept, `e` at `stamp`, removes every older one of `seen`:
    /// its rows, then its entry.
    async fn sweep(&self, pk: &PubKey, kind: u16, d: &str, e: &Event, stamp: i64, seen: &[(EventId, i64)]) -> Result<(), StoreError> {
        for (other, at) in seen.iter().filter(|(id, at)| id != e.id() && *at <= stamp) {
            if let Some((json, _)) = self.event_of(other).await? {
                self.drop_version(&Event::parse(&json).map_err(crate::cassandra::other)?).await?;
            }
            self.unsee(pk, kind, d, other, *at).await?;
        }
        Ok(())
    }

    /// The events `by` names by `e` that it may delete: stored, of its
    /// author, not deletions; with what is left of their TTL.
    async fn named(&self, by: &Event) -> Result<Vec<(Event, Option<i32>)>, StoreError> {
        if by.kind() != kind::DELETION {
            return Ok(Vec::new());
        }
        let mut ids: Vec<EventId> = by.values("e").filter_map(EventId::from_hex).collect();
        ids.sort_unstable();
        ids.dedup();
        let mut out = Vec::new();
        for id in ids {
            let rows: Vec<(Option<String>, Option<i32>)> =
                self.rows(&self.stmts.event_get, (id.as_bytes().as_slice(),)).await?;
            let Some((Some(json), ttl)) = rows.into_iter().next() else { continue };
            let target = Event::parse(&json).map_err(other)?;
            if target.pubkey() != by.pubkey() || target.kind() == kind::DELETION {
                continue;
            }
            out.push((target, ttl));
        }
        Ok(out)
    }

    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError> {
        let named = self.named(by).await?;
        let regular = named.into_iter().filter(|(t, _)| t.class() == Class::Regular);
        Ok(regular
            .map(|(t, ttl)| Doomed { id: *t.id(), keep: Keep { secs: ttl.and_then(|s| u64::try_from(s).ok()).filter(|s| *s > 0) } })
            .collect())
    }

    async fn delete(&self, by: &Event) -> Result<u32, StoreError> {
        if by.kind() != kind::DELETION {
            return Ok(0);
        }
        // Later than any copy of a target the queue took before now.
        let at = now_us().saturating_add(self.margin_us);
        let mut removed = 0;
        for (target, ttl) in self.named(by).await? {
            if let Some(a) = target.address() {
                // Its version in `latest`, and every older one: deleted.
                let cur = self.current(a.pubkey, a.kind, a.d).await?.version;
                if cur.is_some_and(|c| c.id() == target.id()) {
                    self.kill(a.pubkey, a.kind, a.d, write_time(target.created_at(), target.id())).await?;
                }
            }
            self.remove(&target, ttl, at).await?;
            removed += 1;
        }
        let mut seen = Vec::new();
        for v in by.values("a") {
            let Some((k, pk, d)) = a_tag(v) else { continue };
            if pk != *by.pubkey() || !Class::of(k).is_replaced() || seen.contains(&(k, d)) {
                continue;
            }
            seen.push((k, d));
            let cur = self.current(&pk, k, d).await?.version;
            if let Some(c) = cur.filter(|c| c.created_at() <= by.created_at()) {
                let rows: Vec<(Option<String>, Option<i32>)> =
                    self.rows(&self.stmts.event_get, (c.id().as_bytes().as_slice(),)).await?;
                let ttl = rows.into_iter().next().and_then(|r| r.1);
                self.remove(&c, ttl, at).await?;
                removed += 1;
            }
            self.kill(&pk, k, d, end_of_second(by.created_at())).await?;
        }
        Ok(removed)
    }

    /// The rows a filter gives, the newest first, checked.
    async fn walk(&self, filter: &Filter, cap: usize, now: u64, light: bool) -> Result<Vec<Row>, StoreError> {
        Ok(self.walk_page(filter, cap, now, light, None, &Cut::WHOLE).await?.0)
    }

    /// The walk; with `arrived`, of the rows written since then only (by
    /// their write time, without the text), whose bodies are then read by
    /// id and checked against the whole filter.
    async fn walk_since(&self, filter: &Filter, cap: usize, now: u64, light: bool, arrived: Option<i64>) -> Result<Vec<Row>, StoreError> {
        Ok(self.walk_page(filter, cap, now, light, arrived, &Cut::WHOLE).await?.0)
    }

    /// One page of the walk: after `cut.after`, at most `cap` rows and
    /// `cut.bytes` of their text (one row at least); whether more may
    /// follow. What the store holds meanwhile is about the page: the walks
    /// stop at its bytes, the point reads keep the newest that fit and have
    /// no more in flight than it holds of the largest event. `light` (the
    /// items of a sync) never stops at bytes, and fails at the rows of its
    /// budget rather than giving a part of the items.
    ///
    /// A page of a question (`cut.carry`, within a budget) leaves its walks
    /// in the budget ([`Carry`]); the next page asked after the last event
    /// it gave goes on from there.
    async fn walk_page(&self, filter: &Filter, cap: usize, now: u64, light: bool, arrived: Option<i64>, cut: &Cut) -> Result<(Vec<Row>, bool), StoreError> {
        let key = cut.carry.then(|| self.carry_key(filter, light, arrived));
        let narrowed;
        let filter = match cut.after {
            Some(a) => {
                let mut f = filter.clone();
                f.set_until(Some(f.until().map_or(a.created_at, |u| u.min(a.created_at))));
                narrowed = f;
                &narrowed
            }
            None => filter,
        };
        let plan = Plan::of(filter)?;
        let need = plan::need(filter, cap);
        let strict = light;
        let light = light && plan.light(filter);
        match &plan {
            Plan::Nothing => Ok((Vec::new(), false)),
            Plan::Ids(ids) => {
                let (rows, more) = self.by_ids_cut(ids, filter, now, cut, need).await?;
                Ok((newest_only(rows)?, more))
            }
            Plan::Tag { name, values, classes } => {
                let mut tables = Vec::new();
                if classes.regular {
                    tables.push(Table::ByTag);
                }
                if classes.replaced {
                    tables.push(Table::AddrTag);
                }
                let mut carry = self.carried(key, cut, || {
                    let keys = values.iter().map(|v| Key::Tag(*name, v.clone())).collect();
                    self.merge_of(keys, tables, filter, need, light, arrived)
                });
                let (rows, more) = self.pages(&mut carry, filter, need, now, light, strict, arrived, cut).await?;
                let given = newest_only(rows.clone())?;
                self.carry_on(key, carry, &given, more, &rows);
                Ok((given, more))
            }
            Plan::Authors { authors, classes } => {
                let mut parts = Vec::new();
                if classes.replaced {
                    parts.push(self.latest_cut(authors, filter, now, cut, need).await?);
                }
                let mut regular = None;
                if classes.regular {
                    let mut carry = self.carried(key, cut, || {
                        let keys = authors.iter().map(|a| Key::Author(*a)).collect();
                        self.merge_of(keys, vec![Table::ByAuthor], filter, need, light, arrived)
                    });
                    let (rows, more) = self.pages(&mut carry, filter, need, now, light, strict, arrived, cut).await?;
                    parts.push((rows.clone(), more));
                    regular = Some((carry, rows));
                }
                let (rows, more) = combine(parts, need, if light { usize::MAX } else { cut.bytes });
                let given = newest_only(rows)?;
                if let Some((carry, rows)) = regular {
                    // What `combine` left past its horizon comes again.
                    self.carry_on(key, carry, &given, more, &rows);
                }
                Ok((given, more))
            }
        }
    }

    /// The key of the walks of a filter in the budget of its question.
    fn carry_key(&self, filter: &Filter, light: bool, arrived: Option<i64>) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::hash::DefaultHasher::new();
        (filter, light, arrived, std::ptr::from_ref(self) as usize).hash(&mut h);
        h.finish()
    }

    /// The walks the page before left for this one (asked after the last
    /// event it gave), else new ones.
    fn carried(&self, key: Option<u64>, cut: &Cut, make: impl FnOnce() -> Merge) -> Carry {
        if let (Some(k), Some(after)) = (key, cut.after) {
            if let Some(c) = crate::budget::take_carry(k).and_then(|c| c.downcast::<Carry>().ok()) {
                if c.given == Some(after) {
                    return *c;
                }
            }
        }
        Carry { merge: make(), given: None, scanned: 0 }
    }

    /// The walks kept for the next page, when more may follow: the rows
    /// taken from them past the last one given (`given`) come first again.
    fn carry_on(&self, key: Option<u64>, mut carry: Carry, given: &[Row], more: bool, taken: &[Row]) {
        let (Some(k), Some(last), true) = (key, given.last(), more) else { return };
        let end = order_of(last);
        for r in taken.iter().rev().filter(|r| order_of(r) > end) {
            carry.merge.pending.push_front(r.clone());
        }
        carry.given = Some(crate::After { created_at: u64::try_from(last.created_at).unwrap_or(0), id: last.id });
        crate::budget::keep_carry(k, Box::new(carry), self.carries);
    }

    /// The merged walks of `keys`, each partition read `need` rows a page
    /// over every stream, about twice a page held at once.
    fn merge_of(&self, keys: Vec<Key>, tables: Vec<Table>, filter: &Filter, need: usize, light: bool, arrived: Option<i64>) -> Merge {
        let streams = (keys.len() * tables.len()).max(1);
        let floor = need.isqrt().max(1);
        // The rows held at once by the walks of many keys (2 000 authors) stay
        // about twice a page: a page of one row each past that.
        let held = 2 * need.max(self.page_size.max(1));
        let page = need.div_ceil(streams).max(floor).min(self.page_size.max(1)).min(held / streams).max(1);
        let range = Range {
            since: to_i64(filter.since().unwrap_or(0)),
            until: to_i64(filter.until().unwrap_or(u64::MAX)),
            page: i32::try_from(page).unwrap_or(i32::MAX),
            light: light || arrived.is_some(),
            arrived,
        };
        let walks = keys.into_iter().map(|k| Walk::new(k, tables.clone(), range)).collect();
        Merge::new(walks, self.point_reads)
    }

    /// The point reads of a page in flight at once: no more than the page
    /// holds of the largest event, `STORE_POINT_READS` at most.
    fn in_flight(&self, bytes: usize) -> usize {
        (bytes / self.max_event.max(1)).clamp(1, self.point_reads)
    }

    /// The point reads of `ids` for a page, in their order, paced by what
    /// the texts weigh ([`Paced`]).
    fn paced<'a>(&'a self, ids: impl IntoIterator<Item = EventId>, bytes: usize) -> Paced<'a> {
        let reads: Vec<_> = ids.into_iter().map(|id| async move { self.json_of(&id).await }.boxed()).collect();
        Paced { left: reads.into_iter(), flight: futures_util::stream::FuturesOrdered::new(), budget: bytes.max(1), held: 0, largest: 1, most: self.point_reads }
    }

    /// Whether a row read by its id is one of the page.
    fn takes(&self, r: &Row, filter: &Filter, now: u64, cut: &Cut) -> Result<bool, StoreError> {
        Ok(r.expires.is_none_or(|t| t > to_i64(now)) && cut.takes(r) && self.check(r, filter, false)?)
    }

    /// Whether a row is one the filter asks for.
    fn check(&self, r: &Row, filter: &Filter, light: bool) -> Result<bool, StoreError> {
        if light {
            let kind_ok = filter.kinds().is_none_or(|ks| u16::try_from(r.kind).is_ok_and(|k| ks.binary_search(&k).is_ok()));
            let author_ok = filter.authors().is_none_or(|a| a.binary_search(&r.pubkey).is_ok());
            let time_ok = filter.since().is_none_or(|s| r.created_at >= to_i64(s)) && filter.until().is_none_or(|u| r.created_at <= to_i64(u));
            return Ok(kind_ok && author_ok && time_ok);
        }
        let Some(json) = &r.json else { return Ok(false) };
        let e = Event::parse(json).map_err(other)?;
        Ok(filter.matches(&e))
    }

    /// The rows of a page from the walks: by write time, the rows come
    /// without the text, so their bodies are read and checked against the
    /// whole filter before they count, and the walks go on while fewer
    /// than `need` passed (a review: `need` rows were counted first and the
    /// whole filter applied after, so a channel whose newest arrivals were
    /// all of other sections gave an empty page that said more follows,
    /// which the callers took for the end).
    #[allow(clippy::too_many_arguments)]
    async fn pages(
        &self,
        carry: &mut Carry,
        filter: &Filter,
        need: usize,
        now: u64,
        light: bool,
        strict: bool,
        arrived: Option<i64>,
        cut: &Cut,
    ) -> Result<(Vec<Row>, bool), StoreError> {
        if arrived.is_none() {
            return self.merged(carry, filter, need, now, light, strict, false, cut).await;
        }
        let mut out = Vec::new();
        let mut bytes = 0usize;
        loop {
            let (rows, more) = self.merged(carry, filter, need - out.len(), now, true, strict, true, cut).await?;
            if let Some(rest) = self.bodies(rows, filter, now, cut, &mut out, &mut bytes).await? {
                for r in rest.into_iter().rev() {
                    carry.merge.pending.push_front(r);
                }
                return Ok((out, true));
            }
            if !more {
                return Ok((out, false));
            }
            if out.len() >= need {
                return Ok((out, true));
            }
        }
    }

    /// The walks merged, checked, up to `need` and the bytes of `cut`;
    /// whether more may follow. `bare`: rows without the text (by write
    /// time), checked by what they hold here, by the whole filter once
    /// their bodies are read.
    #[allow(clippy::too_many_arguments)]
    async fn merged(
        &self,
        carry: &mut Carry,
        filter: &Filter,
        need: usize,
        now: u64,
        light: bool,
        strict: bool,
        bare: bool,
        cut: &Cut,
    ) -> Result<(Vec<Row>, bool), StoreError> {
        let light = light || bare;
        if need == 0 {
            return Ok((Vec::new(), false));
        }
        let mut out = Vec::new();
        // The rows come newest first: the first of an address is its newest,
        // a later one a version left behind (newest_only), not counted.
        let mut addresses = HashSet::new();
        let mut bytes = 0usize;
        let counted = crate::budget::current().is_some();
        loop {
            if out.len() >= need {
                return Ok((out, true));
            }
            // Without a question around it (a tool), the bound of one walk.
            if !counted && carry.scanned >= self.max_scanned {
                vrelay_config::rare!(warn, "a walk of a filter stopped at STORE_MAX_ROWS_SCANNED rows, with what it found");
                return Ok((out, false));
            }
            let Some(mut r) = carry.merge.next(self).await? else { return Ok((out, false)) };
            carry.scanned += 1;
            let rows_left = crate::budget::row(r.json.as_ref().map_or(0, String::len))?;
            if !rows_left {
                if strict {
                    // A sync answered with a part of its items would
                    // reconcile wrong: it fails, and the app asks by a REQ.
                    return Err(StoreError::Unsupported("a sync of more rows than STORE_MAX_SYNC_ROWS_SCANNED".into()));
                }
                vrelay_config::rare!(warn, "a question stopped at STORE_MAX_ROWS_SCANNED rows, with what it found");
                return Ok((out, false));
            }
            if r.expires.is_some_and(|t| t <= to_i64(now)) || !cut.takes(&r) {
                continue;
            }
            if !light && r.json.is_none() {
                // A row written without the text (`STORE_INDEX_BODY_BYTES`):
                // the text by the id; a row of an event gone meanwhile is
                // passed over.
                match self.json_of(&r.id).await? {
                    Some(json) => r.json = Some(json),
                    None => continue,
                }
            }
            if self.check(&r, filter, light)? {
                if let Some(a) = address_of(&r)? {
                    if !addresses.insert(a) {
                        continue;
                    }
                }
                let len = r.json.as_ref().map_or(0, String::len);
                if !light && !out.is_empty() && bytes.saturating_add(len) > cut.bytes {
                    // The first of the next page.
                    carry.merge.pending.push_front(r);
                    return Ok((out, true));
                }
                bytes += len;
                out.push(r);
            }
        }
    }

    /// The bodies of rows of a walk by write time, read by id in their
    /// order (the newest first) into `out` up to the bytes of `cut` (`bytes`
    /// held already), those the whole filter takes. The rows not taken
    /// when the bytes were full, in their order: `Some`.
    async fn bodies(&self, rows: Vec<Row>, filter: &Filter, now: u64, cut: &Cut, out: &mut Vec<Row>, bytes: &mut usize) -> Result<Option<Vec<Row>>, StoreError> {
        let mut reads = self.paced(rows.iter().map(|r| r.id), cut.bytes.saturating_sub(*bytes));
        let mut at = 0usize;
        while let Some(json) = reads.next().await {
            let this = at;
            at += 1;
            let Some(json) = json? else { continue };
            reads.weighed(json.len());
            let r = row_of(json)?;
            if !self.takes(&r, filter, now, cut)? {
                continue;
            }
            let len = r.json.as_ref().map_or(0, String::len);
            if !out.is_empty() && bytes.saturating_add(len) > cut.bytes {
                return Ok(Some(rows[this..].to_vec()));
            }
            *bytes += len;
            reads.held(len);
            out.push(r);
        }
        Ok(None)
    }

    /// The text of a stored event by its id.
    async fn json_of(&self, id: &EventId) -> Result<Option<String>, StoreError> {
        let rows: Vec<(Option<String>,)> = self.rows(&self.stmts.event_json, (id.as_bytes().as_slice(),)).await?;
        Ok(rows.into_iter().next().and_then(|r| r.0))
    }

    /// Point reads of `event` for a page, read in any order, the newest
    /// that fit kept ([`Top`]).
    async fn by_ids_cut(&self, ids: &[EventId], filter: &Filter, now: u64, cut: &Cut, need: usize) -> Result<(Vec<Row>, bool), StoreError> {
        let mut top = Top::new(cut.bytes, need);
        let mut reads = self.paced(ids.iter().copied(), cut.bytes);
        while let Some(json) = reads.next().await {
            let Some(json) = json? else { continue };
            reads.weighed(json.len());
            let more = crate::budget::row(json.len())?;
            let len = json.len();
            let r = row_of(json)?;
            if self.takes(&r, filter, now, cut)? {
                // What the page keeps is at most its bytes (Top): counted so.
                reads.held(len);
                top.push(r);
            }
            if !more {
                break;
            }
        }
        Ok(top.done())
    }

    /// The versions `latest` keeps for the authors and the replaced kinds of
    /// the filter, a partition per author, for a page: the newest that fit
    /// kept ([`Top`]).
    async fn latest_cut(&self, authors: &[PubKey], filter: &Filter, now: u64, cut: &Cut, need: usize) -> Result<(Vec<Row>, bool), StoreError> {
        let kinds: Option<Vec<i32>> =
            filter.kinds().map(|ks| ks.iter().filter(|k| Class::of(**k).is_replaced()).map(|k| i32::from(*k)).collect());
        let ds: Option<Vec<&str>> = filter.tag(b'd').map(|v| v.iter().map(|s| s.as_ref()).collect());
        let reads = authors.iter().map(|a| {
            let (kinds, ds) = (kinds.clone(), ds.clone());
            async move {
                let pk = a.as_bytes().as_slice();
                let rows: Vec<(Option<Vec<u8>>,)> = match (kinds, ds) {
                    (None, _) => self.rows(&self.stmts.latest_all, (pk,)).await?,
                    (Some(k), None) => self.rows(&self.stmts.latest_kinds, (pk, k)).await?,
                    (Some(k), Some(d)) => self.rows(&self.stmts.latest_kinds_d, (pk, k, d)).await?,
                };
                Ok::<_, StoreError>(rows)
            }
        });
        let reads: Vec<_> = reads.collect();
        let mut top = Top::new(cut.bytes, need);
        let mut reads = futures_util::stream::iter(reads).buffered(self.in_flight(cut.bytes));
        while let Some(rows) = reads.next().await {
            for (v,) in rows? {
                let Some(json) = v.as_deref().and_then(latest_json) else { continue };
                let more = crate::budget::row(json.len())?;
                let r = row_of(json.to_string())?;
                if self.takes(&r, filter, now, cut)? {
                    top.push(r);
                }
                if !more {
                    return Ok(top.done());
                }
            }
        }
        Ok(top.done())
    }

    /// A page of the whole `event` table, in the order of its tokens; the
    /// cursor is the paging state of Cassandra. A deleted event's mark has
    /// no text and is passed over; a replaced version has no row.
    async fn scan(&self, cursor: Option<Vec<u8>>, page: usize) -> Result<Scan, StoreError> {
        let mut st = self.stmts.event_scan.clone();
        st.set_page_size(i32::try_from(page.max(1)).unwrap_or(i32::MAX));
        let state = cursor.map_or_else(PagingState::start, PagingState::new_from_raw_bytes);
        self.count();
        let (res, more) = self.session.execute_single_page(&st, (), state).await.map_err(fail)?;
        let rows = res.into_rows_result().map_err(fail)?;
        let mut events = Vec::new();
        for row in rows.rows::<(Option<String>,)>().map_err(fail)? {
            if let (Some(json),) = row.map_err(|e| other(e.to_string()))? {
                events.push(Event::parse(&json).map_err(other)?);
            }
        }
        let next = match more {
            PagingStateResponse::HasMorePages { state } => state.as_bytes_slice().map(|b| b.to_vec()),
            PagingStateResponse::NoMorePages => None,
        };
        Ok(Scan { events, next })
    }
}

/// The shard of a row among `shards`: by the last bits of the id (the first
/// ones make the write time of `latest`).
fn shard_of(id: &EventId, shards: i32) -> i32 {
    let b = id.as_bytes();
    let n = b.len();
    let h = u32::from_be_bytes([b[n - 4], b[n - 3], b[n - 2], b[n - 1]]);
    i32::try_from(h % u32::try_from(shards.max(1)).unwrap_or(1)).unwrap_or(0)
}

fn row_of(json: String) -> Result<Row, StoreError> {
    let e = Event::parse(&json).map_err(other)?;
    Ok(Row {
        created_at: to_i64(e.created_at()),
        id: *e.id(),
        kind: i32::from(e.kind()),
        pubkey: *e.pubkey(),
        expires: e.expiration().map(to_i64),
        json: Some(json),
        written: None,
    })
}

/// The replicated versions of one address in a stored answer: a version
/// left behind when two regions put two versions at once (spec/cluster.md
/// 1.5) stays in `addr_tag` (and `event`) until the next version of that
/// address is put. Of rows sorted newest first (`created_at` descending,
/// then the id: NIP-01's order of replacement) the first of each `(pubkey,
/// kind, d)` is kept. A row without its text is kept as it is (a row of
/// `addr_tag` comes with it, walk.rs; one read by its write time gets it
/// before this, `bodies`).
fn newest_only(rows: Vec<Row>) -> Result<Vec<Row>, StoreError> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        if let Some(a) = address_of(&r)? {
            if !seen.insert(a) {
                continue;
            }
        }
        out.push(r);
    }
    Ok(out)
}

/// Where a page starts and the bytes it may hold (`Store::page`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cut {
    pub after: Option<crate::After>,
    pub bytes: usize,
    /// A page of a question: its walks are kept for the next page.
    pub carry: bool,
}

/// The walks of a filter left by one page of a question for the next
/// (walk.rs, [`Merge`]), in its budget: the next page asked after the
/// event `given` goes on from them, any other starts anew.
pub(crate) struct Carry {
    merge: Merge,
    given: Option<crate::After>,
    /// Rows read, against `STORE_MAX_ROWS_SCANNED` without a budget.
    scanned: usize,
}

impl Cut {
    /// A whole answer, as before pages.
    const WHOLE: Cut = Cut { after: None, bytes: usize::MAX, carry: false };

    /// Whether a row comes after the cursor.
    fn takes(&self, r: &Row) -> bool {
        self.after.is_none_or(|a| a.before(u64::try_from(r.created_at).unwrap_or(0), &r.id))
    }
}

/// The order of the answers as a key: the smaller first.
type Order = (std::cmp::Reverse<i64>, EventId);

fn order_of(r: &Row) -> Order {
    (std::cmp::Reverse(r.created_at), r.id)
}

/// The point reads of a page, in their order, as many in flight as the
/// bytes the page has left hold at the size of the largest text read so far
/// (from `STORE_POINT_READS`, before any came), never more than that: what
/// is in flight is bounded by `STORE_POINT_READS` of the largest event, as
/// a page always was, and a page of large events slows down to one read at
/// a time, while a page of the usual small ones is not read a few at a
/// time. A load test: with `bytes / LIMITS_MAX_EVENT_BYTES` (8 for a page
/// of 1 MiB) a page of the other datacenter was 38 round trips across the
/// ocean one after another, and every catch-up of a cut timed out.
struct Paced<'a> {
    left: std::vec::IntoIter<BoxFuture<'a, Result<Option<String>, StoreError>>>,
    flight: futures_util::stream::FuturesOrdered<BoxFuture<'a, Result<Option<String>, StoreError>>>,
    budget: usize,
    held: usize,
    largest: usize,
    most: usize,
}

impl Paced<'_> {
    /// The next text in the order asked; `None` when every read is done.
    async fn next(&mut self) -> Option<Result<Option<String>, StoreError>> {
        let room = self.budget.saturating_sub(self.held);
        let n = (room / self.largest.max(1)).clamp(1, self.most.max(1));
        while self.flight.len() < n {
            match self.left.next() {
                Some(f) => self.flight.push_back(f),
                None => break,
            }
        }
        self.flight.next().await
    }

    /// A text of this size came.
    fn weighed(&mut self, bytes: usize) {
        self.largest = self.largest.max(bytes);
    }

    /// The page keeps this much more.
    fn held(&mut self, bytes: usize) {
        self.held = self.held.saturating_add(bytes);
    }
}

/// The rows of point reads that come in any order, the newest kept within
/// `bytes` of text (one at least) and `need`: a row pushed out sets the
/// horizon, and nothing older is kept after it, so the rows kept are the
/// first of the answer and the next page starts after the last of them.
struct Top {
    rows: std::collections::BTreeMap<Order, Row>,
    held: usize,
    bytes: usize,
    need: usize,
    horizon: Option<Order>,
}

impl Top {
    fn new(bytes: usize, need: usize) -> Top {
        Top { rows: std::collections::BTreeMap::new(), held: 0, bytes, need: need.max(1), horizon: None }
    }

    fn push(&mut self, r: Row) {
        let k = order_of(&r);
        if self.horizon.is_some_and(|h| k >= h) || self.rows.contains_key(&k) {
            return;
        }
        self.held += r.json.as_ref().map_or(0, String::len);
        self.rows.insert(k, r);
        while self.rows.len() > self.need || (self.held > self.bytes && self.rows.len() > 1) {
            let Some((k, r)) = self.rows.pop_last() else { break };
            self.held -= r.json.as_ref().map_or(0, String::len);
            self.horizon = Some(k);
        }
    }

    /// The rows kept, in order, and whether one was pushed out.
    fn done(self) -> (Vec<Row>, bool) {
        (self.rows.into_values().collect(), self.horizon.is_some())
    }
}

/// The pages of several reads of one filter (`latest` and `by_author`)
/// made one: only as far as the one cut soonest reaches (past it a read
/// that was cut may have more), within `need` and `bytes`.
fn combine(parts: Vec<(Vec<Row>, bool)>, need: usize, bytes: usize) -> (Vec<Row>, bool) {
    let horizon = parts.iter().filter(|(rows, more)| *more && !rows.is_empty()).filter_map(|(rows, _)| rows.last().map(order_of)).min();
    let mut more = parts.iter().any(|(_, m)| *m);
    let mut all: Vec<Row> = parts.into_iter().flat_map(|(rows, _)| rows).collect();
    all.sort_by_key(order_of);
    all.dedup_by(|a, b| a.id == b.id);
    let mut out = Vec::new();
    let mut held = 0usize;
    for r in all {
        if horizon.is_some_and(|h| order_of(&r) > h) {
            more = true;
            break;
        }
        let len = r.json.as_ref().map_or(0, String::len);
        if out.len() >= need.max(1) || (!out.is_empty() && held.saturating_add(len) > bytes) {
            more = true;
            break;
        }
        held += len;
        out.push(r);
    }
    (out, more)
}

/// The address of a row of a replaceable or addressable kind, from its text.
fn address_of(r: &Row) -> Result<Option<(PubKey, u16, String)>, StoreError> {
    let Ok(kind) = u16::try_from(r.kind) else { return Ok(None) };
    let Some(json) = r.json.as_deref().filter(|_| Class::of(kind).is_replaced()) else { return Ok(None) };
    let e = Event::parse(json).map_err(other)?;
    Ok(e.address().map(|a| (*a.pubkey, a.kind, a.d.to_string())))
}

/// The datacenters the nodes of the cluster report (those a host filter
/// leaves out too), sorted.
fn reported_dcs(session: &Session) -> Vec<String> {
    let state = session.get_cluster_state();
    let mut names: Vec<String> = state.get_nodes_info().iter().filter_map(|n| n.datacenter.clone()).collect();
    names.sort();
    names.dedup();
    names
}

/// The nodes are asked in `dc` only: a name no node reports would leave
/// every request without a node ("empty plan"), late and quietly. Told at
/// the start, with the names the cluster does report; `what` names the
/// setting.
fn dc_known(session: &Session, dc: &str, what: &str) -> Result<(), StoreError> {
    dc_among(dc, what, &reported_dcs(session))
}

/// Whether `session` holds a connection to a node of `dc`.
fn connected_in(session: &Session, dc: &str) -> bool {
    session.get_cluster_state().get_nodes_info().iter().any(|n| n.datacenter.as_deref() == Some(dc) && n.is_connected())
}

fn dc_among(dc: &str, what: &str, names: &[String]) -> Result<(), StoreError> {
    if names.is_empty() || names.iter().any(|n| n == dc) {
        return Ok(());
    }
    Err(StoreError::Settings(format!("{what}: no node of the cluster is in it; the datacenters of the cluster: {}", names.join(", "))))
}

/// The store on Cassandra.
pub struct CassandraStore {
    inner: Inner,
    /// What a reader of another datacenter is opened with.
    cfg: Config,
    options: Options,
    /// The readers of the other datacenters (spec/cluster.md 2.6), each its
    /// own session, opened by the first question to it and kept.
    remote: tokio::sync::Mutex<HashMap<String, Arc<Inner>>>,
    /// The statements of the statistics (stats.rs), prepared by their
    /// first use.
    stats: tokio::sync::OnceCell<stats::StatsStmts>,
}

impl CassandraStore {
    async fn stats(&self) -> Result<&stats::StatsStmts, StoreError> {
        self.stats.get_or_try_init(|| stats::StatsStmts::prepare(&self.inner.session, &self.cfg)).await
    }

    async fn session(cfg: &Config, keyspace_known: bool) -> Result<Session, StoreError> {
        let s = &cfg.store;
        Self::session_in(cfg, &s.local_dc, &[], keyspace_known, s.request_timeout_ms, &format!("VRELAY_STORE_LOCAL_DC={}", s.local_dc)).await
    }

    /// A session whose every connection and request is in `dc`: the host
    /// filter opens no pool to a node of another datacenter (the driver
    /// still knows them, and their datacenters), the load balancing never
    /// leaves `dc`. The default session is of this datacenter; a reader of
    /// another one is the same in its datacenter. One session a
    /// datacenter, as a filter of hosts is the session's, not a profile's.
    /// `first`: contact points tried before `STORE_NODES` (the nodes of
    /// `dc` itself, for a reader of another datacenter: its control
    /// connection is then on a node its filter keeps).
    async fn session_in(cfg: &Config, dc: &str, first: &[String], keyspace_known: bool, request_timeout: std::time::Duration, what: &str) -> Result<Session, StoreError> {
        let s = &cfg.store;
        // A request goes to a replica of its partition in this datacenter
        // (token-aware, the replicas shuffled), never to another one; the
        // driver's default retries (another node on an overloaded or broken
        // one, for idempotent statements: all of ours). A node slow to answer
        // (a pause of its collector) is outrun by a second request to the
        // next of the plan after `STORE_SPECULATIVE_MS`.
        let lb = DefaultPolicy::builder().prefer_datacenter(dc.to_string()).token_aware(true).permit_dc_failover(false).build();
        let speculative = (!s.speculative_ms.is_zero()).then(|| {
            Arc::new(SimpleSpeculativeExecutionPolicy { max_retry_count: s.speculative_max, retry_interval: s.speculative_ms })
                as Arc<dyn scylla::policies::speculative_execution::SpeculativeExecutionPolicy>
        });
        let profile = ExecutionProfile::builder()
            .consistency(consistency(s.read_consistency))
            .request_timeout(Some(request_timeout))
            .load_balancing_policy(lb)
            .speculative_execution_policy(speculative)
            .build();
        let pool = NonZeroUsize::new(s.pool_per_node).unwrap_or(NonZeroUsize::MIN);
        let mut b = SessionBuilder::new()
            .known_nodes(first.iter().cloned().chain(s.nodes.iter().map(|n| n.to_string())))
            .connection_timeout(s.connect_timeout_ms)
            .pool_size(PoolSize::PerHost(pool))
            .host_filter(Arc::new(DcHostFilter::new(dc.to_string())))
            .default_execution_profile_handle(profile.into_handle());
        if !s.username.is_empty() {
            let password = s.password.as_ref().map(|p| p.expose().to_string()).unwrap_or_default();
            b = b.user(s.username.clone(), password);
        }
        if keyspace_known {
            b = b.keyspaces_to_fetch([s.keyspace.clone()]);
        }
        let session = b.build().await.map_err(fail)?;
        dc_known(&session, dc, what)?;
        Ok(session)
    }

    /// Makes the keyspace and the tables when they are not there, and
    /// records the version of the schema. Run once before the store opens
    /// (`vrelay migrate`); running it again changes nothing. A keyspace
    /// there already is compared with `STORE_REPLICATION` and never
    /// altered: without a copy in this datacenter it refuses, with another
    /// difference it warns and prints the `ALTER KEYSPACE` and what it
    /// needs after (schema.rs).
    pub async fn migrate(cfg: &Config) -> Result<(), StoreError> {
        let session = Self::session(cfg, false).await?;
        schema::run(&session, cfg, &reported_dcs(&session)).await
    }

    /// Opens the store on tables made already by [`CassandraStore::migrate`];
    /// a keyspace without a copy in this datacenter is refused
    /// ([`StoreError::Settings`]), one that differs from the settings is
    /// warned of.
    pub async fn open(cfg: &Config, options: Options) -> Result<CassandraStore, StoreError> {
        let session = Self::session(cfg, true).await?;
        schema::check(&session, cfg).await?;
        schema::check_layout(&session, cfg).await?;
        let stmts = Stmts::prepare(&session, cfg, consistency(cfg.store.read_consistency)).await?;
        Ok(CassandraStore {
            inner: Inner::new(session, stmts, cfg, options),
            cfg: cfg.clone(),
            options,
            remote: tokio::sync::Mutex::default(),
            stats: tokio::sync::OnceCell::new(),
        })
    }

    /// The reader of datacenter `dc`, another than this one: its session
    /// and statements, made by its first question (a failure is told and
    /// tried again by the next). Its reads are `LOCAL_QUORUM` coordinated
    /// there (spec/cluster.md 1.2): they see every event that datacenter
    /// confirmed, whether or not its copy has reached this one.
    async fn remote(&self, dc: &str) -> Result<Arc<Inner>, StoreError> {
        let s = &self.cfg.store;
        if !s.datacenters().iter().any(|(d, n)| d == dc && *n > 0) {
            let named: Vec<String> = s.datacenters().into_iter().map(|(d, _)| d).collect();
            return Err(StoreError::Settings(format!(
                "the datacenter {dc}: not one the keyspace keeps copies in (VRELAY_STORE_REPLICATION: {})",
                named.join(", ")
            )));
        }
        let mut readers = self.remote.lock().await;
        if let Some(r) = readers.get(dc) {
            return Ok(r.clone());
        }
        // Its own nodes first, as this session knows them: the control
        // connection goes there at once, not to a node of this datacenter
        // that the filter then refuses (which left the reader without
        // a usable node for seconds after a cut, "disabled by a host
        // filter", seen in a load test).
        let first: Vec<String> = self
            .inner
            .session
            .get_cluster_state()
            .get_nodes_info()
            .iter()
            .filter(|n| n.datacenter.as_deref() == Some(dc))
            .map(|n| std::net::SocketAddr::new(n.address.ip(), n.address.port()).to_string())
            .collect();
        let session = Self::session_in(&self.cfg, dc, &first, true, self.cfg.region.read_timeout_ms, &format!("the datacenter {dc}")).await?;
        let stmts = Stmts::prepare(&session, &self.cfg, Consistency::LocalQuorum).await?;
        let reader = Arc::new(Inner::new(session, stmts, &self.cfg, self.options));
        readers.insert(dc.to_string(), reader.clone());
        Ok(reader)
    }

    /// A read of the reader `r` of `dc` failed: when its session holds no
    /// connection to a node of `dc` any more (the link was cut, the node
    /// restarted), it is let go and the next question opens a new one,
    /// which connects at once when the link is back; the driver's own
    /// reconnection of a session made during a cut kept failing after it.
    async fn read_failed(&self, dc: &str, r: &Arc<Inner>) {
        if connected_in(&r.session, dc) {
            return;
        }
        let mut readers = self.remote.lock().await;
        if readers.get(dc).is_some_and(|now| Arc::ptr_eq(now, r)) {
            readers.remove(dc);
            tracing::info!(datacenter = dc, "the reader of another datacenter has no connection there: made anew by the next question");
        }
    }

    /// A read in `dc` by its reader.
    async fn walk_in(&self, dc: &str, filter: &Filter, cap: usize, now: u64, since_us: Option<i64>) -> Result<Vec<Event>, StoreError> {
        let r = self.remote(dc).await?;
        let rows = match r.walk_since(filter, cap, now, false, since_us).await {
            Ok(rows) => rows,
            Err(e) => {
                self.read_failed(dc, &r).await;
                return Err(e);
            }
        };
        rows.into_iter().filter_map(|r| r.json).map(|j| Event::parse(&j).map_err(other)).collect()
    }

    /// One page of a walk, here or in another datacenter.
    async fn page_of(&self, filter: &Filter, now: u64, ask: &crate::PageAsk) -> Result<crate::Page, StoreError> {
        let mut f = filter.clone();
        f.set_limit(None);
        let cut = Cut { after: ask.after, bytes: ask.bytes.max(1), carry: true };
        let (rows, more) = match ask.dc.as_deref().filter(|dc| *dc != self.cfg.store.local_dc) {
            None => self.inner.walk_page(&f, ask.rows.max(1), now, false, ask.arrived_us, &cut).await?,
            Some(dc) => {
                let r = self.remote(dc).await?;
                match r.walk_page(&f, ask.rows.max(1), now, false, ask.arrived_us, &cut).await {
                    Ok(page) => page,
                    Err(e) => {
                        self.read_failed(dc, &r).await;
                        return Err(e);
                    }
                }
            }
        };
        let events = rows.into_iter().filter_map(|r| r.json).map(|j| Event::parse(&j).map_err(other)).collect::<Result<Vec<_>, _>>()?;
        Ok(crate::Page { events, more })
    }

    /// The statements sent so far (for the measurements).
    pub fn statements(&self) -> u64 {
        self.inner.statements.load(Ordering::Relaxed)
    }

    /// The pools of connections the store holds (for the tests and the
    /// measurements): of each session, the datacenter it serves and the
    /// datacenter of each node it may connect to, sorted. The host filter
    /// keeps it to one datacenter a session.
    pub async fn pools(&self) -> Vec<(String, String)> {
        let of = |dc: &str, session: &Session| {
            let state = session.get_cluster_state();
            let nodes: Vec<(String, String)> =
                state.get_nodes_info().iter().filter(|n| n.is_enabled()).map(|n| (dc.to_string(), n.datacenter.clone().unwrap_or_default())).collect();
            nodes
        };
        let mut out = of(&self.cfg.store.local_dc, &self.inner.session);
        for (dc, r) in self.remote.lock().await.iter() {
            out.extend(of(dc, &r.session));
        }
        out.sort();
        out
    }

    /// The CQL of the keyspace and the tables, for the operator to read.
    pub fn schema(cfg: &Config) -> Vec<String> {
        schema::statements(cfg)
    }
}

#[async_trait]
impl Store for CassandraStore {
    async fn put(&self, event: &Event, keep: Keep) -> Result<Put, StoreError> {
        if event.class() == Class::Ephemeral {
            return Err(other("an ephemeral event is never stored"));
        }
        self.inner.put(event, keep, true, now_us()).await
    }

    async fn put_queued(&self, event: &Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        if event.class() == Class::Ephemeral {
            return Err(other("an ephemeral event is never stored"));
        }
        self.inner.put(event, keep, !q.first, q.at_us).await
    }

    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError> {
        self.inner.deletes(by).await
    }

    async fn delete(&self, by: &Event) -> Result<u32, StoreError> {
        self.inner.delete(by).await
    }

    async fn query(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        let rows = self.inner.walk(filter, cap, now, false).await?;
        rows.into_iter().filter_map(|r| r.json).map(|j| Event::parse(&j).map_err(other)).collect()
    }

    async fn query_arrived(&self, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        let rows = self.inner.walk_since(filter, cap, now, false, Some(since_us)).await?;
        rows.into_iter().filter_map(|r| r.json).map(|j| Event::parse(&j).map_err(other)).collect()
    }

    async fn query_in(&self, dc: &str, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        if dc == self.cfg.store.local_dc {
            return self.query(filter, cap, now).await;
        }
        self.walk_in(dc, filter, cap, now, None).await
    }

    async fn query_arrived_in(&self, dc: &str, filter: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<Event>, StoreError> {
        if dc == self.cfg.store.local_dc {
            return self.query_arrived(filter, cap, now, since_us).await;
        }
        self.walk_in(dc, filter, cap, now, Some(since_us)).await
    }

    async fn page(&self, filter: &Filter, now: u64, ask: &crate::PageAsk) -> Result<crate::Page, StoreError> {
        self.page_of(filter, now, ask).await
    }

    async fn items(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        let rows = self.inner.walk(filter, cap, now, true).await?;
        Ok(rows.into_iter().map(|r| (u64::try_from(r.created_at).unwrap_or(0), r.id)).collect())
    }

    async fn scan(&self, cursor: Option<Vec<u8>>, page: usize) -> Result<Scan, StoreError> {
        self.inner.scan(cursor, page).await
    }

    async fn ready(&self) -> Result<(), StoreError> {
        let rows: Vec<(Option<i32>,)> = self.inner.rows(&self.inner.stmts.meta_get, ("schema",)).await?;
        match rows.first().and_then(|r| r.0) {
            Some(SCHEMA_VERSION) => Ok(()),
            Some(v) => Err(other(format!("the tables are of schema {v}, this program reads {SCHEMA_VERSION}"))),
            None => Err(other("the tables of vrelay are not there: migrate first")),
        }
    }

    async fn stats_day_put(&self, node: &str, epoch: u64, day: u64, sketch: &[u8], ttl_secs: u64) -> Result<(), StoreError> {
        let st = self.stats().await?;
        self.inner.count();
        let now_ms = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis())).unwrap_or(i64::MAX);
        stats::day_put(&self.inner.session, st, node, epoch, day, sketch, ttl_secs, now_ms).await
    }

    async fn stats_days(&self, node: &str, epoch: u64, from: u64, to: u64) -> Result<Vec<DayRow>, StoreError> {
        let st = self.stats().await?;
        self.inner.count();
        stats::days(&self.inner.session, st, node, epoch, from, to).await
    }

    async fn last_seen_put(&self, pubkey: &[u8; 32], seen_at: u64, ttl_secs: u64) -> Result<(), StoreError> {
        let st = self.stats().await?;
        self.inner.count();
        stats::seen_put(&self.inner.session, st, pubkey, seen_at, ttl_secs).await
    }

    async fn last_seen(&self, keys: &[[u8; 32]]) -> Result<Vec<([u8; 32], u64)>, StoreError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let st = self.stats().await?;
        self.inner.count();
        stats::seen_get(&self.inner.session, st, keys).await
    }

    async fn last_seen_forget(&self, keys: &[[u8; 32]]) -> Result<(), StoreError> {
        if keys.is_empty() {
            return Ok(());
        }
        let st = self.stats().await?;
        self.inner.count();
        stats::seen_forget(&self.inner.session, st, keys, now_us()).await
    }

    async fn cluster_name(&self) -> Result<Option<String>, StoreError> {
        stats::cluster_name(&self.inner.session).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tags_read_as_nip09_writes_them() {
        let k = "ab".repeat(32);
        let text = format!("30078:{k}:relations:x");
        let (kind, pk, d) = a_tag(&text).unwrap();
        assert_eq!((kind, pk.to_hex(), d), (30078, k.clone(), "relations:x"));
        assert_eq!(a_tag(&format!("0:{k}")).unwrap().2, "");
        assert!(a_tag("x:y").is_none());
    }

    /// A review: rows that do not read (a drifted schema) were "the store is
    /// not reached", tried for ever. They are a fault of the program.
    #[test]
    fn rows_that_do_not_read_are_no_outage() {
        let shape = scylla::errors::MaybeFirstRowError::TypeCheckFailed(scylla::errors::TypeCheckError::new(std::io::Error::other("a text where an int was")));
        assert!(matches!(fail(shape), StoreError::Other(_)));
        assert!(matches!(fail(Failure::Text("no connection".into())), StoreError::Unavailable(_)));
    }

    #[test]
    fn a_datacenter_no_node_is_in_is_told_with_those_there() {
        let names = vec!["dc1".to_string(), "dc2".to_string()];
        assert!(dc_among("dc1", "VRELAY_STORE_LOCAL_DC=dc1", &names).is_ok());
        let e = dc_among("datacenter1", "VRELAY_STORE_LOCAL_DC=datacenter1", &names).unwrap_err().to_string();
        assert!(e.contains("VRELAY_STORE_LOCAL_DC=datacenter1") && e.contains("dc1, dc2"), "{e}");
        assert!(matches!(dc_among("x", "the datacenter x", &names), Err(StoreError::Settings(_))));
        assert!(dc_among("dc1", "", &[]).is_ok(), "nothing known yet: the driver tells");
    }

    fn row(created_at: i64, id: u8, kind: u16, pk: u8, d: &str) -> Row {
        let e = format!(
            r#"{{"id":"{}","pubkey":"{}","created_at":{created_at},"kind":{kind},"tags":[["d","{d}"]],"content":"","sig":"{}"}}"#,
            format!("{id:02x}").repeat(32),
            format!("{pk:02x}").repeat(32),
            "00".repeat(64)
        );
        Row {
            created_at,
            id: EventId([id; 32]),
            kind: i32::from(kind),
            pubkey: PubKey([pk; 32]),
            expires: None,
            json: Some(e),
            written: None,
        }
    }

    #[test]
    fn of_an_address_the_newest_alone() {
        // Newest first, as a walk gives them: two versions of `a` (one left
        // behind by the other region), one of `b`, regular events apart.
        let rows = vec![row(20, 2, 30078, 1, "a"), row(20, 3, 1, 1, ""), row(15, 4, 30078, 1, "b"), row(10, 1, 30078, 1, "a"), row(5, 5, 1, 1, "")];
        let ids: Vec<u8> = newest_only(rows).unwrap().iter().map(|r| r.id.0[0]).collect();
        assert_eq!(ids, [2, 3, 4, 5]);
        // The same time: the lower id is the newer (NIP-01), first in the order.
        let rows = vec![row(20, 1, 30078, 1, "a"), row(20, 2, 30078, 1, "a"), row(20, 3, 30078, 2, "a"), row(9, 6, 0, 1, ""), row(8, 7, 0, 1, "")];
        let ids: Vec<u8> = newest_only(rows).unwrap().iter().map(|r| r.id.0[0]).collect();
        assert_eq!(ids, [1, 3, 6], "another author is another address; kind 0 is replaceable");
    }

    #[test]
    fn shards_spread_by_the_end_of_the_id() {
        let mut id = EventId([0; 32]);
        id.0[31] = 5;
        assert_eq!(shard_of(&id, 1), 0);
        assert_eq!(shard_of(&id, 4), 1);
    }
}
