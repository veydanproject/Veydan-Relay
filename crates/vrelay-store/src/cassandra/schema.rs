// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The keyspace and its tables (spec/design.md, 2), made idempotently.
//!
//! The keyspace: `NetworkTopologyStrategy` with the copies of every
//! datacenter of `STORE_REPLICATION` (spec/cluster.md 1.1). A datacenter no
//! node reports yet is left out of a new keyspace, as Cassandra refuses it,
//! and named in a warning with the `ALTER` for later. A keyspace that is
//! there is compared and never altered: a factor changed wants a rebuild,
//! a repair or a cleanup on the nodes (1.8), so the warning prints the
//! `ALTER KEYSPACE` and those steps; without a copy in this datacenter the
//! start is refused.
//!
//! What changed from the table of design.md, and why:
//!
//! - `by_tag` and `by_author` have a `shard` in the partition key: a key
//!   that grows past a number of rows in one bucket (a channel of a million
//!   readers who comment) is spread over more partitions, recorded in the
//!   bucket's mark; a reader reads every shard of a bucket and merges them.
//!   Every key starts with one shard, so a mailbox is one partition a
//!   bucket as before.
//! - The index rows of replaceable and addressable events live in a table
//!   of their own, `addr_tag`: they are deleted each time a newer version
//!   comes, and tombstones in a time-window table are never compacted away
//!   (the window of the row and of its tombstone differ). `by_author` holds
//!   regular events only: `latest` answers authors for the others.
//! - `tag_buckets` and `author_buckets` have `until` in the key: the bucket
//!   after which the mark may go. A mark is written with a TTL that ends
//!   with that bucket, so one mark per bucket and term, never shortened by
//!   a later event with a shorter life (one TTL a row would be).
//! - Index rows carry `expires` (the event's `expiration`): NIP-77 is read
//!   without the text of the events.
//! - `latest` keeps the version as one cell `v` (the id turned over, then
//!   the text: stamp.rs), so that two versions of one write time are told
//!   apart by the value; `deleted_upto` is the write time up to which the
//!   address was deleted (NIP-09), written at that very time so that the
//!   larger one stays. `seen` holds the versions written and not yet
//!   removed, id to write time: two versions put at once by two writers
//!   find each other there (mod.rs, "Two versions at once"). Added to a
//!   table of schema 1 by `ALTER TABLE` (schema 2).
//! - `event` keeps a deleted event as a mark (`json` null, `deleted`), so
//!   it is not stored again when it comes back.
//!
//! Options, table by table:
//!
//! - Time-window compaction (`event`, `by_tag`, `by_author`): rows come in
//!   the order of time and most of them (wraps, group events) die by TTL
//!   on the same day; a window whose rows are all expired is dropped as a
//!   file, without compaction. The window is the bucket of the indexes.
//! - Unified compaction in its levelled mode (`latest`, `addr_tag`, the
//!   marks): rows written again and again, read by partition; levels keep
//!   a read to few files. (Cassandra 5.0's own strategy; `L4` is levelled
//!   with a fan-out of four.)
//! - `default_time_to_live` is 0 everywhere: the term depends on the kind
//!   and on the `expiration` of each event, so each write gives its TTL.
//! - `gc_grace_seconds`: the default ten days where a row is deleted
//!   (NIP-09, a replaced version): a node down longer than that, or a
//!   repair less often, could bring a deleted message back. The marks are
//!   never deleted, only expire: an hour (hints of a node that was down
//!   for a moment still reach it).

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use scylla::client::session::Session;
use vrelay_config::Config;

use super::fail;
use crate::StoreError;

/// The version of these tables; `ready` checks it.
pub const SCHEMA_VERSION: i32 = 2;

/// The replication of a keyspace in CQL: `{'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1}`.
fn replication_cql(dcs: &[(String, usize)]) -> String {
    let mut s = String::from("{'class': 'NetworkTopologyStrategy'");
    for (dc, n) in dcs {
        let _ = write!(s, ", '{}': {n}", dc.replace('\'', "''"));
    }
    s.push('}');
    s
}

/// The statement that makes the keyspace with the copies of `dcs`.
fn create_keyspace(ks: &str, dcs: &[(String, usize)]) -> String {
    format!("CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication = {} AND durable_writes = true", replication_cql(dcs))
}

/// The statements that make the keyspace (every datacenter of
/// `STORE_REPLICATION`) and the tables.
pub fn statements(cfg: &Config) -> Vec<String> {
    let mut out = vec![create_keyspace(&cfg.store.keyspace, &cfg.store.datacenters())];
    out.extend(tables(cfg));
    out
}

/// A day in minutes, the unit of the windows of time-window compaction.
const A_DAY: u64 = 1440;
/// The windows the term of keeping is cut into: "approximately 20-30
/// windows" (the TWCS page of Cassandra 5.0; spec/tuning.md 3).
const TWCS_WINDOWS: u64 = 30;

/// The options of one table that `migrate` keeps as the settings and
/// spec/tuning.md say, on a new table and on one made before (an online
/// `ALTER` of those that differ, each of them safe on a live cluster: it
/// takes effect for new files, or merges neighbouring windows).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableOpts {
    pub table: &'static str,
    /// The class of compaction (its last name) and its options, as
    /// `system_schema.tables` gives them back.
    pub compaction: (&'static str, Vec<(&'static str, String)>),
    /// `NONE` on the time-window tables: a read repair writes old rows into
    /// today's window; `BLOCKING` (the default) on the rest.
    pub read_repair: &'static str,
    pub bloom: f64,
    /// LZ4's chunk, KiB: 4 for `latest` (point reads of small rows), 16
    /// (the default) for the rest.
    pub chunk_kb: u32,
}

impl TableOpts {
    /// The options as a `WITH` clause; every table has the trie memtable of
    /// 5.0 (less garbage collection; `memtable` of cassandra.yaml).
    fn clause(&self) -> String {
        let (class, opts) = &self.compaction;
        let mut c = format!("{{'class': '{class}'");
        for (k, v) in opts {
            let _ = write!(c, ", '{k}': '{v}'");
        }
        c.push('}');
        format!(
            "compaction = {c} AND read_repair = '{}' AND memtable = 'trie' AND bloom_filter_fp_chance = {} \
             AND compression = {{'class': 'LZ4Compressor', 'chunk_length_in_kb': {}}}",
            self.read_repair, self.bloom, self.chunk_kb
        )
    }

    /// What differs in `have` (a row of `system_schema.tables`), as the
    /// parts of an `ALTER TABLE … WITH`.
    fn differs(&self, have: &HaveTable) -> Vec<String> {
        let mut out = Vec::new();
        let (class, opts) = &self.compaction;
        let same_compaction = have.compaction.get("class").is_some_and(|c| c.ends_with(class))
            && opts.iter().all(|(k, v)| have.compaction.get(*k).is_some_and(|h| h == v));
        let clause = self.clause();
        let part = |name: &str| clause.split(" AND ").find(|p| p.starts_with(name)).unwrap_or_default().to_string();
        if !same_compaction {
            out.push(part("compaction"));
        }
        if have.read_repair.as_deref() != Some(self.read_repair) {
            out.push(part("read_repair"));
        }
        if have.memtable.as_deref() != Some("trie") {
            out.push(part("memtable"));
        }
        if have.bloom.is_none_or(|b| (b - self.bloom).abs() > 1e-9) {
            out.push(part("bloom_filter_fp_chance"));
        }
        let lz4 = have.compression.get("class").is_some_and(|c| c.ends_with("LZ4Compressor"));
        if !lz4 || have.compression.get("chunk_length_in_kb").map(String::as_str) != Some(self.chunk_kb.to_string().as_str()) {
            out.push(part("compression"));
        }
        out
    }
}

/// A row of `system_schema.tables`: the options `TableOpts` keeps.
#[derive(Debug, Default)]
pub(crate) struct HaveTable {
    pub compaction: HashMap<String, String>,
    pub compression: HashMap<String, String>,
    pub read_repair: Option<String>,
    pub memtable: Option<String>,
    pub bloom: Option<f64>,
}

/// The options of every table of vrelay but `meta`.
pub(crate) fn table_opts(cfg: &Config) -> Vec<TableOpts> {
    // A window of time-window compaction: a bucket of the indexes, or more,
    // so that the term of keeping (RETENTION_DAYS) is about 30 windows:
    // three days at 90, one at 30 (spec/tuning.md 3).
    let bucket = (cfg.store.mailbox_bucket_days.as_secs() / 60).max(1);
    let keep_days = cfg.retention.days.as_secs() / (A_DAY * 60);
    let window = bucket.max(keep_days.div_ceil(TWCS_WINDOWS) * A_DAY);
    let twcs = || ("TimeWindowCompactionStrategy", vec![("compaction_window_size", window.to_string()), ("compaction_window_unit", "MINUTES".to_string())]);
    let ucs = || ("UnifiedCompactionStrategy", vec![("scaling_parameters", "L4".to_string())]);
    let t = |table, compaction, read_repair, bloom, chunk_kb| TableOpts { table, compaction, read_repair, bloom, chunk_kb };
    vec![
        t("event", twcs(), "NONE", 0.01, 16),
        t("by_tag", twcs(), "NONE", 0.01, 16),
        // One-row partitions of one-time keys: half the bits a key.
        t("by_author", twcs(), "NONE", 0.1, 16),
        t("addr_tag", ucs(), "BLOCKING", 0.01, 16),
        t("tag_buckets", ucs(), "BLOCKING", 0.01, 16),
        t("author_buckets", ucs(), "BLOCKING", 0.1, 16),
        // Its read after a write needs monotonic quorum reads: BLOCKING.
        t("latest", ucs(), "BLOCKING", 0.01, 4),
        t("stats_day", ucs(), "BLOCKING", 0.01, 16),
        t("stats_last_seen", ucs(), "BLOCKING", 0.01, 16),
    ]
}

/// The statements that make the tables.
fn tables(cfg: &Config) -> Vec<String> {
    let ks = &cfg.store.keyspace;
    let opts: HashMap<&str, String> = table_opts(cfg).into_iter().map(|o| (o.table, o.clause())).collect();
    let with = |t: &str| opts.get(t).cloned().unwrap_or_default();
    let mut out = Vec::new();
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.event (
            id blob PRIMARY KEY,
            pubkey blob, created_at bigint, kind int,
            json text, deleted boolean
        ) WITH {} AND default_time_to_live = 0 AND gc_grace_seconds = 864000",
        with("event")
    ));
    for table in ["by_tag", "addr_tag"] {
        out.push(format!(
            "CREATE TABLE IF NOT EXISTS {ks}.{table} (
                name ascii, value text, bucket int, shard int,
                created_at bigint, id blob,
                kind int, pubkey blob, expires bigint, json text,
                PRIMARY KEY ((name, value, bucket, shard), created_at, id)
            ) WITH CLUSTERING ORDER BY (created_at DESC, id ASC) AND {} AND default_time_to_live = 0{}",
            with(table),
            if table == "by_tag" { " AND gc_grace_seconds = 864000" } else { "" }
        ));
    }
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.by_author (
            pubkey blob, bucket int, shard int,
            created_at bigint, id blob,
            kind int, expires bigint, json text,
            PRIMARY KEY ((pubkey, bucket, shard), created_at, id)
        ) WITH CLUSTERING ORDER BY (created_at DESC, id ASC) AND {} AND default_time_to_live = 0 AND gc_grace_seconds = 864000",
        with("by_author")
    ));
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.tag_buckets (
            name ascii, value text, bucket int, until int, shards int,
            PRIMARY KEY ((name, value), bucket, until)
        ) WITH CLUSTERING ORDER BY (bucket DESC, until DESC) AND {} AND default_time_to_live = 0 AND gc_grace_seconds = 3600",
        with("tag_buckets")
    ));
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.author_buckets (
            pubkey blob, bucket int, until int, shards int,
            PRIMARY KEY ((pubkey), bucket, until)
        ) WITH CLUSTERING ORDER BY (bucket DESC, until DESC) AND {} AND default_time_to_live = 0 AND gc_grace_seconds = 3600",
        with("author_buckets")
    ));
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.latest (
            pubkey blob, kind int, d text,
            v blob, deleted_upto bigint, seen map<blob, bigint>,
            PRIMARY KEY ((pubkey), kind, d)
        ) WITH {} AND default_time_to_live = 0 AND gc_grace_seconds = 864000",
        with("latest")
    ));
    out.push(format!("CREATE TABLE IF NOT EXISTS {ks}.meta (name text PRIMARY KEY, value int)"));
    // The statistics endpoint (spec/stats.md 7, 8): a row of a day a node
    // and period, written whole again and again; a time a key, shared by
    // every relay of the cluster. Each write gives its TTL; the default
    // of the table is the setting's at the time of the migrate.
    let day_ttl = cfg.stats.day_keep_days.as_secs();
    let seen_ttl = cfg.stats.last_seen_keep_days.as_secs();
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.stats_day (
            node text, epoch int, day date,
            sketch blob, updated_at timestamp,
            PRIMARY KEY ((node, epoch), day)
        ) WITH CLUSTERING ORDER BY (day ASC) AND {} AND default_time_to_live = {day_ttl}",
        with("stats_day")
    ));
    out.push(format!(
        "CREATE TABLE IF NOT EXISTS {ks}.stats_last_seen (
            pubkey blob PRIMARY KEY,
            seen_at timestamp
        ) WITH {} AND default_time_to_live = {seen_ttl}",
        with("stats_last_seen")
    ));
    out
}

/// The options of the tables made before (another version, other
/// settings) brought to `table_opts`: one `ALTER TABLE` a table that
/// differs, of what differs only; nothing when all agree (a second
/// `migrate` changes nothing). Each is online and takes effect for new
/// files (a larger window merges its neighbours over the next days); never
/// a change of a column or of a key. The statements run are answered.
pub(crate) async fn keep_options(session: &Session, cfg: &Config) -> Result<Vec<String>, StoreError> {
    let ks = &cfg.store.keyspace;
    type Row = (String, Option<HashMap<String, String>>, Option<HashMap<String, String>>, Option<String>, Option<String>, Option<f64>);
    let rows: Vec<Row> = session
        .query_unpaged(
            "SELECT table_name, compaction, compression, read_repair, memtable, bloom_filter_fp_chance FROM system_schema.tables WHERE keyspace_name = ?",
            (ks.as_str(),),
        )
        .await
        .map_err(fail)?
        .into_rows_result()
        .map_err(fail)?
        .rows::<Row>()
        .map_err(fail)?
        .collect::<Result<_, _>>()
        .map_err(|e| super::other(e.to_string()))?;
    let have: HashMap<String, HaveTable> = rows
        .into_iter()
        .map(|(t, compaction, compression, read_repair, memtable, bloom)| {
            (t, HaveTable { compaction: compaction.unwrap_or_default(), compression: compression.unwrap_or_default(), read_repair, memtable, bloom })
        })
        .collect();
    let mut done = Vec::new();
    for o in table_opts(cfg) {
        let Some(h) = have.get(o.table) else { continue };
        let parts = o.differs(h);
        if parts.is_empty() {
            continue;
        }
        let alter = format!("ALTER TABLE {ks}.{} WITH {}", o.table, parts.join(" AND "));
        session.query_unpaged(alter.clone(), ()).await.map_err(fail)?;
        tracing::warn!("the options of {ks}.{} brought to the settings (online, for new files): {alter}", o.table);
        done.push(alter);
    }
    if !done.is_empty() {
        session.await_schema_agreement().await.map_err(|e| StoreError::Unavailable(e.to_string()))?;
    }
    Ok(done)
}

/// Copies a datacenter, as the settings give them.
type Copies = Vec<(String, usize)>;

/// The replication a keyspace has, as `system_schema.keyspaces` tells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Have {
    /// The strategy, as Cassandra names it
    /// (`org.apache.cassandra.locator.NetworkTopologyStrategy`).
    pub class: String,
    /// The copies of each datacenter, as written there (`"1"`).
    pub factors: BTreeMap<String, String>,
}

impl Have {
    fn of(map: HashMap<String, String>) -> Have {
        let mut factors: BTreeMap<String, String> = map.into_iter().collect();
        let class = factors.remove("class").unwrap_or_default();
        Have { class, factors }
    }

    fn by_dc(&self) -> bool {
        self.class.ends_with("NetworkTopologyStrategy")
    }

    fn copies(&self, dc: &str) -> Option<usize> {
        self.factors.get(dc).and_then(|n| n.parse().ok())
    }

    fn text(&self) -> String {
        let mut s = format!("{{'class': '{}'", self.class.rsplit('.').next().unwrap_or(&self.class));
        for (dc, n) in &self.factors {
            let _ = write!(s, ", '{dc}': {n}");
        }
        s.push('}');
        s
    }
}

/// What the keyspace there is, against the settings.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// As the settings say.
    Same,
    /// Different, but this datacenter has its copies: a warning, the
    /// `ALTER KEYSPACE` and what it needs after.
    Differs(String),
    /// No copy in this datacenter: no use starting.
    Refused(String),
}

/// The keyspace `ks` as it is (`have`) against the copies the settings
/// want (`want`, `local` among them). Nothing is altered: a change of a
/// factor wants a rebuild, a repair or a cleanup on the nodes
/// (spec/cluster.md 1.8), which an operator runs.
pub(crate) fn verdict(ks: &str, local: &str, want: &[(String, usize)], have: &Have) -> Verdict {
    let same = have.by_dc()
        && have.factors.len() == want.len()
        && want.iter().all(|(dc, n)| have.factors.get(dc).is_some_and(|h| *h == n.to_string()));
    if same {
        return Verdict::Same;
    }
    let mut text = format!(
        "the keyspace {ks} keeps {}; the settings (VRELAY_STORE_REPLICATION, VRELAY_STORE_REPLICATION_FACTOR) say {}. \
         It is left as it is. To make it so, run once, when every datacenter named has its nodes:\n  \
         ALTER KEYSPACE {ks} WITH replication = {};",
        have.text(),
        replication_cql(want),
        replication_cql(want)
    );
    // Where the data of a new datacenter streams from: one that has it.
    let source = [local].into_iter().chain(have.factors.keys().map(String::as_str)).find(|dc| have.copies(dc).is_some_and(|n| n > 0));
    for (dc, n) in want {
        let step = match (have.by_dc(), have.copies(dc)) {
            (false, _) => format!("on every node: nodetool repair --full {ks}"),
            (true, None | Some(0)) => match source {
                Some(src) if src != dc => format!("on every node of {dc}: nodetool rebuild -- {src}"),
                _ => format!("on every node of {dc}: nodetool repair --full {ks}"),
            },
            (true, Some(h)) if h < *n => format!("on every node of {dc}: nodetool repair --full {ks}"),
            (true, Some(h)) if h > *n => format!("on every node of {dc}: nodetool cleanup {ks}"),
            _ => continue,
        };
        let _ = write!(text, "\n  then {step}");
        if !have.by_dc() {
            break;
        }
    }
    for dc in have.factors.keys().filter(|dc| have.by_dc() && !want.iter().any(|(w, _)| w == *dc)) {
        let _ = write!(text, "\n  {dc} loses its copies: its clients and its vrelay away first (spec/cluster.md 1.8, \"Remove a region\")");
    }
    if !have.by_dc() || have.copies(local).is_none_or(|n| n == 0) {
        return Verdict::Refused(format!("no copy of {ks} in {local} (VRELAY_STORE_LOCAL_DC): {text}"));
    }
    Verdict::Differs(text)
}

/// The replication of `ks`; `None`: no such keyspace.
async fn have(session: &Session, ks: &str) -> Result<Option<Have>, StoreError> {
    let rows = session
        .query_unpaged("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = ?", (ks,))
        .await
        .map_err(fail)?
        .into_rows_result()
        .map_err(fail)?;
    let mut it = rows.rows::<(HashMap<String, String>,)>().map_err(fail)?;
    match it.next() {
        Some(row) => Ok(Some(Have::of(row.map_err(|e| super::other(e.to_string()))?.0))),
        None => Ok(None),
    }
}

/// The keyspace there against the settings: refused without a copy in this
/// datacenter, a warning when it differs. `Ok(false)`: no keyspace yet.
pub(crate) async fn check(session: &Session, cfg: &Config) -> Result<bool, StoreError> {
    let s = &cfg.store;
    let Some(have) = have(session, &s.keyspace).await? else { return Ok(false) };
    match verdict(&s.keyspace, &s.local_dc, &s.datacenters(), &have) {
        Verdict::Same => {}
        Verdict::Differs(text) => tracing::warn!("{text}"),
        Verdict::Refused(text) => return Err(StoreError::Settings(text)),
    }
    Ok(true)
}

/// The datacenters of the setting a node reports, and those none does yet
/// (Cassandra refuses a keyspace with a datacenter it does not know:
/// spec/cluster.md 1.8, step 3).
fn split_known(want: &[(String, usize)], reported: &[String]) -> (Copies, Copies) {
    if reported.is_empty() {
        return (want.to_vec(), Vec::new());
    }
    want.iter().cloned().partition(|(dc, _)| reported.contains(dc))
}

/// Makes the keyspace and the tables, and records their version. A keyspace
/// that is there already is compared with the settings (`check`), never
/// altered; a new one gets every datacenter of the settings that a node
/// reports, and a warning names the others with the `ALTER` to run once
/// their nodes have joined. `reported`: the datacenters of the nodes.
pub async fn run(session: &Session, cfg: &Config, reported: &[String]) -> Result<(), StoreError> {
    let s = &cfg.store;
    if !check(session, cfg).await? {
        let (known, later) = split_known(&s.datacenters(), reported);
        session.query_unpaged(create_keyspace(&s.keyspace, &known), ()).await.map_err(fail)?;
        if !later.is_empty() {
            let names: Vec<&str> = later.iter().map(|(dc, _)| dc.as_str()).collect();
            let want = replication_cql(&s.datacenters());
            let mut text = format!(
                "the keyspace {} is made without {}: no node of it yet. When its nodes have joined, run once:\n  \
                 ALTER KEYSPACE {} WITH replication = {want};",
                s.keyspace,
                names.join(", "),
                s.keyspace
            );
            for dc in &names {
                let _ = write!(text, "\n  then on every node of {dc}: nodetool rebuild -- {}", s.local_dc);
            }
            tracing::warn!("{text}");
        }
    }
    for s in tables(cfg) {
        session.query_unpaged(s, ()).await.map_err(fail)?;
    }
    session.await_schema_agreement().await.map_err(|e| StoreError::Unavailable(e.to_string()))?;
    // Tables made before: their options as these.
    keep_options(session, cfg).await?;
    let ks = &cfg.store.keyspace;
    // Schema 1 had no `seen`.
    let has: Vec<(String,)> = session
        .query_unpaged(
            "SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = 'latest' AND column_name = 'seen'",
            (ks.as_str(),),
        )
        .await
        .map_err(fail)?
        .into_rows_result()
        .map_err(fail)?
        .rows::<(String,)>()
        .map_err(fail)?
        .collect::<Result<_, _>>()
        .map_err(|e| super::other(e.to_string()))?;
    if has.is_empty() {
        session.query_unpaged(format!("ALTER TABLE {ks}.latest ADD seen map<blob, bigint>"), ()).await.map_err(fail)?;
        session.await_schema_agreement().await.map_err(|e| StoreError::Unavailable(e.to_string()))?;
    }
    session
        .query_unpaged(format!("INSERT INTO {ks}.meta (name, value) VALUES ('schema', ?)"), (SCHEMA_VERSION,))
        .await
        .map_err(fail)?;
    record_layout(session, cfg).await
}

/// The settings that fix where the rows of an event lie, recorded in `meta`
/// (a review: a change of `STORE_MAILBOX_BUCKET_DAYS` hid the history
/// before it, deletions then marked empty partitions, and changing it back
/// brought deleted events back). The buckets are recorded by the first
/// `migrate` and never changed; the cap of the indexed tags is the last
/// `migrate`'s, so `serve` and `write` index what the other reads (a
/// process of another cap is refused at its start until a `migrate` of
/// it).
const LAYOUT_BUCKET: &str = "mailbox_bucket_days";
const LAYOUT_TAGS: &str = "max_indexed_tags";

fn bucket_days(cfg: &Config) -> i32 {
    i32::try_from(cfg.store.mailbox_bucket_days.as_secs() / 86_400).unwrap_or(i32::MAX)
}

fn indexed_tags(cfg: &Config) -> i32 {
    i32::try_from(cfg.limits.max_indexed_tags).unwrap_or(i32::MAX)
}

async fn meta_value(session: &Session, ks: &str, name: &str) -> Result<Option<i32>, StoreError> {
    let rows = session.query_unpaged(format!("SELECT value FROM {ks}.meta WHERE name = ?"), (name,)).await.map_err(fail)?.into_rows_result().map_err(fail)?;
    let got: Vec<(Option<i32>,)> = rows.rows::<(Option<i32>,)>().map_err(fail)?.collect::<Result<_, _>>().map_err(|e| super::other(e.to_string()))?;
    Ok(got.into_iter().next().and_then(|r| r.0))
}

async fn record_layout(session: &Session, cfg: &Config) -> Result<(), StoreError> {
    let ks = &cfg.store.keyspace;
    session
        .query_unpaged(format!("INSERT INTO {ks}.meta (name, value) VALUES (?, ?) IF NOT EXISTS"), (LAYOUT_BUCKET, bucket_days(cfg)))
        .await
        .map_err(fail)?;
    session.query_unpaged(format!("INSERT INTO {ks}.meta (name, value) VALUES (?, ?)"), (LAYOUT_TAGS, indexed_tags(cfg))).await.map_err(fail)?;
    check_layout(session, cfg).await
}

/// The layout of the settings against the one recorded: another bucket is
/// refused always, another cap of tags until a `migrate` of it. A keyspace
/// made before the record (none there) passes: its next `migrate` records.
pub(crate) async fn check_layout(session: &Session, cfg: &Config) -> Result<(), StoreError> {
    let ks = &cfg.store.keyspace;
    if let Some(v) = meta_value(session, ks, LAYOUT_BUCKET).await?.filter(|v| *v != bucket_days(cfg)) {
        return Err(StoreError::Settings(format!(
            "VRELAY_STORE_MAILBOX_BUCKET_DAYS is {}, the store {ks} was made with {v}: the history of the other buckets would be hidden and deletions lost; set it back to {v}",
            bucket_days(cfg)
        )));
    }
    if let Some(v) = meta_value(session, ks, LAYOUT_TAGS).await?.filter(|v| *v != indexed_tags(cfg)) {
        return Err(StoreError::Settings(format!(
            "VRELAY_LIMITS_MAX_INDEXED_TAGS is {}, the store {ks} indexes {v} (the last migrate): serve and write must index alike; run `vrelay migrate` with the new value, then every serve and write with it",
            indexed_tags(cfg)
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn have(class: &str, f: &[(&str, &str)]) -> Have {
        let mut m: HashMap<String, String> = f.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        m.insert("class".into(), format!("org.apache.cassandra.locator.{class}"));
        Have::of(m)
    }

    fn want(f: &[(&str, usize)]) -> Vec<(String, usize)> {
        f.iter().map(|(d, n)| (d.to_string(), *n)).collect()
    }

    #[test]
    fn the_keyspace_against_the_settings() {
        let nts = "NetworkTopologyStrategy";
        let two = want(&[("eu", 1), ("us", 1)]);
        assert_eq!(verdict("vrelay", "eu", &two, &have(nts, &[("eu", "1"), ("us", "1")])), Verdict::Same);
        // Made with eu alone on the first server: us is added by hand.
        let Verdict::Differs(t) = verdict("vrelay", "eu", &two, &have(nts, &[("eu", "1")])) else { panic!() };
        assert!(t.contains("ALTER KEYSPACE vrelay WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1};"), "{t}");
        assert!(t.contains("on every node of us: nodetool rebuild -- eu") && !t.contains("node of eu"), "{t}");
        // Three a region: a repair where the factor grows, a cleanup where it shrinks.
        let Verdict::Differs(t) = verdict("vrelay", "us", &want(&[("eu", 3), ("us", 1)]), &have(nts, &[("eu", "1"), ("us", "3")])) else { panic!() };
        assert!(t.contains("node of eu: nodetool repair --full vrelay") && t.contains("node of us: nodetool cleanup vrelay"), "{t}");
        // A region the settings no longer name.
        let Verdict::Differs(t) = verdict("vrelay", "eu", &want(&[("eu", 1)]), &have(nts, &[("eu", "1"), ("ap", "1")])) else { panic!() };
        assert!(t.contains("ap loses its copies"), "{t}");
        // No copy here, or a strategy blind to datacenters: refused.
        let Verdict::Refused(t) = verdict("vrelay", "us", &two, &have(nts, &[("eu", "1")])) else { panic!() };
        assert!(t.starts_with("no copy of vrelay in us (VRELAY_STORE_LOCAL_DC)") && t.contains("node of us: nodetool rebuild -- eu"), "{t}");
        let Verdict::Refused(t) = verdict("vrelay", "dc1", &want(&[("dc1", 1)]), &have("SimpleStrategy", &[("replication_factor", "1")])) else { panic!() };
        assert!(t.contains("keeps {'class': 'SimpleStrategy', 'replication_factor': 1}") && t.contains("on every node: nodetool repair --full vrelay"), "{t}");
    }

    #[test]
    fn a_new_keyspace_has_the_datacenters_the_nodes_report() {
        let w = want(&[("eu", 1), ("us", 1)]);
        let (now, later) = split_known(&w, &["eu".to_string()]);
        assert_eq!((now, later), (want(&[("eu", 1)]), want(&[("us", 1)])));
        assert_eq!(split_known(&w, &[]).0, w, "nothing known: Cassandra tells");
        assert_eq!(create_keyspace("k", &w), "CREATE KEYSPACE IF NOT EXISTS k WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1} AND durable_writes = true");
    }
}
