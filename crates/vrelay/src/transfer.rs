// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! `vrelay import` and `vrelay export`: the events of strfry poured into the
//! store before the switch, and the store's poured back for a rollback.
//! Both speak the JSON lines of `strfry export` and `strfry import`: one
//! event a line.
//!
//! An import puts each event the way the writer puts a job of the queue
//! ([`vrelay_writer::put_event`]: the same statements, the same rows),
//! straight to the store: no job of the queue, nothing published live. What
//! it takes and what it passes over:
//!
//! - the id and the signature are checked (`--trust`: not); the limits of
//!   size and tags of a fresh event hold, its window of time (too old, too
//!   far ahead) does not: the file holds years;
//! - an ephemeral kind, a kind kept in memory only (`PRESENCE_KINDS`), an
//!   event past its `expiration` and one of `RETENTION_KINDS` past its term
//!   are passed over; the term of the others is counted from their
//!   `created_at`, as the writer counts it;
//! - every put looks whether the store has the event first, so a second run
//!   of the same file stores nothing and tells every event as there
//!   (duplicate, older, deleted);
//! - the newest version of an address is kept whatever the order of the
//!   lines: the store decides it on every put, as for live writes;
//! - the deletions (kind 5) are put after every other event of the input,
//!   so a deletion finds its target wherever its line stands. A file is
//!   read twice (the second time for its deletions only); a stream (the
//!   standard input) once, its deletions held in memory until its end;
//! - the regular events a deletion removes are told to the queue as the
//!   writer tells it (`Bus::gone`), so that a copy sent again after the
//!   switch is refused; without a bus (`--no-bus`) the store alone
//!   remembers them, and a first delivery of such a copy, written without a
//!   look, would be stored again.
//!
//! The puts take the writer's limit of the store, at most
//! `WRITE_CONCURRENCY` events in hand; a put the store does not take is
//! tried again as the writer tries a job (while the store is down, for as
//! long as it is down; while it is up, `BUS_MAX_DELIVER` times), then
//! counted as failed.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::info;
use vrelay_bus::Bus;
use vrelay_config::Config;
use vrelay_proto::{kind, Class, Defect, Event, EventLimits};
use vrelay_store::{Keep, LimitSettings, Limiter, Put, Queued, Store, StoreError};
use vrelay_writer::{keep_for, put_event};

/// Why an event of an import was passed over: the keys of
/// [`Summary::skipped`].
pub mod reasons {
    /// Not an event: not JSON, not UTF-8, a field missing or of a wrong form.
    pub const UNREADABLE: &str = "unreadable";
    /// Kinds 20000–29999: never stored.
    pub const EPHEMERAL: &str = "ephemeral";
    /// A kind of `PRESENCE_KINDS`: kept in memory only.
    pub const MEMORY_ONLY: &str = "memory-only";
    /// Past its `expiration` (NIP-40).
    pub const EXPIRED: &str = "expired";
    /// A kind of `RETENTION_KINDS` older than `RETENTION_DAYS`.
    pub const PAST_RETENTION: &str = "past-retention";
    /// Larger than `LIMITS_MAX_EVENT_BYTES`.
    pub const TOO_LARGE: &str = "too-large";
    /// More tags than `LIMITS_MAX_TAGS`.
    pub const TOO_MANY_TAGS: &str = "too-many-tags";
    /// A value of a one-letter tag longer than `LIMITS_MAX_TAG_VALUE_BYTES`.
    pub const TAG_TOO_LARGE: &str = "tag-value-too-large";
    /// The id is not the hash of the fields.
    pub const BAD_ID: &str = "bad-id";
    /// The signature is not the key's.
    pub const BAD_SIGNATURE: &str = "bad-signature";
}

/// What an import reads of the settings.
#[derive(Debug, Clone)]
pub struct ImportSettings {
    /// Size and tags of an event (`LIMITS_*`); its window of time is open.
    pub limits: EventLimits,
    /// `PRESENCE_KINDS`.
    pub memory_kinds: Vec<u16>,
    /// `RETENTION_DAYS`: zero is for ever.
    pub retention: Duration,
    /// `RETENTION_KINDS`.
    pub retention_kinds: Vec<u16>,
    /// The writer's limit of the store.
    pub limit: LimitSettings,
    /// Events in hand at once (`WRITE_CONCURRENCY`).
    pub in_hand: usize,
    /// `WRITE_RETRY_FIRST_MS`, `WRITE_RETRY_MAX_MS`.
    pub retry_first: Duration,
    pub retry_max: Duration,
    /// Tries of a put while the store is up (`BUS_MAX_DELIVER`).
    pub tries: u32,
    /// `IMPORT_PROGRESS_EVERY`.
    pub progress_every: u64,
    /// `--trust`: the ids and signatures are not checked.
    pub trust: bool,
}

impl ImportSettings {
    pub fn from_config(c: &Config, trust: bool) -> ImportSettings {
        ImportSettings {
            limits: EventLimits {
                max_bytes: c.limits.max_event_bytes,
                max_tags: c.limits.max_tags,
                max_tag_value_bytes: c.limits.max_tag_value_bytes,
                max_future_secs: u64::MAX,
                max_age_secs: u64::MAX,
                max_ephemeral_age_secs: u64::MAX,
            },
            memory_kinds: c.presence.addressable_kinds(),
            retention: c.retention.days,
            retention_kinds: c.retention.kinds.clone(),
            limit: LimitSettings::writes(c),
            in_hand: c.write.concurrency.max(1),
            retry_first: c.write.retry_first_ms,
            retry_max: c.write.retry_max_ms,
            tries: u32::try_from(c.bus.max_deliver).unwrap_or(u32::MAX).max(1),
            progress_every: u64::try_from(c.import.progress_every).unwrap_or(u64::MAX).max(1),
            trust,
        }
    }
}

/// Where the lines come from.
pub enum Input {
    /// A file: read twice, its deletions on the second pass.
    File(PathBuf),
    /// A stream (the standard input): read once, its deletions held in
    /// memory until its end.
    Stream(Box<dyn AsyncBufRead + Unpin + Send>),
}

/// What an import did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Summary {
    /// Lines that are not empty.
    pub read: u64,
    /// Stored now.
    pub stored: u64,
    /// The store had it.
    pub duplicate: u64,
    /// A newer version of its address is there.
    pub older: u64,
    /// Deleted already (by its id, or its address up to its time): not kept.
    pub deleted: u64,
    /// Events the deletions of this import removed from the store.
    pub removed: u64,
    /// Passed over, by reason ([`reasons`]).
    pub skipped: BTreeMap<&'static str, u64>,
    /// Not stored: the store did not take them.
    pub failed: u64,
}

impl Summary {
    pub fn skipped_total(&self) -> u64 {
        self.skipped.values().sum()
    }

    /// One line, for the log and the end of a run.
    pub fn line(&self) -> String {
        let mut out = format!(
            "read {}, stored {}, duplicate {}, older {}, deleted {}, removed by deletions {}, skipped {}",
            self.read,
            self.stored,
            self.duplicate,
            self.older,
            self.deleted,
            self.removed,
            self.skipped_total()
        );
        if !self.skipped.is_empty() {
            let by: Vec<String> = self.skipped.iter().map(|(why, n)| format!("{why} {n}")).collect();
            let _ = write!(out, " ({})", by.join(", "));
        }
        let _ = write!(out, ", failed {}", self.failed);
        out
    }
}

fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// The text of a line without its end and the whitespace around it.
fn trimmed(line: &[u8]) -> &[u8] {
    line.trim_ascii()
}

struct Importer {
    s: ImportSettings,
    store: Arc<dyn Store>,
    bus: Option<Arc<dyn Bus>>,
    limiter: Arc<Limiter>,
    in_hand: Arc<Semaphore>,
    summary: Mutex<Summary>,
}

impl Importer {
    fn tally(&self, f: impl FnOnce(&mut Summary)) {
        f(&mut self.summary.lock().unwrap_or_else(|p| p.into_inner()));
    }

    fn snapshot(&self) -> Summary {
        self.summary.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn skip(&self, why: &'static str) {
        self.tally(|s| *s.skipped.entry(why).or_default() += 1);
    }

    /// A line read: counted, a line of progress now and then.
    fn read_one(&self) {
        let mut read = 0;
        self.tally(|s| {
            s.read += 1;
            read = s.read;
        });
        if read.is_multiple_of(self.s.progress_every) {
            info!("import: {}", self.snapshot().line());
        }
    }

    /// The event of a line; `None` (counted) when it is none.
    fn parse(&self, line: &[u8], count: bool) -> Option<Event> {
        let parsed = std::str::from_utf8(line).ok().and_then(|t| Event::parse(t).ok());
        if parsed.is_none() && count {
            self.skip(reasons::UNREADABLE);
        }
        parsed
    }

    /// Whether the event is taken, and for how long.
    fn judge(&self, e: &Event, now: u64) -> Result<Keep, &'static str> {
        if e.class() == Class::Ephemeral {
            return Err(reasons::EPHEMERAL);
        }
        if self.s.memory_kinds.contains(&e.kind()) {
            return Err(reasons::MEMORY_ONLY);
        }
        if let Err(d) = e.check(&self.s.limits, now) {
            return Err(match d {
                Defect::TooLarge { .. } => reasons::TOO_LARGE,
                Defect::TooManyTags { .. } => reasons::TOO_MANY_TAGS,
                Defect::TagValueTooLarge { .. } => reasons::TAG_TOO_LARGE,
                // The window of time is open (the limits above), so of the
                // clock only the expiration is left.
                Defect::Expired { .. } | Defect::TooNew { .. } | Defect::TooOld { .. } | Defect::EphemeralTooOld { .. } => reasons::EXPIRED,
            });
        }
        let term = self.s.retention.as_secs();
        if term > 0 && self.s.retention_kinds.contains(&e.kind()) && e.created_at().saturating_add(term) <= now {
            return Err(reasons::PAST_RETENTION);
        }
        if !self.s.trust {
            if !e.verify_id() {
                return Err(reasons::BAD_ID);
            }
            if !e.verify_sig() {
                return Err(reasons::BAD_SIGNATURE);
            }
        }
        keep_for(e, now, self.s.retention, &self.s.retention_kinds).map_err(|_| reasons::EXPIRED)
    }

    /// One event: judged, then put.
    async fn one(&self, e: Event) {
        match self.judge(&e, unix_now()) {
            Ok(keep) => self.put(&e, keep).await,
            Err(why) => self.skip(why),
        }
    }

    /// The put, tried again as the writer tries a job.
    async fn put(&self, e: &Event, keep: Keep) {
        let mut delay = self.s.retry_first;
        let mut failures = 0u32;
        loop {
            let Ok(place) = self.limiter.acquire().await else {
                self.tally(|s| s.failed += 1);
                return;
            };
            // Looked at first: a second run finds what the first stored.
            let queued = Queued { first: false, at_us: now_us() };
            let r = place.call(put_event(&*self.store, self.bus.as_deref(), e, keep, queued, None)).await;
            drop(place);
            match r {
                Ok((put, removed)) => {
                    self.tally(|s| {
                        match put {
                            Put::Stored => s.stored += 1,
                            Put::Duplicate => s.duplicate += 1,
                            Put::Older => s.older += 1,
                            Put::Deleted => s.deleted += 1,
                        }
                        s.removed += u64::from(removed);
                    });
                    return;
                }
                Err(err) => {
                    let down = matches!(err, StoreError::Unavailable(_)) && self.store.ready().await.is_err();
                    if !down {
                        failures += 1;
                    }
                    if failures >= self.s.tries {
                        vrelay_config::rare!(error, id = %e.id(), kind = e.kind(), tries = failures, "import: an event failed every try while the store was up, not stored: {err}");
                        self.tally(|s| s.failed += 1);
                        return;
                    }
                    vrelay_config::rare!(warn, id = %e.id(), store_down = down, "import: the store did not take an event, trying again: {err}");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(self.s.retry_max);
                }
            }
        }
    }

    /// The event to a task of its own once a place in hand is free.
    async fn spawn(self: &Arc<Self>, tasks: &mut JoinSet<()>, e: Event) {
        while let Some(done) = tasks.try_join_next() {
            self.joined(done);
        }
        let Ok(permit) = self.in_hand.clone().acquire_owned().await else {
            self.tally(|s| s.failed += 1);
            return;
        };
        let me = self.clone();
        tasks.spawn(async move {
            me.one(e).await;
            drop(permit);
        });
    }

    fn joined(&self, r: Result<(), tokio::task::JoinError>) {
        if let Err(e) = r {
            tracing::error!("import: a put ended without an answer: {e}");
            self.tally(|s| s.failed += 1);
        }
    }

    async fn drain(&self, tasks: &mut JoinSet<()>) {
        while let Some(done) = tasks.join_next().await {
            self.joined(done);
        }
    }
}

/// `vrelay import`: the events of `input` into `store`; the regular ones
/// its deletions remove told to `bus` (none without one).
pub async fn import(s: ImportSettings, store: Arc<dyn Store>, bus: Option<Arc<dyn Bus>>, input: Input) -> std::io::Result<Summary> {
    let in_hand = Arc::new(Semaphore::new(s.in_hand));
    let limiter = Limiter::new(s.limit);
    let every = s.progress_every;
    let imp = Arc::new(Importer { s, store, bus, limiter, in_hand, summary: Mutex::new(Summary::default()) });
    let (mut reader, again): (Box<dyn AsyncBufRead + Unpin + Send>, Option<PathBuf>) = match input {
        Input::File(path) => (Box::new(BufReader::new(tokio::fs::File::open(&path).await?)), Some(path)),
        Input::Stream(r) => (r, None),
    };
    let mut tasks = JoinSet::new();
    let mut held: Vec<Event> = Vec::new();
    let mut deletions = 0u64;
    let mut line = Vec::new();
    // Every event but the deletions.
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line).await? == 0 {
            break;
        }
        let text = trimmed(&line);
        if text.is_empty() {
            continue;
        }
        imp.read_one();
        let Some(e) = imp.parse(text, true) else { continue };
        if e.kind() == kind::DELETION {
            deletions += 1;
            if again.is_none() {
                held.push(e);
            }
            continue;
        }
        imp.spawn(&mut tasks, e).await;
    }
    imp.drain(&mut tasks).await;
    info!("import: every event but the deletions done, {deletions} deletions now: {}", imp.snapshot().line());
    // Then the deletions: every target of the input is in the store.
    let mut applied = 0u64;
    let apply = |n: &mut u64| {
        *n += 1;
        if n.is_multiple_of(every) {
            info!("import: {n} of {deletions} deletions: {}", imp.snapshot().line());
        }
    };
    match again {
        Some(path) => {
            let mut reader = BufReader::new(tokio::fs::File::open(&path).await?);
            loop {
                line.clear();
                if reader.read_until(b'\n', &mut line).await? == 0 {
                    break;
                }
                let text = trimmed(&line);
                // Read and counted on the first pass; a deletion's kind is
                // all that is looked for here.
                let Some(e) = (!text.is_empty()).then(|| imp.parse(text, false)).flatten() else { continue };
                if e.kind() == kind::DELETION {
                    apply(&mut applied);
                    imp.spawn(&mut tasks, e).await;
                }
            }
        }
        None => {
            for e in held {
                apply(&mut applied);
                imp.spawn(&mut tasks, e).await;
            }
        }
    }
    imp.drain(&mut tasks).await;
    Ok(imp.snapshot())
}

/// What an export reads of the settings.
#[derive(Debug, Clone)]
pub struct ExportSettings {
    /// Events a page of the walk (`STORE_PAGE_SIZE`).
    pub page: usize,
    /// Tries of a page while the store is up (`BUS_MAX_DELIVER`), and the
    /// waits between them (`WRITE_RETRY_*`).
    pub tries: u32,
    pub retry_first: Duration,
    pub retry_max: Duration,
    /// `IMPORT_PROGRESS_EVERY`.
    pub progress_every: u64,
    /// Only events of `created_at` from `since` to `until`, both in.
    pub since: Option<u64>,
    pub until: Option<u64>,
}

impl ExportSettings {
    pub fn from_config(c: &Config, since: Option<u64>, until: Option<u64>) -> ExportSettings {
        ExportSettings {
            page: c.store.page_size.max(1),
            tries: u32::try_from(c.bus.max_deliver).unwrap_or(u32::MAX).max(1),
            retry_first: c.write.retry_first_ms,
            retry_max: c.write.retry_max_ms,
            progress_every: u64::try_from(c.import.progress_every).unwrap_or(u64::MAX).max(1),
            since,
            until,
        }
    }
}

/// What an export did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportSummary {
    /// Events written.
    pub written: u64,
    /// Past their `expiration`, not yet taken by their TTL: not written.
    pub expired: u64,
    /// Outside `--since` and `--until`.
    pub outside: u64,
    /// Pages of the walk.
    pub pages: u64,
}

impl ExportSummary {
    pub fn line(&self) -> String {
        format!("written {}, expired {}, outside the times asked {}, pages {}", self.written, self.expired, self.outside, self.pages)
    }
}

/// `vrelay export`: every event of `store` to `out`, one JSON a line, as
/// `strfry import` reads them.
pub async fn export<W: AsyncWrite + Unpin>(s: &ExportSettings, store: &dyn Store, out: &mut W) -> anyhow::Result<ExportSummary> {
    let mut sum = ExportSummary::default();
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        let mut delay = s.retry_first;
        let mut failures = 0u32;
        let page = loop {
            match store.scan(cursor.clone(), s.page).await {
                Ok(p) => break p,
                Err(err) => {
                    let down = matches!(err, StoreError::Unavailable(_)) && store.ready().await.is_err();
                    if !down {
                        failures += 1;
                    }
                    if failures >= s.tries {
                        anyhow::bail!("the store did not give a page of its events ({} written): {err}", sum.written);
                    }
                    vrelay_config::rare!(warn, store_down = down, "export: a page not read, trying again: {err}");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(s.retry_max);
                }
            }
        };
        sum.pages += 1;
        let now = unix_now();
        for e in &page.events {
            if e.expired_at(now) {
                sum.expired += 1;
                continue;
            }
            if s.since.is_some_and(|t| e.created_at() < t) || s.until.is_some_and(|t| e.created_at() > t) {
                sum.outside += 1;
                continue;
            }
            // The text as it came, unless it holds an end of line (JSON may
            // have one between its tokens): then written anew on one line.
            let json = e.json();
            if json.contains(['\n', '\r']) {
                out.write_all(e.canonical_json().as_bytes()).await?;
            } else {
                out.write_all(json.as_bytes()).await?;
            }
            out.write_all(b"\n").await?;
            sum.written += 1;
            if sum.written.is_multiple_of(s.progress_every) {
                info!("export: {}", sum.line());
            }
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    out.flush().await?;
    Ok(sum)
}
