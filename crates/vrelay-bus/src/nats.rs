// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The bus of the program: NATS, JetStream for the queue, plain subjects for
//! the answers and the live events.
//!
//! The layout ([`NatsBus::setup`] makes it, again and again the same):
//!
//! - `BUS_STREAMS` streams; part `p` lives in stream `p mod BUS_STREAMS`.
//!   One stream is `BUS_STREAM` on `<queue>.*` and `<queue>.gone.*`; of
//!   many, stream `n` is `<stream>_<n>` on `<queue>.s<n>.*` and
//!   `<queue>.gone.<n>.*` (the subjects of one layout never overlap those
//!   of the other). Each: file storage, `BUS_STREAM_REPLICAS` copies,
//!   work-queue retention (a message leaves when it is acknowledged),
//!   `BUS_STREAM_MAX_BYTES`, and discard `new`: a full queue refuses the
//!   next write (its relay answers `OK false "error: …"` and the app sends
//!   again) and never drops an event it took. No age of the stream: each
//!   message has its own (`Nats-TTL`), a job `BUS_STREAM_MAX_AGE_SECS`, a
//!   deleted id the rest of its event's life;
//! - a deleted id ([`Bus::gone`]) is an empty message on the gone subject
//!   of the id in **every** stream, which no consumer takes. Every submit
//!   says it expects that subject of its own stream empty
//!   (`Nats-Expected-Last-Subject-Sequence` 0 of
//!   `Nats-Expected-Last-Subject-Sequence-Subject`): JetStream refuses the
//!   event of a deleted id, and checks this before its window of duplicates
//!   (NATS 2.11 and later; measured on 2.15.3). The routing key of a kind 5
//!   and of its target can differ, so the id is told to every stream, not
//!   to the one of the deletion's part;
//! - per part `p`, the durable pull consumer `<consumer>_<p>` on its
//!   subject: explicit acks, `BUS_ACK_WAIT_MS`, and `max_ack_pending`
//!   `BUS_WINDOW`: up to that many jobs of the part are out at once, to
//!   whichever writers pull it, and each is acknowledged on its own (a
//!   work queue refuses `AckAll`); an acknowledgement is a plain publish,
//!   no reply awaited. A dead writer's jobs come again after the ack wait;
//!   a job dropped by a living one comes again at once (`-NAK`). While a
//!   job is in hand (the store down, the writer retrying, a deletion
//!   waiting for its part) the bus tells JetStream it is in progress, so it
//!   is not given to another writer meanwhile;
//! - [`Bus::settled`] asks the stream for the first message of the part's
//!   subject: acknowledged messages leave a work queue, so none before the
//!   one asked of means every job before it is done;
//! - `max_deliver` of the consumer is `BUS_MAX_DELIVER` + 1: the bus itself
//!   takes the delivery past `BUS_MAX_DELIVER`, terminates it (`+TERM`),
//!   logs it as an error and answers its relay `Refused("error: …")`, so a
//!   poisoned event never holds its part for longer than its deliveries;
//! - the presence beats kept for every relay (`PRESENCE_SHARED`): the
//!   stream `PRESENCE_STREAM` in memory on `<presence>.<pubkey>.<kind>.<d>`,
//!   one message a subject, each with its own TTL, the oldest dropped when
//!   full; a beat is a plain publish to it, a question one batched direct
//!   get (`multi_last`) of all its authors;
//! - the answers: `<ack>.<relay>`, several in one message when they come
//!   together (one task of the writer sends them, then the acknowledgements);
//!   the live events: `<live>.e.…` (`crate::subject`), heard by `serve` on a
//!   connection of its own (`crate::live`), or through this client where
//!   the server asks TLS;
//! - with more than one region (`REGION_NAME`, spec/cluster.md 2.2, 2.5),
//!   each its own JetStream domain: the presence stream also sources the
//!   presence stream of every other region (`$JS.<domain>.API`), and a
//!   lookup asks the beats of every region at once (the region's token of
//!   the subjects a wildcard); the outbox `REGION_OUT_STREAM` in file takes
//!   each kind 5 of this region (`<out>.del`, the event) and each id its
//!   writers deleted (`<out>.gone.<id>`, empty, `Vrelay-Gone-Until` and the
//!   rest of its life as its TTL), before the job is acknowledged; the
//!   inbox `REGION_IN_STREAM`, of no subject of its own, sources the
//!   outbox of every other region, and its one durable pull consumer
//!   (`REGION_IN_CONSUMER`) gives the writers [`crate::RemoteJob`]s, held
//!   and acknowledged as the jobs of a part are. One region makes none of
//!   these, and a stream or a lookup is what it was;
//! - with other regions, `serve` publishes the beat of its region on
//!   `<REGION_BEAT_PREFIX>.<region>` ([`Bus::beat`], a plain publish) and
//!   hears those of the peers on the live side, from its first `live`
//!   (`crate::regions`); one region publishes and hears none.
//!
//! Every reply of NATS to this program comes to its own inbox prefix
//! (`BUS_INBOX_PREFIX` and the mode), so a user of one mode cannot read the
//! replies of another (spec/security.md 4.2).
//!
//! A change of `BUS_STREAMS` or `BUS_PARTITIONS` on a running network: the
//! subjects of a part depend on both, so `setup` first looks for jobs
//! queued on a subject the new settings give no consumer in that stream,
//! and refuses with their count while there are any (stop every `serve`,
//! let the writers of the settings before drain them, migrate again). A
//! part that stays where it was keeps its jobs (more parts in one stream,
//! say). A stream the settings make anew gets a copy of every deleted id
//! of the streams there before (with what is left of its term) before it
//! is told complete in its metadata; a stream of the settings before is
//! removed only then, and only empty of jobs.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_nats::header::{NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, NATS_MESSAGE_ID, NATS_MESSAGE_TTL};
use async_nats::jetstream::consumer::pull::{self, Stream as PullStream};
use async_nats::jetstream::consumer::{AckPolicy, Consumer, DeliverPolicy};
use async_nats::jetstream::context::PublishErrorKind;
use async_nats::jetstream::message::AckKind;
use async_nats::jetstream::stream::{self, DiscardPolicy, RawMessageErrorKind, RetentionPolicy, StorageType};
use async_nats::jetstream::{self, Context};
use async_nats::{Client, ConnectOptions, HeaderMap, Subscriber};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::{try_join_all, BoxFuture};
use futures_util::stream::{abortable, AbortHandle, Abortable, SelectAll};
use futures_util::{StreamExt, TryStreamExt};
use tokio::sync::{mpsc, oneshot, watch, Mutex};
use tracing::{error, warn};
use vrelay_proto::{Event, EventId, LiveKey, PubKey};

use crate::dedup::Seen;
use crate::live::LiveConn;
use crate::regions::{BeatId, RegionWatch, BEAT_HEADER};
use crate::wire::{decode_acks, push_ack, FROM_HEADER, UNTIL_HEADER};
use crate::{
    subject, words, Ack, Bus, BusError, Done, Gaps, GoneNotice, Job, JobInfo, Outcome, Regions, RelayName, Remote, RemoteJob, Settings, SharedPresence, Told,
    Submit,
};

/// The header that names the subject `Nats-Expected-Last-Subject-Sequence`
/// is about (NATS 2.11).
const EXPECTED_SUBJECT: &str = "Nats-Expected-Last-Subject-Sequence-Subject";

/// The key of a stream's metadata that tells whether it has every deleted
/// id of the streams before it, and its two values.
const GONE_STATE: &str = "vrelay_gone";
const COPYING: &str = "copying";
const COMPLETE: &str = "complete";

fn down(e: impl std::fmt::Display) -> BusError {
    BusError::Unavailable(e.to_string())
}

/// The most names a listing of JetStream (streams, the subjects of a
/// stream, its deleted ids) is read to: a server that pages for ever does
/// not hold `migrate` in a loop nor fill its memory. Far above a real
/// queue (its deleted ids live `BUS_GONE_KEEP_DAYS` at most).
const MAX_LISTED: usize = 1 << 24;

fn too_many(n: usize, what: &str) -> Result<(), BusError> {
    if n > MAX_LISTED {
        return Err(BusError::Other(format!("NATS lists more than {MAX_LISTED} {what}: refused, it is no queue of ours")));
    }
    Ok(())
}

/// A life as `Nats-TTL` reads it: whole seconds, at least one; `never`.
fn ttl_text(term: Option<Duration>) -> String {
    match term {
        Some(t) => format!("{}s", t.as_secs().max(1)),
        None => "never".into(),
    }
}

/// The stream of the presence beats kept for every relay: in memory, the
/// last message of each subject (an address) and no more, each with its own
/// TTL (the rest of the beat's life), the oldest dropped when full, and read
/// by any server that has it (direct get).
fn presence_config(p: &SharedPresence) -> stream::Config {
    // Of more than one region: the beats of the others too, each region's
    // under its own subjects (spec/cluster.md 2.2, change 5), and only
    // those: its stream holds ours as well, sourced, and taking them back
    // is a loop that never ends (NATS 2.15.3 does not stop it).
    let sources = (!p.sources.is_empty()).then(|| {
        p.sources.iter().map(|r| stream::Source { filter_subject: Some(format!("{}.>", r.prefix)), ..source_of(r) }).collect()
    });
    stream::Config {
        sources,
        name: p.stream.clone(),
        subjects: vec![format!("{}.>", p.prefix)],
        retention: RetentionPolicy::Limits,
        storage: StorageType::Memory,
        num_replicas: p.replicas,
        max_messages_per_subject: 1,
        max_age: p.lifetime,
        allow_message_ttl: true,
        allow_direct: true,
        max_bytes: i64::try_from(p.max_bytes).unwrap_or(i64::MAX),
        discard: DiscardPolicy::Old,
        ..Default::default()
    }
}

/// What of a presence stream `got` is not as `want` ([`presence_config`]):
/// first the fields that change where the beats go, where they come from,
/// what it takes or who reads it (a stream made by a hostile holder of
/// serve's credential: republished elsewhere, sourced from elsewhere, kept
/// on disk, other subjects); then the limits the settings give, which
/// `migrate` brings back.
fn presence_differs(want: &stream::Config, got: &stream::Config) -> (Vec<&'static str>, Vec<&'static str>) {
    let sources = |c: &stream::Config| {
        let mut v: Vec<(String, Option<String>, Option<String>)> = c
            .sources
            .iter()
            .flatten()
            .map(|s| (s.name.clone(), s.filter_subject.clone().filter(|f| !f.is_empty()), s.external.as_ref().map(|e| e.api_prefix.clone())))
            .collect();
        v.sort();
        v
    };
    let mut bad = Vec::new();
    let mut check = |differs: bool, name: &'static str| {
        if differs {
            bad.push(name);
        }
    };
    check(got.subjects != want.subjects, "subjects");
    check(sources(got) != sources(want), "sources");
    check(got.sources.iter().flatten().any(|s| !s.subject_transforms.is_empty() || s.external.as_ref().is_some_and(|e| e.delivery_prefix.as_deref().is_some_and(|d| !d.is_empty()))), "sources");
    check(got.mirror.is_some(), "mirror");
    check(got.republish.is_some(), "republish");
    check(got.subject_transform.is_some(), "subject_transform");
    check(got.storage != want.storage, "storage");
    check(got.retention != want.retention, "retention");
    check(got.max_messages_per_subject != want.max_messages_per_subject, "max_messages_per_subject");
    check(got.allow_direct != want.allow_direct || got.mirror_direct, "allow_direct");
    check(got.sealed, "sealed");
    bad.dedup();
    let mut stale = Vec::new();
    for (differs, name) in [
        (got.max_bytes != want.max_bytes, "max_bytes"),
        (got.max_age != want.max_age, "max_age"),
        (got.num_replicas != want.num_replicas, "num_replicas"),
        (got.discard != want.discard, "discard"),
        (got.allow_message_ttl != want.allow_message_ttl, "allow_message_ttl"),
    ] {
        if differs {
            stale.push(name);
        }
    }
    (bad, stale)
}

/// A stream of another region as a source: through the API of its domain,
/// no prefix of delivery (spec/cluster.md 2.2, tried with 2.15.3).
fn source_of(r: &Remote) -> stream::Source {
    stream::Source {
        name: r.stream.clone(),
        external: Some(stream::External { api_prefix: r.api(), delivery_prefix: None }),
        ..Default::default()
    }
}

/// The outbox of this region's deletions: in file, its own age and each
/// gone notice its TTL; full, it refuses (the deletion is tried again).
fn out_config(s: &Settings, r: &Regions) -> stream::Config {
    stream::Config {
        name: r.out_stream.clone(),
        subjects: vec![format!("{}.>", r.out_prefix)],
        retention: RetentionPolicy::Limits,
        storage: StorageType::File,
        num_replicas: s.replicas,
        max_age: r.max_age,
        allow_message_ttl: true,
        max_bytes: i64::try_from(r.max_bytes).unwrap_or(i64::MAX),
        max_message_size: i32::try_from(s.max_message_bytes).unwrap_or(i32::MAX),
        discard: DiscardPolicy::New,
        duplicate_window: s.duplicate_window,
        ..Default::default()
    }
}

/// The inbox of this region: no subject of its own, the outbox of every
/// other region sourced (their subjects and headers as they were, the
/// TTLs too); full, its oldest go.
fn in_config(s: &Settings, r: &Regions) -> stream::Config {
    stream::Config {
        name: r.in_stream.clone(),
        sources: Some(r.peers.iter().map(source_of).collect()),
        retention: RetentionPolicy::Limits,
        storage: StorageType::File,
        num_replicas: s.replicas,
        max_age: r.max_age,
        allow_message_ttl: true,
        max_bytes: i64::try_from(r.max_bytes).unwrap_or(i64::MAX),
        discard: DiscardPolicy::Old,
        duplicate_window: s.duplicate_window,
        ..Default::default()
    }
}

/// The status of the end of a batch of a direct get (`204 EOB`), and of
/// none found (`404`).
const END_OF_BATCH: u16 = 204;
const NOT_FOUND: u16 = 404;

/// The last message of each of `subjects` in `stream`, by one batched
/// direct get (NATS 2.11, ADR-31: `multi_last`), at most `most`.
async fn last_of(client: &Client, stream: &str, subjects: Vec<String>, most: usize) -> Result<Vec<Bytes>, BusError> {
    let inbox = client.new_inbox();
    let mut sub = client.subscribe(inbox.clone()).await.map_err(down)?;
    let body = serde_json::json!({ "multi_last": subjects, "batch": most });
    client
        .publish_with_reply(format!("$JS.API.DIRECT.GET.{stream}"), inbox, body.to_string().into())
        .await
        .map_err(down)?;
    let mut out = Vec::new();
    while let Some(m) = sub.next().await {
        match m.status.map(|s| s.as_u16()) {
            // No more than asked, whatever a server sends (each message is
            // bounded by its max_payload, the time by the caller's).
            None if out.len() >= most => break,
            None => out.push(m.payload),
            Some(END_OF_BATCH) | Some(NOT_FOUND) => break,
            Some(other) => return Err(BusError::Unavailable(format!("a direct get of {stream}: {other} {:?}", m.description))),
        }
    }
    Ok(out)
}

/// The bus on NATS.
pub struct NatsBus {
    s: Arc<Settings>,
    client: Client,
    js: Context,
    gaps: Arc<watch::Sender<Gaps>>,
    /// The live side, made by the first `live`, `listen` or `listen_all`.
    live_side: tokio::sync::OnceCell<LiveSide>,
    /// The live side is the client's: its reconnects are gaps of the live bus.
    live_by_client: Arc<AtomicBool>,
    /// The side of a writer, made by its first `jobs`.
    writer: OnceLock<WriterSide>,
    /// The beats of the other regions, heard from the first `live`
    /// (spec/cluster.md 2.6); never with one region.
    watch: Arc<OnceLock<Arc<RegionWatch>>>,
    /// The stream of the presence found other than `migrate` makes it
    /// ([`Bus::keep_presence`]): no beat is kept in it or read from it.
    presence_bad: AtomicBool,
    /// Who beats ([`BeatId`]): a name drawn at the connect, the session of
    /// the client (one more at each reconnect), the beats sent.
    sender: u64,
    epoch: Arc<AtomicU64>,
    beats_sent: AtomicU64,
}

/// A name of a sender of beats: drawn by the hasher's random keys of this
/// process, never 0.
fn draw_sender() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(crate::unix_ms());
    h.write_u32(std::process::id());
    h.finish().max(1)
}

/// How a relay hears the live subjects: on a connection of its own
/// (`crate::live`), or, where that connection is refused (a server that
/// asks TLS), through the client of NATS, a subscription each.
enum LiveSide {
    Own(LiveConn),
    Client {
        /// The live subscriptions, by subject.
        listened: Mutex<HashMap<String, AbortHandle>>,
        to_pump: mpsc::UnboundedSender<LiveCmd>,
    },
}

enum LiveCmd {
    Add(Vec<Abortable<Subscriber>>),
    Out(mpsc::Sender<Arc<Event>>),
}

impl NatsBus {
    /// Connects to the servers of `s`. The client reconnects by itself for
    /// ever; each time it comes back [`Gaps::reconnects`] grows.
    pub async fn connect(s: Settings) -> Result<NatsBus, BusError> {
        let prefixes = [&s.queue_prefix, &s.ack_prefix, &s.live_prefix];
        for (i, a) in prefixes.iter().enumerate() {
            for b in &prefixes[i + 1..] {
                if a == b || a.starts_with(&format!("{b}.")) || b.starts_with(&format!("{a}.")) {
                    return Err(BusError::Other(format!("the subjects of the bus overlap: {a} and {b}")));
                }
            }
        }
        let gaps = Arc::new(watch::channel(Gaps::default()).0);
        // A .creds file, or a name and a password (the compose stack's NATS), or none.
        let opts = match (&s.credentials, &s.password) {
            (Some(c), _) => ConnectOptions::with_credentials(c.expose()).map_err(|e| BusError::Other(format!("the credentials of NATS: {e}")))?,
            (None, Some(p)) => ConnectOptions::with_user_and_password(s.username.clone(), p.expose().to_string()),
            (None, None) => ConnectOptions::new(),
        };
        // The replies of NATS to this mode only (spec/cluster.md 3, change 8).
        let opts = if s.inbox.is_empty() { opts } else { opts.custom_inbox_prefix(&s.inbox) };
        let lost = Arc::new(AtomicBool::new(false));
        let lost_at = Arc::new(AtomicU64::new(0));
        let live_by_client = Arc::new(AtomicBool::new(false));
        let watch: Arc<OnceLock<Arc<RegionWatch>>> = Arc::new(OnceLock::new());
        let epoch = Arc::new(AtomicU64::new(0));
        let held: Arc<OnceLock<Client>> = Arc::new(OnceLock::new());
        let (g, by_client, w, ep, hc) = (gaps.clone(), live_by_client.clone(), watch.clone(), epoch.clone(), held.clone());
        let opts = opts.connection_timeout(s.connect_timeout).ping_interval(s.ping).name("vrelay").event_callback(move |event| {
            let (g, lost, lost_at, by_client, w, ep, held) = (g.clone(), lost.clone(), lost_at.clone(), by_client.clone(), w.clone(), ep.clone(), hc.clone());
            async move {
                match event {
                    async_nats::Event::Disconnected => {
                        if !lost.swap(true, Ordering::SeqCst) {
                            lost_at.store(crate::unix_ms(), Ordering::SeqCst);
                        }
                        // The beats come by this client where the live side does.
                        if let (true, Some(w)) = (by_client.load(Ordering::SeqCst), w.get()) {
                            w.lost();
                        }
                        vrelay_config::rare!(warn, "the connection to NATS is lost");
                    }
                    async_nats::Event::Connected => {
                        if lost.swap(false, Ordering::SeqCst) {
                            // A new session: what this client had in flight
                            // is lost, and its beats tell the peers so.
                            ep.fetch_add(1, Ordering::SeqCst);
                            if by_client.load(Ordering::SeqCst) {
                                let from = lost_at.load(Ordering::SeqCst);
                                let mut told = 0;
                                g.send_modify(|g| {
                                    g.told(true, from);
                                    told = g.reconnects;
                                });
                                if let Some(w) = w.get() {
                                    w.back(from);
                                }
                                // The client sends its subscriptions again first:
                                // a flush after them answered, the server holds them.
                                if let Some(c) = held.get().cloned() {
                                    let g = g.clone();
                                    tokio::spawn(async move {
                                        if c.flush().await.is_ok() {
                                            g.send_modify(|g| {
                                                g.resubscribed = g.resubscribed.max(told);
                                                g.resubscribed_ms = crate::unix_ms();
                                            });
                                        }
                                    });
                                }
                                warn!("the connection to NATS is back: the subscriptions catch up on what was missed");
                            } else {
                                // Not a gap of the live side (its own connection), but
                                // the writers' answers of meanwhile are lost: their
                                // events wait, unanswered, and a resend is a duplicate.
                                g.send_modify(|g| g.answers_lost += 1);
                                warn!("the connection to NATS is back: answers of the writers sent meanwhile are lost, the events that wait are looked for in the store");
                            }
                        }
                    }
                    async_nats::Event::SlowConsumer(sid) => {
                        // A live subscription only where the live side is the
                        // client's; else the answers of the writers.
                        if by_client.load(Ordering::SeqCst) {
                            g.send_modify(|g| {
                                g.told(false, crate::unix_ms());
                            });
                        }
                        vrelay_config::rare!(warn, sid, "a subscription of NATS is slower than the bus: a message is lost");
                    }
                    // Every client of this program ends so when it is let go
                    // (the connection of `setup`, a start, a stop): no news.
                    async_nats::Event::Closed => tracing::debug!("a connection to NATS closed"),
                    other => vrelay_config::rare!(warn, "NATS: {other}"),
                }
            }
        });
        let client = opts.connect(s.servers.as_slice()).await.map_err(down)?;
        let _ = held.set(client.clone());
        let js = jetstream::ContextBuilder::new().timeout(s.publish_timeout).build(client.clone());
        let s = Arc::new(s);
        Ok(NatsBus {
            s,
            client,
            js,
            gaps,
            live_side: tokio::sync::OnceCell::new(),
            live_by_client,
            writer: OnceLock::new(),
            watch,
            presence_bad: AtomicBool::new(false),
            sender: draw_sender(),
            epoch,
            beats_sent: AtomicU64::new(0),
        })
    }

    /// Makes the streams of the queue and the consumer of every part, or
    /// brings them to the settings (see the module for a change of the
    /// number of streams or parts). The same call again changes nothing.
    pub async fn setup(&self) -> Result<(), BusError> {
        let s = &self.s;
        let before = self.queue_streams().await?;
        let wanted = s.stream_names();
        let stranded = self.stranded(&before).await?;
        if !stranded.is_empty() {
            return Err(BusError::Other(format!(
                "the queue holds jobs that BUS_STREAMS={} and BUS_PARTITIONS={} would leave without a writer ({}): \
                 stop every `vrelay serve`, let the writers of the settings before drain the queue, then migrate again",
                s.streams,
                s.partitions,
                stranded.join(", ")
            )));
        }
        for (n, name) in (0..).zip(&wanted) {
            let state = if before.contains(name) {
                let info = self.js.get_stream(name).await.map_err(down)?;
                info.cached_info().config.metadata.get(GONE_STATE).cloned().unwrap_or_else(|| COMPLETE.into())
            } else if before.is_empty() {
                COMPLETE.into()
            } else {
                // New beside streams of other settings: their deleted ids first.
                COPYING.into()
            };
            let made = |e: &dyn std::fmt::Display| BusError::Other(format!("the stream {name}: {e}"));
            self.js.create_or_update_stream(self.stream_config(n, &state)).await.map_err(|e| made(&e))?;
            if state == COPYING {
                let copied = self.copy_gone(n, &before).await?;
                self.js.update_stream(self.stream_config(n, COMPLETE)).await.map_err(|e| made(&e))?;
                warn!(stream = %name, copied, "a new stream of the queue: the deleted ids of the streams before are copied into it");
            }
        }
        for name in before.iter().filter(|b| !wanted.contains(b)) {
            let left = self.job_counts(name).await?;
            let jobs: usize = left.iter().map(|(_, n)| n).sum();
            if jobs > 0 {
                return Err(BusError::Other(format!(
                    "the stream {name} of the settings before got {jobs} jobs meanwhile: stop every `vrelay serve` of those settings, \
                     let their writers drain it, then migrate again"
                )));
            }
            self.js.delete_stream(name).await.map_err(|e| BusError::Other(format!("the stream {name}: {e}")))?;
            warn!(stream = %name, "a stream of the queue of the settings before, empty: removed");
        }
        for (n, name) in (0..).zip(&wanted) {
            let stream = self.js.get_stream(name).await.map_err(down)?;
            for part in (0..s.partitions).filter(|p| s.stream_of(*p) == n) {
                let config = pull::Config {
                    durable_name: Some(s.part_consumer(part)),
                    filter_subject: s.part_subject(part),
                    deliver_policy: DeliverPolicy::All,
                    ack_policy: AckPolicy::Explicit,
                    ack_wait: s.ack_wait,
                    max_deliver: i64::from(s.max_deliver) + 1,
                    max_ack_pending: i64::from(s.window.max(1)),
                    ..Default::default()
                };
                if stream.create_consumer(config.clone()).await.is_err() {
                    stream
                        .update_consumer(config)
                        .await
                        .map_err(|e| BusError::Other(format!("the consumer {}: {e}", s.part_consumer(part))))?;
                }
            }
            // The consumers of parts this stream holds no more (their
            // subjects are empty: `stranded` said so).
            let names: Vec<String> = stream.consumer_names().filter_map(|r| async move { r.ok() }).collect().await;
            let prefix = format!("{}_", s.consumer);
            for c in names {
                let Some(part) = c.strip_prefix(&prefix).and_then(|p| p.parse::<u32>().ok()) else { continue };
                if part >= s.partitions || s.stream_of(part) != n {
                    stream.delete_consumer(&c).await.map_err(|e| BusError::Other(format!("the consumer {c}: {e}")))?;
                    warn!(consumer = %c, stream = %name, "a consumer of a part the settings put elsewhere: removed");
                }
            }
        }
        if let Some(p) = &s.presence {
            self.js
                .create_or_update_stream(presence_config(p))
                .await
                .map_err(|e| BusError::Other(format!("the stream {}: {e}", p.stream)))?;
        }
        if let Some(r) = &s.regions {
            self.setup_regions(r).await?;
        }
        Ok(())
    }

    /// The outbox of this region and, with other regions, its inbox and
    /// the consumer of its writers.
    async fn setup_regions(&self, r: &Regions) -> Result<(), BusError> {
        let s = &self.s;
        let made = |name: &str, e: &dyn std::fmt::Display| BusError::Other(format!("the stream {name}: {e}"));
        self.js.create_or_update_stream(out_config(s, r)).await.map_err(|e| made(&r.out_stream, &e))?;
        if r.peers.is_empty() {
            return Ok(());
        }
        self.js.create_or_update_stream(in_config(s, r)).await.map_err(|e| made(&r.in_stream, &e))?;
        let config = pull::Config {
            durable_name: Some(r.in_consumer.clone()),
            deliver_policy: DeliverPolicy::All,
            ack_policy: AckPolicy::Explicit,
            ack_wait: s.ack_wait,
            max_deliver: i64::from(s.max_deliver) + 1,
            max_ack_pending: i64::from(s.window.max(1)),
            ..Default::default()
        };
        let stream = self.js.get_stream(&r.in_stream).await.map_err(down)?;
        if stream.create_consumer(config.clone()).await.is_err() {
            stream.update_consumer(config).await.map_err(|e| BusError::Other(format!("the consumer {}: {e}", r.in_consumer)))?;
        }
        Ok(())
    }

    /// The config of stream `n`; `gone` is the state of its deleted ids.
    fn stream_config(&self, n: u32, gone: &str) -> stream::Config {
        let s = &self.s;
        stream::Config {
            name: s.stream_name(n),
            subjects: vec![s.job_subjects(n), s.gone_subjects(n)],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,
            num_replicas: s.replicas,
            // Each message has its own life (see the module).
            max_age: Duration::ZERO,
            allow_message_ttl: true,
            max_bytes: i64::try_from(s.stream_max_bytes()).unwrap_or(i64::MAX),
            max_message_size: i32::try_from(s.max_message_bytes).unwrap_or(i32::MAX),
            discard: DiscardPolicy::New,
            duplicate_window: s.duplicate_window,
            metadata: HashMap::from([(GONE_STATE.to_string(), gone.to_string())]),
            ..Default::default()
        }
    }

    /// The streams of this queue there now, of these settings or others:
    /// `BUS_STREAM` and `BUS_STREAM_<n>`.
    async fn queue_streams(&self) -> Result<Vec<String>, BusError> {
        let base = self.s.stream.clone();
        let mut names = self.js.stream_names();
        let (mut out, mut listed) = (Vec::new(), 0usize);
        while let Some(name) = names.next().await {
            let name = name.map_err(down)?;
            listed += 1;
            too_many(listed, "streams")?;
            let numbered = name
                .strip_prefix(base.as_str())
                .and_then(|r| r.strip_prefix('_'))
                .is_some_and(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_digit()));
            if name == base || numbered {
                out.push(name);
            }
        }
        out.sort();
        Ok(out)
    }

    /// The jobs a stream holds, by subject.
    async fn job_counts(&self, name: &str) -> Result<Vec<(String, usize)>, BusError> {
        let stream = self.js.get_stream(name).await.map_err(down)?;
        let gone = format!("{}.gone.", self.s.queue_prefix);
        let (mut out, mut listed) = (Vec::new(), 0usize);
        for filter in stream.cached_info().config.subjects.iter().filter(|f| !f.starts_with(&gone)) {
            let mut subjects = stream.info_with_subjects(filter).await.map_err(down)?;
            while let Some(next) = subjects.next().await {
                let (subject, n) = next.map_err(down)?;
                listed += 1;
                too_many(listed, "subjects of a stream")?;
                if n > 0 {
                    out.push((subject, n));
                }
            }
        }
        Ok(out)
    }

    /// The jobs of `before` on a subject the settings give no consumer in
    /// the same stream: "`<n>` in `<subject>` of `<stream>`".
    async fn stranded(&self, before: &[String]) -> Result<Vec<String>, BusError> {
        let s = &self.s;
        let mut out = Vec::new();
        for name in before {
            for (subject, n) in self.job_counts(name).await? {
                let part = subject.rsplit('.').next().and_then(|p| p.parse::<u32>().ok());
                let kept = part.is_some_and(|p| p < s.partitions && s.part_subject(p) == subject && s.stream_name(s.stream_of(p)) == *name);
                if !kept {
                    out.push(format!("{n} in {subject} of {name}"));
                }
            }
        }
        Ok(out)
    }

    /// Copies every deleted id of the streams `from` (but stream `n`
    /// itself) into stream `n`, each with what is left of its term.
    async fn copy_gone(&self, n: u32, from: &[String]) -> Result<usize, BusError> {
        let s = &self.s;
        let target = s.stream_name(n);
        let mut ids: HashMap<EventId, Option<Duration>> = HashMap::new();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        for name in from.iter().filter(|f| **f != target) {
            let stream = self.js.get_stream(name).await.map_err(down)?;
            let mut subjects = stream.info_with_subjects(format!("{}.gone.>", s.queue_prefix)).await.map_err(down)?;
            let mut found = Vec::new();
            while let Some(next) = subjects.next().await {
                found.push(next.map_err(down)?.0);
                too_many(found.len(), "deleted ids of a stream")?;
            }
            for subject in found {
                let Some(id) = subject.rsplit('.').next().and_then(EventId::from_hex) else { continue };
                let m = match stream.get_last_raw_message_by_subject(&subject).await {
                    Ok(m) => m,
                    Err(e) if matches!(e.kind(), RawMessageErrorKind::NoMessageFound) => continue,
                    Err(e) => return Err(down(e)),
                };
                let born = Duration::from_nanos(u64::try_from(m.time.unix_timestamp_nanos()).unwrap_or(0));
                let left = match m.headers.get(NATS_MESSAGE_TTL).map(|v| v.as_str().to_string()) {
                    Some(t) => match t.strip_suffix('s').and_then(|n| n.parse::<u64>().ok()) {
                        // `+` of two Durations panics past their range: a TTL
                        // of a header is a number of anyone's.
                        Some(secs) => match born.checked_add(Duration::from_secs(secs)).unwrap_or(Duration::MAX).checked_sub(now) {
                            Some(left) if !left.is_zero() => Some(left),
                            _ => continue,
                        },
                        None => None,
                    },
                    None => None,
                };
                let longer = match ids.get(&id) {
                    None => true,
                    Some(None) => false,
                    Some(Some(had)) => left.is_none_or(|l| l > *had),
                };
                if longer {
                    ids.insert(id, left);
                }
            }
        }
        for (id, left) in &ids {
            self.gone_in(n, id, *left).await?;
        }
        Ok(ids.len())
    }

    /// Tells stream `n` a deleted id.
    async fn gone_in(&self, n: u32, id: &EventId, term: Option<Duration>) -> Result<(), BusError> {
        // Never for ever: an event kept for ever has a mark of `BUS_GONE_KEEP_DAYS`.
        let term = Some(term.map_or(self.s.gone_keep, |t| t.min(self.s.gone_keep)));
        let mut headers = HeaderMap::new();
        // Told again within the window (a job tried again): one message.
        headers.insert(NATS_MESSAGE_ID, format!("gone.{}", id.hex().as_str()).as_str());
        headers.insert(NATS_MESSAGE_TTL, ttl_text(term).as_str());
        self.js
            .publish_with_headers(self.s.gone_subject(n, id), headers, bytes::Bytes::new())
            .await
            .map_err(down)?
            .await
            .map_err(|e| {
                let text = e.to_string();
                if text.contains("maximum bytes") || text.contains("maximum messages") {
                    BusError::Other(words::QUEUE_FULL.into())
                } else {
                    BusError::Unavailable(text)
                }
            })?;
        Ok(())
    }

    /// Removes the streams and their consumers: for the tests and the bench.
    pub async fn remove(&self) -> Result<(), BusError> {
        for name in self.queue_streams().await? {
            self.js.delete_stream(&name).await.map_err(down)?;
        }
        if let Some(p) = &self.s.presence {
            let _ = self.js.delete_stream(&p.stream).await;
        }
        if let Some(r) = &self.s.regions {
            let _ = self.js.delete_stream(&r.out_stream).await;
            let _ = self.js.delete_stream(&r.in_stream).await;
        }
        Ok(())
    }

    /// The client, for the counters of the admin crate.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The side of a writer: its outbox and the jobs in its hands.
    fn writer_side(&self) -> &WriterSide {
        self.writer.get_or_init(|| {
            let (outbox, rx) = mpsc::unbounded_channel();
            let (flushes, flush_rx) = mpsc::unbounded_channel();
            tokio::spawn(outbox_task(rx, flush_rx, self.client.clone(), self.s.clone()));
            // A slot a part, and one more for the inbox of the region.
            let slots = (0..=self.s.partitions).map(|_| StdMutex::new(HashMap::new())).collect();
            let in_hand = Arc::new(InHand { slots, next: AtomicU64::new(0) });
            tokio::spawn(heartbeats(Arc::downgrade(&in_hand), self.s.ack_wait / 3));
            WriterSide { outbox, in_hand, flushes }
        })
    }
}

#[async_trait]
impl Bus for NatsBus {
    async fn submit(&self, event: &Event, from: &RelayName) -> Result<Submit, BusError> {
        let part = event.routing_key().part(self.s.partitions);
        let mut headers = HeaderMap::new();
        headers.insert(NATS_MESSAGE_ID, event.id().hex().as_str());
        headers.insert(FROM_HEADER, from.0.as_ref());
        headers.insert(NATS_MESSAGE_TTL, ttl_text(Some(self.s.max_age)).as_str());
        // Refused when the id is among the deleted ones (of its own stream:
        // every stream holds every deleted id).
        headers.insert(NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, "0");
        headers.insert(EXPECTED_SUBJECT, self.s.gone_subject(self.s.stream_of(part), event.id()).as_str());
        let ack = self
            .js
            .publish_with_headers(self.s.part_subject(part), headers, event.json_bytes().clone())
            .await
            .map_err(down)?
            .await;
        match ack {
            // The queue has it from an earlier submit: its job answers the
            // relay that took it first.
            Ok(ack) if ack.duplicate => Ok(Submit::Duplicate),
            Ok(_) => Ok(Submit::Queued),
            Err(e) if e.kind() == PublishErrorKind::WrongLastSequence => Ok(Submit::Deleted),
            Err(e) => {
                let text = e.to_string();
                if text.contains("maximum bytes") || text.contains("maximum messages") {
                    Err(BusError::Other(words::QUEUE_FULL.into()))
                } else {
                    Err(BusError::Unavailable(text))
                }
            }
        }
    }

    async fn gone(&self, id: &EventId, term: Option<Duration>) -> Result<(), BusError> {
        // Every stream: the event may come back to any part.
        try_join_all((0..self.s.streams.max(1)).map(|n| self.gone_in(n, id, term))).await?;
        Ok(())
    }

    async fn acks(&self, me: &RelayName) -> Result<mpsc::Receiver<Ack>, BusError> {
        let mut sub = self.client.subscribe(subject::ack(&self.s.ack_prefix, &me.0)).await.map_err(down)?;
        let (tx, rx) = mpsc::channel(self.s.queue_events);
        tokio::spawn(async move {
            while let Some(m) = sub.next().await {
                match decode_acks(&m.payload) {
                    Some(acks) => {
                        for ack in acks {
                            if tx.send(ack).await.is_err() {
                                return;
                            }
                        }
                    }
                    None => vrelay_config::rare!(warn, subject = %m.subject, "an answer of the queue that does not read"),
                }
            }
        });
        Ok(rx)
    }

    async fn publish_live(&self, event: &Event) -> Result<(), BusError> {
        let payload = event.json_bytes().clone();
        for subject in subject::published(&self.s.live_prefix, self.s.live_origin, event, self.s.max_indexed) {
            self.client.publish(subject, payload.clone()).await.map_err(down)?;
        }
        Ok(())
    }

    async fn remember(&self, event: &Event, until: u64) -> Result<(), BusError> {
        let Some(p) = &self.s.presence else { return Ok(()) };
        if self.presence_bad.load(Ordering::SeqCst) {
            return Err(BusError::Other(format!("the stream {} of the presence is not the one migrate makes: not used", p.stream)));
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        let mut headers = HeaderMap::new();
        headers.insert(NATS_MESSAGE_TTL, ttl_text(Some(Duration::from_secs(until.saturating_sub(now)))).as_str());
        // A plain publish: the stream takes it, no word awaited (a beat
        // lost is renewed by the next).
        self.client.publish_with_headers(subject::presence(&p.prefix, event), headers, event.json_bytes().clone()).await.map_err(down)
    }

    async fn keep_presence(&self) -> Result<bool, BusError> {
        let Some(p) = &self.s.presence else { return Ok(false) };
        match self.js.get_stream(&p.stream).await {
            Ok(stream) => {
                // There: as `migrate` makes it? Anyone with the rights of serve
                // may have made it first (after a restart of NATS), and NATS
                // cannot hold a CREATE to one config: this look is the guard.
                let got = &stream.cached_info().config;
                let (bad, stale) = presence_differs(&presence_config(p), got);
                if !bad.is_empty() {
                    self.presence_bad.store(true, Ordering::SeqCst);
                    error!(
                        stream = %p.stream, fields = ?bad,
                        "the stream of the presence is not the one migrate makes (it sends the beats elsewhere, takes them from elsewhere or keeps them where it should not): \
                         not used until it is; delete it and run `vrelay migrate`, and find who made it"
                    );
                    return Err(BusError::Other(format!("the stream {} of the presence differs in {bad:?}: not used", p.stream)));
                }
                self.presence_bad.store(false, Ordering::SeqCst);
                if !stale.is_empty() {
                    vrelay_config::rare!(warn, stream = %p.stream, fields = ?stale, "the stream of the presence has limits other than the settings: `vrelay migrate` brings them");
                }
                return Ok(false);
            }
            Err(e) if e.to_string().contains("not found") => {}
            Err(e) => return Err(down(e)),
        }
        // Gone with a restart of its NATS (memory): made as `migrate` makes it.
        self.js.create_stream(presence_config(p)).await.map_err(|e| {
            BusError::Other(format!(
                "the stream {} of the presence is not there and could not be made ({e}): run `vrelay migrate`, or give the user of serve \
                 $JS.API.STREAM.INFO.{0} and $JS.API.STREAM.CREATE.{0}",
                p.stream
            ))
        })?;
        Ok(true)
    }

    async fn recall(&self, authors: &[PubKey], kinds: &[u16], ds: Option<&[String]>) -> Result<Vec<Event>, BusError> {
        let Some(p) = &self.s.presence else { return Ok(Vec::new()) };
        if self.presence_bad.load(Ordering::SeqCst) {
            return Err(BusError::Other(format!("the stream {} of the presence is not the one migrate makes: not used", p.stream)));
        }
        // Of more than one region the beats of every region: the token of
        // the region a wildcard (the caller keeps the newest of an address).
        let prefix = p.lookup_prefix.as_deref().unwrap_or(&p.prefix);
        let mut subjects = Vec::new();
        for a in authors {
            for k in kinds {
                match ds {
                    Some(ds) => subjects.extend(ds.iter().map(|d| subject::presence_of(prefix, a, *k, Some(d)))),
                    None => subjects.push(subject::presence_of(prefix, a, *k, None)),
                }
            }
        }
        if subjects.is_empty() {
            return Ok(Vec::new());
        }
        // NATS refuses a lookup that matches more subjects than its bound,
        // each region's counted: asked in parts, all at once.
        let regions = 1 + p.sources.len();
        let per = (p.lookup_subjects / regions).max(1);
        // The parts taken out of the list, not copied, and
        // `PRESENCE_RECALL_PARALLEL` of them in flight (the caller bounds the
        // list: `PRESENCE_RECALL_MAX_SUBJECTS`).
        let mut parts: Vec<Vec<String>> = Vec::with_capacity(subjects.len().div_ceil(per));
        while !subjects.is_empty() {
            let rest = subjects.split_off(per.min(subjects.len()));
            parts.push(std::mem::replace(&mut subjects, rest));
        }
        let asks: Vec<_> = parts
            .into_iter()
            .map(|part| {
                let most = self.s.recall_most.max(part.len() * regions);
                last_of(&self.client, &p.stream, part, most)
            })
            .collect();
        let all = futures_util::stream::iter(asks).buffer_unordered(p.recall_parallel).try_collect::<Vec<_>>();
        let got = tokio::time::timeout(p.lookup, all)
            .await
            .map_err(|_| BusError::Unavailable("no answer of the presence of the network in time".into()))??;
        // A beat is handed to clients as an event: its id and signature are
        // checked as a live event's (the stream takes what any holder of
        // serve's credential puts there).
        let verify = self.s.verify_live;
        Ok(got.into_iter().flatten().filter_map(|b| Event::from_bytes(b).ok()).filter(|e| crate::checked(e, verify)).collect())
    }

    async fn listen(&self, keys: &[LiveKey]) -> Result<(), BusError> {
        let subjects: Vec<String> = keys.iter().map(|k| subject::live(&self.s.live_prefix, k)).collect();
        self.subscribe(subjects).await
    }

    async fn unlisten(&self, keys: &[LiveKey]) -> Result<(), BusError> {
        let subjects: Vec<String> = keys.iter().map(|k| subject::live(&self.s.live_prefix, k)).collect();
        self.unsubscribe(&subjects).await
    }

    async fn listen_all(&self, on: bool) -> Result<(), BusError> {
        let all = subject::live_all(&self.s.live_prefix);
        if on {
            self.subscribe(vec![all]).await
        } else {
            self.unsubscribe(&[all]).await
        }
    }

    async fn live(&self) -> Result<mpsc::Receiver<Arc<Event>>, BusError> {
        let (tx, rx) = mpsc::channel(self.s.queue_events);
        match self.live_side().await? {
            LiveSide::Own(conn) => conn.out(tx)?,
            LiveSide::Client { to_pump, .. } => {
                to_pump.send(LiveCmd::Out(tx)).map_err(|_| BusError::Other("the live side of the bus is stopped".into()))?
            }
        }
        self.hear_beats().await?;
        Ok(rx)
    }

    async fn beat(&self, behind: Duration) -> Result<(), BusError> {
        let Some(r) = self.s.regions.as_ref().filter(|r| !r.peers.is_empty()) else { return Ok(()) };
        let text = behind.as_millis().to_string();
        // Who beats in a header: the text stays what a relay of the build
        // before reads (it looks at no header).
        let id = BeatId { sender: self.sender, epoch: self.epoch.load(Ordering::SeqCst), seq: self.beats_sent.fetch_add(1, Ordering::SeqCst) + 1 };
        let mut headers = HeaderMap::new();
        headers.insert(BEAT_HEADER, id.text().as_str());
        // A plain publish: a beat lost is the next one's to make up, and
        // its number tells the peers one was lost.
        self.client.publish_with_headers(r.beat_subject(&r.name), headers, Bytes::from(text)).await.map_err(down)
    }

    fn gaps(&self) -> watch::Receiver<Gaps> {
        self.gaps.subscribe()
    }

    async fn jobs(&self, part: u32) -> Result<mpsc::Receiver<Job>, BusError> {
        if part >= self.s.partitions {
            return Err(BusError::Other(format!("no part {part}: the queue has {}", self.s.partitions)));
        }
        let stream = self.js.get_stream(self.s.stream_name(self.s.stream_of(part))).await.map_err(down)?;
        let consumer: Consumer<pull::Config> = stream.get_consumer(&self.s.part_consumer(part)).await.map_err(down)?;
        // As many as the window: the server never gives more of the part.
        let (tx, rx) = mpsc::channel(usize::try_from(self.s.window.max(1)).unwrap_or(usize::MAX));
        let side = self.writer_side();
        let ctx = PartCtx { outbox: side.outbox.clone(), in_hand: side.in_hand.clone(), s: self.s.clone(), part };
        tokio::spawn(job_pump(consumer, tx, ctx, take_boxed));
        Ok(rx)
    }

    async fn settled(&self, part: u32, seq: u64) -> Result<bool, BusError> {
        let stream = self.js.get_stream_no_info(self.s.stream_name(self.s.stream_of(part))).await.map_err(down)?;
        // A work queue keeps a message until it is acknowledged (or ended).
        match stream.get_first_raw_message_by_subject(self.s.part_subject(part), 1).await {
            Ok(first) => Ok(first.sequence >= seq),
            Err(e) if matches!(e.kind(), RawMessageErrorKind::NoMessageFound) => Ok(true),
            Err(e) => Err(down(e)),
        }
    }

    async fn settled_everywhere(&self, info: &JobInfo) -> Result<bool, BusError> {
        // A kind 5 of another region is of no part: every part is judged
        // by the time it came here.
        let mine = (!info.remote).then(|| self.s.stream_of(info.part));
        // Another stream has a sequence of its own and maybe another
        // leader: its jobs are judged by the time the queue took them.
        let skew = u64::try_from(self.s.clock_skew.as_micros()).unwrap_or(u64::MAX);
        let after_us = info.queued_at_us.saturating_add(skew);
        for part in (0..self.s.partitions).filter(|p| info.remote || *p != info.part) {
            let n = self.s.stream_of(part);
            let stream = self.js.get_stream_no_info(self.s.stream_name(n)).await.map_err(down)?;
            match stream.get_first_raw_message_by_subject(self.s.part_subject(part), 1).await {
                Ok(first) if Some(n) == mine => {
                    if first.sequence < info.seq {
                        return Ok(false);
                    }
                }
                Ok(first) => {
                    if micros_since_epoch(first.time.unix_timestamp_nanos()) < after_us {
                        return Ok(false);
                    }
                }
                Err(e) if matches!(e.kind(), RawMessageErrorKind::NoMessageFound) => {}
                Err(e) => return Err(down(e)),
            }
        }
        Ok(true)
    }

    async fn tell_out(&self, deletion: Option<&Event>, gone: &[(EventId, Option<Duration>)]) -> Result<(), BusError> {
        let Some(r) = &self.s.regions else { return Ok(()) };
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        let mut sent = Vec::with_capacity(gone.len() + 1);
        for (id, term) in gone {
            let mut headers = HeaderMap::new();
            // Told again (a job tried again, another region's notice of the
            // same id): one message within the window.
            headers.insert(NATS_MESSAGE_ID, format!("gone.{}", id.hex().as_str()).as_str());
            // The outbox keeps it no longer than its age, the region that
            // reads it learns the whole term.
            headers.insert(NATS_MESSAGE_TTL, ttl_text(Some(term.map_or(r.max_age, |t| t.min(r.max_age)))).as_str());
            if let Some(t) = term {
                headers.insert(UNTIL_HEADER, now.saturating_add(t.as_secs()).to_string().as_str());
            }
            sent.push(self.js.publish_with_headers(Regions::gone_subject(&r.out_prefix, id), headers, Bytes::new()).await.map_err(down)?);
        }
        if let Some(e) = deletion {
            let mut headers = HeaderMap::new();
            headers.insert(NATS_MESSAGE_ID, format!("del.{}", e.id().hex().as_str()).as_str());
            sent.push(self.js.publish_with_headers(Regions::deletion_subject(&r.out_prefix), headers, e.json_bytes().clone()).await.map_err(down)?);
        }
        try_join_all(sent.into_iter().map(std::future::IntoFuture::into_future)).await.map_err(|e| {
            let text = e.to_string();
            if text.contains("maximum bytes") || text.contains("maximum messages") {
                BusError::Other(format!("the outbox {} is full: {text}", r.out_stream))
            } else {
                BusError::Unavailable(text)
            }
        })?;
        Ok(())
    }

    async fn remote_jobs(&self) -> Result<Option<mpsc::Receiver<RemoteJob>>, BusError> {
        let Some(r) = self.s.regions.as_ref().filter(|r| !r.peers.is_empty()) else { return Ok(None) };
        let stream = self.js.get_stream(&r.in_stream).await.map_err(down)?;
        let consumer: Consumer<pull::Config> = stream.get_consumer(&r.in_consumer).await.map_err(down)?;
        let (tx, rx) = mpsc::channel(usize::try_from(self.s.window.max(1)).unwrap_or(usize::MAX));
        let side = self.writer_side();
        // The slot of the inbox: after those of the parts.
        let ctx = PartCtx { outbox: side.outbox.clone(), in_hand: side.in_hand.clone(), s: self.s.clone(), part: self.s.partitions };
        tokio::spawn(job_pump(consumer, tx, ctx, take_remote_boxed));
        Ok(Some(rx))
    }

    async fn finish(&self) -> Result<(), BusError> {
        if let Some(w) = self.writer.get() {
            let (tx, rx) = oneshot::channel();
            if w.flushes.send(tx).is_ok() {
                let _ = rx.await;
            }
        }
        self.client.flush().await.map_err(down)
    }

    async fn ready(&self) -> Result<(), BusError> {
        if self.client.connection_state() != async_nats::connection::State::Connected {
            return Err(BusError::Unavailable("not connected to NATS".into()));
        }
        for name in self.s.stream_names() {
            self.js.get_stream(&name).await.map_err(down)?;
        }
        Ok(())
    }
}

impl NatsBus {
    /// With other regions: hears their beats on the live side, once
    /// (spec/cluster.md 2.6). One region: nothing.
    async fn hear_beats(&self) -> Result<(), BusError> {
        let Some(r) = self.s.regions.as_ref().filter(|r| !r.peers.is_empty()) else { return Ok(()) };
        if self.watch.get().is_some() {
            return Ok(());
        }
        let names: Vec<String> = r.peers.iter().map(|p| p.region.clone()).collect();
        let watch = RegionWatch::start(Some(&r.name), &names, r.silence, r.beat, r.max_senders, self.gaps.clone());
        if self.watch.set(watch.clone()).is_err() {
            return Ok(());
        }
        // This region's own beats too, the measure of this relay's own path
        // (crate::regions): within `vrelay.region.*` the users allow.
        let beats: Vec<(String, String)> = names.iter().chain([&r.name]).map(|n| (r.beat_subject(n), n.clone())).collect();
        match self.live_side().await? {
            LiveSide::Own(conn) => conn.hear_beats(beats, watch).await,
            LiveSide::Client { .. } => {
                for (subject, region) in beats {
                    let mut sub = self.client.subscribe(subject).await.map_err(down)?;
                    let w = watch.clone();
                    tokio::spawn(async move {
                        while let Some(m) = sub.next().await {
                            let id = m.headers.as_ref().and_then(|h| h.get(BEAT_HEADER)).map(|v| v.as_str().as_bytes());
                            w.heard(&region, &m.payload, id);
                        }
                    });
                }
                Ok(())
            }
        }
    }

    /// The live side: a connection of its own, or the client's where that
    /// is refused.
    async fn live_side(&self) -> Result<&LiveSide, BusError> {
        self.live_side
            .get_or_try_init(|| async {
                let own = if self.s.own_live {
                    LiveConn::connect(self.s.clone(), self.gaps.clone()).await
                } else {
                    Err(BusError::Other("the settings say so".into()))
                };
                match own {
                    Ok(conn) => Ok(LiveSide::Own(conn)),
                    Err(BusError::Other(why)) => {
                        warn!("the live side through the client of NATS, a subscription a key: {why}");
                        self.live_by_client.store(true, Ordering::SeqCst);
                        let (to_pump, cmds) = mpsc::unbounded_channel();
                        tokio::spawn(live_pump(cmds, Seen::new(self.s.dedup_window, self.s.queue_events), self.gaps.clone(), self.s.verify_live));
                        Ok(LiveSide::Client { listened: Mutex::new(HashMap::new()), to_pump })
                    }
                    Err(e) => Err(e),
                }
            })
            .await
    }

    async fn subscribe(&self, subjects: Vec<String>) -> Result<(), BusError> {
        let (listened, to_pump) = match self.live_side().await? {
            LiveSide::Own(conn) => return conn.listen(subjects).await,
            LiveSide::Client { listened, to_pump } => (listened, to_pump),
        };
        let mut listened = listened.lock().await;
        let mut new = Vec::new();
        for subject in subjects {
            if listened.contains_key(&subject) {
                continue;
            }
            let sub = self.client.subscribe(subject.clone()).await.map_err(down)?;
            let (sub, handle) = abortable(sub);
            listened.insert(subject, handle);
            new.push(sub);
        }
        if !new.is_empty() {
            to_pump.send(LiveCmd::Add(new)).map_err(|_| BusError::Other("the live side of the bus is stopped".into()))?;
        }
        Ok(())
    }

    async fn unsubscribe(&self, subjects: &[String]) -> Result<(), BusError> {
        match self.live_side().await? {
            LiveSide::Own(conn) => conn.unlisten(subjects.iter().map(String::as_str)),
            LiveSide::Client { listened, .. } => {
                let mut listened = listened.lock().await;
                for s in subjects {
                    if let Some(h) = listened.remove(s) {
                        h.abort();
                    }
                }
                Ok(())
            }
        }
    }
}

/// The one task of the live side: every subscription in one `SelectAll`
/// (polled only when woken), each event once, into a bounded channel. It
/// never waits for the relay: past the channel's room an event is lost and
/// counted, and the subscriptions' own buffers stay empty.
async fn live_pump(mut cmds: mpsc::UnboundedReceiver<LiveCmd>, mut seen: Seen, gaps: Arc<watch::Sender<Gaps>>, verify: bool) {
    let mut subs: SelectAll<Abortable<Subscriber>> = SelectAll::new();
    let mut out: Option<mpsc::Sender<Arc<Event>>> = None;
    loop {
        tokio::select! {
            biased;
            cmd = cmds.recv() => match cmd {
                None => return,
                Some(LiveCmd::Add(new)) => subs.extend(new),
                Some(LiveCmd::Out(tx)) => out = Some(tx),
            },
            Some(m) = subs.next(), if !subs.is_empty() => {
                let Ok(event) = Event::from_bytes(m.payload) else {
                    vrelay_config::rare!(warn, subject = %m.subject, "a live event that does not read");
                    continue;
                };
                // Checked once an id, before it is remembered (`crate::live`).
                if !seen.first_with(event.id(), Instant::now(), || crate::checked(&event, verify)) {
                    continue;
                }
                if let Some(tx) = &out {
                    match tx.try_send(Arc::new(event)) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => gaps.send_modify(|g| {
                            g.told(false, crate::unix_ms());
                        }),
                        Err(mpsc::error::TrySendError::Closed(_)) => out = None,
                    }
                }
            }
        }
    }
}

/// The side of a writer: one outbox and one table of the jobs in hand for
/// every part it pulls.
struct WriterSide {
    outbox: mpsc::UnboundedSender<Out>,
    in_hand: Arc<InHand>,
    /// Asks of a flush: what the outbox holds goes, then this is told.
    flushes: mpsc::UnboundedSender<oneshot::Sender<()>>,
}

/// What a part's pump needs.
struct PartCtx {
    outbox: mpsc::UnboundedSender<Out>,
    in_hand: Arc<InHand>,
    s: Arc<Settings>,
    part: u32,
}

/// What a finished job sends, in this order: the answer to its relay, then
/// the acknowledgement of its message (or its termination, for a poisoned
/// one).
struct Out {
    /// The relay and its answer; none for what another region told.
    answer: Option<(RelayName, Ack)>,
    msg: Arc<jetstream::Message>,
    close: Close,
}

/// How the message of a job is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Close {
    Ack,
    /// Terminated: poisoned, never given again.
    Term,
    /// Given back, to whoever pulls its part.
    Nak,
}

/// The one task of a writer's answers and acknowledgements: whatever came
/// meanwhile goes together, the answers to one relay in one message, then
/// the acknowledgements, so a queue never forgets a job whose answer is not
/// out (on the one connection, NATS keeps their order). A flush asked
/// ([`Bus::finish`]) is told once everything sent before it went.
async fn outbox_task(mut rx: mpsc::UnboundedReceiver<Out>, mut flushes: mpsc::UnboundedReceiver<oneshot::Sender<()>>, client: Client, s: Arc<Settings>) {
    let max = client.server_info().max_payload.max(1);
    let mut batch: Vec<Out> = Vec::new();
    let mut flushes_open = true;
    loop {
        let mut told = Vec::new();
        tokio::select! {
            n = rx.recv_many(&mut batch, usize::MAX) => {
                if n == 0 {
                    return;
                }
            }
            f = flushes.recv(), if flushes_open => match f {
                // What the outbox holds now was sent before the ask.
                Some(f) => {
                    told.push(f);
                    while let Ok(out) = rx.try_recv() {
                        batch.push(out);
                    }
                }
                None => flushes_open = false,
            },
        }
        send_outs(&client, &s, max, batch.drain(..)).await;
        for f in told {
            let _ = f.send(());
        }
    }
}

/// A batch of the outbox: the answers, then the acknowledgements.
async fn send_outs(client: &Client, s: &Settings, max: usize, batch: impl Iterator<Item = Out>) {
    let mut answers: Vec<(RelayName, Vec<u8>)> = Vec::new();
    let mut msgs: Vec<(Arc<jetstream::Message>, Close)> = Vec::new();
    for out in batch {
        msgs.push((out.msg, out.close));
        let Some((to, ack)) = out.answer else { continue };
        let i = match answers.iter().position(|(r, _)| *r == to) {
            Some(i) => i,
            None => {
                answers.push((to.clone(), Vec::new()));
                answers.len() - 1
            }
        };
        let buf = &mut answers[i].1;
        let before = buf.len();
        push_ack(buf, &ack);
        if buf.len() > max && before > 0 {
            // Past what the server takes in one message: what was there goes first.
            let line = buf.split_off(before + 1);
            buf.truncate(before);
            send_answers(client, s, &to, std::mem::replace(buf, line)).await;
        }
    }
    for (to, buf) in answers.drain(..) {
        send_answers(client, s, &to, buf).await;
    }
    for (m, close) in msgs.drain(..) {
        let r = match close {
            Close::Ack => m.ack().await,
            Close::Term => m.ack_with(AckKind::Term).await,
            Close::Nak => m.ack_with(AckKind::Nak(None)).await,
        };
        if let Err(e) = r {
            vrelay_config::rare!(warn, "the acknowledgement of a job did not go, the job comes again: {e}");
        }
    }
}

async fn send_answers(client: &Client, s: &Settings, to: &RelayName, buf: Vec<u8>) {
    if let Err(e) = client.publish(subject::ack(&s.ack_prefix, &to.0), buf.into()).await {
        vrelay_config::rare!(warn, "the answers to a relay did not go: {e}");
    }
}

/// The messages each part has in a writer's hands (up to its window), and
/// since when the acknowledgement wait of each was last renewed.
struct InHand {
    slots: Vec<StdMutex<HashMap<u64, Held>>>,
    /// The key of the next message taken.
    next: AtomicU64,
}

/// A message in hand and since when its wait was last renewed.
type Held = (Instant, Arc<jetstream::Message>);

impl InHand {
    fn slot(&self, part: u32) -> Option<std::sync::MutexGuard<'_, HashMap<u64, Held>>> {
        self.slots.get(part as usize).map(|m| m.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// Holds a message; the key to let it go by.
    fn hold(&self, part: u32, msg: &Arc<jetstream::Message>) -> u64 {
        let key = self.next.fetch_add(1, Ordering::Relaxed);
        if let Some(mut slot) = self.slot(part) {
            slot.insert(key, (Instant::now(), msg.clone()));
        }
        key
    }

    fn release(&self, part: u32, key: u64) {
        if let Some(mut slot) = self.slot(part) {
            slot.remove(&key);
        }
    }
}

/// One task for the jobs held long (the store down, the writer trying
/// again, a deletion waiting for its part, a job waiting for its turn among
/// the writer's): every `every`, a job held longer than that tells
/// JetStream it is in progress, so it is not given to another writer
/// meanwhile. A job held `every` is told within `2 * every`, below the ack
/// wait at a third of it; a short job costs nothing but its place in the
/// table.
async fn heartbeats(in_hand: Weak<InHand>, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        let Some(table) = in_hand.upgrade() else { return };
        let mut due = Vec::new();
        for slot in &table.slots {
            let mut slot = slot.lock().unwrap_or_else(|p| p.into_inner());
            for (since, msg) in slot.values_mut() {
                if since.elapsed() >= every {
                    *since = Instant::now();
                    due.push(msg.clone());
                }
            }
        }
        drop(table);
        for msg in due {
            let _ = msg.ack_with(AckKind::Progress).await;
        }
    }
}

/// A message of the queue in a writer's hands.
struct NatsDone {
    msg: Option<Arc<jetstream::Message>>,
    outbox: mpsc::UnboundedSender<Out>,
    in_hand: Arc<InHand>,
    part: u32,
    key: u64,
    /// The relay its answer goes to; none for what another region told.
    from: Option<RelayName>,
    id: vrelay_proto::EventId,
}

#[async_trait]
impl Done for NatsDone {
    async fn done(mut self: Box<Self>, outcome: Outcome) -> Result<(), BusError> {
        let Some(msg) = self.msg.take() else {
            return Ok(());
        };
        self.in_hand.release(self.part, self.key);
        let answer = self.from.clone().map(|to| (to, Ack { id: self.id, outcome }));
        let out = Out { answer, msg, close: Close::Ack };
        self.outbox.send(out).map_err(|_| BusError::Other("the outbox of the writer is stopped".into()))
    }
}

impl Drop for NatsDone {
    fn drop(&mut self) {
        if let Some(msg) = self.msg.take() {
            self.in_hand.release(self.part, self.key);
            // Given back: at once to whoever pulls the part, by the outbox
            // (a flush at the stop of the writer sends it: a task spawned
            // here died with the process). Without it, the ack wait gives
            // it back.
            if let Err(mpsc::error::SendError(out)) = self.outbox.send(Out { answer: None, msg, close: Close::Nak }) {
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    rt.spawn(async move {
                        let _ = out.msg.ack_with(AckKind::Nak(None)).await;
                    });
                }
            }
        }
    }
}

/// Nanoseconds in a microsecond.
const NANOS: i128 = 1_000;

fn micros_since_epoch(nanos: i128) -> u64 {
    u64::try_from(nanos / NANOS).unwrap_or(0)
}

/// What a pump makes of a message of its consumer: a job of a part, or
/// what another region told; `None` when it was ended there.
type Taker<T> = for<'a> fn(jetstream::Message, &'a PartCtx) -> BoxFuture<'a, Option<T>>;

fn take_boxed(msg: jetstream::Message, ctx: &PartCtx) -> BoxFuture<'_, Option<Job>> {
    Box::pin(take(msg, ctx))
}

fn take_remote_boxed(msg: jetstream::Message, ctx: &PartCtx) -> BoxFuture<'_, Option<RemoteJob>> {
    Box::pin(take_remote(msg, ctx))
}

/// The pulls of one consumer (a part's, or the inbox's) for as long as its
/// writer wants them.
async fn job_pump<T: Send + 'static>(consumer: Consumer<pull::Config>, tx: mpsc::Sender<T>, ctx: PartCtx, take: Taker<T>) {
    let (s, part) = (ctx.s.clone(), ctx.part);
    // A pull that failed before it gave anything waits before the next, so
    // a server that refuses is not asked in a loop.
    let mut wait = false;
    loop {
        if wait {
            tokio::select! {
                _ = tokio::time::sleep(s.connect_timeout) => {}
                _ = tx.closed() => return,
            }
        }
        wait = true;
        // Pulled a window at a time: the server gives no more of the part
        // than that until some are acknowledged.
        let batch = usize::try_from(s.window.max(1)).unwrap_or(usize::MAX);
        let messages = tokio::select! {
            m = consumer.stream().max_messages_per_batch(batch).messages() => m,
            _ = tx.closed() => return,
        };
        let mut messages: PullStream = match messages {
            Ok(m) => m,
            Err(e) => {
                vrelay_config::rare!(warn, part, "the queue does not give its jobs: {e}");
                continue;
            }
        };
        let mut erring: Option<Instant> = None;
        loop {
            // Room for the job first: no message is taken for a writer
            // that left.
            let Ok(permit) = tx.reserve().await else {
                return;
            };
            let next = tokio::select! {
                n = messages.next() => n,
                _ = tx.closed() => return,
            };
            let msg = match next {
                None => break,
                Some(Err(e)) => {
                    // A lost heartbeat, a reconnect: the pull mends itself.
                    // Errors alone for a connect timeout: a new pull. (A
                    // pull dropped with a message on its way costs that
                    // part one ack wait.)
                    vrelay_config::rare!(warn, part, "the pull of the queue: {e}");
                    let since = *erring.get_or_insert_with(Instant::now);
                    if since.elapsed() > s.connect_timeout {
                        break;
                    }
                    continue;
                }
                Some(Ok(m)) => m,
            };
            erring = None;
            wait = false;
            let Some(job) = take(msg, &ctx).await else {
                continue;
            };
            permit.send(job);
        }
    }
}

/// What JetStream tells of a message: its delivery, the jobs behind it,
/// when its stream took it and its place there.
fn info_of(msg: &jetstream::Message, part: u32) -> (u32, u64, u64, u64) {
    match msg.info() {
        Ok(i) => (
            u32::try_from(i.delivered).unwrap_or(u32::MAX),
            i.pending,
            micros_since_epoch(i.published.unix_timestamp_nanos()),
            i.stream_sequence,
        ),
        Err(e) => {
            // Taken as a delivery again: the writer then asks the store; a
            // place before every other, so a deletion does not wait on it.
            vrelay_config::rare!(warn, part, "a message of the queue without its info: {e}");
            let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as i128).unwrap_or(0);
            (2, 0, micros_since_epoch(now), 0)
        }
    }
}

/// A message of the queue as a job, or the end of it: one that does not
/// read, or that came more than `max_deliver` times, is terminated here.
async fn take(msg: jetstream::Message, ctx: &PartCtx) -> Option<Job> {
    let (s, part) = (&ctx.s, ctx.part);
    let (attempt, pending, queued_at_us, seq) = info_of(&msg, part);
    let from = msg.headers.as_ref().and_then(|h| h.get(FROM_HEADER)).map(|v| RelayName(v.as_str().into()));
    let event = match Event::from_bytes(msg.payload.clone()) {
        Ok(e) => e,
        Err(e) => {
            vrelay_config::rare!(error, part, "a message of the queue is not an event ({e}): terminated");
            let _ = msg.ack_with(AckKind::Term).await;
            return None;
        }
    };
    let from = from.unwrap_or_else(|| RelayName("".into()));
    if attempt > s.max_deliver {
        error!(
            id = %event.id(), part, deliveries = attempt - 1,
            "a job of the queue was given {} times and never finished: terminated, its relay told", attempt - 1
        );
        // The answer goes by the outbox, the termination after it.
        let ack = Ack { id: *event.id(), outcome: Outcome::Refused(words::POISONED.into()) };
        let _ = ctx.outbox.send(Out { answer: Some((from, ack)), msg: Arc::new(msg), close: Close::Term });
        return None;
    }
    let msg = Arc::new(msg);
    let key = ctx.in_hand.hold(part, &msg);
    let id = *event.id();
    Some(Job {
        event,
        from: from.clone(),
        info: JobInfo { attempt, pending, queued_at_us, part, seq, remote: false },
        done: Box::new(NatsDone { msg: Some(msg), outbox: ctx.outbox.clone(), in_hand: ctx.in_hand.clone(), part, key, from: Some(from), id }),
    })
}

/// A message of the inbox of the region (another region's outbox) as what
/// it tells, or the end of it: one that does not read, of no region this
/// one knows, or that came more than `max_deliver` times, is terminated
/// here; a gone notice whose term is over is only acknowledged.
async fn take_remote(msg: jetstream::Message, ctx: &PartCtx) -> Option<RemoteJob> {
    enum What {
        Gone(EventId, Option<Duration>),
        Deletion(Box<Event>),
    }
    let (s, slot) = (&ctx.s, ctx.part);
    let r = s.regions.as_ref()?;
    let (attempt, pending, queued_at_us, seq) = info_of(&msg, slot);
    let subject = msg.subject.to_string();
    let told = r.peers.iter().find_map(|p| Regions::told(&p.prefix, &subject).map(|t| (p.region.clone(), t)));
    let Some((region, told)) = told else {
        vrelay_config::rare!(error, subject = %subject, "a message of the inbox of the region is of no region of REGION_PEERS: terminated");
        let _ = msg.ack_with(AckKind::Term).await;
        return None;
    };
    if attempt > s.max_deliver {
        error!(subject = %subject, deliveries = attempt - 1, "a message of the inbox of the region was given {} times and never finished: terminated", attempt - 1);
        let _ = ctx.outbox.send(Out { answer: None, msg: Arc::new(msg), close: Close::Term });
        return None;
    }
    let what = match told {
        Told::Gone(id) => {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
            let until = msg.headers.as_ref().and_then(|h| h.get(UNTIL_HEADER)).and_then(|v| v.as_str().parse::<u64>().ok());
            let term = match until {
                None => None,
                Some(until) => match until.checked_sub(now).filter(|left| *left > 0) {
                    Some(left) => Some(Duration::from_secs(left)),
                    None => {
                        // Its life is over: nothing left to refuse.
                        let _ = msg.ack().await;
                        return None;
                    }
                },
            };
            What::Gone(id, term)
        }
        Told::Deletion => match Event::from_bytes(msg.payload.clone()) {
            Ok(e) => What::Deletion(Box::new(e)),
            Err(e) => {
                vrelay_config::rare!(error, subject = %subject, "a deletion of another region is not an event ({e}): terminated");
                let _ = msg.ack_with(AckKind::Term).await;
                return None;
            }
        },
    };
    let msg = Arc::new(msg);
    let key = ctx.in_hand.hold(slot, &msg);
    let done = |id| Box::new(NatsDone { msg: Some(msg.clone()), outbox: ctx.outbox.clone(), in_hand: ctx.in_hand.clone(), part: slot, key, from: None, id });
    Some(match what {
        What::Gone(id, term) => RemoteJob::Gone(GoneNotice { id, term, from: region, done: done(id) }),
        What::Deletion(event) => {
            let id = *event.id();
            RemoteJob::Deletion(Box::new(Job {
                event: *event,
                from: RelayName(region.into()),
                info: JobInfo { attempt, pending, queued_at_us, part: 0, seq, remote: true },
                done: done(id),
            }))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two regions source each other's presence stream: each takes the
    /// other's own beats only, or every beat goes round for ever.
    #[test]
    fn the_presence_of_another_region_is_sourced_under_its_own_subjects_only() {
        let c = vrelay_config::Config::load_from([
            ("VRELAY_ENV_FILE", "/nonexistent"),
            ("VRELAY_GATE_REQUIRE_KEY", "no"),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
            ("VRELAY_REGION_NAME", "eu"),
            ("VRELAY_REGION_PEERS", "us"),
            ("VRELAY_BUS_QUEUE_PREFIX", "vrelay.eu.write"),
            ("VRELAY_BUS_ACK_PREFIX", "vrelay.eu.ack"),
            ("VRELAY_BUS_STREAM", "VRELAY_WRITE_EU"),
            ("VRELAY_PRESENCE_SUBJECT_PREFIX", "vrelay.eu.presence"),
            ("VRELAY_PRESENCE_STREAM", "VRELAY_PRESENCE_EU"),
            ("VRELAY_REGION_OUT_STREAM", "VRELAY_OUT_EU"),
            ("VRELAY_REGION_IN_STREAM", "VRELAY_IN_EU"),
            ("VRELAY_REGION_OUT_PREFIX", "vrelay.eu.out"),
        ])
        .unwrap();
        let s = Settings::from_config(&c);
        let p = presence_config(s.presence.as_ref().unwrap());
        assert_eq!(p.subjects, ["vrelay.eu.presence.>"]);
        let sources = p.sources.unwrap();
        let got: Vec<_> = sources.iter().map(|x| (x.name.as_str(), x.filter_subject.as_deref())).collect();
        assert_eq!(got, [("VRELAY_PRESENCE_US", Some("vrelay.us.presence.>"))]);
        // The inbox takes the other's outbox whole: it holds that region's
        // own deletions only.
        let i = in_config(&s, s.regions.as_ref().unwrap());
        assert_eq!(i.sources.unwrap().iter().map(|x| x.filter_subject.clone()).collect::<Vec<_>>(), [None]);
    }

    /// A presence stream made first by a hostile holder of serve's
    /// credential (republished, sourced from elsewhere, on disk) is told
    /// apart from one that only has other limits.
    #[test]
    fn a_presence_stream_made_otherwise_is_refused() {
        let c = vrelay_config::Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap();
        let s = Settings::from_config(&c);
        let want = presence_config(s.presence.as_ref().unwrap());
        assert_eq!(presence_differs(&want, &want), (vec![], vec![]));
        let republished = stream::Config {
            republish: Some(stream::Republish { source: ">".into(), destination: "elsewhere.>".into(), headers_only: false }),
            ..want.clone()
        };
        assert_eq!(presence_differs(&want, &republished).0, ["republish"]);
        let sourced = stream::Config { sources: Some(vec![stream::Source { name: "EVIL".into(), ..Default::default() }]), ..want.clone() };
        assert_eq!(presence_differs(&want, &sourced).0, ["sources"]);
        let on_disk = stream::Config { storage: StorageType::File, subjects: vec!["vrelay.>".into()], ..want.clone() };
        assert_eq!(presence_differs(&want, &on_disk).0, ["subjects", "storage"]);
        let smaller = stream::Config { max_bytes: 1, ..want.clone() };
        assert_eq!(presence_differs(&want, &smaller), (vec![], vec!["max_bytes"]), "limits alone: migrate brings them");
    }
}
