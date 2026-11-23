// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! What a bus needs of the settings, read once from [`vrelay_config::Config`].
//!
//! Every field is public, so a test or a tool sets its own.

use std::time::Duration;

use vrelay_config::{Config, Secret};
use vrelay_proto::EventId;

#[derive(Debug, Clone)]
pub struct Settings {
    /// `BUS_SERVERS`.
    pub servers: Vec<String>,
    /// `BUS_CREDENTIALS`: the text of a .creds file.
    pub credentials: Option<Secret>,
    /// `BUS_USERNAME` and `BUS_PASSWORD`: for a server that asks a name and a password.
    pub username: String,
    pub password: Option<Secret>,
    /// `BUS_CONNECT_TIMEOUT_MS`.
    pub connect_timeout: Duration,
    /// `BUS_RECONNECT_FIRST_MS`: the first wait before the live connection is
    /// made again after a failed try.
    pub reconnect_first: Duration,
    /// `BUS_PARTITIONS`.
    pub partitions: u32,
    /// `BUS_WINDOW`: jobs of one part handed out at once.
    pub window: u32,
    /// `BUS_STREAMS`: part `n` lives in stream `n mod streams`.
    pub streams: u32,
    /// `BUS_STREAM`: the name of the one stream, or `<stream>_<n>` of many.
    pub stream: String,
    /// `BUS_QUEUE_PREFIX`: the queue is `<prefix>.<part>` in one stream,
    /// `<prefix>.s<n>.<part>` in stream `n` of many.
    pub queue_prefix: String,
    /// `BUS_CONSUMER`: the durable consumer of part `n` is `<consumer>_<n>`.
    pub consumer: String,
    /// `BUS_LIVE_PREFIX`.
    pub live_prefix: String,
    /// `BUS_ACK_PREFIX`: the answers to a relay are `<prefix>.<relay>`.
    pub ack_prefix: String,
    /// `BUS_STREAM_REPLICAS`.
    pub replicas: usize,
    /// `BUS_STREAM_MAX_AGE_SECS`: the life of a job in the queue (its own
    /// TTL; the stream has none, as its deleted ids live longer).
    pub max_age: Duration,
    /// `BUS_STREAM_MAX_BYTES`: the whole queue, its streams together.
    pub max_bytes: u64,
    /// `BUS_ACK_WAIT_MS`.
    pub ack_wait: Duration,
    /// `BUS_MAX_DELIVER`.
    pub max_deliver: u32,
    /// How long a publish to the queue waits for JetStream's word: the time
    /// `serve` waits for "stored" (`BUS_STORED_TIMEOUT_MS`), as a later word
    /// is of no use to the client.
    pub publish_timeout: Duration,
    /// How far the clocks of the servers may differ (`BUS_CLOCK_SKEW_MS`).
    pub clock_skew: Duration,
    /// Live events (and answers) waiting for a relay slower than the bus;
    /// past it a live event is lost and counted in `Gaps::lost`
    /// (`BUS_LIVE_QUEUE_EVENTS`).
    pub queue_events: usize,
    /// How long the id of a live event is remembered, so that its copies
    /// under other keys are dropped (they come back to back)
    /// (`BUS_LIVE_DEDUP_MS`).
    pub dedup_window: Duration,
    /// The ping of the live connection (`BUS_PING_SECS`).
    pub ping: Duration,
    /// Every event that comes over the bus to `serve` (live, presence) has
    /// its id and its signature checked before it is handed on: true in the
    /// program, whatever the settings; false only in tests of events made
    /// without a key.
    pub verify_live: bool,
    /// The token of the live subjects this program publishes under
    /// ([`crate::subject`]): `e` stored events, the writer's; `x` the events
    /// that are only live, `serve`'s. Set by [`Settings::of_mode`]; NATS
    /// lets each user publish its own alone (spec/security.md 4.2).
    pub live_origin: &'static str,
    /// The live side on a connection of its own (`crate::live`); false: a
    /// subscription of the client of NATS a key, as the bus did before (for
    /// a comparison: tests/bench.rs).
    pub own_live: bool,
    /// `BUS_DEDUP_WINDOW_SECS`: the same event submitted twice within it is
    /// one job of the queue.
    pub duplicate_window: Duration,
    /// The largest message of the queue: the largest event
    /// (`LIMITS_MAX_EVENT_BYTES`) and room for its headers
    /// (`LIMITS_FRAME_OVERHEAD_BYTES`).
    pub max_message_bytes: usize,
    /// The presence beats kept for every relay (`PRESENCE_SHARED`), in the
    /// stream `PRESENCE_STREAM` on `<PRESENCE_SUBJECT_PREFIX>.<pubkey>.<kind>.<d>`.
    pub presence: Option<SharedPresence>,
    /// The most beats one lookup of presence gives (`LIMITS_MAX_FILTER_LIMIT`,
    /// the most a filter is answered with).
    pub recall_most: usize,
    /// The distinct values of the served tags of one event it is published
    /// under (`LIMITS_MAX_INDEXED_TAGS`; `vrelay_config::served`).
    pub max_indexed: usize,
    /// The longest a mark of a deleted event lives (`BUS_GONE_KEEP_DAYS`).
    pub gone_keep: Duration,
    /// Where the replies of NATS to this program come: `BUS_INBOX_PREFIX`
    /// and its mode ([`Settings::of_mode`]); the client's `_INBOX` when
    /// empty.
    pub inbox: String,
    /// More than one region (`REGION_*`, spec/cluster.md 2.5); `None`: one,
    /// as before, and nothing of it is made or asked. Every mode has it; the
    /// beat of a region and its gap (spec/cluster.md 2.6) take this region's
    /// name and the peers' from here.
    pub regions: Option<Regions>,
}

/// A stream of another region, reached through its domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Remote {
    /// The name of the region.
    pub region: String,
    /// Its JetStream domain: the API is `$JS.<domain>.API`.
    pub domain: String,
    /// The stream there.
    pub stream: String,
    /// Its subjects (an outbox's prefix); empty where not needed.
    pub prefix: String,
}

impl Remote {
    /// The API of its domain.
    pub fn api(&self) -> String {
        format!("$JS.{}.API", self.domain)
    }
}

/// The deletions of a network of more than one region: this region's
/// outbox, the others' sourced into its inbox (spec/cluster.md 2.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Regions {
    /// `REGION_NAME`.
    pub name: String,
    /// `REGION_OUT_STREAM`: each kind 5 of this region on `<out_prefix>.del`,
    /// each id it deleted on `<out_prefix>.gone.<id>`.
    pub out_stream: String,
    /// `REGION_OUT_PREFIX`.
    pub out_prefix: String,
    /// `REGION_IN_STREAM`: the outboxes of `peers`, sourced.
    pub in_stream: String,
    /// `REGION_IN_CONSUMER`.
    pub in_consumer: String,
    /// The outboxes of the other regions (`REGION_PEERS`).
    pub peers: Vec<Remote>,
    /// `REGION_MAX_AGE_SECS`.
    pub max_age: Duration,
    /// `REGION_STREAM_MAX_BYTES`, each of the outbox and the inbox.
    pub max_bytes: u64,
    /// `REGION_BEAT_PREFIX`: the beat of region `r` on `<prefix>.<r>`
    /// (spec/cluster.md 2.6).
    pub beat_prefix: String,
    /// `REGION_BEAT_MS`.
    pub beat: Duration,
    /// `REGION_SILENCE_MS`.
    pub silence: Duration,
    /// `REGION_MAX_SENDERS`.
    pub max_senders: usize,
}

/// The token of a kind 5 after the prefix of an outbox, and the one before
/// a deleted id.
const OUT_DELETION: &str = "del";
const OUT_GONE: &str = "gone";

/// What a message of an outbox tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Told {
    /// A kind 5, the event its body.
    Deletion,
    /// A deleted id.
    Gone(EventId),
}

impl Regions {
    /// The subject of the beat of `region`.
    pub fn beat_subject(&self, region: &str) -> String {
        format!("{}.{region}", self.beat_prefix)
    }

    /// The subject of a kind 5 in the outbox of `prefix`.
    pub fn deletion_subject(prefix: &str) -> String {
        format!("{prefix}.{OUT_DELETION}")
    }

    /// The subject of a deleted id in the outbox of `prefix`.
    pub fn gone_subject(prefix: &str, id: &EventId) -> String {
        format!("{prefix}.{OUT_GONE}.{}", id.hex().as_str())
    }

    /// What `subject` of the outbox of `prefix` tells; `None`: not of it.
    pub fn told(prefix: &str, subject: &str) -> Option<Told> {
        let rest = subject.strip_prefix(prefix)?.strip_prefix('.')?;
        if rest == OUT_DELETION {
            return Some(Told::Deletion);
        }
        rest.strip_prefix(OUT_GONE)?.strip_prefix('.').and_then(EventId::from_hex).map(Told::Gone)
    }
}

/// Where the presence beats are kept for every relay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedPresence {
    pub stream: String,
    pub prefix: String,
    pub replicas: usize,
    pub max_bytes: u64,
    /// The longest a beat lives (`PRESENCE_LIFETIME_SECS`): the age of the
    /// stream, beside each beat's own TTL.
    pub lifetime: Duration,
    /// How long a lookup waits (`PRESENCE_LOOKUP_MS`).
    pub lookup: Duration,
    /// The most subjects one lookup may match (`PRESENCE_LOOKUP_SUBJECTS`).
    pub lookup_subjects: usize,
    /// The parts of one lookup asked at once (`PRESENCE_RECALL_PARALLEL`).
    pub recall_parallel: usize,
    /// The presence streams of the other regions, sourced into this one,
    /// each only under its region's own subjects (`prefix`): a stream holds
    /// the beats it sourced too, and two regions that took each other's
    /// whole stream would send every beat round for ever (measured:
    /// 4 700 messages a second over the leaf link, idle).
    pub sources: Vec<Remote>,
    /// What a lookup asks instead of `prefix`: the prefix with the token of
    /// the region a wildcard, so the beats of every region answer; `None`:
    /// the prefix.
    pub lookup_prefix: Option<String>,
}

impl Settings {
    pub fn from_config(c: &Config) -> Settings {
        let b = &c.bus;
        Settings {
            servers: b.servers.iter().map(|u| u.to_string()).collect(),
            credentials: b.credentials.clone(),
            username: b.username.clone(),
            password: b.password.clone(),
            connect_timeout: b.connect_timeout_ms,
            reconnect_first: b.reconnect_first_ms,
            partitions: u32::try_from(b.partitions).unwrap_or(u32::MAX),
            window: u32::try_from(b.window).unwrap_or(u32::MAX),
            streams: u32::try_from(b.streams).unwrap_or(u32::MAX),
            stream: b.stream.clone(),
            queue_prefix: b.queue_prefix.clone(),
            consumer: b.consumer.clone(),
            live_prefix: b.live_prefix.clone(),
            ack_prefix: b.ack_prefix.clone(),
            replicas: b.stream_replicas,
            max_age: b.stream_max_age_secs,
            max_bytes: b.stream_max_bytes,
            ack_wait: b.ack_wait_ms,
            max_deliver: u32::try_from(b.max_deliver).unwrap_or(u32::MAX),
            publish_timeout: b.stored_timeout_ms,
            clock_skew: b.clock_skew_ms,
            queue_events: b.live_queue_events,
            dedup_window: b.live_dedup_ms,
            ping: b.ping_secs,
            verify_live: true,
            live_origin: crate::subject::STORED,
            own_live: true,
            duplicate_window: b.dedup_window_secs,
            max_message_bytes: c.limits.max_event_bytes + c.limits.frame_overhead_bytes,
            recall_most: c.limits.max_filter_limit,
            max_indexed: c.limits.max_indexed_tags.max(1),
            gone_keep: b.gone_keep_days,
            presence: c.presence.shared.then(|| {
                let (p, r) = (&c.presence, &c.region);
                // The rules of the config make sure the names hold the region.
                let peers = if r.is_on() { r.peer_list() } else { Vec::new() };
                let sources: Vec<Remote> = peers
                    .into_iter()
                    .filter_map(|(region, domain)| {
                        let stream = r.stream_of(&p.stream, &region)?;
                        // Its own beats only: its stream holds ours too
                        // (sourced), and taking those back is a loop.
                        let prefix = r.subject_of(&p.subject_prefix, &region)?;
                        Some(Remote { region, domain, stream, prefix })
                    })
                    .collect();
                SharedPresence {
                    stream: p.stream.clone(),
                    prefix: p.subject_prefix.clone(),
                    replicas: p.stream_replicas,
                    max_bytes: p.stream_max_bytes,
                    lifetime: p.lifetime_secs,
                    lookup: p.lookup_ms,
                    lookup_subjects: p.lookup_subjects,
                    recall_parallel: p.recall_parallel.max(1),
                    lookup_prefix: if sources.is_empty() { None } else { r.subject_of(&p.subject_prefix, "*") },
                    sources,
                }
            }),
            inbox: b.inbox_prefix.clone(),
            regions: c.region.is_on().then(|| {
                let r = &c.region;
                let peers = r
                    .peer_list()
                    .into_iter()
                    .filter_map(|(region, domain)| {
                        let stream = r.stream_of(&r.out_stream, &region)?;
                        let prefix = r.subject_of(&r.out_prefix, &region)?;
                        Some(Remote { region, domain, stream, prefix })
                    })
                    .collect();
                Regions {
                    name: r.name.clone(),
                    out_stream: r.out_stream.clone(),
                    out_prefix: r.out_prefix.clone(),
                    in_stream: r.in_stream.clone(),
                    in_consumer: r.in_consumer.clone(),
                    peers,
                    max_age: r.max_age_secs,
                    max_bytes: r.stream_max_bytes,
                    beat_prefix: r.beat_prefix.clone(),
                    beat: r.beat_ms,
                    silence: r.silence_ms,
                    max_senders: r.max_senders,
                }
            }),
        }
    }

    /// These settings for the program in `mode` (`serve`, `write`, …): its
    /// replies come to `<BUS_INBOX_PREFIX>.<mode>`, which the permissions of
    /// its user of NATS allow and those of the other modes do not
    /// (spec/security.md 4.2), and it publishes the live subjects of its
    /// mode alone ([`Settings::live_origin`]).
    pub fn of_mode(mut self, mode: &str) -> Settings {
        // `serve` publishes what is only live; every other mode what is stored.
        self.live_origin = if mode == "serve" { crate::subject::LIVE_ONLY } else { crate::subject::STORED };
        if !self.inbox.is_empty() {
            self.inbox = format!("{}.{mode}", self.inbox);
        }
        self
    }

    /// The stream part `part` lives in.
    pub fn stream_of(&self, part: u32) -> u32 {
        part % self.streams.max(1)
    }

    /// The name of stream `n`: `BUS_STREAM` itself when there is one.
    pub fn stream_name(&self, n: u32) -> String {
        if self.streams <= 1 {
            self.stream.clone()
        } else {
            format!("{}_{n}", self.stream)
        }
    }

    /// The bytes one stream of the queue may hold: its share of
    /// `BUS_STREAM_MAX_BYTES`, the total of the queue.
    pub fn stream_max_bytes(&self) -> u64 {
        self.max_bytes / u64::from(self.streams.max(1))
    }

    /// The names of every stream of the queue.
    pub fn stream_names(&self) -> Vec<String> {
        (0..self.streams.max(1)).map(|n| self.stream_name(n)).collect()
    }

    /// The subjects of the jobs of stream `n`: `<prefix>.*` of the one
    /// stream, `<prefix>.s<n>.*` of many.
    pub fn job_subjects(&self, n: u32) -> String {
        if self.streams <= 1 {
            format!("{}.*", self.queue_prefix)
        } else {
            format!("{}.s{n}.*", self.queue_prefix)
        }
    }

    /// The subject of part `part` of the queue.
    pub fn part_subject(&self, part: u32) -> String {
        if self.streams <= 1 {
            format!("{}.{part}", self.queue_prefix)
        } else {
            format!("{}.s{}.{part}", self.queue_prefix, self.stream_of(part))
        }
    }

    /// The durable consumer of part `part`.
    pub fn part_consumer(&self, part: u32) -> String {
        format!("{}_{part}", self.consumer)
    }

    /// The subjects of the deleted ids of stream `n`: `<prefix>.gone.<id>`
    /// in the one stream, `<prefix>.gone.<n>.<id>` in stream `n` of many.
    /// Every stream holds every deleted id: a submit is checked against its
    /// own stream, whichever part the event and its deletion went to.
    pub fn gone_subjects(&self, n: u32) -> String {
        if self.streams <= 1 {
            format!("{}.gone.*", self.queue_prefix)
        } else {
            format!("{}.gone.{n}.*", self.queue_prefix)
        }
    }

    /// The subject of one deleted id in stream `n`.
    pub fn gone_subject(&self, n: u32, id: &EventId) -> String {
        if self.streams <= 1 {
            format!("{}.gone.{}", self.queue_prefix, id.hex().as_str())
        } else {
            format!("{}.gone.{n}.{}", self.queue_prefix, id.hex().as_str())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_of_the_table() {
        let c = Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap();
        let s = Settings::from_config(&c);
        assert_eq!(s.ack_prefix, "vrelay.ack");
        assert_eq!(s.part_subject(3), "vrelay.write.3");
        assert_eq!(s.part_consumer(3), "vrelay_write_3");
        assert_eq!((s.partitions, s.window, s.streams), (4, 128, 1));
        assert_eq!(s.duplicate_window.as_secs(), 120);
        let id = EventId([0xab; 32]);
        assert_eq!(s.gone_subject(0, &id), format!("vrelay.write.gone.{}", "ab".repeat(32)));
        assert_eq!(s.gone_subjects(0), "vrelay.write.gone.*");
        assert_eq!(s.stream_names(), ["VRELAY_WRITE"]);
        assert_eq!(s.job_subjects(0), "vrelay.write.*");
    }

    #[test]
    fn several_streams() {
        let c = Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap();
        let mut s = Settings::from_config(&c);
        s.streams = 4;
        assert_eq!(s.stream_names(), ["VRELAY_WRITE_0", "VRELAY_WRITE_1", "VRELAY_WRITE_2", "VRELAY_WRITE_3"]);
        assert_eq!((s.stream_of(6), s.part_subject(6).as_str(), s.job_subjects(2).as_str()), (2, "vrelay.write.s2.6", "vrelay.write.s2.*"));
        let id = EventId([0xab; 32]);
        assert_eq!(s.gone_subject(3, &id), format!("vrelay.write.gone.3.{}", "ab".repeat(32)));
        assert_eq!(s.gone_subjects(3), "vrelay.write.gone.3.*");
    }

    #[test]
    fn one_region_and_two() {
        let base = [("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")];
        let one = Settings::from_config(&Config::load_from(base).unwrap());
        assert!(one.regions.is_none());
        let p = one.presence.clone().unwrap();
        assert!(p.sources.is_empty() && p.lookup_prefix.is_none(), "a lookup as before");
        assert_eq!((one.inbox.as_str(), one.clone().of_mode("serve").inbox.as_str()), ("_INBOX.vrelay", "_INBOX.vrelay.serve"));
        let eu = base.into_iter().chain([
            ("VRELAY_BUS_QUEUE_PREFIX", "vrelay.eu.write"),
            ("VRELAY_BUS_ACK_PREFIX", "vrelay.eu.ack"),
            ("VRELAY_BUS_STREAM", "VRELAY_WRITE_EU"),
            ("VRELAY_PRESENCE_SUBJECT_PREFIX", "vrelay.eu.presence"),
            ("VRELAY_PRESENCE_STREAM", "VRELAY_PRESENCE_EU"),
            ("VRELAY_REGION_NAME", "eu"),
            ("VRELAY_REGION_PEERS", "us,ap:asia"),
            ("VRELAY_REGION_OUT_STREAM", "VRELAY_OUT_EU"),
            ("VRELAY_REGION_IN_STREAM", "VRELAY_IN_EU"),
            ("VRELAY_REGION_OUT_PREFIX", "vrelay.eu.out"),
        ]);
        let s = Settings::from_config(&Config::load_from(eu).unwrap());
        let r = s.regions.clone().unwrap();
        let peers: Vec<_> = r.peers.iter().map(|p| (p.region.as_str(), p.api(), p.stream.as_str(), p.prefix.as_str())).collect();
        assert_eq!(
            peers,
            [("us", "$JS.us.API".to_string(), "VRELAY_OUT_US", "vrelay.us.out"), ("ap", "$JS.asia.API".to_string(), "VRELAY_OUT_AP", "vrelay.ap.out")]
        );
        let p = s.presence.unwrap();
        assert_eq!(p.sources.iter().map(|x| x.stream.as_str()).collect::<Vec<_>>(), ["VRELAY_PRESENCE_US", "VRELAY_PRESENCE_AP"]);
        assert_eq!(p.sources.iter().map(|x| x.prefix.as_str()).collect::<Vec<_>>(), ["vrelay.us.presence", "vrelay.ap.presence"], "each region's own beats");
        assert_eq!(p.lookup_prefix.as_deref(), Some("vrelay.*.presence"));
        let id = EventId([0xab; 32]);
        assert_eq!(Regions::told("vrelay.us.out", &Regions::gone_subject("vrelay.us.out", &id)), Some(Told::Gone(id)));
        assert_eq!(Regions::told("vrelay.us.out", &Regions::deletion_subject("vrelay.us.out")), Some(Told::Deletion));
        assert_eq!(Regions::told("vrelay.us.out", "vrelay.us.outx.del"), None);
        assert_eq!(Regions::told("vrelay.us.out", "vrelay.us.out.gone.zz"), None);
    }

    #[test]
    fn the_bytes_of_the_queue_are_its_total() {
        let c = Config::load_from([
            ("VRELAY_ENV_FILE", "/nonexistent"),
            ("VRELAY_GATE_REQUIRE_KEY", "no"),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
            ("VRELAY_BUS_STREAM_MAX_BYTES", "1073741824"),
        ])
        .unwrap();
        let mut s = Settings::from_config(&c);
        assert_eq!(s.stream_max_bytes(), 1 << 30, "one stream holds it all");
        s.streams = 4;
        assert_eq!(s.stream_max_bytes(), 1 << 28, "four streams a quarter each: NATS is asked for the total, not four times it");
    }
}
