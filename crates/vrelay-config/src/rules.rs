// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! What one value cannot say alone: unknown names, and the rules between
//! parameters.

use std::collections::BTreeSet;

use crate::source::Vars;
use crate::types::{AccessMode, Consistency, KeyRule, TlsMode};
use crate::{params, Config, Source, ENV_FILE_VAR, META_VARS, PREFIX};

/// The shortest secret of the invites (vguard's MIN_SECRET): a floor of
/// safety, not a setting.
const ACCESS_SECRET_MIN_BYTES: usize = 32;
/// Below a week a phone that was off for a week would miss its messages
/// (the kit's run.sh).
const RETENTION_MIN_DAYS: u64 = 7;
/// Seconds in a day.
const DAY_SECS: u64 = 24 * 60 * 60;
/// The schemes a server of NATS is reached by.
const NATS_SCHEMES: &[&str] = &["nats", "tls", "ws", "wss"];

/// The edit distance of two names, for "did you mean".
fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut prev = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cur = row[j + 1];
            row[j + 1] = if ca == *cb { prev } else { 1 + prev.min(cur).min(row[j]) };
            prev = cur;
        }
    }
    row[b.len()]
}

/// The known name closest to `name`, if near enough.
pub(crate) fn near(name: &str, known: &[String]) -> Option<String> {
    if let Some(k) = known.iter().find(|k| k.starts_with(&format!("{name}_"))) {
        return Some(k.clone());
    }
    let limit = (name.len() / 6).max(2);
    known
        .iter()
        .map(|k| (distance(name, k), k))
        .filter(|(d, _)| *d <= limit)
        .min()
        .map(|(_, k)| k.clone())
}

/// Every `VRELAY_*` name of the environment and the file that is no
/// parameter.
pub(crate) fn unknown_names(vars: &Vars, problems: &mut Vec<String>) {
    let written: Vec<String> = params().map(|p| p.given_as()).collect();
    let mut known: BTreeSet<String> = written.iter().cloned().collect();
    // The plain name of a secret has its own problem (source.rs).
    known.extend(params().filter(|p| p.secret).map(|p| p.env()));
    known.extend(META_VARS.iter().map(|s| s.to_string()));
    let names = vars.env.keys().map(|k| (k, Source::Env)).chain(vars.file.keys().map(|k| (k, Source::File)));
    for (name, source) in names {
        if source == Source::File && name == ENV_FILE_VAR {
            problems.push(format!("{name} ({}): read from the environment only", vars.place(name, source)));
            continue;
        }
        if !name.starts_with(PREFIX) || known.contains(name) {
            continue;
        }
        let hint = match near(name, &written) {
            Some(k) => format!("; did you mean {k}?"),
            None => "; spec/config.md lists them".into(),
        };
        problems.push(format!("{name} ({}): no such setting{hint}", vars.place(name, source)));
    }
}

/// Replicas a consistency level needs, at least.
fn replicas(c: Consistency) -> usize {
    match c {
        Consistency::Two => 2,
        Consistency::Three => 3,
        _ => 1,
    }
}

/// The rules between parameters, on a config whose every value read.
pub(crate) fn check(c: &Config, problems: &mut Vec<String>) {
    let mode = c.meta.mode;
    if mode.uses("NET") {
        serve_rules(c, problems);
    }
    if mode.uses("ACCESS") {
        access_rules(c, problems);
    }
    if mode.uses("STORE") {
        store_rules(c, problems);
    }
    if mode.uses("BUS") {
        bus_rules(c, problems);
    }
    if mode.uses("REGION") {
        region_rules(c, problems);
    }
    if mode.uses("STATS") {
        stats_rules(c, problems);
    }
    if mode.uses("PRESENCE") {
        presence_rules(c, problems);
    }
    if mode.uses("WRITE") && c.write.retry_first_ms > c.write.retry_max_ms {
        problems.push("VRELAY_WRITE_RETRY_FIRST_MS is above VRELAY_WRITE_RETRY_MAX_MS".into());
    }
    if mode.uses("RETENTION") {
        let days = c.retention.days.as_secs() / DAY_SECS;
        if days != 0 && days < RETENTION_MIN_DAYS {
            problems.push(format!("VRELAY_RETENTION_DAYS: {days}; 0 keeps for ever, else at least {RETENTION_MIN_DAYS}, or a phone that was off for a week misses its messages"));
        }
    }
}

/// The kinds kept in memory: an addressable one (its newest beat a key
/// and `d`) or an ephemeral one; a regular or replaceable kind was read
/// four ways (kept by none, refused by the import, stored by the writer: a
/// review). Never stored, so never in `RETENTION_KINDS`.
fn presence_rules(c: &Config, problems: &mut Vec<String>) {
    for k in &c.presence.kinds {
        if !crate::Presence::in_memory(*k) {
            problems.push(format!("VRELAY_PRESENCE_KINDS: kind {k} is neither addressable (30000-39999) nor ephemeral (20000-29999); only those are kept in memory"));
        }
        if c.retention.kinds.contains(k) {
            problems.push(format!("VRELAY_PRESENCE_KINDS and VRELAY_RETENTION_KINDS: kind {k} in both; a kind kept in memory is never stored"));
        }
    }
}

/// The endpoint of the statistics: on loopback only, never on a socket of
/// the relay's own.
fn stats_rules(c: &Config, problems: &mut Vec<String>) {
    let Some(addr) = c.stats.listen else { return };
    if !addr.ip().is_loopback() {
        problems.push(format!(
            "VRELAY_STATS_LISTEN={addr}: not a loopback address; the endpoint is for the agent of this host alone (spec/stats.md 1)"
        ));
    }
    // A token a guess could find is none.
    if c.stats.token.as_ref().is_some_and(|t| t.expose().chars().count() < 32 || t.expose().contains(char::is_whitespace)) {
        problems.push("VRELAY_STATS_TOKEN_FILE: a token of at least 32 characters on one line, with no space (openssl rand -hex 32)".into());
    }
    // Port 0 is any free port: never one of the others.
    if addr.port() != 0 && c.meta.mode.uses("NET") && (c.net.listen.contains(&addr) || c.net.http_listen == addr) {
        problems.push(format!("VRELAY_STATS_LISTEN={addr}: one of VRELAY_NET_LISTEN or VRELAY_NET_HTTP_LISTEN; the endpoint has a socket of its own"));
    }
}

/// The rules of the access modes: what `serve` and `vrelay access` read.
fn access_rules(c: &Config, problems: &mut Vec<String>) {
    if c.access.mode != AccessMode::Open {
        let mode = c.access.mode.as_str();
        let needed = [
            ("VRELAY_ACCESS_MEMBERS_FILE", c.access.members_file.is_some()),
            ("VRELAY_ACCESS_INVITES_FILE", c.access.invites_file.is_some()),
            ("VRELAY_ACCESS_SECRET_FILE", c.access.secret.is_some()),
            ("VRELAY_ACCESS_PUBLIC_URL", c.access.public_url.is_some()),
        ];
        for (name, given) in needed {
            if !given {
                problems.push(format!("{name}: needed when VRELAY_ACCESS_MODE={mode}"));
            }
        }
    }
    if let Some(s) = &c.access.secret {
        if s.expose().len() < ACCESS_SECRET_MIN_BYTES {
            problems.push(format!("VRELAY_ACCESS_SECRET_FILE: the key of the invites is at least {ACCESS_SECRET_MIN_BYTES} bytes of random"));
        }
    }
}

/// The rules of what only `serve` reads: the sockets, TLS, the gate, the
/// sign-in, the memories (the access modes: [`access_rules`]).
fn serve_rules(c: &Config, problems: &mut Vec<String>) {
    let mut bad = |s: String| problems.push(s);

    // NET
    if c.net.listen.is_empty() {
        bad("VRELAY_NET_LISTEN: no address; the clients could not connect".into());
    }
    let unique: BTreeSet<_> = c.net.listen.iter().collect();
    if unique.len() != c.net.listen.len() {
        bad("VRELAY_NET_LISTEN: an address twice".into());
    }
    if c.net.listen.contains(&c.net.http_listen) {
        bad("VRELAY_NET_HTTP_LISTEN: one of VRELAY_NET_LISTEN".into());
    }
    if c.net.ping_secs >= c.net.idle_secs {
        bad(format!(
            "VRELAY_NET_PING_SECS ({}) must be below VRELAY_NET_IDLE_SECS ({}), or a live client is closed as idle",
            c.net.ping_secs.as_secs(),
            c.net.idle_secs.as_secs()
        ));
    }
    if c.net.ip_max_connections > c.net.max_connections {
        bad("VRELAY_NET_IP_MAX_CONNECTIONS is above VRELAY_NET_MAX_CONNECTIONS".into());
    }
    if c.net.max_head_bytes < c.access.api_max_header_bytes {
        bad("VRELAY_NET_MAX_HEAD_BYTES is below VRELAY_ACCESS_API_MAX_HEADER_BYTES; the longest Authorization would not fit".into());
    }
    if c.net.read_buffer_bytes > c.net.max_frame_bytes {
        bad("VRELAY_NET_READ_BUFFER_BYTES is above VRELAY_NET_MAX_FRAME_BYTES".into());
    }
    let need = c.limits.max_event_bytes.saturating_add(c.limits.frame_overhead_bytes);
    if c.net.max_frame_bytes < need {
        bad(format!(
            "VRELAY_NET_MAX_FRAME_BYTES ({}) must hold VRELAY_LIMITS_MAX_EVENT_BYTES + VRELAY_LIMITS_FRAME_OVERHEAD_BYTES ({need})",
            c.net.max_frame_bytes
        ));
    }

    // TLS
    let files = [("VRELAY_TLS_CERT_FILE", &c.tls.cert_file), ("VRELAY_TLS_KEY_FILE", &c.tls.key_file)];
    for (name, file) in files {
        match (c.tls.mode, file) {
            (TlsMode::Files, None) => bad(format!("{name}: needed with VRELAY_TLS_MODE=files")),
            (TlsMode::Off, Some(_)) => bad(format!("{name}: given, but VRELAY_TLS_MODE=off")),
            _ => {}
        }
    }

    // GATE
    let key_needed = match c.gate.require_key {
        KeyRule::Yes => true,
        KeyRule::No => false,
        KeyRule::Auto => c.access.mode != AccessMode::Channel,
    };
    if key_needed && c.gate.app_key.is_none() {
        bad("VRELAY_GATE_APP_KEY_FILE: needed, as a key is required (VRELAY_GATE_REQUIRE_KEY, VRELAY_ACCESS_MODE)".into());
    }
    if c.gate.app_key.is_some() && c.gate.app_key == c.gate.peer_key {
        bad("VRELAY_GATE_PEER_KEY_FILE: the same key as the app key; a client would read as a peer".into());
    }
    if key_needed && c.gate.key_param.is_empty() && c.gate.key_header.is_empty() {
        bad("VRELAY_GATE_KEY_PARAM and VRELAY_GATE_KEY_HEADER: both empty, a key could not be given".into());
    }
    if c.gate.proxy_protocol && c.gate.trusted_proxies.is_empty() {
        bad("VRELAY_GATE_PROXY_PROTOCOL: on, but VRELAY_GATE_TRUSTED_PROXIES is empty".into());
    }

    // AUTH
    if c.auth.relay_hosts.is_empty() {
        bad("VRELAY_AUTH_RELAY_HOSTS: no name of the relay; nobody could sign in".into());
    }
    if c.auth.max_held_bytes < c.net.max_frame_bytes {
        bad("VRELAY_AUTH_MAX_HELD_BYTES is below VRELAY_NET_MAX_FRAME_BYTES; one largest frame would not be held".into());
    }

    // ACCESS: access_rules.

    // PRESENCE: presence_rules.
    if c.bus.submit_retry_first_ms > c.bus.submit_retry_max_ms {
        bad("VRELAY_BUS_SUBMIT_RETRY_FIRST_MS is above VRELAY_BUS_SUBMIT_RETRY_MAX_MS".into());
    }

    // SUBS: the shares of the answers and of the keys. A share larger than
    // what it is a share of is taken as that whole (the code clamps), so a
    // smaller total of a test or a small server needs no other change.
    let s = &c.subs;
    if s.answer_page_bytes < c.limits.max_event_bytes {
        bad("VRELAY_SUBS_ANSWER_PAGE_BYTES is below VRELAY_LIMITS_MAX_EVENT_BYTES; a page must hold the largest event".into());
    }
    if s.answer_net_bytes < s.answer_addr_bytes {
        bad("VRELAY_SUBS_ANSWER_NET_BYTES is below VRELAY_SUBS_ANSWER_ADDR_BYTES; the wider tier must hold the address".into());
    }
    if s.max_keys_per_net < s.max_keys_per_addr {
        bad("VRELAY_SUBS_MAX_KEYS_PER_NET is below VRELAY_SUBS_MAX_KEYS_PER_ADDR; the wider tier must hold the address".into());
    }
    if s.net_prefix_bits > c.net.ip6_prefix_bits {
        bad("VRELAY_SUBS_NET_PREFIX_BITS is above VRELAY_NET_IP6_PREFIX_BITS; the wider tier must hold the address".into());
    }
    if c.net.ip6_net_max_connections < c.net.ip_max_connections {
        bad("VRELAY_NET_IP6_NET_MAX_CONNECTIONS is below VRELAY_NET_IP_MAX_CONNECTIONS; the wider tier must hold the address".into());
    }
    if c.net.ip6_net_upgrades_waiting < c.net.ip_upgrades_waiting {
        bad("VRELAY_NET_IP6_NET_UPGRADES_WAITING is below VRELAY_NET_IP_UPGRADES_WAITING; the wider tier must hold the address".into());
    }
}

fn store_rules(c: &Config, problems: &mut Vec<String>) {
    let mut bad = |s: String| problems.push(s);
    if c.store.nodes.is_empty() {
        bad("VRELAY_STORE_NODES: no node of Cassandra".into());
    }
    if c.store.username.is_empty() != c.store.password.is_none() {
        bad("VRELAY_STORE_USERNAME and VRELAY_STORE_PASSWORD_FILE: both or neither".into());
    }
    if matches!(c.store.read_consistency, Consistency::Any | Consistency::EachQuorum) {
        bad(format!("VRELAY_STORE_READ_CONSISTENCY: {} is for writes only", c.store.read_consistency.as_str()));
    }
    replication_rules(c, &mut bad);
    let dcs = c.store.datacenters();
    let copies = c.store.local_copies();
    for (name, level) in [("VRELAY_STORE_WRITE_CONSISTENCY", c.store.write_consistency), ("VRELAY_STORE_READ_CONSISTENCY", c.store.read_consistency)] {
        let local = matches!(level, Consistency::LocalQuorum | Consistency::LocalOne);
        if copies > 0 && replicas(level) > copies {
            bad(format!("{name}: {} needs more copies than this datacenter has ({copies}, VRELAY_STORE_REPLICATION_FACTOR or VRELAY_STORE_REPLICATION)", level.as_str()));
        }
        if local && c.store.local_dc.trim().is_empty() {
            bad(format!("VRELAY_STORE_LOCAL_DC: needed by {name}={}", level.as_str()));
        }
        // Any other level waits for the other datacenters, or may be
        // answered by one of them (spec/cluster.md 1.2).
        if dcs.len() > 1 && !local {
            bad(format!("{name}: {} with more than one datacenter in VRELAY_STORE_REPLICATION; only local_quorum or local_one", level.as_str()));
        }
    }
}

/// `VRELAY_STORE_REPLICATION` and `VRELAY_STORE_REPLICATION_FACTOR`: one
/// says the copies of this datacenter, the other of every one; given both,
/// they must agree, so that neither is silently left out.
fn replication_rules(c: &Config, bad: &mut impl FnMut(String)) {
    let s = &c.store;
    if s.replication.is_empty() {
        return;
    }
    let range = crate::find(crate::Store::PARAMS, "replication_factor").range;
    for (dc, n) in &s.replication {
        let copies = u64::try_from(*n).unwrap_or(u64::MAX);
        if let Some(r) = range.filter(|r| copies < r.lo || copies > r.hi) {
            bad(format!("VRELAY_STORE_REPLICATION: {dc}:{n}, copies out of range, {}..={}", r.lo, r.hi));
        }
    }
    let Some((_, here)) = s.replication.iter().find(|(dc, _)| *dc == s.local_dc) else {
        bad(format!(
            "VRELAY_STORE_REPLICATION: no {} (VRELAY_STORE_LOCAL_DC); the keyspace must keep copies where this server reads",
            s.local_dc
        ));
        return;
    };
    let factor_given = c.source("VRELAY_STORE_REPLICATION_FACTOR").is_some_and(|src| src != Source::Default);
    if factor_given && *here != s.replication_factor {
        bad(format!(
            "VRELAY_STORE_REPLICATION_FACTOR ({}) and VRELAY_STORE_REPLICATION ({}:{here}) differ; give the copies once, in VRELAY_STORE_REPLICATION",
            s.replication_factor, s.local_dc
        ));
    }
}

fn bus_rules(c: &Config, problems: &mut Vec<String>) {
    let mut bad = |s: String| problems.push(s);
    if c.bus.servers.is_empty() {
        bad("VRELAY_BUS_SERVERS: no server of NATS".into());
    }
    for s in &c.bus.servers {
        if !NATS_SCHEMES.contains(&s.scheme()) {
            bad(format!("VRELAY_BUS_SERVERS: {s} is not one of {}://", NATS_SCHEMES.join("://, ")));
        }
    }
    let prefixes = [
        ("VRELAY_BUS_QUEUE_PREFIX", &c.bus.queue_prefix),
        ("VRELAY_BUS_LIVE_PREFIX", &c.bus.live_prefix),
        ("VRELAY_BUS_ACK_PREFIX", &c.bus.ack_prefix),
    ];
    for (i, (na, a)) in prefixes.iter().enumerate() {
        for (nb, b) in &prefixes[i + 1..] {
            if a == b || a.starts_with(&format!("{b}.")) || b.starts_with(&format!("{a}.")) {
                bad(format!("{na} and {nb}: the subjects overlap"));
            }
        }
    }
    if c.bus.dedup_window_secs > c.bus.stream_max_age_secs {
        bad("VRELAY_BUS_DEDUP_WINDOW_SECS is above VRELAY_BUS_STREAM_MAX_AGE_SECS; JetStream refuses such a stream".into());
    }
    if c.bus.streams > c.bus.partitions {
        bad(format!(
            "VRELAY_BUS_STREAMS: {} streams for {} parts (VRELAY_BUS_PARTITIONS); a stream holds one part at least",
            c.bus.streams, c.bus.partitions
        ));
    }

}

/// A name of a region: lower-case letters and digits, a letter first (a
/// token of a subject, and in upper case the end of a stream's name).
fn region_name_ok(name: &str) -> bool {
    name.chars().next().is_some_and(|c| c.is_ascii_lowercase()) && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

/// The names of more than one region (spec/cluster.md 2.2): every name of
/// this region's JetStream holds the region, so that those of the others
/// can be made of it, and no two regions share a subject a stream takes.
fn region_rules(c: &Config, problems: &mut Vec<String>) {
    let mut bad = |s: String| problems.push(s);
    let r = &c.region;
    if !r.is_on() {
        if !r.peers.is_empty() {
            bad("VRELAY_REGION_PEERS: other regions without VRELAY_REGION_NAME, the name of this one".into());
        }
        return;
    }
    if !region_name_ok(&r.name) {
        bad(format!("VRELAY_REGION_NAME: {:?} is not lower-case letters and digits, a letter first", r.name));
        return;
    }
    let peers = r.peer_list();
    for (i, (name, domain)) in peers.iter().enumerate() {
        if !region_name_ok(name) {
            bad(format!("VRELAY_REGION_PEERS: {name:?} is not lower-case letters and digits, a letter first"));
        }
        if domain.is_empty() || !domain.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-') {
            bad(format!("VRELAY_REGION_PEERS: the domain of {name} ({domain:?}) is not letters, digits, _ or -"));
        }
        if *name == r.name {
            bad(format!("VRELAY_REGION_PEERS: {name} is this region (VRELAY_REGION_NAME)"));
        }
        if peers[..i].iter().any(|(n, _)| n == name) {
            bad(format!("VRELAY_REGION_PEERS: {name} twice"));
        }
    }
    let mut subjects = vec![
        ("VRELAY_BUS_QUEUE_PREFIX", &c.bus.queue_prefix),
        ("VRELAY_BUS_ACK_PREFIX", &c.bus.ack_prefix),
        ("VRELAY_REGION_OUT_PREFIX", &r.out_prefix),
    ];
    let mut streams = vec![("VRELAY_BUS_STREAM", &c.bus.stream), ("VRELAY_REGION_OUT_STREAM", &r.out_stream), ("VRELAY_REGION_IN_STREAM", &r.in_stream)];
    if c.presence.shared {
        subjects.push(("VRELAY_PRESENCE_SUBJECT_PREFIX", &c.presence.subject_prefix));
        streams.push(("VRELAY_PRESENCE_STREAM", &c.presence.stream));
    }
    for (name, s) in &subjects {
        if r.subject_of(s, "x").is_none() {
            bad(format!("{name}: {s} holds the region {} as none of its tokens, or as more than one (vrelay.{}.…)", r.name, r.name));
        }
    }
    for (name, s) in &streams {
        if r.stream_of(s, "x").is_none() {
            bad(format!("{name}: {s} does not end in _{} (the region, VRELAY_REGION_NAME)", r.name.to_ascii_uppercase()));
        }
    }
    // The outbox and the beat beside the rest (the others are bus_rules').
    let overlap = |a: &str, b: &str| a == b || a.starts_with(&format!("{b}.")) || b.starts_with(&format!("{a}."));
    let out = &r.out_prefix;
    let others = subjects.iter().filter(|(n, _)| *n != "VRELAY_REGION_OUT_PREFIX").copied().chain([("VRELAY_BUS_LIVE_PREFIX", &c.bus.live_prefix)]);
    for (name, s) in others.clone() {
        if overlap(s, out) {
            bad(format!("VRELAY_REGION_OUT_PREFIX and {name}: the subjects overlap"));
        }
    }
    for (name, s) in others.chain([("VRELAY_REGION_OUT_PREFIX", out)]) {
        if overlap(s, &r.beat_prefix) {
            bad(format!("VRELAY_REGION_BEAT_PREFIX and {name}: the subjects overlap"));
        }
    }
    // The beat (spec/cluster.md 2.6): one late beat is no gap.
    if r.silence_ms < r.beat_ms.saturating_mul(2) {
        bad(format!(
            "VRELAY_REGION_SILENCE_MS ({}) is below twice VRELAY_REGION_BEAT_MS ({}); one late beat would open a gap",
            r.silence_ms.as_millis(),
            r.beat_ms.as_millis()
        ));
    }
    if r.catchup_retry_first_ms > r.catchup_retry_max_ms {
        bad("VRELAY_REGION_CATCHUP_RETRY_FIRST_MS is above VRELAY_REGION_CATCHUP_RETRY_MAX_MS".into());
    }
    // The catch-up of a peer's gap reads its datacenter, named as the peer.
    // Empty, the keyspace keeps copies in this datacenter alone (a review:
    // it passed). The runs of a process only: the tests of the store in
    // memory read every section (`Mode::All`) and keep no keyspace.
    if c.meta.mode.uses("STORE") && c.meta.mode != crate::Mode::All && !peers.is_empty() && c.store.replication.is_empty() {
        bad("VRELAY_STORE_REPLICATION: empty with VRELAY_REGION_PEERS; the keyspace would keep no copy in the datacenter of a peer: name every datacenter and its copies".into());
    }
    if c.meta.mode.uses("STORE") && !c.store.replication.is_empty() {
        for (name, _) in &peers {
            if !c.store.replication.iter().any(|(dc, _)| dc == name) {
                bad(format!(
                    "VRELAY_STORE_REPLICATION: no {name}, a region of VRELAY_REGION_PEERS; its gaps are caught up from its datacenter of that name"
                ));
            }
        }
    }
}
