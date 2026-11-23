// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The paths of the endpoint (spec/stats.md 5, 6, 8, 9, 12), on the plain
//! listener of vrelay-net (`STATS_LISTEN`): `serve` answers all four,
//! `write` the load of its process alone. Every answer is JSON with
//! `"v": 1`; an error is `{"error": <word>, "message": <text>}`. The
//! listener lets through only the requests that carry the token and come
//! from no browser (vrelay-net plain.rs, spec/stats.md 1).

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use base64::Engine as _;
use serde_json::{json, Map, Value};
use vrelay_net::{Handle, Http, HttpReq, HttpResp, BUSY, FORBIDDEN, UNAUTHORIZED, UNSUPPORTED_MEDIA_TYPE};
use vrelay_proto::stats::{date_of, day_of, epoch_of_day, epochs_of_day, is_key_hex, parse_date, Sketch, MAX_DAYS_SPAN, MAX_LAST_SEEN_KEYS};
use vrelay_writer::Writer;

use super::{key_bytes, Clock, Users, Window};
use crate::metrics::add;
use crate::relay::Relay;

pub(crate) const NOW: &str = "/stats/v1/now";
pub(crate) const DAYS: &str = "/stats/v1/days";
pub(crate) const LAST_SEEN: &str = "/stats/v1/last-seen";
pub(crate) const NODE: &str = "/stats/v1/node";
/// The last seen of keys forgotten (an account removed): spec/stats.md 8.
pub(crate) const FORGET: &str = "/stats/v1/forget";

const OK: u16 = 200;
const BAD_REQUEST: u16 = 400;
const NOT_FOUND: u16 = 404;
const METHOD_NOT_ALLOWED: u16 = 405;
const TOO_LARGE: u16 = 413;
const UNAVAILABLE: u16 = 503;

fn answer(status: u16, v: &Value) -> HttpResp {
    HttpResp::json(status, serde_json::to_vec(v).unwrap_or_default())
}

fn error(status: u16, word: &str, message: impl Into<String>) -> HttpResp {
    answer(status, &json!({"error": word, "message": message.into()}))
}

/// What the plain listener refuses itself, in the words of section 9.
pub fn refuse(status: u16) -> HttpResp {
    match status {
        BUSY => error(BUSY, "busy", "more requests at once than STATS_MAX_REQUESTS"),
        TOO_LARGE => error(TOO_LARGE, "too_large", "a head or a body over the limit"),
        UNAUTHORIZED => error(UNAUTHORIZED, "unauthorized", "no token, or not this endpoint's (Authorization: Bearer, VRELAY_STATS_TOKEN_FILE)"),
        FORBIDDEN => error(FORBIDDEN, "forbidden", "a request of a browser (Origin, Sec-Fetch-*)"),
        UNSUPPORTED_MEDIA_TYPE => error(UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type", "a body of application/json only"),
        _ => error(BAD_REQUEST, "bad_request", "not a request of this contract"),
    }
}

fn b64(s: &Sketch) -> String {
    base64::engine::general_purpose::STANDARD.encode(s.to_bytes())
}

/// The words of a process for `/stats/v1/node`.
#[derive(Clone, Debug)]
pub struct NodeInfo {
    pub version: String,
    pub started_at: u64,
    /// `REGION_NAME`; empty: one region (said `null`).
    pub region: String,
    pub datacenter: String,
    /// `cluster_name` of `system.local`, read at the start.
    pub cluster: Option<String>,
    pub node: String,
}

impl NodeInfo {
    fn put(&self, o: &mut Map<String, Value>, mode: &str, now: u64) {
        o.insert("v".into(), json!(1));
        o.insert("mode".into(), json!(mode));
        o.insert("version".into(), json!(self.version));
        o.insert("started_at".into(), json!(self.started_at));
        o.insert("now".into(), json!(now));
        o.insert("region".into(), if self.region.is_empty() { Value::Null } else { json!(self.region) });
        o.insert("datacenter".into(), json!(self.datacenter));
        o.insert("cluster".into(), self.cluster.as_ref().map_or(Value::Null, |c| json!(c)));
        o.insert("node".into(), json!(self.node));
    }
}

/// The endpoint of `vrelay serve`.
pub(crate) struct ServeEndpoint {
    pub relay: Arc<Relay>,
    pub net: Handle,
    pub users: Option<Arc<Users>>,
    pub window: Arc<Window>,
    pub info: NodeInfo,
    pub clock: Clock,
}

impl Http for ServeEndpoint {
    async fn http(&self, req: HttpReq) -> HttpResp {
        add(&self.relay.counters.stats_requests);
        match (req.method.as_str(), req.path.as_str()) {
            ("GET", NOW) => self.now().await,
            ("GET", DAYS) => self.days(req.query().unwrap_or("")).await,
            ("POST", LAST_SEEN) => self.last_seen(&req.body).await,
            ("POST", FORGET) => self.forget(&req.body).await,
            ("GET", NODE) => self.node(),
            (_, NOW | DAYS | LAST_SEEN | NODE | FORGET) => error(METHOD_NOT_ALLOWED, "method_not_allowed", format!("{:.16} on {}", req.method, req.path)),
            _ => error(NOT_FOUND, "not_found", "no such path"),
        }
    }
}

fn no_key() -> HttpResp {
    error(UNAVAILABLE, "no_key", "no key of the network (VRELAY_STATS_KEY_FILE): nothing about a user is counted")
}

fn store_unavailable(e: impl std::fmt::Display) -> HttpResp {
    error(UNAVAILABLE, "store_unavailable", format!("the store did not answer: {e}"))
}

impl ServeEndpoint {
    fn signed_in(&self) -> (u64, u64) {
        match &self.users {
            Some(u) => u.counts(),
            None => self.relay.signed_in_counts(),
        }
    }

    async fn now(&self) -> HttpResp {
        let now = (self.clock)();
        let today = day_of(now);
        let epoch = epoch_of_day(today);
        let s = self.net.stats();
        let mut v = json!({"v": 1, "now": now, "date": date_of(today), "epoch": epoch,
            "connections": s.open.saturating_sub(s.open_peers)});
        let ((signed_in, keys), online) = match self.users.clone() {
            Some(u) => {
                let counted = tokio::task::spawn_blocking(move || (u.counts(), u.online_sketch(epoch))).await;
                match counted {
                    Ok((counts, sketch)) => (counts, Some(b64(&sketch))),
                    Err(e) => return error(UNAVAILABLE, "internal", e.to_string()),
                }
            }
            None => (self.signed_in(), None),
        };
        v["signed_in"] = json!(signed_in);
        v["keys"] = json!(keys);
        v["online"] = online.map_or(Value::Null, Value::String);
        if self.users.is_none() {
            v["reason"] = json!("no_key");
        }
        answer(OK, &v)
    }

    async fn days(&self, query: &str) -> HttpResp {
        let Some(users) = &self.users else { return no_key() };
        let now = users.now();
        let today = day_of(now);
        let (mut from, mut to, mut epoch) = (None, None, None);
        for part in query.split('&').filter(|p| !p.is_empty()) {
            let (name, value) = part.split_once('=').unwrap_or((part, ""));
            let ok = match name {
                "from" if from.is_none() => parse_date(value).map(|d| from = Some(d)).is_some(),
                "to" if to.is_none() => parse_date(value).map(|d| to = Some(d)).is_some(),
                "epoch" if epoch.is_none() => {
                    value.bytes().all(|b| b.is_ascii_digit()) && value.parse::<u64>().map(|e| epoch = Some(e)).is_ok()
                }
                _ => false,
            };
            if !ok {
                return error(BAD_REQUEST, "bad_request", format!("the parameter {:.16}", name));
            }
        }
        let (Some(from), Some(to)) = (from, to) else { return error(BAD_REQUEST, "bad_request", "from and to are needed") };
        if from > to || to > today || to - from > MAX_DAYS_SPAN {
            return error(BAD_REQUEST, "bad_request", format!("from <= to <= today ({}), at most {MAX_DAYS_SPAN} days apart", date_of(today)));
        }
        let epoch = epoch.unwrap_or_else(|| epoch_of_day(today));
        let mut found: BTreeMap<u64, (Sketch, bool)> = BTreeMap::new();
        for d in (from..=to).filter(|d| epochs_of_day(*d).contains(&epoch)) {
            if let Some(s) = users.held(d, epoch) {
                found.insert(d, (s.sketch, false));
            }
        }
        // The days before today this process holds nothing of: the store.
        let last_past = to.min(today.saturating_sub(1));
        let wanted = from <= last_past && (from..=last_past).any(|d| epochs_of_day(d).contains(&epoch) && !found.contains_key(&d));
        if wanted {
            match self.relay.store.stats_days(users.node(), epoch, from, last_past).await {
                Ok(rows) => {
                    for r in rows {
                        if found.contains_key(&r.day) || !epochs_of_day(r.day).contains(&epoch) || r.day > last_past {
                            continue;
                        }
                        if let Ok(s) = Sketch::from_bytes(&r.sketch) {
                            found.insert(r.day, (s, true));
                        }
                    }
                }
                Err(e) => return store_unavailable(e),
            }
        }
        let days: Vec<Value> = found.iter().map(|(d, (s, fin))| json!({"date": date_of(*d), "sketch": b64(s), "final": fin})).collect();
        answer(OK, &json!({"v": 1, "now": now, "epoch": epoch, "days": days}))
    }

    async fn last_seen(&self, body: &[u8]) -> HttpResp {
        let keys = match asked_keys(body) {
            Ok(k) => k,
            Err(why) => return error(BAD_REQUEST, "bad_request", why),
        };
        let Some(users) = &self.users else { return no_key() };
        let now = users.now();
        let mut seen = Map::new();
        let mut online = Vec::new();
        let mut ask: Vec<(String, [u8; 32], u64)> = Vec::new();
        for k in keys {
            let Some(pk) = key_bytes(&k) else { continue };
            let (here, written) = users.here(&pk);
            if here {
                seen.insert(k.clone(), json!(now));
                online.push(Value::String(k));
            } else {
                ask.push((k, pk, written));
            }
        }
        for part in ask.chunks(users.settings().read_keys) {
            let pks: Vec<[u8; 32]> = part.iter().map(|(_, pk, _)| *pk).collect();
            let stored: BTreeMap<[u8; 32], u64> = match self.relay.store.last_seen(&pks).await {
                Ok(rows) => rows.into_iter().collect(),
                Err(e) => return store_unavailable(e),
            };
            for (k, pk, written) in part {
                // What this process queued and may not have written yet.
                let mine = (*written > 0).then_some(*written);
                let t = stored.get(pk).copied().max(mine);
                seen.insert(k.clone(), t.map_or(Value::Null, |t| json!(t)));
            }
        }
        answer(OK, &json!({"v": 1, "now": now, "seen": seen, "online": online}))
    }

    /// `{"keys": [<64 hex>…]}`, at most `STATS_LAST_SEEN_READ_KEYS`: their
    /// last seen deleted as of now at `LOCAL_QUORUM` (a tombstone that wins
    /// over the writes before it, which carry the time they tell), and out
    /// of this process's map and queue; `{"v": 1, "forgotten": n}`.
    async fn forget(&self, body: &[u8]) -> HttpResp {
        let keys = match asked_keys(body) {
            Ok(k) => k,
            Err(why) => return error(BAD_REQUEST, "bad_request", why),
        };
        let Some(users) = &self.users else { return no_key() };
        let most = users.settings().read_keys;
        if keys.len() > most {
            return error(BAD_REQUEST, "bad_request", format!("1 to {most} keys"));
        }
        let pks: Vec<[u8; 32]> = keys.iter().filter_map(|k| key_bytes(k)).collect();
        if let Err(e) = self.relay.store.last_seen_forget(&pks).await {
            return store_unavailable(e);
        }
        users.forget(&pks, &self.relay.counters);
        answer(OK, &json!({"v": 1, "forgotten": pks.len()}))
    }

    fn node(&self) -> HttpResp {
        let now = (self.clock)();
        let s = self.net.stats();
        let c = &self.relay.counters;
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut o = Map::new();
        self.info.put(&mut o, "serve", now);
        let live = self.relay.live.get();
        // The window counts by the clock of the system, as its times are taken.
        let (p50, p95) = self.window.p50_p95(crate::relay::unix_now()).map_or((Value::Null, Value::Null), |(a, b)| (json!(a), json!(b)));
        let more = json!({
            "connections": s.open.saturating_sub(s.open_peers),
            "peers": s.open_peers,
            "connections_max": live.net.max_connections,
            "signed_in": self.signed_in().0,
            "subscriptions": self.relay.index.len(),
            "region_gaps_open": g(&c.region_gaps_opened).saturating_sub(g(&c.region_gaps_closed)),
            "last_seen_queue": self.users.as_ref().map_or(Value::Null, |u| json!(u.queue_len())),
            "stored_p50_ms": p50,
            "stored_p95_ms": p95,
        });
        if let Value::Object(m) = more {
            o.extend(m);
        }
        let since: [(&str, u64); 42] = [
            ("accepted", s.accepted),
            ("upgraded", s.upgraded),
            ("refused_max_connections", s.refused_max_connections),
            ("frames_in", s.frames_in),
            ("frames_out", s.frames_out),
            ("bytes_in", s.bytes_in),
            ("bytes_out", s.bytes_out),
            ("closed_slow", s.closed_slow),
            ("reqs", g(&c.reqs)),
            ("submitted", g(&c.submitted)),
            ("ok_stored", g(&c.ok_stored)),
            ("ok_duplicate", g(&c.ok_duplicate)),
            ("ok_older", g(&c.ok_older)),
            ("ok_refused", g(&c.ok_refused)),
            ("ok_late", g(&c.ok_late)),
            ("ok_unanswered", g(&c.ok_unanswered)),
            ("ok_seen", g(&c.ok_seen)),
            ("ok_checked", g(&c.ok_checked)),
            ("submit_failed", g(&c.submit_failed)),
            ("stored_sent", g(&c.stored_sent)),
            ("live_events", g(&c.live_events)),
            ("live_frames", g(&c.live_frames)),
            ("gaps", g(&c.gaps)),
            ("reconnects", g(&c.reconnects)),
            ("resubscribed", g(&c.resubscribed)),
            ("region_gaps_opened", g(&c.region_gaps_opened)),
            ("region_gaps_closed", g(&c.region_gaps_closed)),
            ("region_rounds_failed", g(&c.region_rounds_failed)),
            ("read_busy", g(&c.read_busy)),
            ("closed_busy", g(&c.closed_busy)),
            ("stats_requests", g(&c.stats_requests)),
            ("stats_flushes", g(&c.stats_flushes)),
            ("stats_flush_failed", g(&c.stats_flush_failed)),
            ("last_seen_written", g(&c.last_seen_written)),
            ("last_seen_deferred", g(&c.last_seen_deferred)),
            ("last_seen_dropped", g(&c.last_seen_dropped)),
            ("last_seen_failed", g(&c.last_seen_failed)),
            ("http", s.http),
            ("closed_idle", s.closed_idle),
            ("closed_client", s.closed_client),
            ("handshake_failed", s.handshake_failed),
            ("handshake_timeout", s.handshake_timeout),
        ];
        o.insert("since_start".into(), Value::Object(since.iter().map(|(k, v)| ((*k).to_string(), json!(v))).collect()));
        answer(OK, &Value::Object(o))
    }
}

/// The keys of a body of `/stats/v1/last-seen`: 1 to 1000, 64 lower-case
/// hex, none twice.
fn asked_keys(body: &[u8]) -> Result<Vec<String>, String> {
    let v: Value = serde_json::from_slice(body).map_err(|_| "the body is not JSON".to_string())?;
    let list = v.get("keys").and_then(Value::as_array).ok_or("no list of keys")?;
    if list.is_empty() || list.len() > MAX_LAST_SEEN_KEYS {
        return Err(format!("1 to {MAX_LAST_SEEN_KEYS} keys"));
    }
    let mut seen = HashSet::with_capacity(list.len());
    let mut out = Vec::with_capacity(list.len());
    for k in list {
        let k = k.as_str().filter(|k| is_key_hex(k)).ok_or("a key that is not 64 lower-case hex")?;
        if !seen.insert(k) {
            return Err("a key twice".into());
        }
        out.push(k.to_string());
    }
    Ok(out)
}

/// The endpoint of `vrelay write`: the load of its process.
pub struct WriteEndpoint {
    writer: Arc<Writer>,
    info: NodeInfo,
    clock: Clock,
}

impl WriteEndpoint {
    pub fn new(writer: Arc<Writer>, info: NodeInfo, clock: Clock) -> WriteEndpoint {
        WriteEndpoint { writer, info, clock }
    }

    fn node(&self) -> HttpResp {
        let now = (self.clock)();
        let w = self.writer.snapshot();
        let mut o = Map::new();
        self.info.put(&mut o, "write", now);
        o.insert("pending".into(), json!(w.parts.iter().map(|p| p.pending).sum::<u64>()));
        o.insert("waited_ms".into(), json!(w.parts.iter().map(|p| p.waited_ms).max().unwrap_or(0)));
        let nanos = |d: std::time::Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        o.insert(
            "since_start".into(),
            json!({"stored": w.stored, "duplicate": w.duplicate, "older": w.older, "refused": w.refused, "retried": w.retried,
                "poisoned": w.poisoned, "forged": w.forged, "store_calls": w.store_calls, "store_nanos": nanos(w.store_time),
                "bus_calls": w.bus_calls, "bus_nanos": nanos(w.bus_time)}),
        );
        answer(OK, &Value::Object(o))
    }
}

impl Http for WriteEndpoint {
    async fn http(&self, req: HttpReq) -> HttpResp {
        match (req.method.as_str(), req.path.as_str()) {
            ("GET", NODE) => self.node(),
            (_, NODE) => error(METHOD_NOT_ALLOWED, "method_not_allowed", format!("{:.16} on {}", req.method, req.path)),
            _ => error(NOT_FOUND, "not_found", "vrelay write answers /stats/v1/node alone"),
        }
    }
}
