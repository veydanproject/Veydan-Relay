// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The statistics endpoint of `serve` and `write` on the
//! store and the bus in memory (and on Cassandra when
//! `VRELAY_TEST_CASSANDRA` names a node), asked over HTTP with the very
//! requests the agent of the server sends (the request line, `Host`,
//! `User-Agent`, `Connection: close`, a `Content-Type` and
//! `Content-Length` with a body), its answers read into the shapes it reads.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use nostr::prelude::*;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use vrelay::stats::{Clock, StatsHandle};
use vrelay::Serve;
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::{Bus, Settings as BusSettings};
use vrelay_config::{Config, Live};
use vrelay_proto::stats::{day_of, parse_date, KeyHasher, Sketch, DAY_SECS};
use vrelay_proto::{Event as VEvent, EventId, Filter};
use vrelay_store::memory::MemoryStore;
use vrelay_store::{DayRow, Doomed, Keep, Put, Queued, Store, StoreError};

const APP_KEY: &str = "app-key-of-the-tests";
const HOST: &str = "relay.test";
/// The token of the endpoint in these tests: made up, no secret.
const TOKEN: &str = "made-up-token-of-the-stats-tests-0123456789";
const WAIT: Duration = Duration::from_secs(5);
/// 2026-11-22 09:30 UTC: day 20779, period 230, in the overlap with 231.
const NOW: u64 = 1_795_339_800;
/// The key of the network of the golden vector: 00 01 … 1f.
const NETWORK_KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn network_key() -> [u8; 32] {
    vrelay::stats::key_bytes(NETWORK_KEY).unwrap()
}

/// A clock the test moves.
fn clock(at: u64) -> (Arc<AtomicU64>, Clock) {
    let t = Arc::new(AtomicU64::new(at));
    let c = t.clone();
    (t, Arc::new(move || c.load(Ordering::Relaxed)))
}

fn dir() -> std::path::PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-stats-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn vars(with_key: bool, more: &[(&str, &str)]) -> Vec<(String, String)> {
    let d = dir();
    std::fs::write(d.join("app.key"), APP_KEY).unwrap();
    std::fs::write(d.join("stats.key"), format!("{NETWORK_KEY}\n")).unwrap();
    std::fs::write(d.join("stats.token"), format!("{TOKEN}\n")).unwrap();
    let mut v: Vec<(String, String)> = vec![
        ("VRELAY_ENV_FILE".into(), d.join("none.env").display().to_string()),
        ("VRELAY_NET_LISTEN".into(), "127.0.0.1:0".into()),
        ("VRELAY_NET_HTTP_LISTEN".into(), "127.0.0.2:0".into()),
        ("VRELAY_GATE_APP_KEY_FILE".into(), d.join("app.key").display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS".into(), HOST.into()),
        ("VRELAY_BUS_PARTITIONS".into(), "4".into()),
        ("VRELAY_WRITE_CONCURRENCY".into(), "4".into()),
        ("VRELAY_SUBS_SHARDS".into(), "16".into()),
        ("VRELAY_PRESENCE_SHARDS".into(), "4".into()),
        ("VRELAY_STATS_LISTEN".into(), "127.0.0.1:0".into()),
        ("VRELAY_STATS_NODE".into(), "test-node".into()),
        ("VRELAY_STATS_SHARDS".into(), "4".into()),
        ("VRELAY_STATS_TOKEN_FILE".into(), d.join("stats.token").display().to_string()),
        // A sign-in is written at once, as these tests count it (the wait of a
        // key never written: src/stats/mod.rs, its own test).
        ("VRELAY_STATS_LAST_SEEN_FIRST_SECS".into(), "0".into()),
    ];
    if with_key {
        v.push(("VRELAY_STATS_KEY_FILE".into(), d.join("stats.key").display().to_string()));
    }
    for (k, val) in more {
        v.retain(|(n, _)| n != k);
        v.push((k.to_string(), val.to_string()));
    }
    v
}

struct Running {
    ws: SocketAddr,
    stats: Option<SocketAddr>,
    handle: Option<StatsHandle>,
    stop: Option<oneshot::Sender<()>>,
    stop_writer: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    /// A clean stop: the connections closed, the sketches and the last seen written.
    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = self.task.await;
        let _ = self.stop_writer.take().unwrap().send(());
    }

    fn stats(&self) -> SocketAddr {
        self.stats.expect("the endpoint listens")
    }
}

async fn start(store: Arc<dyn Store>, clock: Clock, with_key: bool, more: &[(&str, &str)]) -> Running {
    let config = Config::load_from(vars(with_key, more)).expect("the settings of the test");
    let bus: Arc<dyn Bus> = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let (stop_writer, writer_rx) = oneshot::channel::<()>();
    let (s2, b2, c2) = (store.clone(), bus.clone(), config.clone());
    tokio::spawn(async move {
        vrelay_writer::run(&c2, s2, b2, async move {
            let _ = writer_rx.await;
        })
        .await
        .unwrap();
    });
    let serve = Serve::bind_clocked(Arc::new(Live::new(config)), store, bus, clock).await.expect("bound");
    let (ws, stats, handle) = (serve.ws_addrs()[0], serve.stats_addr(), serve.stats());
    let (stop, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        serve
            .run(async move {
                let _ = rx.await;
            })
            .await;
    });
    Running { ws, stats, handle, stop: Some(stop), stop_writer: Some(stop_writer), task }
}

// ---- the requests of the agent of the server, byte for byte ----

/// What the agent of the server sends, and the status and body of
/// the answer.
async fn ask(addr: SocketAddr, method: &str, path: &str, body: Option<&[u8]>) -> (u16, Value) {
    let mut s = TcpStream::connect(addr).await.expect("the endpoint answers");
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nUser-Agent: vrelay-tests\r\nConnection: close\r\nAuthorization: Bearer {TOKEN}\r\n");
    if body.is_some() {
        head.push_str("Content-Type: application/json\r\n");
    }
    if let Some(b) = body {
        head.push_str(&format!("Content-Length: {}\r\n", b.len()));
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes()).await.unwrap();
    if let Some(b) = body {
        s.write_all(b).await.unwrap();
    }
    s.flush().await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(WAIT, s.read_to_end(&mut raw)).await.expect("an answer in time").expect("read");
    let end = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("a head");
    let head = String::from_utf8_lossy(&raw[..end]).to_string();
    let status: u16 = head.split(' ').nth(1).unwrap().parse().unwrap();
    assert!(head.to_ascii_lowercase().contains("content-type: application/json"), "{head}");
    let len: usize = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap())).unwrap();
    let body = &raw[end + 4..];
    assert_eq!(body.len(), len);
    (status, serde_json::from_slice(body).unwrap_or(Value::Null))
}

async fn get(addr: SocketAddr, path: &str) -> (u16, Value) {
    ask(addr, "GET", path, None).await
}

async fn last_seen(addr: SocketAddr, keys: &[String]) -> (u16, Value) {
    let body = json!({ "keys": keys }).to_string();
    ask(addr, "POST", "/stats/v1/last-seen", Some(body.as_bytes())).await
}

/// The agent's `Now`.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct Now {
    v: u32,
    now: u64,
    date: String,
    epoch: u64,
    connections: u64,
    signed_in: u64,
    keys: u64,
    #[serde(default)]
    online: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

/// The agent's `Days`, `Day`.
#[derive(Debug, Deserialize)]
struct Days {
    v: u32,
    #[serde(default)]
    days: Vec<Day>,
}

#[derive(Debug, Deserialize)]
struct Day {
    date: String,
    sketch: String,
    #[serde(default, rename = "final")]
    is_final: bool,
}

/// The agent's `Seen`.
#[derive(Debug, Deserialize)]
struct Seen {
    v: u32,
    now: u64,
    #[serde(default)]
    seen: BTreeMap<String, Option<u64>>,
    #[serde(default)]
    online: Vec<String>,
}

/// A sketch as a reader of the endpoint takes it: 5464 characters of base64.
fn sketch_of(text: &str) -> Sketch {
    assert_eq!(text.len(), 5464);
    Sketch::from_bytes(&base64::engine::general_purpose::STANDARD.decode(text).unwrap()).unwrap()
}

/// The sketch of `keys` under the period `epoch` of the key of the network.
fn expected(keys: &[&Keys], epoch: u64) -> Sketch {
    let h = KeyHasher::new(&network_key(), epoch);
    let mut s = Sketch::new();
    for k in keys {
        s.insert_hash(h.hash(&k.public_key().to_bytes()));
    }
    s
}

async fn now_of(addr: SocketAddr) -> Now {
    let (status, v) = get(addr, "/stats/v1/now").await;
    assert_eq!(status, 200, "{v}");
    serde_json::from_value(v).unwrap()
}

async fn days_of(addr: SocketAddr, from: &str, to: &str, epoch: u64) -> Vec<Day> {
    let (status, v) = get(addr, &format!("/stats/v1/days?from={from}&to={to}&epoch={epoch}")).await;
    assert_eq!(status, 200, "{v}");
    let d: Days = serde_json::from_value(v).unwrap();
    assert_eq!(d.v, 1);
    d.days
}

async fn seen_of(addr: SocketAddr, keys: &[String]) -> Seen {
    let (status, v) = last_seen(addr, keys).await;
    assert_eq!(status, 200, "{v}");
    let s: Seen = serde_json::from_value(v).unwrap();
    assert_eq!(s.v, 1);
    s
}

// ---- a client ----

struct Client {
    ws: WebSocketStream<TcpStream>,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let req = format!("ws://{HOST}/?key={APP_KEY}").into_client_request().unwrap();
        let (ws, _) = tokio_tungstenite::client_async(req, tcp).await.unwrap();
        Client { ws }
    }

    async fn next(&mut self) -> Value {
        loop {
            match tokio::time::timeout(WAIT, self.ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => return serde_json::from_str(t.as_str()).unwrap(),
                Ok(Some(Ok(_))) => continue,
                other => panic!("no frame in time: {other:?}"),
            }
        }
    }

    async fn until(&mut self, pred: impl Fn(&Value) -> bool) -> Value {
        loop {
            let v = self.next().await;
            if pred(&v) {
                return v;
            }
        }
    }

    /// Connected and signed in with `keys` (the challenge comes at open).
    async fn signed_in(addr: SocketAddr, keys: &Keys) -> Client {
        let mut c = Client::connect(addr).await;
        let first = c.next().await;
        assert_eq!(first[0], "AUTH");
        c.sign_in(keys, first[1].as_str().unwrap()).await;
        c
    }

    async fn sign_in(&mut self, keys: &Keys, challenge: &str) {
        let relay = format!("ws://{HOST}/");
        let ev = event(keys, 22242, &[&["challenge", challenge], &["relay", &relay]], "");
        self.ws.send(Message::text(json!(["AUTH", ev]).to_string())).await.unwrap();
        let id = ev.id.to_hex();
        let v = self.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        assert_eq!(v[2], true, "signed in: {v}");
    }

    async fn publish(&mut self, ev: &nostr::prelude::Event) {
        self.ws.send(Message::text(json!(["EVENT", ev]).to_string())).await.unwrap();
        let id = ev.id.to_hex();
        let v = self.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        assert_eq!(v[2], true, "{v}");
    }

    async fn close(mut self) {
        let _ = self.ws.close(None).await;
    }
}

fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str) -> nostr::prelude::Event {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::now()).finalize(keys).unwrap()
}

fn hex(k: &Keys) -> String {
    k.public_key().to_hex()
}

/// Waits until `pred` holds of the last seen of `keys`.
async fn seen_until(addr: SocketAddr, keys: &[String], pred: impl Fn(&Seen) -> bool) -> Seen {
    let until = Instant::now() + WAIT;
    loop {
        let s = seen_of(addr, keys).await;
        if pred(&s) || Instant::now() > until {
            return s;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---- the tests ----

#[tokio::test(flavor = "multi_thread")]
async fn the_users_are_counted_and_only_the_keys_asked_are_answered() {
    let store = Arc::new(MemoryStore::new());
    let (t, clk) = clock(NOW);
    let relay = start(store.clone(), clk, true, &[]).await;
    let addr = relay.stats();
    let (alice, bob, carol) = (Keys::generate(), Keys::generate(), Keys::generate());
    // Alice on two connections, bob on one, one connection not signed in.
    let mut a1 = Client::signed_in(relay.ws, &alice).await;
    let a2 = Client::signed_in(relay.ws, &alice).await;
    let b = Client::signed_in(relay.ws, &bob).await;
    let mut anon = Client::connect(relay.ws).await;
    let _ = anon.next().await;
    let now = now_of(addr).await;
    assert_eq!((now.v, now.now, now.date.as_str(), now.epoch), (1, NOW, "2026-11-22", 230));
    assert_eq!((now.connections, now.signed_in, now.keys, now.reason.as_deref()), (4, 3, 2, None));
    let online = sketch_of(now.online.as_deref().unwrap());
    assert_eq!(online, expected(&[&alice, &bob], 230), "the registers of the two keys, alice once");
    assert!((online.estimate() - 2.0).abs() < 0.01, "{}", online.estimate());
    // Today, under both periods of the overlap, from memory: not final.
    for epoch in [230, 231] {
        let days = days_of(addr, "2026-11-22", "2026-11-22", epoch).await;
        assert_eq!(days.len(), 1);
        assert_eq!((days[0].date.as_str(), days[0].is_final), ("2026-11-22", false));
        assert_eq!(sketch_of(&days[0].sketch), expected(&[&alice, &bob], epoch));
    }
    assert!(days_of(addr, "2026-11-22", "2026-11-22", 229).await.is_empty(), "not a period of today");
    assert!(days_of(addr, "2026-10-21", "2026-11-21", 230).await.is_empty(), "nothing of those days");
    // The default period is today's.
    let (status, v) = get(addr, "/stats/v1/days?from=2026-11-22&to=2026-11-22").await;
    assert_eq!((status, v["epoch"].as_u64()), (200, Some(230)));

    // The last seen: connected now, offline after the close, never seen.
    let asked = vec![hex(&alice), hex(&bob), hex(&carol)];
    let s = seen_of(addr, &asked).await;
    assert_eq!(s.now, NOW);
    assert_eq!(s.seen.keys().cloned().collect::<Vec<_>>(), { let mut k = asked.clone(); k.sort(); k }, "the keys asked, no other");
    assert_eq!((s.seen[&hex(&alice)], s.seen[&hex(&bob)], s.seen[&hex(&carol)]), (Some(NOW), Some(NOW), None));
    assert_eq!(s.online.len(), 2);
    t.store(NOW + 100, Ordering::Relaxed);
    b.close().await;
    let s = seen_until(addr, &asked, |s| !s.online.contains(&hex(&bob))).await;
    assert_eq!(s.seen[&hex(&bob)], Some(NOW + 100), "the exact time of the last close");
    assert_eq!(s.online, vec![hex(&alice)]);
    // One of alice's two closed: still connected, still now.
    a2.close().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = seen_of(addr, &[hex(&alice)]).await;
    assert_eq!((s.seen[&hex(&alice)], s.online.len()), (Some(NOW + 100), 1));
    assert_eq!((now_of(addr).await.signed_in, now_of(addr).await.keys), (1, 1));
    // The queue reaches the store: the sign-ins and bob's close.
    let until = Instant::now() + WAIT;
    while store.last_seen(&[bob.public_key().to_bytes()]).await.unwrap() != [(bob.public_key().to_bytes(), NOW + 100)] {
        assert!(Instant::now() < until, "bob's close in the store");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(store.last_seen(&[carol.public_key().to_bytes()]).await.unwrap(), []);

    // An event stored: the time to its stored answer is in the load.
    a1.publish(&event(&alice, 1, &[], "hello")).await;
    let (status, node) = get(addr, "/stats/v1/node").await;
    assert_eq!(status, 200);
    assert_eq!((node["v"].as_u64(), node["mode"].as_str(), node["node"].as_str()), (Some(1), Some("serve"), Some("test-node")));
    assert_eq!((node["connections"].as_u64(), node["peers"].as_u64(), node["signed_in"].as_u64()), (Some(2), Some(0), Some(1)));
    assert_eq!(node["connections_max"].as_u64(), Some(20_000));
    assert_eq!(node["region"], Value::Null, "one region");
    assert_eq!(node["datacenter"].as_str(), Some("dc1"));
    assert!(node["stored_p50_ms"].as_f64().is_some() && node["stored_p95_ms"].as_f64().is_some(), "{node}");
    assert_eq!(node["since_start"]["ok_stored"].as_u64(), Some(1));
    assert!(node["since_start"]["stats_requests"].as_u64().unwrap() > 5);
    assert!(node["since_start"]["last_seen_written"].as_u64().unwrap() >= 3);

    // What is not of the contract.
    let word = |v: &Value| v["error"].as_str().unwrap_or("").to_string();
    let many: Vec<String> = (0..1001).map(|i| format!("{i:064x}")).collect();
    let (status, v) = last_seen(addr, &many).await;
    assert_eq!((status, word(&v)), (400, "bad_request".to_string()), "1001 keys");
    assert!(v["message"].as_str().is_some());
    let (status, _) = last_seen(addr, &many[..1000]).await;
    assert_eq!(status, 200, "1000 keys");
    for bad in [vec![], vec!["AB".repeat(32)], vec![hex(&alice), hex(&alice)], vec!["ab".into()]] {
        assert_eq!(last_seen(addr, &bad).await.0, 400, "{bad:?}");
    }
    assert_eq!(ask(addr, "POST", "/stats/v1/last-seen", Some(b"not json")).await.0, 400);
    let big = vec![b' '; 128 * 1024 + 1];
    let (status, v) = ask(addr, "POST", "/stats/v1/last-seen", Some(&big)).await;
    assert_eq!((status, word(&v)), (413, "too_large".to_string()));
    let (status, v) = get(addr, "/stats/v1/last-seen").await;
    assert_eq!((status, word(&v)), (405, "method_not_allowed".to_string()));
    let (status, v) = get(addr, "/stats/v1/everything").await;
    assert_eq!((status, word(&v)), (404, "not_found".to_string()));
    for q in [
        "from=2026-11-22&to=2026-11-21",
        "from=2026-10-20&to=2026-11-22",
        "from=2026-11-22&to=2026-11-23",
        "from=2026-11-22",
        "from=2026-11-22&to=2026-11-22&epoch=x",
        "from=2026-11-22&to=2026-11-22&more=1",
        "from=2026-02-30&to=2026-11-22",
    ] {
        let (status, v) = get(addr, &format!("/stats/v1/days?{q}")).await;
        assert_eq!((status, word(&v)), (400, "bad_request".to_string()), "{q}");
    }
    // 32 days apart is the most.
    assert_eq!(get(addr, "/stats/v1/days?from=2026-10-21&to=2026-11-22").await.0, 200);
    a1.close().await;
    anon.close().await;
    relay.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_request_too_many_is_busy() {
    let (_, clk) = clock(NOW);
    let relay = start(Arc::new(MemoryStore::new()), clk, true, &[("VRELAY_STATS_MAX_REQUESTS", "1")]).await;
    let addr = relay.stats();
    // A request whose head never ends holds the one turn.
    let mut slow = TcpStream::connect(addr).await.unwrap();
    slow.write_all(b"GET /stats/v1/now HTTP/1.1\r\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (status, v) = get(addr, "/stats/v1/now").await;
    assert_eq!((status, v["error"].as_str()), (429, Some("busy")));
    // Its head ends: answered, and the turn is free again.
    slow.write_all(format!("Host: x\r\nAuthorization: Bearer {TOKEN}\r\n\r\n").as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    slow.read_to_end(&mut raw).await.unwrap();
    assert!(raw.starts_with(b"HTTP/1.1 200"));
    assert_eq!(get(addr, "/stats/v1/now").await.0, 200);
    relay.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_day_turns_at_midnight_and_the_period_with_it() {
    let store = Arc::new(MemoryStore::new());
    // 2026-11-22 23:59:50.
    let day = parse_date("2026-11-22").unwrap();
    let (t, clk) = clock((day + 1) * DAY_SECS - 10);
    let relay = start(store.clone(), clk, true, &[]).await;
    let addr = relay.stats();
    let handle = relay.handle.clone().unwrap();
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let a = Client::signed_in(relay.ws, &alice).await;
    let b = Client::signed_in(relay.ws, &bob).await;
    b.close().await;
    seen_until(addr, &[hex(&bob)], |s| s.online.is_empty()).await;
    // 00:00:05 of the next day: the tick turns it.
    t.store((day + 1) * DAY_SECS + 5, Ordering::Relaxed);
    handle.tick().await;
    let days = days_of(addr, "2026-11-22", "2026-11-23", 230).await;
    assert_eq!(days.iter().map(|d| (d.date.as_str(), d.is_final)).collect::<Vec<_>>(), [("2026-11-22", true), ("2026-11-23", false)]);
    assert_eq!(sketch_of(&days[0].sketch), expected(&[&alice, &bob], 230), "the day that ended, from the store");
    assert_eq!(sketch_of(&days[1].sketch), expected(&[&alice], 230), "alice, signed in before midnight, is active on the new day");
    let rows = store.stats_days("test-node", 230, day, day).await.unwrap();
    assert_eq!(Sketch::from_bytes(&rows[0].sketch).unwrap(), expected(&[&alice, &bob], 230), "written after its end");

    // The last day of period 230 (20789) and the first of 231 alone (20790).
    let last = 231 * 90 - 1;
    t.store(last * DAY_SECS + 60, Ordering::Relaxed);
    handle.tick().await;
    t.store((last + 1) * DAY_SECS + 60, Ordering::Relaxed);
    handle.tick().await;
    let (from, to) = (vrelay_proto::stats::date_of(last), vrelay_proto::stats::date_of(last + 1));
    let under_230 = days_of(addr, &from, &to, 230).await;
    assert_eq!(under_230.iter().map(|d| d.date.as_str()).collect::<Vec<_>>(), [from.as_str()]);
    let under_231 = days_of(addr, &from, &to, 231).await;
    assert_eq!(under_231.iter().map(|d| d.date.as_str()).collect::<Vec<_>>(), [from.as_str(), to.as_str()]);
    assert_eq!(sketch_of(&under_231[1].sketch), expected(&[&alice], 231));
    assert_eq!(now_of(addr).await.epoch, 231);
    assert_eq!(sketch_of(now_of(addr).await.online.as_deref().unwrap()), expected(&[&alice], 231), "online under the new period");
    a.close().await;
    relay.stop().await;
}

/// A restart on the same store, as the store in memory or Cassandra keeps it.
async fn a_restart_keeps_today_on(store: Arc<dyn Store>, node: &str) {
    let (t, clk) = clock(NOW);
    let more = [("VRELAY_STATS_NODE", node)];
    let relay = start(store.clone(), clk.clone(), true, &more).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let a = Client::signed_in(relay.ws, &alice).await;
    t.store(NOW + 30, Ordering::Relaxed);
    a.close().await;
    seen_until(relay.stats(), &[hex(&alice)], |s| s.online.is_empty()).await;
    relay.stop().await;
    // A new process of the same node: today's registers and alice's close are there.
    t.store(NOW + 60, Ordering::Relaxed);
    let relay = start(store.clone(), clk, true, &more).await;
    let addr = relay.stats();
    let days = days_of(addr, "2026-11-22", "2026-11-22", 230).await;
    assert_eq!(sketch_of(&days[0].sketch), expected(&[&alice], 230), "today's sketch kept over the restart");
    let s = seen_of(addr, &[hex(&alice), hex(&bob)]).await;
    assert_eq!((s.seen[&hex(&alice)], s.seen[&hex(&bob)]), (Some(NOW + 30), None), "the last close from the store");
    let b = Client::signed_in(relay.ws, &bob).await;
    let days = days_of(addr, "2026-11-22", "2026-11-22", 230).await;
    assert_eq!(sketch_of(&days[0].sketch), expected(&[&alice, &bob], 230));
    b.close().await;
    relay.stop().await;
    let rows = store.stats_days(node, 230, day_of(NOW), day_of(NOW)).await.unwrap();
    assert_eq!(Sketch::from_bytes(&rows[0].sketch).unwrap(), expected(&[&alice, &bob], 230), "written at the clean stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_keeps_today_in_memory() {
    a_restart_keeps_today_on(Arc::new(MemoryStore::new()), "test-node").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_keeps_today_on_cassandra() {
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    use vrelay_store::cassandra::{CassandraStore, Options};
    let run = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let keyspace = format!("vrelay_stats_{run}");
    let cfg = Config::load_from([
        ("VRELAY_STORE_NODES", addr.clone()),
        ("VRELAY_STORE_KEYSPACE", keyspace.clone()),
        ("VRELAY_STORE_REQUEST_TIMEOUT_MS", "20000".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", HOST.to_string()),
    ])
    .unwrap();
    CassandraStore::migrate(&cfg).await.expect("migrate");
    let store = Arc::new(CassandraStore::open(&cfg, Options::from_config(&cfg)).await.expect("open"));
    assert!(store.cluster_name().await.unwrap().is_some_and(|n| !n.is_empty()), "the name of the cluster");
    // An older time written after a newer one does not lower it.
    let k = [0x5a; 32];
    store.last_seen_put(&k, NOW, 3600).await.unwrap();
    store.last_seen_put(&k, NOW - 600, 3600).await.unwrap();
    assert_eq!(store.last_seen(&[k]).await.unwrap(), [(k, NOW)]);
    a_restart_keeps_today_on(store, "cass-node").await;
    if std::env::var("VRELAY_TEST_KEEP").is_err() {
        let session = scylla::client::session_builder::SessionBuilder::new().known_node(addr).build().await.unwrap();
        let _ = session.query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), ()).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_endpoint_or_the_key_nothing_is_written() {
    // No endpoint: no socket, no counting.
    let store = Arc::new(MemoryStore::new());
    let (_, clk) = clock(NOW);
    let relay = start(store.clone(), clk.clone(), true, &[("VRELAY_STATS_LISTEN", "")]).await;
    assert!(relay.stats.is_none() && relay.handle.is_none());
    let alice = Keys::generate();
    let mut a = Client::signed_in(relay.ws, &alice).await;
    a.publish(&event(&alice, 1, &[], "x")).await;
    a.close().await;
    relay.stop().await;
    assert_eq!(store.stats_writes(), 0);

    // The endpoint without the key: the counts, no sketch, no last seen.
    let relay = start(store.clone(), clk, false, &[]).await;
    assert!(relay.handle.is_none());
    let addr = relay.stats();
    let a1 = Client::signed_in(relay.ws, &alice).await;
    let a2 = Client::signed_in(relay.ws, &alice).await;
    let now = now_of(addr).await;
    assert_eq!((now.connections, now.signed_in, now.keys, now.online, now.reason.as_deref()), (2, 2, 1, None, Some("no_key")));
    let (status, v) = get(addr, "/stats/v1/days?from=2026-11-22&to=2026-11-22").await;
    assert_eq!((status, v["error"].as_str()), (503, Some("no_key")));
    let (status, v) = last_seen(addr, &[hex(&alice)]).await;
    assert_eq!((status, v["error"].as_str()), (503, Some("no_key")));
    let (status, node) = get(addr, "/stats/v1/node").await;
    assert_eq!((status, node["signed_in"].as_u64(), node["last_seen_queue"].clone()), (200, Some(2), Value::Null));
    a1.close().await;
    a2.close().await;
    relay.stop().await;
    assert_eq!(store.stats_writes(), 0, "nothing about a user written");
}

/// The store in memory whose last seen does not answer.
struct NoLastSeen(MemoryStore);

#[async_trait]
impl Store for NoLastSeen {
    async fn put(&self, e: &VEvent, keep: Keep) -> Result<Put, StoreError> {
        self.0.put(e, keep).await
    }
    async fn put_queued(&self, e: &VEvent, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        self.0.put_queued(e, keep, q).await
    }
    async fn deletes(&self, by: &VEvent) -> Result<Vec<Doomed>, StoreError> {
        self.0.deletes(by).await
    }
    async fn delete(&self, by: &VEvent) -> Result<u32, StoreError> {
        self.0.delete(by).await
    }
    async fn query(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<VEvent>, StoreError> {
        self.0.query(f, cap, now).await
    }
    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.0.items(f, cap, now).await
    }
    async fn ready(&self) -> Result<(), StoreError> {
        Ok(())
    }
    async fn stats_day_put(&self, node: &str, epoch: u64, day: u64, sketch: &[u8], ttl: u64) -> Result<(), StoreError> {
        self.0.stats_day_put(node, epoch, day, sketch, ttl).await
    }
    async fn stats_days(&self, node: &str, epoch: u64, from: u64, to: u64) -> Result<Vec<DayRow>, StoreError> {
        if from < to {
            return Err(StoreError::Unavailable("the test's store is away".into()));
        }
        self.0.stats_days(node, epoch, from, to).await
    }
    async fn last_seen_put(&self, _: &[u8; 32], _: u64, _: u64) -> Result<(), StoreError> {
        Err(StoreError::Unavailable("the test's store is away".into()))
    }
    async fn last_seen(&self, _: &[[u8; 32]]) -> Result<Vec<([u8; 32], u64)>, StoreError> {
        Err(StoreError::Unavailable("the test's store is away".into()))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_away_is_store_unavailable_and_nothing_partial() {
    let (_, clk) = clock(NOW);
    let relay = start(Arc::new(NoLastSeen(MemoryStore::new())), clk, true, &[]).await;
    let addr = relay.stats();
    let alice = Keys::generate();
    let a = Client::signed_in(relay.ws, &alice).await;
    // A key connected here is answered from memory; one that is not needs the store.
    assert_eq!(seen_of(addr, &[hex(&alice)]).await.seen[&hex(&alice)], Some(NOW));
    let (status, v) = last_seen(addr, &[hex(&alice), hex(&Keys::generate())]).await;
    assert_eq!((status, v["error"].as_str(), v.get("seen")), (503, Some("store_unavailable"), None));
    let (status, v) = get(addr, "/stats/v1/days?from=2026-11-20&to=2026-11-22").await;
    assert_eq!((status, v["error"].as_str()), (503, Some("store_unavailable")));
    // The writes failed are counted, the relay serves on.
    let until = Instant::now() + WAIT;
    loop {
        let (_, node) = get(addr, "/stats/v1/node").await;
        if node["since_start"]["last_seen_failed"].as_u64() >= Some(1) {
            break;
        }
        assert!(Instant::now() < until, "{node}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    a.close().await;
    relay.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_writer_answers_its_load_alone() {
    let config = Config::load_from(vars(true, &[])).unwrap();
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let bus: Arc<dyn Bus> = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let w = Arc::new(vrelay_writer::Writer::new(vrelay_writer::Settings::from_config(&config), store.clone(), bus));
    let listener = vrelay::bind_stats(&config).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let info = vrelay::node_info(&config, &*store, config.stats.node_name(vrelay_net::host_name()).unwrap()).await;
    let endpoint = vrelay::stats::WriteEndpoint::new(w, info, vrelay::stats::system_clock());
    let task = tokio::spawn(vrelay_net::serve_plain(listener, Arc::new(endpoint), vrelay::stats_limits(&config), vrelay::stats::refuse));
    let (status, v) = get(addr, "/stats/v1/node").await;
    assert_eq!((status, v["v"].as_u64(), v["mode"].as_str(), v["node"].as_str()), (200, Some(1), Some("write"), Some("test-node")));
    assert_eq!((v["pending"].as_u64(), v["since_start"]["stored"].as_u64(), v["since_start"]["store_nanos"].as_u64()), (Some(0), Some(0), Some(0)));
    assert_eq!(get(addr, "/stats/v1/now").await.0, 404, "a writer counts no user");
    task.abort();
}

#[test]
fn a_listener_off_loopback_is_refused() {
    let e = Config::load_from(vars(true, &[("VRELAY_STATS_LISTEN", "0.0.0.0:7783")])).unwrap_err().to_string();
    assert!(e.contains("VRELAY_STATS_LISTEN=0.0.0.0:7783: not a loopback address"), "{e}");
    let e = Config::load_from(vars(true, &[("VRELAY_STATS_NODE", "Eu_2")])).unwrap_err().to_string();
    assert!(e.contains("VRELAY_STATS_NODE"), "{e}");
    let d = dir();
    std::fs::write(d.join("short.key"), "abcd\n").unwrap();
    let short = d.join("short.key").display().to_string();
    let e = Config::load_from(vars(false, &[("VRELAY_STATS_KEY_FILE", short.as_str())])).unwrap_err().to_string();
    assert!(e.contains("VRELAY_STATS_KEY_FILE") && e.contains("not 64 hex"), "{e}");
    assert!(!e.contains("abcd"), "the secret is never told");
    let c = Config::load_from(vars(true, &[])).unwrap();
    assert_eq!(c.stats.key.as_ref().map(|k| k.expose().to_string()).as_deref(), Some(NETWORK_KEY));
    assert_eq!(c.stats.listen, Some("127.0.0.1:0".parse().unwrap()));
}

/// The time of an AUTH, from its frame sent to its `OK`, with the counting
/// off (no endpoint) and on (the endpoint and the key), the same clients:
/// `cargo test --release -p vrelay --test stats bench -- --ignored --nocapture --test-threads 1`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark: run it with --release --ignored --nocapture"]
async fn bench_the_cost_of_an_auth() {
    let n: usize = std::env::var("VRELAY_STATS_BENCH_AUTHS").ok().and_then(|v| v.parse().ok()).unwrap_or(2000);
    let keys: Vec<Keys> = (0..n).map(|_| Keys::generate()).collect();
    let mut results = Vec::new();
    for (round, on) in [(0, false), (1, true), (2, false), (3, true)] {
        let (_, clk) = clock(NOW);
        let more: &[(&str, &str)] = if on { &[] } else { &[("VRELAY_STATS_LISTEN", "")] };
        let relay = start(Arc::new(MemoryStore::new()), clk, true, more).await;
        assert_eq!(relay.handle.is_some(), on);
        let mut took = Vec::with_capacity(n);
        let mut open = Vec::with_capacity(n);
        for k in &keys {
            let mut c = Client::connect(relay.ws).await;
            let first = c.next().await;
            let relay_url = format!("ws://{HOST}/");
            let ev = event(k, 22242, &[&["challenge", first[1].as_str().unwrap()], &["relay", &relay_url]], "");
            let text = json!(["AUTH", ev]).to_string();
            let id = ev.id.to_hex();
            let t = Instant::now();
            c.ws.send(Message::text(text)).await.unwrap();
            let v = c.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
            took.push(t.elapsed());
            assert_eq!(v[2], true);
            // Every key stays connected: the map grows as on a relay.
            open.push(c);
        }
        took.sort();
        let mean = took.iter().sum::<Duration>().as_secs_f64() * 1e6 / n as f64;
        let p50 = took[n / 2].as_secs_f64() * 1e6;
        let p95 = took[n * 95 / 100].as_secs_f64() * 1e6;
        eprintln!("round {round}, counting {}: {n} AUTHs, mean {mean:.1} µs, p50 {p50:.1} µs, p95 {p95:.1} µs", if on { "on " } else { "off" });
        results.push((on, mean, p50));
        for c in open {
            c.close().await;
        }
        relay.stop().await;
    }
    let avg = |on: bool| results.iter().filter(|r| r.0 == on).map(|r| r.2).sum::<f64>() / 2.0;
    eprintln!("p50 of an AUTH: off {:.1} µs, on {:.1} µs, the difference {:.1} µs", avg(false), avg(true), avg(true) - avg(false));
}

/// The last seen of a key is kept 400 days.
/// `POST /stats/v1/forget` deletes it as of now (a
/// write that tells an earlier time is lost) and out of the memory of the
/// process; at most `STATS_LAST_SEEN_READ_KEYS` keys; `503 no_key` without
/// the key of the network.
#[tokio::test(flavor = "multi_thread")]
async fn a_forget_deletes_the_last_seen_of_the_keys_asked() {
    let store = Arc::new(MemoryStore::new());
    let (t, clk) = clock(NOW);
    let relay = start(store.clone(), clk, true, &[]).await;
    let addr = relay.stats();
    let (alice, bob) = (Keys::generate(), Keys::generate());
    for k in [&alice, &bob] {
        let c = Client::signed_in(relay.ws, k).await;
        c.close().await;
    }
    let asked = vec![hex(&alice), hex(&bob)];
    seen_until(addr, &asked, |s| s.online.is_empty()).await;
    let until = Instant::now() + WAIT;
    while store.last_seen(&[alice.public_key().to_bytes()]).await.unwrap().is_empty() {
        assert!(Instant::now() < until, "alice in the store");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    t.store(NOW + 10, Ordering::Relaxed);
    let body = json!({ "keys": [hex(&alice)] }).to_string();
    let (status, v) = ask(addr, "POST", "/stats/v1/forget", Some(body.as_bytes())).await;
    assert_eq!((status, v), (200, json!({"v": 1, "forgotten": 1})));
    let s = seen_of(addr, &asked).await;
    assert_eq!((s.seen[&hex(&alice)], s.seen[&hex(&bob)].is_some()), (None, true), "alice gone, bob kept");
    // A write that tells a time before the forget does not bring it back.
    store.last_seen_put(&alice.public_key().to_bytes(), NOW, 3600).await.unwrap();
    assert!(store.last_seen(&[alice.public_key().to_bytes()]).await.unwrap().is_empty());
    // Bounds of the body.
    let many: Vec<String> = (0..101).map(|i| format!("{i:064x}")).collect();
    let body = json!({ "keys": many }).to_string();
    let (status, v) = ask(addr, "POST", "/stats/v1/forget", Some(body.as_bytes())).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("bad_request")));
    let (status, _) = ask(addr, "GET", "/stats/v1/forget", None).await;
    assert_eq!(status, 405);
    relay.stop().await;
    // Without the key of the network.
    let (_, clk) = clock(NOW);
    let relay = start(Arc::new(MemoryStore::new()), clk, false, &[]).await;
    let body = json!({ "keys": [hex(&alice)] }).to_string();
    let (status, v) = ask(relay.stats(), "POST", "/stats/v1/forget", Some(body.as_bytes())).await;
    assert_eq!((status, v["error"].as_str()), (503, Some("no_key")));
    relay.stop().await;
}

/// N9 of the second review: the last seen of any key and the forgetting of
/// anyone's rows were open to every user of the host and to a page in its
/// browser (a plain-text POST). Without the token, or from a browser, or
/// with a body that is not JSON, nothing is read or forgotten.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_agent_with_the_token_reaches_the_users() {
    let (_, clk) = clock(NOW);
    let relay = start(Arc::new(MemoryStore::new()), clk, true, &[]).await;
    let addr = relay.stats();
    let raw = |head: String| async move {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(head.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        tokio::time::timeout(WAIT, s.read_to_end(&mut out)).await.unwrap().unwrap();
        let text = String::from_utf8_lossy(&out).to_string();
        let status: u16 = text.split(' ').nth(1).unwrap().parse().unwrap();
        let body: Value = serde_json::from_str(text.split("\r\n\r\n").nth(1).unwrap_or("")).unwrap_or(Value::Null);
        (status, body["error"].as_str().unwrap_or("").to_string())
    };
    let body = json!({ "keys": ["ab".repeat(32)] }).to_string();
    let post = |path: &str, extra: &str| {
        format!("POST {path} HTTP/1.1\r\nHost: {addr}\r\n{extra}Content-Length: {}\r\n\r\n{body}", body.len())
    };
    for path in ["/stats/v1/last-seen", "/stats/v1/forget"] {
        assert_eq!(raw(post(path, "Content-Type: application/json\r\n")).await, (401, "unauthorized".into()), "{path}: no token");
        let auth = format!("Authorization: Bearer {TOKEN}\r\n");
        assert_eq!(raw(post(path, &format!("{auth}Content-Type: text/plain\r\n"))).await, (415, "unsupported_media_type".into()), "{path}");
        assert_eq!(raw(post(path, &format!("{auth}Content-Type: application/json\r\nOrigin: http://a.example\r\n"))).await, (403, "forbidden".into()));
        assert_eq!(raw(post(path, &format!("{auth}Content-Type: application/json\r\n"))).await.0, 200, "{path}: the agent's");
    }
    relay.stop().await;
}
