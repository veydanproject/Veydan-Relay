// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! `serve` and a writer in one process on the store and the bus in memory,
//! driven over WebSockets as the app drives it: sign in, write, read back,
//! live, duplicates, replaceable events, deletion, presence, ephemeral
//! events, the wait for the sign-in in both ways of the challenge.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use nostr::prelude::*;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use vrelay::Serve;
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::{Bus, Settings as BusSettings};
use vrelay_config::{Config, Live};
use vrelay_store::memory::MemoryStore;
use vrelay_store::Store;

const APP_KEY: &str = "app-key-of-the-tests";
const PEER_KEY: &str = "peer-key-of-the-tests";
const HOST: &str = "relay.test";
const WAIT: Duration = Duration::from_secs(5);

struct Running {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    stop_writer: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = self.stop_writer.take().unwrap().send(());
        let _ = self.task.await;
    }
}

fn vars(more: &[(&str, &str)]) -> Vec<(String, String)> {
    static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-e2e-{}-{}", std::process::id(), SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("app.key"), APP_KEY).unwrap();
    std::fs::write(d.join("peer.key"), PEER_KEY).unwrap();
    let mut v: Vec<(String, String)> = vec![
        ("VRELAY_ENV_FILE".into(), d.join("none.env").display().to_string()),
        ("VRELAY_NET_LISTEN".into(), "127.0.0.1:0".into()),
        ("VRELAY_NET_HTTP_LISTEN".into(), "127.0.0.2:0".into()),
        ("VRELAY_STATS_LISTEN".into(), String::new()),
        ("VRELAY_GATE_APP_KEY_FILE".into(), d.join("app.key").display().to_string()),
        ("VRELAY_GATE_PEER_KEY_FILE".into(), d.join("peer.key").display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS".into(), HOST.into()),
        ("VRELAY_BUS_PARTITIONS".into(), "4".into()),
        ("VRELAY_WRITE_CONCURRENCY".into(), "4".into()),
        ("VRELAY_SUBS_SHARDS".into(), "16".into()),
        ("VRELAY_PRESENCE_SHARDS".into(), "4".into()),
    ];
    for (k, val) in more {
        v.retain(|(n, _)| n != k);
        v.push((k.to_string(), val.to_string()));
    }
    v
}

async fn start(more: &[(&str, &str)]) -> Running {
    let config = Config::load_from(vars(more)).expect("the settings of the test");
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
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
    let live = Arc::new(Live::new(config));
    let serve = Serve::bind(live, store, bus).await.expect("bound");
    let addr = serve.ws_addrs()[0];
    let (stop, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        serve
            .run(async move {
                let _ = rx.await;
            })
            .await;
    });
    Running { addr, stop: Some(stop), stop_writer: Some(stop_writer), task }
}

struct Client {
    ws: WebSocketStream<TcpStream>,
}

impl Client {
    async fn connect(addr: SocketAddr, key: &str) -> Client {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let req = format!("ws://{HOST}/?key={key}").into_client_request().unwrap();
        let (ws, _) = tokio_tungstenite::client_async(req, tcp).await.unwrap();
        Client { ws }
    }

    async fn send(&mut self, v: Value) {
        self.ws.send(Message::text(v.to_string())).await.unwrap();
    }

    /// The next frame, or None after `wait`.
    async fn next_within(&mut self, wait: Duration) -> Option<Value> {
        loop {
            match tokio::time::timeout(wait, self.ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => return Some(serde_json::from_str(t.as_str()).unwrap()),
                Ok(Some(Ok(_))) => continue,
                _ => return None,
            }
        }
    }

    async fn next(&mut self) -> Value {
        self.next_within(WAIT).await.expect("a frame in time")
    }

    /// Frames until one `pred` takes; the ones before it, and it.
    async fn until(&mut self, pred: impl Fn(&Value) -> bool) -> (Vec<Value>, Value) {
        let mut before = Vec::new();
        loop {
            let v = self.next().await;
            if pred(&v) {
                return (before, v);
            }
            before.push(v);
        }
    }

    async fn ok(&mut self, ev: &nostr::prelude::Event) -> (bool, String) {
        self.send(json!(["EVENT", ev])).await;
        let id = ev.id.to_hex();
        let (_, v) = self.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        (v[2].as_bool().unwrap(), v[3].as_str().unwrap().to_string())
    }

    /// A REQ until its EOSE: the events before it.
    async fn req(&mut self, sub: &str, filter: Value) -> Vec<Value> {
        self.send(json!(["REQ", sub, filter])).await;
        let (before, _) = self.until(|v| v[0] == "EOSE" && v[1] == sub).await;
        before.into_iter().filter(|v| v[0] == "EVENT" && v[1] == sub).map(|v| v[2].clone()).collect()
    }

    async fn sign_in(&mut self, keys: &Keys, challenge: &str) {
        let ev = auth(keys, challenge);
        self.send(json!(["AUTH", ev])).await;
        let id = ev.id.to_hex();
        let (_, v) = self.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        assert_eq!(v[2], true, "signed in: {v}");
    }
}

fn now() -> u64 {
    Timestamp::now().as_secs()
}

fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> nostr::prelude::Event {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap()
}

fn auth(keys: &Keys, challenge: &str) -> nostr::prelude::Event {
    let relay = format!("ws://{HOST}/");
    event(keys, 22242, &[&["challenge", challenge], &["relay", &relay]], "", now())
}

fn ids(events: &[Value]) -> Vec<String> {
    events.iter().map(|e| e["id"].as_str().unwrap().to_string()).collect()
}

#[tokio::test]
async fn a_conversation_end_to_end() {
    let relay = start(&[]).await;
    let alice = Keys::generate();
    let pa = alice.public_key().to_hex();

    // a: the challenge at once, signed in.
    let mut a = Client::connect(relay.addr, APP_KEY).await;
    let first = a.next().await;
    assert_eq!(first[0], "AUTH", "a challenge at open: {first}");
    a.sign_in(&alice, first[1].as_str().unwrap()).await;

    // b: alice's other device, listening live.
    let mut b = Client::connect(relay.addr, APP_KEY).await;
    let c = b.next().await;
    b.sign_in(&alice, c[1].as_str().unwrap()).await;
    assert!(b.req("live", json!({"kinds":[1059,21059],"#p":[pa],"limit":0})).await.is_empty());

    // A wrap to alice from a throwaway key: stored, then live on b.
    let wrap1 = event(&Keys::generate(), 1059, &[&["p", &pa]], "sealed 1", now() - 3600);
    let t = Instant::now();
    assert_eq!(a.ok(&wrap1).await, (true, String::new()));
    let ok_ms = t.elapsed();
    let (_, live) = b.until(|v| v[0] == "EVENT").await;
    let live_ms = t.elapsed();
    assert_eq!(live[1], "live");
    assert_eq!(live[2]["id"], wrap1.id.to_hex());
    eprintln!("e2e latency (memory store and bus): OK {ok_ms:?}, live on another connection {live_ms:?}");

    // Read back, with a second one.
    let wrap2 = event(&Keys::generate(), 1059, &[&["p", &pa]], "sealed 2", now() - 60);
    assert_eq!(a.ok(&wrap2).await, (true, String::new()));
    let got = a.req("inbox", json!({"kinds":[1059],"#p":[pa]})).await;
    assert_eq!(ids(&got), [wrap2.id.to_hex(), wrap1.id.to_hex()], "newest first");

    // The same event again: OK true, the words of strfry.
    assert_eq!(a.ok(&wrap1).await, (true, "duplicate: have this event".to_string()));

    // A replaceable one: the newest stays.
    let old = event(&alice, 0, &[], r#"{"name":"old"}"#, now() - 100);
    let new = event(&alice, 0, &[], r#"{"name":"new"}"#, now() - 10);
    assert!(a.ok(&new).await.0);
    let (taken, words) = a.ok(&old).await;
    assert!(!taken && words.starts_with("replaced:"), "{words}");
    let got = a.req("profile", json!({"kinds":[0],"authors":[pa]})).await;
    assert_eq!(ids(&got), [new.id.to_hex()]);

    // Kind 5 deletes an event of its author.
    let note = event(&alice, 1, &[], "to go", now() - 5);
    assert!(a.ok(&note).await.0);
    assert_eq!(a.req("note", json!({"ids":[note.id.to_hex()]})).await.len(), 1);
    let del = event(&alice, 5, &[&["e", &note.id.to_hex()]], "", now());
    assert!(a.ok(&del).await.0);
    assert!(a.req("note2", json!({"ids":[note.id.to_hex()]})).await.is_empty(), "deleted");

    // Presence: kept in memory, given as if stored.
    let beat = event(&alice, 30315, &[&["d", "veydan"], &["expiration", &(now() + 300).to_string()]], "online", now());
    assert_eq!(a.ok(&beat).await, (true, String::new()));
    let got = b.req("presence", json!({"kinds":[30315],"authors":[pa],"#d":["veydan"]})).await;
    assert_eq!(ids(&got), [beat.id.to_hex()]);

    // An ephemeral one: live, and asked for within its lifetime.
    let typing = event(&Keys::generate(), 21059, &[&["p", &pa]], "typing", now());
    assert_eq!(a.ok(&typing).await, (true, String::new()));
    let (_, live) = b.until(|v| v[0] == "EVENT" && v[1] == "live").await;
    assert_eq!(live[2]["id"], typing.id.to_hex());
    let got = a.req("typing", json!({"kinds":[21059],"#p":[pa]})).await;
    assert_eq!(ids(&got), [typing.id.to_hex()]);

    // A peer reads everything, signed in or not.
    let mut p = Client::connect(relay.addr, PEER_KEY).await;
    let got = p.req("peer", json!({"kinds":[1059],"#p":[pa]})).await;
    assert_eq!(got.len(), 2);
    relay.stop().await;
}

#[tokio::test]
async fn the_wait_for_the_sign_in_with_the_challenge_at_open() {
    let relay = start(&[]).await;
    let alice = Keys::generate();
    let pa = alice.public_key().to_hex();
    let mut a = Client::connect(relay.addr, APP_KEY).await;
    let c = a.next().await;
    assert_eq!(c[0], "AUTH");
    // The question comes before the AUTH: held, answered after its OK.
    a.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pa]}])).await;
    assert!(a.next_within(Duration::from_millis(200)).await.is_none(), "held");
    let ev = auth(&alice, c[1].as_str().unwrap());
    a.send(json!(["AUTH", ev])).await;
    let ok = a.next().await;
    assert_eq!((ok[0].as_str(), ok[2].as_bool()), (Some("OK"), Some(true)));
    let eose = a.next().await;
    assert_eq!(eose, json!(["EOSE", "dm"]));
    relay.stop().await;
}

#[tokio::test]
async fn the_wait_for_the_sign_in_the_old_stacks_way() {
    let relay = start(&[("VRELAY_AUTH_CHALLENGE_AT_OPEN", "false"), ("VRELAY_AUTH_CHALLENGE_WAIT_MS", "100")]).await;
    let alice = Keys::generate();
    let pa = alice.public_key().to_hex();
    let mut a = Client::connect(relay.addr, APP_KEY).await;
    assert!(a.next_within(Duration::from_millis(200)).await.is_none(), "no challenge at open");
    // A question that needs the sign-in asks for the challenge.
    let t = Instant::now();
    a.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pa]}])).await;
    let c = a.next().await;
    assert_eq!(c[0], "AUTH", "{c}");
    assert!(t.elapsed() >= Duration::from_millis(100), "after the challenge wait");
    // Frames after it wait too, in order.
    a.send(json!(["REQ", "profile", {"kinds":[0],"authors":[pa]}])).await;
    a.sign_in(&alice, c[1].as_str().unwrap()).await;
    assert_eq!(a.next().await, json!(["EOSE", "dm"]));
    assert_eq!(a.next().await, json!(["EOSE", "profile"]));
    // Without an AUTH the wait ends and the question is refused.
    let mut b = Client::connect(relay.addr, APP_KEY).await;
    b.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pa]}])).await;
    assert_eq!(b.next().await[0], "AUTH");
    let closed = b.next_within(Duration::from_secs(10)).await.unwrap();
    assert_eq!(closed[0], "CLOSED", "{closed}");
    assert!(closed[2].as_str().unwrap().starts_with("auth-required:"), "{closed}");
    relay.stop().await;
}

/// The old stack's order and its word for a deleted event sent again: a
/// connection hears the `OK` of its event before its own live copy, and a
/// deleted event comes back as `deleted:`, at once and later.
#[tokio::test]
async fn the_ok_first_and_a_deleted_event_stays_deleted() {
    let relay = start(&[]).await;
    let alice = Keys::generate();
    let pa = alice.public_key().to_hex();
    let mut a = Client::connect(relay.addr, APP_KEY).await;
    let c = a.next().await;
    a.sign_in(&alice, c[1].as_str().unwrap()).await;
    assert!(a.req("mine", json!({"kinds":[1, 30078],"authors":[pa],"limit":0})).await.is_empty());
    for i in 0..30 {
        let note = event(&alice, 1, &[], &format!("note {i}"), now());
        a.send(json!(["EVENT", note])).await;
        let id = note.id.to_hex();
        let (before, _) = a.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        assert!(before.iter().all(|v| v[0] != "EVENT"), "its live copy before its OK: {before:?}");
        let (_, live) = a.until(|v| v[0] == "EVENT").await;
        assert_eq!(live[2]["id"], id.as_str());
    }
    // An addressable version too (the recorded storage.delete-addressable-by-a).
    let code = event(&alice, 30078, &[&["d", "code"]], "c", now());
    a.send(json!(["EVENT", code])).await;
    let (before, _) = a.until(|v| v[0] == "OK" && v[1] == code.id.to_hex().as_str()).await;
    assert!(before.is_empty(), "{before:?}");
    a.until(|v| v[0] == "EVENT").await;

    let note = event(&alice, 1, &[], "to go", now() - 5);
    assert!(a.ok(&note).await.0);
    a.until(|v| v[0] == "EVENT").await;
    let del = event(&alice, 5, &[&["e", &note.id.to_hex()], &["k", "1"]], "", now());
    assert!(a.ok(&del).await.0);
    let deleted = (false, "deleted: user requested deletion".to_string());
    assert_eq!(a.ok(&note).await, deleted, "sent again at once");
    assert_eq!(a.ok(&note).await, deleted, "and again");
    assert!(a.req("gone", json!({"ids":[note.id.to_hex()]})).await.is_empty());
    relay.stop().await;
}

/// One `serve` on a store and a bus it shares with others (no writer).
async fn serve_on(config: Config, store: Arc<dyn Store>, bus: Arc<dyn Bus>) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let serve = Serve::bind(Arc::new(Live::new(config)), store, bus).await.expect("bound");
    let addr = serve.ws_addrs()[0];
    let (stop, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        serve
            .run(async move {
                let _ = rx.await;
            })
            .await;
    });
    (addr, stop, task)
}

/// A client signed in as `keys` on the relay at `addr`.
async fn signed_in(addr: SocketAddr, keys: &Keys) -> Client {
    let mut c = Client::connect(addr, APP_KEY).await;
    let first = c.next().await;
    c.sign_in(keys, first[1].as_str().unwrap()).await;
    c
}

/// A beat taken by relay A, asked for on relay B, which no subscription of
/// it listened on before: B answers it at once (before its EOSE), as the
/// old stack answered from its store; with `PRESENCE_SHARED` off B has
/// nothing until the next beat.
async fn presence_across_two_relays(bus_a: Arc<dyn Bus>, bus_b: Arc<dyn Bus>, shared: bool) {
    let flag = if shared { "true" } else { "false" };
    let config = Config::load_from(vars(&[("VRELAY_PRESENCE_SHARED", flag)])).unwrap();
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let (a_addr, a_stop, a_task) = serve_on(config.clone(), store.clone(), bus_a).await;
    let (b_addr, b_stop, b_task) = serve_on(config, store, bus_b).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let pa = alice.public_key().to_hex();
    let mut a = signed_in(a_addr, &alice).await;
    let mut b = signed_in(b_addr, &bob).await;
    let beat = event(&alice, 30315, &[&["d", "veydan"], &["expiration", &(now() + 80).to_string()]], "online", now());
    assert_eq!(a.ok(&beat).await, (true, String::new()));
    let focus = event(&alice, 30315, &[&["d", "veydan-focus"]], "chat", now());
    assert_eq!(a.ok(&focus).await, (true, String::new()));
    let asked = Instant::now();
    let got = b.req("presence", json!({"kinds":[30315],"authors":[pa],"#d":["veydan"]})).await;
    let took = asked.elapsed();
    if !shared {
        assert!(got.is_empty(), "each relay its own memory: {got:?}");
    } else {
        assert_eq!(ids(&got), [beat.id.to_hex()], "the beat relay A took, at once on relay B");
        assert!(took < Duration::from_secs(1), "{took:?}");
        // Without a `d`: every address of the author.
        let all = b.req("all", json!({"kinds":[30315],"authors":[pa]})).await;
        let mut got = ids(&all);
        got.sort();
        let mut want = vec![beat.id.to_hex(), focus.id.to_hex()];
        want.sort();
        assert_eq!(got, want);
        // Relay B now holds it: an older beat sent to B is answered as the
        // store would answer it.
        let older = event(&alice, 30315, &[&["d", "veydan"]], "earlier", now() - 10);
        let mut a2 = signed_in(b_addr, &alice).await;
        let (taken, words) = a2.ok(&older).await;
        assert!(!taken && words.starts_with("replaced:"), "{words}");
        // The next beat, taken by B, reaches A's next question.
        let next = event(&alice, 30315, &[&["d", "veydan"]], "away", now() + 1);
        assert_eq!(a2.ok(&next).await, (true, String::new()));
        let got = a.req("again", json!({"kinds":[30315],"authors":[pa],"#d":["veydan"]})).await;
        assert_eq!(ids(&got), [next.id.to_hex()]);
    }
    let _ = (a_stop.send(()), b_stop.send(()));
    let _ = (a_task.await, b_task.await);
}

#[tokio::test(flavor = "multi_thread")]
async fn presence_taken_by_one_relay_is_answered_by_another() {
    let config = Config::load_from(vars(&[])).unwrap();
    for shared in [true, false] {
        let bus: Arc<dyn Bus> = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
        presence_across_two_relays(bus.clone(), bus, shared).await;
    }
}

/// The same on NATS (`VRELAY_TEST_NATS`): two relays, a connection each.
#[tokio::test(flavor = "multi_thread")]
async fn presence_taken_by_one_relay_is_answered_by_another_on_nats() {
    let Some(addr) = std::env::var("VRELAY_TEST_NATS").ok().filter(|a| !a.is_empty()) else {
        eprintln!("SKIPPED: VRELAY_TEST_NATS not set");
        return;
    };
    let config = Config::load_from(vars(&[])).unwrap();
    let tag = format!("e2e{}", std::process::id());
    let mut s = BusSettings::from_config(&config);
    s.servers = vec![format!("nats://{addr}")];
    s.stream = format!("VRE_{tag}");
    s.queue_prefix = format!("vre.{tag}.w");
    s.ack_prefix = format!("vre.{tag}.ack");
    s.live_prefix = format!("vre.{tag}.l");
    s.consumer = format!("vre_{tag}");
    if let Some(p) = &mut s.presence {
        p.stream = format!("VREP_{tag}");
        p.prefix = format!("vre.{tag}.pr");
        p.max_bytes = 1 << 20;
    }
    let a = Arc::new(vrelay_bus::nats::NatsBus::connect(s.clone()).await.unwrap());
    a.setup().await.unwrap();
    let b = Arc::new(vrelay_bus::nats::NatsBus::connect(s).await.unwrap());
    presence_across_two_relays(a.clone(), b, true).await;
    a.remove().await.unwrap();
}
