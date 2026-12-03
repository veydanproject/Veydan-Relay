// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The failures seen in a load test (three nodes), each made
//! small: `serve` and a writer in one process on the store and the bus in
//! memory, wrapped so that a part fails as it failed there.
//!
//! - a gap of the live bus closed every client as slow and asked the store
//!   for everything again;
//! - a storm of questions after a restart overran the store and left the
//!   app's subscriptions dead behind `CLOSED "error: …"`;
//! - a queue without a leader for a moment answered `OK false "error: …"`;
//! - a writer behind (stopped) made every event `OK false "error: …"`
//!   though it was stored after;
//! - an answer of a writer lost with a connection of NATS did the same.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use nostr::prelude::*;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use vrelay::Serve;
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::{Ack, Bus, BusError, Gaps, Job, RelayName, Settings as BusSettings, Submit};
use vrelay_config::{Config, Live};
use vrelay_proto::{EventId, Filter, LiveKey};
use vrelay_store::memory::MemoryStore;
use vrelay_store::{Doomed, Keep, Put, Queued, Store, StoreError};

const APP_KEY: &str = "app-key-of-the-tests";
const PEER_KEY: &str = "peer-key-of-the-tests";
const HOST: &str = "relay.test";
const WAIT: Duration = Duration::from_secs(10);

fn vars(more: &[(&str, &str)]) -> Vec<(String, String)> {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-fail-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)));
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
        ("VRELAY_WRITE_CONCURRENCY".into(), "16".into()),
        ("VRELAY_SUBS_SHARDS".into(), "16".into()),
        ("VRELAY_PRESENCE_SHARDS".into(), "4".into()),
    ];
    for (k, val) in more {
        v.retain(|(n, _)| n != k);
        v.push((k.to_string(), val.to_string()));
    }
    v
}

// ---- a bus and a store that fail on demand ----

/// The bus in memory, and what the load test did to NATS.
struct Flaky {
    inner: Arc<MemoryBus>,
    /// The live side hears nothing (the relay's NATS gone).
    deaf: AtomicBool,
    /// So many submits fail as with no leader of the stream.
    leaderless: AtomicUsize,
    /// A submit never answers.
    stuck: AtomicBool,
    /// A listen reaches the bus this late (ms): the window of a new key.
    listen_late_ms: std::sync::atomic::AtomicU64,
    /// The writers' answers are lost (a connection of NATS lost).
    lose_acks: Arc<AtomicBool>,
}

impl Flaky {
    fn new(config: &Config) -> Arc<Flaky> {
        Arc::new(Flaky {
            inner: Arc::new(MemoryBus::new(&BusSettings::from_config(config))),
            deaf: AtomicBool::new(false),
            leaderless: AtomicUsize::new(0),
            stuck: AtomicBool::new(false),
            listen_late_ms: std::sync::atomic::AtomicU64::new(0),
            lose_acks: Arc::new(AtomicBool::new(false)),
        })
    }
}

#[async_trait]
impl Bus for Flaky {
    async fn submit(&self, event: &vrelay_proto::Event, from: &RelayName) -> Result<Submit, BusError> {
        if self.stuck.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.leaderless.load(Ordering::SeqCst) > 0 {
            self.leaderless.fetch_sub(1, Ordering::SeqCst);
            return Err(BusError::Unavailable("nats: no stream found for given subject".into()));
        }
        self.inner.submit(event, from).await
    }
    async fn gone(&self, id: &EventId, term: Option<Duration>) -> Result<(), BusError> {
        self.inner.gone(id, term).await
    }
    async fn acks(&self, me: &RelayName) -> Result<mpsc::Receiver<Ack>, BusError> {
        let mut from = self.inner.acks(me).await?;
        let (tx, rx) = mpsc::channel(1024);
        let lose = self.lose_acks.clone();
        tokio::spawn(async move {
            while let Some(a) = from.recv().await {
                if !lose.load(Ordering::SeqCst) && tx.send(a).await.is_err() {
                    return;
                }
            }
        });
        Ok(rx)
    }
    async fn publish_live(&self, event: &vrelay_proto::Event) -> Result<(), BusError> {
        if self.deaf.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.inner.publish_live(event).await
    }
    async fn listen(&self, keys: &[LiveKey]) -> Result<(), BusError> {
        let late = self.listen_late_ms.load(Ordering::SeqCst);
        if late > 0 {
            tokio::time::sleep(Duration::from_millis(late)).await;
        }
        self.inner.listen(keys).await
    }
    async fn unlisten(&self, keys: &[LiveKey]) -> Result<(), BusError> {
        self.inner.unlisten(keys).await
    }
    async fn listen_all(&self, on: bool) -> Result<(), BusError> {
        self.inner.listen_all(on).await
    }
    async fn live(&self) -> Result<mpsc::Receiver<Arc<vrelay_proto::Event>>, BusError> {
        self.inner.live().await
    }
    fn gaps(&self) -> watch::Receiver<Gaps> {
        self.inner.gaps()
    }
    async fn jobs(&self, part: u32) -> Result<mpsc::Receiver<Job>, BusError> {
        self.inner.jobs(part).await
    }
    async fn settled(&self, part: u32, seq: u64) -> Result<bool, BusError> {
        self.inner.settled(part, seq).await
    }
    async fn settled_everywhere(&self, info: &vrelay_bus::JobInfo) -> Result<bool, BusError> {
        self.inner.settled_everywhere(info).await
    }
    async fn ready(&self) -> Result<(), BusError> {
        self.inner.ready().await
    }
}

/// The store in memory, as a Cassandra overrun: past `room` reads at once a
/// read fails after its request timeout; each read takes `takes`.
struct Crowded {
    inner: MemoryStore,
    room: usize,
    takes: Duration,
    reading: AtomicUsize,
    /// Most reads at once seen.
    most: AtomicUsize,
    timeouts: AtomicUsize,
    /// Every read fails.
    down: AtomicBool,
    /// A read sees the store as it was when asked, and answers `takes`
    /// later (as Cassandra: the rows of the moment of the request).
    early: AtomicBool,
}

impl Crowded {
    fn new(room: usize, takes: Duration) -> Arc<Crowded> {
        Arc::new(Crowded {
            inner: MemoryStore::new(),
            room,
            takes,
            reading: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            timeouts: AtomicUsize::new(0),
            down: AtomicBool::new(false),
            early: AtomicBool::new(false),
        })
    }

    async fn read<T>(&self, f: impl std::future::Future<Output = Result<T, StoreError>>) -> Result<T, StoreError> {
        let n = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(n, Ordering::SeqCst);
        if self.early.load(Ordering::SeqCst) {
            let r = f.await;
            tokio::time::sleep(self.takes).await;
            self.reading.fetch_sub(1, Ordering::SeqCst);
            return r;
        }
        tokio::time::sleep(self.takes).await;
        let r = if self.down.load(Ordering::SeqCst) || n > self.room {
            self.timeouts.fetch_add(1, Ordering::SeqCst);
            Err(StoreError::Unavailable("Request execution exceeded a client timeout of 2000 ms".into()))
        } else {
            f.await
        };
        self.reading.fetch_sub(1, Ordering::SeqCst);
        r
    }
}

#[async_trait]
impl Store for Crowded {
    async fn put(&self, e: &vrelay_proto::Event, keep: Keep) -> Result<Put, StoreError> {
        self.inner.put(e, keep).await
    }
    async fn put_queued(&self, e: &vrelay_proto::Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        self.inner.put_queued(e, keep, q).await
    }
    async fn deletes(&self, by: &vrelay_proto::Event) -> Result<Vec<Doomed>, StoreError> {
        self.inner.deletes(by).await
    }
    async fn delete(&self, by: &vrelay_proto::Event) -> Result<u32, StoreError> {
        self.inner.delete(by).await
    }
    async fn query(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        self.read(self.inner.query(f, cap, now)).await
    }
    async fn query_arrived(&self, f: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        self.read(self.inner.query_arrived(f, cap, now, since_us)).await
    }
    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.read(self.inner.items(f, cap, now)).await
    }
    async fn ready(&self) -> Result<(), StoreError> {
        self.inner.ready().await
    }
}

// ---- the relay and its clients ----

struct Stand {
    addr: SocketAddr,
    relay: Arc<vrelay::Relay>,
    config: Config,
    store: Arc<dyn Store>,
    bus: Arc<dyn Bus>,
    stop: Option<oneshot::Sender<()>>,
    writer: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Stand {
    async fn start(config: Config, store: Arc<dyn Store>, bus: Arc<dyn Bus>, writer: bool) -> Stand {
        let live = Arc::new(Live::new(config.clone()));
        let serve = Serve::bind(live, store.clone(), bus.clone()).await.expect("bound");
        let addr = serve.ws_addrs()[0];
        let relay = serve.relay();
        let (stop, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            serve
                .run(async move {
                    let _ = rx.await;
                })
                .await;
        });
        let mut s = Stand { addr, relay, config, store, bus, stop: Some(stop), writer: None, task };
        if writer {
            s.start_writer();
        }
        s
    }

    fn start_writer(&mut self) {
        let (tx, rx) = oneshot::channel::<()>();
        let (c, s, b) = (self.config.clone(), self.store.clone(), self.bus.clone());
        tokio::spawn(async move {
            vrelay_writer::run(&c, s, b, async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
        });
        self.writer = Some(tx);
    }

    fn counter(&self, name: &str) -> u64 {
        let line = self.relay.counters().line();
        line.split(' ').find_map(|kv| kv.strip_prefix(&format!("{name}="))).and_then(|v| v.parse().ok()).unwrap_or(0)
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        if let Some(w) = self.writer.take() {
            let _ = w.send(());
        }
        let _ = self.task.await;
    }
}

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

    /// Connected and signed in as `keys`.
    async fn signed(addr: SocketAddr, keys: &Keys) -> Client {
        let mut c = Client::connect(addr).await;
        let first = c.next().await.expect("a challenge");
        let ev = event(keys, 22242, &[&["challenge", first[1].as_str().unwrap()], &["relay", &format!("ws://{HOST}/")]], "", now());
        c.send(json!(["AUTH", ev])).await;
        let (_, ok) = c.until(|v| v[0] == "OK").await;
        assert_eq!(ok[2], true, "{ok}");
        c
    }

    async fn send(&mut self, v: Value) {
        self.ws.send(Message::text(v.to_string())).await.unwrap();
    }

    /// The next frame within `wait`; `Err` with the close code when the
    /// relay closed the connection.
    async fn frame(&mut self, wait: Duration) -> Result<Option<Value>, Option<u16>> {
        loop {
            match tokio::time::timeout(wait, self.ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => return Ok(Some(serde_json::from_str(t.as_str()).unwrap())),
                Ok(Some(Ok(Message::Close(c)))) => return Err(c.map(|c| u16::from(c.code))),
                Ok(Some(Ok(_))) => continue,
                Ok(Some(Err(_))) | Ok(None) => return Err(None),
                Err(_) => return Ok(None),
            }
        }
    }

    async fn next(&mut self) -> Option<Value> {
        self.frame(WAIT).await.unwrap_or_else(|code| panic!("the relay closed the connection: {code:?}"))
    }

    async fn until(&mut self, pred: impl Fn(&Value) -> bool) -> (Vec<Value>, Value) {
        let mut before = Vec::new();
        loop {
            let v = self.next().await.expect("a frame in time");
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

    /// Every frame for `wait`.
    async fn drain(&mut self, wait: Duration) -> Vec<Value> {
        let end = tokio::time::Instant::now() + wait;
        let mut out = Vec::new();
        while let Ok(Some(v)) = self.frame(end.saturating_duration_since(tokio::time::Instant::now())).await {
            out.push(v);
        }
        out
    }
}

fn now() -> u64 {
    Timestamp::now().as_secs()
}

fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> nostr::prelude::Event {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap()
}

// ---- 1. a gap of the live bus ----

/// A load test: the relay's NATS was killed, the relay came back to another
/// and asked the store again for each of its 12 206 subscriptions at once,
/// pushing the answers past the queues of the clients: every one of the
/// 1 500 was closed as slow. Here: a client with 21 subscriptions of 30
/// stored events each and a queue of 16 frames, three events missed live
/// on each. It must stay, and get the missed ones once, nothing it had.
#[tokio::test(flavor = "multi_thread")]
async fn a_gap_of_the_live_bus_closes_no_client_and_sends_only_what_was_missed() {
    // Its 630 stored events are written by one connection at once: past the
    // burst of a client (LIMITS_EVENTS_BURST), which this test is not about.
    let config = Config::load_from(vars(&[
        ("VRELAY_NET_CLIENT_QUEUE_FRAMES", "16"),
        ("VRELAY_SUBS_GAP_MARGIN_SECS", "1"),
        ("VRELAY_LIMITS_EVENTS_BURST", "10000"),
        ("VRELAY_LIMITS_KEY_EVENTS_BURST", "10000"),
    ]))
    .unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let pb = bob.public_key().to_hex();
    let mut a = Client::signed(stand.addr, &alice).await;
    let mut b = Client::signed(stand.addr, &bob).await;
    let run = Keys::generate().public_key().to_hex()[..8].to_string();
    let tags: Vec<String> = (0..20).map(|i| format!("{run}-{i}")).collect();
    // What b has: 30 events of each tag, 30 wraps to b (dated back, as wraps are).
    for t in &tags {
        for i in 0..30 {
            assert!(a.ok(&event(&alice, 1, &[&["c", t]], &format!("old {i}"), now() - 100 + i)).await.0);
        }
    }
    for i in 0..30 {
        assert!(a.ok(&event(&Keys::generate(), 1059, &[&["p", &pb]], &format!("old wrap {i}"), now() - 3600 - i)).await.0);
    }
    for t in &tags {
        b.send(json!(["REQ", t, {"kinds":[1],"#c":[t]}])).await;
        let (got, _) = b.until(|v| v[0] == "EOSE").await;
        assert_eq!(got.len(), 30);
    }
    b.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pb],"since": now() - 2 * 86_400}])).await;
    assert_eq!(b.until(|v| v[0] == "EOSE").await.0.len(), 30);
    // Older than the margin of the catch-up: what came before the gap.
    tokio::time::sleep(Duration::from_millis(2100)).await;

    // The gap: three events of each tag and three wraps, one dated a day back.
    bus.deaf.store(true, Ordering::SeqCst);
    let mut missed = std::collections::HashSet::new();
    for t in &tags {
        for i in 0..3 {
            let e = event(&alice, 1, &[&["c", t]], &format!("missed {i}"), now());
            assert!(a.ok(&e).await.0);
            missed.insert(e.id.to_hex());
        }
    }
    for at in [now(), now() - 60, now() - 86_400] {
        let w = event(&Keys::generate(), 1059, &[&["p", &pb]], "missed wrap", at);
        assert!(a.ok(&w).await.0);
        missed.insert(w.id.to_hex());
    }
    assert!(b.drain(Duration::from_millis(300)).await.is_empty(), "nothing live meanwhile");
    bus.deaf.store(false, Ordering::SeqCst);
    bus.inner.simulate_reconnect();

    let mut got = Vec::new();
    while got.len() < missed.len() {
        match b.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
            Ok(Some(v)) => panic!("only events after a gap: {v}"),
            Ok(None) => break,
            Err(code) => panic!("closed after the gap ({code:?}), {} of {} events had come", got.len(), missed.len()),
        }
    }
    let more = b.drain(Duration::from_millis(500)).await;
    assert!(more.is_empty(), "nothing it had: {} more", more.len());
    let unique: std::collections::HashSet<String> = got.iter().cloned().collect();
    assert_eq!(unique.len(), got.len(), "each once");
    assert_eq!(unique, missed, "what was missed, the wrap dated a day back too");
    // Still a live connection that answers.
    b.send(json!(["REQ", "after", {"kinds":[1],"#c":[tags[0]],"limit":1}])).await;
    b.until(|v| v[0] == "EOSE" && v[1] == "after").await;
    eprintln!("after the gap: {} events, counters {}", got.len(), stand.relay.counters().line());
    assert_eq!(stand.counter("gap_sent") as usize, missed.len());
    stand.stop().await;
}

// ---- 2. a storm of questions after a restart ----

/// A load test: `serve` restarted, 1 500 clients back in seconds asked about
/// 12 000 stored answers at once, the store's 2 s timeout ran out for
/// 4 800 of them and the relay answered `CLOSED "error: …"`, which makes
/// the app forget the subscription for the life of the connection. Here:
/// 40 clients of ten subscriptions at once on a store that times out past
/// 256 reads at once. Every one gets its EOSE.
#[tokio::test(flavor = "multi_thread")]
async fn a_storm_of_questions_waits_for_its_turns_and_none_is_closed() {
    let config = Config::load_from(vars(&[])).unwrap();
    let store = Crowded::new(256, Duration::from_millis(40));
    let stand = Stand::start(config.clone(), store.clone(), Arc::new(MemoryBus::new(&BusSettings::from_config(&config))), true).await;
    let mut tasks = tokio::task::JoinSet::new();
    for c in 0..40 {
        let addr = stand.addr;
        tasks.spawn(async move {
            let mut cl = Client::connect(addr).await;
            for s in 0..10 {
                cl.send(json!(["REQ", format!("s{s}"), {"kinds":[1],"#c":[format!("storm-{c}-{s}")]}])).await;
            }
            let (mut eose, mut closed) = (0, 0);
            while eose + closed < 10 {
                match cl.frame(Duration::from_secs(30)).await {
                    Ok(Some(v)) if v[0] == "EOSE" => eose += 1,
                    Ok(Some(v)) if v[0] == "CLOSED" => closed += 1,
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("no answer in 30 s"),
                    Err(code) => panic!("closed: {code:?}"),
                }
            }
            (eose, closed)
        });
    }
    let (mut eose, mut closed) = (0, 0);
    while let Some(r) = tasks.join_next().await {
        let (e, c) = r.unwrap();
        eose += e;
        closed += c;
    }
    eprintln!(
        "storm: {eose} EOSE, {closed} CLOSED; the store's most reads at once {}, timeouts {}",
        store.most.load(Ordering::SeqCst),
        store.timeouts.load(Ordering::SeqCst)
    );
    assert_eq!((eose, closed), (400, 0));
    assert_eq!(store.timeouts.load(Ordering::SeqCst), 0, "the store never had more than it could take");
    stand.stop().await;
}

/// A store that can take a quarter of the relay's turns at once (a slow
/// node, a small one): the limit of the reads finds it. The first round
/// past it times out and cuts; then the reads come at what it takes, and
/// every one is answered, none closed.
#[tokio::test(flavor = "multi_thread")]
async fn the_reads_follow_a_store_that_takes_fewer_than_the_turns() {
    // Eighty clients of one address here, of eighty in the field: the turns
    // of an address (`SUBS_READS_PER_ADDR`) are not what this measures.
    let config = Config::load_from(vars(&[("VRELAY_SUBS_READ_CONCURRENCY", "256"), ("VRELAY_SUBS_READ_CONCURRENCY_FLOOR", "16"), ("VRELAY_SUBS_READS_PER_ADDR", "65536")])).unwrap();
    let store = Crowded::new(64, Duration::from_millis(40));
    let stand = Stand::start(config.clone(), store.clone(), Arc::new(MemoryBus::new(&BusSettings::from_config(&config))), true).await;
    let mut tasks = tokio::task::JoinSet::new();
    for c in 0..80 {
        let addr = stand.addr;
        tasks.spawn(async move {
            let mut cl = Client::connect(addr).await;
            for s in 0..10 {
                cl.send(json!(["REQ", format!("s{s}"), {"kinds":[1],"#c":[format!("slow-{c}-{s}")]}])).await;
            }
            let mut eose = 0;
            while eose < 10 {
                match cl.frame(Duration::from_secs(30)).await {
                    Ok(Some(v)) if v[0] == "EOSE" => eose += 1,
                    Ok(Some(v)) => assert_ne!(v[0], "CLOSED", "{v}"),
                    Ok(None) => panic!("no answer in 30 s"),
                    Err(code) => panic!("closed: {code:?}"),
                }
            }
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let l = stand.relay.reads_limit();
    let timeouts = store.timeouts.load(Ordering::SeqCst);
    eprintln!("slow store: limit {} (lowest {}, {} cuts, {}), timeouts {timeouts} of 800 reads", l.limit, l.lowest, l.cuts, l.reason.as_str());
    assert!(l.lowest <= 64 && l.cuts >= 2, "{l:?}");
    // With the limit fixed at 256 (the floor 256) reads fail every try and
    // connections are closed 1013; here 340 to 360 of 800 calls timed out
    // alone, up to 411 beside the other tests (a cut waits for
    // STORE_LIMIT_LATE_CALLERS connections late), all in the first rounds.
    assert!(timeouts < 500, "{timeouts}");
    assert_eq!(stand.counter("closed_busy"), 0);
    stand.stop().await;
}

/// A store that cannot answer at all: the connection is closed `1013 try
/// again later` (the app comes back and asks everything again), never a
/// `CLOSED "error: …"` that leaves the subscription dead on a live
/// connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_cannot_answer_closes_the_connection_to_come_back() {
    let config = Config::load_from(vars(&[("VRELAY_SUBS_READ_TRIES", "3"), ("VRELAY_SUBS_READ_RETRY_FIRST_MS", "10")])).unwrap();
    let store = Crowded::new(1000, Duration::from_millis(1));
    store.down.store(true, Ordering::SeqCst);
    let stand = Stand::start(config.clone(), store.clone(), Arc::new(MemoryBus::new(&BusSettings::from_config(&config))), true).await;
    let mut c = Client::connect(stand.addr).await;
    c.send(json!(["REQ", "x", {"kinds":[1],"#c":["down"]}])).await;
    loop {
        match c.frame(WAIT).await {
            Ok(Some(v)) => assert_ne!(v[0], "CLOSED", "{v}"),
            Ok(None) => panic!("no end in time"),
            Err(code) => {
                assert_eq!(code, Some(1013));
                break;
            }
        }
    }
    assert_eq!(store.timeouts.load(Ordering::SeqCst), 3, "asked three times");
    assert_eq!(stand.counter("closed_busy"), 1);
    stand.stop().await;
}

/// One connection with sixty subscriptions does not hold the others back:
/// with four turns of the store, two a connection, a client that asks
/// after it has its answer long before the hog's last one.
#[tokio::test(flavor = "multi_thread")]
async fn the_turns_of_the_store_are_fair_between_connections() {
    let config = Config::load_from(vars(&[("VRELAY_SUBS_READ_CONCURRENCY", "4"), ("VRELAY_SUBS_READS_PER_CONN", "2")])).unwrap();
    let store = Crowded::new(4, Duration::from_millis(50));
    let stand = Stand::start(config.clone(), store.clone(), Arc::new(MemoryBus::new(&BusSettings::from_config(&config))), true).await;
    let mut hog = Client::connect(stand.addr).await;
    let mut other = Client::connect(stand.addr).await;
    let t = Instant::now();
    for s in 0..60 {
        hog.send(json!(["REQ", format!("h{s}"), {"kinds":[1],"#c":[format!("hog-{s}")]}])).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    other.send(json!(["REQ", "o", {"kinds":[1],"#c":["other"]}])).await;
    other.until(|v| v[0] == "EOSE").await;
    let other_at = t.elapsed();
    hog.until(|v| v[0] == "EOSE" && v[1] == "h59").await;
    let hog_at = t.elapsed();
    eprintln!("the other's EOSE at {other_at:?}, the hog's last at {hog_at:?}");
    assert!(other_at * 4 < hog_at, "the other waited behind the hog: {other_at:?} of {hog_at:?}");
    assert_eq!(store.timeouts.load(Ordering::SeqCst), 0);
    stand.stop().await;
}

// ---- 3. a queue without a leader for a moment ----

/// A load test: a stream leader killed, ten seconds of "no stream found for
/// given subject", 13 000 events answered `OK false "error: …"`. Here the
/// queue refuses five submits in a row: the event is handed again and
/// answered `OK true`, once in the queue.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_without_a_leader_for_a_moment_is_waited_for() {
    let config = Config::load_from(vars(&[])).unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    bus.leaderless.store(5, Ordering::SeqCst);
    let e = event(&alice, 1, &[&["c", "leader"]], "while the stream has no leader", now());
    assert_eq!(a.ok(&e).await, (true, String::new()));
    assert_eq!(stand.counter("submit_retried"), 5);
    assert_eq!(stand.counter("submit_failed"), 0);
    assert_eq!(stand.store.query(&Filter::parse(&format!(r#"{{"ids":["{}"]}}"#, e.id.to_hex()), &vrelay_proto::FilterLimits { max_tag_names: 3 }).unwrap(), 10, now()).await.unwrap().len(), 1, "stored once");
    stand.stop().await;
}

/// A queue away for longer than its room: a new event is refused at once,
/// not kept in memory.
#[tokio::test(flavor = "multi_thread")]
async fn the_waiting_room_of_the_submits_is_bounded() {
    let config = Config::load_from(vars(&[("VRELAY_BUS_SUBMIT_WAITING", "2"), ("VRELAY_BUS_STORED_TIMEOUT_MS", "60000")])).unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    bus.stuck.store(true, Ordering::SeqCst);
    for i in 0..2 {
        a.send(json!(["EVENT", event(&alice, 1, &[], &format!("held {i}"), now())])).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let third = event(&alice, 1, &[], "no room", now());
    let (taken, words) = a.ok(&third).await;
    assert!(!taken && words.starts_with("error:"), "{words}");
    assert_eq!(stand.counter("submit_crowded"), 1);
    stand.stop().await;
}

// ---- 5. a writer behind ----

/// A load test: the writer stopped 30 s; every event of meanwhile was
/// answered `OK false "error: not stored in time"` at 5 s and stored when
/// the writer came back. An event the queue took is now never answered
/// `error:`: its `OK true` comes when it is stored, however late.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_in_the_queue_is_never_answered_an_error() {
    let config = Config::load_from(vars(&[("VRELAY_BUS_STORED_TIMEOUT_MS", "300")])).unwrap();
    let bus = Flaky::new(&config);
    let mut stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), false).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    let e = event(&alice, 1, &[], "while the writer is away", now());
    a.send(json!(["EVENT", e])).await;
    let meanwhile = a.drain(Duration::from_millis(1000)).await;
    assert!(meanwhile.is_empty(), "no false error while it waits in the queue: {meanwhile:?}");
    stand.start_writer();
    let (_, ok) = a.until(|v| v[0] == "OK").await;
    assert_eq!(ok, json!(["OK", e.id.to_hex(), true, ""]), "the late OK of a stored event");
    assert_eq!(stand.counter("ok_late"), 1);
    stand.stop().await;
}

/// An answer of a writer lost (a load test: the relay's NATS restarted, every
/// answer of meanwhile gone): an event whose own live copy came back to its
/// connection is stored, and is answered `OK true` at
/// `BUS_STORED_TIMEOUT_MS`, then its live copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer_of_a_writer_is_mended_by_the_live_copy() {
    let config = Config::load_from(vars(&[("VRELAY_BUS_STORED_TIMEOUT_MS", "300")])).unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let alice = Keys::generate();
    let pa = alice.public_key().to_hex();
    let mut a = Client::signed(stand.addr, &alice).await;
    a.send(json!(["REQ", "mine", {"kinds":[1],"authors":[pa],"limit":0}])).await;
    a.until(|v| v[0] == "EOSE").await;
    bus.lose_acks.store(true, Ordering::SeqCst);
    let e = event(&alice, 1, &[], "its answer is lost", now());
    let t = Instant::now();
    a.send(json!(["EVENT", e])).await;
    let (before, ok) = a.until(|v| v[0] == "OK").await;
    assert!(before.is_empty(), "{before:?}");
    assert_eq!(ok, json!(["OK", e.id.to_hex(), true, ""]));
    assert!(t.elapsed() >= Duration::from_millis(300), "at the stored timeout");
    let (_, live) = a.until(|v| v[0] == "EVENT").await;
    assert_eq!(live[2]["id"], e.id.to_hex());
    assert_eq!(stand.counter("ok_seen"), 1);
    stand.stop().await;
}

/// The connection of the answers lost and back (a load test: the relay's NATS
/// restarted; every word of a writer sent meanwhile was gone): the events
/// that wait are looked for in the store and answered `OK true` then, not
/// at the end of their wait.
#[tokio::test(flavor = "multi_thread")]
async fn lost_answers_are_looked_for_in_the_store() {
    let config = Config::load_from(vars(&[("VRELAY_BUS_STORED_TIMEOUT_MS", "300")])).unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    bus.lose_acks.store(true, Ordering::SeqCst);
    let e = event(&alice, 1, &[], "its answer is lost, nobody listens", now());
    a.send(json!(["EVENT", e])).await;
    assert!(a.drain(Duration::from_millis(600)).await.is_empty(), "waits, no error");
    bus.lose_acks.store(false, Ordering::SeqCst);
    bus.inner.simulate_answers_lost();
    let (_, ok) = a.until(|v| v[0] == "OK").await;
    assert_eq!(ok, json!(["OK", e.id.to_hex(), true, ""]));
    assert_eq!(stand.counter("ok_checked"), 1);
    stand.stop().await;
}

// ---- 3, on a real cluster ----

/// The leader change of a load test on three NATS servers of a cluster:
/// `VRELAY_TEST_NATS_CLUSTER=nats://a,nats://b,nats://c` (a stream of three
/// copies of its own is made and removed), events sent for
/// `VRELAY_TEST_NATS_CLUSTER_SECS` (40) by twenty clients, one at a time
/// each, while the leader of the stream is killed from outside (the test
/// prints the name of the stream to look for). Not one may be answered
/// `error:` or not at all.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_change_of_a_cluster_of_three_answers_no_error() {
    let Some(urls) = std::env::var("VRELAY_TEST_NATS_CLUSTER").ok().filter(|u| !u.is_empty()) else {
        eprintln!("SKIPPED: VRELAY_TEST_NATS_CLUSTER not set");
        return;
    };
    let secs: u64 = std::env::var("VRELAY_TEST_NATS_CLUSTER_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(40);
    let tag = format!("f{}", std::process::id());
    let stream = format!("VRF_{tag}");
    let config = Config::load_from(vars(&[
        ("VRELAY_BUS_SERVERS", &urls),
        ("VRELAY_BUS_STREAM_REPLICAS", "3"),
        ("VRELAY_BUS_STREAM", &stream),
        ("VRELAY_BUS_QUEUE_PREFIX", &format!("vrf{tag}.write")),
        ("VRELAY_BUS_CONSUMER", &format!("vrf{tag}_write")),
        ("VRELAY_BUS_LIVE_PREFIX", &format!("vrf{tag}.live")),
        ("VRELAY_BUS_ACK_PREFIX", &format!("vrf{tag}.ack")),
    ]))
    .unwrap();
    let nats = Arc::new(vrelay_bus::nats::NatsBus::connect(BusSettings::from_config(&config)).await.expect("the cluster"));
    nats.setup().await.expect("the stream of three copies");
    eprintln!("the stream {stream} is there: kill its leader now (nats stream info {stream})");
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), nats.clone(), true).await;
    let end = Instant::now() + Duration::from_secs(secs);
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let addr = stand.addr;
        tasks.spawn(async move {
            let keys = Keys::generate();
            let mut c = Client::signed(addr, &keys).await;
            let (mut ok, mut errors, mut silent, mut slowest) = (0u64, Vec::new(), 0u64, Duration::ZERO);
            let mut n = 0u64;
            while Instant::now() < end {
                n += 1;
                let e = event(&keys, 1, &[], &format!("through a leader change {n}"), now());
                let t = Instant::now();
                c.send(json!(["EVENT", e])).await;
                let id = e.id.to_hex();
                loop {
                    match c.frame(Duration::from_secs(15)).await {
                        Ok(Some(v)) if v[0] == "OK" && v[1] == id.as_str() => {
                            if v[2] == true {
                                ok += 1;
                            } else {
                                errors.push(v[3].to_string());
                            }
                            slowest = slowest.max(t.elapsed());
                            break;
                        }
                        Ok(Some(_)) => {}
                        Ok(None) => {
                            silent += 1;
                            break;
                        }
                        Err(code) => panic!("closed: {code:?}"),
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (ok, errors, silent, slowest)
        });
    }
    let (mut ok, mut errors, mut silent, mut slowest) = (0, Vec::new(), 0, Duration::ZERO);
    while let Some(r) = tasks.join_next().await {
        let (o, e, s, w) = r.unwrap();
        ok += o;
        errors.extend(e);
        silent += s;
        slowest = slowest.max(w);
    }
    eprintln!(
        "a leader change: {ok} OK true, {} OK false {:?}, {silent} unanswered; the slowest OK {slowest:?}; {}",
        errors.len(),
        errors.first(),
        stand.relay.counters().line()
    );
    stand.stop().await;
    let _ = nats.remove().await;
    assert!(errors.is_empty() && silent == 0);
}

// ---- 6. a ramp: new clients while the store is slow ----

/// A load test: while clients were added the publish-OK p95 went
/// to seconds, never at a steady state. A connection is not read while a
/// frame is handled, and the `OK` of an AUTH or of a presence beat waited
/// for every stored answer of the REQs before it; a new client sends its
/// ten REQs, its AUTH and its beats at once, so its messages waited for
/// the store. Here: a stored answer of 1.5 s, then an AUTH, a beat and a
/// message; each `OK` comes before that `EOSE`.
#[tokio::test(flavor = "multi_thread")]
async fn an_ok_waits_for_no_stored_answer() {
    let config = Config::load_from(vars(&[])).unwrap();
    let store = Crowded::new(1000, Duration::from_millis(1500));
    let stand = Stand::start(config.clone(), store.clone(), Arc::new(MemoryBus::new(&BusSettings::from_config(&config))), true).await;
    let alice = Keys::generate();
    let mut c = Client::connect(stand.addr).await;
    let challenge = c.next().await.expect("a challenge");
    let asked = Instant::now();
    c.send(json!(["REQ", "slow", {"kinds":[1],"#c":["an-ok-waits-for-no-stored-answer"]}])).await;
    let au = event(&alice, 22242, &[&["challenge", challenge[1].as_str().unwrap()], &["relay", &format!("ws://{HOST}/")]], "", now());
    let beat = event(&alice, 30315, &[&["d", "veydan"], &["expiration", &(now() + 80).to_string()]], "online", now());
    let note = event(&alice, 1, &[], "sent right after", now());
    for e in [&au, &beat, &note] {
        let verb = if e.id == au.id { "AUTH" } else { "EVENT" };
        c.send(json!([verb, e])).await;
    }
    let mut oks = std::collections::HashMap::new();
    loop {
        let v = c.next().await.expect("a frame in time");
        if v[0] == "OK" {
            assert_eq!(v[2], true, "{v}");
            oks.insert(v[1].as_str().unwrap().to_string(), asked.elapsed());
        } else if v[0] == "EOSE" {
            break;
        }
    }
    let eose = asked.elapsed();
    eprintln!("the OKs {oks:?}, the EOSE after {eose:?}");
    for e in [&au, &beat, &note] {
        let t = oks.get(&e.id.to_hex()).unwrap_or_else(|| panic!("the OK of kind {} came after the EOSE ({eose:?})", e.kind));
        assert!(*t < Duration::from_millis(1000), "kind {}: {t:?}", e.kind);
    }
    assert!(eose >= Duration::from_millis(1500));
    stand.stop().await;
}

/// The warm-ups of a load test: a few dozen clients closed 1008 while the
/// store was slow. The live events that come for a subscription while its
/// stored answer waits for its turn are held, and past
/// `NET_CLIENT_QUEUE_FRAMES` of them the connection was closed as slow,
/// though the client had not been sent a thing to read yet. Here: a queue
/// of 8 frames, a stored answer of 1.5 s, 20 stored and 5 ephemeral
/// events meanwhile. The client stays and gets each of the 25 once.
#[tokio::test(flavor = "multi_thread")]
async fn live_events_held_past_the_queue_close_no_client() {
    let config = Config::load_from(vars(&[("VRELAY_NET_CLIENT_QUEUE_FRAMES", "8"), ("VRELAY_SUBS_GAP_MARGIN_SECS", "1")])).unwrap();
    let store = Crowded::new(1000, Duration::from_millis(1500));
    store.early.store(true, Ordering::SeqCst);
    let stand = Stand::start(config.clone(), store.clone(), Arc::new(MemoryBus::new(&BusSettings::from_config(&config))), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let mut a = Client::signed(stand.addr, &alice).await;
    let mut b = Client::signed(stand.addr, &bob).await;
    let tag = format!("held-{}", &bob.public_key().to_hex()[..8]);
    b.send(json!(["REQ", "t", {"kinds":[1,20001],"#c":[tag]}])).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut want = std::collections::HashSet::new();
    for i in 0..25 {
        let kind = if i % 5 == 4 { 20001 } else { 1 };
        let e = event(&alice, kind, &[&["c", &tag]], &format!("meanwhile {i}"), now());
        assert!(a.ok(&e).await.0);
        want.insert(e.id.to_hex());
    }
    let (mut got, mut eose) = (Vec::new(), false);
    while got.len() < want.len() {
        match b.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
            Ok(Some(v)) if v[0] == "EOSE" => eose = true,
            Ok(Some(v)) => panic!("{v}"),
            Ok(None) => break,
            Err(code) => panic!("closed ({code:?}) with {} of {} events", got.len(), want.len()),
        }
    }
    assert!(eose || b.until(|v| v[0] == "EOSE").await.1[0] == "EOSE");
    assert!(b.drain(Duration::from_millis(300)).await.is_empty(), "nothing more");
    let unique: std::collections::HashSet<String> = got.iter().cloned().collect();
    assert_eq!(unique.len(), got.len(), "each once");
    assert_eq!(unique, want);
    eprintln!("held past the queue: {}", stand.relay.counters().line());
    assert!(stand.counter("live_overflow") >= 1 && stand.counter("live_reasked") >= 1);
    assert!(stand.counter("live_resent") >= 1, "the store had the rest");
    stand.stop().await;
}

// ---- 7. a review of the catch-up: a REQ asked during a gap, its answer still
// running at the reconnect, was skipped by the catch-up ----
#[tokio::test(flavor = "multi_thread")]
async fn a_req_in_flight_at_the_reconnect_gets_what_the_gap_missed() {
    let config = Config::load_from(vars(&[("VRELAY_SUBS_GAP_MARGIN_SECS", "1")])).unwrap();
    let bus = Flaky::new(&config);
    let store = Crowded::new(10_000, Duration::from_millis(2500));
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let pb = bob.public_key().to_hex();
    let mut a = Client::signed(stand.addr, &alice).await;
    let mut b = Client::signed(stand.addr, &bob).await;
    // The gap begins.
    bus.inner.simulate_live_lost();
    bus.deaf.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // A REQ during the gap: its read sees the store of now, answers 2.5 s later.
    store.early.store(true, Ordering::SeqCst);
    b.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pb]}])).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let w = event(&Keys::generate(), 1059, &[&["p", &pb]], "in the gap", now());
    assert!(a.ok(&w).await.0);
    // The live connection comes back while the answer still runs.
    bus.deaf.store(false, Ordering::SeqCst);
    bus.inner.simulate_reconnect();
    store.early.store(false, Ordering::SeqCst);
    let frames = b.drain(Duration::from_secs(8)).await;
    let got: Vec<&Value> = frames.iter().filter(|v| v[0] == "EVENT").collect();
    eprintln!("frames after the gap: {frames:?}\ncounters {}", stand.relay.counters().line());
    assert!(frames.iter().any(|v| v[0] == "EOSE"), "its EOSE came");
    assert_eq!(got.len(), 1, "the wrap stored during the gap reached the subscription");
    stand.stop().await;
}

// ---- a review: two gaps while the task of the gaps is busy
// with a round: only the latest gap's window was caught up ----
#[tokio::test(flavor = "multi_thread")]
async fn two_gaps_during_a_round_are_both_caught_up() {
    let config = Config::load_from(vars(&[("VRELAY_SUBS_GAP_MARGIN_SECS", "1")])).unwrap();
    let bus = Flaky::new(&config);
    let store = Crowded::new(10_000, Duration::from_millis(5000));
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let pb = bob.public_key().to_hex();
    let mut a = Client::signed(stand.addr, &alice).await;
    let mut b = Client::signed(stand.addr, &bob).await;
    b.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pb]}])).await;
    b.until(|v| v[0] == "EOSE").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // Gap Z: its round's read is slow (sees the store of its start).
    bus.inner.simulate_live_lost();
    tokio::time::sleep(Duration::from_millis(200)).await;
    store.early.store(true, Ordering::SeqCst);
    bus.inner.simulate_reconnect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    store.early.store(false, Ordering::SeqCst);
    // Gap A, while round Z runs.
    bus.inner.simulate_live_lost();
    bus.deaf.store(true, Ordering::SeqCst);
    let wa = event(&Keys::generate(), 1059, &[&["p", &pb]], "gap A", now());
    assert!(a.ok(&wa).await.0);
    bus.deaf.store(false, Ordering::SeqCst);
    bus.inner.simulate_reconnect();
    tokio::time::sleep(Duration::from_millis(1600)).await;
    // Gap B, while round Z still runs.
    bus.inner.simulate_live_lost();
    bus.deaf.store(true, Ordering::SeqCst);
    let wb = event(&Keys::generate(), 1059, &[&["p", &pb]], "gap B", now());
    assert!(a.ok(&wb).await.0);
    bus.deaf.store(false, Ordering::SeqCst);
    bus.inner.simulate_reconnect();
    let frames = b.drain(Duration::from_secs(16)).await;
    let ids: std::collections::HashSet<String> = frames.iter().filter(|v| v[0] == "EVENT").map(|v| v[2]["id"].as_str().unwrap().to_string()).collect();
    eprintln!("got A: {} got B: {}; counters {}", ids.contains(&wa.id.to_hex()), ids.contains(&wb.id.to_hex()), stand.relay.counters().line());
    assert!(ids.contains(&wb.id.to_hex()), "the second gap is caught up");
    assert!(ids.contains(&wa.id.to_hex()), "the first gap is caught up");
    stand.stop().await;
}

// ---- a review: a catch-up whose read failed was given up in
// silence: the subscription stayed open, the gap never sent ----
#[tokio::test(flavor = "multi_thread")]
async fn a_catch_up_whose_store_fails_is_tried_again_or_closes_the_connection() {
    let config = Config::load_from(vars(&[("VRELAY_SUBS_GAP_MARGIN_SECS", "1"), ("VRELAY_SUBS_READ_TRIES", "2"), ("VRELAY_SUBS_READ_RETRY_FIRST_MS", "50")])).unwrap();
    let bus = Flaky::new(&config);
    let store = Crowded::new(10_000, Duration::from_millis(10));
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let pb = bob.public_key().to_hex();
    let mut a = Client::signed(stand.addr, &alice).await;
    let mut b = Client::signed(stand.addr, &bob).await;
    b.send(json!(["REQ", "dm", {"kinds":[1059],"#p":[pb]}])).await;
    b.until(|v| v[0] == "EOSE").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    bus.inner.simulate_live_lost();
    let w = event(&Keys::generate(), 1059, &[&["p", &pb]], "gap", now());
    assert!(a.ok(&w).await.0);
    store.down.store(true, Ordering::SeqCst);
    bus.inner.simulate_reconnect();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    store.down.store(false, Ordering::SeqCst);
    let r = b.frame(Duration::from_secs(6)).await;
    eprintln!("after: {r:?}; gap_failed={} closed_busy={}", stand.counter("gap_failed"), stand.counter("closed_busy"));
    assert!(!matches!(r, Ok(None)), "either the event or a close came");
    stand.stop().await;
}

// ---- a resend the queue knew ----

/// The store in memory, refusing the puts of the writer while `refuse` is
/// set (as a write that fails while the store answers its health check).
struct Refusing {
    inner: MemoryStore,
    refuse: AtomicBool,
}

#[async_trait]
impl Store for Refusing {
    async fn put(&self, e: &vrelay_proto::Event, keep: Keep) -> Result<Put, StoreError> {
        self.inner.put(e, keep).await
    }
    async fn put_queued(&self, e: &vrelay_proto::Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(StoreError::Other("a write the tests refuse".into()));
        }
        self.inner.put_queued(e, keep, q).await
    }
    async fn deletes(&self, by: &vrelay_proto::Event) -> Result<Vec<Doomed>, StoreError> {
        self.inner.deletes(by).await
    }
    async fn delete(&self, by: &vrelay_proto::Event) -> Result<u32, StoreError> {
        self.inner.delete(by).await
    }
    async fn query(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        self.inner.query(f, cap, now).await
    }
    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.inner.items(f, cap, now).await
    }
    async fn ready(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

/// A review: an event its writer refused (`error:`, every try failed while
/// the store was up) and that the app sent again within the window of the
/// queue was answered `OK true "duplicate:"` (the queue knew its id) and
/// never stored. Such a resend is looked for in the store: not there, it is
/// `error:` again, and after the window the app's next resend is stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_resend_of_a_refused_event_is_not_answered_duplicate() {
    let config = Config::load_from(vars(&[
        ("VRELAY_BUS_MAX_DELIVER", "2"),
        ("VRELAY_BUS_STORED_TIMEOUT_MS", "1000"),
        ("VRELAY_BUS_DEDUP_WINDOW_SECS", "2"),
    ]))
    .unwrap();
    let bus = Flaky::new(&config);
    let store = Arc::new(Refusing { inner: MemoryStore::new(), refuse: AtomicBool::new(true) });
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    let e = event(&alice, 1, &[], "refused by its writer", now());
    let (taken, words) = a.ok(&e).await;
    assert!(!taken && words.starts_with("error:"), "the writer refused it: {words}");
    let (taken, words) = a.ok(&e).await;
    assert!(!taken && words.starts_with("error:"), "the resend within the window, not stored: {words}");
    assert_eq!((stand.counter("resend_looked"), stand.counter("resend_unstored")), (1, 1));
    let mut f = Filter::new();
    f.set_ids(Some(vec![EventId::from_hex(&e.id.to_hex()).unwrap()]));
    assert!(store.inner.query(&f, 1, now()).await.unwrap().is_empty());
    // The store heals; past the window the app's resend is a new job.
    store.refuse.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let (taken, words) = a.ok(&e).await;
    assert_eq!((taken, words.as_str()), (true, ""), "stored after the window");
    // A resend now finds it: `duplicate:`, true.
    let (taken, words) = a.ok(&e).await;
    assert!(taken && words.starts_with("duplicate:"), "{words}");
    assert_eq!(store.inner.query(&f, 1, now()).await.unwrap().len(), 1);
    stand.stop().await;
}

/// A review: the app's resend on the same connection while its event waits
/// in the queue marked the first waiter again, so the second stayed in the
/// waiters for the life of the process and was never answered. Both wait
/// for the one word of the writer and both are answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_resend_on_the_same_connection_waits_for_the_same_word() {
    let config = Config::load_from(vars(&[("VRELAY_BUS_STORED_TIMEOUT_MS", "300")])).unwrap();
    let bus = Flaky::new(&config);
    let mut stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), false).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    let e = event(&alice, 1, &[], "sent twice while the writer is away", now());
    a.send(json!(["EVENT", e])).await;
    a.send(json!(["EVENT", e])).await;
    let meanwhile = a.drain(Duration::from_millis(1000)).await;
    assert!(meanwhile.is_empty(), "no error while its job waits in the queue: {meanwhile:?}");
    stand.start_writer();
    let (_, first) = a.until(|v| v[0] == "OK").await;
    let (_, second) = a.until(|v| v[0] == "OK").await;
    for ok in [first, second] {
        assert_eq!(ok, json!(["OK", e.id.to_hex(), true, ""]), "each waiter has the writer's word");
    }
    assert_eq!(stand.counter("resend_looked"), 1);
    stand.stop().await;
}

/// A review: a REQ that replaced an open id while its stored answer was
/// read (a store of 400 ms a read) got the old filter's events and its
/// `EOSE` under the id, then its own. The replaced answer stops.
#[tokio::test(flavor = "multi_thread")]
async fn a_req_that_replaces_an_id_stops_the_answer_before() {
    let config = Config::load_from(vars(&[])).unwrap();
    let bus = Flaky::new(&config);
    let store = Crowded::new(10_000, Duration::from_millis(400));
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    let run = Keys::generate().public_key().to_hex()[..8].to_string();
    let (ta, tb) = (format!("{run}-a"), format!("{run}-b"));
    let ea = event(&alice, 1, &[&["c", &ta]], "of A", now());
    assert!(a.ok(&ea).await.0);
    let mut b = Client::connect(stand.addr).await;
    let _challenge = b.next().await;
    b.send(json!(["REQ", "s", {"kinds":[1],"#c":[ta]}])).await;
    b.send(json!(["REQ", "s", {"kinds":[1],"#c":[tb]}])).await;
    let (before, _) = b.until(|v| v[0] == "EOSE" && v[1] == "s").await;
    let after = b.drain(Duration::from_secs(2)).await;
    let of_a = |v: &Value| v[0] == "EVENT" && v[2]["id"] == ea.id.to_hex().as_str();
    assert!(!before.iter().chain(after.iter()).any(of_a), "an event of the replaced filter: {before:?} {after:?}");
    assert!(!after.iter().any(|v| v[0] == "EOSE"), "one EOSE, the new answer's: {after:?}");
    assert_eq!(stand.counter("answers_replaced"), 1);
    stand.stop().await;
}

/// A review: the second look of an answer (another region on) held the
/// answer's place among `SUBS_ANSWERS_PER_CONN` for `REGION_SECOND_LOOK_MS`
/// and its read; the app asks about 20 REQs at its start, and the REQ past
/// the places held the reading of the connection, its EVENT and the OK
/// behind it. The place ends with the `EOSE`: the OK of an EVENT sent after
/// more REQs than places comes before any second look has begun.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_look_holds_no_place_of_the_answers() {
    let config = Config::load_from(vars(&[
        ("VRELAY_REGION_NAME", "a"),
        ("VRELAY_REGION_PEERS", "b"),
        ("VRELAY_STORE_LOCAL_DC", "a"),
        ("VRELAY_STORE_REPLICATION", "a:1,b:1"),
        ("VRELAY_BUS_QUEUE_PREFIX", "vrelay.a.write"),
        ("VRELAY_BUS_ACK_PREFIX", "vrelay.a.ack"),
        ("VRELAY_BUS_STREAM", "VRELAY_WRITE_A"),
        ("VRELAY_PRESENCE_SUBJECT_PREFIX", "vrelay.a.presence"),
        ("VRELAY_PRESENCE_STREAM", "VRELAY_PRESENCE_A"),
        ("VRELAY_REGION_OUT_STREAM", "VRELAY_OUT_A"),
        ("VRELAY_REGION_IN_STREAM", "VRELAY_IN_A"),
        ("VRELAY_REGION_OUT_PREFIX", "vrelay.a.out"),
        ("VRELAY_REGION_SECOND_LOOK_MS", "3000"),
        ("VRELAY_SUBS_ANSWERS_PER_CONN", "2"),
    ]))
    .unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    let run = Keys::generate().public_key().to_hex()[..8].to_string();
    for n in 0..4 {
        a.send(json!(["REQ", format!("s{n}"), {"kinds":[1],"#c":[format!("{run}-{n}")]}])).await;
    }
    let e = event(&alice, 1, &[], "after four REQs", now());
    let (taken, _) = a.ok(&e).await;
    assert!(taken);
    assert_eq!(stand.counter("second_looks"), 0, "the OK came before any second look began");
    stand.stop().await;
}

/// A review: a stop of `serve` ended every connection at once (1001, what
/// was queued thrown away) while the events the queue took waited for their
/// writers' words: their OKs were lost. A stop waits for them
/// (`NET_SHUTDOWN_SECS`), takes no new event meanwhile, and closes after
/// what was queued.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_sends_the_oks_of_the_events_in_the_queue() {
    let config = Config::load_from(vars(&[("VRELAY_BUS_STORED_TIMEOUT_MS", "300"), ("VRELAY_NET_SHUTDOWN_SECS", "20")])).unwrap();
    let bus = Flaky::new(&config);
    let mut stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), false).await;
    let alice = Keys::generate();
    let mut a = Client::signed(stand.addr, &alice).await;
    let e = event(&alice, 1, &[], "in the queue at the stop", now());
    a.send(json!(["EVENT", e])).await;
    while stand.counter("submitted") == 0 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = stand.stop.take().unwrap().send(());
    // Taken no more: a new event is refused for the app to send again.
    let late = event(&alice, 1, &[], "after the stop began", now());
    let (taken, words) = a.ok(&late).await;
    assert!(!taken && words.starts_with("error:"), "{words}");
    stand.start_writer();
    let (_, ok) = a.until(|v| v[0] == "OK" && v[1] == e.id.to_hex().as_str()).await;
    assert_eq!(ok, json!(["OK", e.id.to_hex(), true, ""]), "its OK before the end");
    let end = loop {
        match a.frame(WAIT).await {
            Ok(Some(_)) => continue,
            other => break other,
        }
    };
    assert_eq!(end, Err(Some(1001)), "then closed, going away");
    let _ = stand.writer.take().map(|w| w.send(()));
    let _ = stand.task.await;
}

/// A review: the items of a sync were the store's, unfiltered, while a REQ
/// leaves out the events of a denied key and adds those of the memories: a
/// group sync with a blocked member listed ids the app then asked for and
/// never received, at every sync. The items are the set a REQ gives.
#[tokio::test(flavor = "multi_thread")]
async fn the_items_of_a_sync_are_the_events_a_req_gives() {
    let denied = Keys::generate();
    let file = std::env::temp_dir().join(format!("vrelay-denied-{}-{}", std::process::id(), denied.public_key().to_hex()));
    std::fs::write(&file, format!("{}\n", denied.public_key().to_hex())).unwrap();
    let config = Config::load_from(vars(&[("VRELAY_POLICY_DENIED_KEYS_FILE", &file.display().to_string())])).unwrap();
    let bus = Flaky::new(&config);
    let store = Arc::new(MemoryStore::new());
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let g = format!("g{}", &alice.public_key().to_hex()[..12]);
    for (k, n) in [(&alice, 0), (&alice, 1), (&denied, 2), (&denied, 3)] {
        let e = event(k, 9, &[&["h", &g]], &format!("m{n}"), now() - 30 + n);
        let e = vrelay_proto::Event::parse(&serde_json::to_string(&e).unwrap()).unwrap();
        store.put(&e, Keep { secs: None }).await.unwrap();
    }
    let mut b = Client::signed(stand.addr, &bob).await;
    let typing = event(&bob, 20009, &[&["h", &g]], "typing", now());
    assert!(b.ok(&typing).await.0);
    b.send(json!(["NEG-OPEN", "s", {"kinds":[9,20009],"#h":[g]}, "60"])).await;
    let (_, v) = b.until(|v| v[1] == "s").await;
    assert_eq!(v[0], "NEG-MSG", "{v}");
    assert_eq!(stand.relay.sync_items(), 3, "alice's two and bob's beat, none of the denied key");
    stand.stop().await;
    let _ = std::fs::remove_file(&file);
}

/// A review: the `limit` of a filter counted the events then left out for
/// a denied key, so `limit 3` over three newest messages of a blocked
/// member gave none. The limit counts what the client gets.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_counts_the_events_handed_out() {
    let denied = Keys::generate();
    let file = std::env::temp_dir().join(format!("vrelay-denied-{}-{}", std::process::id(), denied.public_key().to_hex()));
    std::fs::write(&file, format!("{}\n", denied.public_key().to_hex())).unwrap();
    let config = Config::load_from(vars(&[("VRELAY_POLICY_DENIED_KEYS_FILE", &file.display().to_string())])).unwrap();
    let bus = Flaky::new(&config);
    let store = Arc::new(MemoryStore::new());
    let stand = Stand::start(config, store.clone(), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let g = format!("g{}", &alice.public_key().to_hex()[..12]);
    let mut allowed = Vec::new();
    for n in 0..6u64 {
        let k = if n < 3 { &alice } else { &denied };
        let e = event(k, 9, &[&["h", &g]], &format!("m{n}"), now() - 30 + n);
        if n < 3 {
            allowed.push(e.id.to_hex());
        }
        store.put(&vrelay_proto::Event::parse(&serde_json::to_string(&e).unwrap()).unwrap(), Keep { secs: None }).await.unwrap();
    }
    let mut b = Client::signed(stand.addr, &bob).await;
    b.send(json!(["REQ", "s", {"kinds":[9],"#h":[g],"limit":3}])).await;
    let (got, _) = b.until(|v| v[0] == "EOSE").await;
    let mut ids: Vec<String> = got.iter().filter(|v| v[0] == "EVENT").map(|v| v[2]["id"].as_str().unwrap().to_string()).collect();
    ids.sort();
    allowed.sort();
    assert_eq!(ids, allowed, "the three of the member not blocked");
    stand.stop().await;
    let _ = std::fs::remove_file(&file);
}

/// A review: with one region nothing covered the time between the stored
/// answer of a REQ of a new key and the bus hearing that key (the listen
/// is told by a task, a moment later): an event stored and told live in
/// that moment was in neither. The second look covers it with one region
/// too (`REGION_SECOND_LOOK_MS`).
#[tokio::test(flavor = "multi_thread")]
async fn an_event_before_the_bus_hears_a_new_key_comes_by_the_second_look() {
    let config = Config::load_from(vars(&[("VRELAY_REGION_SECOND_LOOK_MS", "1500")])).unwrap();
    let bus = Flaky::new(&config);
    bus.listen_late_ms.store(800, Ordering::SeqCst);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let tag = format!("k{}", &alice.public_key().to_hex()[..12]);
    let mut b = Client::signed(stand.addr, &bob).await;
    b.send(json!(["REQ", "s", {"kinds":[1],"#c":[tag]}])).await;
    b.until(|v| v[0] == "EOSE").await;
    let mut a = Client::signed(stand.addr, &alice).await;
    let e = event(&alice, 1, &[&["c", &tag]], "before the bus hears it", now());
    assert!(a.ok(&e).await.0);
    let (_, got) = b.until(|v| v[0] == "EVENT").await;
    assert_eq!(got[2]["id"], e.id.to_hex());
    assert_eq!(stand.counter("second_look_sent"), 1);
    stand.stop().await;
}

/// A review: `vrelay probe` sent the key by its header only; with
/// `GATE_KEY_HEADER` empty (the rules allow it) it was refused 401 and the
/// health check of the kit failed. It sends the key as the gate takes it.
#[tokio::test(flavor = "multi_thread")]
async fn the_probe_sends_its_key_as_the_gate_takes_it() {
    let more = [("VRELAY_GATE_KEY_HEADER", ""), ("VRELAY_GATE_REQUIRE_KEY", "yes")];
    let config = Config::load_from(vars(&more)).unwrap();
    let bus = Flaky::new(&config);
    let stand = Stand::start(config, Arc::new(MemoryStore::new()), bus.clone(), true).await;
    let mut env = vars(&more);
    env.retain(|(k, _)| k != "VRELAY_NET_LISTEN");
    env.push(("VRELAY_NET_LISTEN".into(), stand.addr.to_string()));
    let out = tokio::task::spawn_blocking(move || std::process::Command::new(env!("CARGO_BIN_EXE_vrelay")).arg("probe").env_clear().envs(env).output())
        .await
        .unwrap()
        .expect("the probe runs");
    assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    stand.stop().await;
}
