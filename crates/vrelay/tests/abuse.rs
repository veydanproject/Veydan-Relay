// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The denials of service of a security review, each played against
//! a relay in this process (the store and the bus in memory, wrapped to
//! count what they are asked), and each bounded: by the counters of the
//! fakes, never by the clock. The app key is public, so every attacker
//! here is a client with it, signed in with a throwaway key or not.
//!
//! - F1: a REQ of presence that crosses its lists (authors × kinds × `d`)
//!   asked NATS one subject each and copied every part, all at once.
//! - F3: the live keys of a client (`#t` × 2 000 × 200 subscriptions).
//! - F4: an event of 2 000 tags, a publish and an index row each.
//! - F5: a COUNT of a million items, syncs of a million, the turns of all.
//! - F6: a filter of kinds alone heard every event of the network.
//! - F7: a stored answer loaded whole, the syncs of a connection unbounded.
//! - F10: no rate of events.
//! - F15: a member removed from a team kept its subscriptions.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
use vrelay_proto::{EventId, Filter, LiveKey, PubKey};
use vrelay_store::memory::MemoryStore;
use vrelay_store::{Doomed, Keep, Put, Queued, Store, StoreError};

const APP_KEY: &str = "app-key-of-the-tests";
const HOST: &str = "relay.test";
const WAIT: Duration = Duration::from_secs(20);

// ---- the memory of the process, counted ----

/// The heap of this test binary, counted: the bytes held now and the most
/// held since the last [`mark`]. The tests of this file run one at a time
/// ([`SERIAL`]), so the most is of the one running.
struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system's allocator as it is; the counts
// beside it are atomics.
unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        let p = unsafe { std::alloc::System.alloc(l) };
        if !p.is_null() {
            let now = HELD.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            MOST.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        unsafe { std::alloc::System.dealloc(p, l) };
        HELD.fetch_sub(l.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: std::alloc::Layout, size: usize) -> *mut u8 {
        let q = unsafe { std::alloc::System.realloc(p, l, size) };
        if !q.is_null() {
            if size >= l.size() {
                let now = HELD.fetch_add(size - l.size(), Ordering::Relaxed) + (size - l.size());
                MOST.fetch_max(now, Ordering::Relaxed);
            } else {
                HELD.fetch_sub(l.size() - size, Ordering::Relaxed);
            }
        }
        q
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// The bytes held now; the most is counted from here.
fn mark() -> usize {
    let now = HELD.load(Ordering::Relaxed);
    MOST.store(now, Ordering::Relaxed);
    now
}

/// The most held since `mark`, above what was held then.
fn most_above(base: usize) -> usize {
    MOST.load(Ordering::Relaxed).saturating_sub(base)
}

/// One test of this file at a time: the heap is the process's.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const MIB: usize = 1 << 20;

fn dir() -> std::path::PathBuf {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-abuse-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn vars(d: &std::path::Path, more: &[(&str, &str)]) -> Vec<(String, String)> {
    std::fs::write(d.join("app.key"), APP_KEY).unwrap();
    let mut v: Vec<(String, String)> = vec![
        ("VRELAY_ENV_FILE".into(), d.join("none.env").display().to_string()),
        ("VRELAY_NET_LISTEN".into(), "127.0.0.1:0".into()),
        ("VRELAY_NET_HTTP_LISTEN".into(), "127.0.0.2:0".into()),
        ("VRELAY_STATS_LISTEN".into(), String::new()),
        ("VRELAY_GATE_APP_KEY_FILE".into(), d.join("app.key").display().to_string()),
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

// ---- a bus and a store that count what they are asked ----

/// The bus in memory, counting the lookups of presence in flight.
struct Counted {
    inner: Arc<MemoryBus>,
    recalls: AtomicUsize,
    recalls_most: AtomicUsize,
    /// A lookup takes this long (a slow NATS), so they pile up if unbounded.
    recall_takes: Duration,
}

#[async_trait]
impl Bus for Counted {
    async fn submit(&self, event: &vrelay_proto::Event, from: &RelayName) -> Result<Submit, BusError> {
        self.inner.submit(event, from).await
    }
    async fn gone(&self, id: &EventId, term: Option<Duration>) -> Result<(), BusError> {
        self.inner.gone(id, term).await
    }
    async fn acks(&self, me: &RelayName) -> Result<mpsc::Receiver<Ack>, BusError> {
        self.inner.acks(me).await
    }
    async fn publish_live(&self, event: &vrelay_proto::Event) -> Result<(), BusError> {
        self.inner.publish_live(event).await
    }
    async fn remember(&self, event: &vrelay_proto::Event, until: u64) -> Result<(), BusError> {
        self.inner.remember(event, until).await
    }
    async fn recall(&self, authors: &[PubKey], kinds: &[u16], ds: Option<&[String]>) -> Result<Vec<vrelay_proto::Event>, BusError> {
        let n = self.recalls.fetch_add(1, Ordering::SeqCst) + 1;
        self.recalls_most.fetch_max(n, Ordering::SeqCst);
        tokio::time::sleep(self.recall_takes).await;
        let r = self.inner.recall(authors, kinds, ds).await;
        self.recalls.fetch_sub(1, Ordering::SeqCst);
        r
    }
    async fn listen(&self, keys: &[LiveKey]) -> Result<(), BusError> {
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

/// The store in memory, giving every event it reads as a copy of its text,
/// as Cassandra does (the store in memory shares one text between its
/// copies, so what an answer holds would not show in the heap).
struct Copying {
    inner: Arc<MemoryStore>,
    /// A page takes this long (a store under the load of a catch-up).
    takes: Duration,
}

fn copied(v: Vec<vrelay_proto::Event>) -> Vec<vrelay_proto::Event> {
    v.iter().map(|e| vrelay_proto::Event::parse(&String::from(e.json())).unwrap()).collect()
}

#[async_trait]
impl Store for Copying {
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
        Ok(copied(self.inner.query(f, cap, now).await?))
    }
    async fn query_arrived(&self, f: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        Ok(copied(self.inner.query_arrived(f, cap, now, since_us).await?))
    }
    async fn page(&self, f: &Filter, now: u64, ask: &vrelay_store::PageAsk) -> Result<vrelay_store::Page, StoreError> {
        if !self.takes.is_zero() {
            tokio::time::sleep(self.takes).await;
        }
        let p = self.inner.page(f, now, ask).await?;
        Ok(vrelay_store::Page { events: copied(p.events), more: p.more })
    }
    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.inner.items(f, cap, now).await
    }
    async fn ready(&self) -> Result<(), StoreError> {
        self.inner.ready().await
    }
}

/// The store in memory, counting the reads of items (a sync's, a COUNT's)
/// in flight.
struct Reads {
    inner: MemoryStore,
    items: AtomicUsize,
    items_most: AtomicUsize,
    takes: Duration,
}

#[async_trait]
impl Store for Reads {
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
        self.inner.query(f, cap, now).await
    }
    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        let n = self.items.fetch_add(1, Ordering::SeqCst) + 1;
        self.items_most.fetch_max(n, Ordering::SeqCst);
        tokio::time::sleep(self.takes).await;
        let r = self.inner.items(f, cap, now).await;
        self.items.fetch_sub(1, Ordering::SeqCst);
        r
    }
    async fn ready(&self) -> Result<(), StoreError> {
        self.inner.ready().await
    }
}

// ---- the relay and its clients ----

struct Stand {
    addr: SocketAddr,
    relay: Arc<vrelay::Relay>,
    stop: Option<oneshot::Sender<()>>,
    writer: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Stand {
    async fn start(config: Config, store: Arc<dyn Store>, bus: Arc<dyn Bus>) -> Stand {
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
        let (tx, wrx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            vrelay_writer::run(&config, store, bus, async move {
                let _ = wrx.await;
            })
            .await
            .unwrap();
        });
        Stand { addr, relay, stop: Some(stop), writer: Some(tx), task }
    }

    fn counter(&self, name: &str) -> u64 {
        let line = self.relay.counters().line();
        line.split(' ').find_map(|kv| kv.strip_prefix(&format!("{name}="))).and_then(|v| v.parse().ok()).unwrap_or(0)
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = self.writer.take().unwrap().send(());
        let _ = self.task.await;
    }
}

fn memory(config: &Config) -> (Arc<MemoryBus>, Arc<MemoryStore>) {
    (Arc::new(MemoryBus::new(&BusSettings::from_config(config))), Arc::new(MemoryStore::with_config(config)))
}

struct Client {
    ws: WebSocketStream<TcpStream>,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        Client::connect_as(addr, None).await
    }

    /// A client of the address `ip`, as a trusted proxy names it (the
    /// relay listens on loopback, whose real-IP header it believes).
    async fn connect_as(addr: SocketAddr, ip: Option<&str>) -> Client {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut req = format!("ws://{HOST}/?key={APP_KEY}").into_client_request().unwrap();
        if let Some(ip) = ip {
            req.headers_mut().insert("x-real-ip", ip.parse().unwrap());
        }
        let (ws, _) = tokio_tungstenite::client_async(req, tcp).await.unwrap();
        Client { ws }
    }

    async fn signed_as(addr: SocketAddr, keys: &Keys, ip: &str) -> Client {
        let mut c = Client::connect_as(addr, Some(ip)).await;
        let first = c.next().await.expect("a challenge");
        let ev = event(keys, 22242, &[&["challenge", first[1].as_str().unwrap()], &["relay", &format!("ws://{HOST}/")]], "", now());
        c.send(json!(["AUTH", ev])).await;
        let (_, ok) = c.until(|v| v[0] == "OK").await;
        assert_eq!(ok[2], true, "{ok}");
        c
    }

    /// The answer of a REQ, or the code its connection was closed with.
    async fn try_req(&mut self, sub: &str, filters: &[Value]) -> Result<(Vec<Value>, Value), Option<u16>> {
        let mut frame = vec![json!("REQ"), json!(sub)];
        frame.extend(filters.iter().cloned());
        self.send(Value::Array(frame)).await;
        let mut before = Vec::new();
        loop {
            match self.frame(WAIT * 2).await? {
                None => return Err(None),
                Some(v) if (v[0] == "EOSE" || v[0] == "CLOSED") && v[1] == sub => return Ok((before, v)),
                Some(v) => before.push(v),
            }
        }
    }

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

    /// The answer of a REQ: its events and its last frame (EOSE or CLOSED).
    async fn req(&mut self, sub: &str, filters: &[Value]) -> (Vec<Value>, Value) {
        let mut frame = vec![json!("REQ"), json!(sub)];
        frame.extend(filters.iter().cloned());
        self.send(Value::Array(frame)).await;
        self.until(|v| (v[0] == "EOSE" || v[0] == "CLOSED") && v[1] == sub).await
    }

    async fn ok(&mut self, ev: &nostr::prelude::Event) -> (bool, String) {
        self.send(json!(["EVENT", ev])).await;
        let id = ev.id.to_hex();
        let (_, v) = self.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        (v[2].as_bool().unwrap(), v[3].as_str().unwrap().to_string())
    }
}

fn now() -> u64 {
    Timestamp::now().as_secs()
}

fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> nostr::prelude::Event {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap()
}

fn keys_hex(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{:064x}", i + 1)).collect()
}

// ---- F1: the lookups of presence ----

/// One REQ of 2 500 authors × 4 `d` (10 000 addresses, within the filter's
/// own bound) asked NATS a subject each: past `PRESENCE_RECALL_MAX_SUBJECTS`
/// it is answered from this relay's memory alone; the app's question (its
/// contacts, one kind, one `d`) is still looked up. A REQ and a CLOSE in a
/// loop on 20 connections never has more lookups in flight than
/// `PRESENCE_RECALLS`.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_of_presence_is_bounded_in_its_addresses_and_its_lookups() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[("VRELAY_PRESENCE_RECALLS", "4")])).unwrap();
    let (mem, store) = memory(&config);
    let bus = Arc::new(Counted { inner: mem.clone(), recalls: AtomicUsize::new(0), recalls_most: AtomicUsize::new(0), recall_takes: Duration::from_millis(20) });
    let stand = Stand::start(config.clone(), store, bus.clone()).await;
    let mut c = Client::signed(stand.addr, &Keys::generate()).await;
    let ds: Vec<String> = (0..4).map(|i| format!("d{i}")).collect();
    let (_, end) = c.req("wide", &[json!({"kinds":[30315],"authors": keys_hex(2500),"#d": ds})]).await;
    assert_eq!(end[0], "EOSE", "answered, from memory: {end}");
    assert_eq!(stand.counter("presence_recall_broad"), 1);
    assert_eq!(mem.recall_subjects().1, 0, "no lookup of 10 000 subjects");
    // The app's own: every contact (as many as a frame holds), one d.
    let (_, end) = c.req("app", &[json!({"kinds":[30315],"authors": keys_hex(3850),"#d":["veydan"]})]).await;
    assert_eq!(end[0], "EOSE");
    assert_eq!(mem.recall_subjects().1, 3850, "the app's question is looked up whole");
    // A storm of REQs and CLOSEs.
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..20 {
        let addr = stand.addr;
        tasks.spawn(async move {
            let mut c = Client::signed(addr, &Keys::generate()).await;
            for i in 0..20 {
                let sub = format!("s{n}-{i}");
                c.send(json!(["REQ", sub, {"kinds":[30315],"authors": keys_hex(100),"#d":["veydan"]}])).await;
                c.send(json!(["CLOSE", sub])).await;
            }
            c.req("last", &[json!({"kinds":[30315],"authors":[format!("{:064x}", 7)]})]).await;
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let most = bus.recalls_most.load(Ordering::SeqCst);
    eprintln!("lookups in flight at most: {most}; {}", stand.relay.counters().line());
    assert!(most <= 4, "PRESENCE_RECALLS: {most}");
    stand.stop().await;
}

// ---- F3, F6: the live keys of a client ----

/// The live keys of one connection are bounded: a REQ past
/// `SUBS_MAX_KEYS_PER_CONN` is `CLOSED "error: too many keys on this
/// connection"`, the bus listens on no more; a filter of a tag no question
/// may name (`#t`) or of kinds alone is the peer's (`restricted:`) and
/// listens on nothing; the probe's `{"kinds":[0],"limit":0}` has its EOSE
/// and listens on nothing either.
#[tokio::test(flavor = "multi_thread")]
async fn the_live_keys_of_a_client_are_bounded_and_kinds_alone_are_a_peers() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[("VRELAY_SUBS_MAX_KEYS_PER_CONN", "5000")])).unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem.clone()).await;
    let mut c = Client::signed(stand.addr, &Keys::generate()).await;
    for i in 0..2 {
        let values: Vec<String> = (0..2000).map(|v| format!("v{i}-{v}")).collect();
        let (_, end) = c.req(&format!("c{i}"), &[json!({"kinds":[1],"#c": values})]).await;
        assert_eq!(end[0], "EOSE", "{end}");
    }
    let values: Vec<String> = (0..2000).map(|v| format!("v9-{v}")).collect();
    let (_, end) = c.req("c2", &[json!({"kinds":[1],"#c": values})]).await;
    assert_eq!(end, json!(["CLOSED", "c2", "error: too many keys on this connection"]));
    // A replacement of an open one is counted without the one it replaces.
    let values: Vec<String> = (0..2500).map(|v| format!("r-{v}")).collect();
    let (_, end) = c.req("c1", &[json!({"kinds":[1],"#c": values})]).await;
    assert_eq!(end[0], "EOSE", "{end}");
    assert_eq!(stand.counter("keys_refused"), 1);
    let until = tokio::time::Instant::now() + WAIT;
    while mem.listening() != 4500 {
        assert!(tokio::time::Instant::now() < until, "the bus listens on {}", mem.listening());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Kinds alone, a tag of no index alone: restricted; nothing listened on.
    let (_, end) = c.req("all", &[json!({"kinds":[1]})]).await;
    assert!(end[0] == "CLOSED" && end[2].as_str().unwrap().starts_with("restricted: a filter of kinds alone"), "{end}");
    let (_, end) = c.req("t", &[json!({"kinds":[1],"#t":["x"]})]).await;
    assert!(end[0] == "CLOSED" && end[2].as_str().unwrap().starts_with("restricted:"), "{end}");
    let (_, end) = c.req("probe", &[json!({"kinds":[0],"limit":0})]).await;
    assert_eq!(end, json!(["EOSE", "probe"]));
    assert_eq!(stand.relay.listening().1, 0, "no subscription of everything");
    // The other connection of a client gets its own room.
    let mut other = Client::signed(stand.addr, &Keys::generate()).await;
    let (_, end) = other.req("p", &[json!({"kinds":[0],"authors": keys_hex(3850)})]).await;
    assert_eq!(end[0], "EOSE");
    stand.stop().await;
}

// ---- F4: the fan-out of the tags of an event ----

/// An event of 2 000 distinct `p` (1 700 here, the most 128 KiB hold) was 2 002 publishes of its whole text and
/// as many index rows: it is published under its author, its id and the
/// first `LIMITS_MAX_INDEXED_TAGS` (64) values of the tags a question may
/// name, and never under a tag of another name; it is stored and found by
/// its id and its author all the same (a contact list of many `p` is not
/// refused); its 65th `p` does not find it.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_of_many_tags_is_published_and_indexed_a_bounded_number_of_times() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[])).unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem.clone()).await;
    let author = Keys::generate();
    let mut c = Client::signed(stand.addr, &author).await;
    // 1 700 keys of 64 hex: within the 128 KiB of an event.
    let ps = keys_hex(1700);
    let mut tags: Vec<Vec<&str>> = ps.iter().map(|p| vec!["p", p.as_str()]).collect();
    tags.truncate(1699);
    tags.push(vec!["t", "never-a-key"]);
    let tag_refs: Vec<&[&str]> = tags.iter().map(|t| t.as_slice()).collect();
    let before = mem.live_publishes();
    let many = event(&author, 1, &tag_refs, "many tags", now());
    assert_eq!(c.ok(&many).await, (true, String::new()));
    let published = mem.live_publishes() - before;
    assert_eq!(published, 64, "the first 64 p, one publish each");
    // Found by its id and its author; by its first p, not by its 65th.
    let id = many.id.to_hex();
    let found = |frames: &[Value]| frames.iter().filter(|v| v[0] == "EVENT" && v[2]["id"] == id.as_str()).count();
    assert_eq!(found(&c.req("id", &[json!({"ids":[id]})]).await.0), 1);
    assert_eq!(found(&c.req("au", &[json!({"kinds":[1],"authors":[author.public_key().to_hex()]})]).await.0), 1);
    assert_eq!(found(&c.req("p0", &[json!({"kinds":[1],"#p":[ps[0]]})]).await.0), 1);
    assert_eq!(found(&c.req("p100", &[json!({"kinds":[1],"#p":[ps[100]]})]).await.0), 0, "past LIMITS_MAX_INDEXED_TAGS");
    // A contact list of as many p (no app writes one, others do): stored.
    let three: Vec<String> = keys_hex(1700);
    let tags: Vec<Vec<&str>> = three.iter().take(1700).map(|p| vec!["p", p.as_str()]).collect();
    let tag_refs: Vec<&[&str]> = tags.iter().map(|t| t.as_slice()).collect();
    let contacts = event(&author, 3, &tag_refs, "", now());
    assert!(c.ok(&contacts).await.0, "a contact list of many p is taken");
    stand.stop().await;
}

// ---- F5: COUNT, the heavy reads ----

/// A COUNT of a client is refused (no client sends one);
/// the syncs of many connections read their items `SUBS_HEAVY_READS` at
/// once, and the usual questions are answered meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_is_a_peers_and_the_heavy_reads_are_bounded() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[("VRELAY_SUBS_HEAVY_READS", "2")])).unwrap();
    let (mem, _) = memory(&config);
    let store = Arc::new(Reads { inner: MemoryStore::with_config(&config), items: AtomicUsize::new(0), items_most: AtomicUsize::new(0), takes: Duration::from_millis(50) });
    let stand = Stand::start(config, store.clone(), mem).await;
    let me = Keys::generate();
    let mut c = Client::signed(stand.addr, &me).await;
    c.send(json!(["COUNT", "n", {"kinds":[1059],"#p":[me.public_key().to_hex()]}])).await;
    let (_, v) = c.until(|v| v[1] == "n").await;
    assert_eq!(v, json!(["CLOSED", "n", "restricted: COUNT is answered for peers only"]));
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..10 {
        let addr = stand.addr;
        tasks.spawn(async move {
            let k = Keys::generate();
            let mut c = Client::signed(addr, &k).await;
            for s in 0..3 {
                c.send(json!(["NEG-OPEN", format!("n{n}-{s}"), {"kinds":[1059],"#p":[k.public_key().to_hex()]}, "60"])).await;
            }
            for _ in 0..3 {
                let (_, v) = c.until(|v| v[0] == "NEG-MSG" || v[0] == "NEG-ERR").await;
                assert_eq!(v[0], "NEG-MSG", "{v}");
            }
        });
    }
    // A usual question meanwhile: no heavy turn taken.
    let (_, end) = c.req("p", &[json!({"kinds":[0],"authors":[me.public_key().to_hex()]})]).await;
    assert_eq!(end[0], "EOSE");
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let most = store.items_most.load(Ordering::SeqCst);
    assert!(most <= 2, "SUBS_HEAVY_READS: {most}");
    assert_eq!(stand.counter("heavy_reads"), 30);
    stand.stop().await;
}

// ---- F7: the syncs of a connection, the bytes of the answers ----

/// The syncs of one connection: at most `LIMITS_MAX_SYNCS`, and their items
/// at most `LIMITS_MAX_SYNC_ITEMS_PER_CONN` together (`NEG-ERR "blocked: too
/// many query results"`, and the app asks by a REQ); a sync closed gives its
/// items back.
#[tokio::test(flavor = "multi_thread")]
async fn the_syncs_of_a_connection_are_bounded_in_number_and_items() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[("VRELAY_LIMITS_MAX_SYNCS", "3"), ("VRELAY_LIMITS_MAX_SYNC_ITEMS_PER_CONN", "15")])).unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem).await;
    let me = Keys::generate();
    let p = me.public_key().to_hex();
    let mut c = Client::signed(stand.addr, &me).await;
    for i in 0..10 {
        assert!(c.ok(&event(&Keys::generate(), 1059, &[&["p", &p]], &format!("w{i}"), now() - 60 - i)).await.0);
    }
    async fn open_on(c: &mut Client, id: &str, p: &str) -> Value {
        c.send(json!(["NEG-OPEN", id, {"kinds":[1059],"#p":[p]}, "60"])).await;
        c.until(|v| (v[0] == "NEG-MSG" || v[0] == "NEG-ERR") && v[1] == id).await.1
    }
    assert_eq!(open_on(&mut c, "a", &p).await[0], "NEG-MSG");
    assert_eq!(stand.relay.sync_items(), 10);
    let v = open_on(&mut c, "b", &p).await;
    assert_eq!(v, json!(["NEG-ERR", "b", "blocked: too many query results"]), "10 + 10 > 15");
    c.send(json!(["NEG-CLOSE", "a"])).await;
    let until = tokio::time::Instant::now() + WAIT;
    while stand.relay.sync_items() != 0 {
        assert!(tokio::time::Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(open_on(&mut c, "b", &p).await[0], "NEG-MSG", "the items given back");
    assert_eq!(stand.counter("syncs_refused"), 1);
    stand.stop().await;
}

/// A question of many filters is read and sent filter by filter, each within
/// `SUBS_ANSWER_BYTES` of the process (an answer larger than it alone still
/// goes): every event comes, once, and the budget is whole again after.
#[tokio::test(flavor = "multi_thread")]
async fn a_stored_answer_goes_filter_by_filter_within_the_bytes_of_the_process() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[("VRELAY_SUBS_ANSWER_BYTES", "1048576")])).unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem).await;
    let author = Keys::generate();
    let mut c = Client::signed(stand.addr, &author).await;
    let big = "x".repeat(60_000);
    let a = author.public_key().to_hex();
    for (i, tag) in ["one", "two", "three"].iter().cycle().take(45).enumerate() {
        assert!(c.ok(&event(&author, 1, &[&["c", tag]], &format!("{i}{big}"), now() - 100 + i as u64)).await.0);
    }
    let free = stand.relay.answer_bytes_free();
    let filters: Vec<Value> = ["one", "two", "three"].iter().map(|t| json!({"kinds":[1],"authors":[a],"#c":[t]})).collect();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let (addr, filters) = (stand.addr, filters.clone());
        tasks.spawn(async move {
            let mut c = Client::signed(addr, &Keys::generate()).await;
            let (events, end) = c.req("many", &filters).await;
            assert_eq!(end[0], "EOSE", "{end}");
            let ids: std::collections::HashSet<String> = events.iter().map(|v| v[2]["id"].as_str().unwrap().to_string()).collect();
            assert_eq!((events.len(), ids.len()), (45, 45), "every event, once");
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    assert_eq!(stand.relay.answer_bytes_free(), free, "the bytes held are given back");
    assert_eq!(stand.counter("closed_busy"), 0);
    stand.stop().await;
}

// ---- F10: the rate of events ----

/// A connection signed in writes `LIMITS_EVENTS_BURST` at once, then is
/// `rate-limited: slow down` (the app sends again after 5 s), a refused
/// event costing nothing; one not signed in has its lower budget; a second
/// connection of the same key shares the key's; the key's bucket outlives
/// its connections (connecting again gives no new one); and every
/// connection of an address, signed in or not, any key, draws from the
/// address's (`LIMITS_ADDR_EVENTS_*`): a throwaway key on a new connection
/// starts from what the address has left. Every rate is one a minute, so
/// nothing refills while the test runs (a token in 60 s): the counts are
/// exact on any host.
#[tokio::test(flavor = "multi_thread")]
async fn the_events_of_a_connection_and_of_a_key_have_a_rate() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(
        &d,
        &[
            ("VRELAY_LIMITS_EVENTS_BURST", "20"),
            ("VRELAY_LIMITS_EVENTS_PER_MIN", "1"),
            ("VRELAY_LIMITS_ANON_EVENTS_BURST", "5"),
            ("VRELAY_LIMITS_ANON_EVENTS_PER_MIN", "1"),
            ("VRELAY_LIMITS_KEY_EVENTS_BURST", "30"),
            ("VRELAY_LIMITS_KEY_EVENTS_PER_MIN", "1"),
            ("VRELAY_LIMITS_ADDR_EVENTS_BURST", "45"),
            ("VRELAY_LIMITS_ADDR_EVENTS_PER_MIN", "1"),
        ],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem).await;
    let me = Keys::generate();
    let mut c = Client::signed_as(stand.addr, &me, "10.1.0.1").await;
    let mut took = 0;
    let mut slowed = String::new();
    for i in 0..25 {
        let (ok, why) = c.ok(&event(&Keys::generate(), 1059, &[&["p", &me.public_key().to_hex()]], &format!("{i}"), now() - 5)).await;
        if ok {
            took += 1;
        } else {
            slowed = why;
        }
    }
    assert_eq!((took, slowed.as_str()), (20, "rate-limited: slow down"), "a burst of 20");
    let mut second = Client::signed_as(stand.addr, &me, "10.1.0.1").await;
    let mut took2 = 0;
    for i in 0..15 {
        took2 += usize::from(second.ok(&event(&me, 1, &[&["c", "x"]], &format!("again {i}"), now())).await.0);
    }
    assert_eq!(took2, 10, "the key's 30, 20 of them spent on the first connection");
    // Every connection of the key closed, and one opened again: what the
    // key left, not a full bucket.
    drop((c, second));
    let mut again = Client::signed_as(stand.addr, &me, "10.1.0.2").await;
    assert!(!again.ok(&event(&me, 1, &[&["c", "x"]], "back", now())).await.0, "the key's bucket outlived its connections");
    // A throwaway key on a new connection of the first address: the 15 the
    // address has left (45 - 30), not the 20 of a new connection.
    let mut thrown = Client::signed_as(stand.addr, &Keys::generate(), "10.1.0.1").await;
    let mut took3 = 0;
    for i in 0..25 {
        took3 += usize::from(thrown.ok(&event(&Keys::generate(), 1059, &[&["p", &me.public_key().to_hex()]], &format!("t{i}"), now() - 5)).await.0);
    }
    assert_eq!(took3, 15, "the address's 45, 30 spent");
    let mut anon = Client::connect_as(stand.addr, Some("10.1.0.3")).await;
    let _ = anon.next().await;
    let mut took4 = 0;
    for i in 0..8 {
        took4 += usize::from(anon.ok(&event(&Keys::generate(), 1, &[], &format!("anon {i}"), now())).await.0);
    }
    assert_eq!(took4, 5);
    // Every rate is looked at before the signature is checked: each refusal
    // is one of those, none after.
    assert_eq!((stand.counter("rate_limited_unchecked"), stand.counter("rate_limited")), (5 + 5 + 1 + 10 + 3, 0));
    stand.stop().await;
}

/// The third security review (F-D): the signature of an EVENT was checked
/// before its rate, so a flood of bad signatures cost a check each (tens
/// of microseconds), bounded only by the connections. The events of the
/// connection and of its address are now spent before the check: past the
/// burst a bad one is refused `rate-limited: slow down` unchecked, and the
/// budget the bad ones spent is gone for a good one too.
#[tokio::test(flavor = "multi_thread")]
async fn events_with_bad_signatures_spend_their_rate_before_the_check() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[("VRELAY_LIMITS_EVENTS_BURST", "10"), ("VRELAY_LIMITS_EVENTS_PER_MIN", "1")])).unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem).await;
    let me = Keys::generate();
    let mut c = Client::signed_as(stand.addr, &me, "10.1.1.1").await;
    let mut words = Vec::new();
    for i in 0..15 {
        let good = event(&me, 1, &[], &format!("forged {i}"), now());
        let mut bad = serde_json::to_value(&good).unwrap();
        let sig = bad["sig"].as_str().unwrap().to_string();
        let flipped = format!("{}{}", if sig.starts_with('0') { "1" } else { "0" }, &sig[1..]);
        bad["sig"] = json!(flipped);
        c.send(json!(["EVENT", bad])).await;
        let id = good.id.to_hex();
        let (_, v) = c.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        assert_eq!(v[2], false, "{v}");
        words.push(v[3].as_str().unwrap().to_string());
    }
    let checked = words.iter().filter(|w| *w == "invalid: bad signature").count();
    let unchecked = words.iter().filter(|w| *w == "rate-limited: slow down").count();
    assert_eq!((checked, unchecked), (10, 5), "the burst of 10 checked, the rest refused unchecked: {words:?}");
    let (ok, why) = c.ok(&event(&me, 1, &[], "good", now())).await;
    assert_eq!((ok, why.as_str()), (false, "rate-limited: slow down"), "the bad ones spent the budget");
    assert_eq!((stand.counter("rate_limited_unchecked"), stand.counter("rate_limited")), (6, 0));
    stand.stop().await;
}

// ---- F15: a member removed ----

/// A team: a member removed from the members file has every subscription
/// closed `restricted: not a member of this server` at the next look at the
/// lists, and hears nothing live after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_removed_keeps_no_subscription() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let member = Keys::generate();
    let members = d.join("members.txt");
    std::fs::write(&members, format!("{}\n", member.public_key().to_hex())).unwrap();
    std::fs::write(d.join("invites.json"), "[]\n").unwrap();
    std::fs::write(d.join("access.key"), "s".repeat(64)).unwrap();
    let (invites, secret) = (d.join("invites.json").display().to_string(), d.join("access.key").display().to_string());
    let config = Config::load_from(vars(
        &d,
        &[
            ("VRELAY_ACCESS_MODE", "team"),
            ("VRELAY_ACCESS_MEMBERS_FILE", members.to_str().unwrap()),
            ("VRELAY_ACCESS_INVITES_FILE", invites.as_str()),
            ("VRELAY_ACCESS_SECRET_FILE", secret.as_str()),
            ("VRELAY_ACCESS_PUBLIC_URL", "https://relay.test"),
        ],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem).await;
    let mut c = Client::signed(stand.addr, &member).await;
    let (_, end) = c.req("g", &[json!({"kinds":[9],"#h":["g1"]})]).await;
    assert_eq!(end[0], "EOSE");
    std::fs::write(&members, "\n").unwrap();
    let r = stand.relay.clone();
    tokio::task::spawn_blocking(move || r.refresh_lists()).await.unwrap();
    let (_, v) = c.until(|v| v[0] == "CLOSED").await;
    assert_eq!(v, json!(["CLOSED", "g", "restricted: not a member of this server"]));
    assert_eq!(stand.counter("members_closed"), 1);
    assert_eq!(stand.relay.listening().0, 0, "nothing listened on for it");
    stand.stop().await;
}

// ---- the second review: what one connection, one address may take ----

/// `n` events of `author`, each of about `bytes` of text, put in the store
/// straight (the rates of a client would take minutes for so many bytes).
async fn stored_events(store: &MemoryStore, author: &Keys, n: usize, bytes: usize) {
    let body = "x".repeat(bytes);
    for i in 0..n {
        let e = event(author, 1, &[&["c", "big"]], &format!("{i} {body}"), now() - 1000 + i as u64);
        let e = vrelay_proto::Event::parse(&serde_json::to_string(&e).unwrap()).unwrap();
        store.put(&e, Keep::default()).await.unwrap();
    }
}

/// Polls until the relay holds no more of the room of the answers than it
/// did a moment before, for a few looks in a row (the attack is in place).
async fn settled(stand: &Stand) {
    let mut last = usize::MAX;
    let mut same = 0;
    while same < 10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (a, b) = stand.relay.answer_bytes_held();
        if a + b == last {
            same += 1;
        } else {
            same = 0;
            last = a + b;
        }
    }
}

/// N1 of a second security review: each filter's whole result was loaded
/// before any room was asked, and an answer that waited for the one before
/// it kept its events: 32 REQs of 500 events of 128 KB held 2 GB on one
/// connection that never reads (here 32 × 200 events of 64 KB, 410 MB
/// before). The store is read a page at a time, room reserved before each
/// page; an answer waiting for its turn holds a page at most; a
/// connection holds its share (`SUBS_ANSWER_CONN_BYTES`, 4 MiB) and
/// the queue to it (`NET_CLIENT_QUEUE_ANSWER_BYTES`). Asserted in bytes of
/// the heap of the process, with an honest client of another address
/// answered meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_does_not_read_holds_its_share_of_the_answers_not_their_whole() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[])).unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 200, 64 * 1024).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::ZERO }), mem).await;
    let a = author.public_key().to_hex();
    let base = mark();
    let mut attacker = Client::signed_as(stand.addr, &Keys::generate(), "10.2.0.1").await;
    for i in 0..32 {
        attacker.send(json!(["REQ", format!("a{i}"), {"kinds": [1], "authors": [a], "limit": 500}])).await;
    }
    settled(&stand).await;
    let mut honest = Client::signed_as(stand.addr, &Keys::generate(), "10.2.0.2").await;
    let (events, end) = honest.try_req("h", &[json!({"kinds": [1], "authors": [a], "limit": 3})]).await.expect("the honest client is not closed");
    assert_eq!((events.len(), &end[0]), (3, &json!("EOSE")), "{end}");
    let most = most_above(base);
    let (held, small) = stand.relay.answer_bytes_held();
    eprintln!("N1: most above the start {} KiB, room held {} KiB + {} KiB small", most / 1024, held / 1024, small / 1024);
    assert!(held + small <= 4 * MIB + 1024 * 1024, "the share of one connection: {held} + {small}");
    assert!(most < 48 * MIB, "the heap grew {} MiB for one connection that does not read (410 MB before)", most / MIB);
    drop(attacker);
    stand.stop().await;
}

/// N2 of a second security review: one connection took all of
/// `SUBS_ANSWER_BYTES` while it did not read, and every other REQ waited
/// `SUBS_READ_WAIT_MS` and closed its connection `1013`. Here the room is
/// 16 MiB, an address's share 4 MiB: twelve connections of one address
/// that do not read, each an answer of 32 MB (past what the buffers of
/// the sockets take), hold its share and no more;
/// a client of another address is answered at once; one behind the same
/// address as them is answered too, after the connection holding the most
/// of the share whose socket took less than the floor of the drain in its last window
/// (`NET_DRAIN_PER_MIB_SECS`) is closed `1008 too slow` for it (what it
/// feels: its answer waits the seconds it takes to judge another stuck,
/// then comes).
#[tokio::test(flavor = "multi_thread")]
async fn connections_that_do_not_read_cannot_take_the_room_of_the_others() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(
        &d,
        &[("VRELAY_SUBS_ANSWER_BYTES", "16777216"), ("VRELAY_SUBS_ANSWER_ADDR_BYTES", "4194304"), ("VRELAY_SUBS_READ_WAIT_MS", "15000")],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 500, 64 * 1024).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::ZERO }), mem).await;
    let a = author.public_key().to_hex();
    let mut attackers = Vec::new();
    for n in 0..12 {
        let mut c = Client::signed_as(stand.addr, &Keys::generate(), "10.3.0.1").await;
        c.send(json!(["REQ", format!("a{n}"), {"kinds": [1], "authors": [a], "limit": 500}])).await;
        attackers.push(c);
    }
    settled(&stand).await;
    let (held, _) = stand.relay.answer_bytes_held();
    eprintln!("N2: the room held by the attackers' address: {} KiB", held / 1024);
    assert!(held <= 4 * MIB, "the address holds its share at most: {held}");
    // Another address: answered at once from what is free.
    let mut other = Client::signed_as(stand.addr, &Keys::generate(), "10.3.0.2").await;
    let r = other.try_req("o", &[json!({"kinds": [1], "authors": [a], "limit": 20})]).await;
    let (events, end) = r.expect("a client of another address is not closed");
    assert_eq!((events.len(), &end[0]), (20, &json!("EOSE")));
    // The same address: answered after a connection that does not read is
    // closed for it.
    let mut neighbour = Client::signed_as(stand.addr, &Keys::generate(), "10.3.0.1").await;
    let r = neighbour.try_req("n", &[json!({"kinds": [1], "authors": [a], "limit": 20})]).await;
    let (events, end) = r.expect("a client behind the attackers' address is not closed");
    assert_eq!((events.len(), &end[0]), (20, &json!("EOSE")));
    // Whether one had to be closed for it depends on what the others hold
    // when it asks (a page may be free): told, not asserted.
    eprintln!("N2: connections closed for another: {}", stand.counter("answer_evicted"));
    drop(attackers);
    stand.stop().await;
}

/// N3 of a second security review: 125 connections of no sign-in filled
/// `SUBS_MAX_KEYS` with `#h` values of no store read (`limit 0`), and any
/// honest REQ that added a key closed its connection `1013`. Scaled: the
/// process 20 000 keys, an address 4 000: the attacker's address fills its
/// share and is refused `error: too many keys from this address`; a client
/// of another address is answered; a REQ of the same id again and again
/// with new values waits for the rate of new keys; the keys waiting for
/// the bus stay bounded.
#[tokio::test(flavor = "multi_thread")]
async fn the_live_keys_of_an_address_are_its_share() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(
        &d,
        &[
            ("VRELAY_SUBS_MAX_KEYS", "20000"),
            ("VRELAY_SUBS_MAX_KEYS_PER_ADDR", "4000"),
            ("VRELAY_SUBS_MAX_KEYS_PER_NET", "4000"),
            ("VRELAY_SUBS_KEY_CHURN_BURST", "3000"),
            ("VRELAY_SUBS_KEY_CHURN_PER_MIN", "60000"),
        ],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem.clone()).await;
    let mut refused = 0;
    let mut answered = 0;
    let mut conns = Vec::new();
    for n in 0..10 {
        let mut c = Client::connect_as(stand.addr, Some("10.4.0.1")).await;
        let _ = c.next().await;
        for i in 0..4 {
            let values: Vec<String> = (0..500).map(|v| format!("g{n}-{i}-{v}")).collect();
            let r = c.try_req(&format!("s{i}"), &[json!({"kinds":[9],"#h": values,"limit":0})]).await.expect("no close");
            if r.1[0] == "CLOSED" {
                assert_eq!(r.1[2], "error: too many keys from this address");
                refused += 1;
            } else {
                answered += 1;
            }
        }
        conns.push(c);
    }
    assert_eq!((answered, refused), (8, 32), "the address's 4 000 keys, 500 a REQ");
    assert_eq!(stand.relay.addr_keys("10.4.0.1".parse().unwrap()), Some(4000));
    let mut honest = Client::signed_as(stand.addr, &Keys::generate(), "10.4.0.2").await;
    let (_, end) = honest.try_req("h", &[json!({"kinds":[9],"#h":["mine"]})]).await.expect("the honest client is not closed");
    assert_eq!(end[0], "EOSE", "{end}");
    // The same id again with new values: past the rate of new keys of the
    // connection (3 000 at once), the REQ waits; nothing is refused.
    let c = &mut conns[0];
    let before = stand.counter("keys_churn_waited");
    for round in 0..8 {
        let values: Vec<String> = (0..500).map(|v| format!("churn-{round}-{v}")).collect();
        let (_, end) = c.try_req("s0", &[json!({"kinds":[9],"#h": values,"limit":0})]).await.expect("no close");
        assert_eq!(end[0], "EOSE", "{end}");
    }
    assert!(stand.counter("keys_churn_waited") > before, "{}", stand.relay.counters().line());
    assert!(stand.relay.nudges_pending() <= 100_000);
    assert_eq!(stand.counter("closed_busy"), 0);
    let until = tokio::time::Instant::now() + WAIT;
    while mem.listening() != 4001 {
        assert!(tokio::time::Instant::now() < until, "the bus listens on {}", mem.listening());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stand.stop().await;
}

/// The app at connect, beside the attackers of the tests above: its
/// largest shapes (3 900 contacts thrice, three kinds of keys crossed with
/// them, a server's groups) on one connection within the new defaults,
/// answered whole.
#[tokio::test(flavor = "multi_thread")]
async fn the_app_at_connect_passes_the_new_defaults() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(&d, &[])).unwrap();
    let (mem, store) = memory(&config);
    let stand = Stand::start(config, store, mem).await;
    let me = Keys::generate();
    let mut c = Client::signed_as(stand.addr, &me, "10.5.0.1").await;
    let contacts = keys_hex(3900);
    let groups: Vec<String> = (0..3900).map(|i| format!("{:064x}", 1_000_000 + i)).collect();
    let shapes = [
        json!({"kinds":[0, 10050, 10390],"authors": contacts}),
        json!({"kinds":[10002, 10050],"authors": contacts}),
        json!({"kinds":[10390],"authors":[contacts[0]]}),
        json!({"kinds":[30315],"authors": contacts,"#d":["veydan"]}),
        json!({"kinds":[9, 20009],"#h": groups}),
        json!({"kinds":[1059],"#p":[me.public_key().to_hex()]}),
        json!({"kinds":[30078],"authors":[me.public_key().to_hex()],"#d":["veydan.relations.v1"]}),
    ];
    for (i, f) in shapes.iter().enumerate() {
        c.send(json!(["REQ", format!("app{i}"), f])).await;
    }
    for i in 0..shapes.len() {
        let sub = format!("app{i}");
        let (_, end) = c.until(|v| (v[0] == "EOSE" || v[0] == "CLOSED") && v[1] == sub.as_str()).await;
        assert_eq!(end[0], "EOSE", "{end}");
    }
    assert_eq!(stand.counter("keys_refused") + stand.counter("closed_busy") + stand.counter("keys_churn_waited"), 0, "{}", stand.relay.counters().line());
    stand.stop().await;
}

// ---- a test of two regions: honest clients behind one address ----

/// One link that every client of one address shares (a mobile operator's
/// CGNAT, an office): `per_sec` bytes a second, given to one client at a
/// time for `quantum` bytes, as the flows of one bottleneck take turns of a
/// window each. A client that waits for its turn does not read its socket,
/// so the relay's socket to it takes nothing meanwhile, while the link is
/// busy at full speed with the others. Nothing is asserted on its clock;
/// `taken` counts the bytes its clients read.
struct Link {
    turn: tokio::sync::Mutex<()>,
    per_sec: f64,
    quantum: usize,
    taken: AtomicUsize,
}

impl Link {
    fn new(per_sec: f64, quantum: usize) -> Arc<Link> {
        Arc::new(Link { turn: tokio::sync::Mutex::new(()), per_sec, quantum, taken: AtomicUsize::new(0) })
    }
}

/// How one client of a crowd ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// Its EOSE, with this many events before it.
    Eose(usize),
    /// Closed with this code (`None`: no close frame), after this many events.
    Closed(Option<u16>, usize),
}

/// Reads `ws` through `link` until the EOSE of `sub` or the end: a frame
/// that came waits for the turn of the link, and in its turn the client
/// reads what is there, up to the quantum, at the rate of the link.
async fn read_through(ws: &mut WebSocketStream<TcpStream>, sub: &str, link: &Link) -> Ended {
    use futures_util::FutureExt;
    let mut events = 0usize;
    loop {
        // The test's own bound: a client that hears nothing in this long is
        // reported as closed without a code.
        let Ok(first) = tokio::time::timeout(WAIT * 6, ws.next()).await else { return Ended::Closed(None, events) };
        let turn = link.turn.lock().await;
        let (mut got, mut debt) = (0usize, Duration::ZERO);
        let mut next = Some(first);
        while let Some(n) = next.take() {
            match n {
                Some(Ok(Message::Text(t))) => {
                    got += t.len();
                    link.taken.fetch_add(t.len(), Ordering::Relaxed);
                    debt += Duration::from_secs_f64(t.len() as f64 / link.per_sec);
                    if debt > Duration::from_millis(2) {
                        tokio::time::sleep(std::mem::take(&mut debt)).await;
                    }
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    if v[0] == "EVENT" {
                        events += 1;
                    } else if (v[0] == "EOSE" || v[0] == "CLOSED") && v[1] == sub {
                        return if v[0] == "EOSE" { Ended::Eose(events) } else { Ended::Closed(None, events) };
                    }
                }
                Some(Ok(Message::Close(c))) => return Ended::Closed(c.map(|c| u16::from(c.code)), events),
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return Ended::Closed(None, events),
            }
            // Within the turn, only what has come already.
            if got < link.quantum {
                next = ws.next().now_or_never();
            }
        }
        // The turn lasts as long as its bytes take on the link.
        if !debt.is_zero() {
            tokio::time::sleep(debt).await;
        }
        drop(turn);
        tokio::task::yield_now().await;
    }
}

/// A client of the address `ip` whose socket takes little at a time (a
/// small receive buffer: what the buffers on the way hold is not what the
/// relay judges), asking `filter` in `reqs` REQs (`sub`-0 …); it reads
/// through `link` to the EOSE of the last, or never (`None`: it holds its
/// socket open and reads nothing). `mss`: the segments of an internet path
/// (1 460 bytes, the receive buffer the kernel's own), not of loopback
/// (65 483, larger than a small receive buffer, so a slow reader's window
/// opened in steps of 64 KB and its socket took nothing for 15 s now and
/// then: a stall of the loopback, not of the reader).
async fn crowd_client_on(addr: SocketAddr, ip: String, sub: String, filter: Value, reqs: usize, link: Option<Arc<Link>>, mss: bool) -> (Ended, Option<WebSocketStream<TcpStream>>) {
    use std::os::fd::AsRawFd;
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    if !mss {
        sock.set_recv_buffer_size(32 * 1024).unwrap();
    } else {
        let seg: libc::c_int = 1460;
        // SAFETY: an int option of a socket this test owns.
        let r = unsafe { libc::setsockopt(sock.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_MAXSEG, (&seg as *const libc::c_int).cast(), std::mem::size_of::<libc::c_int>() as libc::socklen_t) };
        assert_eq!(r, 0, "TCP_MAXSEG");
    }
    let tcp = sock.connect(addr).await.unwrap();
    let mut req = format!("ws://{HOST}/?key={APP_KEY}").into_client_request().unwrap();
    req.headers_mut().insert("x-real-ip", ip.parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::client_async(req, tcp).await.unwrap();
    for i in 0..reqs {
        ws.send(Message::text(json!(["REQ", format!("{sub}-{i}"), filter]).to_string())).await.unwrap();
    }
    match link {
        None => (Ended::Eose(0), Some(ws)),
        Some(link) => (read_through(&mut ws, &format!("{sub}-{}", reqs - 1), &link).await, None),
    }
}

async fn crowd_client(addr: SocketAddr, ip: String, sub: String, filter: Value, reqs: usize, link: Option<Arc<Link>>) -> (Ended, Option<WebSocketStream<TcpStream>>) {
    crowd_client_on(addr, ip, sub, filter, reqs, link, false).await
}

/// The settings of a crowd behind one address: its connections let in; the
/// queue to a client a sixteenth of its default, as the answers here are a
/// sixteenth of the test's (500 events of 800 bytes, not of 2 to 10 KB);
/// the send buffer of a socket small, as the kernel makes every buffer under
/// the pressure of 4 700 sockets (`tcp_mem`): what waits for a client waits
/// in its queue, and the room of an answer behind its socket, as there.
fn crowd_vars(d: &std::path::Path, more: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut v: Vec<(&str, &str)> = vec![
        ("VRELAY_NET_IP_MAX_CONNECTIONS", "400"),
        ("VRELAY_NET_IP_CONNECTS_PER_SEC", "100000"),
        ("VRELAY_NET_IP_CONNECT_BURST", "100000"),
        ("VRELAY_NET_IP_UPGRADES_WAITING", "400"),
        ("VRELAY_NET_IP6_NET_UPGRADES_WAITING", "400"),
        ("VRELAY_NET_CLIENT_QUEUE_ANSWER_BYTES", "65536"),
        ("VRELAY_NET_SEND_BUFFER_BYTES", "16384"),
    ];
    v.extend_from_slice(more);
    vars(d, &v)
}

/// A crowd of `n` connections of `ip`: the first `idle` send `idle_reqs`
/// REQs of `idle_filter` and read nothing, the rest one REQ of `filter`,
/// read through `link`. How each reader ended, and the sockets of those
/// that do not read.
#[allow(clippy::too_many_arguments)]
async fn crowd(stand: &Stand, ip: &str, n: usize, idle: usize, idle_reqs: usize, idle_filter: Value, filter: Value, link: Arc<Link>) -> (Vec<Ended>, Vec<WebSocketStream<TcpStream>>) {
    let mut silent = Vec::new();
    for i in 0..idle {
        let (_, ws) = crowd_client(stand.addr, ip.to_string(), format!("idle{i}"), idle_filter.clone(), idle_reqs, None).await;
        silent.extend(ws);
    }
    if idle > 0 {
        settled(stand).await;
        eprintln!("the {idle} that do not read hold {} KiB", stand.relay.answer_bytes_held().0 / 1024);
    }
    let mut tasks = tokio::task::JoinSet::new();
    for i in idle..n {
        tasks.spawn(crowd_client(stand.addr, ip.to_string(), format!("r{i}"), filter.clone(), 1, Some(link.clone())));
    }
    let mut ended = Vec::new();
    while let Some(r) = tasks.join_next().await {
        ended.push(r.unwrap().0);
    }
    (ended, silent)
}

fn tally(ended: &[Ended]) -> std::collections::BTreeMap<String, usize> {
    let mut m = std::collections::BTreeMap::new();
    for e in ended {
        let k = match e {
            Ended::Eose(n) => format!("eose {n}"),
            Ended::Closed(code, _) => format!("closed {code:?}"),
        };
        *m.entry(k).or_insert(0) += 1;
    }
    m
}

/// The test: 500 stored events of 800 bytes, the relay on the memory store
/// whose pages take 20 ms.
async fn crowd_stand(config: Config) -> (Stand, Value) {
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 500, 600).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::from_millis(20) }), mem).await;
    (stand, json!({"kinds": [1], "authors": [author.public_key().to_hex()], "limit": 500}))
}

/// A test of two regions: 800 honest clients behind one IPv4 address caught
/// up 500 stored events each after a restart; 76 came up, the rest were
/// closed `1008 too slow` for one another (`answer_evicted` 20 a second)
/// while every one of them read all the time, and came back to ask again.
/// A holder was judged by one window of three seconds: frames waited for it
/// (as for every client at a burst) and its socket took less than 3.5 KB in
/// it (the link of the address busy with the others, TCP waiting on a full
/// window or a loss). Here 300 behind one address, 500 events each, read
/// all the time through one link of 10 MB/s they share in turns of 128 KiB
/// (33 KB/s each on average, nine times the floor of the drain): before, 225
/// of 300 had their EOSE, 81 closed (`answer_evicted`); now every one has its
/// EOSE with its 500 events, none is closed, none waited past
/// `SUBS_READ_WAIT_MS`.
#[tokio::test(flavor = "multi_thread")]
async fn honest_clients_behind_one_address_all_catch_up_and_none_is_closed() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let (stand, filter) = crowd_stand(Config::load_from(crowd_vars(&d, &[])).unwrap()).await;
    let (ended, _) = crowd(&stand, "10.6.0.1", 300, 0, 0, Value::Null, filter, Link::new(10e6, 128 * 1024)).await;
    let t = tally(&ended);
    eprintln!("crowd of 300: {t:?}; {}", stand.relay.counters().line());
    assert_eq!(t.get("eose 500").copied(), Some(300), "{t:?}");
    assert_eq!((stand.counter("answer_evicted"), stand.counter("closed_busy"), stand.counter("answer_bytes_busy")), (0, 0, 0));
    stand.stop().await;
}

/// The same crowd with 20 of the 300 that never read, each with eight
/// answers in flight (the app's REQs at connect), in an address's share of
/// 8 MiB: each of them that holds room is closed `1008 too slow` once an
/// answer of it has waited `SUBS_ANSWER_STUCK_MS` for room in its
/// queue with nothing taken; the 280 that read wait for room meanwhile (in
/// what the 20 leave, then in all of it), and every one has its EOSE with
/// its 500 events.
#[tokio::test(flavor = "multi_thread")]
async fn of_a_crowd_behind_one_address_only_those_that_do_not_read_are_closed() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let (stand, filter) = crowd_stand(Config::load_from(crowd_vars(&d, &[("VRELAY_SUBS_ANSWER_ADDR_BYTES", "8388608")])).unwrap()).await;
    let (ended, silent) = crowd(&stand, "10.6.0.2", 300, 20, 8, filter.clone(), filter, Link::new(20e6, 16 * 1024)).await;
    let t = tally(&ended);
    eprintln!("crowd of 300, 20 silent: {t:?}; {}", stand.relay.counters().line());
    assert_eq!(t.get("eose 500").copied(), Some(280), "{t:?}");
    assert_eq!(stand.counter("closed_busy"), 0);
    // Those of the 20 that held room when the readers needed it closed for
    // them (one that waits for room itself holds none), and none of the
    // readers (every one has its EOSE).
    let evicted = stand.counter("answer_evicted");
    assert!((1..=20).contains(&evicted), "{}", stand.relay.counters().line());
    drop(silent);
    stand.stop().await;
}

/// A reader of 4 KB/s (above the floor of the drain, 3.5 KB/s), with four
/// answers in flight, among crowds of fast readers of its address that need
/// its room all the while (an address's share of 2 MiB): it holds room
/// through many times `SUBS_ANSWER_STUCK_MS` and is never closed; neither is
/// any fast one.
///
/// Ignored: in 1 run of 4 (also at 30 s) the relay's socket to the slow
/// reader took nothing for longer than `SUBS_ANSWER_STUCK_MS` while it held
/// room, and it was closed: a Linux receiver keeps its window shut until a
/// sixteenth of its buffer is free (with an autotuned buffer, tens of KB at
/// 4 KB/s), and the sender waits on its probes; once with a small buffer
/// the client had read all that was written. Not explained yet: an open
/// item.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "an honest reader of 4 KB/s is closed in 1 run of 4: open, see the doc"]
async fn a_slow_reader_above_the_floor_is_never_closed_for_the_fast_ones() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let (stand, filter) = crowd_stand(Config::load_from(crowd_vars(&d, &[("VRELAY_SUBS_ANSWER_ADDR_BYTES", "2097152")])).unwrap()).await;
    let slow_link = Link::new(4e3, 1024);
    let slow = {
        let (addr, filter, link) = (stand.addr, filter.clone(), slow_link.clone());
        tokio::spawn(async move { crowd_client_on(addr, "10.6.0.3".into(), "slow".into(), filter, 4, Some(link), true).await.0 })
    };
    // Fast crowds of the same address, one after another, until the slow
    // one has read 160 KB (at its rate, twice SUBS_ANSWER_STUCK_MS and more).
    let fast = Link::new(20e6, 16 * 1024);
    let mut rounds = 0;
    while slow_link.taken.load(Ordering::Relaxed) < 160_000 {
        let (ended, _) = crowd(&stand, "10.6.0.3", 40, 0, 0, Value::Null, filter.clone(), fast.clone()).await;
        assert_eq!(tally(&ended).get("eose 500").copied(), Some(40), "{:?}", tally(&ended));
        rounds += 1;
    }
    eprintln!("slow reader: {} bytes read over {rounds} crowds; {}", slow_link.taken.load(Ordering::Relaxed), stand.relay.counters().line());
    assert!(!slow.is_finished(), "the slow reader still reads: {:?}", if slow.is_finished() { Some(slow.await.unwrap()) } else { None });
    assert_eq!((stand.counter("answer_evicted"), stand.counter("closed_busy")), (0, 0));
    slow.abort();
    stand.stop().await;
}

/// N2 again, after the test of two regions: 19 connections of one address that never read
/// fill its share (4 MiB); an honest client of the same address is
/// answered, after the ones that do not read are closed for it (an answer
/// of each waited `SUBS_ANSWER_STUCK_MS` with nothing taken); none of it is
/// closed `1013`.
#[tokio::test(flavor = "multi_thread")]
async fn an_honest_client_beside_nineteen_that_do_not_read_is_answered() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(
        &d,
        &[("VRELAY_SUBS_ANSWER_BYTES", "16777216"), ("VRELAY_SUBS_ANSWER_ADDR_BYTES", "4194304"), ("VRELAY_NET_IP_MAX_CONNECTIONS", "20")],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 500, 64 * 1024).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::ZERO }), mem).await;
    let a = author.public_key().to_hex();
    let mut attackers = Vec::new();
    for n in 0..19 {
        let mut c = Client::signed_as(stand.addr, &Keys::generate(), "10.7.0.1").await;
        for i in 0..8 {
            c.send(json!(["REQ", format!("a{n}-{i}"), {"kinds": [1], "authors": [a], "limit": 500}])).await;
        }
        attackers.push(c);
    }
    settled(&stand).await;
    let (held, _) = stand.relay.answer_bytes_held();
    assert!(held <= 4 * MIB, "the address holds its share at most: {held}");
    let mut honest = Client::signed_as(stand.addr, &Keys::generate(), "10.7.0.1").await;
    let r = honest.try_req("h", &[json!({"kinds": [1], "authors": [a], "limit": 20})]).await;
    let (events, end) = r.expect("the honest client is not closed");
    assert_eq!((events.len(), &end[0]), (20, &json!("EOSE")));
    let evicted = stand.counter("answer_evicted");
    eprintln!("N2b: closed for the honest one: {evicted}; {}", stand.relay.counters().line());
    assert!((1..=19).contains(&evicted), "{evicted}");
    assert_eq!(stand.counter("closed_busy"), 0);
    drop(attackers);
    stand.stop().await;
}

// ---- a restart under clients that come back ----

/// A client of `ip` that asks `reqs` REQs of `filter` and reads nothing.
async fn asker(addr: SocketAddr, ip: &str, reqs: usize, filter: &Value) -> WebSocketStream<TcpStream> {
    // A small receive buffer: what it does not read stays in the relay.
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(4096).unwrap();
    let tcp = sock.connect(addr).await.unwrap();
    let mut req = format!("ws://{HOST}/?key={APP_KEY}").into_client_request().unwrap();
    req.headers_mut().insert("x-real-ip", ip.parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::client_async(req, tcp).await.unwrap();
    for i in 0..reqs {
        ws.send(Message::text(json!(["REQ", format!("s{i}"), filter]).to_string())).await.unwrap();
    }
    ws
}

/// A client as the app after a restart: it asks `reqs` REQs and reads to
/// their EOSEs; closed (or silent for `quiet`), it comes back `back` later
/// and asks them all again. The tries it took.
async fn comes_back(addr: SocketAddr, ip: String, reqs: usize, filter: Value, quiet: Duration, back: Duration) -> usize {
    for tries in 1.. {
        let mut ws = asker(addr, &ip, reqs, &filter).await;
        let mut eoses = 0;
        loop {
            match tokio::time::timeout(quiet, ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    if v[0] == "EOSE" {
                        eoses += 1;
                        if eoses == reqs {
                            return tries;
                        }
                    }
                }
                Ok(Some(Ok(_))) => {}
                _ => break,
            }
        }
        drop(ws);
        tokio::time::sleep(back).await;
    }
    unreachable!()
}

/// What the relay holds of connections and of the room of the answers
/// falls to `open` connections (and no room, when none) within `within`.
async fn gives_back(stand: &Stand, open: usize, within: Duration, what: &str) {
    let until = tokio::time::Instant::now() + within;
    loop {
        let (conns, held) = (stand.relay.conn_count(), stand.relay.answer_bytes_held());
        if conns == open && (open > 0 || held == (0, 0)) {
            return;
        }
        if tokio::time::Instant::now() >= until {
            panic!("{what}: {conns} connections ({open} open) and {held:?} bytes of room held; {}", stand.relay.counters().line());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The settings of the restart: a room of 1 MiB, pages of 64 KiB and no
/// small pages, so a connection that asks waits for the room of others.
fn restart_vars(d: &std::path::Path) -> Vec<(String, String)> {
    crowd_vars(
        d,
        &[
            ("VRELAY_SUBS_ANSWER_BYTES", "1048576"),
            ("VRELAY_SUBS_ANSWER_ADDR_BYTES", "524288"),
            ("VRELAY_SUBS_ANSWER_CONN_BYTES", "262144"),
            ("VRELAY_SUBS_ANSWER_PAGE_BYTES", "65536"),
            ("VRELAY_SUBS_ANSWER_SMALL_BYTES", "0"),
            ("VRELAY_LIMITS_MAX_EVENT_BYTES", "65536"),
        ],
    )
}

/// The capacity test of a server of production size: 20 000 clients that
/// come back 7–13 s after any close, `systemctl restart vrelay`: 18 000
/// connected again and about 220 ever had their EOSEs, for minutes, with
/// the store, NATS and the host idle; the room of the answers full, and
/// 7 618 connections counted with no socket open. A connection whose ninth
/// REQ waited for one of its eight answers was not read meanwhile, so the
/// end of its socket was not seen while its answers waited (for room, for a
/// turn of the store), and it held its places, its subscriptions and what
/// it had of the room until they ended. Here the store answers in 8 s; a
/// client asks 12 REQs and drops its socket: its connection, its answers
/// and their room are gone at once, not when the reads end.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_whose_answers_wait_ends_with_its_socket() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(restart_vars(&d)).unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 50, 600).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::from_secs(8) }), mem).await;
    let filter = json!({"kinds": [1], "authors": [author.public_key().to_hex()]});
    let gone = asker(stand.addr, "10.7.1.1", 12, &filter).await;
    let until = tokio::time::Instant::now() + WAIT;
    while stand.relay.answer_bytes_held() == (0, 0) {
        assert!(tokio::time::Instant::now() < until, "its answers take their room");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(gone);
    gives_back(&stand, 0, Duration::from_secs(3), "the socket dropped").await;
    stand.stop().await;
}

/// The same restart, the clients coming back as the app does: 60 drop
/// their sockets while their answers wait, then 40 come back and ask
/// again; each has its EOSEs, and the relay holds nothing after.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_under_clients_that_come_back_converges() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let (stand, filter) = crowd_stand(Config::load_from(restart_vars(&d)).unwrap()).await;
    let mut gone = Vec::new();
    for i in 0..60 {
        gone.push(asker(stand.addr, &format!("10.7.0.{}", i % 20), 12, &filter).await);
    }
    drop(gone);
    gives_back(&stand, 0, Duration::from_secs(5), "the sockets dropped").await;
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..40 {
        tasks.spawn(comes_back(stand.addr, format!("10.8.0.{}", i % 20), 12, filter.clone(), Duration::from_secs(3), Duration::from_millis(300)));
    }
    let mut tries = Vec::new();
    while let Some(r) = tokio::time::timeout(WAIT * 6, tasks.join_next()).await.expect("every client had its EOSEs") {
        tries.push(r.unwrap());
    }
    eprintln!("40 clients that come back: tries {tries:?}; {}", stand.relay.counters().line());
    gives_back(&stand, 0, Duration::from_secs(5), "the clients done").await;
    stand.stop().await;
}

/// A stored answer that waits for its turn of the store past
/// `SUBS_READ_WAIT_MS` goes on waiting: the turns are a queue, not a store
/// that cannot answer (a capacity test of a restart: 52 653 closes `1013`,
/// each a client that came back 7–13 s later and asked everything again).
/// Here two turns, reads of 500 ms and a wait of 300 ms: every client has
/// its EOSEs and none is closed.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_that_waits_for_its_turn_is_not_closed() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(vars(
        &d,
        &[("VRELAY_SUBS_READ_CONCURRENCY", "2"), ("VRELAY_SUBS_READ_CONCURRENCY_FLOOR", "2"), ("VRELAY_SUBS_READ_WAIT_MS", "300")],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 5, 100).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::from_millis(500) }), mem).await;
    let filter = json!({"kinds": [1], "authors": [author.public_key().to_hex()]});
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..6 {
        tasks.spawn(comes_back(stand.addr, format!("10.9.0.{i}"), 2, filter.clone(), WAIT, Duration::from_millis(100)));
    }
    let mut tries = Vec::new();
    while let Some(r) = tasks.join_next().await {
        tries.push(r.unwrap());
    }
    assert_eq!(tries, vec![1; 6], "each had its EOSEs at its first try");
    assert_eq!(stand.counter("closed_busy"), 0);
    assert!(stand.counter("read_waited") > 0, "some waited past SUBS_READ_WAIT_MS: {}", stand.relay.counters().line());
    stand.stop().await;
}

/// The restart storm on a server of production size, with the connection
/// fix: 19 390 connections back in 48 s and about 300 ever ready for six
/// minutes, the room of the answers and its small pages full from +20 s,
/// the read limit at its floor with an idle store, serve burning two cores
/// to send 0.3 MB/s and growing to its MemoryMax. Pages read ahead of their
/// answer's turn took the room (and every small page) while the answers
/// whose turn it was, which alone could send and give it back, waited for
/// it. Here at a small scale: a room of 1 MiB with eight small pages, two
/// to eight turns of a store that answers in 20 ms, 60 clients of 20
/// addresses asking 9 REQs each and coming back as the app does when they
/// hear nothing for 3 s. Every client has its EOSEs, the read limit climbs
/// off its floor, and nothing is held after.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_storm_is_bounded_by_the_store_not_by_its_budgets() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let mut v = restart_vars(&d);
    v.retain(|(k, _)| k != "VRELAY_SUBS_ANSWER_SMALL_BYTES");
    for (k, val) in [
        ("VRELAY_SUBS_ANSWER_SMALL_BYTES", "16384"),
        ("VRELAY_SUBS_ANSWER_SMALL_AT_ONCE", "8"),
        ("VRELAY_SUBS_READ_CONCURRENCY", "8"),
        ("VRELAY_SUBS_READ_CONCURRENCY_FLOOR", "2"),
        ("VRELAY_STORE_LIMIT_LATENCY_MS", "200"),
    ] {
        v.push((k.into(), val.into()));
    }
    let config = Config::load_from(v).unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 100, 2000).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::from_millis(20) }), mem).await;
    let filter = json!({"kinds": [1], "authors": [author.public_key().to_hex()]});
    // 540 answers of one page of 20 ms at two turns at least: 5.4 s of the
    // store; the bound is many times that.
    // Meanwhile new connections come all the time, ask their 9 and go a
    // second later, as clients reconnect after a restart.
    let churn = tokio::spawn({
        let (addr, filter) = (stand.addr, filter.clone());
        async move {
            for n in 0..usize::MAX {
                let ws = asker(addr, &format!("10.13.0.{}", n % 50), 9, &filter).await;
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    drop(ws);
                });
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    });
    let started = tokio::time::Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..60 {
        tasks.spawn(comes_back(stand.addr, format!("10.11.0.{}", i % 20), 9, filter.clone(), Duration::from_secs(3), Duration::from_millis(300)));
    }
    let mut tries = Vec::new();
    while let Some(r) = tokio::time::timeout_at(started + WAIT + WAIT / 2, tasks.join_next()).await.unwrap_or_else(|_| {
        panic!("not every client had its EOSEs in {:?}: {:?}; {}", started.elapsed(), stand.relay.answer_bytes_held(), stand.relay.counters().line())
    }) {
        tries.push(r.unwrap());
    }
    churn.abort();
    let limit = stand.relay.reads_limit();
    eprintln!("the storm: {:?} for 60 clients of 9 REQs, tries {tries:?}, read limit {limit:?}; {}", started.elapsed(), stand.relay.counters().line());
    assert!(limit.limit > 2, "the read limit climbs off its floor with a store that answers in time: {limit:?}");
    gives_back(&stand, 0, Duration::from_secs(5), "the clients done").await;
    stand.stop().await;
}

/// A measurement (run by hand, `--ignored --nocapture`): the restart storm
/// with many addresses, many holders of small pages and a short look of
/// the waiters, to see the cost of waiting for room grow with them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement: run by hand"]
async fn measure_a_restart_storm_of_many_addresses() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let mut v = restart_vars(&d);
    v.retain(|(k, _)| k != "VRELAY_SUBS_ANSWER_SMALL_BYTES" && k != "VRELAY_LIMITS_MAX_EVENT_BYTES");
    for (k, val) in [
        ("VRELAY_LIMITS_MAX_EVENT_BYTES", "2048"),
        ("VRELAY_SUBS_ANSWER_SMALL_BYTES", "2048"),
        ("VRELAY_SUBS_ANSWER_SMALL_AT_ONCE", "256"),
        ("VRELAY_SUBS_ANSWER_STUCK_MS", "1000"),
        ("VRELAY_SUBS_READ_CONCURRENCY", "64"),
        ("VRELAY_SUBS_READ_CONCURRENCY_FLOOR", "2"),
        ("VRELAY_STORE_LIMIT_LATENCY_MS", "200"),
        ("VRELAY_NET_IP_MAX_CONNECTIONS", "1000"),
    ] {
        v.push((k.into(), val.into()));
    }
    let config = Config::load_from(v).unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 20, 600).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::from_millis(20) }), mem).await;
    let filter = json!({"kinds": [1], "authors": [author.public_key().to_hex()]});
    let started = tokio::time::Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..400 {
        tasks.spawn(comes_back(stand.addr, format!("10.12.{}.{}", i / 200, i % 200), 9, filter.clone(), Duration::from_secs(2), Duration::from_millis(200)));
    }
    let mut tries = 0;
    while let Some(r) = tokio::time::timeout(WAIT * 6, tasks.join_next()).await.unwrap_or_else(|_| {
        panic!("MEASURE not done in {:?}: {:?}; {}", started.elapsed(), stand.relay.answer_bytes_held(), stand.relay.counters().line())
    }) {
        tries += r.unwrap();
    }
    eprintln!("MEASURE the storm of 400 addresses: {:?}, {tries} tries, read limit {:?}", started.elapsed(), stand.relay.reads_limit());
    stand.stop().await;
}

/// The capacity test of a restart under 20 000 clients: the answers made at
/// once, 131 000 (every connection's eight places), each a future of
/// 5.75 KB on the heap: 756 MB of serve's 2.86 GB at the recovery, its
/// MemoryMax. An answer that waits for its turn among the process's
/// (`SUBS_ANSWERS_LIVE`) costs its filters and a small task. Here 100
/// connections ask 9 REQs each of a store that answers in 4 s with two
/// turns: the heap grows by a little per REQ, not by an answer each.
#[tokio::test(flavor = "multi_thread")]
async fn answers_that_cannot_run_yet_cost_little() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(crowd_vars(
        &d,
        &[
            ("VRELAY_SUBS_READ_CONCURRENCY", "2"),
            ("VRELAY_SUBS_READ_CONCURRENCY_FLOOR", "2"),
            ("VRELAY_SUBS_ANSWERS_LIVE", "16"),
            ("VRELAY_REGION_SECOND_LOOK_MS", "0"),
        ],
    ))
    .unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 5, 100).await;
    let stand = Stand::start(config, Arc::new(Copying { inner: store, takes: Duration::from_secs(4) }), mem).await;
    let mut conns = Vec::new();
    for i in 0..100 {
        conns.push(asker(stand.addr, &format!("10.14.0.{}", i % 50), 0, &Value::Null).await);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let base = mark();
    for (n, ws) in conns.iter_mut().enumerate() {
        for i in 0..9 {
            let f = json!({"kinds": [1], "authors": [author.public_key().to_hex()], "#c": [format!("big-{n}-{i}")]});
            ws.send(Message::text(json!(["REQ", format!("s{i}"), f]).to_string())).await.unwrap();
        }
    }
    let until = tokio::time::Instant::now() + WAIT;
    while stand.counter("reqs") < 900 {
        assert!(tokio::time::Instant::now() < until, "the REQs are taken: {}", stand.counter("reqs"));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let per_req = HELD.load(Ordering::Relaxed).saturating_sub(base) / 900;
    eprintln!("900 REQs waiting: {per_req} bytes of the heap a REQ; {}", stand.relay.counters().line());
    assert!(per_req < 4096, "a waiting REQ costs {per_req} bytes, an answer made");
    drop(conns);
    stand.stop().await;
}

/// The capacity test at steady state, 10 000 clients: 14.6 KB of heap a
/// connection in the cells of the tasks spawned for its REQs, about 17 a
/// connection still alive after their EOSEs, kept by their handles (and a
/// second look parked in each with the whole answer). A finished answer
/// leaves its subscription and nothing more. Here 200 connections ask 9
/// REQs each, read their EOSEs, and the second looks end: what the heap
/// holds a connection beyond its subscriptions is small.
#[tokio::test(flavor = "multi_thread")]
async fn a_finished_answer_leaves_nothing_but_its_subscription() {
    let _serial = SERIAL.lock().await;
    let d = dir();
    let config = Config::load_from(crowd_vars(&d, &[("VRELAY_REGION_SECOND_LOOK_MS", "200"), ("VRELAY_REGION_CATCHUP_DELAY_MS", "50")])).unwrap();
    let (mem, store) = memory(&config);
    let author = Keys::generate();
    stored_events(&store, &author, 5, 100).await;
    let stand = Stand::start(config, store, mem).await;
    let mut conns = Vec::new();
    for i in 0..200 {
        conns.push(asker(stand.addr, &format!("10.15.0.{}", i % 50), 0, &Value::Null).await);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Their subscriptions alone, asked and closed: what a subscription costs.
    let base = HELD.load(Ordering::Relaxed);
    for (n, ws) in conns.iter_mut().enumerate() {
        for i in 0..9 {
            let f = json!({"kinds": [1], "#c": [format!("steady-{n}-{i}")]});
            ws.send(Message::text(json!(["REQ", format!("s{i}"), f]).to_string())).await.unwrap();
        }
    }
    for ws in conns.iter_mut() {
        let mut eoses = 0;
        while eoses < 9 {
            if let Some(Ok(Message::Text(t))) = ws.next().await {
                if t.as_str().starts_with("[\"EOSE\"") {
                    eoses += 1;
                }
            }
        }
    }
    // The second looks (200 ms, and 50 ms more) are over.
    let until = tokio::time::Instant::now() + WAIT;
    while stand.counter("second_looks") < 1800 {
        assert!(tokio::time::Instant::now() < until, "the second looks run: {}", stand.counter("second_looks"));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(1000)).await;
    let per_conn = HELD.load(Ordering::Relaxed).saturating_sub(base) / 200;
    eprintln!("200 connections of 9 subscriptions after their answers: {per_conn} bytes of the heap a connection");
    // 0e176d667: 20 326 (the ended tasks kept by their handles); now about
    // 12 700, its nine subscriptions (filters, index, keys of the bus).
    assert!(per_conn < 16 * 1024, "{per_conn} bytes a connection after its answers ended");
    drop(conns);
    stand.stop().await;
}
