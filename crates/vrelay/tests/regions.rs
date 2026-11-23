// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! A cut of the link between two regions (spec/cluster.md 2.6, change 7):
//! `eu` and `us` in one process, each a `serve` and a writer on a bus in
//! memory and a datacenter of its own. The buses are linked as the leaf
//! link joins two NATS (live events and beats cross while it is up); the
//! datacenters copy each write to the other while their link is up and keep
//! a hint of it while it is not, replayed when the test says (Cassandra's
//! hints come later than the link).
//!
//! - a live subscriber in `us` gets every event `eu` took during the cut,
//!   once, after the beats come back, also one the app sent to both;
//! - a REQ within `REGION_SETTLE_SECS` of the end is answered with what
//!   `eu`'s datacenter has and this one does not yet, and after it not;
//! - `eu`'s datacenter unreadable when the beats come back: the catch-up is
//!   tried again and sends when it can be read, no client closed;
//! - more events of the cut than the limit of a filter: every one comes;
//! - a gap open again: no round across it, and what an earlier try sent a
//!   subscriber is not sent again by the next;
//! - one region publishes no beat, judges none and reads no other
//!   datacenter.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use nostr::prelude::*;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use vrelay::Serve;
use vrelay_bus::memory::{Link, MemoryBus};
use vrelay_bus::{Bus, Settings as BusSettings};
use vrelay_config::{Config, Live};
use vrelay_proto::{EventId, Filter};
use vrelay_store::memory::MemoryStore;
use vrelay_store::{Doomed, Keep, Put, Queued, Store, StoreError};

const APP_KEY: &str = "app-key-of-the-tests";
const HOST: &str = "relay.test";
const WAIT: Duration = Duration::from_secs(10);

/// The settings of region `r` (its peer `peer`; none: one region).
fn vars(r: Option<(&str, &str)>, more: &[(&str, &str)]) -> Vec<(String, String)> {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-regions-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("app.key"), APP_KEY).unwrap();
    let mut v: Vec<(String, String)> = [
        ("VRELAY_ENV_FILE", d.join("none.env").display().to_string()),
        ("VRELAY_NET_LISTEN", "127.0.0.1:0".into()),
        ("VRELAY_NET_HTTP_LISTEN", "127.0.0.2:0".into()),
        ("VRELAY_STATS_LISTEN", String::new()),
        ("VRELAY_GATE_APP_KEY_FILE", d.join("app.key").display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", HOST.into()),
        ("VRELAY_BUS_PARTITIONS", "2".into()),
        ("VRELAY_WRITE_CONCURRENCY", "16".into()),
        ("VRELAY_SUBS_SHARDS", "16".into()),
        ("VRELAY_PRESENCE_SHARDS", "4".into()),
        ("VRELAY_SUBS_GAP_MARGIN_SECS", "1".into()),
        ("VRELAY_REGION_BEAT_MS", "50".into()),
        ("VRELAY_REGION_SILENCE_MS", "300".into()),
        ("VRELAY_REGION_CATCHUP_RETRY_FIRST_MS", "100".into()),
        ("VRELAY_REGION_CATCHUP_RETRY_MAX_MS", "400".into()),
        ("VRELAY_REGION_CATCHUP_DELAY_MS", "50".into()),
        ("VRELAY_REGION_SECOND_LOOK_MS", "200".into()),
    ]
    .into_iter()
    .map(|(k, val)| (k.to_string(), val))
    .collect();
    if let Some((r, peer)) = r {
        let up = r.to_ascii_uppercase();
        v.extend(
            [
                ("VRELAY_BUS_QUEUE_PREFIX", format!("vrelay.{r}.write")),
                ("VRELAY_BUS_ACK_PREFIX", format!("vrelay.{r}.ack")),
                ("VRELAY_BUS_STREAM", format!("VRELAY_WRITE_{up}")),
                ("VRELAY_PRESENCE_SUBJECT_PREFIX", format!("vrelay.{r}.presence")),
                ("VRELAY_PRESENCE_STREAM", format!("VRELAY_PRESENCE_{up}")),
                ("VRELAY_REGION_NAME", r.into()),
                ("VRELAY_REGION_PEERS", peer.into()),
                ("VRELAY_REGION_OUT_STREAM", format!("VRELAY_OUT_{up}")),
                ("VRELAY_REGION_IN_STREAM", format!("VRELAY_IN_{up}")),
                ("VRELAY_REGION_OUT_PREFIX", format!("vrelay.{r}.out")),
            ]
            .into_iter()
            .map(|(k, val)| (k.to_string(), val)),
        );
    }
    for (k, val) in more {
        v.retain(|(n, _)| n != k);
        v.push((k.to_string(), val.to_string()));
    }
    v
}

// ---- two datacenters ----

/// What the two datacenters share: the link between them, and the writes
/// it did not carry yet.
#[derive(Default)]
struct Ocean {
    /// The link is cut: writes are hinted, the other datacenter not read.
    cut: AtomicBool,
    /// The copies are late (hinted), the other datacenter still read.
    late: AtomicBool,
    /// A write of one datacenter for the other, not yet replayed.
    hints: Mutex<Vec<(Arc<MemoryStore>, Hint)>>,
}

enum Hint {
    Put(vrelay_proto::Event, Keep, Queued),
    Delete(vrelay_proto::Event),
}

impl Ocean {
    /// The hints replayed, as Cassandra does after the link is back.
    async fn replay(&self) {
        let hints: Vec<_> = std::mem::take(&mut *self.hints.lock().unwrap());
        for (to, h) in hints {
            match h {
                Hint::Put(e, k, q) => {
                    to.put_queued(&e, k, q).await.unwrap();
                }
                Hint::Delete(e) => {
                    to.delete(&e).await.unwrap();
                }
            }
        }
    }
}

/// The datacenter of a region: its own rows, the other's for a read
/// coordinated there, every write copied to it (or hinted).
struct Dc {
    here: Arc<MemoryStore>,
    /// The other datacenter, by name.
    other: Mutex<Option<(String, Arc<MemoryStore>)>>,
    ocean: Arc<Ocean>,
    /// Reads of the other datacenter asked.
    remote_reads: AtomicUsize,
    /// The other datacenter does not answer from here, the link up or not.
    other_down: AtomicBool,
    /// `Some(n)`: `n` more reads of the other datacenter answer, then none.
    budget: Mutex<Option<usize>>,
    /// Each read of the other datacenter answers this much later (ms): an
    /// ocean, and a store busy after a heal.
    remote_delay_ms: std::sync::atomic::AtomicU64,
    /// Each write of an event here is made this much later (ms): the queue
    /// took it, the writer is behind.
    put_delay_ms: std::sync::atomic::AtomicU64,
    /// Reads here by arrival (the catch-ups of the live bus), and the time
    /// each takes (ms): a page of a busy store.
    arrived_reads: AtomicUsize,
    read_delay_ms: std::sync::atomic::AtomicU64,
    /// Each stored answer here waits this long before it reads (ms).
    query_delay_ms: std::sync::atomic::AtomicU64,
    /// `Some(n)`: `n` more reads here by arrival answer, then none.
    arrived_budget: Mutex<Option<usize>>,
}

impl Dc {
    fn new(ocean: Arc<Ocean>) -> Arc<Dc> {
        Arc::new(Dc {
            here: Arc::new(MemoryStore::new()),
            other: Mutex::new(None),
            ocean,
            remote_reads: AtomicUsize::new(0),
            other_down: AtomicBool::new(false),
            budget: Mutex::new(None),
            remote_delay_ms: std::sync::atomic::AtomicU64::new(0),
            put_delay_ms: std::sync::atomic::AtomicU64::new(0),
            arrived_reads: AtomicUsize::new(0),
            read_delay_ms: std::sync::atomic::AtomicU64::new(0),
            query_delay_ms: std::sync::atomic::AtomicU64::new(0),
            arrived_budget: Mutex::new(None),
        })
    }

    /// The wait of a read of the other datacenter.
    async fn across(&self) {
        let ms = self.remote_delay_ms.load(Ordering::SeqCst);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }

    /// The wait of a write: the writer behind.
    async fn behind(&self) {
        let ms = self.put_delay_ms.load(Ordering::SeqCst);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }

    fn pair(a: &Dc, name_a: &str, b: &Dc, name_b: &str) {
        *a.other.lock().unwrap() = Some((name_b.into(), b.here.clone()));
        *b.other.lock().unwrap() = Some((name_a.into(), a.here.clone()));
    }

    async fn copy(&self, h: Hint) {
        let Some((_, to)) = self.other.lock().unwrap().clone() else { return };
        if self.ocean.cut.load(Ordering::SeqCst) || self.ocean.late.load(Ordering::SeqCst) {
            self.ocean.hints.lock().unwrap().push((to, h));
            return;
        }
        match h {
            Hint::Put(e, k, q) => {
                to.put_queued(&e, k, q).await.unwrap();
            }
            Hint::Delete(e) => {
                to.delete(&e).await.unwrap();
            }
        }
    }

    /// The other datacenter, for a read coordinated there.
    fn there(&self, dc: &str) -> Result<Arc<MemoryStore>, StoreError> {
        self.remote_reads.fetch_add(1, Ordering::SeqCst);
        let Some((name, store)) = self.other.lock().unwrap().clone().filter(|(n, _)| n == dc) else {
            return Err(StoreError::Settings(format!("no datacenter {dc}")));
        };
        let spent = self.budget.lock().unwrap().as_mut().is_some_and(|n| match n.checked_sub(1) {
            Some(left) => {
                *n = left;
                false
            }
            None => true,
        });
        if self.ocean.cut.load(Ordering::SeqCst) || self.other_down.load(Ordering::SeqCst) || spent {
            return Err(StoreError::Unavailable(format!("{name}: no node answered")));
        }
        Ok(store)
    }
}

#[async_trait]
impl Store for Dc {
    async fn put(&self, e: &vrelay_proto::Event, keep: Keep) -> Result<Put, StoreError> {
        self.behind().await;
        let p = self.here.put(e, keep).await?;
        let q = Queued { first: false, at_us: i64::try_from(vrelay_bus::unix_ms() * 1000).unwrap() };
        self.copy(Hint::Put(e.clone(), keep, q)).await;
        Ok(p)
    }
    async fn put_queued(&self, e: &vrelay_proto::Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        self.behind().await;
        let p = self.here.put_queued(e, keep, q).await?;
        self.copy(Hint::Put(e.clone(), keep, q)).await;
        Ok(p)
    }
    async fn deletes(&self, by: &vrelay_proto::Event) -> Result<Vec<Doomed>, StoreError> {
        self.here.deletes(by).await
    }
    async fn delete(&self, by: &vrelay_proto::Event) -> Result<u32, StoreError> {
        let n = self.here.delete(by).await?;
        self.copy(Hint::Delete(by.clone())).await;
        Ok(n)
    }
    async fn query(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        let ms = self.query_delay_ms.load(Ordering::SeqCst);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        self.here.query(f, cap, now).await
    }
    async fn query_arrived(&self, f: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        self.arrived_reads.fetch_add(1, Ordering::SeqCst);
        let spent = self.arrived_budget.lock().unwrap().as_mut().is_some_and(|n| match n.checked_sub(1) {
            Some(left) => {
                *n = left;
                false
            }
            None => true,
        });
        if spent {
            return Err(StoreError::Unavailable("this datacenter: no node answered".into()));
        }
        let ms = self.read_delay_ms.load(Ordering::SeqCst);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        self.here.query_arrived(f, cap, now, since_us).await
    }
    async fn query_in(&self, dc: &str, f: &Filter, cap: usize, now: u64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        let there = self.there(dc)?;
        self.across().await;
        there.query(f, cap, now).await
    }
    async fn query_arrived_in(&self, dc: &str, f: &Filter, cap: usize, now: u64, since_us: i64) -> Result<Vec<vrelay_proto::Event>, StoreError> {
        let there = self.there(dc)?;
        self.across().await;
        there.query_arrived(f, cap, now, since_us).await
    }
    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.here.items(f, cap, now).await
    }
    async fn ready(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

// ---- a region: serve and a writer ----

struct Region {
    addr: SocketAddr,
    relay: Arc<vrelay::Relay>,
    dc: Arc<Dc>,
    bus: Arc<MemoryBus>,
    stops: Vec<oneshot::Sender<()>>,
}

impl Region {
    /// `serve` and a writer of `config` on `dc` and `bus` (linked first).
    async fn start(config: Config, dc: Arc<Dc>, bus: Arc<MemoryBus>) -> Region {
        let live = Arc::new(Live::new(config.clone()));
        let store: Arc<dyn Store> = dc.clone();
        let b: Arc<dyn Bus> = bus.clone();
        let serve = Serve::bind(live, store.clone(), b.clone()).await.expect("bound");
        let (addr, relay) = (serve.ws_addrs()[0], serve.relay());
        let (stop, rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            serve
                .run(async move {
                    let _ = rx.await;
                })
                .await;
        });
        let (wstop, wrx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            vrelay_writer::run(&config, store, b, async move {
                let _ = wrx.await;
            })
            .await
            .unwrap();
        });
        Region { addr, relay, dc, bus, stops: vec![stop, wstop] }
    }

    fn counter(&self, name: &str) -> u64 {
        let line = self.relay.counters().line();
        line.split(' ').find_map(|kv| kv.strip_prefix(&format!("{name}="))).and_then(|v| v.parse().ok()).unwrap_or(0)
    }

    /// Waits until the counter `name` is at least `n`.
    async fn counter_reaches(&self, name: &str, n: u64) {
        let end = tokio::time::Instant::now() + WAIT;
        while self.counter(name) < n {
            assert!(tokio::time::Instant::now() < end, "{name} reaches {n}: {}", self.relay.counters().line());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn stop(self) {
        for s in self.stops {
            let _ = s.send(());
        }
    }
}

/// `eu` and `us`, their buses linked and their datacenters paired.
async fn two_regions(more: &[(&str, &str)]) -> (Region, Region, Link, Arc<Ocean>) {
    let ocean = Arc::new(Ocean::default());
    let ce = Config::load_from(vars(Some(("eu", "us")), more)).unwrap();
    let cu = Config::load_from(vars(Some(("us", "eu")), more)).unwrap();
    let (be, bu) = (Arc::new(MemoryBus::new(&BusSettings::from_config(&ce))), Arc::new(MemoryBus::new(&BusSettings::from_config(&cu))));
    let link = MemoryBus::link(&be, "eu", &bu, "us");
    let (de, du) = (Dc::new(ocean.clone()), Dc::new(ocean.clone()));
    Dc::pair(&de, "eu", &du, "us");
    let eu = Region::start(ce, de, be).await;
    let us = Region::start(cu, du, bu).await;
    (eu, us, link, ocean)
}

// ---- the clients ----

struct Client {
    ws: WebSocketStream<TcpStream>,
}

impl Client {
    async fn signed(addr: SocketAddr, keys: &Keys) -> Client {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let req = format!("ws://{HOST}/?key={APP_KEY}").into_client_request().unwrap();
        let (ws, _) = tokio_tungstenite::client_async(req, tcp).await.unwrap();
        let mut c = Client { ws };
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

    async fn ok(&mut self, ev: &nostr::prelude::Event) {
        self.send(json!(["EVENT", ev])).await;
        let id = ev.id.to_hex();
        let (_, v) = self.until(|v| v[0] == "OK" && v[1] == id.as_str()).await;
        assert_eq!(v[2], true, "{v}");
    }

    /// Every frame for `wait`, the relay never closing.
    async fn drain(&mut self, wait: Duration) -> Vec<Value> {
        let end = tokio::time::Instant::now() + wait;
        let mut out = Vec::new();
        loop {
            match self.frame(end.saturating_duration_since(tokio::time::Instant::now())).await {
                Ok(Some(v)) => out.push(v),
                Ok(None) => return out,
                Err(code) => panic!("the relay closed the connection: {code:?}"),
            }
        }
    }

    /// The ids of the events of `sub` among `frames`, each as often as it came.
    fn ids(frames: &[Value], sub: &str) -> Vec<String> {
        frames.iter().filter(|v| v[0] == "EVENT" && v[1] == sub).map(|v| v[2]["id"].as_str().unwrap().to_string()).collect()
    }

    /// The stored answer of a REQ: the ids before its EOSE.
    async fn stored(&mut self, sub: &str, filter: Value) -> Vec<String> {
        self.send(json!(["REQ", sub, filter])).await;
        let (got, _) = self.until(|v| v[0] == "EOSE" && v[1] == sub).await;
        Client::ids(&got, sub)
    }
}

fn now() -> u64 {
    Timestamp::now().as_secs()
}

fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> nostr::prelude::Event {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap()
}

fn set(ids: &[String]) -> HashSet<String> {
    ids.iter().cloned().collect()
}

/// What the cut of the tests leaves: a subscriber in `us` that had `e0`
/// live, the events `eu` took during the cut (`missed`), and one the app
/// sent to both regions (`both`, heard live in `us`).
struct Cut {
    eu: Region,
    us: Region,
    link: Link,
    ocean: Arc<Ocean>,
    sub: Client,
    tag: String,
    e0: String,
    missed: HashSet<String>,
    both: String,
}

/// The cut of the NATS link and of the datacenters' link, `eu` taking
/// events meanwhile (one before the gap was seen, two after), and one the
/// app sent to both. The links stay cut.
async fn cut(more: &[(&str, &str)]) -> Cut {
    let (eu, us, link, ocean) = two_regions(more).await;
    let (alice, bob) = (Keys::generate(), Keys::generate());
    let mut a_eu = Client::signed(eu.addr, &alice).await;
    let mut a_us = Client::signed(us.addr, &alice).await;
    let mut sub = Client::signed(us.addr, &bob).await;
    let tag = Keys::generate().public_key().to_hex()[..12].to_string();
    assert!(sub.stored("t", json!({"kinds":[1],"#c":[tag]})).await.is_empty());
    // Live across the link, before the cut.
    let e0 = event(&alice, 1, &[&["c", &tag]], "before", now());
    a_eu.ok(&e0).await;
    let (_, v) = sub.until(|v| v[0] == "EVENT").await;
    assert_eq!(v[2]["id"], e0.id.to_hex(), "live from eu");
    us.counter_reaches("region_gaps_opened", 0).await;
    assert!(us.bus.beats_published() > 0 && eu.bus.beats_published() > 0, "each serve beats");

    link.cut();
    ocean.cut.store(true, Ordering::SeqCst);
    let mut missed = HashSet::new();
    let e1 = event(&alice, 1, &[&["c", &tag]], "cut, before the gap is seen", now());
    a_eu.ok(&e1).await;
    missed.insert(e1.id.to_hex());
    us.counter_reaches("region_gaps_opened", 1).await;
    for i in 0..2 {
        let e = event(&alice, 1, &[&["c", &tag]], &format!("during the gap {i}"), now());
        a_eu.ok(&e).await;
        missed.insert(e.id.to_hex());
    }
    // The app sends to both regions: heard live in us at once.
    let both = event(&alice, 1, &[&["c", &tag]], "to both", now());
    a_eu.ok(&both).await;
    a_us.ok(&both).await;
    // Waited for by its id, not for a time (a drain of 300 ms raced the live
    // copy on a busy machine): nothing of eu came before it.
    let both_id = both.id.to_hex();
    let (before, _) = sub.until(|v| v[0] == "EVENT" && v[1] == "t" && v[2]["id"] == both_id.as_str()).await;
    assert!(Client::ids(&before, "t").is_empty(), "of the cut, only what us took itself came live: {before:?}");
    assert_eq!(us.counter("region_gaps_closed"), 0);
    Cut { eu, us, link, ocean, sub, tag, e0: e0.id.to_hex(), missed, both: both.id.to_hex() }
}

#[tokio::test(flavor = "multi_thread")]
async fn after_a_cut_every_event_of_the_other_region_reaches_a_live_subscriber_once() {
    let Cut { eu, us, link, ocean, mut sub, tag, missed, .. } = cut(&[]).await;
    // The links back; the hints not yet replayed.
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_gaps_closed", 1).await;
    let mut got = Vec::new();
    while got.len() < missed.len() {
        match sub.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
            Ok(Some(v)) => panic!("only events after the gap: {v}"),
            Ok(None) => panic!("{} of {} events came", got.len(), missed.len()),
            Err(code) => panic!("closed ({code:?})"),
        }
    }
    let more = sub.drain(Duration::from_millis(500)).await;
    assert!(more.is_empty(), "nothing twice, nothing it had (the one sent to both, the one before): {more:?}");
    assert_eq!(set(&got).len(), got.len(), "each once");
    assert_eq!(set(&got), missed, "every event of eu of the cut");
    us.counter_reaches("region_rounds", 1).await;
    assert_eq!(us.counter("region_sent"), missed.len() as u64);
    assert_eq!(us.counter("region_rounds_failed"), 0);
    // The hints replayed: nothing comes again.
    ocean.replay().await;
    assert!(sub.drain(Duration::from_millis(300)).await.is_empty());
    // A live connection still.
    sub.stored("after", json!({"kinds":[1],"#c":[tag],"limit":1})).await;
    eprintln!("us after the cut: {}", us.relay.counters().line());
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_req_within_the_settle_is_answered_with_the_other_datacenter_too() {
    let Cut { eu, us, link, ocean, mut sub, tag, e0, missed, both } = cut(&[("VRELAY_REGION_SETTLE_SECS", "2")]).await;
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_gaps_closed", 1).await;
    let closed = tokio::time::Instant::now();
    let filter = json!({"kinds":[1],"#c":[tag]});
    let mut all: HashSet<String> = missed.clone();
    all.extend([e0.clone(), both.clone()]);
    // A client that reconnects right after the cut: the hints are not in.
    let mut c = Client::signed(us.addr, &Keys::generate()).await;
    let answer = c.stored("new", filter.clone()).await;
    assert_eq!(set(&answer).len(), answer.len(), "each once: {answer:?}");
    assert_eq!(set(&answer), all, "this datacenter's and eu's, merged");
    assert!(us.counter("region_merged") >= 1);
    // Past the settle: this datacenter's answer alone, without what the
    // hints have not brought (they are replayed only below).
    tokio::time::sleep_until(closed + Duration::from_millis(2300)).await;
    let alone = c.stored("later", filter.clone()).await;
    assert_eq!(set(&alone), HashSet::from([e0.clone(), both.clone()]), "the merge ends with the settle");
    ocean.replay().await;
    let replayed = c.stored("replayed", filter).await;
    assert_eq!(set(&replayed), all, "the hints brought the rest");
    // The live subscriber had them by the catch-up.
    let caught = Client::ids(&sub.drain(Duration::from_millis(200)).await, "t");
    assert_eq!(set(&caught), missed);
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_other_datacenter_unreadable_at_first_is_caught_up_from_when_it_answers() {
    let Cut { eu, us, link, ocean, mut sub, missed, .. } = cut(&[]).await;
    // The NATS link back, the other datacenter still not answering.
    us.dc.other_down.store(true, Ordering::SeqCst);
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_gaps_closed", 1).await;
    us.counter_reaches("region_rounds_failed", 2).await;
    assert!(sub.drain(Duration::from_millis(200)).await.is_empty(), "nothing yet, and not closed");
    assert!(us.counter("region_reads_failed") >= 2);
    us.dc.other_down.store(false, Ordering::SeqCst);
    let mut got = Vec::new();
    while got.len() < missed.len() {
        match sub.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
            other => panic!("the events of the cut, once readable: {other:?} after {}", got.len()),
        }
    }
    assert!(sub.drain(Duration::from_millis(400)).await.is_empty(), "nothing twice");
    assert_eq!((set(&got).len(), set(&got)), (got.len(), missed));
    let failed = us.counter("region_rounds_failed");
    assert_eq!(us.counter("region_rounds"), failed + 1, "the round that could read was the last");
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_is_caught_up_when_the_other_datacenter_answers_slower_than_a_clients_deadline() {
    // A load test: after a heal each page of the other datacenter took
    // longer than SUBS_READ_DEADLINE_MS, and no round of the catch-up ever
    // finished. Here a read across the ocean takes 1.5 s, the deadline of a
    // client's read is 1 s.
    let Cut { eu, us, link, ocean, mut sub, missed, .. } = cut(&[("VRELAY_SUBS_READ_DEADLINE_MS", "1000")]).await;
    us.dc.remote_delay_ms.store(1500, Ordering::SeqCst);
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_gaps_closed", 1).await;
    let mut got = Vec::new();
    while got.len() < missed.len() {
        match sub.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
            other => panic!("the events of the cut from a slow datacenter: {other:?} after {}: {}", got.len(), us.relay.counters().line()),
        }
    }
    assert!(sub.drain(Duration::from_millis(400)).await.is_empty(), "nothing twice");
    assert_eq!((set(&got).len(), set(&got)), (got.len(), missed));
    assert_eq!(us.counter("region_rounds_failed"), 0, "a slow page is no failure: {}", us.relay.counters().line());
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_that_failed_midway_goes_on_from_where_it_stopped() {
    // Pages of one event (64 KiB, events of 40 KB, the largest 64 KiB): 30 pages for one
    // question; the other datacenter answers 12 reads, then none, then all.
    let pages = [("VRELAY_SUBS_ANSWER_PAGE_BYTES", "65536"), ("VRELAY_LIMITS_MAX_EVENT_BYTES", "65536"), ("VRELAY_REGION_CATCHUP_RETRY_FIRST_MS", "100"), ("VRELAY_REGION_CATCHUP_RETRY_EARLY_MAX_MS", "200")];
    let Cut { eu, us, link, ocean, mut sub, tag, mut missed, .. } = cut(&pages).await;
    let alice = Keys::generate();
    let mut a_eu = Client::signed(eu.addr, &alice).await;
    let big = "x".repeat(40_000);
    for i in 0..27 {
        let e = event(&alice, 1, &[&["c", &tag]], &format!("{i} {big}"), now());
        a_eu.ok(&e).await;
        missed.insert(e.id.to_hex());
    }
    *us.dc.budget.lock().unwrap() = Some(12);
    let before = us.dc.remote_reads.load(Ordering::SeqCst);
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_gaps_closed", 1).await;
    us.counter_reaches("region_rounds_failed", 2).await;
    *us.dc.budget.lock().unwrap() = None;
    let mut got = Vec::new();
    while got.len() < missed.len() {
        match sub.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
            other => panic!("every event of the cut: {other:?} after {}: {}", got.len(), us.relay.counters().line()),
        }
    }
    assert!(sub.drain(Duration::from_millis(400)).await.is_empty(), "nothing twice");
    assert_eq!((set(&got).len(), set(&got)), (got.len(), missed.clone()));
    // About one read a page, and a failed read a round: the 12 pages read
    // before the failure are not read again.
    let reads = us.dc.remote_reads.load(Ordering::SeqCst) - before;
    let rounds = us.counter("region_rounds") as usize;
    assert!(reads <= missed.len() + 2 + rounds, "{reads} reads of the other datacenter for {} events in {rounds} rounds", missed.len());
    eu.stop();
    us.stop();
}

/// Waits until `bus` published `n` beats more: time measured in beats.
async fn beats_pass(bus: &MemoryBus, n: u64) {
    let want = bus.beats_published() + n;
    let end = tokio::time::Instant::now() + WAIT;
    while bus.beats_published() < want {
        assert!(tokio::time::Instant::now() < end, "the beats go on");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The events of `sub` that come within `wait`, the relay never closing.
async fn events_of(c: &mut Client, sub: &str, wait: Duration) -> Vec<String> {
    Client::ids(&c.drain(wait).await, sub)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_with_more_events_than_the_limit_of_a_filter_is_caught_up_whole() {
    // A stored answer gives at most 3 a filter; the catch-up is not one.
    let Cut { eu, us, link, ocean, mut sub, tag, mut missed, .. } = cut(&[("VRELAY_LIMITS_MAX_FILTER_LIMIT", "3")]).await;
    let carol = Keys::generate();
    let mut c = Client::signed(eu.addr, &carol).await;
    for i in 0..6 {
        let e = event(&carol, 1, &[&["c", &tag]], &format!("more of the cut {i}"), now());
        c.ok(&e).await;
        missed.insert(e.id.to_hex());
    }
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_rounds", 1).await;
    let got = events_of(&mut sub, "t", Duration::from_millis(800)).await;
    assert_eq!(set(&got).len(), got.len(), "each once: {got:?}");
    assert_eq!(set(&got), missed, "all {} of the cut, not the newest 3", missed.len());
    assert_eq!(us.counter("region_capped"), 0);
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_round_runs_while_the_gap_is_open_again_and_no_event_is_sent_twice_over_the_tries() {
    let Cut { eu, us, link, ocean, mut sub, tag, missed, .. } = cut(&[]).await;
    // A second subscriber, opened during the cut: its stored answer, read
    // here, lacks what eu took.
    let mut other = Client::signed(us.addr, &Keys::generate()).await;
    // Its filter is another question (kinds 1 and 7): two questions.
    other.stored("t", json!({"kinds":[1,7],"#c":[tag]})).await;
    // The link back, but eu's datacenter answers one read only: the first
    // round sends what one question found (to both: both take it) and fails
    // on the other.
    *us.dc.budget.lock().unwrap() = Some(1);
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_rounds_failed", 1).await;
    let (first_a, first_b) = (events_of(&mut sub, "t", Duration::from_millis(200)).await, events_of(&mut other, "t", Duration::from_millis(10)).await);
    assert!(!first_a.is_empty() || !first_b.is_empty(), "the first question's events went before the round failed");
    for got in [&first_a, &first_b] {
        assert_eq!(set(got).len(), got.len(), "each once: {got:?}");
        assert!(set(got).is_subset(&missed));
    }
    // Cut again before the datacenter answers: the gap opens, and no round
    // is tried across the cut.
    link.cut();
    ocean.cut.store(true, Ordering::SeqCst);
    us.counter_reaches("region_gaps_opened", 2).await;
    // A round under way when the gap opened ends; then none for 30 beats of
    // us (1.5 s), several of the retry waits (100 to 400 ms).
    beats_pass(&us.bus, 4).await;
    let rounds = us.counter("region_rounds");
    beats_pass(&us.bus, 30).await;
    assert_eq!(us.counter("region_rounds"), rounds, "no round while the gap is open");
    let alice = Keys::generate();
    let mut a = Client::signed(eu.addr, &alice).await;
    let e4 = event(&alice, 1, &[&["c", &tag]], "the second cut", now());
    a.ok(&e4).await;
    // Both back: every subscription asked again over both gaps.
    *us.dc.budget.lock().unwrap() = None;
    ocean.cut.store(false, Ordering::SeqCst);
    link.mend();
    us.counter_reaches("region_gaps_closed", 2).await;
    us.counter_reaches("region_rounds", rounds + 1).await;
    let (then_a, then_b) = (events_of(&mut sub, "t", Duration::from_millis(800)).await, events_of(&mut other, "t", Duration::from_millis(10)).await);
    let mut all = missed.clone();
    all.insert(e4.id.to_hex());
    for (name, first, then) in [("the first", &first_a, &then_a), ("the second", &first_b, &then_b)] {
        let got: Vec<String> = first.iter().chain(then.iter()).cloned().collect();
        assert_eq!(set(&got).len(), got.len(), "{name} subscriber had each once: {first:?} then {then:?}");
        assert_eq!(set(&got), all, "{name} subscriber had every event of both cuts");
    }
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_req_gets_the_event_of_the_other_region_that_came_before_its_interest_crossed() {
    // The datacenters' copy is late (as the copy across an ocean is), the
    // NATS link up, no gap.
    let (eu, us, _link, ocean) = two_regions(&[]).await;
    let alice = Keys::generate();
    let mut a = Client::signed(eu.addr, &alice).await;
    let tag = Keys::generate().public_key().to_hex()[..12].to_string();
    ocean.cut.store(true, Ordering::SeqCst);
    // Taken in eu just before us listens to its key: nobody in us hears it
    // live, and us's datacenter has no copy of it yet.
    let e = event(&alice, 1, &[&["c", &tag]], "before the interest crossed", now());
    a.ok(&e).await;
    let mut b = Client::signed(us.addr, &Keys::generate()).await;
    assert!(b.stored("t", json!({"kinds":[1],"#c":[tag]})).await.is_empty(), "not here yet");
    ocean.cut.store(false, Ordering::SeqCst);
    ocean.replay().await;
    let got = events_of(&mut b, "t", Duration::from_millis(800)).await;
    assert_eq!(got, [e.id.to_hex()], "the second look sent it, once");
    assert_eq!(us.counter("second_look_sent"), 1);
    assert_eq!(us.counter("region_gaps_opened"), 0, "no gap: the link was up");
    // A live event after it is not sent again by a second look.
    let e2 = event(&alice, 1, &[&["c", &tag]], "live", now());
    a.ok(&e2).await;
    assert_eq!(events_of(&mut b, "t", Duration::from_millis(500)).await, [e2.id.to_hex()]);
    eu.stop();
    us.stop();
}

// ---- breaks shorter than the silence (spec/cluster.md 2.6) ----

/// A silence no test reaches: whatever is caught up below is caught up by
/// a break, never by a gap.
const NO_SILENCE: (&str, &str) = ("VRELAY_REGION_SILENCE_MS", "60000");

/// `eu` and `us` with no silence in reach, a subscriber in `eu` of a tag
/// that had one event of `us` live, and a client of `us` that publishes.
struct Blip {
    eu: Region,
    us: Region,
    link: Link,
    ocean: Arc<Ocean>,
    sub: Client,
    pubr: Client,
    keys: Keys,
    tag: String,
}

async fn blip(more: &[(&str, &str)]) -> Blip {
    let mut all = vec![NO_SILENCE];
    all.extend_from_slice(more);
    let (eu, us, link, ocean) = two_regions(&all).await;
    let keys = Keys::generate();
    let mut pubr = Client::signed(us.addr, &keys).await;
    let mut sub = Client::signed(eu.addr, &Keys::generate()).await;
    let tag = Keys::generate().public_key().to_hex()[..12].to_string();
    assert!(sub.stored("t", json!({"kinds":[1],"#c":[tag]})).await.is_empty());
    let e0 = event(&keys, 1, &[&["c", &tag]], "live before", now());
    pubr.ok(&e0).await;
    let (_, v) = sub.until(|v| v[0] == "EVENT").await;
    assert_eq!(v[2]["id"], e0.id.to_hex(), "live from us");
    // Both sides know each other's senders.
    beats_pass(&us.bus, 3).await;
    beats_pass(&eu.bus, 3).await;
    Blip { eu, us, link, ocean, sub, pubr, keys, tag }
}

impl Blip {
    /// `n` events taken in `us`, each answered `OK true`.
    async fn publish(&mut self, n: usize, what: &str) -> HashSet<String> {
        let mut ids = HashSet::new();
        for i in 0..n {
            let e = event(&self.keys, 1, &[&["c", &self.tag]], &format!("{what} {i}"), now());
            self.pubr.ok(&e).await;
            ids.insert(e.id.to_hex());
        }
        ids
    }

    /// Waits for every event of `want` at the subscriber, then a while
    /// more: each came once, and nothing else.
    async fn every_once(&mut self, want: &HashSet<String>) {
        let mut got = Vec::new();
        while set(&got) != *want {
            match self.sub.frame(WAIT).await {
                Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
                Ok(Some(v)) => panic!("only events: {v}"),
                other => panic!("{} of {} events came ({other:?}): eu {:?}", set(&got).len(), want.len(), self.eu.bus.gaps().borrow().region("us")),
            }
        }
        got.extend(events_of(&mut self.sub, "t", Duration::from_millis(300)).await);
        assert_eq!(set(&got).len(), got.len(), "each once: {got:?}");
        assert_eq!(set(&got), *want, "nothing else");
    }

    fn stop(self) {
        self.eu.stop();
        self.us.stop();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blip_of_the_link_shorter_than_the_silence_loses_no_event_of_the_other_region() {
    let mut b = blip(&[]).await;
    // The link down for a few beats of us, us taking events meanwhile: no
    // silence passes, beats of us are lost.
    b.link.cut();
    let missed = b.publish(5, "in the blip").await;
    beats_pass(&b.us.bus, 2).await;
    b.link.mend();
    b.every_once(&missed).await;
    assert_eq!(b.eu.counter("region_gaps_opened"), 0, "no silence: {}", b.eu.relay.counters().line());
    assert!(b.eu.counter("region_breaks_jump") >= 1);
    assert_eq!((b.eu.counter("region_breaks_epoch"), b.eu.counter("region_breaks_own")), (0, 0));
    assert_eq!(b.eu.counter("region_sent"), missed.len() as u64);
    // Live after it as before.
    let after = b.publish(1, "after").await;
    b.every_once(&after).await;
    eprintln!("eu after a blip: {}", b.eu.relay.counters().line());
    b.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blip_seen_with_the_beats_of_the_build_before_is_judged_by_the_silence_alone() {
    // The beats of us as a relay of the build before sends them (no
    // header): read, no break judged, nothing panics; a blip under the
    // silence is not seen (the defect this build mends).
    let mut b = blip(&[]).await;
    b.us.bus.simulate_previous_build();
    beats_pass(&b.us.bus, 3).await;
    b.link.cut();
    let missed = b.publish(5, "in the blip").await;
    beats_pass(&b.us.bus, 2).await;
    b.link.mend();
    let late = b.publish(1, "after").await;
    let got = set(&events_of(&mut b.sub, "t", Duration::from_millis(1500)).await);
    eprintln!("beats of the build before: {} of {} events of the blip came", got.intersection(&missed).count(), missed.len());
    assert!(late.is_subset(&got), "live after it");
    // Its NATS restarted: no session told, nothing judged.
    b.us.bus.simulate_nats_down();
    let missed = b.publish(5, "while the NATS of us restarts").await;
    b.us.bus.simulate_nats_up();
    let late = b.publish(1, "after the restart").await;
    let got = set(&events_of(&mut b.sub, "t", Duration::from_millis(1500)).await);
    eprintln!("beats of the build before: {} of {} events of a restart of the NATS of us came", got.intersection(&missed).count(), missed.len());
    assert!(late.is_subset(&got), "live after it");
    for name in ["region_breaks_jump", "region_breaks_epoch", "region_gaps_opened"] {
        assert_eq!(b.eu.counter(name), 0, "{name}");
    }
    b.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_the_nats_of_the_other_region_loses_no_event() {
    let mut b = blip(&[]).await;
    let mut local = Client::signed(b.us.addr, &Keys::generate()).await;
    local.stored("t", json!({"kinds":[1],"#c":[b.tag]})).await;
    // Its second look done first (one that falls in a gap of the live bus
    // and its catch-up may each send an event: the client keeps events by
    // id; not what this test is about).
    b.us.counter_reaches("second_looks", 1).await;
    // us's NATS down: what its writer publishes live is lost there, its
    // beats wait in the client; then back, every client in a new session.
    b.us.bus.simulate_nats_down();
    let missed = b.publish(5, "while the NATS of us restarts").await;
    b.us.bus.simulate_nats_up();
    b.every_once(&missed).await;
    assert!(b.eu.counter("region_breaks_epoch") >= 1, "{}", b.eu.relay.counters().line());
    assert_eq!((b.eu.counter("region_breaks_jump"), b.eu.counter("region_gaps_opened")), (0, 0), "the beats came whole");
    // us's own subscriber had them from its own store, once (the catch-up
    // of eu for its own reconnect sends none again; one event of its stored
    // answer within the margin may come again, as after any gap).
    let got = events_of(&mut local, "t", Duration::from_millis(800)).await;
    assert_eq!(set(&got).len(), got.len(), "each once: {got:?}: us {}", b.us.relay.counters().line());
    assert!(set(&got).is_superset(&missed) && got.len() <= missed.len() + 1, "{got:?}");
    b.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn after_its_own_live_connection_is_back_a_relay_has_the_other_regions_events_of_the_outage() {
    let mut b = blip(&[]).await;
    // eu's live connection lost; the copies of us's writes not here yet.
    b.ocean.late.store(true, Ordering::SeqCst);
    b.eu.bus.simulate_live_lost();
    let missed = b.publish(5, "while eu's live connection is lost").await;
    b.eu.bus.simulate_reconnect();
    b.every_once(&missed).await;
    assert_eq!(b.eu.counter("region_breaks_own"), 1, "{}", b.eu.relay.counters().line());
    assert_eq!(b.eu.counter("region_sent"), missed.len() as u64, "from us's datacenter");
    // The copies come: nothing again.
    b.ocean.late.store(false, Ordering::SeqCst);
    b.ocean.replay().await;
    assert!(events_of(&mut b.sub, "t", Duration::from_millis(300)).await.is_empty());
    b.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_that_starts_or_stops_beating_in_the_other_region_asks_no_catch_up() {
    let mut b = blip(&[]).await;
    b.us.bus.simulate_new_relay();
    beats_pass(&b.us.bus, 3).await;
    let first = b.publish(3, "with a new relay").await;
    b.every_once(&first).await;
    // The first relay stops without a word; the new one goes on.
    b.us.bus.simulate_relay_gone();
    beats_pass(&b.us.bus, 3).await;
    let then = b.publish(3, "after the first stopped").await;
    b.every_once(&then).await;
    for name in ["region_catchups", "region_rounds", "region_breaks_jump", "region_breaks_epoch", "region_gaps_opened"] {
        assert_eq!(b.eu.counter(name), 0, "{name}: {}", b.eu.relay.counters().line());
    }
    b.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flapping_link_is_caught_up_in_few_rounds_and_every_event_comes_once() {
    let mut b = blip(&[("VRELAY_REGION_CATCHUP_DELAY_MS", "2000"), ("VRELAY_REGION_CATCHUP_COALESCE_MAX_MS", "6000")]).await;
    let mut missed = HashSet::new();
    for i in 0..20 {
        b.link.cut();
        missed.extend(b.publish(1, &format!("blip {i}")).await);
        beats_pass(&b.us.bus, 2).await;
        b.link.mend();
        beats_pass(&b.us.bus, 2).await;
    }
    b.every_once(&missed).await;
    let c = |n: &str| b.eu.counter(n);
    b.eu.counter_reaches("region_breaks_jump", 20).await;
    assert_eq!(c("region_breaks_jump"), 20, "one a blip: {}", b.eu.relay.counters().line());
    assert_eq!(c("region_catchups") + c("region_catchups_joined"), 20, "each asked once");
    assert!(c("region_catchups") <= 10, "joined: {}", b.eu.relay.counters().line());
    assert_eq!(c("region_rounds"), c("region_catchups"), "a round a catch-up");
    assert_eq!(c("region_sent"), 20);
    assert_eq!(c("region_gaps_opened"), 0);
    eprintln!("eu after 20 blips: {}", b.eu.relay.counters().line());
    b.stop();
}

// ---- events stored after the catch-up read (a NATS restart in a test of two regions) ----

/// A member of a group: its subscription of the group (`g`, as the app
/// asks it: kinds 9 and 20009 by `#h`) and of its gift wraps (`w`).
struct Member {
    c: Client,
    keys: Keys,
}

impl Member {
    async fn join(addr: SocketAddr, group: &str) -> Member {
        let keys = Keys::generate();
        let mut c = Client::signed(addr, &keys).await;
        c.stored("g", json!({"kinds":[9,20009],"#h":[group]})).await;
        c.stored("w", json!({"kinds":[1059],"#p":[keys.public_key().to_hex()]})).await;
        Member { c, keys }
    }

    /// The ids of `g` and `w` until each of `want` came (or the wait ran
    /// out), and a while more.
    async fn got(&mut self, want: &HashSet<String>) -> Vec<String> {
        let mut got = Vec::new();
        loop {
            if want.is_subset(&set(&got)) {
                break;
            }
            match self.c.frame(WAIT).await {
                Ok(Some(v)) if v[0] == "EVENT" && (v[1] == "g" || v[1] == "w") => got.push(v[2]["id"].as_str().unwrap().to_string()),
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(code) => panic!("closed ({code:?})"),
            }
        }
        let more = self.c.drain(Duration::from_millis(300)).await;
        got.extend(more.iter().filter(|v| v[0] == "EVENT" && (v[1] == "g" || v[1] == "w")).map(|v| v[2]["id"].as_str().unwrap().to_string()));
        got
    }
}

/// Every id of `ids` answered `OK true` on `c` (sent before, unawaited).
async fn oks(c: &mut Client, ids: &HashSet<String>) {
    let mut ok = HashSet::new();
    while ok.len() < ids.len() {
        let (_, v) = c.until(|v| v[0] == "OK").await;
        assert_eq!(v[2], true, "{v}");
        ok.insert(v[1].as_str().unwrap().to_string());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_a_nats_while_its_clients_publish_loses_no_group_event_and_no_wrap_in_either_region() {
    // As in a test of two regions: us's NATS restarts while its clients publish; their
    // events are taken by the queue and stored only after it is back (the
    // writer behind), and published live while nobody hears them: us's
    // relay has its subscriptions held by its NATS 600 ms after its
    // reconnect, eu's interest crosses the link 900 ms after its beats.
    let (eu, us, _link, _ocean) = two_regions(&[NO_SILENCE]).await;
    let group = Keys::generate().public_key().to_hex()[..12].to_string();
    let mut members = Vec::new();
    for addr in [eu.addr, eu.addr, us.addr, us.addr] {
        members.push(Member::join(addr, &group).await);
    }
    let alice = Keys::generate();
    let mut a = Client::signed(us.addr, &alice).await;
    let e0 = event(&alice, 9, &[&["h", &group]], "before", now());
    a.ok(&e0).await;
    let first = HashSet::from([e0.id.to_hex()]);
    for m in &mut members {
        assert_eq!(set(&m.got(&first).await), first, "live before");
    }
    beats_pass(&us.bus, 3).await;
    beats_pass(&eu.bus, 3).await;
    us.dc.put_delay_ms.store(300, Ordering::SeqCst);
    us.bus.simulate_resubscribe_after(Duration::from_millis(600));
    us.bus.simulate_interest_lag(Duration::from_millis(900));

    us.bus.simulate_nats_down();
    let mut groups = HashSet::new();
    let mut wraps: Vec<HashSet<String>> = vec![HashSet::new(); members.len()];
    for i in 0..10 {
        let e = event(&alice, 9, &[&["h", &group]], &format!("in the restart {i}"), now());
        a.send(json!(["EVENT", e])).await;
        groups.insert(e.id.to_hex());
    }
    for (i, m) in members.iter().enumerate() {
        let w = event(&alice, 1059, &[&["p", &m.keys.public_key().to_hex()]], &format!("a wrap {i}"), now());
        a.send(json!(["EVENT", w])).await;
        wraps[i].insert(w.id.to_hex());
    }
    us.bus.simulate_nats_up();
    let all: HashSet<String> = groups.iter().chain(wraps.iter().flatten()).cloned().collect();
    oks(&mut a, &all).await;
    let mut lost = (0, 0);
    let mut twice = 0;
    for (i, m) in members.iter_mut().enumerate() {
        let want: HashSet<String> = groups.union(&wraps[i]).cloned().collect();
        let got = m.got(&want).await;
        twice += got.len() - set(&got).len();
        lost.0 += groups.difference(&set(&got)).count();
        lost.1 += wraps[i].difference(&set(&got)).count();
    }
    eprintln!(
        "a restart of us's NATS under load: group deliveries lost {} of {}, wraps lost {} of {}, twice {twice}; eu {}; us {}",
        lost.0,
        groups.len() * members.len(),
        lost.1,
        members.len(),
        eu.relay.counters().line(),
        us.relay.counters().line()
    );
    assert_eq!((lost, twice), ((0, 0), 0), "every member in both regions has every event once");
    // Each region's two members, by the catch-ups (stored after the first
    // passes read them, here all by the trailing passes).
    let mine = (groups.len() + 1) as u64 * 2;
    assert_eq!(eu.counter("region_sent"), mine, "eu: from us's datacenter");
    assert_eq!(us.counter("gap_sent"), mine, "us: from its own store");
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_catch_up_of_the_live_bus_sent_one_subscription_is_still_sent_another_by_a_region() {
    // Two subscriptions in eu take the event x of us: `a` asks its tag only,
    // `b` its tag and a busy one. eu's live connection is lost while us takes
    // x and five newer events of the busy tag; the catch-up of the live bus
    // reads three a subscription: `a` has x, `b` the three newest. The
    // catch-up of us for the reconnect must still send `b` x.
    let (eu, us, _link, _ocean) = two_regions(&[NO_SILENCE, ("VRELAY_SUBS_GAP_MAX_EVENTS", "3"), ("VRELAY_SUBS_GAP_MARGIN_SECS", "30")]).await;
    let (tx, ty) = (Keys::generate().public_key().to_hex()[..12].to_string(), Keys::generate().public_key().to_hex()[..12].to_string());
    let mut sa = Client::signed(eu.addr, &Keys::generate()).await;
    let mut sb = Client::signed(eu.addr, &Keys::generate()).await;
    sa.stored("a", json!({"kinds":[1],"#c":[tx]})).await;
    sb.stored("b", json!({"kinds":[1],"#c":[tx, ty]})).await;
    let alice = Keys::generate();
    let mut p = Client::signed(us.addr, &alice).await;
    beats_pass(&us.bus, 3).await;
    beats_pass(&eu.bus, 3).await;
    eu.bus.simulate_live_lost();
    let t = now();
    let x = event(&alice, 1, &[&["c", &tx]], "x", t - 10);
    p.ok(&x).await;
    let mut ys = HashSet::new();
    for i in 0..5 {
        let y = event(&alice, 1, &[&["c", &ty]], &format!("y {i}"), t - 5 + i);
        p.ok(&y).await;
        ys.insert(y.id.to_hex());
    }
    eu.bus.simulate_reconnect();
    let xs = HashSet::from([x.id.to_hex()]);
    let got_a = Client::ids(&sa.drain(Duration::from_millis(1500)).await, "a");
    let mut want_b = ys.clone();
    want_b.insert(x.id.to_hex());
    let mut got_b = Vec::new();
    while !want_b.is_subset(&set(&got_b)) {
        match sb.frame(WAIT).await {
            Ok(Some(v)) if v[0] == "EVENT" => got_b.push(v[2]["id"].as_str().unwrap().to_string()),
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(code) => panic!("closed ({code:?})"),
        }
    }
    got_b.extend(Client::ids(&sb.drain(Duration::from_millis(300)).await, "b"));
    eprintln!("b had {:?} of x, a {:?}; eu {}", set(&got_b).contains(&x.id.to_hex()), got_a, eu.relay.counters().line());
    assert_eq!((set(&got_a), got_a.len()), (xs, 1), "a: x once");
    assert_eq!(set(&got_b).len(), got_b.len(), "b: each once: {got_b:?}");
    assert_eq!(set(&got_b), want_b, "b: x too, and the busy ones");
    eu.stop();
    us.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_catch_up_of_the_live_bus_reads_a_key_once_for_all_its_subscribers_behind_one_address() {
    // 100 members of 4 groups (25 each), every client behind one address
    // (127.0.0.1, as behind a carrier's NAT), 4 of them with their gift
    // wraps too; the store takes 20 ms a read. The live connection lost
    // while each group gets 5 events and each of the 4 a wrap.
    const MEMBERS: usize = 100;
    const GROUPS: usize = 4;
    let config = Config::load_from(vars(None, &[])).unwrap();
    let bus = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let dc = Dc::new(Arc::new(Ocean::default()));
    let r = Region::start(config, dc.clone(), bus.clone()).await;
    let groups: Vec<String> = (0..GROUPS).map(|_| Keys::generate().public_key().to_hex()[..12].to_string()).collect();
    let mut members = Vec::new();
    for i in 0..MEMBERS {
        let keys = Keys::generate();
        let mut c = Client::signed(r.addr, &keys).await;
        c.stored("g", json!({"kinds":[9,20009],"#h":[groups[i % GROUPS]]})).await;
        if i < 4 {
            c.stored("w", json!({"kinds":[1059],"#p":[keys.public_key().to_hex()]})).await;
        }
        members.push((c, keys, i % GROUPS));
    }
    let alice = Keys::generate();
    let mut a = Client::signed(r.addr, &alice).await;
    bus.simulate_live_lost();
    let mut of_group: Vec<HashSet<String>> = vec![HashSet::new(); GROUPS];
    for (g, ids) in groups.iter().zip(of_group.iter_mut()) {
        for j in 0..5 {
            let e = event(&alice, 9, &[&["h", g]], &format!("while the live side is lost {j}"), now());
            a.ok(&e).await;
            ids.insert(e.id.to_hex());
        }
    }
    let mut wraps = Vec::new();
    for (_, keys, _) in members.iter().take(4) {
        let w = event(&alice, 1059, &[&["p", &keys.public_key().to_hex()]], "a wrap", now());
        a.ok(&w).await;
        wraps.push(w.id.to_hex());
    }
    dc.read_delay_ms.store(20, Ordering::SeqCst);
    let before = dc.arrived_reads.load(Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    bus.simulate_reconnect();
    let mut deliveries = 0;
    for (i, (c, _, g)) in members.iter_mut().enumerate() {
        let mut want = of_group[*g].clone();
        if i < 4 {
            want.insert(wraps[i].clone());
        }
        let mut got = Vec::new();
        while !want.is_subset(&set(&got)) {
            match c.frame(WAIT).await {
                Ok(Some(v)) if v[0] == "EVENT" => got.push(v[2]["id"].as_str().unwrap().to_string()),
                Ok(Some(_)) => {}
                other => panic!("member {i}: {} of {} ({other:?}): {}", set(&got).len(), want.len(), r.relay.counters().line()),
            }
        }
        deliveries += got.len();
        assert_eq!((set(&got).len(), set(&got)), (got.len(), want), "member {i}: each of its own once, a wrap to its #p alone");
    }
    let took = started.elapsed();
    r.counter_reaches("gap_trailing", 1).await;
    // What came after is nothing more.
    for (i, (c, _, _)) in members.iter_mut().enumerate().take(8) {
        assert!(c.drain(Duration::from_millis(100)).await.iter().all(|v| v[0] != "EVENT"), "member {i}: nothing twice");
    }
    let reads = dc.arrived_reads.load(Ordering::SeqCst) - before;
    eprintln!(
        "the catch-up of {MEMBERS} subscriptions on {GROUPS} group keys and 4 wrap keys: {reads} reads of the store, {deliveries} deliveries in {} ms; {}",
        took.as_millis(),
        r.relay.counters().line()
    );
    // A question a key (8 keys), each a page, the round and its trailing
    // pass: bounded by the keys, not by the subscriptions.
    assert!(reads <= 4 * (GROUPS + 4), "{reads} reads for {} keys", GROUPS + 4);
    r.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_message_sent_late_with_its_first_created_at_during_a_gap_is_caught_up() {
    // An app's outbox after an outage: a kind 9 dated two minutes back,
    // taken by the queue while the live side is lost.
    let config = Config::load_from(vars(None, &[])).unwrap();
    let bus = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let dc = Dc::new(Arc::new(Ocean::default()));
    let r = Region::start(config, dc, bus.clone()).await;
    let group = Keys::generate().public_key().to_hex()[..12].to_string();
    let mut m = Member::join(r.addr, &group).await;
    let alice = Keys::generate();
    let mut a = Client::signed(r.addr, &alice).await;
    bus.simulate_live_lost();
    let late = event(&alice, 9, &[&["h", &group]], "from the outbox", now() - 120);
    a.ok(&late).await;
    bus.simulate_reconnect();
    let want = HashSet::from([late.id.to_hex()]);
    let got = m.got(&want).await;
    assert_eq!(got, [late.id.to_hex()], "once, though dated before the gap: {}", r.relay.counters().line());
    r.stop();
}

/// The ids of `sub` that come within `wait` on `c`, each as often as it came.
async fn ids_of(c: &mut Client, sub: &str, wait: Duration) -> Vec<String> {
    Client::ids(&c.drain(wait).await, sub)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_copy_that_comes_after_the_catch_up_sent_its_event_is_not_sent_again() {
    // A restart of NATS: the relay's live connection is back, the writer's is
    // not yet: the writer stores an event and its client holds the live
    // publish; the catch-up of the relay sends it from the store; then the
    // writer's connection is back and the live copy comes.
    let config = Config::load_from(vars(None, &[])).unwrap();
    let bus = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let r = Region::start(config, Dc::new(Arc::new(Ocean::default())), bus.clone()).await;
    let group = Keys::generate().public_key().to_hex()[..12].to_string();
    let mut m = Member::join(r.addr, &group).await;
    let alice = Keys::generate();
    let mut a = Client::signed(r.addr, &alice).await;
    bus.simulate_live_lost();
    bus.simulate_publishes_held();
    let e = event(&alice, 9, &[&["h", &group]], "stored, its live copy held", now());
    a.ok(&e).await;
    bus.simulate_reconnect();
    let want = HashSet::from([e.id.to_hex()]);
    assert_eq!(m.got(&want).await, [e.id.to_hex()], "the catch-up sent it");
    r.counter_reaches("gap_trailing", 1).await;
    bus.simulate_publishes_sent();
    let again = ids_of(&mut m.c, "g", Duration::from_millis(500)).await;
    eprintln!("the live copy after the catch-up: sent again {} times; {}", again.len(), r.relay.counters().line());
    assert!(again.is_empty(), "the live copy is not sent again: {again:?}");
    // A live event after it comes as ever.
    let e2 = event(&alice, 9, &[&["h", &group]], "live after", now());
    a.ok(&e2).await;
    assert_eq!(m.got(&HashSet::from([e2.id.to_hex()])).await, [e2.id.to_hex()]);
    r.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_resumed_after_a_failed_page_and_its_trailing_pass_send_each_event_once() {
    // Pages of one event (64 KiB, events of 40 KB): the catch-up of the
    // live bus reads two pages of its question, the third fails (as on a
    // deadline), a live event comes meanwhile, and the question goes on
    // from where it stopped in the next round, then the trailing pass reads
    // the whole window again.
    let pages = [("VRELAY_SUBS_ANSWER_PAGE_BYTES", "65536"), ("VRELAY_LIMITS_MAX_EVENT_BYTES", "65536")];
    let config = Config::load_from(vars(None, &pages)).unwrap();
    let bus = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let dc = Dc::new(Arc::new(Ocean::default()));
    let r = Region::start(config, dc.clone(), bus.clone()).await;
    let group = Keys::generate().public_key().to_hex()[..12].to_string();
    let mut m = Member::join(r.addr, &group).await;
    let alice = Keys::generate();
    let mut a = Client::signed(r.addr, &alice).await;
    bus.simulate_live_lost();
    let big = "x".repeat(40_000);
    let mut want = HashSet::new();
    for i in 0..6 {
        let e = event(&alice, 9, &[&["h", &group]], &format!("{i} {big}"), now());
        a.ok(&e).await;
        want.insert(e.id.to_hex());
    }
    *dc.arrived_budget.lock().unwrap() = Some(2);
    bus.simulate_reconnect();
    r.counter_reaches("gap_failed", 1).await;
    let live = event(&alice, 9, &[&["h", &group]], "live between the passes", now());
    a.ok(&live).await;
    want.insert(live.id.to_hex());
    *dc.arrived_budget.lock().unwrap() = None;
    let got = m.got(&want).await;
    r.counter_reaches("gap_trailing", 1).await;
    let more = ids_of(&mut m.c, "g", Duration::from_millis(300)).await;
    eprintln!("resumed and trailing: {} frames for {} events, {} more; {}", got.len(), want.len(), more.len(), r.relay.counters().line());
    assert_eq!((set(&got), got.len()), (want.clone(), want.len()), "each once");
    assert!(more.is_empty(), "nothing after: {more:?}");
    r.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stored_answer_in_flight_and_the_catch_up_send_an_event_once() {
    // A REQ asked while the live side is lost, its answer slow; the
    // catch-up of the reconnect sends the subscription what the answer
    // sends too.
    let config = Config::load_from(vars(None, &[])).unwrap();
    let bus = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let dc = Dc::new(Arc::new(Ocean::default()));
    let r = Region::start(config, dc.clone(), bus.clone()).await;
    let group = Keys::generate().public_key().to_hex()[..12].to_string();
    let alice = Keys::generate();
    let mut a = Client::signed(r.addr, &alice).await;
    let mut c = Client::signed(r.addr, &Keys::generate()).await;
    bus.simulate_live_lost();
    let e = event(&alice, 9, &[&["h", &group]], "during the gap", now());
    a.ok(&e).await;
    dc.query_delay_ms.store(800, Ordering::SeqCst);
    let reqs = r.counter("reqs");
    c.send(json!(["REQ", "g", {"kinds":[9,20009],"#h":[group]}])).await;
    r.counter_reaches("reqs", reqs + 1).await;
    bus.simulate_reconnect();
    let (before, _) = c.until(|v| v[0] == "EOSE" && v[1] == "g").await;
    let mut got = Client::ids(&before, "g");
    got.extend(ids_of(&mut c, "g", Duration::from_millis(500)).await);
    eprintln!("an answer in flight and the catch-up: {} copies; {}", got.len(), r.relay.counters().line());
    assert_eq!(got, [e.id.to_hex()], "once");
    r.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn one_region_publishes_no_beat_and_reads_no_other_datacenter() {
    let config = Config::load_from(vars(None, &[])).unwrap();
    let bus = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let dc = Dc::new(Arc::new(Ocean::default()));
    let r = Region::start(config, dc.clone(), bus.clone()).await;
    let keys = Keys::generate();
    let mut a = Client::signed(r.addr, &keys).await;
    let mut b = Client::signed(r.addr, &Keys::generate()).await;
    let tag = Keys::generate().public_key().to_hex()[..12].to_string();
    b.stored("t", json!({"kinds":[1],"#c":[tag]})).await;
    let e = event(&keys, 1, &[&["c", &tag]], "one", now());
    a.ok(&e).await;
    assert_eq!(Client::ids(&b.drain(Duration::from_millis(300)).await, "t"), [e.id.to_hex()]);
    // A gap of the live bus is caught up as before, from this datacenter.
    bus.simulate_reconnect();
    // The catch-up of that gap ran; a relay that beats has beaten long since.
    r.counter_reaches("gap_rounds", 1).await;
    assert_eq!(bus.beats_published(), 0, "no beat");
    assert!(bus.gaps().borrow().regions.is_empty(), "no region judged");
    assert_eq!(dc.remote_reads.load(Ordering::SeqCst), 0, "no other datacenter read");
    for name in [
        "region_gaps_opened",
        "region_gaps_closed",
        "region_rounds",
        "region_sent",
        "region_merged",
        "region_reads_failed",
        "region_breaks_jump",
        "region_breaks_epoch",
        "region_breaks_own",
        "region_catchups",
    ] {
        assert_eq!(r.counter(name), 0, "{name}");
    }
    // The gap of the live bus, as before, and its trailing pass once the
    // subscriptions are held again (at once in memory).
    r.counter_reaches("gap_trailing", 1).await;
    assert_eq!((r.counter("gap_rounds"), r.counter("gap_trailing")), (2, 1), "the gap of the live bus and its trailing pass");
    r.stop();
}
