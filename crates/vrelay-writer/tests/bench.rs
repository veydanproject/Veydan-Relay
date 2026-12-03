// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The way of an event on NATS with a store that does nothing: submit,
//! the writer's job, its live publish, done, the answer at the relay. Not a
//! test:
//!
//! ```text
//! [BENCH_PARTS=16] VRELAY_TEST_NATS=127.0.0.1:14222 cargo test --release -p vrelay-writer --test bench -- --ignored --nocapture --test-threads 1
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::oneshot;
use vrelay_bus::nats::NatsBus;
use vrelay_bus::{Bus, RelayName};
use vrelay_config::Config;
use vrelay_proto::{Event, EventId, Filter};
use vrelay_store::{Doomed, Keep, Put, Queued, Store, StoreError};
use vrelay_writer::{Settings, Writer};

struct Noop;

#[async_trait]
impl Store for Noop {
    async fn put(&self, _: &Event, _: Keep) -> Result<Put, StoreError> {
        Ok(Put::Stored)
    }
    async fn put_queued(&self, _: &Event, _: Keep, _: Queued) -> Result<Put, StoreError> {
        Ok(Put::Stored)
    }
    async fn deletes(&self, _: &Event) -> Result<Vec<Doomed>, StoreError> {
        Ok(Vec::new())
    }
    async fn delete(&self, _: &Event) -> Result<u32, StoreError> {
        Ok(0)
    }
    async fn query(&self, _: &Filter, _: usize, _: u64) -> Result<Vec<Event>, StoreError> {
        Ok(Vec::new())
    }
    async fn items(&self, _: &Filter, _: usize, _: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        Ok(Vec::new())
    }
    async fn ready(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

/// The submits waiting for their answer: when, and who to tell.
type Waiting = HashMap<EventId, (Instant, oneshot::Sender<Duration>)>;

static NEXT: AtomicU64 = AtomicU64::new(1);

fn event(author: u64, body: &str) -> Event {
    let n = NEXT.fetch_add(1, Ordering::Relaxed) + u64::from(std::process::id()) * 1_000_000_000;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let json = format!(
        r#"{{"id":"{n:064x}","pubkey":"{author:064x}","created_at":{now},"kind":1,"tags":[],"content":"{body}","sig":"{}"}}"#,
        "0".repeat(128)
    );
    Event::parse(&json).unwrap()
}

fn pct(sorted: &[Duration], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i].as_secs_f64() * 1e3
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: VRELAY_TEST_NATS and --ignored --nocapture"]
async fn submit_to_answer() {
    let Ok(addr) = std::env::var("VRELAY_TEST_NATS") else { return };
    let parts = std::env::var("BENCH_PARTS").unwrap_or_else(|_| "16".into());
    let c = Config::load_from([
        ("VRELAY_ENV_FILE", "/nonexistent"),
        ("VRELAY_GATE_REQUIRE_KEY", "no"),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
        ("VRELAY_BUS_PARTITIONS", parts.as_str()),
    ])
    .unwrap();
    let mut s = vrelay_bus::Settings::from_config(&c);
    let tag = format!("b{}", std::process::id());
    s.servers = vec![format!("nats://{addr}")];
    s.stream = format!("VRB_{tag}");
    s.queue_prefix = format!("vrb.{tag}.w");
    s.ack_prefix = format!("vrb.{tag}.ack");
    s.live_prefix = format!("vrb.{tag}.l");
    s.consumer = format!("vrb_{tag}");
    let parts = s.partitions;
    let relay = Arc::new(NatsBus::connect(s.clone()).await.unwrap());
    relay.setup().await.unwrap();
    let writer_bus = Arc::new(NatsBus::connect(s.clone()).await.unwrap());
    let ws = Settings::from_config(&c);
    let writer = Arc::new(Writer::new(ws, Arc::new(Noop), writer_bus));
    let (stop, stopped) = oneshot::channel::<()>();
    let w = writer.clone();
    let run = tokio::spawn(async move {
        w.run(async move {
            let _ = stopped.await;
        })
        .await
        .unwrap()
    });

    let me = RelayName("bench".into());
    let mut acks = relay.acks(&me).await.unwrap();
    let waiting: Arc<Mutex<Waiting>> = Arc::default();
    let w2 = waiting.clone();
    tokio::spawn(async move {
        while let Some(a) = acks.recv().await {
            if let Some((t, tx)) = w2.lock().unwrap().remove(&a.id) {
                let _ = tx.send(t.elapsed());
            }
        }
    });
    let body = "x".repeat(1150);
    println!("\nsubmit -> job -> (no-op store) -> live publish -> done -> answer, {parts} parts, one writer");
    println!("{:>12} {:>8} {:>10} {:>8} {:>8} {:>8} {:>8}", "submitters", "events", "events/s", "p50 ms", "p95 ms", "p99 ms", "max ms");
    for (submitters, total) in [(1usize, 2_000usize), (16, 10_000), (256, 20_000)] {
        let events: Arc<Vec<Event>> = Arc::new((0..total).map(|i| event(i as u64 % 5000 + 1, &body)).collect());
        let next = Arc::new(AtomicU64::new(0));
        let lat = Arc::new(Mutex::new(Vec::with_capacity(total)));
        let t = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..submitters {
            let (relay, events, next, lat, waiting, me) = (relay.clone(), events.clone(), next.clone(), lat.clone(), waiting.clone(), me.clone());
            tasks.push(tokio::spawn(async move {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed) as usize;
                    let Some(e) = events.get(i) else { return };
                    let (tx, rx) = oneshot::channel();
                    waiting.lock().unwrap().insert(*e.id(), (Instant::now(), tx));
                    relay.submit(e, &me).await.unwrap();
                    let d = tokio::time::timeout(Duration::from_secs(30), rx).await.unwrap().unwrap();
                    lat.lock().unwrap().push(d);
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let secs = t.elapsed().as_secs_f64();
        let mut l = lat.lock().unwrap().clone();
        l.sort();
        println!(
            "{submitters:>12} {total:>8} {:>10.0} {:>8.2} {:>8.2} {:>8.2} {:>8.2}",
            total as f64 / secs,
            pct(&l, 0.50),
            pct(&l, 0.95),
            pct(&l, 0.99),
            pct(&l, 1.0)
        );
    }
    let snap = writer.snapshot();
    println!(
        "  writer: stored {}, store {:.1} µs a call, bus {:.1} µs a call",
        snap.stored,
        snap.store_time.as_secs_f64() * 1e6 / snap.store_calls.max(1) as f64,
        snap.bus_time.as_secs_f64() * 1e6 / snap.bus_calls.max(1) as f64
    );
    stop.send(()).unwrap();
    run.await.unwrap();
    relay.remove().await.unwrap();
}

/// CPU seconds of a process so far, by its /proc/<pid>/stat.
fn cpu_of(pid: &str) -> f64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let after = stat.rsplit_once(')').map_or("", |(_, r)| r);
    let f: Vec<f64> = after.split_whitespace().map(|v| v.parse().unwrap_or(0.0)).collect();
    // utime and stime are fields 14 and 15; after the ")" they are the 12th and 13th.
    (f.get(11).copied().unwrap_or(0.0) + f.get(12).copied().unwrap_or(0.0)) / 100.0
}

/// What the queue costs NATS, apart: first the submits alone (no writer
/// yet), then the writer drains them (its jobs, live publishes, answers and
/// acks). `NATS_PID` is the pid of nats-server as this machine sees it.
/// `BENCH_PARTS`, `BENCH_WINDOW`, `BENCH_STREAMS`, `BENCH_CONCURRENCY`
/// (`BUS_PARTITIONS`, `BUS_WINDOW`, `BUS_STREAMS`, `WRITE_CONCURRENCY`);
/// `BENCH_WRITERS` writers of their own connection; with
/// `VRELAY_TEST_CASSANDRA` (and `CASSANDRA_PID`, to count its CPU too) the
/// store is Cassandra, in a keyspace of the run, else one that does nothing.
/// The last line is one row of a table, `drain:` first.
///
/// ```text
/// NATS_PID=<pid> VRELAY_TEST_NATS=127.0.0.1:14222 cargo test --release -p vrelay-writer --test bench -- --ignored --nocapture submit_then_drain
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: VRELAY_TEST_NATS, NATS_PID and --ignored --nocapture"]
async fn submit_then_drain() {
    let Ok(addr) = std::env::var("VRELAY_TEST_NATS") else { return };
    let Ok(pid) = std::env::var("NATS_PID") else { return };
    let var = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
    let (parts, window, streams, concurrency) =
        (var("BENCH_PARTS", "64"), var("BENCH_WINDOW", "64"), var("BENCH_STREAMS", "1"), var("BENCH_CONCURRENCY", "64"));
    let writers: usize = var("BENCH_WRITERS", "1").parse().unwrap();
    let total: usize = var("BENCH_EVENTS", "40000").parse().unwrap();
    let cassandra = std::env::var("VRELAY_TEST_CASSANDRA").ok();
    // One keyspace for every run: the ids are fresh each time.
    let keyspace = "vrelay_bench".to_string();
    let mut vars = vec![
        ("VRELAY_ENV_FILE", "/nonexistent".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
        ("VRELAY_BUS_PARTITIONS", parts.clone()),
        ("VRELAY_BUS_WINDOW", window.clone()),
        ("VRELAY_BUS_STREAMS", streams.clone()),
        ("VRELAY_WRITE_CONCURRENCY", concurrency.clone()),
        ("VRELAY_STORE_KEYSPACE", keyspace.clone()),
    ];
    if let Some(c) = &cassandra {
        vars.push(("VRELAY_STORE_NODES", c.clone()));
    }
    let c = Config::load_from(vars).unwrap();
    let store: Arc<dyn Store> = match &cassandra {
        Some(_) => {
            vrelay_store::cassandra::CassandraStore::migrate(&c).await.unwrap();
            Arc::new(vrelay_store::cassandra::CassandraStore::open(&c, vrelay_store::cassandra::Options::from_config(&c)).await.unwrap())
        }
        None => Arc::new(Noop),
    };
    let db_pid = std::env::var("CASSANDRA_PID").ok().filter(|_| cassandra.is_some());
    let db_cpu = || db_pid.as_deref().map_or(0.0, cpu_of);
    let mut s = vrelay_bus::Settings::from_config(&c);
    let tag = format!("d{}", std::process::id());
    s.servers = vec![format!("nats://{addr}")];
    s.stream = format!("VRB_{tag}");
    s.queue_prefix = format!("vrb.{tag}.w");
    s.ack_prefix = format!("vrb.{tag}.ack");
    s.live_prefix = format!("vrb.{tag}.l");
    s.consumer = format!("vrb_{tag}");
    s.max_bytes = 4 << 30;
    let relay = Arc::new(NatsBus::connect(s.clone()).await.unwrap());
    relay.setup().await.unwrap();
    let me = RelayName("bench".into());
    let mut acks = relay.acks(&me).await.unwrap();
    let body = "x".repeat(1150);
    // Gift wraps to 5000 receivers: one tag each, as the bulk of the traffic.
    let events: Arc<Vec<Event>> = Arc::new(
        (0..total)
            .map(|i| {
                let e = event(i as u64 % 5000 + 1, &body);
                let json = e.json().replacen("\"kind\":1,\"tags\":[]", &format!("\"kind\":1059,\"tags\":[[\"p\",\"{:064x}\"]]", i % 5000 + 7), 1);
                Event::parse(&json).unwrap()
            })
            .collect(),
    );
    let next = Arc::new(AtomicU64::new(0));
    let (n0, me0, t) = (cpu_of(&pid), cpu_of("self"), Instant::now());
    let mut tasks = Vec::new();
    for _ in 0..64 {
        let (relay, events, next, me) = (relay.clone(), events.clone(), next.clone(), me.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed) as usize;
                let Some(e) = events.get(i) else { return };
                relay.submit(e, &me).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let (n1, me1, secs) = (cpu_of(&pid), cpu_of("self"), t.elapsed().as_secs_f64());
    let submit_us = (n1 - n0) * 1e6 / total as f64;
    println!("\n{total} wraps submitted in {secs:.1} s: NATS {submit_us:.1} µs an event, this process {:.1}", (me1 - me0) * 1e6 / total as f64);

    let mut ws = Vec::new();
    for _ in 0..writers {
        let writer_bus = Arc::new(NatsBus::connect(s.clone()).await.unwrap());
        ws.push(Arc::new(Writer::new(Settings::from_config(&c), store.clone(), writer_bus)));
    }
    let (n1, me1, d1, t) = (cpu_of(&pid), cpu_of("self"), db_cpu(), Instant::now());
    let mut runs = Vec::new();
    let mut stops = Vec::new();
    for w in &ws {
        let (stop, stopped) = oneshot::channel::<()>();
        let w = w.clone();
        stops.push(stop);
        runs.push(tokio::spawn(async move {
            w.run(async move {
                let _ = stopped.await;
            })
            .await
            .unwrap()
        }));
    }
    while ws.iter().map(|w| w.snapshot().stored).sum::<u64>() < total as u64 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    while acks.try_recv().is_ok() {}
    let (n2, me2, d2, secs) = (cpu_of(&pid), cpu_of("self"), db_cpu(), t.elapsed().as_secs_f64());
    let (drain_us, writer_us, db_us) =
        ((n2 - n1) * 1e6 / total as f64, (me2 - me1) * 1e6 / total as f64, (d2 - d1) * 1e6 / total as f64);
    println!(
        "drained by {writers} writer(s) in {secs:.1} s ({:.0}/s): NATS {drain_us:.1} µs an event, this process {writer_us:.1}, Cassandra {db_us:.1}",
        total as f64 / secs
    );
    println!(
        "drain: store={} parts={parts} window={window} streams={streams} concurrency={concurrency} writers={writers} events/s={:.0} nats_submit_us={submit_us:.1} nats_drain_us={drain_us:.1} writer_us={writer_us:.1} cassandra_us={db_us:.1}",
        if cassandra.is_some() { "cassandra" } else { "noop" },
        total as f64 / secs
    );
    for stop in stops {
        let _ = stop.send(());
    }
    for r in runs {
        r.await.unwrap();
    }
    relay.remove().await.unwrap();
}
