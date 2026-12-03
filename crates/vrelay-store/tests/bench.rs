// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A first measurement of the Cassandra store on one node: a laptop's
//! number, not that of a server. Run by hand:
//!
//! ```text
//! VRELAY_TEST_CASSANDRA=127.0.0.1:19042 cargo test --release -p vrelay-store \
//!     --test bench -- --ignored --nocapture
//! ```
//!
//! `VRELAY_BENCH_FILL=<n>` fills the store to n events before the reads are
//! measured again (1000000 for the million). `VRELAY_BENCH_CPU_FILE=<path>`
//! names the `cpu.stat` of the cgroup of Cassandra (its container's, on the
//! host): the CPU Cassandra spent on each run of puts is told too.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use vrelay_config::Config;
use vrelay_proto::{Event, Filter, FilterLimits};
use vrelay_store::cassandra::{CassandraStore, Options};
use vrelay_store::{Keep, Queued, Store};

const DAY: u64 = 86_400;

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}

fn hex32(seed: u64) -> String {
    let mut x = seed;
    let mut out = String::new();
    for _ in 0..4 {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.push_str(&format!("{:016x}", z ^ (z >> 31)));
    }
    out
}

fn event(id: u64, pk: &str, at: u64, kind: u16, tags: &str, content: &str) -> Event {
    let json = format!(
        r#"{{"id":"{}","pubkey":"{pk}","created_at":{at},"kind":{kind},"tags":[{tags}],"content":"{content}","sig":"{}"}}"#,
        hex32(id),
        "0".repeat(128)
    );
    Event::parse(&json).unwrap()
}

/// A gift wrap of 1.5 KB to `to`.
fn wrap(id: u64, to: &str, at: u64, body: &str) -> Event {
    event(id, &hex32(id ^ 0x5555), at, 1059, &format!(r#"["p","{to}"]"#), body)
}

/// A put as the writer makes it of a first delivery of the queue.
fn delivered() -> Queued {
    let at_us = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64;
    Queued { first: true, at_us }
}

/// Microseconds of CPU Cassandra's cgroup has used, when its file is named.
fn cassandra_cpu_us() -> Option<u64> {
    let text = std::fs::read_to_string(std::env::var("VRELAY_BENCH_CPU_FILE").ok()?).ok()?;
    text.lines().find_map(|l| l.strip_prefix("usage_usec ")).and_then(|v| v.trim().parse().ok())
}

fn filter(text: &str) -> Filter {
    Filter::parse(text, &FilterLimits { max_tag_names: 3 }).unwrap()
}

fn pct(sorted: &[Duration], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i].as_secs_f64() * 1000.0
}

async fn timed(store: &CassandraStore, f: &Filter, n: usize, want: usize) -> (f64, f64) {
    let mut times = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        let got = store.query(f, 500, now()).await.unwrap();
        times.push(t.elapsed());
        assert_eq!(got.len(), want);
    }
    times.sort();
    (pct(&times, 0.5), pct(&times, 0.95))
}

/// Puts `n` wraps with `writers` tasks, ids from `first`; events a second.
async fn fill(store: &Arc<CassandraStore>, first: u64, n: u64, writers: u64, boxes: u64) -> f64 {
    let next = Arc::new(AtomicU64::new(0));
    let body = Arc::new("x".repeat(1500));
    let base = now();
    let started = Instant::now();
    let tasks: Vec<_> = (0..writers)
        .map(|_| {
            let (store, next, body) = (store.clone(), next.clone(), body.clone());
            tokio::spawn(async move {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= n {
                        break;
                    }
                    let id = first + i;
                    let to = hex32(1 << 40 | (id % boxes));
                    let at = base - (id % (2 * DAY));
                    store.put_queued(&wrap(id, &to, at, &body), Keep { secs: Some(90 * DAY) }, delivered()).await.unwrap();
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    n as f64 / started.elapsed().as_secs_f64()
}

async fn reads(store: &CassandraStore, me: &str, authors: &[String], label: &str) {
    let mailbox = filter(&format!(r##"{{"kinds":[1059,21059],"#p":["{me}"],"limit":500}}"##));
    let (p50, p95) = timed(store, &mailbox, 200, 500).await;
    println!("| {label} | mailbox read, 500 of 600 wraps | {p50:.2} ms | {p95:.2} ms |");
    let list = authors.iter().map(|a| format!("\"{a}\"")).collect::<Vec<_>>().join(",");
    let profiles = filter(&format!(r#"{{"kinds":[0],"authors":[{list}]}}"#));
    let (p50, p95) = timed(store, &profiles, 100, authors.len()).await;
    println!("| {label} | profiles of 500 authors | {p50:.2} ms | {p95:.2} ms |");
}

/// The statements of one put, shape by shape, in the steady state: a key
/// that has had events today already.
async fn shapes(store: &CassandraStore, first: u64) {
    const N: u64 = 200;
    let base = now();
    let body = "x".repeat(1500);
    let mailbox = hex32(1 << 53);
    let group = hex32(1 << 54);
    let author = hex32(1 << 55);
    let mut id = first + (1 << 56);
    let mut next = || {
        id += 1;
        id
    };
    println!();
    println!("| shape | statements a put |");
    println!("|---|---|");
    let wraps = (0..N).map(|i| wrap(next(), &mailbox, base - i, &body)).collect();
    shape_row(store, "gift wrap to one mailbox (a message, a receipt)", wraps).await;
    let tags = format!(r#"["h","{group}"]"#);
    let msgs = (0..N)
        .map(|i| {
            let n = next();
            event(n, &hex32(n ^ 0x7777), base - i, 9, &tags, "hi")
        })
        .collect();
    shape_row(store, "group message, a fresh key each", msgs).await;
    let profiles = (0..N).map(|i| event(next(), &author, base - 1000 + i, 0, "", "me")).collect();
    shape_row(store, "profile (0) replacing the one before", profiles).await;
    let tags = r#"["d","relations"]"#;
    let rel = (0..N).map(|i| event(next(), &author, base - 1000 + i, 30078, tags, "rel")).collect();
    shape_row(store, "addressable (30078, d) replacing the one before", rel).await;
}

/// One line of [`shapes`]: the first event makes the marks of its keys and
/// is not counted.
async fn shape_row(store: &CassandraStore, label: &str, events: Vec<Event>) {
    let keep = Keep { secs: Some(90 * DAY) };
    let (warm, rest) = events.split_at(1);
    store.put_queued(&warm[0], keep, delivered()).await.unwrap();
    let before = store.statements();
    for e in rest {
        store.put_queued(e, keep, delivered()).await.unwrap();
    }
    let per = (store.statements() - before) as f64 / rest.len() as f64;
    println!("| {label} | {per:.1} |");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn measure() {
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let keyspace = format!("vrelay_bench_{}", now());
    let cfg = Config::load_from([
        ("VRELAY_STORE_NODES", addr.clone()),
        ("VRELAY_STORE_KEYSPACE", keyspace.clone()),
        ("VRELAY_STORE_POOL_PER_NODE", "4".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
    ])
    .unwrap();
    CassandraStore::migrate(&cfg).await.unwrap();
    let store = Arc::new(CassandraStore::open(&cfg, Options::from_config(&cfg)).await.unwrap());
    println!("One node of Cassandra 5.0.9 in Docker on a laptop (WSL2), the heap and CPUs its container was given; consistency local_quorum of RF 1; the puts are the writer's of a first delivery.");
    println!();
    println!("| writers | puts | puts a second | statements a put | Cassandra CPU a put |");
    println!("|---|---|---|---|---|");
    let mut first = 0;
    for writers in [1u64, 8, 64] {
        let n = if writers == 1 { 3_000 } else { 20_000 };
        let before = store.statements();
        let cpu = cassandra_cpu_us();
        let rate = fill(&store, first, n, writers, 10_000).await;
        let per = (store.statements() - before) as f64 / n as f64;
        let cpu = match (cpu, cassandra_cpu_us()) {
            (Some(a), Some(b)) => format!("{:.0} µs", (b - a) as f64 / n as f64),
            _ => "-".into(),
        };
        println!("| {writers} | {n} | {rate:.0} | {per:.1} | {cpu} |");
        first += n;
    }
    shapes(&store, first).await;
    // A mailbox of 600 wraps, 500 profiles.
    let me = hex32(0x00ee_0000);
    let body = "x".repeat(1500);
    let base = now();
    for i in 0..600u64 {
        store.put_queued(&wrap(1 << 50 | i, &me, base - i * 200, &body), Keep::default(), delivered()).await.unwrap();
    }
    let authors: Vec<String> = (0..500u64).map(|i| hex32(1 << 51 | i)).collect();
    for (i, a) in authors.iter().enumerate() {
        let p = event(1 << 52 | i as u64, a, base - 100, 0, "", &format!("profile {i}"));
        store.put_queued(&p, Keep::default(), delivered()).await.unwrap();
    }
    println!();
    println!("| stored | question | p50 | p95 |");
    println!("|---|---|---|---|");
    reads(&store, &me, &authors, &format!("{} events", first + 1100)).await;
    if let Some(total) = std::env::var("VRELAY_BENCH_FILL").ok().and_then(|v| v.parse::<u64>().ok()) {
        if total > first {
            let started = Instant::now();
            let rate = fill(&store, first, total - first, 64, 100_000).await;
            eprintln!("filled to {total} in {:.0} s, {rate:.0} puts a second", started.elapsed().as_secs_f64());
            reads(&store, &me, &authors, &format!("{total} events")).await;
        }
    }
    if std::env::var("VRELAY_TEST_KEEP").is_err() {
        let session = scylla::client::session_builder::SessionBuilder::new().known_node(&addr).build().await.unwrap();
        session.query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), ()).await.unwrap();
    }
}

/// The text of an event in its index rows or read by its id
/// (`STORE_INDEX_BODY_BYTES`: 1 MiB, the default, against 0): the time of a
/// mailbox read of 50 and of 500 wraps both ways, and the disk of each
/// (two keyspaces, kept: `nodetool flush` then `nodetool tablestats` of
/// `by_tag` and `event` in each, printed at the end). Run by hand:
///
/// ```text
/// VRELAY_TEST_CASSANDRA=<node> cargo test --release -p vrelay-store \
///     --test bench index_bodies -- --ignored --nocapture
/// ```
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn index_bodies() {
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let run = now();
    // Ciphertext does not compress (base64 of it: about 0.9): hex of a hash.
    let body: String = (0..24u64).map(|k| hex32(run ^ k)).collect::<String>()[..1500].to_string();
    println!("| index rows | wraps in the mailbox | read | p50 | p95 | statements a read |");
    println!("|---|---|---|---|---|---|");
    for budget in ["1048576", "0"] {
        let keyspace = format!("vrelay_bodies_{budget}_{run}");
        let cfg = Config::load_from([
            ("VRELAY_STORE_NODES", addr.clone()),
            ("VRELAY_STORE_KEYSPACE", keyspace.clone()),
            ("VRELAY_STORE_POOL_PER_NODE", "4".to_string()),
            ("VRELAY_STORE_INDEX_BODY_BYTES", budget.to_string()),
            ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
        ])
        .unwrap();
        CassandraStore::migrate(&cfg).await.unwrap();
        let store = Arc::new(CassandraStore::open(&cfg, Options::from_config(&cfg)).await.unwrap());
        let me = hex32(0x00bb_0000);
        let base = now();
        for i in 0..600u64 {
            store.put_queued(&wrap(1 << 50 | i, &me, base - 3600 - i, &body), Keep { secs: Some(90 * DAY) }, delivered()).await.unwrap();
        }
        // Other mailboxes beside it, for the disk: a text of its own each.
        let started = Instant::now();
        let puts: Vec<_> = (0..16u64)
            .map(|w| {
                let store = store.clone();
                tokio::spawn(async move {
                    for i in (w..20_000).step_by(16) {
                        let id = 1 << 52 | i;
                        let text: String = (0..24u64).map(|k| hex32(id ^ (k << 32))).collect::<String>()[..1500].to_string();
                        let to = hex32(1 << 40 | (i % 2_000));
                        store.put_queued(&wrap(id, &to, base - (i % (2 * DAY)), &text), Keep { secs: Some(90 * DAY) }, delivered()).await.unwrap();
                    }
                })
            })
            .collect();
        for p in puts {
            p.await.unwrap();
        }
        let rate = 20_000.0 / started.elapsed().as_secs_f64();
        let label = if budget == "0" { "bare (text by id)" } else { "with the text (default)" };
        for n in [50usize, 500] {
            let f = filter(&format!(r##"{{"kinds":[1059,21059],"#p":["{me}"],"limit":{n}}}"##));
            let before = store.statements();
            let (p50, p95) = timed(&store, &f, 100, n).await;
            let per = (store.statements() - before) as f64 / 100.0;
            println!("| {label} | 600 | the newest {n} | {p50:.2} ms | {p95:.2} ms | {per:.1} |");
        }
        eprintln!("{keyspace}: 20 600 wraps of 1.5 KB, {rate:.0} puts a second; kept for nodetool");
    }
}
