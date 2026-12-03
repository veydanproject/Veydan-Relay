// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A node of three that stops for a moment (a pause of its collector; the
//! measured in a load test at RF 3: p95 stalls of 1-2 s with no error):
//! what a put sees, by `STORE_SPECULATIVE_MS`.
//!
//! `VRELAY_TEST_CASSANDRA_CLUSTER=<host:port>,…` (three nodes, one
//! datacenter `dc1`), `VRELAY_TEST_STALL_SECS` (30): a keyspace of three
//! copies of its own, 64 writers putting gift wraps one after another at
//! `local_quorum`, a line a second of the slowest put and how many took
//! longer than 500 ms. A node is paused from outside meanwhile (`docker
//! pause` for two seconds); run it with `VRELAY_STORE_SPECULATIVE_MS=0` and
//! without to compare. Reported only: the machine decides the numbers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use vrelay_config::Config;
use vrelay_proto::Event;
use vrelay_store::cassandra::{CassandraStore, Options};
use vrelay_store::{Keep, Queued, Store};

fn wrap(n: u64, run: u64) -> Event {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let json = format!(
        r#"{{"id":"{:032x}{:032x}","pubkey":"{:064x}","created_at":{now},"kind":1059,"tags":[["p","{:064x}"]],"content":"x","sig":"{}"}}"#,
        run,
        n,
        n % 997,
        n % 1499,
        "0".repeat(128)
    );
    Event::parse(&json).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_node_of_three() {
    let Ok(nodes) = std::env::var("VRELAY_TEST_CASSANDRA_CLUSTER") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA_CLUSTER not set");
        return;
    };
    let secs: u64 = std::env::var("VRELAY_TEST_STALL_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(30);
    let run = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let mut vars = vec![
        ("VRELAY_ENV_FILE".to_string(), "/nonexistent".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY".to_string(), "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS".to_string(), "relay.test".to_string()),
        ("VRELAY_STORE_NODES".to_string(), nodes),
        ("VRELAY_STORE_KEYSPACE".to_string(), format!("vrelay_stall_{run}")),
        ("VRELAY_STORE_REPLICATION_FACTOR".to_string(), "3".to_string()),
    ];
    if let Ok(ms) = std::env::var("VRELAY_STORE_SPECULATIVE_MS") {
        vars.push(("VRELAY_STORE_SPECULATIVE_MS".to_string(), ms));
    }
    let cfg = Config::load_from(vars).unwrap();
    // A schema just made may not have reached every node yet.
    let mut tries = 0;
    while let Err(e) = CassandraStore::migrate(&cfg).await {
        tries += 1;
        assert!(tries < 5, "migrate: {e}");
        eprintln!("migrate again: {e}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let store = Arc::new(CassandraStore::open(&cfg, Options::from_config(&cfg)).await.expect("open"));
    eprintln!("speculative after {:?}; pause a node now", cfg.store.speculative_ms);
    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    // Per second: the slowest put (µs), the puts over 500 ms, the puts.
    let seconds: Arc<Mutex<Vec<(u64, u64, u64)>>> = Arc::new(Mutex::new(vec![(0, 0, 0); secs as usize + 2]));
    let next = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..64 {
        let (store, seconds, next, failed) = (store.clone(), seconds.clone(), next.clone(), failed.clone());
        tasks.spawn(async move {
            while Instant::now() < end {
                let n = next.fetch_add(1, Ordering::Relaxed);
                let e = wrap(n, run);
                let at_us = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64;
                let t = Instant::now();
                let r = store.put_queued(&e, Keep { secs: Some(3600) }, Queued { first: true, at_us }).await;
                let took = t.elapsed();
                if r.is_err() {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
                let s = t.duration_since(start).as_secs() as usize;
                let mut g = seconds.lock().unwrap();
                if let Some(row) = g.get_mut(s) {
                    row.0 = row.0.max(took.as_micros() as u64);
                    row.1 += u64::from(took > Duration::from_millis(500));
                    row.2 += 1;
                }
            }
        });
    }
    while tasks.join_next().await.is_some() {}
    eprintln!("second  puts  slowest_ms  over_500ms");
    for (s, (slowest, over, puts)) in seconds.lock().unwrap().iter().enumerate().take(secs as usize) {
        eprintln!("{s:>6} {puts:>6} {:>10.1} {over:>10}", *slowest as f64 / 1000.0);
    }
    eprintln!("failed puts: {}", failed.load(Ordering::Relaxed));
}
