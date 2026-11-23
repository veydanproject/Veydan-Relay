// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! First numbers of the bus on NATS: submits a second with JetStream's
//! word, and live events of a relay listening to many keys. Not a test:
//!
//! ```text
//! VRELAY_TEST_NATS=127.0.0.1:14222 cargo test --release -p vrelay-bus --test bench -- --ignored --nocapture --test-threads 1
//! ```

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{event, hex64, nats_addr, nats_settings, nats_with};
use futures_util::StreamExt;
use vrelay_bus::nats::NatsBus;
use vrelay_bus::{Bus, RelayName};
use vrelay_proto::{LiveKey, PubKey};

fn rss_mb() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb: f64 = status.lines().find(|l| l.starts_with("VmRSS:")).and_then(|l| l.split_whitespace().nth(1)).and_then(|v| v.parse().ok()).unwrap_or(0.0);
    kb / 1024.0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: VRELAY_TEST_NATS and --ignored --nocapture"]
async fn submits_a_second() {
    let Some(addr) = nats_addr() else { return };
    let body = "x".repeat(1150);
    println!("\nsubmit with JetStream ack, ~1.5 KB events, file storage, 1 replica");
    println!("{:>6} {:>12} {:>10} {:>12} {:>10}", "parts", "submitters", "events", "events/s", "MB/s");
    for parts in [1u32, 16] {
        for submitters in [1usize, 16, 256] {
            let mut s = nats_settings(&addr, parts, 5, 64);
            s.max_bytes = 4 << 30;
            let bus = nats_with(s).await;
            let total: usize = match submitters {
                1 => 3_000,
                16 => 20_000,
                _ => 40_000,
            };
            let events: Vec<_> = (0..total).map(|i| event(1, i as u64 % 5000 + 1, &[], &body)).collect();
            let size = events[0].json().len();
            let events = Arc::new(events);
            let next = Arc::new(AtomicU64::new(0));
            let t = Instant::now();
            let mut tasks = Vec::new();
            for _ in 0..submitters {
                let (bus, events, next) = (bus.clone(), events.clone(), next.clone());
                tasks.push(tokio::spawn(async move {
                    let me = RelayName("bench".into());
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed) as usize;
                        let Some(e) = events.get(i) else { return };
                        bus.submit(e, &me).await.unwrap();
                    }
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
            let secs = t.elapsed().as_secs_f64();
            let rate = total as f64 / secs;
            println!("{parts:>6} {submitters:>12} {total:>10} {rate:>12.0} {:>10.1}   (event {size} B)", rate * size as f64 / 1e6);
            bus.remove().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: VRELAY_TEST_NATS and --ignored --nocapture"]
async fn live_to_a_relay_of_many_keys() {
    let Some(addr) = nats_addr() else { return };
    // `BENCH_LIVE=client` the subscriptions of the client of NATS (as the bus
    // had them), `own` the live connection of its own; each in a process of
    // its own, for the RSS.
    let which = std::env::var("BENCH_LIVE").unwrap_or_default();
    for own in [false, true] {
        if which.is_empty() || which == if own { "own" } else { "client" } {
            many_keys_once(&addr, own).await;
        }
    }
}

async fn many_keys_once(addr: &str, own: bool) {
    const KEYS: u64 = 100_000;
    let mut s = nats_settings(addr, 1, 5, 1 << 16);
    s.live_prefix = format!("{}.bench", s.live_prefix);
    s.own_live = own;
    let relay = Arc::new(NatsBus::connect(s.clone()).await.unwrap());
    let publisher = Arc::new(NatsBus::connect(s.clone()).await.unwrap());
    let mut live = relay.live().await.unwrap();
    let keys: Vec<LiveKey> = (1..=KEYS).map(|n| LiveKey::P(PubKey::from_hex(&hex64(n)).unwrap())).collect();
    let before = rss_mb();
    let t = Instant::now();
    for chunk in keys.chunks(10_000) {
        relay.listen(chunk).await.unwrap();
    }
    relay.client().flush().await.unwrap();
    let listen_secs = t.elapsed().as_secs_f64();
    let after = rss_mb();
    println!("\nlive: one relay listening to {KEYS} keys, {}", if own { "on its own connection" } else { "a subscription of the client each" });
    println!("  listen: {listen_secs:.2} s, RSS of the process {before:.0} MB -> {after:.0} MB ({:.1} KB a subscription)", (after - before) * 1024.0 / KEYS as f64);
    // The subscriptions reach the server before the publisher's events.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let body = "y".repeat(1000);
    let total = 100_000u64;
    // Half to keys listened, half to others; each event has one key of a
    // tag (p), so one publish.
    let events: Vec<_> = (0..total)
        .map(|i| {
            let to = if i % 2 == 0 { 1 + (i * 7919) % KEYS } else { KEYS + 1 + i };
            event(1059, 500_000 + i % 100, &[("p", &hex64(to))], &body)
        })
        .collect();
    let want = total / 2;
    let got = Arc::new(AtomicU64::new(0));
    let g = got.clone();
    let reader = tokio::spawn(async move {
        while let Some(_e) = live.recv().await {
            if g.fetch_add(1, Ordering::Relaxed) + 1 == want {
                return;
            }
        }
    });
    let t = Instant::now();
    for e in &events {
        publisher.publish_live(e).await.unwrap();
    }
    publisher.client().flush().await.unwrap();
    let pub_secs = t.elapsed().as_secs_f64();
    let _ = tokio::time::timeout(Duration::from_secs(60), reader).await;
    let all_secs = t.elapsed().as_secs_f64();
    let got = got.load(Ordering::Relaxed);
    let gaps = relay.gaps().borrow().clone();
    println!(
        "  publish: {total} events ({} publishes) in {pub_secs:.2} s: {:.0} events/s, {:.0} publishes/s",
        total,
        total as f64 / pub_secs,
        total as f64 / pub_secs
    );
    println!("  received: {got} of {want} in {all_secs:.2} s: {:.0} events/s; lost {}", got as f64 / all_secs, gaps.lost);
    let t = Instant::now();
    relay.unlisten(&keys).await.unwrap();
    relay.client().flush().await.unwrap();
    println!("  unlisten {KEYS}: {:.2} s", t.elapsed().as_secs_f64());
}

/// CPU seconds of a process so far, by its /proc/<pid>/stat.
fn cpu_of(pid: &str) -> f64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let after = stat.rsplit_once(')').map_or("", |(_, r)| r);
    let f: Vec<f64> = after.split_whitespace().map(|v| v.parse().unwrap_or(0.0)).collect();
    (f.get(11).copied().unwrap_or(0.0) + f.get(12).copied().unwrap_or(0.0)) / 100.0
}

/// What presence shared by every relay costs NATS (spec/design.md 1,
/// "Presence shared"), against the plain live publish every beat costs
/// anyway, and the other ways weighed: every relay hearing every beat.
/// `NATS_PID` is the pid of nats-server as this machine sees it.
///
/// ```text
/// NATS_PID=<pid> VRELAY_TEST_NATS=127.0.0.1:14222 cargo test --release -p vrelay-bus --test bench -- --ignored --nocapture presence_costs
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: VRELAY_TEST_NATS, NATS_PID and --ignored --nocapture"]
async fn presence_costs() {
    let Some(addr) = nats_addr() else { return };
    let Ok(pid) = std::env::var("NATS_PID") else { return };
    let users: u64 = std::env::var("BENCH_USERS").ok().and_then(|v| v.parse().ok()).unwrap_or(50_000);
    let rounds: u64 = 4;
    let s = nats_settings(&addr, 1, 5, 1 << 16);
    let bus = nats_with(s.clone()).await;
    let p = s.presence.clone().unwrap();
    // The app's beat: `d` veydan, an expiration, a short status.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let exp = (now + 80).to_string();
    let beats: Vec<_> = (0..users * rounds)
        .map(|i| event(30315, 1 + i % users, &[("d", "veydan"), ("expiration", &exp)], r#"{\"status\":\"online\",\"device\":\"phone\"}"#))
        .collect();
    let size = beats[0].json().len();
    let n = beats.len() as f64;
    println!("\npresence: {users} users, {rounds} beats each, a beat {size} B");
    let client = bus.client().clone();
    let cpu = || cpu_of(&pid);

    // 1. The live publish every beat costs anyway (no relay listens).
    let (c0, t) = (cpu(), Instant::now());
    for e in &beats {
        bus.publish_live(e).await.unwrap();
    }
    client.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let live_us = (cpu() - c0) * 1e6 / n;
    println!("  live publish:            {live_us:6.2} µs of NATS a beat ({:.0} beats/s sent)", n / t.elapsed().as_secs_f64());

    // 2. Kept for every relay: a plain publish into the stream in memory.
    let (c0, t) = (cpu(), Instant::now());
    for e in &beats {
        bus.remember(e, now + 80).await.unwrap();
    }
    client.flush().await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    let mut stream = js.get_stream(&p.stream).await.unwrap();
    while stream.info().await.unwrap().state.messages < users {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let kept_us = (cpu() - c0) * 1e6 / n;
    let st = stream.info().await.unwrap().state.clone();
    println!(
        "  kept (plain publish):    {kept_us:6.2} µs of NATS a beat ({:.0} beats/s), {} kept, {:.0} B a user in the stream",
        n / t.elapsed().as_secs_f64(),
        st.messages,
        st.bytes as f64 / st.messages.max(1) as f64
    );

    // 3. The same with JetStream's word awaited (64 at once).
    let beats = Arc::new(beats);
    let next = Arc::new(AtomicU64::new(0));
    let (c0, t) = (cpu(), Instant::now());
    let mut tasks = Vec::new();
    for _ in 0..64 {
        let (js, beats, next, prefix) = (js.clone(), beats.clone(), next.clone(), p.prefix.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed) as usize;
                let Some(e) = beats.get(i) else { return };
                let mut h = async_nats::HeaderMap::new();
                h.insert("Nats-TTL", "80s");
                js.publish_with_headers(vrelay_bus::subject::presence(&prefix, e), h, e.json_bytes().clone()).await.unwrap().await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let acked_us = (cpu() - c0) * 1e6 / n;
    println!("  kept (word awaited):     {acked_us:6.2} µs of NATS a beat ({:.0} beats/s)", n / t.elapsed().as_secs_f64());

    // 4. A question of the presence of 500 contacts, and of 50.
    for contacts in [500u64, 50] {
        let asks = 400u64;
        let mut lat = Vec::new();
        let (c0, t) = (cpu(), Instant::now());
        for q in 0..asks {
            let authors: Vec<PubKey> = (0..contacts).map(|i| PubKey::from_hex(&hex64(1 + (q * 7919 + i * 104_729) % users)).unwrap()).collect();
            let a = Instant::now();
            let got = bus.recall(&authors, &[30315], Some(&["veydan".to_string()])).await.unwrap();
            lat.push(a.elapsed());
            assert!(got.len() as u64 >= contacts - 1, "{} of {contacts}", got.len());
        }
        let secs = t.elapsed().as_secs_f64();
        let per = (cpu() - c0) * 1e6 / asks as f64;
        lat.sort();
        println!(
            "  recall of {contacts:3} contacts:   {per:7.1} µs of NATS a question, {:.2} ms mean, p99 {:.2} ms ({:.0} questions/s on one connection)",
            secs * 1e3 / asks as f64,
            lat[lat.len() * 99 / 100].as_secs_f64() * 1e3,
            asks as f64 / secs
        );
    }

    // 5. The other way: every relay hears every beat. One relay listening
    // to all of them, what NATS pays more, and what reading one costs it.
    let all = format!("{}.e.*.*.*.1", s.live_prefix);
    let mut sub = client.subscribe(all).await.unwrap();
    client.flush().await.unwrap();
    let want = beats.len();
    let reader = tokio::spawn(async move {
        let mut got = Vec::with_capacity(want);
        while let Some(m) = sub.next().await {
            got.push(m.payload);
            if got.len() == want {
                break;
            }
        }
        got
    });
    let (c0, t) = (cpu(), Instant::now());
    for e in beats.iter() {
        bus.publish_live(e).await.unwrap();
    }
    client.flush().await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(120), reader).await.unwrap().unwrap();
    let heard_us = (cpu() - c0) * 1e6 / n;
    let secs = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let parsed = got.into_iter().filter_map(|b| vrelay_proto::Event::from_bytes(b).ok()).count();
    let parse_us = t.elapsed().as_secs_f64() * 1e6 / parsed as f64;
    println!(
        "  every beat to one relay: {heard_us:6.2} µs of NATS a beat ({:.0} beats/s delivered), {parse_us:.2} µs to read one, {:.0} KB/s a relay at 66 000 beats/s",
        n / secs,
        66_000.0 * size as f64 / 1024.0
    );
    bus.remove().await.unwrap();
}
