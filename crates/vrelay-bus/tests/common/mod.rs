// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What the contract and the bench share: events, and the two buses.

#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use vrelay_bus::memory::MemoryBus;
use vrelay_bus::nats::NatsBus;
use vrelay_bus::{Bus, Settings};
use vrelay_config::Config;
use vrelay_proto::Event;

static NEXT: AtomicU64 = AtomicU64::new(1);

pub fn hex64(n: u64) -> String {
    format!("{n:064x}")
}

/// An event of `kind` by `author` with `tags`; a fresh id each time (the
/// bus checks no id nor signature).
pub fn event(kind: u16, author: u64, tags: &[(&str, &str)], content: &str) -> Event {
    let n = NEXT.fetch_add(1, Ordering::Relaxed) + (std::process::id() as u64) * 1_000_000_000;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let tags: Vec<String> = tags.iter().map(|(k, v)| format!("[\"{k}\",\"{v}\"]")).collect();
    let json = format!(
        r#"{{"id":"{}","pubkey":"{}","created_at":{now},"kind":{kind},"tags":[{}],"content":"{content}","sig":"{}"}}"#,
        hex64(n),
        hex64(author),
        tags.join(","),
        "0".repeat(128)
    );
    Event::parse(&json).unwrap()
}

pub fn defaults() -> Settings {
    let c = Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap();
    // The events of these tests carry no signature (common::event).
    Settings { verify_live: false, ..Settings::from_config(&c) }
}

pub fn memory(parts: u32, window: u32, max_deliver: u32, queue: usize) -> Arc<dyn Bus> {
    Arc::new(MemoryBus::with(parts, window, max_deliver, queue))
}

/// The address of the NATS of the tests, if given.
pub fn nats_addr() -> Option<String> {
    std::env::var("VRELAY_TEST_NATS").ok().filter(|a| !a.is_empty())
}

/// Settings of a NATS bus of its own: a stream, subjects and consumers no
/// other test shares.
pub fn nats_settings(addr: &str, parts: u32, max_deliver: u32, queue: usize) -> Settings {
    let tag = format!("t{}x{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
    let mut s = defaults();
    s.servers = vec![format!("nats://{addr}")];
    s.stream = format!("VRT_{tag}");
    s.queue_prefix = format!("vrt.{tag}.w");
    s.ack_prefix = format!("vrt.{tag}.ack");
    s.live_prefix = format!("vrt.{tag}.l");
    s.consumer = format!("vrt_{tag}");
    if let Some(p) = &mut s.presence {
        p.stream = format!("VRTP_{tag}");
        p.prefix = format!("vrt.{tag}.pr");
        // Many tests at once: the memory NATS reserves for each stays small.
        p.max_bytes = 1 << 20;
    }
    s.partitions = parts;
    s.max_deliver = max_deliver;
    s.queue_events = queue;
    s.ack_wait = Duration::from_secs(2);
    // Many streams at once: what NATS reserves of its disk stays small.
    s.max_bytes = 64 << 20;
    s
}

pub async fn nats_with(s: Settings) -> Arc<NatsBus> {
    let bus = NatsBus::connect(s).await.expect("NATS of VRELAY_TEST_NATS");
    bus.setup().await.expect("setup");
    bus.setup().await.expect("setup twice changes nothing");
    Arc::new(bus)
}

pub async fn nats(parts: u32, window: u32, streams: u32, max_deliver: u32, queue: usize) -> Option<Arc<NatsBus>> {
    let addr = nats_addr()?;
    let mut s = nats_settings(&addr, parts, max_deliver, queue);
    s.window = window;
    s.streams = streams;
    Some(nats_with(s).await)
}
