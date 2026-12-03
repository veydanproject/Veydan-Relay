// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The presence memory: what replaces what, what dies, what is let go of
//! first, and the answer a late subscriber gets.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use vrelay_proto::{replaces, Event};
use vrelay_subs::Presence;

const NOW: u64 = 1_800_000_000;

fn cfg(max_entries: usize) -> vrelay_config::Presence {
    let defaults = vrelay_config::Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap().presence;
    vrelay_config::Presence {
        kinds: vec![30315, 21059, 20009, 21390],
        lifetime_secs: Duration::from_secs(300),
        max_entries,
        ephemeral_secs: Duration::from_secs(300),
        shards: 4,
        ..defaults
    }
}

fn beat(id: u64, author: u64, created_at: u64, d: &str, extra: &[Vec<String>]) -> Arc<Event> {
    let mut tags = vec![tag("d", d)];
    tags.extend_from_slice(extra);
    Arc::new(event(&hex(id), &hex(author), created_at, 30315, &tags))
}

fn ids(v: &[Arc<Event>]) -> Vec<String> {
    v.iter().map(|e| e.id().to_hex()).collect()
}

#[test]
fn the_newer_replaces_and_at_a_tie_the_lower_id() {
    let p = Presence::new(&cfg(100), 4);
    assert!(p.put(beat(5, 1, NOW, "veydan", &[]), NOW));
    assert!(!p.put(beat(6, 1, NOW - 1, "veydan", &[]), NOW), "an older one");
    assert!(!p.put(beat(5, 1, NOW, "veydan", &[]), NOW), "itself again");
    assert!(!p.put(beat(7, 1, NOW, "veydan", &[]), NOW), "a tie, a higher id");
    assert!(p.put(beat(3, 1, NOW, "veydan", &[]), NOW), "a tie, a lower id");
    assert!(p.put(beat(9, 1, NOW + 1, "veydan", &[]), NOW), "a newer one");
    assert!(p.put(beat(8, 1, NOW, "focus", &[]), NOW), "another d is another address");
    assert_eq!(p.len(), 2);
    let f = filter(&format!("{{\"kinds\":[30315],\"authors\":[\"{}\"],\"#d\":[\"veydan\"]}}", hex(1)));
    assert_eq!(ids(&p.query(&f, NOW, 500)), [hex(9)]);
    // The same rule as the protocol crate's.
    assert!(replaces(&beat(3, 1, NOW, "x", &[]), &beat(5, 1, NOW, "x", &[])));
}

#[test]
fn ephemeral_and_other_kinds_are_never_kept() {
    let p = Presence::new(&cfg(100), 1);
    for kind in [21059, 20009, 21390, 1, 30078] {
        let e = Arc::new(event(&hex(1), &hex(1), NOW, kind, &[tag("d", "veydan")]));
        assert!(!p.put(e, NOW), "kind {kind}");
        assert!(!p.keeps(kind));
    }
    assert!(p.keeps(30315));
    assert!(p.is_empty());
}

#[test]
fn an_event_dies_at_its_expiration_or_its_lifetime() {
    let p = Presence::new(&cfg(100), 2);
    let f = |a: u64| filter(&format!("{{\"kinds\":[30315],\"authors\":[\"{}\"]}}", hex(a)));
    assert!(p.put(beat(1, 1, NOW, "veydan", &[tag("expiration", &(NOW + 60).to_string())]), NOW));
    assert!(p.put(beat(2, 2, NOW, "veydan", &[]), NOW));
    assert!(!p.put(beat(3, 3, NOW - 300, "veydan", &[]), NOW), "dead on arrival by its lifetime");
    assert!(!p.put(beat(4, 4, NOW, "veydan", &[tag("expiration", &NOW.to_string())]), NOW), "dead by its expiration");
    assert_eq!(p.query(&f(1), NOW + 59, 500).len(), 1);
    assert!(p.query(&f(1), NOW + 60, 500).is_empty(), "never past its expiration, swept or not");
    assert_eq!(p.query(&f(2), NOW + 299, 500).len(), 1);
    assert!(p.query(&f(2), NOW + 300, 500).is_empty(), "never past its lifetime");
    assert_eq!(p.len(), 2, "a query takes nothing out");
    p.sweep(NOW + 300);
    assert!(p.is_empty(), "the sweep lets go");
}

#[test]
fn a_full_memory_lets_go_of_what_dies_first() {
    let p = Presence::new(&cfg(3), 1);
    assert!(p.put(beat(1, 1, NOW, "veydan", &[]), NOW));
    assert!(p.put(beat(2, 2, NOW + 2, "veydan", &[]), NOW));
    assert!(p.put(beat(3, 3, NOW + 1, "veydan", &[]), NOW));
    assert!(p.put(beat(4, 4, NOW + 3, "veydan", &[]), NOW), "the fourth");
    assert_eq!(p.len(), 3);
    let all = filter("{\"kinds\":[30315]}");
    assert_eq!(ids(&p.query(&all, NOW, 500)), [hex(4), hex(2), hex(3)], "the one that dies first went");
    assert!(!p.put(beat(5, 5, NOW - 10, "veydan", &[]), NOW), "one that would die first of all is let go at once");
    assert_eq!(p.len(), 3);
    // A replacement does not grow it.
    assert!(p.put(beat(6, 4, NOW + 4, "veydan", &[]), NOW));
    assert_eq!(p.len(), 3);
}

#[test]
fn a_late_subscriber_gets_what_a_store_would_give() {
    let p = Presence::new(&cfg(1000), 8);
    for a in 0..20u64 {
        assert!(p.put(beat(100 + a, a, NOW - a, "veydan", &[]), NOW));
        assert!(p.put(beat(200 + a, a, NOW, "focus", &[]), NOW));
    }
    let watched: Vec<String> = (0..10u64).map(|a| format!("\"{}\"", hex(a))).collect();
    let f = filter(&format!("{{\"kinds\":[30315],\"authors\":[{}],\"#d\":[\"veydan\"]}}", watched.join(",")));
    let got = p.query(&f, NOW, 500);
    assert_eq!(ids(&got), (0..10u64).map(|a| hex(100 + a)).collect::<Vec<_>>(), "newest first");
    let f = filter(&format!("{{\"kinds\":[30315],\"authors\":[{}],\"#d\":[\"veydan\"],\"limit\":3}}", watched.join(",")));
    assert_eq!(p.query(&f, NOW, 500).len(), 3, "the limit");
    assert_eq!(p.query(&f, NOW, 2).len(), 2, "the cap");
    let f = filter(&format!("{{\"kinds\":[30315],\"authors\":[{}],\"limit\":0}}", watched.join(",")));
    assert!(p.query(&f, NOW, 500).is_empty(), "limit 0: live only");
    let f = filter(&format!("{{\"kinds\":[30315],\"authors\":[{}],\"since\":{}}}", watched.join(","), NOW - 2));
    assert_eq!(p.query(&f, NOW, 500).len(), 13, "since: 10 focus and 3 beats");
    // At one second the lower id first.
    let f = filter(&format!("{{\"authors\":[\"{}\"]}}", hex(0)));
    assert_eq!(ids(&p.query(&f, NOW, 500)), [hex(100), hex(200)]);
    // Without authors: the walk of all.
    let f = filter("{\"kinds\":[30315],\"#d\":[\"focus\"]}");
    assert_eq!(p.query(&f, NOW, 500).len(), 20);
    assert!(p.query(&filter("{\"kinds\":[1]}"), NOW, 500).is_empty());
}

#[test]
fn the_memory_against_a_plain_list() {
    // Random beats of few keys, d values and times: the answer of the
    // memory is the answer of a list that keeps every event and picks.
    let mut rng = Rng::new(7);
    let p = Presence::new(&cfg(1_000_000), 4);
    let mut all: Vec<Arc<Event>> = Vec::new();
    for i in 0..3000u64 {
        let now = NOW + i / 10;
        let e = beat(rng.below(50), rng.below(KEYS), now - rng.below(400), rng.pick(DS), &[]);
        p.put(e.clone(), now);
        if e.created_at() + 300 > now {
            all.push(e);
        }
        if i % 7 == 0 {
            let f = random_filter(&mut rng);
            let got = p.query(&f, now, 500);
            // The plain answer: the newest alive of each address, matched.
            let mut best: std::collections::HashMap<(String, String), Arc<Event>> = Default::default();
            for e in &all {
                let k = (e.pubkey().to_hex(), e.d().to_string());
                match best.get(&k) {
                    Some(b) if !replaces(e, b) => {}
                    _ => {
                        best.insert(k, e.clone());
                    }
                }
            }
            let mut want: Vec<Arc<Event>> =
                best.into_values().filter(|e| e.created_at() + 300 > now && f.matches(e)).collect();
            want.sort_by(|a, b| b.created_at().cmp(&a.created_at()).then(a.id().cmp(b.id())));
            let limit = f.limit().map_or(500, |l| l as usize);
            want.truncate(limit);
            assert_eq!(ids(&got), ids(&want), "{f:?} at {now}");
        }
    }
}
