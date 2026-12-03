// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The subjects an event is published under and those a relay subscribes
//! to agree: on random events and filters, an event a filter matches comes
//! to a relay that listens as `Filter::listen` says, and a key or "all"
//! hears an event once, and only an event of that key.

use serde_json::{json, Value};
use vrelay_bus::subject::{live, live_all, published, tag_keys, LIVE_ONLY, STORED};
use vrelay_proto::{Event, EventId, Filter, FilterLimits, Listen, LiveKey, PubKey};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len() as u64) as usize]
    }
    fn some<T: Clone>(&mut self, of: &[T], max: u64) -> Vec<T> {
        (0..self.below(max + 1)).map(|_| self.pick(of).clone()).collect()
    }
}

/// A subject of NATS against a subscription: `*` one token, `>` the rest.
fn hears(sub: &str, subject: &str) -> bool {
    let (mut s, mut t) = (sub.split('.'), subject.split('.'));
    loop {
        match (s.next(), t.next()) {
            (None, None) => return true,
            (Some(">"), Some(_)) => return true,
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}

fn copies(sub: &str, subjects: &[String]) -> usize {
    subjects.iter().filter(|s| hears(sub, s)).count()
}

#[test]
fn a_matching_filter_hears_the_event_and_each_key_hears_it_once() {
    const P: &str = "vrelay.live";
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let hexes: Vec<String> = (0..4).map(|i| format!("{i:x}").repeat(64)).collect();
    let words = ["", "a", "b", "veydan", "feed", "a.b", "-61", "x y"];
    let kinds = [0u16, 1, 3, 5, 9, 1059, 1390, 10050, 20009, 21059, 21390, 30078, 30315, 30390];
    let names = ["p", "e", "h", "d", "c", "s", "t", "-", "subject"];
    let (mut checked, mut matched, mut everything) = (0, 0, 0);
    for _ in 0..500 {
        let tags: Vec<Value> = (0..rng.below(6))
            .map(|_| {
                let name = *rng.pick(&names);
                let value = if name == "p" || name == "e" { rng.pick(&hexes).clone() } else { rng.pick(&words).to_string() };
                if name != "p" && name != "e" && rng.below(5) == 0 { json!([name]) } else { json!([name, value]) }
            })
            .collect();
        let v = json!({
            "id": rng.pick(&hexes), "pubkey": rng.pick(&hexes), "created_at": 100 + rng.below(5),
            "kind": rng.pick(&kinds), "tags": tags, "content": "x", "sig": "0".repeat(128),
        });
        let event = Event::parse(&v.to_string()).unwrap();
        // Both publishers: a key hears an event whoever published it.
        let origin = if rng.below(2) == 0 { STORED } else { LIVE_ONLY };
        let subjects = published(P, origin, &event, usize::MAX);
        assert!(subjects.iter().all(|s| s.starts_with(&format!("{P}.{origin}."))), "{subjects:?}");
        // The author, the id and the served tags (vrelay_config::served).
        let mut keys = vec![LiveKey::Author(*event.pubkey()), LiveKey::Id(*event.id())];
        keys.extend(tag_keys(&event, usize::MAX));

        // Each key of the event hears it once; a key it does not carry, never.
        let mut universe: Vec<LiveKey> = keys.clone();
        for h in &hexes {
            let k = PubKey::from_hex(h).unwrap();
            universe.extend([LiveKey::P(k), LiveKey::Author(k), LiveKey::Id(EventId(k.0))]);
        }
        for w in words {
            universe.extend([LiveKey::H(w.into()), LiveKey::Tag(b'd', w.into()), LiveKey::Tag(b'c', w.into())]);
        }
        for k in &universe {
            let want = usize::from(keys.contains(k));
            assert_eq!(copies(&live(P, k), &subjects), want, "{k:?} on {}: {subjects:?}", event.json());
        }
        assert_eq!(copies(&live_all(P), &subjects), 1, "all hears each event once: {subjects:?}");

        for _ in 0..40 {
            let mut f = serde_json::Map::new();
            if rng.below(4) == 0 {
                f.insert("ids".into(), json!(rng.some(&hexes, 2)));
            }
            if rng.below(3) == 0 {
                f.insert("authors".into(), json!(rng.some(&hexes, 2)));
            }
            if rng.below(2) == 0 {
                f.insert("kinds".into(), json!(rng.some(&kinds, 3)));
            }
            for name in ["p", "e", "h", "d", "c"] {
                if rng.below(4) == 0 {
                    let pool: Vec<String> =
                        if name == "p" || name == "e" { hexes.clone() } else { words.iter().map(|w| w.to_string()).collect() };
                    f.insert(format!("#{name}"), json!(rng.some(&pool, 3)));
                }
            }
            let fv = Value::Object(f);
            let filter = Filter::from_value(&fv, &FilterLimits { max_tag_names: 5 }).unwrap();
            checked += 1;
            if !filter.matches(&event) {
                continue;
            }
            matched += 1;
            let subs: Vec<String> = match filter.listen() {
                Listen::Keys(ks) => ks.iter().map(|k| live(P, k)).collect(),
                Listen::Everything => {
                    everything += 1;
                    vec![live_all(P)]
                }
            };
            assert!(
                subs.iter().any(|s| copies(s, &subjects) > 0),
                "{fv} matches {} but hears none of {subjects:?} by {subs:?}",
                event.json()
            );
        }
    }
    assert_eq!(checked, 20_000);
    assert!(matched > 1_000 && everything > 10, "the generator makes matches of both sorts: {matched} {everything}");
}
