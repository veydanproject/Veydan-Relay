// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What the tests share: a small random source, events and filters of the
//! shapes the apps ask, and the plain matcher the index is checked
//! against.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use vrelay_proto::{Event, Filter, FilterLimits, Listen, LiveKey, SubId};
use vrelay_subs::ConnId;

pub const FL: FilterLimits = FilterLimits { max_tag_names: 3 };

/// xorshift64*: enough for tests, the same run every time.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
    pub fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len() as u64) as usize]
    }
}

/// The 64-hex of a number: a key, an id.
pub fn hex(n: u64) -> String {
    format!("{n:064x}")
}

/// An event of any shape; the id and the signature are not checked here.
pub fn event(id: &str, pubkey: &str, created_at: u64, kind: u16, tags: &[Vec<String>]) -> Event {
    let tags: Vec<String> =
        tags.iter().map(|t| format!("[{}]", t.iter().map(|s| format!("\"{s}\"")).collect::<Vec<_>>().join(","))).collect();
    let text = format!(
        "{{\"id\":\"{id}\",\"pubkey\":\"{pubkey}\",\"created_at\":{created_at},\"kind\":{kind},\"tags\":[{}],\"content\":\"\",\"sig\":\"{}\"}}",
        tags.join(","),
        "0".repeat(128)
    );
    Event::parse(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

pub fn tag(name: &str, value: &str) -> Vec<String> {
    vec![name.to_string(), value.to_string()]
}

pub fn filter(json: &str) -> Filter {
    Filter::parse(json, &FL).unwrap_or_else(|e| panic!("{e}: {json}"))
}

pub fn sub(s: &str) -> SubId {
    SubId::new(s, 64).unwrap()
}

/// The small worlds the random cases are drawn from: few values, so that
/// keys meet.
pub const KINDS: &[u16] = &[0, 1, 9, 1059, 30315, 20009];
pub const KEYS: u64 = 6;
pub const IDS: u64 = 6;
pub const GROUPS: &[&str] = &["g0", "g1", "g2", "g3"];
pub const DS: &[&str] = &["veydan", "x", ""];

fn list(rng: &mut Rng, mut one: impl FnMut(&mut Rng) -> String) -> String {
    // Now and then an empty list: a filter that matches nothing.
    let n = if rng.chance(3) { 0 } else { 1 + rng.below(3) };
    let items: Vec<String> = (0..n).map(|_| one(rng)).collect();
    format!("[{}]", items.join(","))
}

/// A random filter: any of its fields, `since`/`until`/`limit` now and
/// then, now and then none that names a key (a peer's).
pub fn random_filter(rng: &mut Rng) -> Filter {
    let mut parts = Vec::new();
    if rng.chance(10) {
        parts.push(format!("\"ids\":{}", list(rng, |r| format!("\"{}\"", hex(r.below(IDS))))));
    }
    if rng.chance(35) {
        parts.push(format!("\"authors\":{}", list(rng, |r| format!("\"{}\"", hex(r.below(KEYS))))));
    }
    if rng.chance(60) {
        parts.push(format!("\"kinds\":{}", list(rng, |r| r.pick(KINDS).to_string())));
    }
    // At most three tag names (FL), as strfry took.
    let mut tags = 0;
    if rng.chance(35) {
        tags += 1;
        parts.push(format!("\"#p\":{}", list(rng, |r| format!("\"{}\"", hex(r.below(KEYS))))));
    }
    if rng.chance(30) {
        tags += 1;
        parts.push(format!("\"#h\":{}", list(rng, |r| format!("\"{}\"", r.pick(GROUPS)))));
    }
    if rng.chance(25) {
        tags += 1;
        parts.push(format!("\"#d\":{}", list(rng, |r| format!("\"{}\"", r.pick(DS)))));
    }
    if tags < 3 && rng.chance(10) {
        parts.push(format!("\"#e\":{}", list(rng, |r| format!("\"{}\"", hex(r.below(IDS))))));
    }
    if rng.chance(15) {
        parts.push(format!("\"since\":{}", 100 + rng.below(10)));
    }
    if rng.chance(15) {
        parts.push(format!("\"until\":{}", 100 + rng.below(10)));
    }
    if rng.chance(15) {
        parts.push(format!("\"limit\":{}", rng.below(3)));
    }
    filter(&format!("{{{}}}", parts.join(",")))
}

/// A random event over the same worlds; a tag now and then twice.
pub fn random_event(rng: &mut Rng) -> Event {
    let mut tags = Vec::new();
    for _ in 0..rng.below(5) {
        match rng.below(6) {
            0 | 1 => tags.push(tag("p", &hex(rng.below(KEYS)))),
            2 => tags.push(tag("h", rng.pick(GROUPS))),
            3 => tags.push(tag("d", rng.pick(DS))),
            4 => tags.push(tag("e", &hex(rng.below(IDS)))),
            _ => tags.push(tag("expiration", "1900000000")),
        }
    }
    event(&hex(rng.below(IDS)), &hex(rng.below(KEYS)), 100 + rng.below(10), *rng.pick(KINDS), &tags)
}

/// The plain matcher: every subscription against every event.
#[derive(Default)]
pub struct Model {
    pub subs: BTreeMap<(ConnId, SubId), Vec<Filter>>,
}

impl Model {
    pub fn add(&mut self, c: ConnId, s: SubId, f: Vec<Filter>) {
        self.subs.insert((c, s), f);
    }
    pub fn remove(&mut self, c: ConnId, s: &SubId) {
        self.subs.remove(&(c, s.clone()));
    }
    pub fn remove_conn(&mut self, c: ConnId) {
        self.subs.retain(|(cc, _), _| *cc != c);
    }
    pub fn matching(&self, e: &Event) -> Vec<(ConnId, SubId)> {
        self.subs.iter().filter(|(_, fs)| fs.iter().any(|f| f.matches(e))).map(|(k, _)| k.clone()).collect()
    }
    /// How many subscriptions listen on each key.
    pub fn counts(&self) -> BTreeMap<LiveKey, usize> {
        let mut out = BTreeMap::new();
        for fs in self.subs.values() {
            for k in keys_of(fs) {
                *out.entry(k).or_insert(0) += 1;
            }
        }
        out
    }
}

/// The keys a subscription listens on, each once.
pub fn keys_of(fs: &[Filter]) -> BTreeSet<LiveKey> {
    let mut out = BTreeSet::new();
    for f in fs.iter().filter(|f| !f.never()) {
        if let Listen::Keys(ks) = f.listen() {
            out.extend(ks);
        }
    }
    out
}

pub fn sorted(mut v: Vec<(ConnId, SubId)>) -> Vec<(ConnId, SubId)> {
    v.sort();
    v
}
