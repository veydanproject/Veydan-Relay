// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The index under the load of one `serve` process, timed on the machine
//! that runs it:
//! `cargo test --release -p vrelay-subs --test bench -- --ignored --nocapture --test-threads 1`
//!
//! 100 000 connections (`VRELAY_SUBS_BENCH_CONNS` for another number),
//! each with the subscriptions the app opens (spec/compat.md, section 5;
//! spec/design.md, section 2). Memory is counted by the allocator of this
//! test binary: the bytes asked for, not the allocator's own overhead.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use common::*;
use vrelay_proto::{Event, Filter, SubId};
use vrelay_subs::{fan_out, ConnId, Index, Interest};

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LIVE.fetch_add(new as isize - l.size() as isize, Ordering::Relaxed);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

fn live() -> isize {
    LIVE.load(Ordering::Relaxed)
}

/// The world: users 0..n, each in 5 groups of 50, 20 contacts, 100
/// profiles watched; the first 50 000 read one big channel.
struct World {
    n: u64,
    groups: u64,
}

const GROUPS_EACH: u64 = 5;
const GROUP_SIZE: u64 = 50;
const CONTACTS: u64 = 20;
const PROFILES: u64 = 100;
const BIG_CHANNEL: u64 = 50_000;

fn quoted(v: impl IntoIterator<Item = String>) -> String {
    v.into_iter().map(|s| format!("\"{s}\"")).collect::<Vec<_>>().join(",")
}

impl World {
    fn new(n: u64) -> World {
        World { n, groups: (n * GROUPS_EACH / GROUP_SIZE).max(1) }
    }
    fn user(&self, u: u64) -> String {
        hex(u)
    }
    fn device(&self, u: u64) -> String {
        hex(self.n + u)
    }
    fn groups_of(&self, u: u64) -> impl Iterator<Item = String> + '_ {
        (0..GROUPS_EACH).map(move |j| format!("g{}", (u + j * 2003) % self.groups))
    }
    fn contacts(&self, u: u64) -> impl Iterator<Item = String> + '_ {
        (0..CONTACTS).map(move |k| hex((u + 1 + k * 7919) % self.n))
    }
    fn profiles(&self, u: u64) -> impl Iterator<Item = String> + '_ {
        (0..PROFILES).map(move |k| hex((u + 3 + k * 104_729) % self.n))
    }

    /// The subscriptions of user `u`: (shape, filter).
    fn subs(&self, u: u64) -> Vec<(&'static str, Filter)> {
        let me = self.user(u);
        let mut out = vec![
            ("inbox", filter(&format!("{{\"kinds\":[1059,21059],\"#p\":[\"{me}\"],\"since\":1800000000}}"))),
            ("keys", filter(&format!("{{\"kinds\":[1059],\"#p\":[\"{}\"]}}", self.device(u)))),
            ("groups", filter(&format!("{{\"kinds\":[9,20009],\"#h\":[{}]}}", quoted(self.groups_of(u))))),
            ("profiles", filter(&format!("{{\"kinds\":[0],\"authors\":[{}]}}", quoted(self.profiles(u))))),
            (
                "presence",
                filter(&format!("{{\"kinds\":[30315],\"authors\":[{}],\"#d\":[\"veydan\"]}}", quoted(self.contacts(u)))),
            ),
            ("relays", filter(&format!("{{\"kinds\":[10050],\"authors\":[{}]}}", quoted(self.contacts(u))))),
            ("follows", filter(&format!("{{\"kinds\":[3],\"authors\":[\"{me}\"]}}"))),
            ("relations", filter(&format!("{{\"kinds\":[30078],\"authors\":[\"{me}\"],\"#d\":[\"relations\",\"links\"]}}"))),
            (
                "channels",
                filter(&format!("{{\"kinds\":[1390,1391],\"#h\":[\"ch{}\",\"ch{}\"]}}", u % 1000, (u * 7) % 1000)),
            ),
            ("cards", filter(&format!("{{\"kinds\":[30390],\"#d\":[\"ch{}\",\"ch{}\"]}}", u % 1000, (u * 7) % 1000))),
        ];
        if u < BIG_CHANNEL {
            out.push(("big", filter("{\"kinds\":[1390,1391,1392,1393],\"#h\":[\"big\"]}")));
        }
        out
    }

    fn add_user(&self, index: &Index, u: u64) {
        for (shape, f) in self.subs(u) {
            index.add(ConnId(u), sub(&format!("{shape}-{u}")), vec![f]);
        }
    }
}

fn conns() -> u64 {
    std::env::var("VRELAY_SUBS_BENCH_CONNS").ok().and_then(|v| v.parse().ok()).unwrap_or(100_000)
}

fn per_call(name: &str, n: u32, mut f: impl FnMut() -> usize) -> f64 {
    let mut found = 0;
    for _ in 0..n / 10 + 1 {
        found = f();
    }
    let start = Instant::now();
    for _ in 0..n {
        black_box(f());
    }
    let ns = start.elapsed().as_nanos() as f64 / f64::from(n);
    println!("{name:<58} {:>10.0} ns  {found:>6} found  {:>8.1} ns each", ns, ns / found.max(1) as f64);
    ns
}

fn wrap_to(w: &World, u: u64, i: u64) -> Event {
    event(&hex(1 << 40 | i), &hex(w.n * 3 + i), 1_800_000_100, 1059, &[tag("p", &w.user(u)), tag("expiration", "1900000000")])
}

#[test]
#[ignore = "a benchmark: run it with --release --ignored --nocapture"]
fn bench_bytes_per_subscription() {
    let w = World::new(conns());
    println!("bytes per subscription, by shape (10 000 of one shape in an empty index):");
    let shapes: Vec<&str> = w.subs(0).iter().map(|(s, _)| *s).collect();
    for (i, shape) in shapes.iter().enumerate() {
        let index = Index::new(16);
        // The filters are made first: what the index adds is measured.
        let mut fs: Vec<Option<Filter>> = (0..10_000).map(|u| Some(w.subs(u)[i].1.clone())).collect();
        let mut ids: Vec<Option<SubId>> = (0..10_000).map(|u| Some(sub(&format!("{shape}-{u}")))).collect();
        // The heap of the filter alone: a clone of the ones made.
        let filter_bytes = {
            let before = live();
            let copy: Vec<Filter> = fs.iter().flatten().cloned().collect();
            let b = live() - before - (copy.capacity() * std::mem::size_of::<Filter>()) as isize;
            drop(copy);
            b
        };
        // What the index adds: the outer lists stay, so their buffers do
        // not count; the id's text is counted as the index's.
        let before = live();
        for u in 0..fs.len() {
            let (f, id) = (fs[u].take().unwrap(), ids[u].take().unwrap());
            index.add(ConnId(u as u64), id, vec![f]);
        }
        let added = (live() - before) as f64 / 10_000.0;
        let ids_text = (ids.len() * (16 + format!("{shape}-5000").len())) as f64 / 10_000.0;
        // `added` holds the filter's struct (moved into the index) but not
        // its heap (made before).
        let heap = filter_bytes as f64 / 10_000.0;
        let total = added + ids_text + heap;
        let filters = heap + std::mem::size_of::<Filter>() as f64;
        println!(
            "  {shape:<10} {total:>8.0} B = the filter {filters:>6.0} B + the index {:>6.0} B ({} keys)",
            total - filters,
            index.key_count().0
        );
    }
    let before = live();
    let index = Index::new(1024);
    let start = Instant::now();
    for u in 0..w.n {
        w.add_user(&index, u);
    }
    let took = start.elapsed();
    let bytes = live() - before;
    println!(
        "{} connections, {} subscriptions, {:?} keys: {:.0} MB, {:.0} B a subscription, built in {:.1?} ({:.0} ns an add)",
        w.n,
        index.len(),
        index.key_count(),
        bytes as f64 / 1e6,
        bytes as f64 / index.len() as f64,
        took,
        took.as_nanos() as f64 / index.len() as f64
    );
}

#[test]
#[ignore = "a benchmark: run it with --release --ignored --nocapture"]
fn bench_matches_and_changes() {
    let w = World::new(conns());
    let index = Index::new(1024);
    for u in 0..w.n {
        w.add_user(&index, u);
    }
    println!("{} connections, {} subscriptions", w.n, index.len());
    let mut rng = Rng::new(1);
    // (a) a wrap to one #p.
    let wraps: Vec<Event> = (0..1000).map(|i| wrap_to(&w, rng.below(w.n), i)).collect();
    let mut i = 0;
    per_call("(a) wrap to one #p", 200_000, || {
        i += 1;
        index.matches(&wraps[i % wraps.len()], |c, s| {
            black_box((c, s));
        })
    });
    // (b) an event of a group of 50.
    let posts: Vec<Event> = (0..1000)
        .map(|i| {
            let g = format!("g{}", rng.below(w.groups));
            event(&hex(2 << 40 | i), &hex(rng.below(w.n)), 1_800_000_100, 9, &[tag("h", &g)])
        })
        .collect();
    per_call("(b) group event to a group of 50", 100_000, || {
        i += 1;
        index.matches(&posts[i % posts.len()], |c, s| {
            black_box((c, s));
        })
    });
    // (c) a post of the big channel.
    let post = event(&hex(3 << 40), &hex(7), 1_800_000_100, 1390, &[tag("h", "big"), tag("c", "feed")]);
    per_call("(c) channel post to 50 000 on this process", 200, || {
        index.matches(&post, |c, s| {
            black_box((c, s));
        })
    });
    let mut frames = 0;
    per_call("(c) fan_out of it, distinct sub ids, sink drops", 100, || {
        let f = fan_out(&index, &post, |c, f| {
            black_box((c, f));
        });
        frames = f.frames;
        f.recipients
    });
    println!("    frames made: {frames}");
    let mut sink: Vec<(ConnId, vrelay_subs::Frame)> = Vec::with_capacity(60_000);
    per_call("(c) fan_out, distinct ids, frames kept (as queued)", 50, || {
        sink.clear();
        fan_out(&index, &post, |c, f| sink.push((c, f))).recipients
    });
    sink.clear();
    // The same 50 000 under one id text.
    let one = Index::new(1024);
    for u in 0..BIG_CHANNEL.min(w.n) {
        one.add(ConnId(u), sub("live"), vec![filter("{\"kinds\":[1390],\"#h\":[\"big\"]}")]);
    }
    per_call("(c) fan_out, one id text for all", 100, || {
        fan_out(&one, &post, |c, f| {
            black_box((c, f));
        })
        .recipients
    });
    drop(one);
    let contiguous_ns = {
        let f = vrelay_subs::Frame::new("x", &post);
        let n = 100_000;
        let start = Instant::now();
        for _ in 0..n {
            black_box(vrelay_subs::Frame::new("abcdefabcdefabcdefabcdefabcdefab", &post).bytes());
        }
        let ns = start.elapsed().as_nanos() as f64 / n as f64;
        black_box(f);
        ns
    };
    println!("    a frame made and joined in one piece (a recipient's own copy): {contiguous_ns:.0} ns for {} B", post.json().len());
    // (d) a presence beat of a key 20 contacts watch.
    let x = w.n / 2;
    let beats: Vec<Event> =
        (0..1000).map(|i| event(&hex(4 << 40 | i), &w.user(x + i), 1_800_000_100, 30315, &[tag("d", "veydan")])).collect();
    per_call("(d) presence beat watched by 20 contacts", 100_000, || {
        i += 1;
        index.matches(&beats[i % beats.len()], |c, s| {
            black_box((c, s));
        })
    });
    // A profile of the same key: 100 watch it.
    let profile = event(&hex(5 << 40), &w.user(x), 1_800_000_100, 0, &[]);
    per_call("    a profile (kind 0) of that key, 100 watch it", 100_000, || {
        index.matches(&profile, |c, s| {
            black_box((c, s));
        })
    });
    let nobody = event(&hex(6 << 40), &hex(w.n * 9), 1_800_000_100, 1, &[tag("e", &hex(1)), tag("t", "x")]);
    per_call("    an event nobody waits for", 200_000, || index.matches(&nobody, |_, _| {}));

    // add and remove on the full index, by shape.
    println!("add + remove on the full index:");
    for shape in ["inbox", "groups", "profiles", "presence", "big"] {
        let u = 7;
        let f = w.subs(u).into_iter().find(|(s, _)| *s == shape).unwrap().1;
        let n = 20_000u32;
        let mut adds = Duration::ZERO;
        let mut removes = Duration::ZERO;
        for k in 0..n {
            let c = ConnId(10_000_000 + u64::from(k));
            let id = sub("bench");
            let t = Instant::now();
            black_box(index.add(c, id.clone(), vec![f.clone()]));
            adds += t.elapsed();
            let t = Instant::now();
            black_box(index.remove(c, &id));
            removes += t.elapsed();
        }
        println!(
            "  {shape:<10} add {:>7.0} ns   remove {:>7.0} ns   (the clone of the filter in add)",
            adds.as_nanos() as f64 / f64::from(n),
            removes.as_nanos() as f64 / f64::from(n)
        );
    }
    // A whole connection, opened and gone.
    let n = 2000;
    let start = Instant::now();
    for k in 0..n {
        w.add_user(&index, w.n + 20_000_000 + k);
    }
    let opened = start.elapsed();
    let start = Instant::now();
    for k in 0..n {
        index.remove_conn(ConnId(w.n + 20_000_000 + k));
    }
    let gone = start.elapsed();
    println!(
        "  a connection of {} subscriptions: open {:.1} µs (filters made from JSON included), gone {:.1} µs",
        w.subs(0).len(),
        opened.as_nanos() as f64 / n as f64 / 1000.0,
        gone.as_nanos() as f64 / n as f64 / 1000.0
    );
    // 50 000 readers of the big channel leaving one by one.
    let start = Instant::now();
    for u in 0..BIG_CHANNEL.min(w.n) {
        index.remove(ConnId(u), &sub(&format!("big-{u}")));
    }
    println!(
        "  the 50 000 readers of the big channel leave one by one: {:.0} ns each",
        start.elapsed().as_nanos() as f64 / BIG_CHANNEL.min(w.n) as f64
    );
}

/// What the changes and the matches do to each other: 8 threads open and
/// close, 2 match, for `secs`.
struct Mixed {
    changes_per_sec: f64,
    matches_per_sec: f64,
    p50_us: f64,
    p99_us: f64,
    max_us: f64,
}

fn report(name: &str, m: &Mixed) {
    println!(
        "  {name:<34} changes {:>9.0}/s   matches {:>8.0}/s   match p50 {:>6.1} µs  p99 {:>7.1} µs  max {:>8.1} µs",
        m.changes_per_sec, m.matches_per_sec, m.p50_us, m.p99_us, m.max_us
    );
}

fn percentiles(mut v: Vec<u64>) -> (f64, f64, f64) {
    v.sort_unstable();
    if v.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    let at = |q: f64| v[((v.len() - 1) as f64 * q) as usize] as f64 / 1000.0;
    (at(0.5), at(0.99), *v.last().unwrap() as f64 / 1000.0)
}

fn events_for_matching(w: &World, rng: &mut Rng) -> Vec<Event> {
    (0..3000u64)
        .map(|i| match i % 3 {
            0 => wrap_to(w, rng.below(w.n), i),
            1 => event(&hex(2 << 40 | i), &hex(rng.below(w.n)), 1_800_000_100, 9, &[tag("h", &format!("g{}", rng.below(w.groups)))]),
            _ => event(&hex(4 << 40 | i), &w.user(rng.below(w.n)), 1_800_000_100, 30315, &[tag("d", "veydan")]),
        })
        .collect()
}

/// One change of a writer: a connection of its own gets or loses a
/// subscription of one of the shapes.
fn change_filters(w: &World, rng: &mut Rng) -> Vec<Filter> {
    let u = rng.below(w.n);
    let subs = w.subs(u);
    vec![subs[[0, 2, 4][rng.below(3) as usize]].1.clone()]
}

fn mixed_direct(w: &Arc<World>, index: &Arc<Index>, secs: Duration, writers: u64, matchers: u64) -> Mixed {
    let stop = Arc::new(AtomicBool::new(false));
    let changes = Arc::new(AtomicU64::new(0));
    let mut threads = Vec::new();
    for t in 0..writers {
        let (w, index, stop, changes) = (w.clone(), index.clone(), stop.clone(), changes.clone());
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng::new(t + 10);
            // A pool of filters made before: the change is timed, not the
            // reading of JSON.
            let pool: Vec<Vec<Filter>> = (0..256).map(|_| change_filters(&w, &mut rng)).collect();
            let mut k = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let c = ConnId(1 << 40 | t << 32 | (k % 1000));
                let id = sub("m");
                black_box(index.add(c, id.clone(), pool[(k % 256) as usize].clone()));
                if k >= 500 {
                    let old = ConnId(1 << 40 | t << 32 | ((k - 500) % 1000));
                    black_box(index.remove(old, &id));
                }
                k += 1;
                changes.fetch_add(2, Ordering::Relaxed);
            }
            Vec::new()
        }));
    }
    for t in 0..matchers {
        let (w, index, stop) = (w.clone(), index.clone(), stop.clone());
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng::new(t + 100);
            let events = events_for_matching(&w, &mut rng);
            let mut lat = Vec::new();
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                let start = Instant::now();
                black_box(index.matches(&events[i % events.len()], |c, s| {
                    black_box((c, s));
                }));
                lat.push(start.elapsed().as_nanos() as u64);
                i += 1;
            }
            lat
        }));
    }
    std::thread::sleep(secs);
    stop.store(true, Ordering::Relaxed);
    let mut lat = Vec::new();
    for t in threads {
        lat.extend(t.join().unwrap());
    }
    let n = lat.len();
    let (p50, p99, max) = percentiles(lat);
    Mixed {
        changes_per_sec: changes.load(Ordering::Relaxed) as f64 / secs.as_secs_f64(),
        matches_per_sec: n as f64 / secs.as_secs_f64(),
        p50_us: p50,
        p99_us: p99,
        max_us: max,
    }
}

enum Msg {
    Add(ConnId, SubId, Vec<Filter>, mpsc::Sender<Interest>),
    Remove(ConnId, SubId, mpsc::Sender<Interest>),
    Match(usize, mpsc::Sender<usize>),
}

/// The other way: one thread owns the index, the others send it messages
/// and wait for the answer (the net crate needs the Interest of a change).
fn mixed_owner(w: &Arc<World>, index: Arc<Index>, secs: Duration, writers: u64, matchers: u64) -> Mixed {
    let (tx, rx) = mpsc::channel::<Msg>();
    let mut rng = Rng::new(5);
    let events = Arc::new(events_for_matching(w, &mut rng));
    let owner = {
        let events = events.clone();
        std::thread::spawn(move || {
            while let Ok(m) = rx.recv() {
                match m {
                    Msg::Add(c, s, f, back) => {
                        let _ = back.send(index.add(c, s, f));
                    }
                    Msg::Remove(c, s, back) => {
                        let _ = back.send(index.remove(c, &s));
                    }
                    Msg::Match(i, back) => {
                        let _ = back.send(index.matches(&events[i], |c, s| {
                            black_box((c, s));
                        }));
                    }
                }
            }
        })
    };
    let stop = Arc::new(AtomicBool::new(false));
    let changes = Arc::new(AtomicU64::new(0));
    let mut threads = Vec::new();
    for t in 0..writers {
        let (w, tx, stop, changes) = (w.clone(), tx.clone(), stop.clone(), changes.clone());
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng::new(t + 10);
            let pool: Vec<Vec<Filter>> = (0..256).map(|_| change_filters(&w, &mut rng)).collect();
            let (btx, brx) = mpsc::channel();
            let mut k = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let c = ConnId(1 << 40 | t << 32 | (k % 1000));
                tx.send(Msg::Add(c, sub("m"), pool[(k % 256) as usize].clone(), btx.clone())).unwrap();
                black_box(brx.recv().unwrap());
                if k >= 500 {
                    let old = ConnId(1 << 40 | t << 32 | ((k - 500) % 1000));
                    tx.send(Msg::Remove(old, sub("m"), btx.clone())).unwrap();
                    black_box(brx.recv().unwrap());
                }
                k += 1;
                changes.fetch_add(2, Ordering::Relaxed);
            }
            Vec::new()
        }));
    }
    for t in 0..matchers {
        let (tx, stop, n) = (tx.clone(), stop.clone(), events.len());
        threads.push(std::thread::spawn(move || {
            let (btx, brx) = mpsc::channel();
            let mut lat = Vec::new();
            let mut i = t as usize;
            while !stop.load(Ordering::Relaxed) {
                let start = Instant::now();
                tx.send(Msg::Match(i % n, btx.clone())).unwrap();
                black_box(brx.recv().unwrap());
                lat.push(start.elapsed().as_nanos() as u64);
                i += 1;
            }
            lat
        }));
    }
    drop(tx);
    std::thread::sleep(secs);
    stop.store(true, Ordering::Relaxed);
    let mut lat = Vec::new();
    for t in threads {
        lat.extend(t.join().unwrap());
    }
    owner.join().unwrap();
    let n = lat.len();
    let (p50, p99, max) = percentiles(lat);
    Mixed {
        changes_per_sec: changes.load(Ordering::Relaxed) as f64 / secs.as_secs_f64(),
        matches_per_sec: n as f64 / secs.as_secs_f64(),
        p50_us: p50,
        p99_us: p99,
        max_us: max,
    }
}

#[test]
#[ignore = "a benchmark: run it with --release --ignored --nocapture"]
fn bench_threads() {
    let n = conns().min(20_000);
    let w = Arc::new(World::new(n));
    let secs = Duration::from_secs(2);
    println!(
        "8 threads open and close while 2 match ({n} connections in the index, {} threads on the machine):",
        std::thread::available_parallelism().map_or(1, |n| n.get())
    );
    for shards in [1, 4, 16, 64, 256, 1024] {
        let index = Arc::new(Index::new(shards));
        for u in 0..n {
            w.add_user(&index, u);
        }
        report(&format!("shards {shards}, matchers alone"), &mixed_direct(&w, &index, secs, 0, 2));
        report(&format!("shards {shards}, writers alone"), &mixed_direct(&w, &index, secs, 8, 0));
        report(&format!("shards {shards}, 8 writers + 2 matchers"), &mixed_direct(&w, &index, secs, 8, 2));
    }
    let index = Arc::new(Index::new(1));
    for u in 0..n {
        w.add_user(&index, u);
    }
    report("owner thread, 8 writers + 2 matchers", &mixed_owner(&w, index, secs, 8, 2));
}
