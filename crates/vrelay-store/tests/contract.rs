// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The contract of `Store` (lib.rs), run against
//! both stores: the one in memory always, Cassandra when
//! `VRELAY_TEST_CASSANDRA=<host:port>` names a node (a keyspace of its own
//! is made for the run and dropped after it).
//!
//! The cases share one store: each makes its own keys, ids and tag values
//! (`T`), so they never see one another's events.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use vrelay_config::Config;
use vrelay_proto::{Event, EventId, Filter, FilterLimits};
use vrelay_store::cassandra::{CassandraStore, Options, Split};
use vrelay_store::memory::MemoryStore;
use vrelay_store::{Doomed, Keep, Put, Queued, Store, StoreError};

const DAY: u64 = 86_400;

/// The cases that make or drop a keyspace while another compares versions
/// of the schema, one at a time.
static SCHEMA: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}

/// 32 bytes of a seed, as hex (splitmix64).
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

/// What a case owns: its number, its clock.
#[derive(Clone, Copy)]
struct T {
    case: u64,
    run: u64,
    now: u64,
}

impl T {
    fn hex(&self, n: u64) -> String {
        hex32(self.run ^ (self.case << 32) ^ n)
    }
    fn id(&self, n: u64) -> String {
        self.hex(n)
    }
    fn pk(&self, n: u64) -> String {
        self.hex(1 << 24 | n)
    }
    fn v(&self, s: &str) -> String {
        format!("r{}c{}-{s}", self.run % 100_000, self.case)
    }
}

/// An event to build.
struct E {
    id: String,
    pk: String,
    at: u64,
    kind: u16,
    tags: Vec<Vec<String>>,
    content: String,
}

fn e(id: &str, pk: &str, at: u64, kind: u16) -> E {
    E { id: id.into(), pk: pk.into(), at, kind, tags: Vec::new(), content: String::new() }
}

impl E {
    fn tag(mut self, t: &[&str]) -> E {
        self.tags.push(t.iter().map(|s| s.to_string()).collect());
        self
    }
    fn content(mut self, c: &str) -> E {
        self.content = c.into();
        self
    }
    fn build(&self) -> Event {
        let tags: Vec<String> = self
            .tags
            .iter()
            .map(|t| format!("[{}]", t.iter().map(|s| format!("\"{s}\"")).collect::<Vec<_>>().join(",")))
            .collect();
        let json = format!(
            r#"{{"id":"{}","pubkey":"{}","created_at":{},"kind":{},"tags":[{}],"content":"{}","sig":"{}"}}"#,
            self.id,
            self.pk,
            self.at,
            self.kind,
            tags.join(","),
            self.content,
            "0".repeat(128)
        );
        Event::parse(&json).unwrap_or_else(|err| panic!("{err}: {json}"))
    }
}

fn filter(text: &str) -> Filter {
    Filter::parse(text, &FilterLimits { max_tag_names: 3 }).unwrap_or_else(|err| panic!("{err}: {text}"))
}

fn ids(v: &[Event]) -> Vec<String> {
    v.iter().map(|e| e.id().to_hex()).collect()
}

fn hexes(v: &[&Event]) -> Vec<String> {
    v.iter().map(|e| e.id().to_hex()).collect()
}

/// The answer of a filter worked out by hand from the events that stay.
fn oracle<'a>(world: &'a [Event], f: &Filter, cap: usize, now: u64) -> Vec<&'a Event> {
    let authors_only = f.ids().is_none() && f.tags().is_empty() && f.authors().is_some();
    let mut out: Vec<&Event> = world
        .iter()
        .filter(|e| f.matches(e) && !e.expired_at(now))
        .filter(|e| !authors_only || !vrelay_store::NOT_BY_AUTHOR.contains(&e.kind()))
        .collect();
    out.sort_by(|a, b| b.created_at().cmp(&a.created_at()).then_with(|| a.id().cmp(b.id())));
    let need = f.limit().map_or(cap, |l| (l as usize).min(cap));
    out.truncate(need);
    out
}

type R = Result<(), String>;

macro_rules! ensure {
    ($c:expr, $($m:tt)+) => {
        if !$c {
            return Err(format!($($m)+));
        }
    };
}

macro_rules! same {
    ($a:expr, $b:expr, $what:expr) => {{
        let (a, b) = (&$a, &$b);
        if a != b {
            return Err(format!("{}:\n   got {:?}\n  want {:?}", $what, a, b));
        }
    }};
}

async fn put(s: &dyn Store, e: &Event, keep: Keep) -> Result<Put, String> {
    s.put(e, keep).await.map_err(|err| format!("put: {err}"))
}

async fn putq(s: &dyn Store, e: &Event, keep: Keep, first: bool, at_us: i64) -> Result<Put, String> {
    s.put_queued(e, keep, Queued { first, at_us }).await.map_err(|err| format!("put_queued: {err}"))
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64
}

async fn q(s: &dyn Store, f: &str, cap: usize, now: u64) -> Result<Vec<Event>, String> {
    s.query(&filter(f), cap, now).await.map_err(|err| format!("query {f}: {err}"))
}

const FOREVER: Keep = Keep { secs: None };

// ---- the cases ----

async fn stored_then_duplicate(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let n = e(&t.id(1), &a, t.now, 1).tag(&["c", &t.v("x")]).content("hello").build();
    same!(put(s, &n, FOREVER).await?, Put::Stored, "first put");
    same!(put(s, &n, FOREVER).await?, Put::Duplicate, "second put");
    let got = q(s, &format!(r#"{{"ids":["{}"]}}"#, t.id(1)), 500, t.now).await?;
    same!(got, vec![n.clone()], "by id, the same text");
    let got = q(s, &format!(r##"{{"#c":["{}"]}}"##, t.v("x")), 500, t.now).await?;
    same!(ids(&got), vec![t.id(1)], "by tag");
    let it = s.items(&filter(&format!(r##"{{"#c":["{}"]}}"##, t.v("x"))), 500, t.now).await.map_err(|e| e.to_string())?;
    same!(it, vec![(n.created_at(), *n.id())], "items");
    Ok(())
}

async fn order_newest_first_ties_by_id(s: &dyn Store, t: T) -> R {
    let me = t.pk(1);
    let mut world = Vec::new();
    for (n, at) in [(1, 0), (2, 0), (3, 10), (4, 5), (5, 10), (6, 0), (7, 3)] {
        let w = e(&t.id(n), &t.pk(100 + n), t.now - 100 + at, 1059).tag(&["p", &me]).build();
        put(s, &w, FOREVER).await?;
        world.push(w);
    }
    let f = format!(r##"{{"kinds":[1059],"#p":["{me}"]}}"##);
    let got = q(s, &f, 500, t.now).await?;
    same!(ids(&got), hexes(&oracle(&world, &filter(&f), 500, t.now)), "order");
    for w in got.windows(2) {
        ensure!(
            w[0].created_at() > w[1].created_at() || (w[0].created_at() == w[1].created_at() && w[0].id() < w[1].id()),
            "not in order: {:?} then {:?}",
            w[0],
            w[1]
        );
    }
    Ok(())
}

async fn since_until_inclusive(s: &dyn Store, t: T) -> R {
    let h = t.v("g");
    let a = t.pk(1);
    for n in 0..5u64 {
        put(s, &e(&t.id(n), &a, t.now - 10 + n, 9).tag(&["h", &h]).build(), FOREVER).await?;
    }
    let f = format!(r##"{{"#h":["{h}"],"since":{},"until":{}}}"##, t.now - 9, t.now - 7);
    let got = q(s, &f, 500, t.now).await?;
    let times: Vec<u64> = got.iter().map(|e| e.created_at()).collect();
    same!(times, vec![t.now - 7, t.now - 8, t.now - 9], "since and until both in");
    Ok(())
}

async fn limits_and_cap(s: &dyn Store, t: T) -> R {
    let h = t.v("g");
    let a = t.pk(1);
    for n in 0..10u64 {
        put(s, &e(&t.id(n), &a, t.now - 100 + n, 9).tag(&["h", &h]).build(), FOREVER).await?;
    }
    let base = format!(r##""#h":["{h}"]"##);
    let times = |v: Vec<Event>| v.iter().map(|e| e.created_at()).collect::<Vec<_>>();
    same!(times(q(s, &format!("{{{base},\"limit\":3}}"), 500, t.now).await?), vec![t.now - 91, t.now - 92, t.now - 93], "limit 3");
    same!(q(s, &format!("{{{base},\"limit\":3}}"), 2, t.now).await?.len(), 2, "cap below the limit");
    same!(q(s, &format!("{{{base},\"limit\":0}}"), 500, t.now).await?.len(), 0, "limit 0");
    same!(q(s, &format!("{{{base}}}"), 5, t.now).await?.len(), 5, "no limit: the cap");
    same!(q(s, &format!("{{{base},\"limit\":50}}"), 500, t.now).await?.len(), 10, "a limit above what there is");
    Ok(())
}

async fn tags_and_values(s: &dyn Store, t: T) -> R {
    let (g, x) = (t.v("g"), t.id(900));
    let a = t.pk(1);
    let both = e(&t.id(1), &a, t.now - 3, 1390).tag(&["h", &g]).tag(&["e", &x]).build();
    let only_h = e(&t.id(2), &a, t.now - 2, 1390).tag(&["h", &g]).build();
    let only_e = e(&t.id(3), &a, t.now - 1, 1390).tag(&["e", &x]).build();
    for ev in [&both, &only_h, &only_e] {
        put(s, ev, FOREVER).await?;
    }
    let got = q(s, &format!(r##"{{"#h":["{g}"],"#e":["{x}"]}}"##), 500, t.now).await?;
    same!(ids(&got), vec![t.id(1)], "two tags: AND");
    let (p1, p2, p3) = (t.pk(11), t.pk(12), t.pk(13));
    let to1 = e(&t.id(11), &t.pk(21), t.now - 5, 1059).tag(&["p", &p1]).build();
    let to2 = e(&t.id(12), &t.pk(22), t.now - 4, 1059).tag(&["p", &p2]).build();
    let to12 = e(&t.id(13), &t.pk(23), t.now - 3, 1059).tag(&["p", &p1]).tag(&["p", &p2]).build();
    let to3 = e(&t.id(14), &t.pk(24), t.now - 2, 1059).tag(&["p", &p3]).build();
    for ev in [&to1, &to2, &to12, &to3] {
        put(s, ev, FOREVER).await?;
    }
    let got = q(s, &format!(r##"{{"kinds":[1059],"#p":["{p1}","{p2}"]}}"##), 500, t.now).await?;
    same!(ids(&got), vec![t.id(13), t.id(12), t.id(11)], "two values: OR, the event of both once");
    Ok(())
}

async fn replaceable_newest(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let v1 = e(&t.id(1), &a, t.now - 30, 0).content("v1").build();
    let v2 = e(&t.id(2), &a, t.now - 10, 0).content("v2").build();
    let v0 = e(&t.id(3), &a, t.now - 20, 0).content("late but older").build();
    same!(put(s, &v1, FOREVER).await?, Put::Stored, "v1");
    same!(put(s, &v2, FOREVER).await?, Put::Stored, "v2 replaces v1");
    same!(put(s, &v0, FOREVER).await?, Put::Older, "an older one that comes later");
    same!(put(s, &v2, FOREVER).await?, Put::Duplicate, "v2 again");
    let got = q(s, &format!(r#"{{"kinds":[0],"authors":["{a}"]}}"#), 500, t.now).await?;
    same!(ids(&got), vec![t.id(2)], "the newest stays");
    let got = q(s, &format!(r#"{{"ids":["{}","{}"]}}"#, t.id(1), t.id(3)), 500, t.now).await?;
    same!(got.len(), 0, "a replaced version and an older one are not found by id");
    Ok(())
}

/// At one `created_at` the lower id stays, whichever comes first; also for
/// ids that share the bits the write time is made of.
async fn replaceable_tie_lower_id(s: &dyn Store, t: T) -> R {
    // An id is the hash of the event, the author in it: each author its own.
    let pair = |n: u64| {
        if n < 2 {
            (format!("1{}", &t.id(10 * n + 1)[1..]), format!("e{}", &t.id(10 * n + 2)[1..]))
        } else {
            (format!("00000a{}", &t.id(10 * n + 3)[6..]), format!("00000b{}", &t.id(10 * n + 4)[6..]))
        }
    };
    for n in 0..4u64 {
        let (lo, hi) = pair(n);
        let (lo, hi) = (&lo, &hi);
        let order = if n % 2 == 0 { (hi, lo) } else { (lo, hi) };
        for (first, second, a) in [(order.0, order.1, t.pk(10 + n))] {
            let at = t.now - 50;
            let x = e(first, &a, at, 10050).build();
            let y = e(second, &a, at, 10050).build();
            put(s, &x, FOREVER).await?;
            let second_put = put(s, &y, FOREVER).await?;
            let want = if second == lo { Put::Stored } else { Put::Older };
            same!(second_put, want, format!("the second of {first} / {second}"));
            let got = q(s, &format!(r#"{{"kinds":[10050],"authors":["{a}"]}}"#), 500, t.now).await?;
            same!(ids(&got), vec![lo.clone()], "the lower id stays");
        }
    }
    Ok(())
}

async fn addressable_by_d_and_tags(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let (dx, dy) = (t.v("x"), t.v("y"));
    let (p1, p2) = (t.pk(11), t.pk(12));
    let x1 = e(&t.id(1), &a, t.now - 30, 30078).tag(&["d", &dx]).tag(&["p", &p1]).build();
    let y1 = e(&t.id(2), &a, t.now - 25, 30078).tag(&["d", &dy]).build();
    let x2 = e(&t.id(3), &a, t.now - 10, 30078).tag(&["d", &dx]).tag(&["p", &p2]).build();
    for ev in [&x1, &y1, &x2] {
        same!(put(s, ev, FOREVER).await?, Put::Stored, "put");
    }
    let got = q(s, &format!(r#"{{"kinds":[30078],"authors":["{a}"]}}"#), 500, t.now).await?;
    same!(ids(&got), vec![t.id(3), t.id(2)], "every d, its newest");
    let got = q(s, &format!(r##"{{"kinds":[30078],"authors":["{a}"],"#d":["{dx}"]}}"##), 500, t.now).await?;
    same!(ids(&got), vec![t.id(3)], "one d by author");
    let got = q(s, &format!(r##"{{"kinds":[30078],"#d":["{dx}"]}}"##), 500, t.now).await?;
    same!(ids(&got), vec![t.id(3)], "one d without author: the old version's row is gone");
    let got = q(s, &format!(r##"{{"#p":["{p1}"]}}"##), 500, t.now).await?;
    same!(got.len(), 0, "a tag of the replaced version only");
    let got = q(s, &format!(r##"{{"#p":["{p2}"]}}"##), 500, t.now).await?;
    same!(ids(&got), vec![t.id(3)], "a tag of the new version");
    Ok(())
}

async fn delete_by_author(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let x = t.v("x");
    let n = e(&t.id(1), &a, t.now - 30, 1).tag(&["c", &x]).build();
    let keep = e(&t.id(2), &a, t.now - 20, 1).tag(&["c", &x]).build();
    put(s, &n, FOREVER).await?;
    put(s, &keep, FOREVER).await?;
    let del = e(&t.id(3), &a, t.now - 5, 5).tag(&["e", &t.id(1)]).tag(&["e", &t.id(1)]).build();
    put(s, &del, FOREVER).await?;
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 1, "removed");
    same!(q(s, &format!(r#"{{"ids":["{}"]}}"#, t.id(1)), 500, t.now).await?.len(), 0, "by id");
    same!(ids(&q(s, &format!(r##"{{"kinds":[1],"#c":["{x}"]}}"##), 500, t.now).await?), vec![t.id(2)], "by tag");
    same!(ids(&q(s, &format!(r#"{{"kinds":[1],"authors":["{a}"]}}"#), 500, t.now).await?), vec![t.id(2)], "by author");
    same!(put(s, &n, FOREVER).await?, Put::Deleted, "a deleted event comes back");
    same!(q(s, &format!(r#"{{"ids":["{}"]}}"#, t.id(1)), 500, t.now).await?.len(), 0, "and stays out");
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 0, "deleting again");
    let got = q(s, &format!(r#"{{"kinds":[5],"authors":["{a}"]}}"#), 500, t.now).await?;
    same!(ids(&got), vec![t.id(3)], "the deletion itself is stored");
    Ok(())
}

/// The first delivery of the queue is written without a look: a copy the
/// store has is `Stored` again, one copy; a delivery again looks.
async fn queued_first_not_looked_at(s: &dyn Store, t: T) -> R {
    let x = t.v("x");
    let n = e(&t.id(1), &t.pk(1), t.now - 10, 1).tag(&["c", &x]).build();
    same!(putq(s, &n, FOREVER, true, now_us()).await?, Put::Stored, "first");
    same!(putq(s, &n, FOREVER, true, now_us()).await?, Put::Stored, "sent again after the window: written again");
    same!(putq(s, &n, FOREVER, false, now_us()).await?, Put::Duplicate, "a delivery again looks");
    same!(put(s, &n, FOREVER).await?, Put::Duplicate, "a plain put looks");
    same!(ids(&q(s, &format!(r##"{{"#c":["{x}"]}}"##), 500, t.now).await?), vec![t.id(1)], "one copy");
    // A replaceable version is looked at by `latest` whatever the queue says.
    let p = e(&t.id(2), &t.pk(1), t.now - 10, 0).build();
    same!(putq(s, &p, FOREVER, true, now_us()).await?, Put::Stored, "a profile");
    same!(putq(s, &p, FOREVER, true, now_us()).await?, Put::Duplicate, "the same profile, first or not");
    let older = e(&t.id(3), &t.pk(1), t.now - 20, 0).build();
    same!(putq(s, &older, FOREVER, true, now_us()).await?, Put::Older, "an older one");
    Ok(())
}

/// What a subscription missed since a time: by the time the queue took
/// each event, whatever its `created_at` (a wrap dated two days back that
/// came now is in, one dated now that came before is out).
async fn arrived_by_the_time_of_the_queue(s: &dyn Store, t: T) -> R {
    let p = t.pk(9);
    let gap = now_us();
    let before = e(&t.id(1), &t.pk(1), t.now - 5, 1059).tag(&["p", &p]).build();
    let backdated = e(&t.id(2), &t.pk(2), t.now - DAY - 7, 1059).tag(&["p", &p]).build();
    let fresh = e(&t.id(3), &t.pk(3), t.now - 1, 1059).tag(&["p", &p]).build();
    let other = e(&t.id(4), &t.pk(4), t.now - 1, 1).tag(&["p", &p]).build();
    putq(s, &before, FOREVER, true, gap - 30_000_000).await?;
    putq(s, &backdated, FOREVER, true, gap + 1_000).await?;
    putq(s, &fresh, FOREVER, true, gap + 2_000).await?;
    putq(s, &other, FOREVER, true, gap + 3_000).await?;
    let since = t.now - 2 * DAY;
    let f = filter(&format!(r##"{{"kinds":[1059],"#p":["{p}"],"since":{since}}}"##));
    let got = s.query_arrived(&f, 500, t.now, gap).await.map_err(|err| format!("query_arrived: {err}"))?;
    same!(ids(&got), vec![t.id(3), t.id(2)], "what came since the gap, newest first; not what came before it");
    let all = s.query_arrived(&f, 500, t.now, gap - 60_000_000).await.map_err(|err| format!("query_arrived: {err}"))?;
    same!(ids(&all), vec![t.id(3), t.id(1), t.id(2)], "everything since a minute before");
    // Several tags: the bodies are checked against the whole filter.
    let f2 = filter(&format!(r##"{{"#p":["{p}"],"#c":["none"]}}"##));
    same!(ids(&s.query_arrived(&f2, 500, t.now, gap).await.map_err(|err| format!("{err}"))?), Vec::<String>::new(), "a second tag");
    Ok(())
}

/// A copy the queue took before a deletion and written after it stays
/// deleted; what a deletion will remove is told first.
async fn a_copy_queued_before_a_deletion_stays_deleted(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let (x, me) = (t.v("x"), t.pk(9));
    let n = e(&t.id(1), &a, t.now - 30, 1).tag(&["c", &x]).build();
    let w = e(&t.id(2), &a, t.now - 30, 1059).tag(&["p", &me]).build();
    let p = e(&t.id(3), &a, t.now - 30, 0).build();
    let day = Keep { secs: Some(DAY) };
    for ev in [&n, &w, &p] {
        same!(putq(s, ev, day, true, now_us()).await?, Put::Stored, "put");
    }
    let queued_before = now_us();
    let del = e(&t.id(4), &a, t.now - 5, 5).tag(&["e", &t.id(1)]).tag(&["e", &t.id(2)]).tag(&["e", &t.id(3)]).tag(&["e", &t.id(99)]).build();
    let mut doomed = s.deletes(&del).await.map_err(|e| e.to_string())?;
    doomed.sort_by_key(|d| d.id);
    let mut want: Vec<EventId> = vec![*n.id(), *w.id()];
    want.sort();
    same!(doomed.iter().map(|d| d.id).collect::<Vec<_>>(), want, "the regular events of its author it names");
    ensure!(doomed.iter().all(|d: &Doomed| d.keep.secs.is_some_and(|s| s > 0 && s <= DAY)), "with what is left of their life: {doomed:?}");
    let stranger = e(&t.id(5), &t.pk(2), t.now - 5, 5).tag(&["e", &t.id(1)]).build();
    same!(s.deletes(&stranger).await.map_err(|e| e.to_string())?.len(), 0, "a stranger's");
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 3, "removed");
    for ev in [&n, &w] {
        same!(putq(s, ev, day, true, queued_before).await?, Put::Stored, "the copy queued before, written blind");
    }
    same!(q(s, &format!(r#"{{"ids":["{}","{}"]}}"#, t.id(1), t.id(2)), 500, t.now).await?.len(), 0, "not by id");
    same!(q(s, &format!(r##"{{"#c":["{x}"]}}"##), 500, t.now).await?.len(), 0, "not by tag");
    same!(q(s, &format!(r##"{{"kinds":[1059],"#p":["{me}"]}}"##), 500, t.now).await?.len(), 0, "not in the mailbox");
    same!(q(s, &format!(r#"{{"kinds":[1],"authors":["{a}"]}}"#), 500, t.now).await?.len(), 0, "not by author");
    same!(putq(s, &n, day, false, now_us()).await?, Put::Deleted, "a delivery again looks: deleted");
    same!(putq(s, &p, day, true, now_us()).await?, Put::Deleted, "the profile: deleted by latest");
    same!(s.deletes(&del).await.map_err(|e| e.to_string())?.len(), 0, "nothing left to delete");
    Ok(())
}

async fn delete_by_stranger(s: &dyn Store, t: T) -> R {
    let (a, b) = (t.pk(1), t.pk(2));
    let n = e(&t.id(1), &a, t.now - 30, 1).build();
    put(s, &n, FOREVER).await?;
    let del = e(&t.id(2), &b, t.now - 5, 5).tag(&["e", &t.id(1)]).build();
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 0, "a stranger's deletion");
    same!(q(s, &format!(r#"{{"ids":["{}"]}}"#, t.id(1)), 500, t.now).await?.len(), 1, "still there");
    let del5 = e(&t.id(3), &a, t.now - 4, 5).tag(&["e", &t.id(2)]).build();
    put(s, &e(&t.id(2), &a, t.now - 5, 5).build(), FOREVER).await?;
    same!(s.delete(&del5).await.map_err(|e| e.to_string())?, 0, "a deletion of a deletion does nothing");
    Ok(())
}

async fn delete_address(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let d = t.v("z");
    let addr = format!("30078:{a}:{d}");
    let v1 = e(&t.id(1), &a, t.now - 30, 30078).tag(&["d", &d]).build();
    put(s, &v1, FOREVER).await?;
    let del = e(&t.id(2), &a, t.now - 20, 5).tag(&["a", &addr]).build();
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 1, "removed by a");
    let f = format!(r##"{{"kinds":[30078],"authors":["{a}"],"#d":["{d}"]}}"##);
    same!(q(s, &f, 500, t.now).await?.len(), 0, "gone from latest");
    same!(q(s, &format!(r##"{{"kinds":[30078],"#d":["{d}"]}}"##), 500, t.now).await?.len(), 0, "gone from the tags");
    let v_old = e(&t.id(3), &a, t.now - 25, 30078).tag(&["d", &d]).build();
    same!(put(s, &v_old, FOREVER).await?, Put::Deleted, "a version before the deletion");
    let v_same = e(&t.id(4), &a, t.now - 20, 30078).tag(&["d", &d]).build();
    same!(put(s, &v_same, FOREVER).await?, Put::Deleted, "a version of the deletion's second");
    let v_new = e(&t.id(5), &a, t.now - 10, 30078).tag(&["d", &d]).build();
    same!(put(s, &v_new, FOREVER).await?, Put::Stored, "a version after it");
    same!(ids(&q(s, &f, 500, t.now).await?), vec![t.id(5)], "the new version");
    same!(ids(&q(s, &format!(r##"{{"kinds":[30078],"#d":["{d}"]}}"##), 500, t.now).await?), vec![t.id(5)], "by d");

    // The current version of a replaceable deleted by its id: an older one
    // stays out, a newer one comes in.
    let b = t.pk(2);
    let p2 = e(&t.id(10), &b, t.now - 20, 0).build();
    put(s, &p2, FOREVER).await?;
    let del = e(&t.id(11), &b, t.now - 15, 5).tag(&["e", &t.id(10)]).build();
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 1, "removed by e");
    same!(put(s, &e(&t.id(12), &b, t.now - 25, 0).build(), FOREVER).await?, Put::Deleted, "older than the deleted one");
    same!(put(s, &e(&t.id(13), &b, t.now - 5, 0).build(), FOREVER).await?, Put::Stored, "newer");
    same!(ids(&q(s, &format!(r#"{{"kinds":[0],"authors":["{b}"]}}"#), 500, t.now).await?), vec![t.id(13)], "profile");
    Ok(())
}

async fn expiry_at_now(s: &dyn Store, t: T) -> R {
    let h = t.v("g");
    let a = t.pk(1);
    let x = t.now + 100;
    let ev = e(&t.id(1), &a, t.now - 10, 9).tag(&["h", &h]).tag(&["expiration", &x.to_string()]).build();
    put(s, &ev, FOREVER).await?;
    let f = format!(r##"{{"#h":["{h}"]}}"##);
    same!(q(s, &f, 500, x - 1).await?.len(), 1, "before its expiration");
    same!(q(s, &f, 500, x).await?.len(), 0, "at its expiration");
    same!(q(s, &f, 500, x + 1).await?.len(), 0, "after it");
    same!(q(s, &format!(r#"{{"ids":["{}"]}}"#, t.id(1)), 500, x).await?.len(), 0, "by id at its expiration");
    let it = s.items(&filter(&f), 500, x).await.map_err(|e| e.to_string())?;
    same!(it.len(), 0, "items at its expiration");
    Ok(())
}

async fn ttl_expires(s: &dyn Store, t: T) -> R {
    let me = t.pk(1);
    let w = e(&t.id(1), &t.pk(2), t.now - 10, 1059).tag(&["p", &me]).build();
    let stays = e(&t.id(2), &t.pk(3), t.now - 20, 1059).tag(&["p", &me]).build();
    put(s, &w, Keep { secs: Some(2) }).await?;
    put(s, &stays, Keep { secs: Some(DAY) }).await?;
    let f = format!(r##"{{"#p":["{me}"]}}"##);
    same!(q(s, &f, 500, t.now).await?.len(), 2, "both, at first");
    tokio::time::sleep(Duration::from_millis(3500)).await;
    same!(ids(&q(s, &f, 500, t.now).await?), vec![t.id(2)], "the short one is gone");
    same!(q(s, &format!(r#"{{"ids":["{}"]}}"#, t.id(1)), 500, t.now).await?.len(), 0, "by id too");
    same!(put(s, &w, Keep { secs: Some(DAY) }).await?, Put::Stored, "gone is gone: stored again");
    Ok(())
}

async fn buckets_across_empty_days(s: &dyn Store, t: T) -> R {
    let h = t.v("g");
    let a = t.pk(1);
    let times = [t.now - 40 * DAY, t.now - 5 * DAY, t.now - 5 * DAY + 1, t.now - 60];
    for (n, at) in times.iter().enumerate() {
        put(s, &e(&t.id(n as u64), &a, *at, 9).tag(&["h", &h]).build(), FOREVER).await?;
    }
    let all: Vec<u64> = q(s, &format!(r##"{{"#h":["{h}"],"limit":10}}"##), 500, t.now).await?.iter().map(|e| e.created_at()).collect();
    same!(all, vec![times[3], times[2], times[1], times[0]], "every bucket, newest first");
    let earlier = q(s, &format!(r##"{{"kinds":[9],"#h":["{h}"],"until":{},"limit":2}}"##, t.now - DAY), 500, t.now).await?;
    same!(earlier.iter().map(|e| e.created_at()).collect::<Vec<_>>(), vec![times[2], times[1]], "a page earlier");
    let older = q(s, &format!(r##"{{"#h":["{h}"],"until":{},"limit":2}}"##, times[1] - 1), 500, t.now).await?;
    same!(older.iter().map(|e| e.created_at()).collect::<Vec<_>>(), vec![times[0]], "across 35 empty days");
    let since = q(s, &format!(r##"{{"#h":["{h}"],"since":{}}}"##, t.now - 6 * DAY), 500, t.now).await?;
    same!(since.len(), 3, "since six days");
    Ok(())
}

async fn unsupported_shapes(s: &dyn Store, t: T) -> R {
    for f in [r#"{"kinds":[1]}"#, "{}", r#"{"since":5}"#] {
        match s.query(&filter(f), 500, t.now).await {
            Err(StoreError::Unsupported(_)) => {}
            other => return Err(format!("{f}: {other:?}")),
        }
    }
    same!(q(s, r##"{"kinds":[20009,21059],"#h":["x"]}"##, 500, t.now).await?.len(), 0, "ephemeral kinds only");
    same!(q(s, r##"{"#h":[]}"##, 500, t.now).await?.len(), 0, "an empty list");
    Ok(())
}

async fn wraps_not_by_author(s: &dyn Store, t: T) -> R {
    let k = t.pk(1);
    let w = e(&t.id(1), &k, t.now - 5, 1059).tag(&["p", &t.pk(2)]).build();
    let n = e(&t.id(2), &k, t.now - 6, 1).build();
    put(s, &w, FOREVER).await?;
    put(s, &n, FOREVER).await?;
    same!(ids(&q(s, &format!(r#"{{"authors":["{k}"]}}"#), 500, t.now).await?), vec![t.id(2)], "authors alone");
    same!(q(s, &format!(r#"{{"kinds":[1059],"authors":["{k}"]}}"#), 500, t.now).await?.len(), 0, "a wrap by its author");
    let by_p = q(s, &format!(r##"{{"authors":["{k}"],"#p":["{}"]}}"##, t.pk(2)), 500, t.now).await?;
    same!(ids(&by_p), vec![t.id(1)], "a wrap by its p and author");
    // The journal of a group is signed by a key used once, as an event of
    // the group is: found by its `#h`, never by its author.
    let g = t.v("g");
    let j = e(&t.id(3), &k, t.now - 4, 1009).tag(&["h", &g]).build();
    put(s, &j, FOREVER).await?;
    same!(q(s, &format!(r#"{{"kinds":[1009],"authors":["{k}"]}}"#), 500, t.now).await?.len(), 0, "a journal by its author");
    same!(ids(&q(s, &format!(r#"{{"authors":["{k}"]}}"#), 500, t.now).await?), vec![t.id(2)], "authors alone, with a journal");
    same!(ids(&q(s, &format!(r##"{{"kinds":[9,20009,1009],"#h":["{g}"]}}"##), 500, t.now).await?), vec![t.id(3)], "a journal by its h");
    Ok(())
}

async fn authors_mixed_classes(s: &dyn Store, t: T) -> R {
    let a = t.pk(1);
    let n = e(&t.id(1), &a, t.now - 30, 1).build();
    let p = e(&t.id(2), &a, t.now - 20, 0).build();
    let r = e(&t.id(3), &a, t.now - 10, 30078).tag(&["d", "x"]).build();
    for ev in [&n, &p, &r] {
        put(s, ev, FOREVER).await?;
    }
    same!(ids(&q(s, &format!(r#"{{"authors":["{a}"]}}"#), 500, t.now).await?), vec![t.id(3), t.id(2), t.id(1)], "every class");
    same!(ids(&q(s, &format!(r#"{{"authors":["{a}"],"limit":2}}"#), 500, t.now).await?), vec![t.id(3), t.id(2)], "limit 2");
    same!(ids(&q(s, &format!(r#"{{"authors":["{a}"],"kinds":[1,0]}}"#), 500, t.now).await?), vec![t.id(2), t.id(1)], "two kinds");
    let since = q(s, &format!(r#"{{"authors":["{a}"],"since":{}}}"#, t.now - 20), 500, t.now).await?;
    same!(ids(&since), vec![t.id(3), t.id(2)], "since on latest too");
    Ok(())
}

async fn items_match_query(s: &dyn Store, t: T) -> R {
    let me = t.pk(1);
    let x = t.v("x");
    for n in 0..6u64 {
        let mut b = e(&t.id(n), &t.pk(10 + n), t.now - 100 + n, if n % 2 == 0 { 1059 } else { 1 }).tag(&["p", &me]);
        if n < 3 {
            b = b.tag(&["c", &x]);
        }
        put(s, &b.build(), FOREVER).await?;
    }
    for f in [
        format!(r##"{{"#p":["{me}"]}}"##),
        format!(r##"{{"kinds":[1059],"#p":["{me}"]}}"##),
        format!(r##"{{"#p":["{me}"],"#c":["{x}"]}}"##),
        format!(r##"{{"#p":["{me}"],"authors":["{}"]}}"##, t.pk(11)),
        format!(r##"{{"#p":["{me}"],"limit":2}}"##),
    ] {
        let events = q(s, &f, 500, t.now).await?;
        let items = s.items(&filter(&f), 500, t.now).await.map_err(|e| e.to_string())?;
        let want: Vec<(u64, EventId)> = events.iter().map(|e| (e.created_at(), *e.id())).collect();
        same!(items, want, format!("items of {f}"));
        ensure!(!items.is_empty(), "{f}: nothing");
    }
    Ok(())
}

/// The shapes of the questions, each against the answer worked
/// out by hand.
async fn design_shapes(s: &dyn Store, t: T) -> R {
    let me = t.pk(1);
    let keypk = t.pk(2);
    let (g1, g2, ch) = (t.v("g1"), t.v("g2"), t.v("ch"));
    let (feed, sec, code, card) = (t.v("feed"), t.v("sec"), t.v("code"), t.v("card"));
    let post = t.id(9999);
    let mut world: Vec<Event> = Vec::new();
    let mut n = 0u64;
    let mut next = || {
        n += 1;
        n
    };
    let wrap_keep = Keep { secs: Some(90 * DAY) };
    let boxes: Vec<String> = (0..40).map(|i| t.pk(100 + i)).collect();
    for i in 0..60u64 {
        let to = if i % 3 == 0 { me.clone() } else { boxes[(i % 40) as usize].clone() };
        let id = next();
        let w = e(&t.id(id), &t.pk(5000 + id), t.now - 3 * DAY + i * 3000, 1059).tag(&["p", &to]).content(&"x".repeat(1500)).build();
        put(s, &w, wrap_keep).await?;
        world.push(w);
    }
    for i in 0..5u64 {
        let id = next();
        let w = e(&t.id(id), &t.pk(6000 + id), t.now - 1000 + i, 1059).tag(&["p", &keypk]).build();
        put(s, &w, wrap_keep).await?;
        world.push(w);
    }
    let members: Vec<String> = (0..30).map(|i| t.pk(200 + i)).collect();
    for i in 0..40u64 {
        let id = next();
        let g = if i % 2 == 0 { &g1 } else { &g2 };
        let m = e(&t.id(id), &members[(i % 30) as usize], t.now - 2 * DAY + i * 4000, 9).tag(&["h", g]).build();
        put(s, &m, Keep { secs: Some(90 * DAY) }).await?;
        world.push(m);
    }
    for i in 0..30u64 {
        let id = next();
        let k = [1390, 1391, 1392, 1393][(i % 4) as usize];
        let mut b = e(&t.id(id), &members[(i % 30) as usize], t.now - DAY + i * 600, k).tag(&["h", &ch]);
        if i % 2 == 0 {
            b = b.tag(&["c", &feed]);
        }
        if i % 5 == 0 {
            b = b.tag(&["s", &sec]);
        }
        if i % 3 == 0 {
            b = b.tag(&["e", &post]);
        }
        let c = b.build();
        put(s, &c, FOREVER).await?;
        world.push(c);
    }
    for (i, m) in members.iter().enumerate() {
        let i = i as u64;
        for (k, d) in [(0u16, None), (10050, None), (10390, None), (3, None), (30078, Some(t.v(&format!("rel{i}"))))] {
            let id = next();
            let mut b = e(&t.id(id), m, t.now - 5000 + i, k);
            if let Some(d) = &d {
                b = b.tag(&["d", d]);
            }
            let ev = b.build();
            put(s, &ev, FOREVER).await?;
            world.push(ev);
        }
    }
    let codev = e(&t.id(next()), &members[0], t.now - 50, 30078).tag(&["d", &code]).build();
    let cardv = e(&t.id(next()), &members[1], t.now - 40, 30390).tag(&["d", &card]).build();
    let beat = e(&t.id(next()), &members[1], t.now - 30, 30391).tag(&["d", &card]).build();
    for ev in [&codev, &cardv, &beat] {
        put(s, ev, FOREVER).await?;
        world.push(ev.clone());
    }
    let authors = |v: &[String]| v.iter().map(|a| format!("\"{a}\"")).collect::<Vec<_>>().join(",");
    let ids_of = world.iter().take(3).map(|e| format!("\"{}\"", e.id())).collect::<Vec<_>>().join(",");
    let shapes = vec![
        format!(r##"{{"kinds":[1059,21059],"#p":["{me}"],"since":{}}}"##, t.now - 2 * DAY),
        format!(r##"{{"kinds":[1059,21059],"#p":["{me}"],"until":{},"limit":5}}"##, t.now - DAY),
        format!(r##"{{"kinds":[1059],"#p":["{keypk}"]}}"##),
        format!(r#"{{"ids":[{ids_of}]}}"#),
        format!(r##"{{"kinds":[9,20009],"#h":["{g1}","{g2}"]}}"##),
        format!(r##"{{"kinds":[9],"#h":["{g1}"],"until":{},"limit":7}}"##, t.now - DAY),
        format!(r##"{{"kinds":[1390,1391,1392,1393],"#h":["{ch}"]}}"##),
        format!(r##"{{"kinds":[1390,1391],"#h":["{ch}"],"#c":["{feed}"]}}"##),
        format!(r##"{{"kinds":[1390,1391,1392,1393],"#h":["{ch}"],"#s":["{sec}"]}}"##),
        format!(r##"{{"kinds":[1390,1391,1392,1393],"#h":["{ch}"],"#e":["{post}"]}}"##),
        format!(r#"{{"kinds":[0],"authors":[{}]}}"#, authors(&members)),
        format!(r#"{{"kinds":[10050],"authors":[{}]}}"#, authors(&members[..7])),
        format!(r#"{{"kinds":[0,10050,10390],"authors":[{}]}}"#, authors(&members)),
        format!(r#"{{"kinds":[10390],"authors":["{}"]}}"#, members[2]),
        format!(r#"{{"kinds":[3],"authors":["{}"]}}"#, members[3]),
        format!(r##"{{"kinds":[30078],"authors":["{}"],"#d":["{}","{}"]}}"##, members[4], t.v("rel4"), t.v("nothing")),
        format!(r##"{{"kinds":[30078],"#d":["{code}"]}}"##),
        format!(r##"{{"kinds":[30390],"#d":["{card}"]}}"##),
        format!(r##"{{"kinds":[30391],"#d":["{card}"]}}"##),
        format!(r##"{{"kinds":[1059],"#p":[{}]}}"##, authors(&boxes)),
        format!(r##"{{"kinds":[1059],"#p":[{}],"limit":10}}"##, authors(&boxes)),
        format!(r##"{{"kinds":[9],"#h":["{g1}","{g2}","{}"],"since":{}}}"##, t.v("g3"), t.now - DAY),
    ];
    for f in &shapes {
        let got = q(s, f, 500, t.now).await?;
        let want = oracle(&world, &filter(f), 500, t.now);
        same!(ids(&got), hexes(&want), format!("shape {f}"));
        ensure!(!got.is_empty(), "shape {f} gave nothing: a bad case");
    }
    Ok(())
}

/// A review: the stores disagreed on a version older than one that
/// expired: Cassandra refused it (the TTL of the expired one wins over its
/// write), the memory stored it. Both answer `Older`; a newer one is stored.
async fn an_expired_version_still_refuses_older_ones(s: &dyn Store, t: T) -> R {
    let (a, d) = (t.pk(1), t.v("x"));
    let exp = (t.now + 2).to_string();
    let newer = e(&t.id(1), &a, t.now - 10, 30078).tag(&["d", &d]).tag(&["expiration", &exp]).build();
    same!(put(s, &newer, Keep { secs: Some(2) }).await?, Put::Stored, "the version that expires");
    let f = format!(r##"{{"kinds":[30078],"authors":["{a}"],"#d":["{d}"]}}"##);
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let now = t.now + 4;
    same!(q(s, &f, 500, now).await?.len(), 0, "expired, gone");
    let older = e(&t.id(2), &a, t.now - 20, 30078).tag(&["d", &d]).build();
    same!(put(s, &older, FOREVER).await?, Put::Older, "older than the expired one");
    same!(q(s, &f, 500, now).await?.len(), 0, "nothing handed out");
    let newest = e(&t.id(3), &a, t.now - 5, 30078).tag(&["d", &d]).build();
    same!(put(s, &newest, FOREVER).await?, Put::Stored, "newer than it");
    same!(ids(&q(s, &f, 500, now).await?), vec![t.id(3)], "the newest");
    Ok(())
}

/// The pages of a question, of a few hundred bytes each, make its whole
/// answer: in its order, every event once, by a tag (ties of a second
/// across a page), by authors (`latest` and `by_author` together), by ids,
/// and by the time the queue took them.
async fn pages_make_the_answer(s: &dyn Store, t: T) -> R {
    let (h, a) = (t.v("g"), t.pk(1));
    let mut ids_asked = Vec::new();
    for n in 0..14u64 {
        let ev = e(&t.id(n), &a, t.now - 50 + n / 3, 9).tag(&["h", &h]).content(&"x".repeat(40 * n as usize)).build();
        putq(s, &ev, FOREVER, true, now_us()).await?;
        ids_asked.push(t.id(n));
    }
    let since_us = now_us();
    for n in 0..4u64 {
        put(s, &e(&t.id(100 + n), &t.pk(10 + n), t.now - 30 + n, 0).content(&"p".repeat(100)).build(), FOREVER).await?;
        put(s, &e(&t.id(200 + n), &t.pk(10 + n), t.now - 31 + n, 1).content(&"n".repeat(150)).build(), FOREVER).await?;
        putq(s, &e(&t.id(300 + n), &a, t.now - 60 + n, 9).tag(&["h", &h]).build(), FOREVER, true, now_us()).await?;
    }
    let authors: Vec<String> = (10..14).map(|n| format!("\"{}\"", t.pk(n))).collect();
    let id_list: Vec<String> = ids_asked.iter().map(|i| format!("\"{i}\"")).collect();
    let shapes = [
        (format!(r##"{{"#h":["{h}"]}}"##), None),
        (format!(r##"{{"kinds":[0,1],"authors":[{}]}}"##, authors.join(",")), None),
        (format!(r##"{{"ids":[{}]}}"##, id_list.join(",")), None),
        (format!(r##"{{"#h":["{h}"]}}"##), Some(since_us)),
    ];
    // Without a budget each page walks anew; within one (a question) the
    // next page goes on from the walks of the page before.
    for (f, arrived, budget) in shapes.iter().flat_map(|(f, a)| [(f.clone(), *a, false), (f.clone(), *a, true)]) {
        let whole = match arrived {
            None => q(s, &f, 500, t.now).await?,
            Some(us) => s.query_arrived(&filter(&f), 500, t.now, us).await.map_err(|e| e.to_string())?,
        };
        let b = vrelay_store::budget::Budget::new(1_000_000, 1_000_000, usize::MAX);
        let mut paged: Vec<Event> = Vec::new();
        let mut ask = vrelay_store::PageAsk { rows: 500, bytes: 400, arrived_us: arrived, ..Default::default() };
        for round in 0.. {
            ensure!(round < 100, "{f}: pages without an end");
            let fl = filter(&f);
            let p = if budget { vrelay_store::budget::within(b.clone(), s.page(&fl, t.now, &ask)).await } else { s.page(&fl, t.now, &ask).await };
            let p = p.map_err(|e| format!("page {f}: {e}"))?;
            ensure!(p.events.len() <= 1 || p.events.iter().map(|e| e.json().len()).sum::<usize>() <= 400, "{f}: a page past its bytes");
            paged.extend(p.events);
            let Some(last) = paged.last() else { break };
            if !p.more {
                break;
            }
            ask.after = Some(vrelay_store::After::of(last));
            ask.rows = 500 - paged.len();
        }
        same!(ids(&paged), ids(&whole), format!("the pages of {f} (arrived {arrived:?}, in a budget {budget})"));
        ensure!(whole.len() > 3, "{f}: the case has an answer of several pages ({})", whole.len());
    }
    Ok(())
}

/// A page by the time the queue took them counts only what the whole
/// filter takes (a review: the newest arrivals of a channel all of other
/// sections gave an empty page that said more follows, which the callers
/// took for the end): by a tag with a second tag, and by an author with a
/// tag no index serves.
async fn arrived_pages_skip_what_the_filter_leaves(s: &dyn Store, t: T) -> R {
    let (ch, a, b) = (t.v("ch"), t.v("secA"), t.v("secB"));
    let since_us = now_us();
    for n in 0..3u64 {
        putq(s, &e(&t.id(n), &t.pk(1), t.now - 100 + n, 1390).tag(&["h", &ch]).tag(&["c", &a]).build(), FOREVER, true, now_us()).await?;
        putq(s, &e(&t.id(50 + n), &t.pk(2), t.now - 100 + n, 1).tag(&["t", &a]).build(), FOREVER, true, now_us()).await?;
    }
    for n in 10..40u64 {
        putq(s, &e(&t.id(n), &t.pk(1), t.now - 50 + n, 1390).tag(&["h", &ch]).tag(&["c", &b]).build(), FOREVER, true, now_us()).await?;
        putq(s, &e(&t.id(50 + n), &t.pk(2), t.now - 50 + n, 1).tag(&["t", &b]).build(), FOREVER, true, now_us()).await?;
    }
    let shapes = [
        format!(r##"{{"kinds":[1390],"#h":["{ch}"],"#c":["{a}"]}}"##),
        format!(r##"{{"kinds":[1],"authors":["{}"],"#t":["{a}"]}}"##, t.pk(2)),
    ];
    for (f, budget) in shapes.iter().flat_map(|f| [(f.clone(), false), (f.clone(), true)]) {
        let fl = filter(&f);
        let whole = s.query_arrived(&fl, 500, t.now, since_us).await.map_err(|e| e.to_string())?;
        same!(whole.len(), 3, format!("{f}: the three of its section"));
        let b = vrelay_store::budget::Budget::new(1_000_000, 1_000_000, usize::MAX);
        let mut ask = vrelay_store::PageAsk { rows: 2, bytes: 1 << 20, arrived_us: Some(since_us), ..Default::default() };
        let mut paged: Vec<Event> = Vec::new();
        for round in 0.. {
            ensure!(round < 100, "{f}: pages without an end");
            let p = if budget { vrelay_store::budget::within(b.clone(), s.page(&fl, t.now, &ask)).await } else { s.page(&fl, t.now, &ask).await };
            let p = p.map_err(|e| format!("page {f}: {e}"))?;
            ensure!(!(p.events.is_empty() && p.more), "{f}: an empty page that says more follows (round {round}, in a budget {budget})");
            paged.extend(p.events);
            let Some(last) = paged.last() else { break };
            if !p.more {
                break;
            }
            ask.after = Some(vrelay_store::After::of(last));
        }
        same!(ids(&paged), ids(&whole), format!("the pages of {f} (in a budget {budget})"));
    }
    Ok(())
}

/// A question has its budget over every page and try: past its rows it
/// stops with what it found, and a sync fails rather than give a part of
/// its items.
async fn a_question_has_a_budget(s: &dyn Store, t: T) -> R {
    use vrelay_store::budget::{within, Budget};
    let h = t.v("g");
    for n in 0..30u64 {
        put(s, &e(&t.id(n), &t.pk(1), t.now - 100 + n, 9).tag(&["h", &h]).build(), FOREVER).await?;
    }
    let f = filter(&format!(r##"{{"#h":["{h}"]}}"##));
    let ask = vrelay_store::PageAsk { rows: 500, bytes: usize::MAX, ..Default::default() };
    let p = within(Budget::new(1_000_000, 5, usize::MAX), s.page(&f, t.now, &ask)).await.map_err(|e| e.to_string())?;
    ensure!(p.events.len() <= 5 && !p.more, "five rows read at most, the walk over: {} more {}", p.events.len(), p.more);
    let items = within(Budget::new(1_000_000, 5, usize::MAX), s.items(&f, 500, t.now)).await;
    ensure!(matches!(items, Err(StoreError::Unsupported(_))), "a sync past its rows fails: {items:?}");
    let items = within(Budget::new(1_000_000, 100, usize::MAX), s.items(&f, 500, t.now)).await.map_err(|e| e.to_string())?;
    same!(items.len(), 30, "within its rows, every item");
    Ok(())
}

// ---- the runs ----

macro_rules! run_cases {
    ($store:expr, $run:expr, $($name:ident),+ $(,)?) => {{
        let mut fails = Vec::new();
        let mut passed = 0;
        let mut case = 0u64;
        $(
            case += 1;
            let t = T { case, run: $run, now: now() };
            let started = std::time::Instant::now();
            match $name($store, t).await {
                Ok(()) => passed += 1,
                Err(e) => fails.push(format!("{}: {}", stringify!($name), e)),
            }
            eprintln!("  {:<36} {:>6} ms", stringify!($name), started.elapsed().as_millis());
        )+
        (passed, fails)
    }};
}

/// The tables of the statistics: a day a node and
/// period, written whole again; a last seen whose newest time stays
/// whatever the order of the writes.
async fn statistics(s: &dyn Store, t: T) -> R {
    let node = format!("n{}c{}", t.run % 100_000, t.case);
    let mut sketch = vec![0u8; 4098];
    sketch[0] = 1;
    sketch[1] = 12;
    sketch[2 + 7] = 3;
    let day = t.now / DAY;
    s.stats_day_put(&node, 230, day - 1, &sketch, 40 * DAY).await.map_err(|e| e.to_string())?;
    sketch[2 + 9] = 5;
    s.stats_day_put(&node, 230, day, &sketch, 40 * DAY).await.map_err(|e| e.to_string())?;
    s.stats_day_put(&node, 231, day, &sketch, 40 * DAY).await.map_err(|e| e.to_string())?;
    s.stats_day_put(&format!("{node}x"), 230, day, &sketch, 40 * DAY).await.map_err(|e| e.to_string())?;
    let rows = s.stats_days(&node, 230, day - 5, day).await.map_err(|e| e.to_string())?;
    if rows.iter().map(|r| r.day).collect::<Vec<_>>() != [day - 1, day] {
        return Err(format!("the days of a node and period: {:?}", rows.iter().map(|r| r.day).collect::<Vec<_>>()));
    }
    if rows[1].sketch != sketch || rows[0].sketch[2 + 9] != 0 || rows[1].updated_at_ms <= 0 {
        return Err("the sketches as written, each its own".into());
    }
    if !s.stats_days(&node, 230, day - 5, day - 2).await.map_err(|e| e.to_string())?.is_empty() {
        return Err("a range without a row".into());
    }
    // The last seen: a later write of an older time does not lower it.
    let (a, b, none) = ([t.case as u8; 32], [t.case as u8 ^ 0xff; 32], [0xee; 32]);
    let mut a2 = a;
    a2[31] = (t.run % 251) as u8;
    let mut b2 = b;
    b2[31] = (t.run % 241) as u8;
    s.last_seen_put(&a2, t.now, 400 * DAY).await.map_err(|e| e.to_string())?;
    s.last_seen_put(&a2, t.now - 600, 400 * DAY).await.map_err(|e| e.to_string())?;
    s.last_seen_put(&b2, t.now - 60, 400 * DAY).await.map_err(|e| e.to_string())?;
    s.last_seen_put(&b2, t.now - 30, 400 * DAY).await.map_err(|e| e.to_string())?;
    let mut got = s.last_seen(&[a2, b2, none]).await.map_err(|e| e.to_string())?;
    got.sort();
    let mut want = vec![(a2, t.now), (b2, t.now - 30)];
    want.sort();
    if got != want {
        return Err(format!("the last seen: {got:?}"));
    }
    Ok(())
}

async fn contract(store: &dyn Store, run: u64) -> (usize, Vec<String>) {
    store.ready().await.expect("ready");
    run_cases!(
        store,
        run,
        arrived_by_the_time_of_the_queue,
        stored_then_duplicate,
        order_newest_first_ties_by_id,
        since_until_inclusive,
        limits_and_cap,
        tags_and_values,
        replaceable_newest,
        replaceable_tie_lower_id,
        addressable_by_d_and_tags,
        delete_by_author,
        queued_first_not_looked_at,
        a_copy_queued_before_a_deletion_stays_deleted,
        delete_by_stranger,
        delete_address,
        expiry_at_now,
        ttl_expires,
        an_expired_version_still_refuses_older_ones,
        buckets_across_empty_days,
        unsupported_shapes,
        wraps_not_by_author,
        authors_mixed_classes,
        items_match_query,
        design_shapes,
        statistics,
        pages_make_the_answer,
        arrived_pages_skip_what_the_filter_leaves,
        a_question_has_a_budget,
    )
}

fn report(store: &str, (passed, fails): (usize, Vec<String>)) {
    eprintln!("{store}: {passed} cases pass, {} fail", fails.len());
    assert!(fails.is_empty(), "{store}:\n{}", fails.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn contract_memory() {
    report("memory", contract(&MemoryStore::new(), now()).await);
}

/// The settings of a test run against `addr`, in a keyspace of its own.
pub fn test_config(addr: &str, keyspace: &str) -> Config {
    Config::load_from([
        ("VRELAY_STORE_NODES", addr.to_string()),
        ("VRELAY_STORE_KEYSPACE", keyspace.to_string()),
        ("VRELAY_STORE_REQUEST_TIMEOUT_MS", "20000".to_string()),
        // What the rest of the settings need to be whole.
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
    ])
    .unwrap_or_else(|p| panic!("{p:?}"))
}

/// A key spread over shards: written by a store that splits after three
/// rows, read and deleted like any other.
async fn hot_key_spreads(cfg: &Config, run: u64) -> R {
    let split = Split { rows_per_shard: 3, max_shards: 4, max_counted_keys: 1000 };
    let s = CassandraStore::open(cfg, Options { split: Some(split), ..Options::from_config(cfg) }).await.map_err(|e| e.to_string())?;
    let t = T { case: 100, run, now: now() };
    let ch = t.v("hot");
    let mut world = Vec::new();
    for n in 0..24u64 {
        let ev = e(&t.id(n), &t.pk(n % 5), t.now - 1000 + n, 1390).tag(&["h", &ch]).build();
        put(&s, &ev, FOREVER).await?;
        world.push(ev);
    }
    for f in [
        format!(r##"{{"#h":["{ch}"]}}"##),
        format!(r##"{{"#h":["{ch}"],"limit":5}}"##),
        format!(r##"{{"#h":["{ch}"],"until":{},"limit":7}}"##, t.now - 990),
    ] {
        let got = q(&s, &f, 500, t.now).await?;
        same!(ids(&got), hexes(&oracle(&world, &filter(&f), 500, t.now)), format!("spread {f}"));
    }
    let shards = shards_of(cfg, &ch).await?;
    ensure!(shards == 4, "the hot key is spread over {shards} shards, not 4");
    let del = e(&t.id(100), &t.pk(0), t.now, 5).tag(&["e", &t.id(20)]).build();
    same!(s.delete(&del).await.map_err(|e| e.to_string())?, 1, "deleted from a spread key");
    world.retain(|e| e.id().to_hex() != t.id(20));
    let f = format!(r##"{{"#h":["{ch}"]}}"##);
    same!(ids(&q(&s, &f, 500, t.now).await?), hexes(&oracle(&world, &filter(&f), 500, t.now)), "after the deletion");
    // A store that does not split reads and writes the same key.
    let plain = CassandraStore::open(cfg, Options::from_config(cfg)).await.map_err(|e| e.to_string())?;
    let ev = e(&t.id(50), &t.pk(1), t.now - 1, 1390).tag(&["h", &ch]).build();
    put(&plain, &ev, FOREVER).await?;
    world.push(ev);
    same!(ids(&q(&plain, &f, 500, t.now).await?), hexes(&oracle(&world, &filter(&f), 500, t.now)), "read by a plain store");
    Ok(())
}

/// The mark of a bucket is written once by a writer, again for a longer
/// keep (a row of its own, `until`), and by another writer once more.
async fn marks_once_a_key(cfg: &Config, run: u64) -> R {
    let t = T { case: 101, run, now: now() };
    let s = CassandraStore::open(cfg, Options::from_config(cfg)).await.map_err(|e| e.to_string())?;
    let g = t.pk(500);
    // One day for all, whatever the hour.
    let base = t.now - t.now % DAY + 100;
    let ev = |n: u64| e(&t.id(n), &t.pk(n), base + n, 1059).tag(&["p", &g]).build();
    let day = Keep { secs: Some(DAY) };
    let before = s.statements();
    putq(&s, &ev(1), day, true, now_us()).await?;
    same!(s.statements() - before, 3, "the first: index, mark, event");
    let before = s.statements();
    for n in 2..12 {
        putq(&s, &ev(n), day, true, now_us()).await?;
    }
    same!(s.statements() - before, 20, "the next ten: index and event each");
    let before = s.statements();
    putq(&s, &ev(20), Keep { secs: Some(90 * DAY) }, true, now_us()).await?;
    same!(s.statements() - before, 3, "a longer keep: a mark of its own");
    let other = CassandraStore::open(cfg, Options::from_config(cfg)).await.map_err(|e| e.to_string())?;
    let before = other.statements();
    putq(&other, &ev(21), day, true, now_us()).await?;
    same!(other.statements() - before, 3, "another writer writes it once too");
    let marks = mark_rows(cfg, &g).await?;
    same!(marks, 2, "two marks: the day's and the longer one");
    let got = q(&s, &format!(r##"{{"#p":["{g}"]}}"##), 500, t.now).await?;
    same!(got.len(), 13, "every event found by the marks");
    Ok(())
}

/// A relay whose `LIMITS_MAX_INDEXED_TAGS` was lowered deletes every row
/// of an event indexed under the higher one (a security review: the rows
/// past the new cap, with their text, were served after the deletion); a
/// question is refused past the statements of its budget.
async fn a_lowered_cap_still_deletes(cfg: &Config, run: u64) -> R {
    use vrelay_store::budget::{within, Budget};
    let t = T { case: 102, run, now: now() };
    let wide = CassandraStore::open(cfg, Options::from_config(cfg)).await.map_err(|e| e.to_string())?;
    let narrow_cfg = Config::load_from([
        ("VRELAY_STORE_NODES", cfg.store.nodes[0].to_string()),
        ("VRELAY_STORE_KEYSPACE", cfg.store.keyspace.clone()),
        ("VRELAY_STORE_REQUEST_TIMEOUT_MS", "20000".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
        ("VRELAY_LIMITS_MAX_INDEXED_TAGS", "8".to_string()),
    ])
    .map_err(|p| format!("{p:?}"))?;
    // Another cap is refused until a migrate of it (the store records the
    // cap serve and write index by).
    ensure!(
        matches!(CassandraStore::open(&narrow_cfg, Options::from_config(&narrow_cfg)).await, Err(StoreError::Settings(_))),
        "a cap of tags other than the store's is refused at the start"
    );
    CassandraStore::migrate(&narrow_cfg).await.map_err(|e| e.to_string())?;
    let narrow = CassandraStore::open(&narrow_cfg, Options::from_config(&narrow_cfg)).await.map_err(|e| e.to_string())?;
    CassandraStore::migrate(cfg).await.map_err(|e| e.to_string())?;
    let a = t.pk(1);
    let ps: Vec<String> = (0..20).map(|n| t.pk(100 + n)).collect();
    let mut ev = e(&t.id(1), &a, t.now - 10, 1);
    for p in &ps {
        ev = ev.tag(&["p", p]);
    }
    let ev = ev.build();
    put(&wide, &ev, FOREVER).await?;
    let by_p = |p: &str| format!(r##"{{"#p":["{p}"]}}"##);
    same!(ids(&q(&wide, &by_p(&ps[15]), 500, t.now).await?), vec![t.id(1)], "found by its 16th p");
    let del = e(&t.id(2), &a, t.now, 5).tag(&["e", &t.id(1)]).build();
    same!(narrow.delete(&del).await.map_err(|e| e.to_string())?, 1, "deleted by a relay of a lower cap");
    for p in [&ps[0], &ps[15], &ps[19]] {
        same!(q(&narrow, &by_p(p), 500, t.now).await?.len(), 0, format!("nothing by {p} after the deletion"));
        same!(q(&wide, &by_p(p), 500, t.now).await?.len(), 0, format!("nothing by {p} on the other relay"));
    }
    let all: Vec<String> = ps.iter().map(|p| format!("\"{p}\"")).collect();
    let f = filter(&format!(r##"{{"#p":[{}]}}"##, all.join(",")));
    let ask = vrelay_store::PageAsk { rows: 500, bytes: usize::MAX, ..Default::default() };
    let r = within(Budget::new(3, 1_000_000, usize::MAX), narrow.page(&f, t.now, &ask)).await;
    ensure!(matches!(r, Err(StoreError::Unsupported(_))), "20 walks within 3 statements: {r:?}");
    Ok(())
}

/// The rows of `tag_buckets` of `#p <value>`.
async fn mark_rows(cfg: &Config, value: &str) -> Result<usize, String> {
    let addr = cfg.store.nodes[0].to_string();
    let session = scylla::client::session_builder::SessionBuilder::new().known_node(addr).build().await.map_err(|e| e.to_string())?;
    let text = format!("SELECT until FROM {}.tag_buckets WHERE name = 'p' AND value = ?", cfg.store.keyspace);
    let res = session.query_unpaged(text, (value,)).await.map_err(|e| e.to_string())?;
    let rows = res.into_rows_result().map_err(|e| e.to_string())?;
    Ok(rows.rows_num())
}

#[tokio::test(flavor = "multi_thread")]
async fn contract_cassandra() {
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let run = now();
    let keyspace = format!("vrelay_test_{run}");
    let cfg = test_config(&addr, &keyspace);
    CassandraStore::migrate(&cfg).await.expect("migrate");
    CassandraStore::migrate(&cfg).await.expect("migrate again changes nothing");
    let store = CassandraStore::open(&cfg, Options::from_config(&cfg)).await.expect("open");
    let mut result = contract(&store, run).await;
    let started = std::time::Instant::now();
    match hot_key_spreads(&cfg, run).await {
        Ok(()) => result.0 += 1,
        Err(e) => result.1.push(format!("hot_key_spreads: {e}")),
    }
    eprintln!("  {:<36} {:>6} ms", "hot_key_spreads", started.elapsed().as_millis());
    let started = std::time::Instant::now();
    match marks_once_a_key(&cfg, run).await {
        Ok(()) => result.0 += 1,
        Err(e) => result.1.push(format!("marks_once_a_key: {e}")),
    }
    eprintln!("  {:<36} {:>6} ms", "marks_once_a_key", started.elapsed().as_millis());
    let started = std::time::Instant::now();
    match a_lowered_cap_still_deletes(&cfg, run).await {
        Ok(()) => result.0 += 1,
        Err(e) => result.1.push(format!("a_lowered_cap_still_deletes: {e}")),
    }
    eprintln!("  {:<36} {:>6} ms", "a_lowered_cap_still_deletes", started.elapsed().as_millis());
    let started = std::time::Instant::now();
    // Two writers: two stores of their own sessions.
    let mut two: Vec<Arc<dyn Store>> = Vec::new();
    for _ in 0..2 {
        two.push(Arc::new(CassandraStore::open(&cfg, Options::from_config(&cfg)).await.expect("open")));
    }
    match versions_at_once(&two, run).await {
        Ok(()) => result.0 += 1,
        Err(e) => result.1.push(format!("versions_at_once: {e}")),
    }
    eprintln!("  {:<36} {:>6} ms", "versions_at_once", started.elapsed().as_millis());
    eprintln!("statements sent by the plain store: {}", store.statements());
    if std::env::var("VRELAY_TEST_KEEP").is_err() {
        let _ = drop_keyspace(&addr, &keyspace).await;
    }
    report("cassandra", result);
}

/// The most shards the marks of `#h <value>` name.
async fn shards_of(cfg: &Config, value: &str) -> Result<i32, String> {
    let addr = cfg.store.nodes[0].to_string();
    let session = scylla::client::session_builder::SessionBuilder::new().known_node(addr).build().await.map_err(|e| e.to_string())?;
    let text = format!("SELECT shards FROM {}.tag_buckets WHERE name = 'h' AND value = ?", cfg.store.keyspace);
    let res = session.query_unpaged(text, (value,)).await.map_err(|e| e.to_string())?;
    let rows = res.into_rows_result().map_err(|e| e.to_string())?;
    let mut most = 0;
    for r in rows.rows::<(Option<i32>,)>().map_err(|e| e.to_string())? {
        most = most.max(r.map_err(|e| e.to_string())?.0.unwrap_or(1));
    }
    Ok(most)
}

async fn drop_keyspace(addr: &str, keyspace: &str) -> Result<(), String> {
    let session = scylla::client::session_builder::SessionBuilder::new().known_node(addr).build().await.map_err(|e| e.to_string())?;
    session.query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), ()).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Rounds of puts at once: enough for every order of two writers' statements.
const AT_ONCE_ROUNDS: u64 = 30;
/// Versions of one address in a round.
const AT_ONCE_VERSIONS: u64 = 6;

/// Puts `events` at once, each on its own task, by the stores in turn.
async fn all_at_once(stores: &[Arc<dyn Store>], events: &[Event]) -> Result<Vec<Put>, String> {
    let mut tasks = Vec::new();
    for (i, v) in events.iter().enumerate() {
        let (s, v) = (stores[i % stores.len()].clone(), v.clone());
        tasks.push(tokio::spawn(async move { s.put_queued(&v, FOREVER, Queued { first: true, at_us: now_us() }).await }));
    }
    let mut out = Vec::new();
    for t in tasks {
        out.push(t.await.map_err(|e| e.to_string())?.map_err(|e| format!("put_queued: {e}"))?);
    }
    Ok(out)
}

/// Versions of one address put at the same moment by two writers (the jobs
/// of a part side by side): the newest is the one `latest` keeps, and the
/// only one its tags and its id find; each of the others is told `Older`
/// or was replaced. Then a deletion by `a` at the same moment as versions
/// older than it: none of them stays.
async fn versions_at_once(stores: &[Arc<dyn Store>], run: u64) -> R {
    let t = T { case: 900, run, now: now() };
    for round in 0..AT_ONCE_ROUNDS {
        let pk = t.pk(round);
        let d = t.v(&format!("once{round}"));
        let base = e(&t.id(round * 100), &pk, t.now - 100, 30078).tag(&["d", &d]).build();
        putq(&*stores[0], &base, FOREVER, true, now_us()).await?;
        let mut versions: Vec<Event> =
            (1..=AT_ONCE_VERSIONS).map(|i| e(&t.id(round * 100 + i), &pk, t.now - 50 + i, 30078).tag(&["d", &d]).build()).collect();
        if round % 2 == 1 {
            versions.reverse();
        }
        let puts = all_at_once(stores, &versions).await?;
        let newest = versions.iter().max_by_key(|v| v.created_at()).unwrap().clone();
        let at = versions.iter().position(|v| v.id() == newest.id()).unwrap();
        same!(puts[at], Put::Stored, format!("round {round}: the newest is stored"));
        let f = format!(r##"{{"kinds":[30078],"authors":["{pk}"],"#d":["{d}"]}}"##);
        same!(ids(&q(&*stores[0], &f, 500, t.now).await?), vec![newest.id().to_hex()], format!("round {round}: latest"));
        let f = format!(r##"{{"kinds":[30078],"#d":["{d}"]}}"##);
        same!(ids(&q(&*stores[1], &f, 500, t.now).await?), vec![newest.id().to_hex()], format!("round {round}: by its tag"));
        for v in versions.iter().chain([&base]).filter(|v| v.id() != newest.id()) {
            let f = format!(r#"{{"ids":["{}"]}}"#, v.id().to_hex());
            same!(q(&*stores[0], &f, 500, t.now).await?.len(), 0, format!("round {round}: a version replaced, by its id"));
        }
    }
    // Replaceable (kind 0): no tags, its rows are `event` and `latest`.
    for round in 0..AT_ONCE_ROUNDS {
        let pk = t.pk(1000 + round);
        let versions: Vec<Event> = (1..=AT_ONCE_VERSIONS).map(|i| e(&t.id(100_000 + round * 100 + i), &pk, t.now - 50 + i, 0).build()).collect();
        all_at_once(stores, &versions).await?;
        let f = format!(r#"{{"kinds":[0],"authors":["{pk}"]}}"#);
        same!(ids(&q(&*stores[1], &f, 500, t.now).await?), vec![versions.last().unwrap().id().to_hex()], format!("kind 0, round {round}"));
        for v in &versions[..versions.len() - 1] {
            let f = format!(r#"{{"ids":["{}"]}}"#, v.id().to_hex());
            same!(q(&*stores[0], &f, 500, t.now).await?.len(), 0, format!("kind 0, round {round}: replaced, by its id"));
        }
    }
    // A deletion of the address at the same moment as versions older than it.
    for round in 0..AT_ONCE_ROUNDS {
        let pk = t.pk(2000 + round);
        let d = t.v(&format!("del{round}"));
        let del = e(&t.id(200_000 + round * 100), &pk, t.now, 5).tag(&["a", &format!("30078:{pk}:{d}")]).build();
        let versions: Vec<Event> =
            (1..=AT_ONCE_VERSIONS).map(|i| e(&t.id(200_000 + round * 100 + i), &pk, t.now - 50 + i, 30078).tag(&["d", &d]).build()).collect();
        let s = stores[round as usize % stores.len()].clone();
        let deleter = {
            let del = del.clone();
            tokio::spawn(async move { s.delete(&del).await })
        };
        all_at_once(stores, &versions).await?;
        deleter.await.map_err(|e| e.to_string())?.map_err(|e| format!("delete: {e}"))?;
        let f = format!(r##"{{"kinds":[30078],"authors":["{pk}"],"#d":["{d}"]}}"##);
        same!(q(&*stores[0], &f, 500, t.now).await?.len(), 0, format!("deleted, round {round}: latest"));
        let f = format!(r##"{{"kinds":[30078],"#d":["{d}"]}}"##);
        same!(q(&*stores[1], &f, 500, t.now).await?.len(), 0, format!("deleted, round {round}: by its tag"));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn versions_at_once_memory() {
    let s: Arc<dyn Store> = Arc::new(MemoryStore::new());
    versions_at_once(&[s.clone(), s], now()).await.unwrap();
}

/// `migrate` brings the options of a keyspace made
/// before (here set back to those of the version before: one-day windows,
/// read repair, the skip-list memtable, 16 KiB chunks of `latest`) to the
/// settings by online ALTERs, and a second `migrate` changes nothing (the
/// version of the schema stays).
#[tokio::test(flavor = "multi_thread")]
async fn options_of_a_keyspace_made_before_follow_the_settings() {
    let _one = SCHEMA.lock().await;
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let keyspace = format!("vrelay_opts_{}", now());
    let cfg = test_config(&addr, &keyspace);
    CassandraStore::migrate(&cfg).await.expect("migrate");
    let session = scylla::client::session_builder::SessionBuilder::new().known_node(&addr).build().await.unwrap();
    let before = "{'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'MINUTES', 'compaction_window_size': '1440'}";
    for t in ["event", "by_tag", "by_author"] {
        session
            .query_unpaged(format!("ALTER TABLE {keyspace}.{t} WITH compaction = {before} AND read_repair = 'BLOCKING' AND memtable = 'default'"), ())
            .await
            .unwrap();
    }
    session
        .query_unpaged(format!("ALTER TABLE {keyspace}.latest WITH compression = {{'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}}"), ())
        .await
        .unwrap();
    session.await_schema_agreement().await.unwrap();
    CassandraStore::migrate(&cfg).await.expect("migrate over the old options");
    type Row = (String, HashMap<String, String>, HashMap<String, String>, String, Option<String>, f64);
    let rows: Vec<Row> = session
        .query_unpaged(
            "SELECT table_name, compaction, compression, read_repair, memtable, bloom_filter_fp_chance FROM system_schema.tables WHERE keyspace_name = ?",
            (keyspace.as_str(),),
        )
        .await
        .unwrap()
        .into_rows_result()
        .unwrap()
        .rows::<Row>()
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let of = |t: &str| rows.iter().find(|r| r.0 == t).unwrap().clone();
    for t in ["event", "by_tag", "by_author"] {
        let r = of(t);
        assert_eq!((r.1["compaction_window_size"].as_str(), r.3.as_str(), r.4.as_deref()), ("4320", "NONE", Some("trie")), "{t}: {r:?}");
    }
    assert_eq!(of("by_author").5, 0.1);
    assert_eq!(of("latest").2["chunk_length_in_kb"], "4");
    assert_eq!((of("latest").3.as_str(), of("latest").4.as_deref()), ("BLOCKING", Some("trie")));
    let v1 = schema_version(&session).await;
    CassandraStore::migrate(&cfg).await.expect("migrate again");
    assert_eq!(schema_version(&session).await, v1, "a second migrate alters nothing");
    session.query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), ()).await.unwrap();
}

async fn schema_version(s: &scylla::client::session::Session) -> String {
    let r = s.query_unpaged("SELECT cast(schema_version as text) FROM system.local", ()).await.unwrap().into_rows_result().unwrap();
    r.first_row::<(String,)>().unwrap().0
}

/// The statements of the main group subscription of the app
/// (crates/messenger/runtime/src/groups.rs: every group of a server in one
/// filter, `kinds [9, 20009]`) read a page at a time as a stored answer reads
/// it (`SUBS_ANSWER_SMALL_BYTES` first, then `SUBS_ANSWER_PAGE_BYTES`, at
/// most `LIMITS_MAX_FILTER_LIMIT`): within `STORE_MAX_STATEMENTS` of one
/// question, with room to spare. A review: each page listed the marks of
/// every value and opened their partitions again.
#[tokio::test(flavor = "multi_thread")]
async fn a_wide_group_answer_stays_within_its_statements() {
    let _one = SCHEMA.lock().await;
    use vrelay_store::budget::{within, Budget};
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let run = now();
    let keyspace = format!("vrelay_wide_{run}");
    let cfg = test_config(&addr, &keyspace);
    CassandraStore::migrate(&cfg).await.expect("migrate");
    let s = CassandraStore::open(&cfg, Options::from_config(&cfg)).await.expect("open");
    let t = T { case: 200, run, now: now() };
    let groups: Vec<String> = (0..3900).map(|n| t.v(&format!("g{n}"))).collect();
    // 600 messages of about 2 KB over 300 groups and three days.
    let body = "m".repeat(2000);
    for n in 0..600u64 {
        let g = &groups[(n as usize * 13) % 300];
        let at = t.now - (n * 431) % (3 * DAY);
        putq(&s, &e(&t.id(n), &t.pk(n % 40), at, 9).tag(&["h", g]).content(&body).build(), FOREVER, true, now_us()).await.unwrap();
    }
    let list: Vec<String> = groups.iter().map(|g| format!("\"{g}\"")).collect();
    let shapes = [
        ("live, the last 10 minutes", format!(r##"{{"kinds":[9,20009],"#h":[{}],"since":{}}}"##, list.join(","), t.now - 600)),
        ("live, back three days", format!(r##"{{"kinds":[9,20009],"#h":[{}],"since":{}}}"##, list.join(","), t.now - 3 * DAY)),
        ("load earlier", format!(r##"{{"kinds":[9],"#h":[{}],"until":{},"limit":200}}"##, list.join(","), t.now)),
        ("two tables", format!(r##"{{"kinds":[9,30009],"#h":[{}]}}"##, list.join(","))),
    ];
    let (small, page, cap) = (cfg.subs.answer_small_bytes, cfg.subs.answer_page_bytes, cfg.limits.max_filter_limit);
    let mut report = Vec::new();
    for (what, text) in shapes {
        let f = filter(&text);
        let want = f.limit().map_or(cap, |l| (l as usize).min(cap));
        let budget = Budget::of(&cfg);
        let (pages, got, per_page) = within(budget.clone(), async {
            let mut ask = vrelay_store::PageAsk { rows: want, bytes: small, ..Default::default() };
            let (mut pages, mut got, mut per_page) = (0usize, 0usize, Vec::new());
            loop {
                let before = vrelay_store::budget::current().map_or(0, |b| b.spent().0);
                let p = s.page(&f, t.now, &ask).await.unwrap_or_else(|e| panic!("{what}: page {pages}: {e}"));
                per_page.push(vrelay_store::budget::current().map_or(0, |b| b.spent().0) - before);
                pages += 1;
                got += p.events.len();
                let Some(last) = p.events.last() else { break };
                if !p.more || got >= want {
                    break;
                }
                ask = vrelay_store::PageAsk { after: Some(vrelay_store::After::of(last)), rows: want - got, bytes: page, ..Default::default() };
            }
            (pages, got, per_page)
        })
        .await;
        let total = budget.spent().0;
        report.push(format!("{what}: {got} events, {pages} pages, {total} statements (per page {per_page:?})"));
        assert!(total * 2 <= cfg.store.max_statements as u64, "{what}: {total} statements, half of STORE_MAX_STATEMENTS at most");
        // The marks are listed and the partitions opened once an answer: the
        // next pages go on where the first stopped (before: about 4 300 each).
        let later: u64 = per_page.iter().skip(1).sum();
        assert!(later * 4 <= per_page[0], "{what}: the pages after the first cost {later}, the first {}", per_page[0]);
    }
    eprintln!("{}", report.join("\n"));
    if std::env::var("VRELAY_TEST_KEEP").is_err() {
        let _ = drop_keyspace(&addr, &keyspace).await;
    }
}

/// A store of the tests that reads its pages by the default of the trait.
struct ByDefault(MemoryStore);

#[async_trait::async_trait]
impl Store for ByDefault {
    async fn put(&self, event: &Event, keep: Keep) -> Result<Put, StoreError> {
        self.0.put(event, keep).await
    }
    async fn put_queued(&self, event: &Event, keep: Keep, queued: Queued) -> Result<Put, StoreError> {
        self.0.put_queued(event, keep, queued).await
    }
    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError> {
        self.0.deletes(by).await
    }
    async fn delete(&self, by: &Event) -> Result<u32, StoreError> {
        self.0.delete(by).await
    }
    async fn query(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        self.0.query(filter, cap, now).await
    }
    async fn items(&self, filter: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.0.items(filter, cap, now).await
    }
    async fn ready(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

/// The default `page` of the trait: more events of one second than a read
/// of `rows + 64` holds come all the same, page after page (a review: the
/// eighth page of ten was empty and said more follows).
#[tokio::test]
async fn the_default_page_goes_through_a_crowded_second() {
    let s = ByDefault(MemoryStore::new());
    let t = T { case: 300, run: now(), now: now() };
    let h = t.v("crowd");
    for n in 0..100u64 {
        s.put(&e(&t.id(n), &t.pk(1), t.now - 10, 9).tag(&["h", &h]).build(), FOREVER).await.unwrap();
    }
    let f = filter(&format!(r##"{{"#h":["{h}"]}}"##));
    let whole = s.query(&f, 500, t.now).await.unwrap();
    assert_eq!(whole.len(), 100);
    let mut ask = vrelay_store::PageAsk { rows: 10, bytes: 1 << 20, ..Default::default() };
    let mut paged: Vec<Event> = Vec::new();
    for _ in 0..20 {
        let p = s.page(&f, t.now, &ask).await.unwrap();
        assert!(!(p.events.is_empty() && p.more), "an empty page that says more follows, after {}", paged.len());
        paged.extend(p.events);
        if !p.more {
            break;
        }
        ask.after = paged.last().map(vrelay_store::After::of);
    }
    assert_eq!(ids(&paged), ids(&whole));
}

/// A review: `STORE_MAILBOX_BUCKET_DAYS` was not recorded: a change hid
/// the history before it and changing it back brought deleted events back.
/// The first migrate records it; a process or a migrate of another value is
/// refused with the value of the store.
#[tokio::test(flavor = "multi_thread")]
async fn the_buckets_of_a_store_are_recorded_and_kept() {
    let _one = SCHEMA.lock().await;
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let keyspace = format!("vrelay_layout_{}", now());
    let cfg = test_config(&addr, &keyspace);
    CassandraStore::migrate(&cfg).await.expect("migrate");
    let other = Config::load_from([
        ("VRELAY_STORE_NODES", addr.clone()),
        ("VRELAY_STORE_KEYSPACE", keyspace.clone()),
        ("VRELAY_STORE_REQUEST_TIMEOUT_MS", "20000".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
        ("VRELAY_STORE_MAILBOX_BUCKET_DAYS", "7".to_string()),
    ])
    .unwrap();
    let opened = CassandraStore::open(&other, Options::from_config(&other)).await;
    assert!(matches!(&opened, Err(StoreError::Settings(t)) if t.contains("made with 1")), "{:?}", opened.err());
    assert!(matches!(CassandraStore::migrate(&other).await, Err(StoreError::Settings(_))), "a migrate does not change it either");
    assert!(CassandraStore::open(&cfg, Options::from_config(&cfg)).await.is_ok(), "the value it was made with");
    let _ = drop_keyspace(&addr, &keyspace).await;
}
