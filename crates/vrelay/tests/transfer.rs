// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! `vrelay import` and `vrelay export` (src/transfer.rs), on the store in
//! memory always and on Cassandra when `VRELAY_TEST_CASSANDRA=<host:port>`
//! names a node (keyspaces of their own, made for the run and dropped after
//! it, as vrelay-store's contract suite does).
//!
//! Each case makes its own keys, so on Cassandra the cases share the
//! keyspaces and look at their own authors only.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use nostr::prelude::*;
use vrelay::transfer::{self, reasons, ExportSettings, ImportSettings, Input, Summary};
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::{Bus, RelayName, Submit};
use vrelay_config::{Config, Mode};
use vrelay_store::cassandra::{CassandraStore, Options};
use vrelay_store::memory::MemoryStore;
use vrelay_store::Store;

const DAY: u64 = 86_400;

fn now() -> u64 {
    Timestamp::now().as_secs()
}

fn config(more: &[(&str, &str)]) -> Config {
    let mut vars = vec![("VRELAY_ENV_FILE".to_string(), std::env::temp_dir().join("vrelay-transfer-none.env").display().to_string())];
    vars.extend(more.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    Config::load_from_for(Mode::Import, vars).unwrap_or_else(|p| panic!("{p}"))
}

fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> String {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap().as_json()
}

fn id_of(line: &str) -> String {
    vrelay_proto::Event::parse(line).unwrap().id().to_hex()
}

static FILES: AtomicU64 = AtomicU64::new(0);

/// The lines as a file of their own.
fn file(lines: &[String]) -> PathBuf {
    let n = FILES.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("vrelay-transfer-{}-{n}.jsonl", std::process::id()));
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

/// An import of `lines`, from a file or as a stream.
async fn import(store: &Arc<dyn Store>, bus: Option<Arc<dyn Bus>>, lines: &[String], trust: bool, stream: bool) -> Summary {
    let s = ImportSettings::from_config(&config(&[]), trust);
    let input = if stream {
        Input::Stream(Box::new(std::io::Cursor::new(lines.join("\n").into_bytes())))
    } else {
        Input::File(file(lines))
    };
    let sum = transfer::import(s, store.clone(), bus, input).await.unwrap();
    assert_eq!(sum.failed, 0, "{}", sum.line());
    sum
}

/// The ids a filter gives now.
async fn ids(store: &Arc<dyn Store>, filter: &str) -> BTreeSet<String> {
    let f = vrelay_proto::Filter::parse(filter, &vrelay_proto::FilterLimits { max_tag_names: 3 }).unwrap();
    store.query(&f, 10_000, now()).await.unwrap().iter().map(|e| e.id().to_hex()).collect()
}

/// The ids of the events of `authors` an export of `store` writes.
async fn exported(store: &Arc<dyn Store>, authors: &[String], since: Option<u64>, until: Option<u64>) -> (Vec<String>, BTreeSet<String>) {
    let mut s = ExportSettings::from_config(&config(&[]), since, until);
    // Pages of a few, so that the walk turns pages.
    s.page = 3;
    let mut out: Vec<u8> = Vec::new();
    transfer::export(&s, &**store, &mut out).await.unwrap();
    let text = String::from_utf8(out).unwrap();
    let mine: Vec<String> = text
        .lines()
        .filter(|l| {
            let e = vrelay_proto::Event::parse(l).unwrap();
            authors.contains(&e.pubkey().to_hex())
        })
        .map(str::to_string)
        .collect();
    let set = mine.iter().map(|l| id_of(l)).collect();
    (mine, set)
}

fn set(v: &[&String]) -> BTreeSet<String> {
    v.iter().map(|l| id_of(l)).collect()
}

/// The newest version of an address stays whatever the order of the lines.
async fn replaceables_in_any_order(a: &Arc<dyn Store>, b: &Arc<dyn Store>) {
    let k = Keys::generate();
    let t = now() - 1000;
    let profiles: Vec<String> = (0..4).map(|n| event(&k, 0, &[], &format!("profile {n}"), t + n)).collect();
    let cards: Vec<String> = (0..4).map(|n| event(&k, 30078, &[&["d", "card"]], &format!("card {n}"), t + n)).collect();
    let mut up: Vec<String> = profiles.iter().chain(&cards).cloned().collect();
    // The puts run side by side: which of them were older when they came
    // differs from run to run; what stays does not.
    let sum = import(a, None, &up, false, false).await;
    assert_eq!(sum.stored + sum.older, 8, "oldest first: {}", sum.line());
    up.reverse();
    let sum = import(b, None, &up, false, true).await;
    assert_eq!(sum.stored + sum.older, 8, "newest first: {}", sum.line());
    let f = format!(r#"{{"authors":["{}"],"kinds":[0,30078]}}"#, k.public_key().to_hex());
    let want = set(&[&profiles[3], &cards[3]]);
    assert_eq!(ids(a, &f).await, want);
    assert_eq!(ids(b, &f).await, want);
}

/// A deletion before its target: the target ends deleted, by `e` and by
/// `a`, from a file and from a stream; a stranger's deletes nothing; the
/// queue hears of the regular one.
async fn deletion_before_target(store: &Arc<dyn Store>, stream: bool) {
    let (k, stranger) = (Keys::generate(), Keys::generate());
    let t = now() - 1000;
    let note = event(&k, 1, &[], "to be deleted", t);
    let kept = event(&k, 1, &[], "kept", t + 1);
    let card = event(&k, 30078, &[&["d", "gone"]], "card", t + 2);
    let address = format!("30078:{}:gone", k.public_key().to_hex());
    let deletion = event(&k, 5, &[&["e", &id_of(&note)], &["a", &address]], "", t + 10);
    let foreign = event(&stranger, 5, &[&["e", &id_of(&kept)]], "", t + 11);
    let bus: Arc<dyn Bus> = Arc::new(MemoryBus::with(4, 128, 5, 1000));
    let lines = vec![deletion.clone(), foreign.clone(), note.clone(), kept.clone(), card.clone()];
    let sum = import(store, Some(bus.clone()), &lines, false, stream).await;
    assert_eq!((sum.read, sum.stored, sum.removed), (5, 5, 2), "{}", sum.line());
    let mine = format!(r#"{{"authors":["{}"]}}"#, k.public_key().to_hex());
    assert_eq!(ids(store, &mine).await, set(&[&kept, &deletion]), "the note and the card are gone, the kind 5 is kept");
    let probe = vrelay_proto::Event::parse(&note).unwrap();
    assert_eq!(bus.submit(&probe, &RelayName("r1".into())).await.unwrap(), Submit::Deleted, "the queue refuses the deleted note");
    // A second run: nothing comes back, nothing more is removed.
    let again = import(store, Some(bus), &lines, false, stream).await;
    assert_eq!((again.stored, again.removed, again.duplicate, again.deleted), (0, 0, 3, 2), "{}", again.line());
}

/// The same file twice: the second stores nothing and tells every event as
/// there already.
async fn idempotent(store: &Arc<dyn Store>) {
    let k = Keys::generate();
    let t = now() - 1000;
    let mut lines: Vec<String> = (0..20).map(|n| event(&k, 1, &[&["t", "x"]], &format!("note {n}"), t + n)).collect();
    lines.push(event(&k, 0, &[], "old profile", t));
    lines.push(event(&k, 0, &[], "new profile", t + 5));
    lines.push(event(&k, 1059, &[&["p", &k.public_key().to_hex()]], "wrap", t));
    let first = import(store, None, &lines, false, false).await;
    assert_eq!((first.stored + first.older, first.skipped_total()), (23, 0), "{}", first.line());
    let second = import(store, None, &lines, false, false).await;
    assert_eq!(second.stored, 0, "{}", second.line());
    assert_eq!(second.duplicate + second.older + second.deleted, 23, "{}", second.line());
    let f = format!(r#"{{"authors":["{}"]}}"#, k.public_key().to_hex());
    assert_eq!(ids(store, &f).await.len(), 21, "20 notes and the newest profile (a wrap is not found by its author)");
}

/// What is passed over, and what the window of a fresh event would refuse
/// but an import takes.
async fn skipped_kinds(store: &Arc<dyn Store>) {
    let k = Keys::generate();
    let n = now();
    let old_note = event(&k, 1, &[], "five years old", n - 5 * 365 * DAY);
    let ahead = event(&k, 1, &[], "a day ahead", n + DAY);
    let wrap_young = event(&k, 1059, &[&["p", &k.public_key().to_hex()]], "ten days", n - 10 * DAY);
    let lines = vec![
        event(&k, 20001, &[], "ephemeral", n),
        event(&k, 21059, &[], "typing", n),
        event(&k, 30315, &[&["d", "general"]], "online", n),
        event(&k, 1, &[&["expiration", &(n - 10).to_string()]], "expired", n - 100),
        event(&k, 1059, &[&["p", &k.public_key().to_hex()]], "past the 90 days", n - 100 * DAY),
        event(&k, 1, &[&["t", &"x".repeat(2000)]], "a tag too long", n),
        "not an event".to_string(),
        old_note.clone(),
        ahead.clone(),
        wrap_young.clone(),
    ];
    let sum = import(store, None, &lines, false, false).await;
    let want: Vec<(&str, u64)> = vec![
        (reasons::EPHEMERAL, 2),
        (reasons::EXPIRED, 1),
        (reasons::MEMORY_ONLY, 1),
        (reasons::PAST_RETENTION, 1),
        (reasons::TAG_TOO_LARGE, 1),
        (reasons::UNREADABLE, 1),
    ];
    let mut got: Vec<(&str, u64)> = sum.skipped.iter().map(|(k, v)| (*k, *v)).collect();
    got.sort();
    let mut want = want;
    want.sort();
    assert_eq!(got, want, "{}", sum.line());
    assert_eq!((sum.read, sum.stored), (10, 3), "{}", sum.line());
    let f = format!(r#"{{"ids":["{}","{}","{}"]}}"#, id_of(&old_note), id_of(&ahead), id_of(&wrap_young));
    assert_eq!(ids(store, &f).await.len(), 3);
}

/// A bad signature and a bad id are passed over; with `--trust` taken.
async fn bad_signature(store: &Arc<dyn Store>) {
    let k = Keys::generate();
    let good = event(&k, 1, &[], "hello", now() - 10);
    let sig = vrelay_proto::Event::parse(&good).unwrap().sig().to_hex();
    let flipped = format!("{}{}", if sig.starts_with('0') { "1" } else { "0" }, &sig[1..]);
    let bad_sig = good.replace(&sig, &flipped);
    let other = event(&k, 1, &[], "world", now() - 10);
    let bad_id = other.replace("world", "w0rld");
    let sum = import(store, None, &[bad_sig.clone(), bad_id.clone()], false, false).await;
    assert_eq!(sum.skipped.get(reasons::BAD_SIGNATURE), Some(&1), "{}", sum.line());
    assert_eq!(sum.skipped.get(reasons::BAD_ID), Some(&1), "{}", sum.line());
    assert_eq!(sum.stored, 0);
    let trusted = import(store, None, &[bad_sig], true, false).await;
    assert_eq!(trusted.stored, 1, "--trust takes it: {}", trusted.line());
}

/// An export imported into another store gives the same events; a deleted
/// one is not written; `--since` and `--until` choose by `created_at`.
async fn round_trip(a: &Arc<dyn Store>, b: &Arc<dyn Store>) {
    let k = Keys::generate();
    let t = now() - 10_000;
    let mut lines: Vec<String> = (0..10).map(|n| event(&k, 1, &[&["t", "rt"]], &format!("n{n}"), t + n * 100)).collect();
    lines.push(event(&k, 0, &[], "profile v1", t));
    let profile = event(&k, 0, &[], "profile v2", t + 1);
    lines.push(profile.clone());
    let wrap = event(&k, 1059, &[&["p", &k.public_key().to_hex()]], "multi\nline", t + 5);
    lines.push(wrap.clone());
    let doomed = lines[3].clone();
    let deletion = event(&k, 5, &[&["e", &id_of(&doomed)]], "", t + 2000);
    lines.push(deletion);
    import(a, None, &lines, false, false).await;
    let authors = vec![k.public_key().to_hex()];
    let (written, from_a) = exported(a, &authors, None, None).await;
    assert_eq!(from_a.len(), 12, "ten notes less the deleted one, the newest profile, the wrap, the kind 5");
    assert!(!from_a.contains(&id_of(&doomed)) && !from_a.contains(&id_of(&lines[10])));
    assert!(from_a.contains(&id_of(&profile)) && from_a.contains(&id_of(&wrap)));
    let sum = import(b, None, &written, false, true).await;
    assert_eq!((sum.stored, sum.skipped_total()), (12, 0), "{}", sum.line());
    let (_, from_b) = exported(b, &authors, None, None).await;
    assert_eq!(from_a, from_b, "the same events in the store imported into");
    let (_, window) = exported(a, &authors, Some(t + 100), Some(t + 300)).await;
    assert_eq!(window, set(&[&lines[1], &lines[2]]), "n1 and n2; n3 is deleted");
}

fn stores_in_memory() -> (Arc<dyn Store>, Arc<dyn Store>) {
    (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()))
}

#[tokio::test(flavor = "multi_thread")]
async fn import_and_export_in_memory() {
    let (a, b) = stores_in_memory();
    replaceables_in_any_order(&a, &b).await;
    let (a, b) = stores_in_memory();
    deletion_before_target(&a, false).await;
    deletion_before_target(&b, true).await;
    idempotent(&stores_in_memory().0).await;
    skipped_kinds(&stores_in_memory().0).await;
    bad_signature(&stores_in_memory().0).await;
    let (a, b) = stores_in_memory();
    round_trip(&a, &b).await;
}

/// Two keyspaces of their own; dropped after the run unless `VRELAY_TEST_KEEP`.
#[tokio::test(flavor = "multi_thread")]
async fn import_and_export_on_cassandra() {
    let Ok(addr) = std::env::var("VRELAY_TEST_CASSANDRA") else {
        eprintln!("SKIPPED: VRELAY_TEST_CASSANDRA not set");
        return;
    };
    let run = now();
    let mut stores: Vec<Arc<dyn Store>> = Vec::new();
    let mut keyspaces = Vec::new();
    for side in ["a", "b"] {
        let ks = format!("vrelay_import_{run}_{side}");
        let c = config(&[("VRELAY_STORE_NODES", &addr), ("VRELAY_STORE_KEYSPACE", &ks), ("VRELAY_STORE_REQUEST_TIMEOUT_MS", "20000")]);
        CassandraStore::migrate(&c).await.expect("migrate");
        stores.push(Arc::new(CassandraStore::open(&c, Options::from_config(&c)).await.expect("open")));
        keyspaces.push(ks);
    }
    let (a, b) = (&stores[0], &stores[1]);
    replaceables_in_any_order(a, b).await;
    deletion_before_target(a, false).await;
    deletion_before_target(b, true).await;
    idempotent(a).await;
    skipped_kinds(a).await;
    bad_signature(a).await;
    round_trip(a, b).await;
    speed(a, &addr).await;
    if std::env::var("VRELAY_TEST_KEEP").is_err() {
        let session = scylla::client::session_builder::SessionBuilder::new().known_node(&addr).build().await.unwrap();
        for ks in keyspaces {
            session.query_unpaged(format!("DROP KEYSPACE IF EXISTS {ks}"), ()).await.unwrap();
        }
    }
}

/// How fast an import goes into this Cassandra: `VRELAY_TEST_IMPORT_EVENTS`
/// events (none when not set), gift wraps and group messages of many keys.
async fn speed(store: &Arc<dyn Store>, addr: &str) {
    let Some(n) = std::env::var("VRELAY_TEST_IMPORT_EVENTS").ok().and_then(|v| v.parse::<u64>().ok()) else { return };
    let senders: Vec<Keys> = (0..50).map(|_| Keys::generate()).collect();
    let t = now() - DAY;
    let lines: Vec<String> = (0..n)
        .map(|i| {
            let k = &senders[(i % 50) as usize];
            if i % 2 == 0 {
                event(k, 1059, &[&["p", &senders[((i / 2) % 50) as usize].public_key().to_hex()]], &"x".repeat(600), t + i % DAY)
            } else {
                event(k, 9, &[&["h", &format!("g{}", i % 200)]], &"y".repeat(300), t + i % DAY)
            }
        })
        .collect();
    let path = file(&lines);
    let started = std::time::Instant::now();
    let s = ImportSettings::from_config(&config(&[("VRELAY_STORE_NODES", addr)]), false);
    let sum = transfer::import(s, store.clone(), None, Input::File(path)).await.unwrap();
    let secs = started.elapsed().as_secs_f64();
    eprintln!("import speed: {} events in {secs:.1} s, {:.0} a second ({})", n, n as f64 / secs, sum.line());
    let started = std::time::Instant::now();
    let mut out: Vec<u8> = Vec::new();
    let e = transfer::export(&ExportSettings::from_config(&config(&[]), None, None), &**store, &mut out).await.unwrap();
    let secs = started.elapsed().as_secs_f64();
    eprintln!("export speed: {} events in {secs:.1} s, {:.0} a second", e.written, e.written as f64 / secs);
}
