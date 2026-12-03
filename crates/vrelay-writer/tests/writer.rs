// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The writer on the bus in memory and a small store of these tests (the
//! real store in memory is vrelay-store's).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::{Ack, Bus, Outcome, RelayName, Submit};
use vrelay_config::Term;
use vrelay_proto::{newer, Event, EventId, Filter, LiveKey, PubKey};
use vrelay_store::{Doomed, Keep, LimitSettings, Put, Queued, Store, StoreError};
use vrelay_writer::{keep, words, Settings, Writer};

const COME: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(300);
const PARTS: u32 = 4;
/// Jobs of a part in hand at once.
const WINDOW: u32 = 16;

static NEXT: AtomicU64 = AtomicU64::new(1);

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}

fn hex64(n: u64) -> String {
    format!("{n:064x}")
}

fn ev(kind: u16, author: u64, created_at: u64, tags: &[(&str, &str)]) -> Event {
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let tags: Vec<String> = tags.iter().map(|(k, v)| format!("[\"{k}\",\"{v}\"]")).collect();
    let json = format!(
        r#"{{"id":"{}","pubkey":"{}","created_at":{created_at},"kind":{kind},"tags":[{}],"content":"","sig":"{}"}}"#,
        hex64(n),
        hex64(author),
        tags.join(","),
        "0".repeat(128)
    );
    Event::parse(&json).unwrap()
}

fn note(author: u64) -> Event {
    ev(1, author, now(), &[])
}

/// A store of a few maps: what it holds, the order of the calls, and
/// switches for the cases.
#[derive(Default)]
struct FakeStore {
    st: Mutex<FakeState>,
    down: AtomicBool,
    /// Ids that fail while the store is up.
    bad: Mutex<HashSet<EventId>>,
    slow_ms: AtomicU64,
    /// Ids slower than the rest, in milliseconds.
    slow_ids: Mutex<HashMap<EventId, u64>>,
    in_flight: AtomicUsize,
    most_in_flight: AtomicUsize,
}

#[derive(Default)]
struct FakeState {
    events: HashMap<EventId, Event>,
    latest: HashMap<(u16, PubKey, String), (u64, EventId)>,
    log: Vec<String>,
    keeps: HashMap<EventId, Keep>,
    /// Put without a look (a first delivery).
    unlooked: HashSet<EventId>,
}

impl FakeStore {
    fn log(&self) -> Vec<String> {
        self.st.lock().unwrap().log.clone()
    }
    fn has(&self, e: &Event) -> bool {
        self.st.lock().unwrap().events.contains_key(e.id())
    }
    fn hold(&self, e: &Event) {
        self.st.lock().unwrap().events.insert(*e.id(), e.clone());
    }
}

#[async_trait]
impl Store for FakeStore {
    async fn put(&self, e: &Event, keep: Keep) -> Result<Put, StoreError> {
        self.put_with(e, keep, true).await
    }

    async fn put_queued(&self, e: &Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        if q.first {
            self.st.lock().unwrap().unlooked.insert(*e.id());
        }
        self.put_with(e, keep, !q.first).await
    }

    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError> {
        let mut st = self.st.lock().unwrap();
        st.log.push(format!("deletes {}", by.id()));
        let ids = by.values("e").filter_map(EventId::from_hex);
        Ok(ids
            .filter(|id| st.events.get(id).is_some_and(|x| x.pubkey() == by.pubkey()))
            .map(|id| Doomed { id, keep: Keep { secs: Some(60) } })
            .collect())
    }

    async fn delete(&self, by: &Event) -> Result<u32, StoreError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("down".into()));
        }
        let mut st = self.st.lock().unwrap();
        st.log.push(format!("delete {}", by.id()));
        let mut n = 0;
        for id in by.values("e").filter_map(EventId::from_hex).collect::<Vec<_>>() {
            if st.events.get(&id).is_some_and(|x| x.pubkey() == by.pubkey()) {
                st.events.remove(&id);
                n += 1;
            }
        }
        Ok(n)
    }

    async fn query(&self, _: &Filter, _: usize, _: u64) -> Result<Vec<Event>, StoreError> {
        Ok(Vec::new())
    }

    async fn items(&self, _: &Filter, _: usize, _: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        Ok(Vec::new())
    }

    async fn ready(&self) -> Result<(), StoreError> {
        if self.down.load(Ordering::SeqCst) {
            Err(StoreError::Unavailable("down".into()))
        } else {
            Ok(())
        }
    }
}

impl FakeStore {
    /// A put; `look`: a regular event there already is a duplicate.
    async fn put_with(&self, e: &Event, keep: Keep, look: bool) -> Result<Put, StoreError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("down".into()));
        }
        if self.bad.lock().unwrap().contains(e.id()) {
            return Err(StoreError::Other("this one fails".into()));
        }
        let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_in_flight.fetch_max(n, Ordering::SeqCst);
        let slow = self.slow_ids.lock().unwrap().get(e.id()).copied().unwrap_or_else(|| self.slow_ms.load(Ordering::SeqCst));
        if slow > 0 {
            tokio::time::sleep(Duration::from_millis(slow)).await;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        let mut st = self.st.lock().unwrap();
        st.log.push(format!("put {}", e.id()));
        let regular = e.address().is_none();
        if st.events.contains_key(e.id()) && (look || !regular) {
            return Ok(Put::Duplicate);
        }
        if let Some(a) = e.address() {
            let key = (a.kind, *a.pubkey, a.d.to_string());
            if let Some((at, id)) = st.latest.get(&key) {
                if !newer(e.created_at(), e.id(), *at, id) {
                    return Ok(Put::Older);
                }
            }
            st.latest.insert(key, (e.created_at(), *e.id()));
        }
        st.keeps.insert(*e.id(), keep);
        st.events.insert(*e.id(), e.clone());
        Ok(Put::Stored)
    }
}

fn settings() -> Settings {
    Settings {
        parts: (0..PARTS).collect(),
        limit: LimitSettings::fixed(PARTS as usize),
        retry_first: Duration::from_millis(10),
        retry_max: Duration::from_millis(40),
        max_attempts: 3,
        term: Term { keep: Duration::from_secs(90 * 86_400), kinds: vec![1059, 9], backdated_kinds: vec![1059], backdated: Duration::from_secs(2 * 86_400) },
        settle_most: Duration::from_secs(5),
        // The events of these tests carry no signature.
        verify: false,
    }
}

struct World {
    bus: Arc<MemoryBus>,
    store: Arc<FakeStore>,
    writer: Arc<Writer>,
    me: RelayName,
    acks: mpsc::Receiver<Ack>,
    live: mpsc::Receiver<Arc<Event>>,
}

async fn world(s: Settings) -> World {
    let bus = Arc::new(MemoryBus::with(PARTS, WINDOW, 5, 1024));
    let store = Arc::new(FakeStore::default());
    let writer = Arc::new(Writer::new(s, store.clone(), bus.clone()));
    let me = RelayName("serve_1".into());
    let acks = bus.acks(&me).await.unwrap();
    let live = bus.live().await.unwrap();
    bus.listen_all(true).await.unwrap();
    World { bus, store, writer, me, acks, live }
}

/// Starts the writer; the sender stops it, the handle ends with it.
fn start(w: &World) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = oneshot::channel::<()>();
    let writer = w.writer.clone();
    let h = tokio::spawn(async move {
        writer
            .run(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    (tx, h)
}

async fn next<T>(rx: &mut mpsc::Receiver<T>) -> T {
    timeout(COME, rx.recv()).await.expect("in time").expect("open")
}

async fn quiet<T: std::fmt::Debug>(rx: &mut mpsc::Receiver<T>) {
    if let Ok(Some(x)) = timeout(QUIET, rx.recv()).await {
        panic!("nothing more should come, came {x:?}");
    }
}

#[tokio::test]
async fn the_happy_path() {
    let mut w = world(settings()).await;
    let sent: Vec<Event> = (0..8).map(note).collect();
    for e in &sent {
        w.bus.submit(e, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    let mut acked = HashSet::new();
    let mut heard = HashSet::new();
    for _ in &sent {
        let a = next(&mut w.acks).await;
        assert_eq!(a.outcome, Outcome::Stored);
        acked.insert(a.id);
        heard.insert(*next(&mut w.live).await.id());
    }
    let want: HashSet<EventId> = sent.iter().map(|e| *e.id()).collect();
    assert_eq!(acked, want);
    assert_eq!(heard, want, "every stored event is published live");
    assert!(sent.iter().all(|e| w.store.has(e)));
    stop.send(()).unwrap();
    h.await.unwrap();
    let snap = w.writer.snapshot();
    assert_eq!(snap.stored, 8);
    assert_eq!(snap.parts.iter().map(|p| p.jobs).sum::<u64>(), 8);
    assert!(snap.store_calls >= 8 && snap.bus_calls >= 16, "{snap:?}");
}

/// N6 of the second review: the writer stored whatever came on the queue.
/// A job whose id or signature is false (a holder of serve's credential
/// publishing there, a kind 5 of any key) is refused before the store sees
/// it, a kind 5 too; a true one beside them is stored.
#[tokio::test]
async fn a_forged_job_is_refused_before_the_store_sees_it() {
    use nostr::prelude as n;
    use nostr::prelude::FinalizeEvent;
    let mut w = world(Settings { verify: true, ..settings() }).await;
    let keys = n::Keys::generate();
    let sign = |kind: u16, content: &str, tags: Vec<n::Tag>| {
        let e = n::EventBuilder::new(n::Kind::from(kind), content).tags(tags).finalize(&keys).unwrap();
        Event::parse(&e.as_json()).unwrap()
    };
    let good = sign(1, "hi", vec![]);
    // Other content under the id of a true event (not the one stored after:
    // the window of the queue would take a copy of its id for it), and a
    // kind 5 of the true author whose signature is not his.
    let taken = sign(1, "taken", vec![]);
    let other = Event::parse(&taken.json().replace("\"taken\"", "\"ho\"")).unwrap();
    let deletion = sign(5, "", vec![n::Tag::parse(["e", &good.id().to_string()]).unwrap()]);
    let hex = deletion.sig().hex();
    let (first, rest) = hex.as_str().split_at(1);
    let flipped = format!("{}{rest}", if first == "0" { '1' } else { '0' });
    let forged_deletion = Event::parse(&deletion.json().replace(hex.as_str(), &flipped)).unwrap();
    for e in [&other, &forged_deletion] {
        assert!(!e.verify());
        w.bus.submit(e, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    for _ in 0..2 {
        let a = next(&mut w.acks).await;
        assert_eq!(a.outcome, Outcome::Refused(words::FORGED.into()), "{a:?}");
    }
    w.bus.submit(&good, &w.me).await.unwrap();
    assert_eq!(next(&mut w.acks).await.outcome, Outcome::Stored);
    quiet(&mut w.acks).await;
    stop.send(()).unwrap();
    h.await.unwrap();
    assert!(w.store.has(&good));
    assert!(!w.store.log().iter().any(|l| l.contains("delete")), "the forged kind 5 never reached the store: {:?}", w.store.log());
    assert_eq!(w.writer.snapshot().forged, 2);
}

#[tokio::test]
async fn the_jobs_of_one_part_run_side_by_side() {
    let mut s = settings();
    s.limit = LimitSettings::fixed(8);
    let mut w = world(s).await;
    w.store.slow_ms.store(30, Ordering::SeqCst);
    // One author: one part.
    let sent: Vec<Event> = (0..24).map(|_| note(1)).collect();
    for e in &sent {
        w.bus.submit(e, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    let mut acked = HashSet::new();
    for _ in &sent {
        let a = next(&mut w.acks).await;
        assert_eq!(a.outcome, Outcome::Stored);
        assert!(acked.insert(a.id), "each answered once");
    }
    quiet(&mut w.acks).await;
    stop.send(()).unwrap();
    h.await.unwrap();
    assert_eq!(w.store.most_in_flight.load(Ordering::SeqCst), 8, "as many at once as the concurrency, in one part");
    assert!(sent.iter().all(|e| w.store.has(e)));
}

#[tokio::test]
async fn two_writers_take_one_part_together() {
    let mut w = world(settings()).await;
    w.store.slow_ms.store(10, Ordering::SeqCst);
    let second = Arc::new(Writer::new(settings(), w.store.clone(), w.bus.clone()));
    let sent: Vec<Event> = (0..40).map(|_| note(2)).collect();
    for e in &sent {
        w.bus.submit(e, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    let (stop2, rx2) = oneshot::channel::<()>();
    let h2 = tokio::spawn({
        let second = second.clone();
        async move {
            second
                .run(async move {
                    let _ = rx2.await;
                })
                .await
                .unwrap()
        }
    });
    let mut acked = HashSet::new();
    for _ in &sent {
        assert!(acked.insert(next(&mut w.acks).await.id));
    }
    quiet(&mut w.acks).await;
    stop.send(()).unwrap();
    stop2.send(()).unwrap();
    h.await.unwrap();
    h2.await.unwrap();
    let (one, two) = (w.writer.snapshot().stored, second.snapshot().stored);
    assert_eq!(one + two, 40, "every job once over both");
    assert!(one > 0 && two > 0, "both took some: {one} and {two}");
}

#[tokio::test]
async fn a_deletion_waits_for_the_event_before_it_in_its_part() {
    let mut w = world(settings()).await;
    // The target is slow to store; its deletion comes right after it, in
    // the same part (the same author), and would find nothing yet.
    let target = note(14);
    let del = ev(5, 14, now(), &[("e", &target.id().to_hex())]);
    w.store.slow_ids.lock().unwrap().insert(*target.id(), 300);
    w.bus.submit(&target, &w.me).await.unwrap();
    w.bus.submit(&del, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    let mut acks = [next(&mut w.acks).await, next(&mut w.acks).await];
    acks.sort_by_key(|a| a.id != *target.id());
    assert_eq!(acks[0].outcome, Outcome::Stored);
    assert_eq!(acks[1], Ack { id: *del.id(), outcome: Outcome::Stored });
    stop.send(()).unwrap();
    h.await.unwrap();
    assert!(!w.store.has(&target), "deleted: the deletion looked after it was stored");
    let log = w.store.log();
    let put = log.iter().position(|l| *l == format!("put {}", target.id())).unwrap();
    let looked = log.iter().position(|l| *l == format!("deletes {}", del.id())).unwrap();
    assert!(put < looked, "{log:?}");
    assert_eq!(w.bus.submit(&target, &w.me).await.unwrap(), Submit::Deleted);
    assert_eq!(w.writer.snapshot().settle_waits, 1);
}

/// A group message (routed by its `h`) and the kind 5 of its author that
/// deletes it (routed by the author), in two parts of the queue.
fn group_message_and_its_deletion(author: u64) -> (Event, Event) {
    for n in 0.. {
        let h = format!("group-{author}-{n}");
        let target = ev(9, author, now(), &[("h", &h)]);
        let del = ev(5, author, now(), &[("e", &target.id().to_hex())]);
        if target.routing_key().part(PARTS) != del.routing_key().part(PARTS) {
            return (target, del);
        }
    }
    unreachable!()
}

#[tokio::test]
async fn a_deletion_in_another_part_than_its_target_still_deletes_it() {
    let mut w = world(settings()).await;
    // Sent one after the other, handled side by side: the target is slow to
    // store, so its deletion looks first and finds nothing.
    let (target, del) = group_message_and_its_deletion(21);
    w.store.slow_ids.lock().unwrap().insert(*target.id(), 300);
    w.bus.submit(&target, &w.me).await.unwrap();
    w.bus.submit(&del, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    let mut acks = [next(&mut w.acks).await, next(&mut w.acks).await];
    acks.sort_by_key(|a| a.id != *target.id());
    assert_eq!(acks[0].outcome, Outcome::Stored);
    assert_eq!(acks[1], Ack { id: *del.id(), outcome: Outcome::Stored });
    stop.send(()).unwrap();
    h.await.unwrap();
    assert!(!w.store.has(&target), "deleted: the deletion looked again once every part was past it");
    assert_eq!(w.bus.submit(&target, &w.me).await.unwrap(), Submit::Deleted, "and the queue was told");
    let snap = w.writer.snapshot();
    assert_eq!((snap.settle_everywhere, snap.found_late), (1, 1), "{snap:?}");
}

#[tokio::test]
async fn a_deletion_that_finds_its_targets_waits_for_no_other_part() {
    let mut w = world(settings()).await;
    let (target, del) = group_message_and_its_deletion(22);
    w.bus.submit(&target, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    assert_eq!(next(&mut w.acks).await.outcome, Outcome::Stored);
    // Something slow in the target's part, queued before the deletion.
    let slow = ev(9, 23, now(), &[("h", target.first_value("h").unwrap())]);
    w.store.slow_ids.lock().unwrap().insert(*slow.id(), 1500);
    w.bus.submit(&slow, &w.me).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    w.bus.submit(&del, &w.me).await.unwrap();
    assert_eq!(next(&mut w.acks).await, Ack { id: *del.id(), outcome: Outcome::Stored }, "before the slow one");
    assert_eq!(next(&mut w.acks).await.id, *slow.id());
    stop.send(()).unwrap();
    h.await.unwrap();
    assert!(!w.store.has(&target));
    assert_eq!(w.writer.snapshot().settle_everywhere, 0);
}

#[tokio::test]
async fn a_deletion_does_not_wait_for_what_came_after_it() {
    let mut w = world(settings()).await;
    let early = note(15);
    let del = ev(5, 15, now(), &[("e", &early.id().to_hex())]);
    let late = note(15);
    w.bus.submit(&early, &w.me).await.unwrap();
    w.bus.submit(&del, &w.me).await.unwrap();
    w.bus.submit(&late, &w.me).await.unwrap();
    // The one after the deletion is slow: the deletion is answered first.
    w.store.slow_ids.lock().unwrap().insert(*late.id(), 1000);
    let (stop, h) = start(&w);
    let mut order = Vec::new();
    for _ in 0..3 {
        order.push(next(&mut w.acks).await.id);
    }
    assert_eq!(order[2], *late.id(), "{order:?}");
    stop.send(()).unwrap();
    h.await.unwrap();
    assert!(!w.store.has(&early) && w.store.has(&late));
}

#[tokio::test]
async fn versions_of_one_address_at_once_keep_the_newest() {
    let mut s = settings();
    s.limit = LimitSettings::fixed(16);
    let mut w = world(s).await;
    w.store.slow_ms.store(5, Ordering::SeqCst);
    let t = now();
    let versions: Vec<Event> = (0..12).map(|i| ev(30078, 16, t - 100 + i, &[("d", "x")])).collect();
    for v in versions.iter().rev() {
        w.bus.submit(v, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    let mut stored = 0;
    for _ in &versions {
        let a = next(&mut w.acks).await;
        if a.outcome == Outcome::Stored {
            stored += 1;
        } else {
            assert_eq!(a.outcome, Outcome::Older);
        }
    }
    assert!(stored >= 1);
    stop.send(()).unwrap();
    h.await.unwrap();
    let st = w.store.st.lock().unwrap();
    let newest = versions.last().unwrap();
    assert_eq!(st.latest.get(&(30078, *newest.pubkey(), "x".to_string())).map(|v| v.1), Some(*newest.id()));
}

#[tokio::test]
async fn stored_then_died_before_live_is_published_on_the_next_delivery() {
    let mut w = world(settings()).await;
    // The first writer stored it and died before it published.
    let e = note(5);
    w.store.hold(&e);
    w.bus.submit(&e, &w.me).await.unwrap();
    let part = e.routing_key().part(PARTS);
    let mut first = w.bus.jobs(part).await.unwrap();
    let job = next(&mut first).await;
    drop(first);
    drop(job);
    // A copy sent again later than the window of the queue comes as a first
    // delivery: written again without a look, stored, published again.
    let resent = note(6);
    w.store.hold(&resent);
    w.bus.submit(&resent, &w.me).await.unwrap();

    let (stop, h) = start(&w);
    let mut acks = [next(&mut w.acks).await, next(&mut w.acks).await];
    acks.sort_by_key(|a| a.id != *e.id());
    assert_eq!(acks[0], Ack { id: *e.id(), outcome: Outcome::Duplicate }, "a delivery again looks");
    assert_eq!(acks[1], Ack { id: *resent.id(), outcome: Outcome::Stored });
    let mut heard = [*next(&mut w.live).await.id(), *next(&mut w.live).await.id()];
    heard.sort();
    let mut want = [*e.id(), *resent.id()];
    want.sort();
    assert_eq!(heard, want, "the live subscribers hear it after all");
    quiet(&mut w.live).await;
    stop.send(()).unwrap();
    h.await.unwrap();
    let snap = w.writer.snapshot();
    assert_eq!((snap.duplicate, snap.republished, snap.stored), (1, 1, 1));
    let st = w.store.st.lock().unwrap();
    assert!(st.unlooked.contains(resent.id()) && !st.unlooked.contains(e.id()));
}

#[tokio::test]
async fn a_first_delivery_is_put_without_a_look() {
    let mut w = world(settings()).await;
    let a = note(20);
    let profile = ev(0, 20, now(), &[]);
    w.bus.submit(&a, &w.me).await.unwrap();
    w.bus.submit(&profile, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    for _ in 0..2 {
        assert_eq!(next(&mut w.acks).await.outcome, Outcome::Stored);
    }
    stop.send(()).unwrap();
    h.await.unwrap();
    let st = w.store.st.lock().unwrap();
    assert!(st.unlooked.contains(a.id()) && st.unlooked.contains(profile.id()), "both told first");
}

#[tokio::test]
async fn store_down_then_up() {
    let mut w = world(settings()).await;
    w.store.down.store(true, Ordering::SeqCst);
    let a = note(7);
    let b = note(7);
    w.bus.submit(&a, &w.me).await.unwrap();
    w.bus.submit(&b, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    quiet(&mut w.acks).await;
    let snap = w.writer.snapshot();
    assert!(snap.retried >= 3, "it keeps trying: {snap:?}");
    assert_eq!(snap.poisoned, 0, "a store that is down poisons nothing");
    assert_eq!(w.bus.pending(a.routing_key().part(PARTS)), (0, 2), "both in hand, held while the store is down");
    w.store.down.store(false, Ordering::SeqCst);
    let mut acks = [next(&mut w.acks).await, next(&mut w.acks).await];
    acks.sort_by_key(|x| x.id != *a.id());
    assert_eq!(acks, [Ack { id: *a.id(), outcome: Outcome::Stored }, Ack { id: *b.id(), outcome: Outcome::Stored }]);
    let mut heard = [*next(&mut w.live).await.id(), *next(&mut w.live).await.id()];
    heard.sort();
    let mut want = [*a.id(), *b.id()];
    want.sort();
    assert_eq!(heard, want);
    stop.send(()).unwrap();
    h.await.unwrap();
}

#[tokio::test]
async fn an_event_that_always_fails_is_refused_and_its_part_goes_on() {
    let mut w = world(settings()).await;
    let p = note(8);
    let q = note(8);
    w.store.bad.lock().unwrap().insert(*p.id());
    w.bus.submit(&p, &w.me).await.unwrap();
    w.bus.submit(&q, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    let mut acks = [next(&mut w.acks).await, next(&mut w.acks).await];
    acks.sort_by_key(|a| a.id != *p.id());
    assert_eq!(acks[0], Ack { id: *p.id(), outcome: Outcome::Refused(words::NOT_STORED.into()) });
    assert_eq!(acks[1], Ack { id: *q.id(), outcome: Outcome::Stored }, "the other is not held by it");
    stop.send(()).unwrap();
    h.await.unwrap();
    let snap = w.writer.snapshot();
    assert_eq!((snap.poisoned, snap.refused, snap.stored), (1, 1, 1));
    assert_eq!(snap.retried, 3);
}

#[tokio::test]
async fn a_stop_finishes_the_job_in_hand_and_takes_no_more() {
    let mut s = settings();
    s.limit = LimitSettings::fixed(1);
    let mut w = world(s).await;
    w.store.slow_ms.store(300, Ordering::SeqCst);
    let sent: Vec<Event> = (0..4).map(|_| note(9)).collect();
    for e in &sent {
        w.bus.submit(e, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.send(()).unwrap();
    timeout(COME, h).await.unwrap().unwrap();
    assert_eq!(next(&mut w.acks).await, Ack { id: *sent[0].id(), outcome: Outcome::Stored });
    assert_eq!(next(&mut w.live).await.id(), sent[0].id());
    quiet(&mut w.acks).await;
    assert_eq!(w.bus.pending(sent[0].routing_key().part(PARTS)), (3, 0), "the rest wait in the queue");
}

#[tokio::test]
async fn a_stop_while_the_store_is_down_gives_the_job_back() {
    let mut w = world(settings()).await;
    w.store.down.store(true, Ordering::SeqCst);
    let e = note(10);
    w.bus.submit(&e, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.send(()).unwrap();
    timeout(COME, h).await.unwrap().unwrap();
    quiet(&mut w.acks).await;
    assert_eq!(w.bus.pending(e.routing_key().part(PARTS)), (1, 0));
    assert_eq!(w.writer.snapshot().given_back, 1);
}

#[tokio::test]
async fn expired_refused_older_answered_and_not_live() {
    let mut w = world(settings()).await;
    let gone = ev(1, 11, now() - 10, &[("expiration", &(now() - 1).to_string())]);
    let profile = ev(0, 11, now(), &[]);
    let old_profile = ev(0, 11, now() - 100, &[]);
    for e in [&gone, &profile, &old_profile] {
        w.bus.submit(e, &w.me).await.unwrap();
    }
    let (stop, h) = start(&w);
    assert_eq!(next(&mut w.acks).await, Ack { id: *gone.id(), outcome: Outcome::Refused(words::EXPIRED.into()) });
    assert_eq!(next(&mut w.acks).await, Ack { id: *profile.id(), outcome: Outcome::Stored });
    assert_eq!(next(&mut w.acks).await, Ack { id: *old_profile.id(), outcome: Outcome::Older });
    assert_eq!(next(&mut w.live).await.id(), profile.id());
    quiet(&mut w.live).await;
    assert!(!w.store.has(&gone));
    stop.send(()).unwrap();
    h.await.unwrap();
}

#[tokio::test]
async fn a_deletion_deletes_then_is_stored() {
    let mut w = world(settings()).await;
    let target = note(12);
    let del = ev(5, 12, now(), &[("e", &target.id().to_hex())]);
    w.bus.submit(&target, &w.me).await.unwrap();
    w.bus.submit(&del, &w.me).await.unwrap();
    let (stop, h) = start(&w);
    next(&mut w.acks).await;
    assert_eq!(next(&mut w.acks).await, Ack { id: *del.id(), outcome: Outcome::Stored });
    stop.send(()).unwrap();
    h.await.unwrap();
    let log = w.store.log();
    let d = log.iter().position(|l| *l == format!("delete {}", del.id())).unwrap();
    let p = log.iter().position(|l| *l == format!("put {}", del.id())).unwrap();
    assert!(d < p, "{log:?}");
    assert!(!w.store.has(&target) && w.store.has(&del));
    // The queue was told: the target comes back no more.
    assert_eq!(w.bus.submit(&target, &w.me).await.unwrap(), Submit::Deleted);
    let stranger = ev(5, 99, now(), &[("e", &del.id().to_hex())]);
    assert!(w.store.deletes(&stranger).await.unwrap().is_empty());
}

#[tokio::test]
async fn concurrency_is_bounded_across_parts() {
    let mut s = settings();
    s.limit = LimitSettings::fixed(2);
    let mut w = world(s).await;
    w.store.slow_ms.store(30, Ordering::SeqCst);
    let mut n = 0;
    for author in 0..40 {
        let e = note(author);
        w.bus.submit(&e, &w.me).await.unwrap();
        n += 1;
    }
    let (stop, h) = start(&w);
    for _ in 0..n {
        next(&mut w.acks).await;
    }
    stop.send(()).unwrap();
    h.await.unwrap();
    assert_eq!(w.store.most_in_flight.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_keep_of_an_event() {
    let s = settings();
    let t = now();
    let plain = ev(1, 1, t, &[]);
    assert_eq!(keep(&plain, t, &s), Ok(Keep { secs: None }));
    let wrap = ev(1059, 1, t - 86_400, &[("p", &hex64(2))]);
    assert_eq!(keep(&wrap, t, &s), Ok(Keep { secs: Some(91 * 86_400) }), "the term counts from created_at and the allowance of NIP-59");
    let group = ev(9, 1, t - 86_400, &[("h", "g")]);
    assert_eq!(keep(&group, t, &s), Ok(Keep { secs: Some(89 * 86_400) }), "a kind not dated back: from created_at alone");
    let soon = ev(1059, 1, t, &[("p", &hex64(2)), ("expiration", &(t + 60).to_string())]);
    assert_eq!(keep(&soon, t, &s), Ok(Keep { secs: Some(60) }), "the shorter");
    let later = ev(1, 1, t, &[("expiration", &(t + 60).to_string())]);
    assert_eq!(keep(&later, t, &s), Ok(Keep { secs: Some(60) }));
    let ancient = ev(9, 1, t - 100 * 86_400, &[("h", "g")]);
    assert_eq!(keep(&ancient, t, &s), Ok(Keep { secs: Some(1) }), "past its term in the queue: kept a second");
    let expired = ev(1, 1, t - 10, &[("expiration", &t.to_string())]);
    assert_eq!(keep(&expired, t, &s), Err(words::EXPIRED));
    let mut forever = s.clone();
    forever.term.keep = Duration::ZERO;
    assert_eq!(keep(&wrap, t, &forever), Ok(Keep { secs: None }));
    // A week, as the servers keep: a wrap its author dated two days back
    // lives seven days from now, not five; an event of a group as before.
    let mut week = s.clone();
    week.term.keep = Duration::from_secs(7 * 86_400);
    let backdated = ev(1059, 1, t - 2 * 86_400, &[("p", &hex64(2))]);
    assert_eq!(keep(&backdated, t, &week), Ok(Keep { secs: Some(7 * 86_400) }), "seven days of real time");
    let fresh = ev(1059, 1, t, &[("p", &hex64(2))]);
    assert_eq!(keep(&fresh, t, &week), Ok(Keep { secs: Some(9 * 86_400) }), "not dated back: the allowance on top");
    let ahead = ev(1059, 1, t + 30 * 86_400, &[("p", &hex64(2))]);
    assert_eq!(keep(&ahead, t, &week), Ok(Keep { secs: Some(9 * 86_400) }), "a clock ahead stretches nothing");
    let of_group = ev(9, 1, t - 2 * 86_400, &[("h", "g")]);
    assert_eq!(keep(&of_group, t, &week), Ok(Keep { secs: Some(5 * 86_400) }), "kind 9: from created_at, unchanged");
    let _ = LiveKey::Author(*plain.pubkey());
}

#[tokio::test]
async fn run_from_the_config() {
    let c = vrelay_config::Config::load_from([
        ("VRELAY_ENV_FILE", "/nonexistent"),
        ("VRELAY_GATE_REQUIRE_KEY", "no"),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
        ("VRELAY_BUS_PARTITIONS", "4"),
        ("VRELAY_WRITE_CONCURRENCY", "4"),
    ])
    .unwrap();
    let s = Settings::from_config(&c);
    assert_eq!((s.parts.len(), s.limit.ceiling, s.limit.floor, s.max_attempts), (4, 4, 4, 5));
    let bus = Arc::new(MemoryBus::with(4, WINDOW, 5, 64));
    let store = Arc::new(FakeStore::default());
    let me = RelayName("r".into());
    let mut acks = bus.acks(&me).await.unwrap();
    // The writer of the config checks the id and the signature: a signed
    // event is stored, one of no key refused.
    let unsigned = note(13);
    bus.submit(&unsigned, &me).await.unwrap();
    let e = {
        use nostr::prelude::FinalizeEvent;
        let k = nostr::prelude::Keys::generate();
        Event::parse(&nostr::prelude::EventBuilder::new(nostr::prelude::Kind::from(1), "x").finalize(&k).unwrap().as_json()).unwrap()
    };
    bus.submit(&e, &me).await.unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let h = tokio::spawn({
        let (bus, store) = (bus.clone(), store.clone());
        async move {
            vrelay_writer::run(&c, store, bus, async move {
                let _ = rx.await;
            })
            .await
            .unwrap()
        }
    });
    let mut got = [next(&mut acks).await, next(&mut acks).await];
    got.sort_by_key(|a| a.id != *e.id());
    assert_eq!((got[0].id, &got[0].outcome), (*e.id(), &Outcome::Stored));
    assert_eq!((got[1].id, &got[1].outcome), (*unsigned.id(), &Outcome::Refused(words::FORGED.into())));
    tx.send(()).unwrap();
    let snap = h.await.unwrap();
    assert_eq!((snap.stored, snap.forged), (1, 1));
}

/// A store that answers in `took` while it is up, and while it stalls (a
/// long pause of Cassandra's collector, a stalled disk) answers no call:
/// each fails at its request timeout. What it was asked at once is counted.
struct Stalling {
    inner: FakeStore,
    stalled: AtomicBool,
    took: Duration,
    timeout: Duration,
    in_flight: AtomicUsize,
    /// The most calls at once, in the last phase: reset by the test.
    most: AtomicUsize,
    /// Calls that timed out.
    timed_out: AtomicUsize,
}

impl Stalling {
    fn new(took: Duration, timeout: Duration) -> Stalling {
        Stalling {
            inner: FakeStore::default(),
            stalled: AtomicBool::new(false),
            took,
            timeout,
            in_flight: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            timed_out: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Store for Stalling {
    async fn put(&self, e: &Event, keep: Keep) -> Result<Put, StoreError> {
        self.inner.put(e, keep).await
    }

    async fn put_queued(&self, e: &Event, keep: Keep, q: Queued) -> Result<Put, StoreError> {
        let n = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(n, Ordering::SeqCst);
        let stalled = self.stalled.load(Ordering::SeqCst);
        tokio::time::sleep(if stalled { self.timeout } else { self.took }).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if stalled {
            self.timed_out.fetch_add(1, Ordering::SeqCst);
            return Err(StoreError::Unavailable("request timeout".into()));
        }
        self.inner.put_queued(e, keep, q).await
    }

    async fn deletes(&self, by: &Event) -> Result<Vec<Doomed>, StoreError> {
        self.inner.deletes(by).await
    }

    async fn delete(&self, by: &Event) -> Result<u32, StoreError> {
        self.inner.delete(by).await
    }

    async fn query(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<Event>, StoreError> {
        self.inner.query(f, cap, now).await
    }

    async fn items(&self, f: &Filter, cap: usize, now: u64) -> Result<Vec<(u64, EventId)>, StoreError> {
        self.inner.items(f, cap, now).await
    }

    async fn ready(&self) -> Result<(), StoreError> {
        if self.stalled.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("request timeout".into()));
        }
        Ok(())
    }
}

/// What one run through a stall gave.
#[derive(Debug)]
struct ThroughStall {
    /// Events stored a second before the stall, and after it.
    before: f64,
    after: f64,
    /// The most puts at once in the second half of the stall.
    most_late_in_stall: usize,
    timed_out: usize,
    lowest: usize,
    limit_at_end: usize,
    reason_in_stall: &'static str,
}

/// Puts flowing through a store that stalls for `stall` and recovers,
/// with the limit of `limit`; every event stored once.
async fn through_a_stall(limit: LimitSettings, stall: Duration) -> ThroughStall {
    let bus = Arc::new(MemoryBus::with(PARTS, WINDOW, 5, 1 << 16));
    let store = Arc::new(Stalling::new(Duration::from_millis(10), Duration::from_millis(150)));
    let mut s = settings();
    s.limit = limit;
    let writer = Arc::new(Writer::new(s, store.clone(), bus.clone()));
    let me = RelayName("serve_1".into());
    let mut acks = bus.acks(&me).await.unwrap();
    let total = 30_000usize;
    let sent: Vec<Event> = (0..total as u64).map(|i| note(1000 + i % 64)).collect();
    for e in &sent {
        bus.submit(e, &me).await.unwrap();
    }
    let (stop, rx) = oneshot::channel::<()>();
    let h = tokio::spawn({
        let writer = writer.clone();
        async move {
            writer
                .run(async move {
                    let _ = rx.await;
                })
                .await
                .unwrap()
        }
    });
    let mut answered = HashSet::new();
    let second = Duration::from_secs(1);
    // Warm, then a second at the ceiling.
    count_for(second / 2, &mut acks, &mut answered).await;
    let before = count_for(second, &mut acks, &mut answered).await as f64;
    store.stalled.store(true, Ordering::SeqCst);
    count_for(stall / 2, &mut acks, &mut answered).await;
    let reason_in_stall = writer.snapshot().limit_reason;
    store.most.store(store.in_flight.load(Ordering::SeqCst), Ordering::SeqCst);
    count_for(stall / 2, &mut acks, &mut answered).await;
    let most_late_in_stall = store.most.load(Ordering::SeqCst);
    store.stalled.store(false, Ordering::SeqCst);
    // The climb back, then a second as before.
    count_for(second, &mut acks, &mut answered).await;
    let after = count_for(second, &mut acks, &mut answered).await as f64;
    let rest = total - answered.len();
    let mut tail = 0;
    while tail < rest {
        let a = next(&mut acks).await;
        assert!(answered.insert(a.id));
        tail += 1;
    }
    stop.send(()).unwrap();
    let _ = h.await;
    let snap = writer.snapshot();
    assert_eq!(answered.len(), total, "nothing lost");
    assert!(sent.iter().all(|e| store.inner.has(e)), "every event stored");
    assert_eq!((snap.stored, snap.poisoned), (total as u64, 0));
    ThroughStall {
        before,
        after,
        most_late_in_stall,
        timed_out: store.timed_out.load(Ordering::SeqCst),
        lowest: snap.limit_lowest,
        limit_at_end: snap.limit,
        reason_in_stall,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_writer_gives_a_stalled_store_room_and_climbs_back() {
    let adaptive = LimitSettings { floor: 4, ceiling: 64, step: 4, latency: Duration::from_millis(100), per_round: 1, keep_percent: 50, late_callers: 1 };
    let stall = Duration::from_millis(1600);
    let fixed = through_a_stall(LimitSettings::fixed(64), stall).await;
    let felt = through_a_stall(adaptive, stall).await;
    eprintln!("fixed: {fixed:?}\nadaptive: {felt:?}");
    // The fixed limit hammers the stall with every place.
    assert_eq!(fixed.most_late_in_stall, 64, "{fixed:?}");
    // The limit falls to the floor and the stall is asked no more than that.
    assert_eq!((felt.lowest, felt.reason_in_stall), (4, "not answered"), "{felt:?}");
    assert!(felt.most_late_in_stall <= 4, "{felt:?}");
    assert!(felt.timed_out * 3 < fixed.timed_out, "fewer requests to the stall: {} against {}", felt.timed_out, fixed.timed_out);
    // Back at the ceiling by itself, and as fast as before.
    assert_eq!(felt.limit_at_end, 64, "{felt:?}");
    assert!(felt.after >= felt.before * 0.8, "{felt:?}");
}

/// The answers that come within `d`, each `Stored` and once.
async fn count_for(d: Duration, acks: &mut mpsc::Receiver<Ack>, answered: &mut HashSet<EventId>) -> usize {
    let until = tokio::time::Instant::now() + d;
    let mut n = 0usize;
    while let Ok(Some(a)) = tokio::time::timeout_at(until, acks.recv()).await {
        assert_eq!(a.outcome, Outcome::Stored);
        assert!(answered.insert(a.id), "each answered once");
        n += 1;
    }
    n
}

/// Two regions on two buses in memory joined, each its writer and its
/// store.
async fn two_regions() -> (World, World) {
    let (eu, us) = (world(settings()).await, world(settings()).await);
    MemoryBus::join(&eu.bus, "eu", &us.bus, "us");
    (eu, us)
}

/// Waits until `f` holds, or fails (a source of NATS made before its
/// origin attaches within 20 s).
async fn until(what: &str, f: impl Fn() -> bool) {
    let end = tokio::time::Instant::now() + COME * 3;
    while !f() {
        assert!(tokio::time::Instant::now() < end, "in time: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_deletion_taken_in_one_region_deletes_its_target_in_the_other() {
    let (mut eu, mut us) = two_regions().await;
    let target = note(31);
    // Stored in both datacenters (Cassandra copies it).
    eu.store.hold(&target);
    us.store.hold(&target);
    let del = ev(5, 31, now(), &[("e", &target.id().to_string())]);
    let (stop_eu, h_eu) = start(&eu);
    let (stop_us, h_us) = start(&us);
    eu.bus.submit(&del, &eu.me).await.unwrap();
    assert_eq!(next(&mut eu.acks).await, Ack { id: *del.id(), outcome: Outcome::Stored });
    assert_eq!(next(&mut eu.live).await.id(), del.id(), "published live where it was taken");
    until("deleted in the other region", || !us.store.has(&target)).await;
    until("the kind 5 stored there too", || us.store.has(&del)).await;
    assert!(!eu.store.has(&target));
    quiet(&mut us.live).await;
    quiet(&mut us.acks).await;
    for (name, w) in [("eu", &eu), ("us", &us)] {
        assert_eq!(w.bus.submit(&target, &w.me).await.unwrap(), Submit::Deleted, "{name} refuses a resend");
    }
    stop_eu.send(()).unwrap();
    stop_us.send(()).unwrap();
    h_eu.await.unwrap();
    h_us.await.unwrap();
    let snap = us.writer.snapshot();
    assert_eq!((snap.remote_deletions, snap.stored, snap.refused), (1, 1, 0), "{snap:?}");
    assert_eq!(eu.writer.snapshot().remote_gone, 1, "the other region's word on the same id, harmless");
    assert_eq!((eu.bus.remote_pending(), us.bus.remote_pending()), (0, 0));
}

#[tokio::test]
async fn a_target_taken_only_in_the_other_region_is_refused_in_both() {
    let (eu, us) = two_regions().await;
    // Taken in us, its copy not in eu's datacenter yet.
    let target = note(32);
    us.store.hold(&target);
    let del = ev(5, 32, now(), &[("e", &target.id().to_string())]);
    let (stop_eu, h_eu) = start(&eu);
    let (stop_us, h_us) = start(&us);
    eu.bus.submit(&del, &eu.me).await.unwrap();
    until("deleted where it was", || !us.store.has(&target)).await;
    until("eu told the id us found", || eu.writer.snapshot().remote_gone == 1).await;
    for (name, w) in [("eu", &eu), ("us", &us)] {
        assert_eq!(w.bus.submit(&target, &w.me).await.unwrap(), Submit::Deleted, "{name} refuses a resend");
    }
    stop_eu.send(()).unwrap();
    stop_us.send(()).unwrap();
    h_eu.await.unwrap();
    h_us.await.unwrap();
    // The kind 5 went once each way: us told only the id, not the kind 5 again.
    assert_eq!((eu.writer.snapshot().remote_deletions, us.writer.snapshot().remote_deletions), (0, 1));
}

#[tokio::test]
async fn a_remote_deletion_waits_for_the_target_queued_here_before_it_came() {
    let (eu, mut us) = two_regions().await;
    let target = note(33);
    eu.store.hold(&target);
    // A copy of the target sent to us, slow to store there, queued before
    // the deletion of eu comes.
    us.store.slow_ids.lock().unwrap().insert(*target.id(), 300);
    us.bus.submit(&target, &us.me).await.unwrap();
    let del = ev(5, 33, now(), &[("e", &target.id().to_string())]);
    let (stop_eu, h_eu) = start(&eu);
    let (stop_us, h_us) = start(&us);
    eu.bus.submit(&del, &eu.me).await.unwrap();
    assert_eq!(next(&mut us.acks).await, Ack { id: *target.id(), outcome: Outcome::Stored });
    until("deleted after its store", || us.writer.snapshot().remote_deletions == 1 && !us.store.has(&target)).await;
    assert_eq!(us.bus.submit(&target, &us.me).await.unwrap(), Submit::Deleted);
    stop_eu.send(()).unwrap();
    stop_us.send(()).unwrap();
    h_eu.await.unwrap();
    h_us.await.unwrap();
}

/// The two NATS regions of vrelay-bus `tests/regions.rs`
/// (`VRELAY_TEST_REGIONS=eu=<host:port>,us=<host:port>`,
/// `VRELAY_TEST_REGIONS_PASSWORD`), the users of NATS of a cluster.
fn nats_regions() -> Option<(String, String, String)> {
    let spec = std::env::var("VRELAY_TEST_REGIONS").ok().filter(|v| !v.is_empty())?;
    let pw = std::env::var("VRELAY_TEST_REGIONS_PASSWORD").expect("VRELAY_TEST_REGIONS_PASSWORD");
    let addr = |r: &str| spec.split(',').find_map(|i| i.strip_prefix(&format!("{r}="))).map(str::to_string).expect("eu=…,us=…");
    Some((addr("eu"), addr("us"), pw))
}

/// The bus of region `r` (the other `peer`) as `user`, its names those of
/// a cluster.
async fn region_bus(r: &str, peer: &str, addr: &str, user: &str, pw: &str) -> Arc<vrelay_bus::nats::NatsBus> {
    let dir = std::env::temp_dir().join(format!("vrelay-writer-regions-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("password");
    std::fs::write(&file, pw).unwrap();
    let up = r.to_ascii_uppercase();
    let vars: Vec<(String, String)> = vec![
        ("VRELAY_ENV_FILE".into(), "/nonexistent".into()),
        ("VRELAY_GATE_REQUIRE_KEY".into(), "no".into()),
        ("VRELAY_AUTH_RELAY_HOSTS".into(), "relay.test".into()),
        ("VRELAY_BUS_SERVERS".into(), format!("nats://{addr}")),
        ("VRELAY_BUS_USERNAME".into(), user.into()),
        ("VRELAY_BUS_PASSWORD_FILE".into(), file.display().to_string()),
        ("VRELAY_BUS_QUEUE_PREFIX".into(), format!("vrelay.{r}.write")),
        ("VRELAY_BUS_ACK_PREFIX".into(), format!("vrelay.{r}.ack")),
        ("VRELAY_BUS_STREAM".into(), format!("VRELAY_WRITE_{up}")),
        ("VRELAY_BUS_STREAM_MAX_BYTES".into(), (64u64 << 20).to_string()),
        ("VRELAY_BUS_ACK_WAIT_MS".into(), "2000".into()),
        ("VRELAY_PRESENCE_SUBJECT_PREFIX".into(), format!("vrelay.{r}.presence")),
        ("VRELAY_PRESENCE_STREAM".into(), format!("VRELAY_PRESENCE_{up}")),
        ("VRELAY_PRESENCE_STREAM_MAX_BYTES".into(), (1u64 << 20).to_string()),
        ("VRELAY_REGION_NAME".into(), r.into()),
        ("VRELAY_REGION_PEERS".into(), peer.into()),
        ("VRELAY_REGION_OUT_STREAM".into(), format!("VRELAY_OUT_{up}")),
        ("VRELAY_REGION_IN_STREAM".into(), format!("VRELAY_IN_{up}")),
        ("VRELAY_REGION_OUT_PREFIX".into(), format!("vrelay.{r}.out")),
        ("VRELAY_REGION_STREAM_MAX_BYTES".into(), (8u64 << 20).to_string()),
    ];
    let c = vrelay_config::Config::load_from(vars).unwrap();
    let mut s = vrelay_bus::Settings::from_config(&c).of_mode(user);
    // The events of these tests carry no signature.
    s.verify_live = false;
    Arc::new(vrelay_bus::nats::NatsBus::connect(s).await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_nats_a_deletion_in_one_region_deletes_and_refuses_in_the_other() {
    let Some((eu, us, pw)) = nats_regions() else {
        eprintln!("SKIPPED: VRELAY_TEST_REGIONS not set");
        return;
    };
    let (m_eu, m_us) = (region_bus("eu", "us", &eu, "migrate", &pw).await, region_bus("us", "eu", &us, "migrate", &pw).await);
    for m in [&m_eu, &m_us] {
        m.remove().await.unwrap();
        m.setup().await.unwrap();
    }
    let (s_eu, s_us) = (region_bus("eu", "us", &eu, "serve", &pw).await, region_bus("us", "eu", &us, "serve", &pw).await);
    let (w_eu, w_us) = (region_bus("eu", "us", &eu, "write", &pw).await, region_bus("us", "eu", &us, "write", &pw).await);
    let (store_eu, store_us) = (Arc::new(FakeStore::default()), Arc::new(FakeStore::default()));
    let writer_eu = Arc::new(Writer::new(settings(), store_eu.clone(), w_eu));
    let writer_us = Arc::new(Writer::new(settings(), store_us.clone(), w_us));
    let me = RelayName("serve_1".into());
    let mut acks_eu = s_eu.acks(&me).await.unwrap();
    let mut stops = Vec::new();
    for w in [&writer_eu, &writer_us] {
        let (tx, rx) = oneshot::channel::<()>();
        let w = w.clone();
        stops.push((tx, tokio::spawn(async move { w.run(async move { let _ = rx.await; }).await.unwrap() })));
    }

    // Stored in both datacenters; its kind 5 taken in eu.
    let target = note(41);
    store_eu.hold(&target);
    store_us.hold(&target);
    let del = ev(5, 41, now(), &[("e", &target.id().to_string())]);
    assert_eq!(s_eu.submit(&del, &me).await.unwrap(), Submit::Queued);
    assert_eq!(timeout(COME, acks_eu.recv()).await.unwrap().unwrap(), Ack { id: *del.id(), outcome: Outcome::Stored });
    until("deleted in us", || !store_us.has(&target) && store_us.has(&del)).await;
    assert_eq!(s_us.submit(&target, &me).await.unwrap(), Submit::Deleted, "us refuses a resend");

    // Taken in us only (its copy not in eu yet); the kind 5 taken in eu.
    let only_us = note(42);
    store_us.hold(&only_us);
    let del2 = ev(5, 42, now(), &[("e", &only_us.id().to_string())]);
    s_eu.submit(&del2, &me).await.unwrap();
    assert_eq!(timeout(COME, acks_eu.recv()).await.unwrap().unwrap().id, *del2.id());
    until("deleted where it was", || !store_us.has(&only_us)).await;
    until("eu told the ids us found", || writer_eu.snapshot().remote_gone >= 2).await;
    for (name, s) in [("eu", &s_eu), ("us", &s_us)] {
        assert_eq!(s.submit(&only_us, &me).await.unwrap(), Submit::Deleted, "{name} refuses a resend");
    }
    for (tx, h) in stops {
        tx.send(()).unwrap();
        h.await.unwrap();
    }
    let (a, b) = (writer_eu.snapshot(), writer_us.snapshot());
    assert_eq!((a.remote_deletions, b.remote_deletions), (0, 2), "{a:?} {b:?}");
    m_eu.remove().await.unwrap();
    m_us.remove().await.unwrap();
}
