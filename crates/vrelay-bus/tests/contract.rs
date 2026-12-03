// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The promises of a bus (the crate's documentation), checked on both: the
//! bus in memory always, NATS when `VRELAY_TEST_NATS=<host:port>` names one
//! (`docker run -d --name vrelay-bus-dev -p 127.0.0.1:14222:4222 nats:2.15.3 -js`).

mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{event, hex64};
use tokio::sync::mpsc;
use tokio::time::timeout;
use vrelay_bus::{words, Ack, Bus, Job, Outcome, RelayName, Submit};
use vrelay_proto::{Event, LiveKey, PubKey};

/// How long a test waits for what must come.
const COME: Duration = Duration::from_secs(10);
/// How long it waits to see that nothing more comes.
const QUIET: Duration = Duration::from_millis(300);

fn relay(name: &str) -> RelayName {
    RelayName(name.into())
}

fn pk(n: u64) -> PubKey {
    PubKey::from_hex(&hex64(n)).unwrap()
}

async fn next<T>(rx: &mut mpsc::Receiver<T>) -> T {
    timeout(COME, rx.recv()).await.expect("in time").expect("open")
}

async fn none<T: std::fmt::Debug>(rx: &mut mpsc::Receiver<T>) {
    if let Ok(Some(x)) = timeout(QUIET, rx.recv()).await {
        panic!("nothing more should come, came {x:?}");
    }
}

/// `Job` has a boxed `done`: shown by its event.
struct J(Job);

impl std::fmt::Debug for J {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "job {:?} attempt {}", self.0.event, self.0.info.attempt)
    }
}

async fn no_job(rx: &mut mpsc::Receiver<Job>) {
    if let Ok(Some(j)) = timeout(QUIET, rx.recv()).await {
        panic!("no job should come, came {:?}", J(j));
    }
}

fn part_of(e: &Event, parts: u32) -> u32 {
    e.routing_key().part(parts)
}

// The cases. Each takes a fresh bus of the parts, window, streams (NATS),
// max_deliver and queue room it names in `contract!` below.

async fn round_trip(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let mut acks = bus.acks(&me).await.unwrap();
    let e = event(1, 7, &[], "hello");
    bus.submit(&e, &me).await.unwrap();
    let mut jobs = bus.jobs(part_of(&e, 4)).await.unwrap();
    let job = next(&mut jobs).await;
    assert_eq!(job.event, e);
    assert_eq!(job.event.json(), e.json(), "the text goes on untouched");
    assert_eq!(job.from, me);
    assert_eq!(job.info.attempt, 1);
    job.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(next(&mut acks).await, Ack { id: *e.id(), outcome: Outcome::Stored });
    none(&mut acks).await;
}

async fn answers_go_to_their_relay(bus: Arc<dyn Bus>) {
    let (a, b) = (relay("a"), relay("b"));
    let (mut acks_a, mut acks_b) = (bus.acks(&a).await.unwrap(), bus.acks(&b).await.unwrap());
    let ea = event(1, 7, &[], "a");
    let eb = event(1, 7, &[], "b");
    bus.submit(&ea, &a).await.unwrap();
    bus.submit(&eb, &b).await.unwrap();
    let mut jobs = bus.jobs(part_of(&ea, 4)).await.unwrap();
    next(&mut jobs).await.done.done(Outcome::Older).await.unwrap();
    next(&mut jobs).await.done.done(Outcome::Refused("blocked: key denied".into())).await.unwrap();
    assert_eq!(next(&mut acks_a).await, Ack { id: *ea.id(), outcome: Outcome::Older });
    assert_eq!(next(&mut acks_b).await, Ack { id: *eb.id(), outcome: Outcome::Refused("blocked: key denied".into()) });
    none(&mut acks_a).await;
    none(&mut acks_b).await;
}

/// Run with a window of 4: at most that many jobs of a part in hand, one
/// more for each done, every job once.
async fn the_window_of_a_part(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let sent: Vec<Event> = (0..30).map(|i| event(1, 9, &[], &format!("m{i}"))).collect();
    for e in &sent {
        bus.submit(e, &me).await.unwrap();
    }
    let mut jobs = bus.jobs(part_of(&sent[0], 4)).await.unwrap();
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(next(&mut jobs).await);
    }
    no_job(&mut jobs).await;
    let mut got: Vec<_> = held.iter().map(|j| *j.event.id()).collect();
    while got.len() < sent.len() {
        // One done, one more given.
        let j = held.remove(0);
        j.done.done(Outcome::Stored).await.unwrap();
        let more = next(&mut jobs).await;
        assert_eq!(more.info.attempt, 1);
        got.push(*more.event.id());
        held.push(more);
        if got.len() < sent.len() {
            assert!(held.len() == 4, "the window stays full while jobs wait");
        }
    }
    for j in held {
        j.done.done(Outcome::Stored).await.unwrap();
    }
    no_job(&mut jobs).await;
    let mut want: Vec<_> = sent.iter().map(|e| *e.id()).collect();
    got.sort();
    want.sort();
    assert_eq!(got, want, "every job once");
}

/// Run with a window of 4: two writers of one part share its window; what
/// one gives back the other takes, and no job is in two hands.
async fn two_writers_share_a_part(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let sent: Vec<Event> = (0..12).map(|i| event(1, 10, &[], &format!("s{i}"))).collect();
    for e in &sent {
        bus.submit(e, &me).await.unwrap();
    }
    let part = part_of(&sent[0], 4);
    let mut a = bus.jobs(part).await.unwrap();
    let mut a_held = Vec::new();
    for _ in 0..4 {
        a_held.push(next(&mut a).await);
    }
    let mut b = bus.jobs(part).await.unwrap();
    no_job(&mut b).await;
    // The first writer goes with its jobs: the second has them again.
    let a_ids: Vec<_> = a_held.iter().map(|j| *j.event.id()).collect();
    drop(a);
    drop(a_held);
    let mut got = Vec::new();
    let mut again = 0;
    while got.len() < sent.len() {
        let j = next(&mut b).await;
        if a_ids.contains(j.event.id()) {
            assert_eq!(j.info.attempt, 2, "given before, given again");
            again += 1;
        }
        got.push(*j.event.id());
        j.done.done(Outcome::Stored).await.unwrap();
    }
    assert_eq!(again, 4);
    no_job(&mut b).await;
    let mut want: Vec<_> = sent.iter().map(|e| *e.id()).collect();
    got.sort();
    want.sort();
    assert_eq!(got, want, "every job once to the second writer");
}

/// Waits until `settled` says `want`.
async fn settled_is(bus: &Arc<dyn Bus>, part: u32, seq: u64, want: bool) {
    timeout(COME, async {
        while bus.settled(part, seq).await.unwrap() != want {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("settled({part}, {seq}) never became {want}"));
}

/// Run with a window of 4: a job is settled when every job of its part
/// queued before it is done, whatever the order of the dones.
async fn settled_when_the_jobs_before_are_done(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let sent: Vec<Event> = (0..3).map(|i| event(1, 17, &[], &format!("q{i}"))).collect();
    for e in &sent {
        bus.submit(e, &me).await.unwrap();
    }
    let part = part_of(&sent[0], 4);
    let mut jobs = bus.jobs(part).await.unwrap();
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(next(&mut jobs).await);
    }
    held.sort_by_key(|j| j.info.seq);
    let ids: Vec<_> = held.iter().map(|j| *j.event.id()).collect();
    assert_eq!(ids, sent.iter().map(|e| *e.id()).collect::<Vec<_>>(), "a later submit, a later place");
    let seqs: Vec<u64> = held.iter().map(|j| j.info.seq).collect();
    assert!(held.iter().all(|j| j.info.part == part));
    assert!(bus.settled(part, seqs[0]).await.unwrap(), "nothing before the first");
    assert!(!bus.settled(part, seqs[2]).await.unwrap());
    let last = held.pop().unwrap();
    let middle = held.pop().unwrap();
    // The middle first: the first still holds the last.
    middle.done.done(Outcome::Stored).await.unwrap();
    settled_is(&bus, part, seqs[1], false).await;
    // The first is held still: nothing after it is settled.
    assert!(!bus.settled(part, seqs[2]).await.unwrap());
    held.pop().unwrap().done.done(Outcome::Stored).await.unwrap();
    settled_is(&bus, part, seqs[2], true).await;
    last.done.done(Outcome::Stored).await.unwrap();
}

/// A job of one part is settled everywhere when every job of every part
/// queued before it is done: of the same stream by its place, of another
/// by its time.
async fn settled_everywhere_waits_for_the_other_parts(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let early = event(1, 31, &[], "early");
    let mut author = 32;
    let del = loop {
        let d = event(5, author, &[], "del");
        if part_of(&d, 4) != part_of(&early, 4) {
            break d;
        }
        author += 1;
    };
    bus.submit(&early, &me).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    bus.submit(&del, &me).await.unwrap();
    let mut je = bus.jobs(part_of(&early, 4)).await.unwrap();
    let mut jd = bus.jobs(part_of(&del, 4)).await.unwrap();
    let held = next(&mut je).await;
    let d = next(&mut jd).await;
    assert!(!bus.settled_everywhere(&d.info).await.unwrap(), "the early one is in hand");
    held.done.done(Outcome::Stored).await.unwrap();
    timeout(COME, async {
        while !bus.settled_everywhere(&d.info).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("settled once the early one is done");
    // One queued after it in another part does not hold it (beyond the
    // skew of the clocks, of another stream).
    let late = event(1, 31, &[], "late");
    bus.submit(&late, &me).await.unwrap();
    let l = next(&mut je).await;
    d.done.done(Outcome::Stored).await.unwrap();
    l.done.done(Outcome::Stored).await.unwrap();
}

async fn settled_everywhere_in_many_streams(bus: Arc<dyn Bus>) {
    settled_everywhere_waits_for_the_other_parts(bus).await;
}

/// A presence beat remembered is recalled by every relay of the bus: the
/// last of each address, of the `d`s asked, until its time.
async fn presence_is_recalled_by_every_relay(bus: Arc<dyn Bus>) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let a = event(30315, 41, &[("d", "veydan")], "online");
    let other_d = event(30315, 41, &[("d", "focus x")], "focus");
    let someone = event(30315, 42, &[("d", "veydan")], "online");
    for e in [&a, &other_d, &someone] {
        bus.remember(e, now + 60).await.unwrap();
    }
    // Kept by the stream a moment after the publish (no word awaited).
    tokio::time::sleep(Duration::from_millis(100)).await;
    let ids = |v: Vec<Event>| {
        let mut v: Vec<_> = v.iter().map(|e| *e.id()).collect();
        v.sort();
        v
    };
    let sorted = |mut v: Vec<vrelay_proto::EventId>| {
        v.sort();
        v
    };
    let recall = |authors: Vec<PubKey>, ds: Option<Vec<String>>| {
        let bus = bus.clone();
        async move { bus.recall(&authors, &[30315], ds.as_deref()).await.unwrap() }
    };
    assert_eq!(ids(recall(vec![pk(41)], None).await), sorted(vec![*a.id(), *other_d.id()]));
    assert_eq!(ids(recall(vec![pk(41)], Some(vec!["veydan".into()])).await), vec![*a.id()]);
    assert_eq!(ids(recall(vec![pk(41), pk(42)], Some(vec!["veydan".into()])).await), sorted(vec![*a.id(), *someone.id()]));
    assert!(recall(vec![pk(43)], None).await.is_empty(), "nothing of a key not heard");
    assert!(bus.recall(&[pk(41)], &[30078], None).await.unwrap().is_empty(), "nor of another kind");
    // The next beat of an address takes the place of the one before.
    let b = event(30315, 41, &[("d", "veydan")], "online again");
    bus.remember(&b, now + 3).await.unwrap();
    timeout(COME, async {
        while ids(recall(vec![pk(41)], Some(vec!["veydan".into()])).await) != vec![*b.id()] {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the newer beat of the address in its place");
    // Past its time it is gone.
    timeout(COME, async {
        while !recall(vec![pk(41)], Some(vec!["veydan".into()])).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("gone past its time");
}

async fn parts_are_apart(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    // Two authors of two parts: a job in hand in one does not hold the other.
    let a = event(1, 1, &[], "a");
    let mut author = 2;
    let b = loop {
        let b = event(1, author, &[], "b");
        if part_of(&b, 4) != part_of(&a, 4) {
            break b;
        }
        author += 1;
    };
    bus.submit(&a, &me).await.unwrap();
    bus.submit(&b, &me).await.unwrap();
    let mut ja = bus.jobs(part_of(&a, 4)).await.unwrap();
    let mut jb = bus.jobs(part_of(&b, 4)).await.unwrap();
    let held = next(&mut ja).await;
    let other = next(&mut jb).await;
    assert_eq!(other.event.id(), b.id());
    other.done.done(Outcome::Stored).await.unwrap();
    held.done.done(Outcome::Stored).await.unwrap();
}

async fn redelivery_after_a_dropped_job(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let a = event(1, 11, &[], "a");
    let b = event(1, 11, &[], "b");
    bus.submit(&a, &me).await.unwrap();
    bus.submit(&b, &me).await.unwrap();
    let mut jobs = bus.jobs(part_of(&a, 4)).await.unwrap();
    let first = next(&mut jobs).await;
    assert_eq!(first.event.id(), a.id());
    drop(first);
    // The dropped job comes again, beside the next (no order among them).
    let mut seen = [next(&mut jobs).await, next(&mut jobs).await];
    seen.sort_by_key(|j| j.event.id() != a.id());
    assert_eq!((seen[0].event.id(), seen[0].info.attempt), (a.id(), 2));
    assert_eq!((seen[1].event.id(), seen[1].info.attempt), (b.id(), 1));
    for j in seen {
        j.done.done(Outcome::Stored).await.unwrap();
    }
    no_job(&mut jobs).await;
}

async fn a_dropped_receiver_gives_its_job_back(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let a = event(1, 12, &[], "a");
    bus.submit(&a, &me).await.unwrap();
    let part = part_of(&a, 4);
    let mut jobs = bus.jobs(part).await.unwrap();
    let job = next(&mut jobs).await;
    drop(jobs);
    drop(job);
    // Another writer of the part.
    let mut jobs = bus.jobs(part).await.unwrap();
    let job = next(&mut jobs).await;
    assert_eq!(job.event.id(), a.id());
    job.done.done(Outcome::Stored).await.unwrap();
}

async fn duplicate_submit(bus: Arc<dyn Bus>) {
    let (a, b) = (relay("a"), relay("b"));
    let (mut acks_a, mut acks_b) = (bus.acks(&a).await.unwrap(), bus.acks(&b).await.unwrap());
    let e = event(1, 13, &[], "twice");
    assert_eq!(bus.submit(&e, &a).await.unwrap(), Submit::Queued);
    assert_eq!(bus.submit(&e, &b).await.unwrap(), Submit::Duplicate, "the second submitter is told at once");
    let mut jobs = bus.jobs(part_of(&e, 4)).await.unwrap();
    let job = next(&mut jobs).await;
    assert_eq!(job.from, a);
    job.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(next(&mut acks_a).await, Ack { id: *e.id(), outcome: Outcome::Stored });
    no_job(&mut jobs).await;
    none(&mut acks_b).await;
}

/// A deleted id is refused at the submit: within the window of its first
/// submit, and one never submitted; other ids pass.
async fn a_deleted_id_is_refused(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let mut acks = bus.acks(&me).await.unwrap();
    let e = event(1, 15, &[], "to delete");
    assert_eq!(bus.submit(&e, &me).await.unwrap(), Submit::Queued);
    let mut jobs = bus.jobs(part_of(&e, 4)).await.unwrap();
    next(&mut jobs).await.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(next(&mut acks).await.outcome, Outcome::Stored);
    bus.gone(e.id(), Some(Duration::from_secs(3600))).await.unwrap();
    bus.gone(e.id(), Some(Duration::from_secs(3600))).await.unwrap();
    assert_eq!(bus.submit(&e, &me).await.unwrap(), Submit::Deleted, "within the window: deleted, not a duplicate");
    let never = event(1, 15, &[], "deleted before it came");
    bus.gone(never.id(), None).await.unwrap();
    assert_eq!(bus.submit(&never, &me).await.unwrap(), Submit::Deleted);
    let other = event(1, 15, &[], "another");
    assert_eq!(bus.submit(&other, &me).await.unwrap(), Submit::Queued);
    let job = next(&mut jobs).await;
    assert_eq!(job.event.id(), other.id(), "nothing of the deleted ids is a job");
    job.done.done(Outcome::Stored).await.unwrap();
    no_job(&mut jobs).await;
}

/// The time of a job is when the queue took it, in microseconds, later for
/// a later submit.
async fn the_time_of_a_job(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let us = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64;
    let before = us();
    let a = event(1, 16, &[], "a");
    let b = event(1, 16, &[], "b");
    bus.submit(&a, &me).await.unwrap();
    bus.submit(&b, &me).await.unwrap();
    let after = us();
    let mut jobs = bus.jobs(part_of(&a, 4)).await.unwrap();
    let mut both = [next(&mut jobs).await, next(&mut jobs).await];
    both.sort_by_key(|j| j.event.id() != a.id());
    let (ta, tb) = (both[0].info.queued_at_us, both[1].info.queued_at_us);
    for j in both {
        j.done.done(Outcome::Stored).await.unwrap();
    }
    // The clock of NATS is another process's: a second either way.
    let slack = 1_000_000;
    assert!(ta + slack >= before && tb <= after + slack, "{before} {ta} {tb} {after}");
    assert!(tb > ta, "a later submit, a later time: {ta} {tb}");
}

/// Run with max_deliver 2.
async fn poison(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    let mut acks = bus.acks(&me).await.unwrap();
    let p = event(1, 14, &[], "poison");
    let q = event(1, 14, &[], "next");
    bus.submit(&p, &me).await.unwrap();
    bus.submit(&q, &me).await.unwrap();
    let part = part_of(&p, 4);
    let mut jobs = bus.jobs(part).await.unwrap();
    // Every delivery of the poison is dropped; the other is held.
    let mut tries = 0;
    let mut other = None;
    while tries < 2 || other.is_none() {
        let j = next(&mut jobs).await;
        if j.event.id() == p.id() {
            tries += 1;
            assert_eq!(j.info.attempt, tries);
            drop(j);
        } else {
            assert_eq!(j.event.id(), q.id());
            other = Some(j);
        }
    }
    assert_eq!(next(&mut acks).await, Ack { id: *p.id(), outcome: Outcome::Refused(words::POISONED.into()) });
    no_job(&mut jobs).await;
    let j = other.unwrap();
    // The poisoned job is no more before it in its part.
    settled_is(&bus, part, j.info.seq, true).await;
    j.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(next(&mut acks).await, Ack { id: *q.id(), outcome: Outcome::Stored });
}

/// Run with two streams: a deleted id is refused in every part, whatever
/// part its deletion went to.
async fn a_deleted_id_is_refused_in_every_stream(bus: Arc<dyn Bus>) {
    let me = relay("serve_1");
    // Events of one id, of authors of every part: all refused once it is gone.
    let first = event(1, 1, &[], "deleted");
    let mut copies = Vec::new();
    let mut author = 1;
    while copies.len() < 4 {
        let json = first.json().replacen(&hex64(1), &hex64(author), 1);
        let copy = Event::parse(&json).unwrap();
        if !copies.iter().any(|c: &Event| part_of(c, 4) == part_of(&copy, 4)) {
            copies.push(copy);
        }
        author += 1;
    }
    bus.gone(first.id(), Some(Duration::from_secs(3600))).await.unwrap();
    for c in &copies {
        assert_eq!(bus.submit(c, &me).await.unwrap(), Submit::Deleted, "part {}", part_of(c, 4));
    }
    let other = event(1, 1, &[], "not deleted");
    assert_eq!(bus.submit(&other, &me).await.unwrap(), Submit::Queued);
    let mut jobs = bus.jobs(part_of(&other, 4)).await.unwrap();
    next(&mut jobs).await.done.done(Outcome::Stored).await.unwrap();
}

async fn live_only_for_the_keys_listened(bus: Arc<dyn Bus>) {
    let mut live = bus.live().await.unwrap();
    bus.listen(&[LiveKey::P(pk(100))]).await.unwrap();
    let mine = event(1059, 1, &[("p", &hex64(100))], "to me");
    let other = event(1059, 1, &[("p", &hex64(101))], "to another");
    bus.publish_live(&other).await.unwrap();
    bus.publish_live(&mine).await.unwrap();
    assert_eq!(next(&mut live).await.id(), mine.id());
    none(&mut live).await;
}

async fn live_once_per_event(bus: Arc<dyn Bus>) {
    let mut live = bus.live().await.unwrap();
    let e = event(9, 21, &[("h", "group_1"), ("p", &hex64(102)), ("d", "a.b c*>")], "many keys");
    let keys = e.live_keys();
    assert!(keys.len() >= 4);
    bus.listen(&keys).await.unwrap();
    bus.listen(&keys).await.unwrap();
    bus.publish_live(&e).await.unwrap();
    assert_eq!(next(&mut live).await.id(), e.id());
    none(&mut live).await;
    // Each free key on its own reaches it too: the subjects are made safe.
    bus.unlisten(&keys).await.unwrap();
    for key in [LiveKey::H("group_1".into()), LiveKey::Tag(b'd', "a.b c*>".into())] {
        bus.listen(std::slice::from_ref(&key)).await.unwrap();
        let e = event(9, 21, &[("h", "group_1"), ("d", "a.b c*>")], "again");
        bus.publish_live(&e).await.unwrap();
        assert_eq!(next(&mut live).await.id(), e.id(), "{key:?}");
        bus.unlisten(&[key]).await.unwrap();
    }
    none(&mut live).await;
}

async fn unlisten(bus: Arc<dyn Bus>) {
    let mut live = bus.live().await.unwrap();
    let key = LiveKey::Author(pk(30));
    bus.listen(std::slice::from_ref(&key)).await.unwrap();
    let a = event(1, 30, &[], "heard");
    bus.publish_live(&a).await.unwrap();
    assert_eq!(next(&mut live).await.id(), a.id());
    bus.unlisten(&[key]).await.unwrap();
    bus.publish_live(&event(1, 30, &[], "not heard")).await.unwrap();
    none(&mut live).await;
}

async fn many_keys(bus: Arc<dyn Bus>) {
    let mut live = bus.live().await.unwrap();
    let keys: Vec<LiveKey> = (1000..3000).map(|n| LiveKey::P(pk(n))).collect();
    bus.listen(&keys).await.unwrap();
    let mut want = Vec::new();
    for n in (1000..3000).step_by(20) {
        let e = event(1059, 5, &[("p", &hex64(n))], "x");
        want.push(*e.id());
        bus.publish_live(&e).await.unwrap();
        bus.publish_live(&event(1059, 5, &[("p", &hex64(n + 10_000))], "not listened")).await.unwrap();
    }
    let mut got = Vec::new();
    for _ in 0..want.len() {
        got.push(*next(&mut live).await.id());
    }
    got.sort();
    want.sort();
    assert_eq!(got, want);
    none(&mut live).await;
}

/// Run with a queue of 8.
async fn a_slow_receiver(bus: Arc<dyn Bus>) {
    let mut live = bus.live().await.unwrap();
    let mut gaps = bus.gaps();
    let before = gaps.borrow().lost;
    bus.listen(&[LiveKey::Author(pk(40))]).await.unwrap();
    for i in 0..50 {
        bus.publish_live(&event(1, 40, &[], &format!("e{i}"))).await.unwrap();
    }
    timeout(COME, gaps.wait_for(|g| g.lost > before)).await.expect("the loss is told").unwrap();
    // Let the rest arrive, then read what the channel holds: never more
    // than its room.
    tokio::time::sleep(QUIET).await;
    let mut got = 0;
    while let Ok(Some(_)) = timeout(QUIET, live.recv()).await {
        got += 1;
    }
    let lost = gaps.borrow().lost - before;
    assert!(got <= 8, "the channel is bounded: {got}");
    assert_eq!(got + lost, 50, "every event is either handed on or counted lost");
    // After the loss the relay hears again.
    let e = event(1, 40, &[], "after");
    bus.publish_live(&e).await.unwrap();
    assert_eq!(next(&mut live).await.id(), e.id());
}

async fn listen_all(bus: Arc<dyn Bus>) {
    let mut live = bus.live().await.unwrap();
    bus.listen_all(true).await.unwrap();
    let e = event(1, 50, &[("p", &hex64(51)), ("t", "x")], "everything");
    bus.publish_live(&e).await.unwrap();
    assert_eq!(next(&mut live).await.id(), e.id());
    none(&mut live).await;
    bus.listen_all(false).await.unwrap();
    bus.publish_live(&event(1, 50, &[], "no more")).await.unwrap();
    none(&mut live).await;
}

async fn ready(bus: Arc<dyn Bus>) {
    bus.ready().await.unwrap();
    assert!(bus.jobs(4).await.is_err(), "no part 4 of 4");
}

macro_rules! contract {
    ($($name:ident: $parts:expr, $window:expr, $streams:expr, $max_deliver:expr, $queue:expr;)+) => {
        mod memory {
            use super::*;
            $(
                #[tokio::test]
                async fn $name() {
                    super::$name(common::memory($parts, $window, $max_deliver, $queue)).await;
                }
            )+
        }
        mod nats {
            use super::*;
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
                async fn $name() {
                    let Some(bus) = common::nats($parts, $window, $streams, $max_deliver, $queue).await else {
                        eprintln!("SKIPPED: VRELAY_TEST_NATS not set");
                        return;
                    };
                    super::$name(bus.clone()).await;
                    bus.remove().await.unwrap();
                }
            )+
        }
    };
}

contract! {
    round_trip: 4, 64, 1, 5, 64;
    answers_go_to_their_relay: 4, 64, 1, 5, 64;
    the_window_of_a_part: 4, 4, 1, 5, 64;
    two_writers_share_a_part: 4, 4, 1, 5, 64;
    settled_when_the_jobs_before_are_done: 4, 4, 1, 5, 64;
    parts_are_apart: 4, 64, 1, 5, 64;
    presence_is_recalled_by_every_relay: 4, 64, 1, 5, 64;
    settled_everywhere_waits_for_the_other_parts: 4, 64, 1, 5, 64;
    settled_everywhere_in_many_streams: 4, 64, 2, 5, 64;
    redelivery_after_a_dropped_job: 4, 64, 1, 5, 64;
    a_dropped_receiver_gives_its_job_back: 4, 64, 1, 5, 64;
    duplicate_submit: 4, 64, 1, 5, 64;
    a_deleted_id_is_refused: 4, 64, 1, 5, 64;
    a_deleted_id_is_refused_in_every_stream: 4, 64, 2, 5, 64;
    the_time_of_a_job: 4, 64, 1, 5, 64;
    poison: 4, 64, 1, 2, 64;
    poison_in_one_of_many_streams: 4, 64, 3, 2, 64;
    round_trip_in_many_streams: 4, 64, 3, 5, 64;
    live_only_for_the_keys_listened: 4, 64, 1, 5, 64;
    live_once_per_event: 4, 64, 1, 5, 64;
    unlisten: 4, 64, 1, 5, 64;
    many_keys: 4, 64, 1, 5, 4096;
    a_slow_receiver: 4, 64, 1, 5, 8;
    listen_all: 4, 64, 1, 5, 64;
    ready: 4, 64, 1, 5, 64;
}

// The same cases on a queue of three streams (NATS; the bus in memory has one).

async fn poison_in_one_of_many_streams(bus: Arc<dyn Bus>) {
    poison(bus).await;
}

async fn round_trip_in_many_streams(bus: Arc<dyn Bus>) {
    round_trip(bus.clone()).await;
    parts_are_apart(bus).await;
}
