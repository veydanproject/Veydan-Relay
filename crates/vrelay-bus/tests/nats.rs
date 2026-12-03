// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What only NATS has: a writer that dies, a job held long, a full queue,
//! a lost connection. Behind `VRELAY_TEST_NATS=<host:port>`.

mod common;

use std::time::Duration;

use common::{event, nats_addr, nats_settings, nats_with};
use tokio::time::timeout;
use vrelay_bus::nats::NatsBus;
use vrelay_bus::{words, Bus, BusError, Outcome, RelayName};
use vrelay_proto::{LiveKey, PubKey};

const COME: Duration = Duration::from_secs(15);

macro_rules! nats_or_skip {
    () => {
        match nats_addr() {
            Some(a) => a,
            None => {
                eprintln!("SKIPPED: VRELAY_TEST_NATS not set");
                return;
            }
        }
    };
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dead_writer_job_comes_again_after_the_ack_wait() {
    let addr = nats_or_skip!();
    let s = nats_settings(&addr, 2, 5, 64);
    let bus = nats_with(s.clone()).await;
    let me = RelayName("serve_1".into());
    let e = event(1, 3, &[], "x");
    bus.submit(&e, &me).await.unwrap();
    let part = e.routing_key().part(2);

    // A writer of its own connection takes the job and dies: no -NAK, no
    // progress, the connection gone.
    let dying = NatsBus::connect(s.clone()).await.unwrap();
    let mut jobs = dying.jobs(part).await.unwrap();
    let job = timeout(COME, jobs.recv()).await.unwrap().unwrap();
    let t = std::time::Instant::now();
    dying.client().drain().await.unwrap();
    std::mem::forget(job);
    drop(jobs);

    let mut jobs = bus.jobs(part).await.unwrap();
    let again = timeout(COME, jobs.recv()).await.unwrap().unwrap();
    assert_eq!(again.event.id(), e.id());
    assert_eq!(again.info.attempt, 2);
    assert!(t.elapsed() >= s.ack_wait - Duration::from_millis(200), "after the ack wait: {:?}", t.elapsed());
    again.done.done(Outcome::Stored).await.unwrap();
    bus.remove().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_in_hand_is_not_given_to_another_writer() {
    let addr = nats_or_skip!();
    let s = nats_settings(&addr, 1, 5, 64);
    let bus = nats_with(s.clone()).await;
    let me = RelayName("serve_1".into());
    let mut acks = bus.acks(&me).await.unwrap();
    let e = event(1, 3, &[], "held");
    bus.submit(&e, &me).await.unwrap();
    let other = NatsBus::connect(s.clone()).await.unwrap();
    let mut jobs = bus.jobs(0).await.unwrap();
    let mut theirs = other.jobs(0).await.unwrap();
    let job = timeout(COME, jobs.recv()).await.unwrap().unwrap();
    // Three ack waits with the job in hand (the store down, say).
    let held = s.ack_wait * 3;
    assert!(timeout(held, theirs.recv()).await.is_err(), "the other writer gets nothing meanwhile");
    job.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(timeout(COME, acks.recv()).await.unwrap().unwrap().outcome, Outcome::Stored);
    assert!(timeout(s.ack_wait, theirs.recv()).await.is_err(), "and nothing after: it was one job");
    bus.remove().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_queue_refuses_and_keeps_what_it_has() {
    let addr = nats_or_skip!();
    let mut s = nats_settings(&addr, 1, 5, 64);
    s.max_bytes = 64 * 1024;
    let bus = nats_with(s.clone()).await;
    let me = RelayName("serve_1".into());
    let body = "x".repeat(1500);
    let mut taken = Vec::new();
    let refused = loop {
        let e = event(1, 3, &[], &body);
        match bus.submit(&e, &me).await {
            Ok(_) => taken.push(*e.id()),
            Err(err) => break err,
        }
        assert!(taken.len() < 1000, "the queue never filled");
    };
    match refused {
        BusError::Other(text) => assert_eq!(text, words::QUEUE_FULL),
        other => panic!("{other:?}"),
    }
    assert!(taken.len() > 10);
    // Nothing it took is lost: the first is still the first job.
    let mut jobs = bus.jobs(0).await.unwrap();
    let job = timeout(COME, jobs.recv()).await.unwrap().unwrap();
    assert_eq!(job.event.id(), &taken[0]);
    job.done.done(Outcome::Stored).await.unwrap();
    // And room is made by the work done, once the server has the ack.
    let e = event(1, 3, &[], &body);
    let mut tries = 0;
    while bus.submit(&e, &me).await.is_err() {
        tries += 1;
        assert!(tries < 50, "no room after a job was done");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bus.remove().await.unwrap();
}

/// Restarts the container of the tests: `VRELAY_TEST_NATS_RESTART=<name>`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "restarts the NATS container named by VRELAY_TEST_NATS_RESTART"]
async fn a_reconnect_is_told_and_the_bus_goes_on() {
    let addr = nats_or_skip!();
    let Ok(container) = std::env::var("VRELAY_TEST_NATS_RESTART") else {
        eprintln!("SKIPPED: VRELAY_TEST_NATS_RESTART not set");
        return;
    };
    let s = nats_settings(&addr, 1, 5, 64);
    let bus = nats_with(s).await;
    let mut gaps = bus.gaps();
    let mut live = bus.live().await.unwrap();
    let k = PubKey::from_hex(&common::hex64(77)).unwrap();
    bus.listen(&[LiveKey::Author(k)]).await.unwrap();
    let status = std::process::Command::new("docker").args(["restart", &container]).status().unwrap();
    assert!(status.success());
    timeout(Duration::from_secs(30), gaps.wait_for(|g| g.reconnects >= 1)).await.expect("told").unwrap();
    // Subscriptions are made again by the client; the queue is still there.
    bus.ready().await.unwrap();
    let heard = event(1, 77, &[], "live after the restart");
    bus.publish_live(&heard).await.unwrap();
    assert_eq!(timeout(COME, live.recv()).await.unwrap().unwrap().id(), heard.id());
    let me = RelayName("serve_1".into());
    let e = event(1, 3, &[], "after the restart");
    bus.submit(&e, &me).await.unwrap();
    let mut jobs = bus.jobs(0).await.unwrap();
    let job = timeout(COME, jobs.recv()).await.unwrap().unwrap();
    assert_eq!(job.event.id(), e.id());
    job.done.done(Outcome::Stored).await.unwrap();
    bus.remove().await.unwrap();
}

#[tokio::test]
async fn subjects_that_overlap_are_refused_before_connecting() {
    let mut s = common::defaults();
    s.ack_prefix = format!("{}.acks", s.live_prefix);
    match NatsBus::connect(s).await {
        Err(BusError::Other(text)) => assert!(text.contains("overlap"), "{text}"),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("connected"),
    }
}

/// A NATS that asks a name and a password (the compose stack's):
/// `VRELAY_TEST_NATS_AUTH=<host:port> <user> <password>`. The queue and the
/// live connection of its own both sign in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_and_a_password() {
    let Ok(given) = std::env::var("VRELAY_TEST_NATS_AUTH") else {
        eprintln!("SKIPPED: VRELAY_TEST_NATS_AUTH not set");
        return;
    };
    let mut words = given.split_whitespace();
    let (Some(addr), Some(user), Some(pass)) = (words.next(), words.next(), words.next()) else { panic!("<host:port> <user> <password>") };
    let file = std::env::temp_dir().join(format!("vrelay-nats-pass-{}", std::process::id()));
    std::fs::write(&file, pass).unwrap();
    let c = vrelay_config::Config::load_from([
        ("VRELAY_ENV_FILE", "/nonexistent"),
        ("VRELAY_GATE_REQUIRE_KEY", "no"),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
        ("VRELAY_BUS_USERNAME", user),
        ("VRELAY_BUS_PASSWORD_FILE", file.to_str().unwrap()),
    ])
    .unwrap();
    let _ = std::fs::remove_file(&file);
    let mut s = nats_settings(addr, 1, 5, 64);
    s.username = c.bus.username.clone();
    s.password = c.bus.password.clone();
    let bus = nats_with(s.clone()).await;
    let mut live = bus.live().await.unwrap();
    let k = PubKey::from_hex(&common::hex64(78)).unwrap();
    bus.listen(&[LiveKey::P(k)]).await.unwrap();
    let e = event(1059, 3, &[("p", &common::hex64(78))], "signed in");
    bus.publish_live(&e).await.unwrap();
    assert_eq!(timeout(COME, live.recv()).await.unwrap().unwrap().id(), e.id());
    // A wrong password is refused, not taken for a server that asks TLS.
    s.password = None;
    let without = NatsBus::connect(s).await;
    assert!(without.is_err(), "a client without the password is refused");
    bus.remove().await.unwrap();
}

/// Takes the one job of `part` and finishes it.
async fn drain_one(bus: &NatsBus, part: u32) -> vrelay_proto::EventId {
    let mut jobs = bus.jobs(part).await.unwrap();
    let job = timeout(COME, jobs.recv()).await.unwrap().unwrap();
    let id = *job.event.id();
    job.done.done(Outcome::Stored).await.unwrap();
    id
}

/// Waits until the queue holds nothing of `part` (an ack is a plain publish).
async fn empty(bus: &NatsBus, part: u32) {
    timeout(COME, async {
        while !bus.settled(part, u64::MAX).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the part drains");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_streams_wait_for_an_empty_queue_and_keep_the_deleted_ids() {
    let addr = nats_or_skip!();
    let one = nats_settings(&addr, 4, 5, 64);
    let bus = nats_with(one.clone()).await;
    let me = RelayName("serve_1".into());
    let deleted = event(1, 3, &[], "deleted");
    bus.gone(deleted.id(), Some(Duration::from_secs(3600))).await.unwrap();
    bus.gone(event(1, 3, &[], "deleted for ever").id(), None).await.unwrap();
    let queued = event(1, 3, &[], "queued");
    bus.submit(&queued, &me).await.unwrap();

    let mut three = one.clone();
    three.streams = 3;
    let new = NatsBus::connect(three.clone()).await.unwrap();
    match new.setup().await {
        Err(BusError::Other(text)) => assert!(text.contains("without a writer") && text.contains("1 in"), "{text}"),
        other => panic!("a change with a job queued: {other:?}"),
    }
    // The writers of the settings before drain it; then the change goes.
    let part = queued.routing_key().part(4);
    assert_eq!(&drain_one(&bus, part).await, queued.id());
    empty(&bus, part).await;
    new.setup().await.unwrap();
    new.setup().await.unwrap();
    assert!(bus.ready().await.is_err(), "the stream of one is gone");
    new.ready().await.unwrap();
    // Every part refuses the deleted id: each stream has it.
    let mut author = 3;
    let mut parts = std::collections::HashSet::new();
    while parts.len() < 4 {
        let json = deleted.json().replacen(&common::hex64(3), &common::hex64(author), 1);
        let copy = vrelay_proto::Event::parse(&json).unwrap();
        if parts.insert(copy.routing_key().part(4)) {
            assert_eq!(new.submit(&copy, &me).await.unwrap(), vrelay_bus::Submit::Deleted);
        }
        author += 1;
    }
    let fresh = event(1, 3, &[], "after the change");
    assert_eq!(new.submit(&fresh, &me).await.unwrap(), vrelay_bus::Submit::Queued);
    assert_eq!(&drain_one(&new, fresh.routing_key().part(4)).await, fresh.id());
    // And back to one stream, the deleted ids with it.
    let back = NatsBus::connect(one).await.unwrap();
    back.setup().await.unwrap();
    assert!(new.ready().await.is_err());
    assert_eq!(back.submit(&deleted, &me).await.unwrap(), vrelay_bus::Submit::Deleted);
    back.remove().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_parts_keep_their_jobs_fewer_are_refused_while_queued() {
    let addr = nats_or_skip!();
    let two = nats_settings(&addr, 2, 5, 64);
    let bus = nats_with(two.clone()).await;
    let me = RelayName("serve_1".into());
    let e = event(1, 3, &[], "queued");
    bus.submit(&e, &me).await.unwrap();
    let part = e.routing_key().part(2);
    // More parts: the part stays where it is with its job.
    let mut four = two.clone();
    four.partitions = 4;
    let more = NatsBus::connect(four).await.unwrap();
    more.setup().await.unwrap();
    // Fewer than the part of the job: refused.
    let mut one = two.clone();
    one.partitions = 1;
    let fewer = NatsBus::connect(one.clone()).await.unwrap();
    if part == 1 {
        assert!(fewer.setup().await.is_err(), "a job in a part that would go");
    }
    assert_eq!(&drain_one(&more, part).await, e.id());
    empty(&more, part).await;
    fewer.setup().await.unwrap();
    fewer.ready().await.unwrap();
    fewer.remove().await.unwrap();
}

/// Seen in a load test: the presence stream lives in memory, a NATS
/// restarted lost it, and `serve` did not make it again (the beats unread
/// until `vrelay migrate` by hand). `keep_presence` finds it missing and
/// makes it as `migrate` does; there, it changes nothing; the gone marks of
/// an event kept for ever have a term (`BUS_GONE_KEEP_DAYS`), not `never`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_presence_stream_is_made_again_and_a_gone_mark_has_a_term() {
    let addr = nats_or_skip!();
    let s = nats_settings(&addr, 2, 5, 64);
    let bus = nats_with(s.clone()).await;
    let name = s.presence.as_ref().unwrap().stream.clone();
    let js = async_nats::jetstream::new(bus.client().clone());
    assert!(js.get_stream(&name).await.is_ok(), "made by the setup");
    assert!(!bus.keep_presence().await.unwrap(), "there: nothing made");
    // As a restart of a NATS that kept it in memory.
    js.delete_stream(&name).await.unwrap();
    assert!(js.get_stream(&name).await.is_err());
    assert!(bus.keep_presence().await.unwrap(), "missing: made again");
    let made = js.get_stream(&name).await.unwrap();
    assert_eq!(made.cached_info().config.storage, async_nats::jetstream::stream::StorageType::Memory);
    // A beat kept and found again.
    let beat = event(30315, 7, &[("d", "veydan")], "beat");
    bus.remember(&beat, vrelay_bus::unix_ms() / 1000 + 60).await.unwrap();
    let pk = *beat.pubkey();
    let mut found = Vec::new();
    for _ in 0..50 {
        found = bus.recall(&[pk], &[30315], Some(&["veydan".to_string()])).await.unwrap();
        if !found.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(found.len(), 1, "the stream made again keeps the beats");
    // A mark of an event kept for ever: its Nats-TTL is BUS_GONE_KEEP_DAYS.
    let e = event(1, 8, &[], "kept for ever, then deleted");
    bus.gone(e.id(), None).await.unwrap();
    let stream = js.get_stream(s.stream_name(s.stream_of(0))).await.unwrap();
    let mark = stream.get_last_raw_message_by_subject(&s.gone_subject(0, e.id())).await.unwrap();
    let ttl = mark.headers.get("Nats-TTL").map(|v| v.to_string());
    assert_eq!(ttl, Some(format!("{}s", s.gone_keep.as_secs())), "not never");
    bus.remove().await.unwrap();
    let _ = js.delete_stream(&name).await;
}

/// The live subjects split by who publishes them (a second security
/// review, N6): against a NATS of one of the permission lists of the
/// layouts (`VRELAY_TEST_SPLIT_NATS=<host:port>`, every user's password in
/// `VRELAY_TEST_SPLIT_PASSWORD`, the region's token of the subjects in
/// `VRELAY_TEST_SPLIT_REGION`, empty for one region): an ephemeral event of
/// serve and a stored event of write reach serve's live side, and serve
/// that says "stored" is refused by NATS (one `Publish Violation` in its
/// log, the only one of the run).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_live_subjects_are_split_by_who_publishes() {
    let Some(addr) = std::env::var("VRELAY_TEST_SPLIT_NATS").ok().filter(|a| !a.is_empty()) else {
        eprintln!("SKIPPED: VRELAY_TEST_SPLIT_NATS not set");
        return;
    };
    let password = std::env::var("VRELAY_TEST_SPLIT_PASSWORD").unwrap();
    let region = std::env::var("VRELAY_TEST_SPLIT_REGION").unwrap_or_default();
    let dir = std::env::temp_dir().join(format!("vrelay-split-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("pw"), &password).unwrap();
    let r = if region.is_empty() { String::new() } else { format!("{region}.") };
    let up = if region.is_empty() { String::new() } else { format!("_{}", region.to_uppercase()) };
    let bus_of = |user: &str| {
        let vars = vec![
            ("VRELAY_ENV_FILE".to_string(), "/nonexistent".to_string()),
            ("VRELAY_GATE_REQUIRE_KEY".into(), "no".into()),
            ("VRELAY_AUTH_RELAY_HOSTS".into(), "relay.test".into()),
            ("VRELAY_BUS_SERVERS".into(), format!("nats://{addr}")),
            ("VRELAY_BUS_USERNAME".into(), user.into()),
            ("VRELAY_BUS_PASSWORD_FILE".into(), dir.join("pw").display().to_string()),
            ("VRELAY_BUS_QUEUE_PREFIX".into(), format!("vrelay.{r}write")),
            ("VRELAY_BUS_ACK_PREFIX".into(), format!("vrelay.{r}ack")),
            ("VRELAY_BUS_STREAM".into(), format!("VRELAY_WRITE{up}")),
            ("VRELAY_PRESENCE_SUBJECT_PREFIX".into(), format!("vrelay.{r}presence")),
            ("VRELAY_PRESENCE_STREAM".into(), format!("VRELAY_PRESENCE{up}")),
        ];
        let c = vrelay_config::Config::load_from(vars).unwrap();
        vrelay_bus::Settings::from_config(&c).of_mode(user)
    };
    let sign = |kind: u16| {
        use nostr::prelude as n;
        use nostr::prelude::FinalizeEvent;
        let e = n::EventBuilder::new(n::Kind::from(kind), "split").finalize(&n::Keys::generate()).unwrap();
        vrelay_proto::Event::parse(&e.as_json()).unwrap()
    };
    let serve = NatsBus::connect(bus_of("serve")).await.unwrap();
    let mut live = serve.live().await.unwrap();
    serve.listen_all(true).await.unwrap();
    let ephemeral = sign(20_001);
    serve.publish_live(&ephemeral).await.unwrap();
    assert_eq!(timeout(COME, live.recv()).await.unwrap().unwrap().id(), ephemeral.id(), "serve's own, on x");
    let write = NatsBus::connect(bus_of("write")).await.unwrap();
    let stored = sign(1);
    write.publish_live(&stored).await.unwrap();
    assert_eq!(timeout(COME, live.recv()).await.unwrap().unwrap().id(), stored.id(), "write's, on e");
    // serve that says it is stored: refused by NATS, heard by nobody.
    let liar = NatsBus::connect(vrelay_bus::Settings { live_origin: vrelay_bus::subject::STORED, ..bus_of("serve") }).await.unwrap();
    let forged_stored = sign(1);
    liar.publish_live(&forged_stored).await.unwrap();
    liar.client().flush().await.unwrap();
    assert!(timeout(Duration::from_secs(2), live.recv()).await.is_err(), "serve may not publish vrelay.live.e");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A review: at a clean stop of `write` its outbox was a detached task and
/// the jobs given back were told by tasks spawned in a `Drop`, and nothing
/// flushed: the answers and acknowledgements of the last jobs and the
/// given-back jobs were lost with the process, came back after the ack
/// wait and were stored and published again. `finish` sends them and
/// flushes; a writer that drains its connection right after it loses none:
/// the answer is there, the job given back comes at once to the next writer
/// (an ack wait of a minute), and the finished one never again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_writer_sends_its_last_answers_and_gives_back_its_jobs() {
    let addr = nats_or_skip!();
    let mut s = nats_settings(&addr, 1, 5, 64);
    s.ack_wait = Duration::from_secs(60);
    let bus = nats_with(s.clone()).await;
    let me = RelayName("serve_1".into());
    let mut acks = bus.acks(&me).await.unwrap();
    let (done, back) = (event(1, 3, &[], "finished"), event(1, 4, &[], "given back"));
    bus.submit(&done, &me).await.unwrap();
    bus.submit(&back, &me).await.unwrap();
    let writer = NatsBus::connect(s.clone()).await.unwrap();
    let mut jobs = writer.jobs(0).await.unwrap();
    for _ in 0..2 {
        let job = timeout(COME, jobs.recv()).await.unwrap().unwrap();
        if job.event.id() == done.id() {
            job.done.done(Outcome::Stored).await.unwrap();
        } else {
            drop(job);
        }
    }
    drop(jobs);
    writer.finish().await.unwrap();
    writer.client().drain().await.unwrap();
    let ack = timeout(COME, acks.recv()).await.unwrap().unwrap();
    assert_eq!((ack.id, ack.outcome), (*done.id(), Outcome::Stored));
    let mut next = bus.jobs(0).await.unwrap();
    let again = timeout(COME, next.recv()).await.unwrap().unwrap();
    assert_eq!(again.event.id(), back.id(), "the job given back, at once");
    again.done.done(Outcome::Stored).await.unwrap();
    assert!(timeout(Duration::from_secs(2), next.recv()).await.is_err(), "the finished job never again");
    bus.remove().await.unwrap();
}
