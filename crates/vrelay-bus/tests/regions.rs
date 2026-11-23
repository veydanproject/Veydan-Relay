// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! Two regions (spec/cluster.md 2.2, 2.5, changes 5, 6, 8): in memory, and
//! on two NATS servers of their own domains joined by a leaf link, with the
//! accounts and permissions of `deploy/cluster/nats/` (the inbox lists of
//! change 8: `_INBOX.vrelay.serve.>` for `serve`, `_INBOX.vrelay.write.>`
//! for `write`).
//!
//! The NATS part is behind `VRELAY_TEST_REGIONS=eu=<host:port>,us=<host:port>`
//! and `VRELAY_TEST_REGIONS_PASSWORD` (every user's). It makes and removes
//! the streams of the cluster's names (`VRELAY_WRITE_EU`, …): servers of
//! their own, not shared with anything else.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{event, hex64};
use tokio::time::timeout;
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::nats::NatsBus;
use vrelay_bus::{Bus, Outcome, RelayName, RemoteJob, Settings, Submit};
use vrelay_config::Config;
use vrelay_proto::{Event, PubKey};

const COME: Duration = Duration::from_secs(30);

fn now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
}

fn beat(author: u64) -> Event {
    event(30315, author, &[("d", "veydan")], "online")
}

#[tokio::test]
async fn in_memory_a_region_hears_what_the_other_tells_and_its_beats() {
    let (eu, us) = (MemoryBus::with(2, 8, 5, 64), MemoryBus::with(2, 8, 5, 64));
    assert!(eu.remote_jobs().await.unwrap().is_none(), "one region: no inbox");
    MemoryBus::join(&eu, "eu", &us, "us");
    let del = event(5, 7, &[("e", &hex64(1))], "");
    let id = vrelay_proto::EventId([9; 32]);
    eu.tell_out(Some(&del), &[(id, Some(Duration::from_secs(60)))]).await.unwrap();
    let mut rx = us.remote_jobs().await.unwrap().unwrap();
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(timeout(COME, rx.recv()).await.unwrap().unwrap());
    }
    let mut deletion = None;
    for j in got {
        match j {
            RemoteJob::Gone(g) => {
                assert_eq!((g.id, g.term, g.from.as_str()), (id, Some(Duration::from_secs(60)), "eu"));
                g.done.done(Outcome::Stored).await.unwrap();
            }
            RemoteJob::Deletion(job) => deletion = Some(job),
        }
    }
    let job = deletion.expect("the kind 5");
    assert_eq!(job.event.id(), del.id());
    assert!(job.info.remote);
    // Dropped without done: it comes again.
    drop(job);
    let again = timeout(COME, rx.recv()).await.unwrap().unwrap();
    let RemoteJob::Deletion(job) = again else { panic!("the kind 5 again") };
    assert_eq!(job.info.attempt, 2);
    job.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(us.remote_pending(), 0);
    assert_eq!(eu.remote_pending(), 0, "nothing comes back to the region that told");

    let (a, b) = (beat(11), beat(12));
    eu.remember(&a, now() + 80).await.unwrap();
    us.remember(&b, now() + 80).await.unwrap();
    let authors = [*a.pubkey(), *b.pubkey()];
    let ds = ["veydan".to_string()];
    for bus in [&eu, &us] {
        let mut ids: Vec<_> = bus.recall(&authors, &[30315], Some(&ds)).await.unwrap().iter().map(|e| *e.id()).collect();
        ids.sort();
        let mut want = vec![*a.id(), *b.id()];
        want.sort();
        assert_eq!(ids, want, "the beats of both regions");
    }
}

/// The two servers of the test and the password of their users.
fn regions() -> Option<(String, String, String)> {
    let spec = std::env::var("VRELAY_TEST_REGIONS").ok().filter(|v| !v.is_empty())?;
    let password = std::env::var("VRELAY_TEST_REGIONS_PASSWORD").expect("VRELAY_TEST_REGIONS_PASSWORD with VRELAY_TEST_REGIONS");
    let mut eu = None;
    let mut us = None;
    for item in spec.split(',') {
        match item.split_once('=') {
            Some(("eu", a)) => eu = Some(a.to_string()),
            Some(("us", a)) => us = Some(a.to_string()),
            _ => panic!("VRELAY_TEST_REGIONS: eu=<host:port>,us=<host:port>"),
        }
    }
    Some((eu.expect("eu="), us.expect("us="), password))
}

macro_rules! regions_or_skip {
    () => {
        match regions() {
            Some(r) => r,
            None => {
                eprintln!("SKIPPED: VRELAY_TEST_REGIONS not set");
                return;
            }
        }
    };
}

/// The tests share the names of the cluster: one at a time.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The settings of region `r` as deploy/cluster/compose.yaml and
/// spec/cluster.md 2.2 give them, `peer` the other region (none: one
/// region), as `user` in `mode`.
fn settings(r: &str, peer: Option<&str>, addr: &str, user: &str, password: &str, mode: &str) -> Settings {
    let dir = std::env::temp_dir().join(format!("vrelay-regions-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("password");
    std::fs::write(&file, password).unwrap();
    let up = r.to_ascii_uppercase();
    let mut vars: Vec<(String, String)> = [
        ("VRELAY_ENV_FILE", "/nonexistent".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".into()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".into()),
        ("VRELAY_BUS_SERVERS", format!("nats://{addr}")),
        ("VRELAY_BUS_USERNAME", user.into()),
        ("VRELAY_BUS_PASSWORD_FILE", file.display().to_string()),
        ("VRELAY_BUS_QUEUE_PREFIX", format!("vrelay.{r}.write")),
        ("VRELAY_BUS_ACK_PREFIX", format!("vrelay.{r}.ack")),
        ("VRELAY_BUS_LIVE_PREFIX", "vrelay.live".into()),
        ("VRELAY_BUS_STREAM", format!("VRELAY_WRITE_{up}")),
        ("VRELAY_BUS_STREAM_MAX_BYTES", (64u64 << 20).to_string()),
        ("VRELAY_BUS_ACK_WAIT_MS", "2000".into()),
        ("VRELAY_PRESENCE_SUBJECT_PREFIX", format!("vrelay.{r}.presence")),
        ("VRELAY_PRESENCE_STREAM", format!("VRELAY_PRESENCE_{up}")),
        ("VRELAY_PRESENCE_STREAM_MAX_BYTES", (16u64 << 20).to_string()),
        ("VRELAY_PRESENCE_LOOKUP_MS", "2000".into()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    if let Some(peer) = peer {
        vars.extend([
            ("VRELAY_REGION_NAME".to_string(), r.to_string()),
            ("VRELAY_REGION_PEERS".into(), peer.to_string()),
            ("VRELAY_REGION_OUT_STREAM".into(), format!("VRELAY_OUT_{up}")),
            ("VRELAY_REGION_IN_STREAM".into(), format!("VRELAY_IN_{up}")),
            ("VRELAY_REGION_OUT_PREFIX".into(), format!("vrelay.{r}.out")),
            ("VRELAY_REGION_STREAM_MAX_BYTES".into(), (8u64 << 20).to_string()),
        ]);
    }
    let c = Config::load_from(vars).unwrap_or_else(|p| panic!("the settings of {r}: {p}"));
    // The events of these tests carry no signature.
    Settings { verify_live: false, ..Settings::from_config(&c).of_mode(mode) }
}

/// Every stream of the server, by name.
async fn stream_names(bus: &NatsBus) -> Vec<String> {
    use futures_util::StreamExt;
    let js = async_nats::jetstream::new(bus.client().clone());
    let mut names: Vec<String> = js.stream_names().map(|n| n.unwrap()).collect().await;
    names.sort();
    names
}

/// Both regions made anew by `migrate`, the leaf link up.
async fn fresh(eu: &str, us: &str, pw: &str) -> (Arc<NatsBus>, Arc<NatsBus>) {
    let a = NatsBus::connect(settings("eu", Some("us"), eu, "migrate", pw, "migrate")).await.unwrap();
    let b = NatsBus::connect(settings("us", Some("eu"), us, "migrate", pw, "migrate")).await.unwrap();
    a.remove().await.unwrap();
    b.remove().await.unwrap();
    a.setup().await.unwrap();
    b.setup().await.unwrap();
    a.setup().await.expect("setup twice changes nothing");
    (Arc::new(a), Arc::new(b))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deletion_of_one_region_comes_to_the_other_and_its_ids_are_refused_there() {
    let (eu, us, pw) = regions_or_skip!();
    let _one = ONE_AT_A_TIME.lock().await;
    let (m_eu, m_us) = fresh(&eu, &us, &pw).await;
    let w_eu = NatsBus::connect(settings("eu", Some("us"), &eu, "write", &pw, "write")).await.unwrap();
    let w_us = NatsBus::connect(settings("us", Some("eu"), &us, "write", &pw, "write")).await.unwrap();
    let s_us = NatsBus::connect(settings("us", Some("eu"), &us, "serve", &pw, "serve")).await.unwrap();
    let me = RelayName("serve_us".into());

    let target = event(1, 21, &[], "taken in eu");
    let del = event(5, 21, &[("e", &target.id().to_string())], "");
    let told = std::time::SystemTime::now();
    w_eu.tell_out(Some(&del), &[(*target.id(), Some(Duration::from_secs(600)))]).await.unwrap();
    // Told again (a delivery again of the job): the same messages.
    w_eu.tell_out(Some(&del), &[(*target.id(), Some(Duration::from_secs(600)))]).await.unwrap();

    let mut rx = w_us.remote_jobs().await.unwrap().expect("an inbox");
    let mut gone = None;
    let mut deletion = None;
    while gone.is_none() || deletion.is_none() {
        match timeout(COME, rx.recv()).await.expect("in time").expect("open") {
            RemoteJob::Gone(g) => {
                assert!(gone.is_none(), "one gone notice: the duplicate is dropped");
                gone = Some(g);
            }
            RemoteJob::Deletion(j) => {
                assert!(deletion.is_none(), "one kind 5: the duplicate is dropped");
                deletion = Some(j);
            }
        }
    }
    let (g, job) = (gone.unwrap(), deletion.unwrap());
    assert_eq!((g.id, g.from.as_str()), (*target.id(), "eu"));
    let term = g.term.expect("a term").as_secs();
    assert!((590..=600).contains(&term), "the rest of its life: {term}");
    assert_eq!(job.event.id(), del.id());
    assert!(job.info.remote && job.info.attempt == 1);
    let came_us = Duration::from_micros(job.info.queued_at_us);
    let told_us = told.duration_since(std::time::UNIX_EPOCH).unwrap();
    assert!(came_us + Duration::from_millis(50) >= told_us, "the time it came here, not before it was told");
    assert!(job.info.queued_at_us > 0);
    // The writer of us: the id to its queue, then done.
    w_us.gone(&g.id, g.term).await.unwrap();
    g.done.done(Outcome::Stored).await.unwrap();
    job.done.done(Outcome::Stored).await.unwrap();
    assert_eq!(s_us.submit(&target, &me).await.unwrap(), Submit::Deleted, "a resend to us is refused");
    // Done is done: nothing comes again past the ack wait.
    assert!(timeout(Duration::from_secs(3), rx.recv()).await.is_err());
    drop(rx);

    // The other way too, gone notices only (as a writer of us tells what
    // it found of eu's deletion), and nothing loops back.
    let found = event(1, 22, &[], "taken in us");
    w_us.tell_out(None, &[(*found.id(), None)]).await.unwrap();
    let mut rx = w_eu.remote_jobs().await.unwrap().expect("an inbox");
    let RemoteJob::Gone(g) = timeout(COME, rx.recv()).await.expect("in time").expect("open") else { panic!("a gone notice") };
    assert_eq!((g.id, g.term, g.from.as_str()), (*found.id(), None, "us"));
    g.done.done(Outcome::Stored).await.unwrap();
    assert!(timeout(Duration::from_secs(3), rx.recv()).await.is_err(), "eu's own deletion does not come back to it");
    m_eu.remove().await.unwrap();
    m_us.remove().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_beat_taken_in_one_region_is_recalled_in_the_other() {
    let (eu, us, pw) = regions_or_skip!();
    let _one = ONE_AT_A_TIME.lock().await;
    let (m_eu, m_us) = fresh(&eu, &us, &pw).await;
    let s_eu = NatsBus::connect(settings("eu", Some("us"), &eu, "serve", &pw, "serve")).await.unwrap();
    let s_us = NatsBus::connect(settings("us", Some("eu"), &us, "serve", &pw, "serve")).await.unwrap();
    let (a, b) = (beat(31), beat(32));
    s_eu.remember(&a, now() + 80).await.unwrap();
    s_us.remember(&b, now() + 80).await.unwrap();
    let authors: [PubKey; 2] = [*a.pubkey(), *b.pubkey()];
    let ds = ["veydan".to_string()];
    let mut want = vec![*a.id(), *b.id()];
    want.sort();
    // A source made before its origin existed attaches within 20 s (NATS's
    // retry of a source; spec/cluster.md 2.2).
    for (name, bus) in [("eu", &s_eu), ("us", &s_us)] {
        let end = tokio::time::Instant::now() + COME;
        loop {
            let mut ids: Vec<_> = bus.recall(&authors, &[30315], Some(&ds)).await.unwrap().iter().map(|e| *e.id()).collect();
            ids.sort();
            if ids == want {
                break;
            }
            assert!(tokio::time::Instant::now() < end, "{name} recalls the beats of both regions: {ids:?}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    // Each stream sources the other's own beats only: nothing goes round.
    // Taking the whole stream back sent the two beats round for ever
    // (measured: 4 700 messages a second over the leaf link).
    let last = |bus: &NatsBus, name: &'static str| {
        let js = async_nats::jetstream::new(bus.client().clone());
        async move { js.get_stream(name).await.unwrap().get_info().await.unwrap().state.last_sequence }
    };
    let before = (last(&s_eu, "VRELAY_PRESENCE_EU").await, last(&s_us, "VRELAY_PRESENCE_US").await);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = (last(&s_eu, "VRELAY_PRESENCE_EU").await, last(&s_us, "VRELAY_PRESENCE_US").await);
    assert_eq!(before, after, "no beat comes back to the region that sent it");
    assert_eq!(before, (2, 2), "one of each region in each stream");
    // A lookup that matches more subjects than NATS gives at once (600
    // authors with a beat in each region: 1 200) is asked in parts.
    let mut keys: Vec<PubKey> = Vec::new();
    for author in 1000..1600u64 {
        let here = beat(author);
        s_eu.remember(&here, now() + 80).await.unwrap();
        s_us.remember(&event(30315, author, &[("d", "veydan")], "us"), now() + 80).await.unwrap();
        keys.push(*here.pubkey());
    }
    let end = tokio::time::Instant::now() + COME;
    loop {
        let got = s_us.recall(&keys, &[30315], Some(&ds)).await.expect("in parts, not refused 413 Too Many Results");
        if got.len() == 1200 {
            break;
        }
        assert!(tokio::time::Instant::now() < end, "every beat of both regions: {}", got.len());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    m_eu.remove().await.unwrap();
    m_us.remove().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_serve_user_cannot_read_the_replies_of_a_writer() {
    let (eu, _us, pw) = regions_or_skip!();
    let _one = ONE_AT_A_TIME.lock().await;
    // As the client of the program connects, but with its event callback.
    let (tx, mut errors) = tokio::sync::mpsc::unbounded_channel::<String>();
    let client = async_nats::ConnectOptions::with_user_and_password("serve".into(), pw.clone())
        .event_callback(move |e| {
            let tx = tx.clone();
            async move {
                if let async_nats::Event::ServerError(err) = e {
                    let _ = tx.send(err.to_string());
                }
            }
        })
        .connect(format!("nats://{eu}"))
        .await
        .unwrap();
    let _own = client.subscribe("_INBOX.vrelay.serve.test").await.unwrap();
    client.flush().await.unwrap();
    assert!(timeout(Duration::from_secs(1), errors.recv()).await.is_err(), "its own inbox is allowed");
    let _theirs = client.subscribe("_INBOX.vrelay.write.>").await.unwrap();
    client.flush().await.unwrap();
    let err = timeout(Duration::from_secs(5), errors.recv()).await.expect("refused").unwrap();
    assert!(err.to_lowercase().contains("permissions violation") && err.contains("_INBOX.vrelay.write.>"), "{err}");

    // The client's own `_INBOX` is refused too: a serve without its prefix
    // gets no reply of JetStream.
    let m = NatsBus::connect(settings("eu", None, &eu, "migrate", &pw, "migrate")).await.unwrap();
    m.setup().await.unwrap();
    let bus = NatsBus::connect(settings("eu", None, &eu, "serve", &pw, "serve")).await.unwrap();
    bus.ready().await.expect("with its prefix, the replies come");
    let mut plain = settings("eu", None, &eu, "serve", &pw, "serve");
    plain.inbox = String::new();
    plain.publish_timeout = Duration::from_secs(2);
    let bus = NatsBus::connect(plain).await.unwrap();
    assert!(bus.ready().await.is_err(), "no reply to `_INBOX`");
    m.remove().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_region_makes_the_streams_it_made_before_and_two_add_the_outbox_and_the_inbox() {
    let (eu, us, pw) = regions_or_skip!();
    let _one = ONE_AT_A_TIME.lock().await;
    let (m_eu, m_us) = fresh(&eu, &us, &pw).await;
    m_eu.remove().await.unwrap();
    m_us.remove().await.unwrap();
    assert!(stream_names(&m_eu).await.is_empty());

    let one = settings("eu", None, &eu, "migrate", &pw, "migrate");
    assert!(one.regions.is_none());
    let p = one.presence.clone().unwrap();
    assert!(p.sources.is_empty() && p.lookup_prefix.is_none());
    let single = NatsBus::connect(one).await.unwrap();
    single.setup().await.unwrap();
    assert_eq!(stream_names(&single).await, ["VRELAY_PRESENCE_EU", "VRELAY_WRITE_EU"], "the queue and the presence, as before");
    let js = async_nats::jetstream::new(single.client().clone());
    let presence = js.get_stream("VRELAY_PRESENCE_EU").await.unwrap();
    assert!(presence.cached_info().config.sources.as_ref().is_none_or(|s| s.is_empty()), "no source");
    let w = NatsBus::connect(settings("eu", None, &eu, "write", &pw, "write")).await.unwrap();
    assert!(w.remote_jobs().await.unwrap().is_none(), "no inbox");
    w.tell_out(Some(&event(5, 1, &[], "")), &[]).await.unwrap();
    assert_eq!(stream_names(&single).await.len(), 2, "told nobody, made nothing");
    single.remove().await.unwrap();

    let (m_eu, m_us) = fresh(&eu, &us, &pw).await;
    assert_eq!(stream_names(&m_eu).await, ["VRELAY_IN_EU", "VRELAY_OUT_EU", "VRELAY_PRESENCE_EU", "VRELAY_WRITE_EU"]);
    let js = async_nats::jetstream::new(m_eu.client().clone());
    let presence = js.get_stream("VRELAY_PRESENCE_EU").await.unwrap();
    let sources = presence.cached_info().config.sources.clone().unwrap_or_default();
    assert_eq!(sources.len(), 1);
    assert_eq!((sources[0].name.as_str(), sources[0].external.as_ref().map(|e| e.api_prefix.as_str())), ("VRELAY_PRESENCE_US", Some("$JS.us.API")));
    m_eu.remove().await.unwrap();
    m_us.remove().await.unwrap();
}

// ---- the beat of a region (spec/cluster.md 2.6, change 7) ----

/// `s` with a beat every 50 ms and a silence of 300 ms.
fn quick(mut s: Settings) -> Settings {
    let r = s.regions.as_mut().expect("regions");
    r.beat = Duration::from_millis(50);
    r.silence = Duration::from_millis(300);
    s
}

/// Every `every`, a beat of `bus` telling `behind`, until dropped.
fn beating(bus: Arc<dyn Bus>, behind: Duration, every: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            bus.beat(behind).await.unwrap();
            tokio::time::sleep(every).await;
        }
    })
}

/// Waits until `bus` published `n` beats more: time measured in beats,
/// not guessed, for what must not happen within it.
async fn beats_pass(bus: &MemoryBus, n: u64) {
    let want = bus.beats_published() + n;
    timeout(COME, async {
        while bus.beats_published() < want {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the beats go on");
}

/// Waits until the gap of `region` seen by `bus` is as `f` asks.
async fn gap_until(bus: &dyn Bus, region: &str, what: &str, f: impl Fn(&vrelay_bus::RegionGap) -> bool) -> vrelay_bus::RegionGap {
    let mut gaps = bus.gaps();
    let end = tokio::time::Instant::now() + COME;
    loop {
        if let Some(g) = gaps.borrow_and_update().region(region).filter(|g| f(g)).cloned() {
            return g;
        }
        assert!(tokio::time::timeout_at(end, gaps.changed()).await.is_ok(), "in time: {what}");
    }
}

fn unix_ms() -> u64 {
    vrelay_bus::unix_ms()
}

#[tokio::test]
async fn in_memory_a_cut_link_is_a_gap_of_the_other_region_after_the_silence_and_not_before() {
    let every = Duration::from_millis(50);
    let eu = Arc::new(MemoryBus::new(&quick(settings("eu", Some("us"), "127.0.0.1:4222", "serve", "x", "serve"))));
    let us = Arc::new(MemoryBus::new(&quick(settings("us", Some("eu"), "127.0.0.1:4222", "serve", "x", "serve"))));
    let link = MemoryBus::link(&eu, "eu", &us, "us");
    let mut live_us = us.live().await.unwrap();
    let _live_eu = eu.live().await.unwrap();
    assert_eq!(us.gaps().borrow().regions.iter().map(|g| g.region.as_str()).collect::<Vec<_>>(), ["eu"]);
    let _b_eu = beating(eu.clone(), Duration::from_millis(700), every);
    let _b_us = beating(us.clone(), Duration::ZERO, every);
    // Live events cross the link where the other side listens.
    let e = event(1, 3, &[], "across");
    us.listen(&e.live_keys()).await.unwrap();
    eu.publish_live(&e).await.unwrap();
    assert_eq!(timeout(COME, live_us.recv()).await.unwrap().unwrap().id(), e.id());
    // Ten beats of eu, past three silences: heard, no gap.
    beats_pass(&eu, 10).await;
    assert_eq!(us.gaps().borrow().region("eu").map(|g| g.opened), Some(0), "beats heard: no gap");

    link.cut();
    let cut_ms = unix_ms();
    eu.publish_live(&event(1, 3, &[], "lost")).await.unwrap();
    let g = gap_until(us.as_ref(), "eu", "a gap after the silence", |g| g.open).await;
    let seen = unix_ms();
    assert!(live_us.try_recv().is_err(), "nothing crosses a cut link");
    // The silence counts from the last beat heard (milliseconds rounded down).
    assert!(seen + 1 >= g.from_ms + 300, "not before the silence: {} ms", seen - g.from_ms);
    assert!(g.from_ms <= cut_ms && g.from_ms + 200 >= cut_ms, "begun at the last beat heard: {} ms before the cut", cut_ms - g.from_ms);
    assert_eq!((g.opened, g.closed, g.to_ms), (1, 0, 0));
    assert!(g.behind_ms >= 700, "the backlog eu's beats told: {}", g.behind_ms);
    assert!(eu.gaps().borrow().region("us").unwrap().open, "both ways");

    link.mend();
    let g = gap_until(us.as_ref(), "eu", "closed by the first beat", |g| !g.open && g.closed == 1).await;
    assert!(g.to_ms >= seen && g.from_ms < g.to_ms, "{g:?}");
    gap_until(eu.as_ref(), "us", "closed on the other side too", |g| g.closed == 1).await;

    // The relay's own live connection lost: the silence is its own.
    us.simulate_live_lost();
    link.cut();
    let cut_ms = unix_ms();
    // Fourteen beats of us: more than twice the silence.
    beats_pass(&us, 14).await;
    assert_eq!(us.gaps().borrow().region("eu").unwrap().opened, 1, "no gap of a region while the relay hears nothing at all");
    us.simulate_reconnect();
    let back_ms = unix_ms();
    let g = gap_until(us.as_ref(), "eu", "a gap once the silence passed after the connection came back", |g| g.open).await;
    assert!(unix_ms() + 1 >= back_ms + 300, "the whole silence again after the connection is back");
    assert!(g.from_ms <= cut_ms, "still begun at the last beat heard");
    link.mend();
    gap_until(us.as_ref(), "eu", "closed again", |g| g.closed == 2).await;

    // One region: no beat, nothing judged.
    let one = MemoryBus::new(&settings("eu", None, "127.0.0.1:4222", "serve", "x", "serve"));
    let _l = one.live().await.unwrap();
    one.beat(Duration::ZERO).await.unwrap();
    assert!(one.gaps().borrow().regions.is_empty());
}

#[tokio::test]
async fn in_memory_a_relay_that_hears_nothing_of_its_own_region_either_judges_no_other() {
    let every = Duration::from_millis(50);
    let eu = Arc::new(MemoryBus::new(&quick(settings("eu", Some("us"), "127.0.0.1:4222", "serve", "x", "serve"))));
    let us = Arc::new(MemoryBus::new(&quick(settings("us", Some("eu"), "127.0.0.1:4222", "serve", "x", "serve"))));
    let link = MemoryBus::link(&eu, "eu", &us, "us");
    let _live_us = us.live().await.unwrap();
    let _live_eu = eu.live().await.unwrap();
    let _b_eu = beating(eu.clone(), Duration::ZERO, every);
    let b_us = beating(us.clone(), Duration::ZERO, every);
    beats_pass(&eu, 10).await;
    assert_eq!(us.gaps().borrow().region("eu").map(|g| g.opened), Some(0));
    // us stalls (its own beats are not heard either) while the link is cut:
    // the silence is its own, no gap of eu is judged.
    b_us.abort();
    link.cut();
    let cut_ms = unix_ms();
    // eu opens its gap of us after the silence; sixteen beats of eu are
    // more than twice that silence for us as well.
    gap_until(eu.as_ref(), "us", "us is silent to eu", |g| g.open).await;
    beats_pass(&eu, 16).await;
    let g = us.gaps().borrow().clone();
    assert_eq!((g.region("eu").unwrap().opened, g.quiet), (0, 1), "quiet once, no gap: {g:?}");
    assert_eq!(eu.gaps().borrow().region("us").unwrap().opened, 1, "eu hears its own beats: us is silent to it");
    // Its own beats again: eu has the whole silence again, and a gap that
    // opens then begins at the last beat of eu heard.
    let _b_us = beating(us.clone(), Duration::ZERO, every);
    let back_ms = unix_ms();
    let g = gap_until(us.as_ref(), "eu", "a gap once its own beats are heard and the silence passed", |g| g.open).await;
    assert!(unix_ms() + 1 >= back_ms + 300, "the whole silence after its own beats came back");
    assert!(g.from_ms <= cut_ms, "begun at the last beat heard");
    link.mend();
    gap_until(us.as_ref(), "eu", "closed", |g| g.closed == 1).await;
}

#[tokio::test]
async fn in_memory_a_lost_beat_or_a_new_session_is_a_break_and_a_new_sender_is_not() {
    let every = Duration::from_millis(50);
    let long = |mut s: Settings| {
        let r = s.regions.as_mut().expect("regions");
        r.beat = every;
        r.silence = Duration::from_secs(60);
        s
    };
    let eu = Arc::new(MemoryBus::new(&long(settings("eu", Some("us"), "127.0.0.1:4222", "serve", "x", "serve"))));
    let us = Arc::new(MemoryBus::new(&long(settings("us", Some("eu"), "127.0.0.1:4222", "serve", "x", "serve"))));
    let link = MemoryBus::link(&eu, "eu", &us, "us");
    let _live_us = us.live().await.unwrap();
    let _live_eu = eu.live().await.unwrap();
    let _b_eu = beating(eu.clone(), Duration::ZERO, every);
    let _b_us = beating(us.clone(), Duration::from_millis(7), every);
    beats_pass(&us, 5).await;
    // A new relay of us: no break.
    us.simulate_new_relay();
    beats_pass(&us, 5).await;
    let g = eu.gaps().borrow().region("us").cloned().unwrap();
    assert_eq!((g.breaks, g.opened), (0, 0), "{g:?}");
    // Two beats of us lost on the link: a jump of each of its two senders,
    // from the last beat heard to the first after.
    link.cut();
    let cut_ms = unix_ms();
    beats_pass(&us, 2).await;
    link.mend();
    let g = gap_until(eu.as_ref(), "us", "a jump of each sender", |g| g.jumps == 2).await;
    assert_eq!((g.breaks, g.epochs, g.own, g.opened), (2, 0, 0, 0), "{g:?}");
    for b in &g.recent {
        assert_eq!(b.kind, vrelay_bus::BreakKind::Jump);
        assert!(b.from_ms <= cut_ms && b.to_ms > cut_ms && b.behind_ms >= 7, "{b:?}");
    }
    // Its NATS restarted: every sender in a new session.
    us.simulate_nats_down();
    beats_pass(&us, 2).await;
    us.simulate_nats_up();
    let g = gap_until(eu.as_ref(), "us", "an epoch of each sender", |g| g.epochs == 2).await;
    assert_eq!((g.jumps, g.breaks), (2, 4), "the beats came whole: {g:?}");
    // us's own live connection was lost meanwhile: a break of eu there.
    let gu = gap_until(us.as_ref(), "eu", "its own break", |g| g.own == 1).await;
    assert_eq!(gu.recent.last().map(|b| b.kind), Some(vrelay_bus::BreakKind::Own));
    // The beats of the build before: no break, whatever is lost.
    us.simulate_previous_build();
    link.cut();
    beats_pass(&us, 2).await;
    link.mend();
    beats_pass(&us, 3).await;
    assert_eq!(eu.gaps().borrow().region("us").unwrap().breaks, 4, "silence alone");
}

/// On two NATS joined by a leaf link, the server of `us` restarted
/// (`VRELAY_TEST_REGIONS_RESTART`, the name of its container) while a
/// writer of `us` publishes live events that `eu` listens to: every event
/// that did not reach `eu` live was published within a break or a gap of
/// `us` that `eu` was told (less the margin of a catch-up), so the catch-up
/// of that window finds it. Before this build `eu` was told nothing when
/// the restart was shorter than the silence (a test of two regions: 26 direct messages
/// and 1 687 group deliveries lost).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_nats_a_restart_of_the_nats_of_a_region_is_a_break_that_holds_every_event_lost() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (eu, us, pw) = regions_or_skip!();
    let Some(restart) = std::env::var("VRELAY_TEST_REGIONS_RESTART").ok().filter(|v| !v.is_empty()) else {
        eprintln!("SKIPPED: VRELAY_TEST_REGIONS_RESTART not set");
        return;
    };
    let _one = ONE_AT_A_TIME.lock().await;
    let beats = |mut s: Settings| {
        let r = s.regions.as_mut().expect("regions");
        r.beat = Duration::from_millis(50);
        s
    };
    let s_eu = Arc::new(NatsBus::connect(beats(settings("eu", Some("us"), &eu, "serve", &pw, "serve"))).await.unwrap());
    let s_us = Arc::new(NatsBus::connect(beats(settings("us", Some("eu"), &us, "serve", &pw, "serve"))).await.unwrap());
    let w_us = Arc::new(NatsBus::connect(settings("us", Some("eu"), &us, "write", &pw, "write")).await.unwrap());
    let mut l_eu = s_eu.live().await.unwrap();
    let _l_us = s_us.live().await.unwrap();
    let every = Duration::from_millis(50);
    let b_eu = beating(s_eu.clone(), Duration::ZERO, every);
    let b_us = beating(s_us.clone(), Duration::ZERO, every);
    let author = 4242;
    let probe = event(1, author, &[], "probe");
    s_eu.listen(&probe.live_keys()).await.unwrap();
    // The interest crossed: a probe heard (probes go until one is).
    let probing = {
        let w = w_us.clone();
        tokio::spawn(async move {
            loop {
                w.publish_live(&event(1, author, &[], &format!("probe {}", unix_ms()))).await.unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    let first = timeout(COME, l_eu.recv()).await;
    probing.abort();
    first.expect("the live events of us reach eu").expect("the live side open");
    // The probes still on their way are not of the flow.
    while l_eu.try_recv().is_ok() {}
    // A writer of us publishes an event every 2 ms, each taken by its client.
    let stop = Arc::new(AtomicBool::new(false));
    let sent: Arc<std::sync::Mutex<HashMap<vrelay_proto::EventId, u64>>> = Arc::default();
    let pubr = {
        let (stop, sent, w) = (stop.clone(), sent.clone(), w_us.clone());
        tokio::spawn(async move {
            let mut i = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let e = event(1, author, &[], &format!("flow {i}"));
                let at = unix_ms();
                if w.publish_live(&e).await.is_ok() {
                    sent.lock().unwrap().insert(*e.id(), at);
                }
                i += 1;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
    };
    let heard: Arc<std::sync::Mutex<std::collections::HashSet<vrelay_proto::EventId>>> = Arc::default();
    let hearer = {
        let heard = heard.clone();
        tokio::spawn(async move {
            while let Some(e) = l_eu.recv().await {
                heard.lock().unwrap().insert(*e.id());
            }
        })
    };
    let count = |n: usize| {
        let heard = heard.clone();
        async move {
            timeout(COME, async {
                let want = heard.lock().unwrap().len() + n;
                while heard.lock().unwrap().len() < want {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("live events flow")
        }
    };
    count(100).await;
    let before = s_eu.gaps().borrow().region("us").cloned().unwrap();
    let restart_ms = unix_ms();
    let ok =std::process::Command::new("docker").args(["restart", "-t", "0", &restart]).status().map(|s| s.success()).unwrap_or(false);
    assert!(ok, "docker restart {restart}");
    let told = gap_until(s_eu.as_ref(), "us", "a break or a gap of us told", |g| g.breaks > before.breaks || g.closed > before.closed).await;
    // The relay of us is back on its NATS and told when its subscriptions
    // were held again (a PING after them answered), after the reconnect.
    {
        let mut g = s_us.gaps();
        let held = timeout(COME, g.wait_for(|g| g.reconnects >= 1 && g.resubscribed >= g.reconnects)).await.expect("the subscriptions of us held again in time").unwrap().clone();
        assert!(held.resubscribed_ms >= restart_ms && held.resubscribed_ms >= held.from_ms, "{held:?}");
    }
    // The flow again, then its end: what is not heard by then is lost.
    count(300).await;
    stop.store(true, Ordering::SeqCst);
    pubr.await.unwrap();
    let last = event(1, author, &[], "the last");
    w_us.publish_live(&last).await.unwrap();
    timeout(COME, async {
        while !heard.lock().unwrap().contains(last.id()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the last event heard");
    hearer.abort();
    b_eu.abort();
    b_us.abort();
    let g = s_eu.gaps().borrow().region("us").cloned().unwrap();
    // The windows told since the restart: breaks, and a gap if the restart
    // outlasted the silence.
    let mut windows: Vec<(u64, u64)> = g.recent.iter().filter(|b| b.n > before.breaks).map(|b| (b.from_ms, b.to_ms)).collect();
    if g.closed > before.closed {
        windows.push((g.from_ms, g.to_ms));
    }
    let margin = 5000; // SUBS_GAP_MARGIN_SECS
    let sent = sent.lock().unwrap().clone();
    let heard = heard.lock().unwrap().clone();
    let lost: Vec<u64> = sent.iter().filter(|(id, _)| !heard.contains(*id)).map(|(_, at)| *at).collect();
    eprintln!("a restart of the NATS of us: {} published, {} lost live, told {told:?}, windows {windows:?}", sent.len(), lost.len());
    assert!(windows.iter().any(|(from, to)| *from <= restart_ms && restart_ms <= *to), "the restart is in a window told: {restart_ms} {windows:?}");
    for at in &lost {
        assert!(windows.iter().any(|(from, to)| *at + margin >= *from && *at <= *to), "an event lost at {at} outside every window told: {windows:?}");
    }
}

/// On two NATS joined by a leaf link, the link cut by pausing the server of
/// `us` (`VRELAY_TEST_REGIONS_PAUSE`, the name of its container): `eu`
/// hears no beat of `us` and opens its gap after the silence; unpaused, the
/// beats of `us` (held in its client meanwhile) come back and close it. The
/// users and permissions are those of deploy/cluster/nats (`serve`
/// publishes `vrelay.region.us` and hears `vrelay.region.*`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn on_nats_a_cut_of_the_leaf_link_is_a_gap_of_the_other_region() {
    let (eu, us, pw) = regions_or_skip!();
    let Some(pause) = std::env::var("VRELAY_TEST_REGIONS_PAUSE").ok().filter(|v| !v.is_empty()) else {
        eprintln!("SKIPPED: VRELAY_TEST_REGIONS_PAUSE not set");
        return;
    };
    let _one = ONE_AT_A_TIME.lock().await;
    let docker = |verb: &str| {
        let ok = std::process::Command::new("docker").args([verb, &pause]).status().map(|s| s.success()).unwrap_or(false);
        assert!(ok, "docker {verb} {pause}");
    };
    let s_eu = Arc::new(NatsBus::connect(quick(settings("eu", Some("us"), &eu, "serve", &pw, "serve"))).await.unwrap());
    let s_us = Arc::new(NatsBus::connect(quick(settings("us", Some("eu"), &us, "serve", &pw, "serve"))).await.unwrap());
    let _l_eu = s_eu.live().await.unwrap();
    let _l_us = s_us.live().await.unwrap();
    let every = Duration::from_millis(50);
    let b_eu = beating(s_eu.clone(), Duration::ZERO, every);
    let b_us = beating(s_us.clone(), Duration::from_millis(40), every);
    // Twenty beats of us heard in eu, as its relay hears them.
    {
        use futures_util::StreamExt;
        let mut heard = s_eu.client().subscribe("vrelay.region.us").await.unwrap();
        for _ in 0..20 {
            timeout(COME, heard.next()).await.expect("a beat of us in time").expect("open");
        }
    }
    assert_eq!(s_eu.gaps().borrow().region("us").map(|g| (g.opened, g.open)), Some((0, false)), "the beats of us cross the link");
    docker("pause");
    let cut_ms = unix_ms();
    let g = gap_until(s_eu.as_ref(), "us", "a gap of us", |g| g.open).await;
    let opened_ms = unix_ms();
    docker("unpause");
    // The pause itself takes a while: the silence counts from the last beat.
    assert!(opened_ms + 1 >= g.from_ms + 300, "after the silence: {} ms", opened_ms - g.from_ms);
    assert!(g.from_ms <= cut_ms, "begun at the last beat heard");
    let g = gap_until(s_eu.as_ref(), "us", "closed when us is back", |g| g.closed == 1).await;
    assert!(g.to_ms > cut_ms && g.behind_ms >= 40, "{g:?}");
    b_eu.abort();
    b_us.abort();
}
