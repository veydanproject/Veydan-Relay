// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The settings of more than one region: the names of
//! a region hold it, so those of the others are made of them.

use vrelay_config::Config;

fn base() -> Vec<(String, String)> {
    [("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// The settings of a region `eu` of a cluster.
fn eu() -> Vec<(String, String)> {
    let mut v = base();
    v.extend(
        [
            ("VRELAY_BUS_QUEUE_PREFIX", "vrelay.eu.write"),
            ("VRELAY_BUS_ACK_PREFIX", "vrelay.eu.ack"),
            ("VRELAY_BUS_STREAM", "VRELAY_WRITE_EU"),
            ("VRELAY_PRESENCE_SUBJECT_PREFIX", "vrelay.eu.presence"),
            ("VRELAY_PRESENCE_STREAM", "VRELAY_PRESENCE_EU"),
            ("VRELAY_REGION_NAME", "eu"),
            ("VRELAY_REGION_PEERS", "us"),
            ("VRELAY_REGION_OUT_STREAM", "VRELAY_OUT_EU"),
            ("VRELAY_REGION_IN_STREAM", "VRELAY_IN_EU"),
            ("VRELAY_REGION_OUT_PREFIX", "vrelay.eu.out"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string())),
    );
    v
}

fn with(mut v: Vec<(String, String)>, more: &[(&str, &str)]) -> Vec<(String, String)> {
    for (k, val) in more {
        v.retain(|(name, _)| name != k);
        v.push((k.to_string(), val.to_string()));
    }
    v
}

fn problems(v: Vec<(String, String)>) -> String {
    match Config::load_from(v) {
        Ok(_) => panic!("should be refused"),
        Err(p) => p.to_string(),
    }
}

#[test]
fn one_region_by_default() {
    let c = Config::load_from(base()).unwrap();
    assert!(!c.region.is_on());
    assert!(c.region.peer_list().is_empty());
    assert_eq!(c.bus.inbox_prefix, "_INBOX.vrelay");
    assert_eq!(c.presence.lookup_subjects, 1024);
    // The names of the cluster without a region name: one region, no rule.
    let mut v = eu();
    v.retain(|(k, _)| !k.starts_with("VRELAY_REGION_"));
    assert!(!Config::load_from(v).unwrap().region.is_on());
}

#[test]
fn the_names_of_another_region_are_made_of_this_one() {
    let c = Config::load_from(eu()).unwrap();
    let r = &c.region;
    assert!(r.is_on());
    assert_eq!(r.peer_list(), [("us".to_string(), "us".to_string())]);
    assert_eq!(r.subject_of("vrelay.eu.presence", "*").as_deref(), Some("vrelay.*.presence"));
    assert_eq!(r.subject_of("vrelay.eu.out", "us").as_deref(), Some("vrelay.us.out"));
    assert_eq!(r.stream_of("VRELAY_OUT_EU", "us").as_deref(), Some("VRELAY_OUT_US"));
    assert_eq!(r.stream_of("VRELAY_PRESENCE", "us"), None);
    assert_eq!(r.subject_of("vrelay.eu.eu", "us"), None, "twice: which one?");
    let c = Config::load_from(with(eu(), &[("VRELAY_REGION_PEERS", "us:dom_us, ap")])).unwrap();
    assert_eq!(c.region.peer_list(), [("us".to_string(), "dom_us".to_string()), ("ap".to_string(), "ap".to_string())]);
}

#[test]
fn a_region_whose_names_do_not_hold_it_is_refused() {
    let e = problems(with(eu(), &[("VRELAY_REGION_NAME", "EU")]));
    assert!(e.contains("VRELAY_REGION_NAME: \"EU\""), "{e}");
    let e = problems(with(base(), &[("VRELAY_REGION_PEERS", "us")]));
    assert!(e.contains("VRELAY_REGION_PEERS: other regions without VRELAY_REGION_NAME"), "{e}");
    let e = problems(with(eu(), &[("VRELAY_REGION_PEERS", "us,eu,us,u.s:x y")]));
    for want in ["eu is this region", "us twice", "\"u.s\" is not", "the domain of u.s"] {
        assert!(e.contains(want), "{want}: {e}");
    }
    let e = problems(with(eu(), &[("VRELAY_BUS_QUEUE_PREFIX", "vrelay.write"), ("VRELAY_PRESENCE_STREAM", "VRELAY_PRESENCE")]));
    assert!(e.contains("VRELAY_BUS_QUEUE_PREFIX: vrelay.write holds the region eu as none of its tokens"), "{e}");
    assert!(e.contains("VRELAY_PRESENCE_STREAM: VRELAY_PRESENCE does not end in _EU"), "{e}");
    let e = problems(with(eu(), &[("VRELAY_REGION_OUT_PREFIX", "vrelay.eu.write.out")]));
    assert!(e.contains("VRELAY_REGION_OUT_PREFIX and VRELAY_BUS_QUEUE_PREFIX: the subjects overlap"), "{e}");
    // Presence kept by each relay alone: its names are not asked.
    assert!(Config::load_from(with(eu(), &[("VRELAY_PRESENCE_SHARED", "false"), ("VRELAY_PRESENCE_STREAM", "VRELAY_PRESENCE")])).is_ok());
}

#[test]
fn the_beat_of_a_region_and_its_catch_up() {
    let c = Config::load_from(eu()).unwrap();
    let r = &c.region;
    assert_eq!((r.beat_prefix.as_str(), r.beat_ms.as_millis(), r.silence_ms.as_millis(), r.settle_secs.as_secs()), ("vrelay.region", 1000, 3000, 600));
    assert_eq!((r.catchup_tries, r.catchup_max_events), (12, 5000));
    let e = problems(with(eu(), &[("VRELAY_REGION_BEAT_MS", "1000"), ("VRELAY_REGION_SILENCE_MS", "1500")]));
    assert!(e.contains("VRELAY_REGION_SILENCE_MS (1500) is below twice VRELAY_REGION_BEAT_MS (1000)"), "{e}");
    let e = problems(with(eu(), &[("VRELAY_REGION_BEAT_PREFIX", "vrelay.live.region")]));
    assert!(e.contains("VRELAY_REGION_BEAT_PREFIX and VRELAY_BUS_LIVE_PREFIX: the subjects overlap"), "{e}");
    let e = problems(with(eu(), &[("VRELAY_REGION_CATCHUP_RETRY_FIRST_MS", "5000"), ("VRELAY_REGION_CATCHUP_RETRY_MAX_MS", "1000")]));
    assert!(e.contains("VRELAY_REGION_CATCHUP_RETRY_FIRST_MS is above"), "{e}");
    // The datacenter of a peer is named as the peer.
    let e = problems(with(eu(), &[("VRELAY_STORE_LOCAL_DC", "eu"), ("VRELAY_STORE_REPLICATION", "eu:1")]));
    assert!(e.contains("VRELAY_STORE_REPLICATION: no us, a region of VRELAY_REGION_PEERS"), "{e}");
    assert!(Config::load_from(with(eu(), &[("VRELAY_STORE_LOCAL_DC", "eu"), ("VRELAY_STORE_REPLICATION", "eu:1,us:1")])).is_ok());
}

/// A review: other regions with no `STORE_REPLICATION` passed, and the
/// keyspace kept no copy in a peer's datacenter. A process that reads the
/// store refuses it; the tests of the store in memory (every section) do not.
#[test]
fn peers_need_the_replication_of_their_datacenters() {
    let e = match Config::load_from_for(vrelay_config::Mode::Serve, eu()) {
        Ok(_) => panic!("should be refused"),
        Err(p) => p.to_string(),
    };
    assert!(e.contains("VRELAY_STORE_REPLICATION: empty with VRELAY_REGION_PEERS"), "{e}");
    for mode in [vrelay_config::Mode::Write, vrelay_config::Mode::Migrate] {
        assert!(Config::load_from_for(mode, eu()).is_err(), "{mode:?}");
    }
    let given = with(eu(), &[("VRELAY_STORE_LOCAL_DC", "eu"), ("VRELAY_STORE_REPLICATION", "eu:1,us:1")]);
    assert!(Config::load_from_for(vrelay_config::Mode::Serve, given).is_ok());
}

/// A review: `PRESENCE_KINDS` took any kind and its four readers disagreed
/// on a regular one (the memory kept it not, the import refused it, the
/// writer stored it); and `write` and `migrate` did not check the section
/// while `migrate` makes the stream of the presence from it.
#[test]
fn presence_kinds_are_addressable_or_ephemeral_in_every_mode_that_reads_them() {
    let regular = with(base(), &[("VRELAY_PRESENCE_KINDS", "30315,1")]);
    let e = problems(regular.clone());
    assert!(e.contains("VRELAY_PRESENCE_KINDS: kind 1 is neither addressable"), "{e}");
    for mode in [vrelay_config::Mode::Write, vrelay_config::Mode::Migrate, vrelay_config::Mode::Import] {
        assert!(Config::load_from_for(mode, regular.clone()).is_err(), "{mode:?}");
    }
    let replaceable = with(base(), &[("VRELAY_PRESENCE_KINDS", "10002")]);
    assert!(Config::load_from(replaceable).is_err());
    let c = Config::load_from(with(base(), &[("VRELAY_PRESENCE_KINDS", "30315,21059,30315,20009")])).unwrap();
    assert_eq!(c.presence.addressable_kinds(), vec![30315], "the one reading of the memory, the policy and the import");
}
