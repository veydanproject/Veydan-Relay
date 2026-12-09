// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::*;
use crate::types::Type;

/// A directory of its own for a test.
fn dir(name: &str) -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-config-{}-{}-{name}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn write(d: &std::path::Path, name: &str, text: &str) -> String {
    let p = d.join(name);
    std::fs::write(&p, text).unwrap();
    p.display().to_string()
}

/// The least a server needs: its name and the app key; no env file.
fn least(d: &std::path::Path) -> Vec<(String, String)> {
    let key = write(d, "app.key", "app-key-0123\n");
    vec![
        ("VRELAY_ENV_FILE".into(), d.join("none.env").display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS".into(), "relay.example.org".into()),
        ("VRELAY_GATE_APP_KEY_FILE".into(), key),
    ]
}

fn with(mut base: Vec<(String, String)>, more: &[(&str, &str)]) -> Vec<(String, String)> {
    base.extend(more.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    base
}

fn problems(vars: Vec<(String, String)>) -> String {
    Config::load_from(vars).unwrap_err().to_string()
}

#[test]
fn the_table_holds_together() {
    let mut names = BTreeSet::new();
    for p in params() {
        let env = p.env();
        assert!(names.insert(env.clone()), "{env} twice");
        assert!(env.starts_with(&format!("VRELAY_{}_", p.section)), "{env}");
        assert!(env.ends_with(p.suffix), "{env}: the unit {} at the end of the name", p.suffix);
        assert!(env.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'), "{env}");
        assert!(!p.doc_line().is_empty(), "{env}: no description");
        assert!(!p.origin.is_empty(), "{env}: no origin");
        if p.secret {
            assert_eq!(p.default, "", "{env}: a secret has no default");
        }
    }
    for p in params().filter(|p| p.secret) {
        assert!(!names.contains(&p.given_as()), "{}: the name of a parameter", p.given_as());
    }
    let sections: BTreeSet<_> = SECTIONS.iter().map(|s| s.name).collect();
    for s in ["NET", "TLS", "GATE", "LIMITS", "AUTH", "POLICY", "ACCESS", "STORE", "BUS", "PRESENCE", "RETENTION", "ADMIN", "LOG"] {
        assert!(sections.contains(s), "{s}");
    }
}

#[test]
fn every_default_reads_and_shows_as_written() {
    let d = dir("defaults");
    let c = Config::load_from(least(&d)).unwrap();
    let shown = c.show_values();
    for (i, p) in params().enumerate() {
        if p.secret {
            continue;
        }
        if c.source(&p.env()) == Some(Source::Default) {
            assert_eq!(shown[i], p.default, "{}", p.env());
        }
    }
}

#[test]
fn the_defaults_are_todays_stack() {
    let d = dir("today");
    let c = Config::load_from(least(&d)).unwrap();
    assert_eq!(c.net.listen, ["127.0.0.1:7778".parse().unwrap()]);
    assert_eq!(c.net.idle_secs, Duration::from_secs(300));
    assert_eq!(c.net.ping_secs, Duration::from_secs(55));
    assert_eq!(c.net.max_frame_bytes, 262_144);
    assert_eq!(c.net.client_queue_frames, 256);
    assert_eq!(c.net.max_connections, 20_000);
    assert_eq!((c.net.ip_max_connections, c.net.ip_connects_per_sec, c.net.ip_connect_burst), (20, 10, 20));
    assert_eq!(c.limits.max_event_bytes, 131_072);
    assert_eq!(c.limits.reject_older_secs, Duration::from_secs(3 * 365 * 24 * 3600));
    assert_eq!(c.auth.clock_skew_secs, Duration::from_secs(3 * 24 * 3600));
    assert_eq!(c.auth.wait_ms, Duration::from_millis(5000));
    assert_eq!(c.auth.max_held_bytes, 1 << 20);
    assert_eq!(c.access.guest_kinds, [0, 10002, 10050, 10390, 1059, 1390, 21390]);
    assert_eq!(c.access.api_body_bytes, 16 * 1024);
    assert_eq!(c.presence.kinds, [30315, 21059, 20009, 21390]);
    assert_eq!(c.retention.days, Duration::from_secs(90 * 24 * 3600));
    assert_eq!(c.retention.kinds, [1059, 9]);
    assert_eq!(c.log.level, LogLevel::Info);
    assert_eq!(c.auth.relay_hosts, ["relay.example.org"]);
    assert_eq!(c.gate.app_key.as_ref().unwrap().expose(), "app-key-0123", "trimmed");
    assert!(c.gate.trusted_proxies.iter().any(|n| n.contains("127.0.0.1".parse().unwrap())));
    assert!(!c.gate.trusted_proxies.iter().any(|n| n.contains("192.0.2.1".parse().unwrap())));
}

#[test]
fn every_problem_is_told_at_once() {
    let d = dir("problems");
    let e = problems(with(
        least(&d),
        &[
            ("VRELAY_NET_IDLE_SECS", "soon"),
            ("VRELAY_NET_HANDSHAKE_SECS", "0"),
            ("VRELAY_LOG_LEVEL", "loud"),
            ("VRELAY_NET_LISTEN", "127.0.0.1:7778,nowhere"),
            ("VRELAY_NET_IDLE_SEC", "3"),
            ("VRELAY_NOPE", "1"),
        ],
    ));
    assert!(e.contains("VRELAY_NET_IDLE_SECS=soon (env): not a whole number"), "{e}");
    assert!(e.contains("VRELAY_NET_HANDSHAKE_SECS=0 (env): out of range, 1..=300"), "{e}");
    assert!(e.contains("VRELAY_LOG_LEVEL=loud (env): not one of error"), "{e}");
    assert!(e.contains("\"nowhere\": not an address"), "{e}");
    assert!(e.contains("VRELAY_NET_IDLE_SEC (env): no such setting; did you mean VRELAY_NET_IDLE_SECS?"), "{e}");
    assert!(e.contains("VRELAY_NOPE (env): no such setting; spec/config.md"), "{e}");
    assert_eq!(e.lines().count(), 6, "one line each: {e}");
}

#[test]
fn the_rules_between_settings() {
    let d = dir("rules");
    let peer = write(&d, "peer.key", "app-key-0123");
    let e = problems(with(
        least(&d),
        &[
            ("VRELAY_NET_MAX_FRAME_BYTES", "131072"),
            ("VRELAY_GATE_PEER_KEY_FILE", &peer),
            ("VRELAY_RETENTION_DAYS", "3"),
            ("VRELAY_NET_PING_SECS", "300"),
            ("VRELAY_STORE_WRITE_CONSISTENCY", "three"),
            ("VRELAY_ACCESS_MODE", "team"),
            ("VRELAY_PRESENCE_KINDS", "9"),
        ],
    ));
    for needle in [
        "VRELAY_NET_MAX_FRAME_BYTES (131072) must hold",
        "VRELAY_GATE_PEER_KEY_FILE: the same key",
        "VRELAY_RETENTION_DAYS: 3",
        "VRELAY_NET_PING_SECS (300) must be below",
        "VRELAY_STORE_WRITE_CONSISTENCY: three needs more copies",
        "VRELAY_ACCESS_MEMBERS_FILE: needed when VRELAY_ACCESS_MODE=team",
        "VRELAY_ACCESS_PUBLIC_URL: needed",
        "kind 9 in both",
    ] {
        assert!(e.contains(needle), "{needle}: {e}");
    }
    // A channel server needs no key; 0 days keeps for ever.
    let mut v = least(&d);
    v.retain(|(k, _)| k != "VRELAY_GATE_APP_KEY_FILE");
    let secret = write(&d, "access.key", &format!("{}\n", "ab".repeat(32)));
    let members = d.join("members.txt").display().to_string();
    let invites = d.join("invites.json").display().to_string();
    let c = Config::load_from(with(
        v,
        &[
            ("VRELAY_ACCESS_MODE", "channel"),
            ("VRELAY_ACCESS_MEMBERS_FILE", &members),
            ("VRELAY_ACCESS_INVITES_FILE", &invites),
            ("VRELAY_ACCESS_SECRET_FILE", &secret),
            ("VRELAY_ACCESS_PUBLIC_URL", "https://relay.example.org"),
            ("VRELAY_RETENTION_DAYS", "0"),
        ],
    ))
    .unwrap();
    assert_eq!(c.access.secret.as_ref().unwrap().expose().len(), 65, "as written, the newline too");
    assert_eq!(c.retention.days, Duration::ZERO);
    assert!(problems(with(least(&d), &[("VRELAY_ACCESS_PUBLIC_URL", "https://relay.example.org/")])).contains("slash"));
}

#[test]
fn the_rules_name_only_parameters() {
    let text = include_str!("rules.rs");
    let mut rest = text;
    while let Some(i) = rest.find("VRELAY_") {
        let name: String = rest[i..].chars().take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_').collect();
        rest = &rest[i + name.len()..];
        if name == "VRELAY_" {
            continue;
        }
        assert!(param(&name).is_some(), "rules.rs names {name}, which is no parameter");
    }
}

#[test]
fn a_secret_comes_from_its_file_only() {
    let d = dir("secret");
    let e = problems(with(least(&d), &[("VRELAY_GATE_PEER_KEY", "plain")]));
    assert!(e.contains("VRELAY_GATE_PEER_KEY (env): a secret is never taken from a variable"), "{e}");
    assert!(!e.contains("plain"), "the value is never told: {e}");
    let file = write(&d, "peer.key", "peer-key");
    let e = problems(with(least(&d), &[("VRELAY_GATE_PEER_KEY", "plain"), ("VRELAY_GATE_PEER_KEY_FILE", &file)]));
    assert!(e.contains("given both as value and as file"), "{e}");
    let e = problems(with(least(&d), &[("VRELAY_GATE_PEER_KEY_FILE", "peer.key")]));
    assert!(e.contains("not an absolute path"), "{e}");
    let empty = write(&d, "empty.key", " \n");
    assert!(problems(with(least(&d), &[("VRELAY_GATE_PEER_KEY_FILE", &empty)])).contains("the file is empty"));

    let c = Config::load_from(with(least(&d), &[("VRELAY_GATE_PEER_KEY_FILE", &file)])).unwrap();
    assert_eq!(c.gate.peer_key.as_ref().unwrap().expose(), "peer-key");
    let debug = format!("{c:?}");
    let print = c.print();
    for shown in [&debug, &print] {
        assert!(!shown.contains("peer-key") && !shown.contains("app-key-0123"), "{shown}");
    }
    assert!(debug.contains("Secret(***)"));
    assert!(print.contains(&format!("VRELAY_GATE_PEER_KEY_FILE={file}  (secret, not shown)")), "{print}");
}

#[test]
fn the_env_file_and_the_environment() {
    let d = dir("file");
    let env_file = write(
        &d,
        "vrelay.env",
        "# a comment\n\nVRELAY_NET_IDLE_SECS=200\nVRELAY_NET_PING_SECS=\"50\"\nVRELAY_LOG_LEVEL='debug'\nOTHER=left alone\n",
    );
    let mut v = least(&d);
    v[0].1 = env_file.clone();
    let c = Config::load_from(with(v.clone(), &[("VRELAY_LOG_LEVEL", "warn")])).unwrap();
    assert_eq!(c.net.idle_secs, Duration::from_secs(200));
    assert_eq!(c.net.ping_secs, Duration::from_secs(50), "quotes taken off");
    assert_eq!(c.log.level, LogLevel::Warn, "the environment over the file");
    assert_eq!(c.source("VRELAY_NET_IDLE_SECS"), Some(Source::File));
    assert_eq!(c.source("VRELAY_LOG_LEVEL"), Some(Source::Env));
    assert_eq!(c.source("VRELAY_NET_HANDSHAKE_SECS"), Some(Source::Default));
    assert_eq!(c.env_file(), (std::path::Path::new(&env_file), true));
    // systemd's EnvironmentFile: the same value in the environment is the file's.
    let c = Config::load_from(with(v.clone(), &[("VRELAY_NET_IDLE_SECS", "200")])).unwrap();
    assert_eq!(c.source("VRELAY_NET_IDLE_SECS"), Some(Source::File));

    let bad = write(&d, "bad.env", "VRELAY_NET_IDLE_SECS=200 # five minutes\nnonsense\nVRELAY_LOG_LEVEL=\"info\nVRELAY_ENV_FILE=/x\nVRELAY_NET_PING_SECS=1\nVRELAY_NET_PING_SECS=2\n");
    v[0].1 = bad.clone();
    let e = problems(v);
    assert!(e.contains(&format!("{bad}:1: VRELAY_NET_IDLE_SECS: a comment after a value")), "{e}");
    assert!(e.contains(&format!("{bad}:2: not KEY=value")), "{e}");
    assert!(e.contains(&format!("{bad}:3: VRELAY_LOG_LEVEL: the quote is not closed")), "{e}");
    assert!(e.contains("VRELAY_ENV_FILE (") && e.contains("read from the environment only"), "{e}");
    assert!(e.contains(&format!("{bad}:6: VRELAY_NET_PING_SECS again (line 5 before)")), "{e}");
}

#[test]
fn a_reload_takes_what_it_may() {
    let d = dir("reload");
    let env_file = write(&d, "vrelay.env", "VRELAY_NET_IDLE_SECS=200\nVRELAY_STORE_KEYSPACE=one\n");
    let mut v = least(&d);
    v[0].1 = env_file.clone();
    // As systemd starts it: the file is in the environment too.
    let v = with(v, &[("VRELAY_NET_IDLE_SECS", "200"), ("VRELAY_STORE_KEYSPACE", "one")]);
    let live = Live::new(Config::load_from(v.clone()).unwrap());
    let mut rx = live.subscribe();
    let changes = live.reload_from(v.clone()).unwrap();
    assert!(changes.applied.is_empty() && changes.needs_restart.is_empty(), "nothing changed");
    assert!(!rx.has_changed().unwrap());

    std::fs::write(&env_file, "VRELAY_NET_IDLE_SECS=100\nVRELAY_STORE_KEYSPACE=two\nVRELAY_LOG_LEVEL=debug\n").unwrap();
    let changes = live.reload_from(v.clone()).unwrap();
    let names = |ps: &[&Param]| ps.iter().map(|p| p.env()).collect::<Vec<_>>();
    assert_eq!(names(&changes.applied), ["VRELAY_NET_IDLE_SECS", "VRELAY_LOG_LEVEL"]);
    assert_eq!(names(&changes.needs_restart), ["VRELAY_STORE_KEYSPACE"]);
    assert!(rx.has_changed().unwrap());
    let now = rx.borrow_and_update().clone();
    assert_eq!(now.net.idle_secs, Duration::from_secs(100), "followed the file");
    assert_eq!(now.log.level, LogLevel::Debug);
    assert_eq!(now.store.keyspace, "one", "kept until a restart");
    assert_eq!(changes.lines()[2], "VRELAY_STORE_KEYSPACE: changed, takes a restart");

    std::fs::write(&env_file, "VRELAY_NET_IDLE_SECS=nope\n").unwrap();
    assert!(live.reload_from(v).is_err());
    assert_eq!(live.get().net.idle_secs, Duration::from_secs(100), "a bad reload takes nothing");
}

#[test]
fn print_tells_where_each_value_came_from() {
    let d = dir("print");
    let c = Config::load_from(with(least(&d), &[("VRELAY_NET_IDLE_SECS", "120")])).unwrap();
    let p = c.print();
    let line = |name: &str| p.lines().find(|l| l.starts_with(&format!("{name}="))).unwrap().to_string();
    let idle = line("VRELAY_NET_IDLE_SECS");
    assert!(idle.starts_with("VRELAY_NET_IDLE_SECS=120 ") && idle.contains(" env ") && idle.ends_with('R'), "{idle}");
    let ks = line("VRELAY_STORE_KEYSPACE");
    assert!(ks.contains(" default") && !ks.ends_with('R'), "{ks}");
    assert_eq!(p.lines().filter(|l| l.starts_with("VRELAY_")).count(), params().count());
}

#[test]
fn the_types() {
    use crate::types::{Cidr as C, HostPort as H, List, PubKey};
    // NIP-19's example.
    assert_eq!(
        PubKey::parse("npub10elfcs4fr0l0r8af98jlmgdh9c8tcxjvz9qkw038js35mp4dma8qzvjptg").unwrap(),
        "7e7e9c42a91bfef19fa929e5fda1b72e0ebc1a4c1141673e2794234d86addf4e"
    );
    assert!(PubKey::parse("npub10elfcs4fr0l0r8af98jlmgdh9c8tcxjvz9qkw038js35mp4dma8qzvjptq").is_err(), "a bad checksum");
    assert_eq!(PubKey::parse(&"AB".repeat(32)).unwrap(), "ab".repeat(32));
    let n = C::parse("10.0.0.0/8").unwrap();
    assert!(n.contains("10.1.2.3".parse().unwrap()) && !n.contains("11.0.0.1".parse().unwrap()));
    assert!(n.contains("::ffff:10.0.0.1".parse().unwrap()), "a mapped address");
    assert!(C::parse("10.0.0.1/8").is_err(), "bits past the prefix");
    assert!(C::parse("::/0").unwrap().contains("2001:db8::1".parse().unwrap()));
    assert_eq!(H::parse("[::1]:9042").unwrap().to_string(), "[::1]:9042");
    assert_eq!(H::parse("cassandra:9042").unwrap(), H { host: "cassandra".into(), port: 9042 });
    assert!(H::parse("cassandra").is_err());
    assert_eq!(List::<crate::types::EventKind>::parse(" 1, 2 ,").unwrap(), [1, 2]);
    assert!(List::<crate::types::EventKind>::parse("70000").is_err());
    assert_eq!(crate::rules::near("VRELAY_NET_IDLE", &["VRELAY_NET_IDLE_SECS".into()]).as_deref(), Some("VRELAY_NET_IDLE_SECS"));
}

#[test]
fn each_mode_checks_what_it_reads() {
    // A writer's env file: no name of the relay, a key file that is not on
    // this machine, a bad value of a setting of serve.
    let d = dir("mode");
    let vars = vec![
        ("VRELAY_ENV_FILE".to_string(), d.join("none.env").display().to_string()),
        ("VRELAY_GATE_APP_KEY_FILE".to_string(), d.join("not-here.key").display().to_string()),
        ("VRELAY_NET_IDLE_SECS".to_string(), "never".to_string()),
        ("VRELAY_STORE_NODES".to_string(), "10.0.0.5:9042".to_string()),
    ];
    let all = Config::load_from(vars.clone()).unwrap_err().to_string();
    assert!(all.contains("not-here.key") && all.contains("VRELAY_NET_IDLE_SECS"), "{all}");
    for mode in [Mode::Write, Mode::Migrate, Mode::Import] {
        let c = Config::load_from_for(mode, vars.clone()).unwrap_or_else(|p| panic!("{mode:?}: {p}"));
        assert_eq!(c.mode(), mode);
        assert_eq!(c.store.nodes.len(), 1);
        assert!(c.gate.app_key.is_none(), "a secret of serve is not read by {mode:?}");
        assert_eq!(c.net.idle_secs, Duration::from_secs(300), "the default where the value does not read");
    }
    let serve = Config::load_from_for(Mode::Serve, vec![vars[0].clone(), vars[3].clone()]).unwrap_err().to_string();
    assert!(serve.contains("VRELAY_AUTH_RELAY_HOSTS"), "{serve}");
    // What the writer reads is still checked, and a name nobody knows too.
    let bad = with(vars.clone(), &[("VRELAY_STORE_PAGE_SIZE", "0"), ("VRELAY_STORE_NODEZ", "x")]);
    let write = Config::load_from_for(Mode::Write, bad).unwrap_err().to_string();
    assert!(write.contains("VRELAY_STORE_PAGE_SIZE") && write.contains("VRELAY_STORE_NODEZ"), "{write}");
    assert!(!write.contains("VRELAY_AUTH_RELAY_HOSTS"), "{write}");
}

#[test]
fn the_access_mode_reads_the_access_files_alone() {
    // `vrelay access` as root or as the relay's user on a server: no name
    // of the relay, no key of the gate, no store; the access files checked.
    let d = dir("access-mode");
    std::fs::write(d.join("access.key"), "k".repeat(32)).unwrap();
    let vars = vec![
        ("VRELAY_ENV_FILE".to_string(), d.join("none.env").display().to_string()),
        ("VRELAY_GATE_APP_KEY_FILE".to_string(), d.join("not-here.key").display().to_string()),
        ("VRELAY_ACCESS_MODE".to_string(), "team".to_string()),
    ];
    let e = Config::load_from_for(Mode::Access, vars.clone()).unwrap_err().to_string();
    for name in ["VRELAY_ACCESS_MEMBERS_FILE", "VRELAY_ACCESS_INVITES_FILE", "VRELAY_ACCESS_SECRET_FILE", "VRELAY_ACCESS_PUBLIC_URL"] {
        assert!(e.contains(&format!("{name}: needed when VRELAY_ACCESS_MODE=team")), "{name}: {e}");
    }
    assert!(!e.contains("not-here.key") && !e.contains("VRELAY_AUTH_RELAY_HOSTS"), "{e}");
    let files = [
        ("VRELAY_ACCESS_MEMBERS_FILE", d.join("members.txt").display().to_string()),
        ("VRELAY_ACCESS_INVITES_FILE", d.join("invites.json").display().to_string()),
        ("VRELAY_ACCESS_SECRET_FILE", d.join("access.key").display().to_string()),
        ("VRELAY_ACCESS_PUBLIC_URL", "https://relay.example.org".to_string()),
    ];
    let files: Vec<(&str, &str)> = files.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let c = Config::load_from_for(Mode::Access, with(vars.clone(), &files)).unwrap_or_else(|p| panic!("{p}"));
    assert_eq!((c.mode(), c.access.mode.as_str()), (Mode::Access, "team"));
    assert!(c.access.secret.is_some() && c.gate.app_key.is_none());
    assert_eq!(Mode::parse("access"), Some(Mode::Access));
    // A secret too short is refused here too.
    std::fs::write(d.join("access.key"), "short").unwrap();
    let e = Config::load_from_for(Mode::Access, with(vars, &files)).unwrap_err().to_string();
    assert!(e.contains("at least 32 bytes"), "{e}");
}

#[test]
fn the_datacenter_of_the_compose_stack() {
    let d = dir("dc");
    let c = Config::load_from(least(&d)).unwrap();
    assert_eq!(c.store.local_dc, "dc1");
}

#[test]
fn the_copies_of_each_datacenter() {
    use crate::types::DcFactors;
    let d = dir("replication");
    // One datacenter: the old setting alone, as before.
    let c = Config::load_from(with(least(&d), &[("VRELAY_STORE_LOCAL_DC", "eu"), ("VRELAY_STORE_REPLICATION_FACTOR", "3")])).unwrap();
    assert_eq!(c.store.datacenters(), [("eu".to_string(), 3)]);
    assert_eq!(c.store.local_copies(), 3);
    // Two: the map, the factor left at its default.
    let two = with(least(&d), &[("VRELAY_STORE_LOCAL_DC", "us"), ("VRELAY_STORE_REPLICATION", "eu:1, us:3")]);
    let c = Config::load_from(two.clone()).unwrap();
    assert_eq!(c.store.datacenters(), [("eu".to_string(), 1), ("us".to_string(), 3)]);
    assert_eq!(c.store.local_copies(), 3);
    assert_eq!(DcFactors::show(&c.store.replication), "eu:1,us:3");
    // Both given: they agree, or neither wins.
    assert!(Config::load_from(with(two.clone(), &[("VRELAY_STORE_REPLICATION_FACTOR", "3")])).is_ok());
    let e = problems(with(two.clone(), &[("VRELAY_STORE_REPLICATION_FACTOR", "1")]));
    assert!(e.contains("VRELAY_STORE_REPLICATION_FACTOR (1) and VRELAY_STORE_REPLICATION (us:3) differ"), "{e}");
    // This datacenter must be among them, every factor in range.
    let e = problems(with(least(&d), &[("VRELAY_STORE_LOCAL_DC", "ap"), ("VRELAY_STORE_REPLICATION", "eu:1,us:16")]));
    assert!(e.contains("no ap (VRELAY_STORE_LOCAL_DC)") && e.contains("us:16, copies out of range, 1..=15"), "{e}");
    // More than one datacenter: local levels only, reads and writes.
    let e = problems(with(two.clone(), &[("VRELAY_STORE_WRITE_CONSISTENCY", "each_quorum"), ("VRELAY_STORE_READ_CONSISTENCY", "quorum")]));
    for name in ["VRELAY_STORE_WRITE_CONSISTENCY: each_quorum with more than one", "VRELAY_STORE_READ_CONSISTENCY: quorum with more than one"] {
        assert!(e.contains(name), "{name}: {e}");
    }
    assert!(Config::load_from(with(two, &[("VRELAY_STORE_READ_CONSISTENCY", "local_one")])).is_ok());
    // One datacenter named in the map: any level its copies allow.
    assert!(Config::load_from(with(least(&d), &[("VRELAY_STORE_LOCAL_DC", "eu"), ("VRELAY_STORE_REPLICATION", "eu:3"), ("VRELAY_STORE_READ_CONSISTENCY", "quorum")])).is_ok());
    // The text.
    assert!(DcFactors::parse("eu").is_err() && DcFactors::parse("eu:x").is_err() && DcFactors::parse("eu:1,eu:2").is_err());
    assert!(DcFactors::parse("e u:1").is_err() && DcFactors::parse("'eu':1").is_err());
    assert_eq!(DcFactors::parse(" ").unwrap(), []);
}

/// The wider tier of an IPv6 net holds its address: an answer share or a
/// share of keys of the net below the address's is refused (IPv4 has no
/// net tier: its address's share is its whole).
#[test]
fn the_net_shares_hold_the_address_shares() {
    let d = dir("net-shares");
    let p = problems(with(least(&d), &[("VRELAY_SUBS_ANSWER_ADDR_BYTES", "33554432"), ("VRELAY_SUBS_ANSWER_NET_BYTES", "16777216")]));
    assert!(p.contains("VRELAY_SUBS_ANSWER_NET_BYTES is below VRELAY_SUBS_ANSWER_ADDR_BYTES"), "{p}");
    let p = problems(with(least(&d), &[("VRELAY_SUBS_MAX_KEYS_PER_ADDR", "500000")]));
    assert!(p.contains("VRELAY_SUBS_MAX_KEYS_PER_NET is below VRELAY_SUBS_MAX_KEYS_PER_ADDR"), "{p}");
    assert!(Config::load_from(with(least(&d), &[("VRELAY_SUBS_ANSWER_ADDR_BYTES", "134217728")])).is_ok(), "equal is enough");
}

/// The term counts from `created_at`, and for a backdated kind from that
/// plus its allowance: seven days are seven days of real time for a gift
/// wrap its author dated two days back. A clock ahead stretches nothing.
#[test]
fn the_term_of_a_backdated_kind_counts_its_allowance() {
    const DAY: u64 = 86_400;
    let d = dir("term");
    let c = Config::load_from(with(least(&d), &[("VRELAY_RETENTION_DAYS", "7")])).unwrap();
    let term = Term::of(&c);
    assert_eq!((term.kinds.as_slice(), term.backdated_kinds.as_slice()), (&[1059, 9][..], &[1059][..]));
    let now = 1_800_000_000;
    assert_eq!(term.end(1059, now - 2 * DAY, now), Some(now + 7 * DAY), "dated two days back: seven days from now");
    assert_eq!(term.end(1059, now, now), Some(now + 9 * DAY), "not dated back: the allowance on top");
    assert_eq!(term.end(9, now - 2 * DAY, now), Some(now + 5 * DAY), "a kind not dated back: from created_at");
    assert_eq!(term.end(1059, now + 30 * DAY, now), Some(now + 9 * DAY), "a clock ahead counts as now");
    assert_eq!(term.end(9, now + 30 * DAY, now), Some(now + 7 * DAY));
    assert_eq!(term.end(1, now - 400 * DAY, now), None, "a kind outside the term");
    assert!(term.past(9, now - 7 * DAY, now) && !term.past(9, now - 7 * DAY + 1, now));
    assert!(term.past(1059, now - 9 * DAY, now) && !term.past(1059, now - 9 * DAY + 1, now));
    assert!(!term.past(1, 0, now));
    let forever = Term { keep: Duration::ZERO, ..term };
    assert_eq!(forever.end(1059, 0, now), None);
    assert!(!forever.past(9, 0, now));
}
