// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! `vrelay access`, the program itself, beside a running `serve` on the
//! store and the bus in memory, on the files of a team as vguard left them:
//! a member added by the command is admitted by the running relay without a
//! restart (on SIGHUP's look at the files, and on the timer's), a code made
//! by vguard is taken by the relay's join and then listed by the command as
//! used, and joins over the API while the command makes invites and
//! members lose nothing of either.
//!
//! With `VRELAY_TEST_VGUARD` naming a vguard binary, the files the command
//! and the relay wrote are read back by vguard's own command line.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use nostr::prelude::*;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use vrelay::{Relay, Serve};
use vrelay_bus::memory::MemoryBus;
use vrelay_bus::{Bus, Settings as BusSettings};
use vrelay_config::{Config, Live};
use vrelay_store::memory::MemoryStore;
use vrelay_store::Store;

const HOST: &str = "relay.test";
const PUBLIC_URL: &str = "https://relay.test";
const WAIT: Duration = Duration::from_secs(5);
const API: &str = "/.well-known/veydan-access/v1";
/// The secret of the codes vguard 0.7.1 made below (src/access.rs has the
/// same fixture): `openssl rand -hex 32` and its newline, as the kit lays it.
const SECRET: &str = "3f1c0a9e8b7d6c5f4e3d2c1b0a99887766554433221100ffeeddccbbaa998877\n";
/// Codes of `vguard access invite`, with that secret, and their ids.
const VGUARD_CODES: [(&str, &str); 2] = [("ca00c5e3cb5ae55e", "vi1.ca00c5e3cb5ae55e.d6afbf024912706d"), ("5bbe22dd92497035", "vi1.5bbe22dd92497035.b393288532228a06")];

fn now() -> u64 {
    Timestamp::now().as_secs()
}

/// A folder of the access files as vguard keeps them: the secret, an empty
/// members file, the two invites of vguard (good for a week from now: the
/// mac of a code is over its id alone).
fn vguard_folder() -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!("vrelay-access-it-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("access.key"), SECRET).unwrap();
    std::fs::write(d.join("members.txt"), "").unwrap();
    let (made, until) = (now(), now() + 7 * 86_400);
    let list: Vec<Value> = VGUARD_CODES
        .iter()
        .map(|(id, _)| json!({"id": id, "label": "", "uses_left": 1, "expires_at": until, "created_at": made}))
        .collect();
    let mut text = serde_json::to_vec_pretty(&list).unwrap();
    text.push(b'\n');
    std::fs::write(d.join("invites.json"), text).unwrap();
    std::fs::write(d.join("app.key"), "app-key-of-the-tests").unwrap();
    d
}

/// The settings of the command: the access files alone.
fn access_env(d: &Path) -> Vec<(String, String)> {
    [
        ("VRELAY_ENV_FILE", d.join("none.env").display().to_string()),
        ("VRELAY_ACCESS_MODE", "team".into()),
        ("VRELAY_ACCESS_MEMBERS_FILE", d.join("members.txt").display().to_string()),
        ("VRELAY_ACCESS_INVITES_FILE", d.join("invites.json").display().to_string()),
        ("VRELAY_ACCESS_SECRET_FILE", d.join("access.key").display().to_string()),
        ("VRELAY_ACCESS_PUBLIC_URL", PUBLIC_URL.into()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

/// `vrelay access …` as a child: its exit code and stdout lines.
fn vrelay(env: &[(String, String)], args: &[&str]) -> (i32, Vec<String>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_vrelay"))
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)))
        .args(args)
        .output()
        .expect("vrelay runs");
    let lines = String::from_utf8(out.stdout).unwrap().lines().map(str::to_string).collect();
    (out.status.code().unwrap_or(-1), lines, String::from_utf8_lossy(&out.stderr).into_owned())
}

fn ok(env: &[(String, String)], args: &[&str]) -> Vec<String> {
    let (code, lines, err) = vrelay(env, args);
    assert_eq!(code, 0, "{args:?}: {err}");
    lines
}

struct Running {
    addr: SocketAddr,
    relay: Arc<Relay>,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = self.task.await;
    }
}

/// `serve` of a team on the files of `d`, its admin `admin`.
async fn start(d: &Path, admin: &Keys, more: &[(&str, &str)]) -> Running {
    let mut vars = access_env(d);
    vars.extend(
        [
            ("VRELAY_NET_LISTEN", "127.0.0.1:0".to_string()),
            ("VRELAY_NET_HTTP_LISTEN", "127.0.0.2:0".into()),
            ("VRELAY_STATS_LISTEN", String::new()),
            ("VRELAY_GATE_APP_KEY_FILE", d.join("app.key").display().to_string()),
            ("VRELAY_AUTH_RELAY_HOSTS", HOST.into()),
            ("VRELAY_ACCESS_ADMINS", admin.public_key().to_hex()),
            ("VRELAY_ACCESS_JOINS_PER_MIN", "100000".into()),
            ("VRELAY_ACCESS_API_AUTH_PER_MIN", "100000".into()),
            ("VRELAY_BUS_PARTITIONS", "4".into()),
            ("VRELAY_SUBS_SHARDS", "16".into()),
            ("VRELAY_PRESENCE_SHARDS", "4".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v)),
    );
    for (k, v) in more {
        vars.retain(|(n, _)| n != k);
        vars.push((k.to_string(), v.to_string()));
    }
    let config = Config::load_from(vars).expect("the settings of the test");
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let bus: Arc<dyn Bus> = Arc::new(MemoryBus::new(&BusSettings::from_config(&config)));
    let serve = Serve::bind(Arc::new(Live::new(config)), store, bus).await.expect("bound");
    let (addr, relay) = (serve.ws_addrs()[0], serve.relay());
    let (stop, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        serve
            .run(async move {
                let _ = rx.await;
            })
            .await;
    });
    Running { addr, relay, stop: Some(stop), task }
}

/// A NIP-98 header for one request: each its own event.
fn nip98(keys: &Keys, method: &str, path: &str, body: &[u8]) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let mut tags = vec![Tag::parse(["u", &format!("{PUBLIC_URL}{path}")]).unwrap(), Tag::parse(["method", method]).unwrap()];
    if !body.is_empty() {
        tags.push(Tag::parse(["payload", &vrelay_policy::nip98::sha256_hex(body)]).unwrap());
    }
    let ev = EventBuilder::new(Kind::from(27235), N.fetch_add(1, Ordering::Relaxed).to_string()).tags(tags).finalize(keys).unwrap();
    format!("Nostr {}", STANDARD.encode(serde_json::to_vec(&ev).unwrap()))
}

/// One signed request of the access API: the status and the JSON.
async fn api(addr: SocketAddr, keys: &Keys, method: &str, rest: &str, body: &str) -> (u16, Value) {
    let path = format!("{API}/{rest}");
    let auth = nip98(keys, method, &path, body.as_bytes());
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {HOST}\r\nConnection: close\r\nAuthorization: {auth}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut all = Vec::new();
    let _ = tokio::time::timeout(WAIT, s.read_to_end(&mut all)).await;
    let end = all.windows(4).position(|w| w == b"\r\n\r\n").map_or(all.len(), |p| p + 4);
    let head = String::from_utf8_lossy(&all[..end]).into_owned();
    let status = head.split(' ').nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    (status, serde_json::from_slice(&all[end..]).unwrap_or(Value::Null))
}

async fn member(addr: SocketAddr, keys: &Keys) -> bool {
    let (status, v) = api(addr, keys, "GET", "me", "").await;
    assert_eq!(status, 200, "{v}");
    v["member"].as_bool().unwrap()
}

/// The command's `invite list`: id → uses left.
fn uses_left(env: &[(String, String)]) -> std::collections::BTreeMap<String, u32> {
    ok(env, &["access", "invite", "list"])
        .iter()
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            assert_eq!(f.len(), 5, "{l}");
            (f[0].to_string(), f[1].parse().unwrap())
        })
        .collect()
}

/// A member added by the command is admitted at SIGHUP's look at the files
/// (`refresh_lists`, what the handler of SIGHUP calls), long before the
/// timer's; removed, refused again. A vguard code joins over the API and
/// the command lists it used; a code revoked by the command is refused.
#[tokio::test]
async fn the_relay_sees_what_the_command_did() {
    let d = vguard_folder();
    let env = access_env(&d);
    let admin = Keys::generate();
    let r = start(&d, &admin, &[("VRELAY_POLICY_REREAD_SECS", "3600")]).await;
    assert_eq!(ok(&env, &["access", "mode"]), ["team"]);
    assert_eq!(ok(&env, &["mode"]), ["team"], "the old word");

    let k = Keys::generate();
    assert!(!member(r.addr, &k).await);
    let npub = k.public_key().to_bech32().unwrap();
    assert_eq!(ok(&env, &["access", "members", "add", &npub]), [k.public_key().to_hex()]);
    assert!(!member(r.addr, &k).await, "not before the files are looked at");
    r.relay.refresh_lists();
    assert!(member(r.addr, &k).await, "admitted without a restart");
    assert_eq!(ok(&env, &["access", "members", "list"]), [k.public_key().to_hex()]);
    ok(&env, &["access", "members", "remove", &k.public_key().to_hex()]);
    r.relay.refresh_lists();
    assert!(!member(r.addr, &k).await, "removed");

    // A code vguard made: the relay's join takes it, the command sees it used.
    let (id, code) = VGUARD_CODES[0];
    let joiner = Keys::generate();
    let body = format!(r#"{{"invite":"{code}"}}"#);
    assert_eq!(api(r.addr, &joiner, "POST", "join", &body).await, (200, json!({"member": true})));
    assert_eq!(uses_left(&env)[id], 0);
    assert_eq!(ok(&env, &["access", "members", "list"]), [joiner.public_key().to_hex()]);
    assert_eq!(api(r.addr, &Keys::generate(), "POST", "join", &body).await, (401, json!({"error": "invite_used"})));

    // Revoked by the command: the relay refuses the code at once.
    let (id, code) = VGUARD_CODES[1];
    assert_eq!(ok(&env, &["access", "invite", "revoke", id]), [format!("revoked {id}")]);
    let body = format!(r#"{{"invite":"{code}"}}"#);
    assert_eq!(api(r.addr, &Keys::generate(), "POST", "join", &body).await, (401, json!({"error": "invite_invalid"})));
    let (code, _, err) = vrelay(&env, &["access", "invite", "revoke", id]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains(&format!("no invite {id}")), "{err}");

    // A code of the command: the relay's join takes it; the admin lists it.
    let code = ok(&env, &["access", "invite", "--uses", "2", "--days", "1", "--label", "first"]);
    assert_eq!(code.len(), 1);
    let id = code[0].split('.').nth(1).unwrap().to_string();
    assert_eq!(api(r.addr, &Keys::generate(), "POST", "join", &format!(r#"{{"invite":"{}"}}"#, code[0])).await, (200, json!({"member": true})));
    let (status, listed) = api(r.addr, &admin, "GET", "invites", "").await;
    assert_eq!(status, 200);
    let mine = listed.as_array().unwrap().iter().find(|i| i["id"] == id.as_str()).cloned().unwrap();
    assert_eq!((mine["uses_left"].as_u64(), mine["label"].as_str()), (Some(1), Some("first")));
    r.stop().await;

    vguard_reads_it(&d);
    let _ = std::fs::remove_dir_all(&d);
}

/// The timer's look: with `POLICY_REREAD_SECS=1`, a member added by the
/// command is admitted within seconds, no signal sent.
#[tokio::test]
async fn the_timer_reads_the_members_again() {
    let d = vguard_folder();
    let env = access_env(&d);
    let r = start(&d, &Keys::generate(), &[("VRELAY_POLICY_REREAD_SECS", "1")]).await;
    let k = Keys::generate();
    assert!(!member(r.addr, &k).await);
    ok(&env, &["access", "members", "add", &k.public_key().to_hex()]);
    let until = std::time::Instant::now() + WAIT;
    while !member(r.addr, &k).await {
        assert!(std::time::Instant::now() < until, "not admitted in {WAIT:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    r.stop().await;
    let _ = std::fs::remove_dir_all(&d);
}

/// Joins over the API at the same time as the command makes invites and
/// adds members: every use is counted once, nothing written is lost.
#[tokio::test]
async fn joins_and_the_command_at_once_lose_nothing() {
    const JOINS: usize = 8;
    let d = vguard_folder();
    let env = access_env(&d);
    let r = start(&d, &Keys::generate(), &[("VRELAY_POLICY_REREAD_SECS", "3600")]).await;
    let code = ok(&env, &["access", "invite", "--uses", &JOINS.to_string()]).remove(0);
    let shared = code.split('.').nth(1).unwrap().to_string();
    let joiners: Vec<Keys> = (0..JOINS).map(|_| Keys::generate()).collect();
    let added: Vec<Keys> = (0..JOINS).map(|_| Keys::generate()).collect();
    let cmd_env = env.clone();
    let cmd_keys: Vec<String> = added.iter().map(|k| k.public_key().to_hex()).collect();
    let command = tokio::task::spawn_blocking(move || {
        let mut made = Vec::new();
        for k in &cmd_keys {
            made.push(ok(&cmd_env, &["access", "invite", "new", "--label", "while joining"]).remove(0));
            ok(&cmd_env, &["access", "members", "add", k]);
            ok(&cmd_env, &["access", "invite", "list"]);
        }
        made
    });
    let mut joins = Vec::new();
    for k in joiners.clone() {
        let body = format!(r#"{{"invite":"{code}"}}"#);
        let addr = r.addr;
        joins.push(tokio::spawn(async move { api(addr, &k, "POST", "join", &body).await }));
    }
    for j in joins {
        assert_eq!(j.await.unwrap(), (200, json!({"member": true})));
    }
    let made = command.await.unwrap();
    let left = uses_left(&env);
    assert_eq!(left[&shared], 0, "every use counted once");
    for code in &made {
        assert_eq!(left[code.split('.').nth(1).unwrap()], 1, "an invite of the command kept");
    }
    let members = ok(&env, &["access", "members", "list"]);
    for k in joiners.iter().chain(&added) {
        assert!(members.contains(&k.public_key().to_hex()), "{} lost", k.public_key());
    }
    assert_eq!(members.len(), 2 * JOINS);
    r.relay.refresh_lists();
    for k in joiners.iter().chain(&added) {
        assert!(member(r.addr, k).await);
    }
    r.stop().await;
    let _ = std::fs::remove_dir_all(&d);
}

/// The exit codes of vguard: 2 for an open server and for settings that do
/// not read, 1 for what did not work.
#[test]
fn the_exit_codes() {
    let d = vguard_folder();
    let mut env = access_env(&d);
    let (code, _, err) = vrelay(&env, &["access", "members", "remove", &"ab".repeat(32)]);
    assert_eq!(code, 1, "{err}");
    env.retain(|(k, _)| k != "VRELAY_ACCESS_MODE");
    env.push(("VRELAY_ACCESS_MODE".into(), "open".into()));
    assert_eq!(ok(&env, &["access", "mode"]), ["open"]);
    let (code, _, err) = vrelay(&env, &["access", "invite", "list"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("this server is open"), "{err}");
    env.retain(|(k, _)| k != "VRELAY_ACCESS_MODE" && k != "VRELAY_ACCESS_SECRET_FILE");
    env.push(("VRELAY_ACCESS_MODE".into(), "team".into()));
    let (code, _, err) = vrelay(&env, &["access", "invite", "list"]);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("VRELAY_ACCESS_SECRET_FILE: needed when VRELAY_ACCESS_MODE=team"), "{err}");
    let _ = std::fs::remove_dir_all(&d);
}

/// vguard's own command line on what the command and the relay wrote, when
/// `VRELAY_TEST_VGUARD` names its binary: the same members, the same
/// invites, and a revoke by vguard of an invite the command made.
fn vguard_reads_it(d: &Path) {
    let Ok(vg) = std::env::var("VRELAY_TEST_VGUARD") else {
        eprintln!("VRELAY_TEST_VGUARD not set: vguard's own reading not tried");
        return;
    };
    let env = access_env(d);
    let toml = d.join("vguard.toml");
    let text = format!(
        "relay_hosts = [\"{HOST}\"]\n[access]\nmode = \"team\"\nmembers_file = \"{}\"\nadmins = [\"{}\"]\ninvites_file = \"{}\"\nsecret_file = \"{}\"\nlisten_http = \"127.0.0.1:7779\"\npublic_url = \"{PUBLIC_URL}\"\n",
        d.join("members.txt").display(),
        "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
        d.join("invites.json").display(),
        d.join("access.key").display()
    );
    std::fs::write(&toml, text).unwrap();
    let vguard = |args: &[&str]| {
        let out = Command::new(&vg).args(["access", "--config"]).arg(&toml).args(args).output().expect("vguard runs");
        assert!(out.status.success(), "vguard {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).unwrap().lines().map(str::to_string).collect::<Vec<_>>()
    };
    assert_eq!(vguard(&["members", "list"]), ok(&env, &["access", "members", "list"]));
    assert_eq!(vguard(&["invite", "list"]), ok(&env, &["access", "invite", "list"]));
    // What each makes, the other revokes.
    let mine = ok(&env, &["access", "invite", "new"]).remove(0);
    let id = mine.split('.').nth(1).unwrap();
    assert_eq!(vguard(&["invite", "revoke", id]), [format!("revoked {id}")]);
    let theirs = vguard(&["invite", "--uses", "1", "--days", "1"]).remove(0);
    let id = theirs.split('.').nth(1).unwrap();
    assert_eq!(ok(&env, &["access", "invite", "revoke", id]), [format!("revoked {id}")]);
    let k = Keys::generate().public_key().to_hex();
    vguard(&["members", "add", &k]);
    assert!(ok(&env, &["access", "members", "list"]).contains(&k));
    ok(&env, &["access", "members", "remove", &k]);
    assert!(!vguard(&["members", "list"]).contains(&k));
    eprintln!("vguard {vg}: read and changed the same files");
}
