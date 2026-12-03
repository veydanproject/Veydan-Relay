// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The program itself, as a child: a SIGHUP reads the settings again and
//! never ends `serve` or `write`, also while the store is still waited for
//! (found in a load test: `systemctl kill -s HUP vrelay-write` ended the
//! writer).

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(20);

/// The program in `mode`, its store and bus unreachable: it waits for them
/// for ever. Its lines of the log come by the receiver.
fn start(mode: &str) -> (Child, mpsc::Receiver<String>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_vrelay"))
        .arg(mode)
        .env_clear()
        .envs([
            ("VRELAY_ENV_FILE", "/nonexistent"),
            ("VRELAY_GATE_REQUIRE_KEY", "no"),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
            ("VRELAY_STORE_NODES", "127.0.0.1:1"),
            ("VRELAY_STORE_CONNECT_TIMEOUT_MS", "200"),
            ("VRELAY_BUS_SERVERS", "nats://127.0.0.1:1"),
            ("VRELAY_ADMIN_WRITE_MIGRATES", "false"),
            ("VRELAY_LOG_LEVEL", "info"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the program starts");
    let err = child.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(err).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                return;
            }
        }
    });
    (child, rx)
}

/// Waits for a line of the log that holds `text`.
fn wait_for(lines: &mpsc::Receiver<String>, text: &str) {
    let until = Instant::now() + WAIT;
    while let Some(left) = until.checked_duration_since(Instant::now()) {
        match lines.recv_timeout(left) {
            Ok(line) if line.contains(text) => return,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    panic!("no line of the log with {text:?}");
}

fn hup(child: &Child) {
    let ok = Command::new("kill").args(["-HUP", &child.id().to_string()]).status().expect("kill").success();
    assert!(ok, "the signal is sent");
}

fn survives_hups(mode: &str) {
    let (mut child, lines) = start(mode);
    wait_for(&lines, "the store is not reached");
    for _ in 0..3 {
        hup(&child);
        wait_for(&lines, "SIGHUP: the settings read again");
    }
    // Each SIGHUP was handled (its line came): it lives on.
    assert!(child.try_wait().unwrap().is_none(), "{mode} lives on after its SIGHUPs");
    child.kill().unwrap();
    let _ = child.wait();
}

#[test]
fn write_lives_through_sighup() {
    survives_hups("write");
}

#[test]
fn serve_lives_through_sighup() {
    survives_hups("serve");
}
