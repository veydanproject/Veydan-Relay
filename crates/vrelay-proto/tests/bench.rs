// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The hot path, timed: ns per operation on the machine that runs it.
//! `cargo test --release -p vrelay-proto --test bench -- --ignored --nocapture`

use std::hint::black_box;
use std::time::Instant;

use bytes::Bytes;
use nostr::prelude as n;
use nostr::prelude::FinalizeEvent;
use vrelay_proto::{ClientMsg, Filter, FilterLimits, MsgLimits, RelayMsg};

const ML: MsgLimits = MsgLimits::unbounded(64, FilterLimits { max_tag_names: 3 });

fn time(name: &str, n: u32, mut f: impl FnMut()) -> f64 {
    for _ in 0..n / 10 {
        f();
    }
    let start = Instant::now();
    for _ in 0..n {
        f();
    }
    let ns = start.elapsed().as_nanos() as f64 / f64::from(n);
    println!("{name:<44} {ns:>9.0} ns");
    ns
}

#[test]
#[ignore = "a benchmark: run it with --release --ignored --nocapture"]
fn bench_the_hot_path() {
    let keys = n::Keys::generate();
    let me = n::Keys::generate().public_key().to_hex();
    // A wrap as the app sends it: about 1.5 KB of frame.
    let content = "Aq".repeat(640) + "==";
    let tags = [n::Tag::parse(["p", me.as_str()]).unwrap(), n::Tag::parse(["expiration", "1900000000"]).unwrap()];
    let ev = n::EventBuilder::new(n::Kind::from(1059), content).tags(tags).finalize(&keys).unwrap();
    let text = format!("[\"EVENT\",{}]", ev.as_json());
    println!("frame: {} bytes", text.len());
    let frame = Bytes::from(text.clone());

    time("parse EVENT frame, shared bytes", 200_000, || {
        black_box(ClientMsg::parse_bytes(black_box(frame.clone()), &ML).unwrap());
    });
    time("parse EVENT frame, &str (one copy)", 200_000, || {
        black_box(ClientMsg::parse(black_box(&text), &ML).unwrap());
    });
    let ej = ev.as_json();
    time("nostr: Event::from_json (reference)", 200_000, || {
        black_box(n::Event::from_json(black_box(&ej)).unwrap());
    });

    let ClientMsg::Event(e) = ClientMsg::parse(&text, &ML).unwrap() else { panic!() };
    time("verify id", 200_000, || {
        assert!(black_box(&e).verify_id());
    });
    time("verify signature (secp256k1 directly)", 20_000, || {
        assert!(black_box(&e).verify_sig());
    });
    time("nostr: verify_signature (built Event)", 20_000, || {
        assert!(black_box(&ev).verify_signature());
    });
    time("nostr: verify id + signature (built Event)", 20_000, || {
        assert!(black_box(&ev).verify().is_ok());
    });

    let fl = FilterLimits { max_tag_names: 3 };
    let mine = Filter::from_value(&serde_json::json!({"kinds": [1059, 21059], "#p": [me], "since": 1}), &fl).unwrap();
    let theirs = Filter::from_value(&serde_json::json!({"kinds": [1059, 21059], "#p": ["b".repeat(64)]}), &fl).unwrap();
    time("match #p filter (a match)", 2_000_000, || {
        assert!(black_box(&mine).matches(black_box(&e)));
    });
    time("match #p filter (no match)", 2_000_000, || {
        assert!(!black_box(&theirs).matches(black_box(&e)));
    });

    let mut buf = Vec::with_capacity(4096);
    time("write EVENT frame into a buffer", 2_000_000, || {
        buf.clear();
        RelayMsg::Event { sub: "dm-live", event: black_box(&e) }.write(&mut buf);
        black_box(&buf);
    });
    time("live keys of the event", 1_000_000, || {
        black_box(black_box(&e).live_keys());
    });
    time("clone Event", 1_000_000, || {
        black_box(black_box(&e).clone());
    });
    let req = serde_json::json!(["REQ", "dm-live", {"kinds": [1059, 21059], "#p": [me], "since": 1}]).to_string();
    time("parse REQ frame (one #p filter)", 200_000, || {
        black_box(ClientMsg::parse(black_box(&req), &ML).unwrap());
    });
}

/// `"0":0,"1":0,…` up to `bytes`.
fn keys_up_to(bytes: usize) -> String {
    let mut s = String::new();
    let mut i = 0;
    while s.len() < bytes {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&format!("\"{i}\":0"));
        i += 1;
    }
    s
}

#[test]
#[ignore = "a benchmark: run it with --release --ignored --nocapture"]
fn bench_the_worst_frames() {
    // The defaults of the frame and of the event (spec/config.md).
    let ml = MsgLimits {
        lists: vrelay_proto::ListLimits { max_ids: 1000, max_authors: 2000, max_kinds: 64, max_tag_values: 2000, max_product: 10_000 },
        max_event_frame_bytes: 131_072 + 1024,
        ..ML
    };
    let me = "a".repeat(64);
    let frames = [
        // The review's: 29 600 keys of 256 KiB, before 0.5 s of a core.
        ("EVENT of 256 KiB of keys (unread)", format!("[\"EVENT\",{{{}}}]", keys_up_to(262_000))),
        ("EVENT of 132 KiB of keys", format!("[\"EVENT\",{{{}}}]", keys_up_to(132_000))),
        ("EVENT, an unknown field of 132 KiB of keys", format!("[\"EVENT\",{{\"x\":{{{}}}}}]", keys_up_to(132_000))),
        ("REQ, an object of 256 KiB of keys", format!("[\"REQ\",\"s\",{{\"x\":{{{}}}}}]", keys_up_to(262_000))),
        ("REQ, 65 000 values of #d (over the limit)", format!("[\"REQ\",\"s\",{{\"#d\":[{}]}}]", vec!["\"a\""; 65_000].join(","))),
        ("REQ, 2 000 authors (at the limit)", format!("[\"REQ\",\"s\",{{\"authors\":[{}]}}]", vec![format!("\"{me}\""); 2000].join(","))),
    ];
    for (name, f) in &frames {
        assert!(f.len() <= 262_144, "{name}: {} bytes", f.len());
        let ns = time(name, 50, || {
            black_box(ClientMsg::parse(black_box(f), &ml).ok());
        });
        // A few milliseconds, with room for a slow machine.
        assert!(ns < 10e6, "{name}: {ns} ns");
    }
    let tags: Vec<String> = (0..2000).map(|i| format!("[\"t\",\"{i}\"]")).collect();
    let ev = format!(
        "{{\"id\":\"{me}\",\"pubkey\":\"{me}\",\"created_at\":1,\"kind\":1,\"tags\":[{}],\"content\":\"\",\"sig\":\"{}\"}}",
        tags.join(","),
        "b".repeat(128)
    );
    let e = vrelay_proto::Event::parse(&ev).unwrap();
    let ns = time("live keys of an event of 2 000 tags", 200, || {
        black_box(black_box(&e).live_keys());
    });
    assert!(ns < 10e6, "{ns} ns");
}
