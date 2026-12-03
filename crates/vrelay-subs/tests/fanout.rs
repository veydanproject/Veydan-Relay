// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The fan-out: the bytes of the protocol crate, one frame per distinct id.

mod common;

use common::*;
use vrelay_proto::RelayMsg;
use vrelay_subs::{fan_out, ConnId, Frame, Index};

#[test]
fn a_frame_is_the_frame_the_protocol_writes() {
    let e = event(&hex(1), &hex(2), 100, 1059, &[tag("p", &hex(3))]);
    for id in ["live", "a\"b\\c", "дом", "\u{1}"] {
        let f = Frame::new(id, &e);
        let want = RelayMsg::Event { sub: id, event: &e }.to_json();
        assert_eq!(&f.bytes()[..], want.as_bytes(), "{id:?}");
        let mut out = Vec::new();
        f.write(&mut out);
        assert_eq!(out, want.as_bytes());
        assert_eq!(f.parts().concat(), want.as_bytes());
        assert_eq!(f.len(), want.len());
        assert_eq!(f.parts()[1].as_ptr(), e.json_bytes().as_ptr(), "the event's text is shared, not copied");
    }
}

#[test]
fn one_frame_per_distinct_id() {
    let index = Index::new(4);
    let me = hex(1);
    let f = || vec![filter(&format!("{{\"#p\":[\"{me}\"]}}"))];
    for c in 0..10 {
        index.add(ConnId(c), sub("live"), f());
    }
    for c in 10..13 {
        index.add(ConnId(c), sub(&format!("own-{c}")), f());
    }
    index.add(ConnId(20), sub("other"), vec![filter(&format!("{{\"#p\":[\"{}\"]}}", hex(2)))]);
    let e = event(&hex(9), &hex(2), 100, 1059, &[tag("p", &me)]);
    let mut got = Vec::new();
    let out = fan_out(&index, &e, |c, frame| got.push((c, frame)));
    assert_eq!(out.recipients, 13);
    assert_eq!(out.frames, 4, "live and the three own ones");
    got.sort_by_key(|(c, _)| *c);
    for (c, frame) in &got {
        let id = if c.0 < 10 { "live".to_string() } else { format!("own-{}", c.0) };
        assert_eq!(&frame.bytes()[..], RelayMsg::Event { sub: &id, event: &e }.to_json().as_bytes());
    }
    // The whole frame of one id is made once and shared.
    assert_eq!(got[0].1.bytes().as_ptr(), got[5].1.bytes().as_ptr());
}
