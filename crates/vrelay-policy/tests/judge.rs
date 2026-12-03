// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The frames of the cases of the differential run against the stack it
//! replaces through `judge`, against the recorded answers of the old stack,
//! and vguard's proxy tests (Veydan-Guard, crates/vguard/tests/proxy.rs)
//! without the proxy. Each test names its case.

use std::time::Instant;

use bytes::Bytes;
use nostr::prelude::*;
use serde_json::{json, Value};
use vrelay_config::AccessMode;
use vrelay_policy::{judge, Action, Frame, Lists, Role, Session, Settings};
use vrelay_proto::{FilterLimits, MsgLimits};

const NOW: u64 = 1_800_000_000;
const LIMITS: MsgLimits = MsgLimits::unbounded(64, FilterLimits { max_tag_names: 3 });

struct Conn {
    s: Session,
    settings: Settings,
    lists: Lists,
    /// The challenge given, if any.
    challenge: Option<String>,
}

impl Conn {
    fn new(at_open: bool) -> Conn {
        Conn::with(at_open, AccessMode::Open, Lists::none(), Role::Client)
    }

    fn with(at_open: bool, mode: AccessMode, lists: Lists, role: Role) -> Conn {
        let mut settings = Settings::defaults(&["relay.example.org"]);
        settings.challenge_at_open = at_open;
        settings.mode = mode;
        let mut s = Session::new(role, &settings);
        let challenge = match s.connect(&settings, [0x42; 16]) {
            Some(Frame::Auth(c)) => Some(c),
            _ => None,
        };
        Conn { s, settings, lists, challenge }
    }

    fn send(&mut self, frame: &str) -> Action {
        judge(&mut self.s, &self.settings, &self.lists, &Bytes::copy_from_slice(frame.as_bytes()), &LIMITS, NOW, Instant::now())
    }

    /// The frames of a reply, as JSON values.
    fn said(&mut self, frame: &str) -> Vec<Value> {
        match self.send(frame) {
            Action::Reply(r) => r.frames.iter().map(|f| serde_json::from_str(&f.to_json()).unwrap()).collect(),
            other => panic!("{frame}: not a reply but {other:?}"),
        }
    }

    /// The one frame of a reply.
    fn one(&mut self, frame: &str) -> Value {
        let mut said = self.said(frame);
        assert_eq!(said.len(), 1, "{frame}: {said:?}");
        said.remove(0)
    }

    /// What the caller does with a hold that asks for a challenge.
    fn give_challenge(&mut self) {
        let Frame::Auth(c) = self.s.challenge(&self.settings, [0x43; 16]) else { panic!() };
        self.challenge = Some(c);
    }

    fn auth_frame(&self, keys: &Keys) -> String {
        let c = self.challenge.clone().unwrap_or_else(|| "none".into());
        json!(["AUTH", signed(keys, 22242, &[&["challenge", &c], &["relay", "wss://relay.example.org/?key=k"]], "", NOW)]).to_string()
    }
}

fn signed(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> Value {
    let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
    let ev = EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap();
    serde_json::to_value(&ev).unwrap()
}

fn ok(v: &Value) -> (bool, String) {
    assert_eq!(v[0], "OK", "{v}");
    (v[2].as_bool().unwrap(), v[3].as_str().unwrap().to_string())
}

fn is_run(a: &Action) -> bool {
    matches!(a, Action::Run(_))
}

const AUTH_REQUIRED: &str = "auth-required: gift wraps are given to the key that signed in";

/// nip42.wraps-before-auth-held-then-refused: no challenge at open; the
/// first question waits for one, then for the AUTH, then is refused; the
/// next ones at once.
#[test]
fn the_recorded_way_a_challenge_on_the_first_question() {
    let alice = Keys::generate().public_key().to_hex();
    let mut c = Conn::new(false);
    assert_eq!(c.challenge, None, "no challenge at open");
    let dm = json!(["REQ", "dm", {"kinds": [1059], "#p": [alice]}]).to_string();
    assert_eq!(c.send(&dm), Action::Hold { challenge: true });
    c.give_challenge();
    // The wait for the AUTH runs out.
    c.s.wait_over();
    assert_eq!(c.one(&dm), json!(["CLOSED", "dm", AUTH_REQUIRED]));
    assert_eq!(c.one(&json!(["REQ", "dm2", {"kinds": [1059], "#p": [alice]}]).to_string()), json!(["CLOSED", "dm2", AUTH_REQUIRED]));
    assert_eq!(c.one(&json!(["NEG-OPEN", "n", {"kinds": [1059], "#p": [alice]}, "61"]).to_string()), json!(["NEG-ERR", "n", AUTH_REQUIRED]));
    assert_eq!(c.one(&json!(["COUNT", "c", {"kinds": [1059], "#p": [alice]}]).to_string()), json!(["CLOSED", "c", "restricted: COUNT is answered for peers only"]), "a COUNT is a peer's");
}

/// nip42.question-answered-after-auth, nip42.second-key-same-connection,
/// in both ways of the challenge.
#[test]
fn a_question_before_the_auth_is_answered_after_it() {
    for at_open in [false, true] {
        let keys = Keys::generate();
        let me = keys.public_key().to_hex();
        let mut c = Conn::new(at_open);
        assert_eq!(c.challenge.is_some(), at_open);
        let dm = json!(["REQ", "dm", {"kinds": [1059], "#p": [me]}]).to_string();
        assert_eq!(c.send(&dm), Action::Hold { challenge: !at_open });
        if !at_open {
            c.give_challenge();
        }
        // A public question held behind it is answered after it, in order.
        let auth = c.auth_frame(&keys);
        let (taken, text) = ok(&c.one(&auth));
        assert!(taken && text.is_empty());
        c.s.wait_over();
        assert!(is_run(&c.send(&dm)));
        assert!(is_run(&c.send(&json!(["REQ", "dm2", {"kinds": [1059], "#p": [me]}]).to_string())));
        // The same AUTH again: its challenge has signed in once.
        assert_eq!(ok(&c.one(&auth)), (false, "invalid: not the challenge of this connection".to_string()));
        // A second key: the challenge is spent first (the recorded order).
        let other = c.auth_frame(&Keys::generate());
        assert_eq!(ok(&c.one(&other)), (false, "invalid: not the challenge of this connection".to_string()));
        let bob = Keys::generate().public_key().to_hex();
        assert_eq!(c.one(&json!(["REQ", "b", {"kinds": [1059], "#p": [bob]}]).to_string()), json!(["CLOSED", "b", "restricted: gift wraps are given to their own key only"]));
    }
}

/// nip42.auth-before-any-challenge, nip42.auth-wrong-kind,
/// nip42.auth-relay-tag-elsewhere, nip42.auth-not-an-event.
#[test]
fn the_words_of_an_auth() {
    let keys = Keys::generate();
    let mut c = Conn::new(false);
    assert_eq!(ok(&c.one(&c.auth_frame(&keys))), (false, "invalid: not the challenge of this connection".to_string()));
    c.give_challenge();
    let ch = c.challenge.clone().unwrap();
    let wrong_kind = json!(["AUTH", signed(&keys, 1, &[&["challenge", &ch], &["relay", "wss://relay.example.org"]], "", NOW)]);
    assert_eq!(ok(&c.one(&wrong_kind.to_string())), (false, "invalid: an AUTH is of kind 22242".to_string()));
    let elsewhere = json!(["AUTH", signed(&keys, 22242, &[&["challenge", &ch], &["relay", "wss://elsewhere.example"]], "", NOW)]);
    assert_eq!(ok(&c.one(&elsewhere.to_string())), (false, "invalid: the relay tag names another relay".to_string()));
    assert_eq!(c.one(r#"["AUTH"]"#), json!(["NOTICE", "invalid: AUTH carries an event"]));
    let v = c.one(r#"["AUTH","just a string"]"#);
    assert_eq!(v[1], "");
    assert!(ok(&v).1.starts_with("invalid: not an event: "), "{v}");
    assert_eq!(c.one(r#"["AUTH",{"kind":22242}]"#), json!(["OK", "", false, "invalid: not an event: missing field `id`"]));
}

/// nip42.unreadable-filters, nip42.ids-pass-unsigned, queries.*-forms,
/// queries.authors-500, queries.filters-200-and-201, count.refused.
#[test]
fn the_words_of_a_question_that_does_not_read() {
    let alice = Keys::generate().public_key().to_hex();
    let mut c = Conn::new(true);
    let closed = |c: &mut Conn, sub: &str, filter: Value| c.one(&json!(["REQ", sub, filter]).to_string());
    for (filter, want) in [
        (json!({"kinds": ["1"]}), "invalid: kinds are numbers 0..65535"),
        (json!({"kinds": [70000]}), "invalid: kinds are numbers 0..65535"),
        (json!({"kinds": 1}), "invalid: kinds is not a list"),
        (json!({"kinds": [1059], "#p": "x"}), "invalid: #p is not a list"),
        (json!({"kinds": [1059], "#p": [1]}), "invalid: #p holds a value that is not a string"),
        (json!({"kinds": [-1]}), "invalid: kinds are numbers 0..65535"),
        (json!({"kinds": [1.5]}), "invalid: kinds are numbers 0..65535"),
        (json!(1), "invalid: a filter is an object"),
        (json!({"ids": ["abcd"], "kinds": [1059]}), "invalid: ids are full event ids, 64 hex"),
        (json!({"ids": ["A".repeat(64)]}), "invalid: ids are full event ids, 64 hex"),
        (json!({"ids": [], "kinds": [1059]}), "restricted: gift wraps (kind 1059, 21059, or no kinds) are given by #p of the key you signed in with"),
        (json!({"kinds": [1], "authors": [alice], "limit": -1}), "ERROR: bad req: error parsing limit"),
        (json!({"kinds": [1], "authors": [alice], "limit": 1.5}), "ERROR: bad req: error parsing limit"),
        (json!({"kinds": [1], "authors": [alice], "limit": "1"}), "ERROR: bad req: error parsing limit"),
        (json!({"kinds": [1], "authors": [alice], "#tt": ["two"]}), "ERROR: bad req: error parsing #tt: unindexed tag filter"),
        (json!({"kinds": [1], "authors": [alice], "foo": 1}), "ERROR: bad req: unrecognised filter item: foo"),
        (json!({"kinds": [1], "authors": [alice], "search": "x"}), "ERROR: bad req: unrecognised filter item: search"),
        (json!({"kinds": [0], "authors": ["abcd"]}), "ERROR: bad req: error parsing authors: filter item too small"),
    ] {
        assert_eq!(closed(&mut c, "q", filter.clone()), json!(["CLOSED", "q", want]), "{filter}");
    }
    let huge = format!(r#"["REQ","huge",{{"kinds":[1],"authors":["{alice}"],"limit":18446744073709551616}}]"#);
    assert_eq!(c.one(&huge), json!(["CLOSED", "huge", "ERROR: bad req: error parsing limit"]));
    assert_eq!(c.one(r#"["REQ","a9"]"#), json!(["CLOSED", "a9", "invalid: a question needs a filter"]));
    assert_eq!(c.one(r#"["COUNT","x"]"#), json!(["CLOSED", "x", "restricted: COUNT is answered for peers only"]));
    assert_eq!(c.one(r#"["REQ","a10",{"kinds":[0],"kinds":[1]}]"#), json!(["NOTICE", "invalid: the key kinds twice in one object at line 1 column 33"]));
    let many: Vec<Value> = std::iter::once(json!("REQ")).chain(std::iter::once(json!("f201"))).chain((0..201).map(|_| json!({"kinds": [0], "authors": [alice]}))).collect();
    assert_eq!(c.one(&Value::Array(many.clone()).to_string()), json!(["CLOSED", "f201", "invalid: at most 200 filters in one question"]));
    let mut count = many;
    count[0] = json!("COUNT");
    assert_eq!(c.one(&Value::Array(count).to_string()), json!(["CLOSED", "f201", "restricted: COUNT is answered for peers only"]));
    assert_eq!(c.one(&json!(["COUNT", "g", {"kinds": [9]}]).to_string()), json!(["CLOSED", "g", "restricted: COUNT is answered for peers only"]));
}

/// queries.subscription-ids, queries.close-unknown.
#[test]
fn the_words_of_a_subscription_id() {
    let alice = Keys::generate().public_key().to_hex();
    let mut c = Conn::new(true);
    let req = |sub: Value| json!(["REQ", sub, {"kinds": [0], "authors": [alice]}]).to_string();
    assert!(is_run(&c.send(&req(json!("s".repeat(64))))));
    for n in [65, 71, 256] {
        let sub = "s".repeat(n);
        assert_eq!(c.one(&req(json!(sub))), json!(["CLOSED", sub, "ERROR: bad req: invalid subscription id length"]), "{n}");
    }
    let vguard = json!(["NOTICE", "invalid: a subscription id is a string of 1 to 256 bytes"]);
    assert_eq!(c.one(&req(json!("s".repeat(257)))), vguard);
    assert_eq!(c.one(&req(json!(""))), vguard);
    assert_eq!(c.one(&req(json!(7))), vguard);
    assert!(is_run(&c.send(&req(json!(format!("channel:{}:feed@srv", "a".repeat(24)))))));
    assert_eq!(c.one(&req(json!("ид юникод"))), json!(["CLOSED", "ид юникод", "ERROR: bad req: invalid character in subscription id"]));
    // CLOSE: an unknown one is silent; strfry's words for the rest.
    assert!(matches!(c.send(r#"["CLOSE","nope"]"#), Action::Close(_)));
    assert_eq!(c.one(r#"["CLOSE"]"#), json!(["NOTICE", "ERROR: bad msg: too few array elements"]));
    assert_eq!(c.one(r#"["CLOSE",1]"#), json!(["NOTICE", "ERROR: bad close: CLOSE subscription id was not a string"]));
    assert_eq!(c.one(r#"["CLOSE","d","d"]"#), json!(["NOTICE", "ERROR: bad close: arr too small/big"]));
}

/// publish.malformed-json, publish.duplicate-json-keys, publish.unknown-verb.
#[test]
fn the_words_of_a_frame_that_does_not_read() {
    let alice = Keys::generate().public_key().to_hex();
    let bob = Keys::generate().public_key().to_hex();
    let mut c = Conn::new(true);
    let not_a_message = json!(["NOTICE", "invalid: a message is a JSON array with its verb first"]);
    for frame in ["not json", r#"{"EVENT":1}"#, "[]", "[1,2]", "", &"x".repeat(1000)] {
        assert_eq!(c.one(frame), not_a_message, "{frame:?}");
    }
    let v = c.one(r#"["EVENT",{"id":"#);
    assert!(v[1].as_str().unwrap().starts_with("ERROR: bad msg: "), "tao's detail is not ours: {v}");
    assert_eq!(c.one(r#"["EVENT"]"#), json!(["NOTICE", "ERROR: bad msg: too few array elements"]));
    assert_eq!(c.one(r#"["EVENT",1]"#), json!(["OK", "?", false, "invalid: event is not an object"]));
    assert_eq!(c.one(r#"["EVENT",{}]"#), json!(["NOTICE", "ERROR: bad msg: JSON object key \"id\" not found"]));
    let spaced = format!(r#"  ["REQ","sp",{{"kinds":[0],"authors":["{alice}"]}}]  "#);
    assert_eq!(c.one(&spaced), json!(["NOTICE", "ERROR: bad msg: unparseable message"]));
    assert!(!c.s.has_sub(&vrelay_proto::SubId::new("sp", 64).unwrap()), "not opened");
    let escaped = format!(r#"["REQ","esc",{{"kinds":[0],"authors":["{alice}"]}}]"#);
    assert!(is_run(&c.send(&escaped)));
    // A key twice: in an EVENT, strfry's (tao's detail is not ours); in a REQ, vguard's.
    let keys = Keys::generate();
    let ev = signed(&keys, 1, &[], "dup", NOW).to_string().replacen("\"kind\":1", "\"kind\":1,\"kind\":1", 1);
    let v = c.one(&format!(r#"["EVENT",{ev}]"#));
    assert!(v[1].as_str().unwrap().starts_with("ERROR: bad msg: "), "{v}");
    let dup = format!(r#"["REQ","d",{{"kinds":[0],"authors":["{alice}"],"authors":["{bob}"]}}]"#);
    assert_eq!(c.one(&dup), json!(["NOTICE", "invalid: the key authors twice in one object at line 1 column 112"]));
    assert_eq!(c.one(r#"["FOO","x"]"#), json!(["NOTICE", "ERROR: bad msg: unknown cmd"]));
    assert_eq!(c.one(&format!(r#"["req","x",{{"kinds":[0],"authors":["{alice}"]}}]"#)), json!(["NOTICE", "ERROR: bad msg: unknown cmd"]));
}

/// publish.*, storage.expired-on-publish, storage.expiration-tag-forms,
/// connection.frame-at-the-limit.
#[test]
fn the_words_of_an_event() {
    let keys = Keys::generate();
    let mut c = Conn::new(true);
    let event = |c: &mut Conn, ev: &Value| c.send(&json!(["EVENT", ev]).to_string());
    let refused = |c: &mut Conn, ev: &Value| -> String {
        match event(c, ev) {
            Action::Reply(r) => r.frames[0].message().unwrap().to_string(),
            other => panic!("{other:?}"),
        }
    };
    assert!(matches!(event(&mut c, &signed(&keys, 1, &[], "hello", NOW)), Action::Take(_)));
    // Kept by the old stack: the policy takes them, the caller stores.
    for kind in [20009, 21059, 21390, 22242] {
        assert!(matches!(event(&mut c, &signed(&keys, kind, &[&["h", "g"]], "", NOW)), Action::Take(_)), "{kind}");
    }
    let mut bad_id = signed(&keys, 1, &[], "x", NOW);
    bad_id["content"] = "y".into();
    assert_eq!(refused(&mut c, &bad_id), "invalid: bad event id");
    let mut bad_sig = signed(&keys, 1, &[], "x", NOW);
    let sig = bad_sig["sig"].as_str().unwrap().to_string();
    bad_sig["sig"] = format!("{}{}", if sig.starts_with('0') { '1' } else { '0' }, &sig[1..]).into();
    assert_eq!(refused(&mut c, &bad_sig), "invalid: bad signature");
    let over = signed(&keys, 1, &[], &"x".repeat(131_072), NOW);
    assert_eq!(refused(&mut c, &over), format!("invalid: event too large: {}", over.to_string().len()));
    let many: Vec<[&str; 2]> = (0..2001).map(|_| ["t", "x"]).collect();
    let many: Vec<&[&str]> = many.iter().map(|t| &t[..]).collect();
    assert_eq!(refused(&mut c, &signed(&keys, 1, &many, "", NOW)), "invalid: too many tags: 2001");
    assert_eq!(refused(&mut c, &signed(&keys, 1, &[&["t", &"a".repeat(1025)]], "", NOW)), "invalid: tag val too large: 1025");
    assert!(matches!(event(&mut c, &signed(&keys, 1, &[&[&"t".repeat(1025), "x"]], "", NOW)), Action::Take(_)), "a long name is no indexed tag");
    assert_eq!(refused(&mut c, &signed(&keys, 1, &[], "", NOW + 1000)), "invalid: created_at too late");
    assert_eq!(refused(&mut c, &signed(&keys, 1, &[], "", NOW - 94_610_000)), "invalid: created_at too early");
    // The term of keeping (90 days by default; a gift wrap two more, as its
    // author dates it back): past it a kind kept for a term is refused, a
    // kind kept for ever is taken at any age.
    assert_eq!(refused(&mut c, &signed(&keys, 9, &[&["h", "g"]], "", NOW - 91 * 86_400)), "invalid: older than this relay keeps");
    assert_eq!(refused(&mut c, &signed(&keys, 1059, &[&["p", &"0".repeat(64)]], "", NOW - 93 * 86_400)), "invalid: older than this relay keeps");
    assert!(matches!(event(&mut c, &signed(&keys, 1059, &[&["p", &"0".repeat(64)]], "", NOW - 91 * 86_400)), Action::Take(_)));
    assert!(matches!(event(&mut c, &signed(&keys, 1009, &[&["h", "g"]], "", NOW - 400 * 86_400)), Action::Take(_)));
    assert_eq!(refused(&mut c, &signed(&keys, 20009, &[], "", NOW - 120)), "invalid: ephemeral event expired");
    assert_eq!(refused(&mut c, &signed(&keys, 1, &[&["expiration", "1000"]], "", NOW)), "invalid: event expired");
    assert_eq!(refused(&mut c, &signed(&keys, 1, &[&["expiration", "soon"]], "", NOW)), "invalid: non-digit character");
    let two = signed(&keys, 1, &[&["expiration", &(NOW + 3600).to_string()], &["expiration", &(NOW - 10).to_string()]], "", NOW);
    assert!(matches!(event(&mut c, &two), Action::Take(_)), "the first expiration counts");
    // publish.event-fields: the id is echoed as it came.
    let e1 = signed(&keys, 1, &[&["expiration", &(NOW + 3600).to_string()]], "f", NOW);
    let (id, pk) = (e1["id"].as_str().unwrap(), e1["pubkey"].as_str().unwrap());
    let zeros = "0".repeat(128);
    let frame = |rest: &str| format!(r#"["EVENT",{{"id":"{id}","pubkey":"{pk}",{rest}}}]"#);
    for (rest, want) in [
        (format!(r#""created_at":"{NOW}","kind":1,"tags":[],"content":"f","sig":"{zeros}""#), "invalid: event created_at field was not an integer"),
        (format!(r#""created_at":{NOW},"kind":1,"tags":[["t",1]],"content":"f","sig":"{zeros}""#), "invalid: tag val was not a string"),
        (format!(r#""created_at":{NOW},"kind":1,"tags":{{}},"content":"f","sig":"{zeros}""#), "invalid: tags field not an array"),
        (format!(r#""created_at":{NOW},"kind":1,"tags":[],"content":"f""#), "invalid: bad event id"),
        (format!(r#""created_at":{NOW},"kind":1,"tags":[],"content":"f","sig":"{zeros}","extra":1"#), "invalid: bad event id"),
    ] {
        assert_eq!(c.one(&frame(&rest)), json!(["OK", id, false, want]), "{rest}");
    }
    let zero = format!(r#"["EVENT",{{"id":"{id}","pubkey":"{pk}","created_at":-1000000000000,"kind":1,"tags":[],"content":"","sig":"{zeros}"}}]"#);
    assert_eq!(ok(&c.one(&zero)), (false, "invalid: event created_at field was not an integer".to_string()));
}

/// nip77.malformed.
#[test]
fn the_words_of_a_sync() {
    let alice = Keys::generate().public_key().to_hex();
    let mut c = Conn::new(true);
    let f = json!({"kinds": [1], "authors": [alice]});
    assert_eq!(c.one(&json!(["NEG-OPEN", "x", f]).to_string()), json!(["NEG-ERR", "x", "invalid: NEG-OPEN is [\"NEG-OPEN\", <id>, <filter>, <message>]"]));
    assert_eq!(c.one(&json!(["NEG-OPEN", "h", f, "zz"]).to_string()), json!(["NOTICE", "ERROR: negentropy error: unexpected character in from_hex: 122"]));
    assert!(!c.s.has_sync(&vrelay_proto::SubId::new("h", 64).unwrap()));
    assert!(is_run(&c.send(&json!(["NEG-OPEN", "v", f, "60"]).to_string())));
    assert_eq!(c.one(r#"["NEG-OPEN","f",1,"61"]"#), json!(["NEG-ERR", "f", "invalid: a filter is an object"]));
    assert_eq!(c.one(r#"["NEG-OPEN","",{"kinds":[1]},"61"]"#), json!(["NOTICE", "invalid: a subscription id is a string of 1 to 256 bytes"]));
    // nip77.unknown-subscription: the caller answers it.
    assert!(matches!(c.send(r#"["NEG-MSG","none","61"]"#), Action::SyncMsg { .. }));
    assert_eq!(c.one(r#"["NEG-MSG","none","zz"]"#), json!(["NOTICE", "ERROR: negentropy error: unexpected character in from_hex: 122"]));
    assert!(matches!(c.send(r#"["NEG-CLOSE","none"]"#), Action::CloseSync(_)));
    assert_eq!(vrelay_policy::words::neg_unknown(&vrelay_proto::SubId::new("none", 64).unwrap()).to_json(), r#"["NEG-ERR","none","closed: unknown subscription handle"]"#);
}

/// proxy.rs team_mode_admits_members_and_nobody_else and
/// the_client_of_the_app_signs_in_and_sends_again_in_a_team: an EVENT
/// before the AUTH waits for it and passes once a member signed in.
#[test]
fn a_team_holds_an_event_until_the_auth() {
    for at_open in [false, true] {
        let member = Keys::generate();
        let lists = Lists::fixed(&[], &[], &[&member.public_key().to_hex()], &[]);
        let mut c = Conn::with(at_open, AccessMode::Team, lists, Role::Client);
        let note = json!(["EVENT", signed(&member, 1, &[], "hi", NOW)]).to_string();
        assert_eq!(c.send(&note), Action::Hold { challenge: !at_open });
        if !at_open {
            c.give_challenge();
        }
        assert!(ok(&c.one(&c.auth_frame(&member))).0);
        c.s.wait_over();
        assert!(matches!(c.send(&note), Action::Take(_)));
        // A guest elsewhere, after its wait: refused.
        let guest = Keys::generate();
        let mut g = Conn::with(at_open, AccessMode::Team, Lists::none(), Role::Client);
        let _ = g.send(&note);
        if !at_open {
            g.give_challenge();
        }
        assert!(ok(&g.one(&g.auth_frame(&guest))).0, "a guest signs in");
        g.s.wait_over();
        assert_eq!(ok(&g.one(&note)), (false, "restricted: not a member of this server".to_string()));
        assert_eq!(g.one(&json!(["REQ", "p", {"kinds": [0]}]).to_string()), json!(["CLOSED", "p", "restricted: not a member of this server; ask its admin for an invite"]));
    }
}

/// handshake.peer-key-query, live.peer-sees-everything, count.peer: a peer
/// reads everything and is never held.
#[test]
fn a_peer_reads_everything() {
    let mut p = Conn::with(false, AccessMode::Open, Lists::none(), Role::Peer);
    for frame in [r#"["REQ","w",{"kinds":[1059]}]"#, r#"["REQ","all",{}]"#, r#"["COUNT","c",{"kinds":[1059]}]"#, r#"["NEG-OPEN","n",{},"61"]"#] {
        assert!(is_run(&p.send(frame)), "{frame}");
    }
}
