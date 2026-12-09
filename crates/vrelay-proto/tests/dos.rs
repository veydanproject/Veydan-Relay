// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What a frame of a client can make the reader do (a security review):
//! every cost is the frame's length, every list is bounded,
//! and what the clients send still reads with the defaults.
//!
//! The tests of the costs are sized so that the quadratic reading before
//! them would take minutes (n²/2 comparisons of n in the hundreds of
//! thousands); they assert what is read, never a time. The times are in
//! `tests/bench.rs`.

use vrelay_config::Config;
use vrelay_proto::{ClientMsg, Event, EventError, Filter, FilterError, FilterLimits, ListLimits, LiveKey, MsgErrorKind, MsgLimits};

const ME: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const FL: FilterLimits = FilterLimits { max_tag_names: 3 };

/// The limits of the defaults of vrelay-config, as the policy fills them
/// (vrelay-policy, `Settings::from_config`).
fn defaults() -> MsgLimits {
    let c = Config::load_from([("VRELAY_ENV_FILE", "/nonexistent/vrelay.env"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"), ("VRELAY_GATE_REQUIRE_KEY", "no")])
        .unwrap_or_else(|p| panic!("{p}"));
    let l = &c.limits;
    MsgLimits {
        max_sub_id_bytes: l.max_sub_id_bytes,
        filter: FilterLimits { max_tag_names: l.max_filter_tags },
        lists: ListLimits {
            max_ids: l.max_filter_ids,
            max_authors: l.max_filter_authors,
            max_kinds: l.max_filter_kinds,
            max_tag_values: l.max_filter_tag_values,
            max_product: l.max_filter_product,
        },
        max_event_frame_bytes: l.max_event_bytes + l.frame_overhead_bytes,
    }
}

/// `"0":0,"1":0,…` of `n` keys, then `last` (a key again, or nothing).
fn keys(n: usize, last: &str) -> String {
    let mut s = String::with_capacity(n * 10);
    for i in 0..n {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&format!("\"{i}\":0"));
    }
    s.push_str(last);
    s
}

fn twice(r: Result<impl std::fmt::Debug, impl std::fmt::Display>) -> bool {
    matches!(r, Err(e) if e.to_string().contains("twice"))
}

#[test]
fn a_key_twice_among_many_is_found_without_a_walk() {
    let n = 300_000;
    let again = ",\"7\":1";
    // The object of the event, an object inside a field it does not know,
    // an object where the tags are, a filter's object: each found.
    assert!(twice(Event::parse(&format!("{{{}}}", keys(n, again)))), "the event's own keys");
    assert!(twice(Event::parse(&format!("{{\"x\":{{{}}}}}", keys(n, again)))), "inside a field it does not know");
    assert!(twice(Event::parse(&format!("{{\"tags\":{{{}}}}}", keys(n, again)))), "where the tags are");
    assert!(twice(Event::parse(&format!("{{\"tags\":[[\"t\"]],\"x\":[{{{}}}]}}", keys(n, again)))), "in a list it skips");
    assert!(twice(vrelay_proto::json::parse_strict(&format!("[\"REQ\",\"s\",{{\"x\":{{{}}}}}]", keys(n, again)))), "a frame read whole");
    let unbounded = MsgLimits::unbounded(64, FL);
    let e = ClientMsg::parse(&format!("[\"EVENT\",{{{}}}]", keys(n, again)), &unbounded).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Json(ref t) if t.contains("twice")), "{e:?}");
    // Without the key twice: read to its end, refused for what it lacks.
    assert_eq!(Event::parse(&format!("{{{}}}", keys(n, ""))).unwrap_err(), EventError::Missing("id"));
    let e = ClientMsg::parse(&format!("[\"EVENT\",{{{}}}]", keys(n, "")), &unbounded).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Event(EventError::Missing("id"))), "{e:?}");
}

#[test]
fn the_live_keys_of_many_tags_are_each_once_in_their_order() {
    let n = 200_000;
    let mut tags: Vec<String> = (0..n).map(|i| format!("[\"t\",\"v{i}\"]")).collect();
    // Each value again, the other way round, and the author's key as a p.
    tags.extend((0..n).rev().map(|i| format!("[\"t\",\"v{i}\"]")));
    tags.push(format!("[\"p\",\"{ME}\"]"));
    tags.push(format!("[\"p\",\"{ME}\"]"));
    let json = format!(
        "{{\"id\":\"{ME}\",\"pubkey\":\"{ME}\",\"created_at\":1,\"kind\":1,\"tags\":[{}],\"content\":\"\",\"sig\":\"{}\"}}",
        tags.join(","),
        "b".repeat(128)
    );
    let e = Event::parse(&json).unwrap();
    let keys = e.live_keys();
    assert_eq!(keys.len(), 2 + n + 1, "the author, the id, each value once, the p once");
    assert!(matches!(&keys[2], LiveKey::Tag(b't', v) if &**v == "v0"), "at its first place: {:?}", keys[2]);
    assert!(matches!(&keys[n + 1], LiveKey::Tag(b't', v) if &**v == format!("v{}", n - 1).as_str()));
    assert!(matches!(keys.last(), Some(LiveKey::P(_))));
}

#[test]
fn a_nesting_too_deep_is_refused_not_a_stack_overflow() {
    let deep = |open: &str, close: &str| format!("{}0{}", open.repeat(100_000), close.repeat(100_000));
    let unbounded = MsgLimits::unbounded(64, FL);
    for frame in [
        format!("[\"REQ\",\"s\",{{\"x\":{}}}]", deep("[", "]")),
        format!("[\"EVENT\",{{\"x\":{}}}]", deep("{\"a\":", "}")),
        format!("[\"EVENT\",{{\"tags\":[{}]}}]", deep("[", "]")),
        deep("[", "]"),
    ] {
        let e = ClientMsg::parse(&frame, &unbounded).unwrap_err();
        assert!(matches!(e.kind, MsgErrorKind::Json(ref t) if t.contains("recursion limit")), "{:?}", e.kind);
        assert!(vrelay_proto::json::parse_strict(&frame).is_err());
    }
    // The depths a filter or an event has are far within serde_json's 128.
    let e = ClientMsg::parse(&format!("[\"REQ\",\"s\",{{\"x\":{}}}]", deep_n(100)), &unbounded).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Filter(FilterError::UnknownKey(_))), "an unknown key, not the depth: {:?}", e.kind);
}

fn deep_n(n: usize) -> String {
    format!("{}0{}", "[".repeat(n), "]".repeat(n))
}

#[test]
fn a_huge_number_or_string_costs_its_length() {
    let unbounded = MsgLimits::unbounded(64, FL);
    let digits = "9".repeat(1 << 20);
    let e = ClientMsg::parse(&format!("[\"REQ\",\"s\",{{\"since\":{digits}}}]"), &unbounded).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Json(_) | MsgErrorKind::Filter(FilterError::Number("since"))), "{:?}", e.kind);
    let e = ClientMsg::parse(&format!("[\"EVENT\",{{\"created_at\":{digits}}}]"), &unbounded).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Json(_) | MsgErrorKind::Event(_)), "{:?}", e.kind);
    let e = ClientMsg::parse(&format!("[\"EVENT\",{{\"created_at\":1e{digits}}}]"), &unbounded).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Json(_) | MsgErrorKind::Event(_)), "{:?}", e.kind);
    // A string of a megabyte with an escape every few bytes: read once.
    let content = "a\\n\\u00e9".repeat(1 << 17);
    let e = Event::parse(&format!("{{\"content\":\"{content}\"}}")).unwrap_err();
    assert_eq!(e, EventError::Missing("id"));
}

/// A filter read with the defaults.
fn read(v: serde_json::Value) -> Result<Filter, FilterError> {
    Filter::from_value_within(&v, &FL, &defaults().lists)
}

fn hexes(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{i:064x}")).collect()
}

#[test]
fn the_questions_the_clients_send_read_with_the_defaults() {
    use serde_json::json;
    let d = defaults();
    // The app sends every contact and every group of a server in one filter
    // (Veydan-Space: crates/messenger/runtime/src/meta.rs, groups.rs): up
    // to the limits (4 000), or as many keys of 64 hex as one frame holds
    // with the rest of the question, whichever is fewer.
    assert!(d.lists.max_authors >= 4000 && d.lists.max_tag_values >= 4000, "the limits are not below what the app sends");
    let in_a_frame = 3850;
    let authors = d.lists.max_authors.min(in_a_frame);
    let groups = d.lists.max_tag_values.min(in_a_frame);
    let profiles = json!({"kinds": [0, 10050, 10390], "authors": hexes(authors)});
    assert!(serde_json::to_string(&json!(["REQ", "sub", profiles])).unwrap().len() <= 262_144);
    assert!(d.lists.max_product >= d.lists.max_authors * 3, "the largest list of authors crossed with three kinds");
    let shapes = [
        // The app: its mailbox, live and from the start.
        json!({"kinds": [1059, 21059], "#p": [ME], "since": 1}),
        // Profiles, the inbox relays and the post-quantum keys of every
        // contact, in one filter, not cut (the messenger's meta.rs): as
        // many as the limit, three kinds crossed with them.
        json!({"kinds": [0, 10050], "authors": hexes(authors)}),
        json!({"kinds": [0, 10050, 10390], "authors": hexes(authors)}),
        // The post-quantum key of one person, on demand.
        json!({"kinds": [10390], "authors": [ME]}),
        // Presence of every contact (the messenger's presence.rs).
        json!({"kinds": [30315], "authors": hexes(authors), "#d": ["veydan"]}),
        // Relations: 16 pages (the messenger's relations.rs).
        json!({"kinds": [30078], "authors": [ME], "#d": (0..16).map(|i| format!("veydan/relations/{i}")).collect::<Vec<_>>()}),
        // The welcomes of the groups, at most 200; the communities' heads, 256.
        json!({"kinds": [1059], "ids": hexes(200)}),
        json!({"ids": hexes(256)}),
        // Every group of a server in one #h (the messenger's groups.rs).
        json!({"kinds": [9, 20009], "#h": hexes(groups), "since": 1}),
        // A channel: three tags.
        json!({"kinds": [1390, 1391, 1392, 1393], "#h": ["g"], "#s": ["s"], "#c": ["feed"]}),
        // VPush: 500 a chunk.
        json!({"kinds": [1059], "#p": hexes(500), "since": 1}),
        json!({"kinds": [9], "#h": hexes(500), "since": 1}),
        // The checks of the control centre, the probe.
        json!({"kinds": [30078], "#d": ["vcloud-check-x"], "limit": 0}),
        json!({"kinds": [0], "limit": 0}),
        // The differential run: 1 000 authors, three kinds.
        json!({"kinds": [0], "authors": hexes(1000)}),
        json!({"kinds": [0, 3, 10050], "authors": [ME]}),
    ];
    for s in shapes {
        let text = serde_json::to_string(&json!(["REQ", "sub", s])).unwrap();
        assert!(text.len() <= 262_144, "fits a frame");
        if let Err(e) = ClientMsg::parse(&text, &d) {
            panic!("{e}: {}", &text[..text.len().min(200)]);
        }
    }
}

#[test]
fn a_list_over_its_limit_is_refused_whole() {
    use serde_json::json;
    let lists = ListLimits { max_ids: 3, max_authors: 3, max_kinds: 3, max_tag_values: 3, max_product: 20 };
    let read = |v: serde_json::Value| Filter::from_value_within(&v, &FL, &lists);
    assert!(read(json!({"ids": hexes(3), "authors": hexes(3)})).is_ok(), "at the limits");
    for (v, list) in [
        (json!({"ids": hexes(4)}), "ids"),
        (json!({"authors": hexes(4)}), "authors"),
        (json!({"kinds": [1, 2, 3, 4]}), "kinds"),
        (json!({"#d": ["a", "b", "c", "d"]}), "#d"),
        (json!({"#p": hexes(4)}), "#p"),
    ] {
        assert_eq!(read(v), Err(FilterError::TooLong { list: list.into(), max: 3 }));
    }
    // Lists each within their limit, crossed: 3 × 3 × 3 = 27 > 20.
    assert_eq!(read(json!({"authors": hexes(3), "kinds": [1, 2, 3], "#d": ["a", "b", "c"]})), Err(FilterError::TooBroad { max: 20 }));
    assert!(read(json!({"authors": hexes(3), "kinds": [1, 2, 3], "#d": ["a", "b"]})).is_ok(), "18");
    assert_eq!(Filter::new().product(), 1);

    // In a question: the frame is refused with its subscription, every
    // filter or none (`CLOSED "invalid: …"` by the policy).
    let ml = MsgLimits { lists, ..MsgLimits::unbounded(64, FL) };
    let frame = serde_json::to_string(&json!(["REQ", "sub", {"kinds": [1]}, {"#d": ["a", "b", "c", "d"]}])).unwrap();
    let e = ClientMsg::parse(&frame, &ml).unwrap_err();
    assert_eq!(e.sub.as_deref(), Some("sub"));
    assert_eq!(e.to_string(), "at most 3 values of #d in one filter");
    let e = ClientMsg::parse(&serde_json::to_string(&json!(["NEG-OPEN", "n", {"kinds": [1, 2, 3, 4]}, "61"])).unwrap(), &ml).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::Filter(FilterError::TooLong { .. })) && e.sub.is_some());
    // Without bounds (the store, a peer's own code) the same filter reads.
    assert!(read_unbounded(json!({"#d": ["a", "b", "c", "d"]})).is_ok());
    // The reviewer's frame: 1 956 authors × 21 845 values of #d.
    let attack = json!({"authors": hexes(1956), "#d": (0..21_845).map(|i| format!("{i:x}")).collect::<Vec<_>>()});
    assert!(matches!(self::read(attack), Err(FilterError::TooLong { .. } | FilterError::TooBroad { .. })));
}

fn read_unbounded(v: serde_json::Value) -> Result<Filter, FilterError> {
    Filter::from_value(&v, &FL)
}

#[test]
fn an_event_frame_too_long_for_an_event_is_refused_unread() {
    let d = defaults();
    let max = d.max_event_frame_bytes;
    // 29 600 keys of 256 KiB: never parsed, refused by its length.
    let flood = format!("[\"EVENT\",{{\"id\":\"{ME}\",{}}}]", keys(29_600, ""));
    assert!(flood.len() > max);
    let e = ClientMsg::parse(&flood, &d).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::TooLarge { bytes } if bytes == flood.len() - "[\"EVENT\",]".len()), "{:?}", e.kind);
    assert_eq!(e.event_id.map(|i| i.hex()).as_deref(), Some(ME), "the id, first, for the OK");
    assert_eq!(e.to_string(), format!("event too large: {}", flood.len() - 10));
    // Its id elsewhere is not looked for: a NOTICE then.
    let late = format!("[\"EVENT\",{{{},\"id\":\"{ME}\"}}]", keys(29_600, ""));
    let e = ClientMsg::parse_bytes(late.into(), &d).unwrap_err();
    assert!(matches!(e.kind, MsgErrorKind::TooLarge { .. }) && e.event_id.is_none());
    // An AUTH as well; a REQ of that length is no event and is read.
    let auth = flood.replacen("EVENT", "AUTH", 1);
    assert!(matches!(ClientMsg::parse(&auth, &d).unwrap_err().kind, MsgErrorKind::TooLarge { .. }));
    let values: Vec<String> = (0..1000).map(|i| format!("{i:0>150}")).collect();
    let req = serde_json::to_string(&serde_json::json!(["REQ", "s", {"#d": values}])).unwrap();
    assert!(req.len() > max);
    assert!(ClientMsg::parse(&req, &d).is_ok());
    // The largest event the relay takes, written compact, is read.
    let fits = format!("{{\"id\":\"{ME}\",\"pubkey\":\"{ME}\",\"created_at\":1,\"kind\":1,\"tags\":[],\"content\":\"{}\",\"sig\":\"{}\"}}", "x".repeat(131_072 - 300), "b".repeat(128));
    assert!(ClientMsg::parse(&format!("[\"EVENT\",{fits}]"), &d).is_ok());
}

/// A small generator, the same on every machine.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

#[test]
fn frames_broken_at_random_never_panic() {
    let d = defaults();
    let event = format!(
        "{{\"id\":\"{ME}\",\"pubkey\":\"{ME}\",\"created_at\":1,\"kind\":5,\"tags\":[[\"e\",\"{ME}\"],[\"a\",\"1:{ME}:x\"],[\"expiration\",\"9\"]],\"content\":\"a\\u00e9\",\"sig\":\"{}\"}}",
        "b".repeat(128)
    );
    let seeds = [
        format!("[\"EVENT\",{event}]"),
        format!("[\"AUTH\",{event}]"),
        format!("[\"REQ\",\"s\",{{\"kinds\":[1,2],\"#p\":[\"{ME}\"],\"#d\":[\"a\",\"b\"],\"since\":1,\"limit\":5}}]"),
        format!("[\"NEG-OPEN\",\"n\",{{\"authors\":[\"{ME}\"]}},\"61\"]"),
        "[\"CLOSE\",\"s\"]".to_string(),
    ];
    let pieces: [&[u8]; 12] = [b"{", b"}", b"[", b"]", b"\"", b",", b":", b"\\u", b"\"id\":", b"0", b"-1e999", b"\xff"];
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    for round in 0..20_000 {
        let mut b = seeds[round % seeds.len()].clone().into_bytes();
        for _ in 0..1 + rng.below(4) {
            let at = rng.below(b.len() + 1);
            match rng.below(4) {
                0 => {
                    b.truncate(at);
                }
                1 => {
                    let p = pieces[rng.below(pieces.len())];
                    b.splice(at..at, p.iter().copied());
                }
                2 if at < b.len() => {
                    b.remove(at);
                }
                _ => {
                    let from = rng.below(b.len() + 1);
                    let piece: Vec<u8> = b[from.min(at)..from.max(at)].to_vec();
                    b.splice(at..at, piece);
                }
            }
        }
        let frame = bytes::Bytes::from(b);
        let first = ClientMsg::parse_bytes(frame.clone(), &d);
        let again = ClientMsg::parse_bytes(frame.clone(), &d);
        assert_eq!(first, again, "the same frame reads the same: {frame:?}");
        if let Ok(text) = std::str::from_utf8(&frame) {
            assert_eq!(ClientMsg::parse(text, &d), first, "as text and as bytes alike: {text}");
        }
    }
}
