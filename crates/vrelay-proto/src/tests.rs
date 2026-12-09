// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The rules of the crate, one test or more each. The shapes are those the
//! apps send (Veydan-Space: crates/messenger/ingress/src/filters.rs,
//! crates/messenger/dm/src/wrap.rs, crates/communities/core/src/transport.rs)
//! and vguard's tables (Veydan-Guard: crates/vguard/src/policy.rs).

use nostr::prelude as n;
use nostr::prelude::FinalizeEvent;
use serde_json::{json, Value};

use crate::*;

const ME: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const NOW: u64 = 1_800_000_000;

const FL: FilterLimits = FilterLimits { max_tag_names: 3 };
const ML: MsgLimits = MsgLimits::unbounded(64, FL);
/// The limits of the old stack.
const EL: EventLimits = EventLimits {
    max_bytes: 131_072,
    max_tags: 2_000,
    max_tag_value_bytes: 1_024,
    max_future_secs: 900,
    max_age_secs: 94_608_000,
    max_ephemeral_age_secs: 60,
};

/// A signed event as nostr-sdk writes it.
fn signed(keys: &n::Keys, kind: u16, tags: &[&[&str]], content: &str, created_at: u64) -> String {
    let tags: Vec<n::Tag> = tags.iter().map(|t| n::Tag::parse(t.iter().copied()).unwrap()).collect();
    n::EventBuilder::new(n::Kind::from(kind), content)
        .tags(tags)
        .custom_created_at(n::Timestamp::from_secs(created_at))
        .finalize(keys)
        .unwrap()
        .as_json()
}

/// An unsigned event of any shape, for the rules that do not look at the
/// signature.
fn raw(kind: u16, tags: Value, content: &str, created_at: u64) -> Value {
    json!({"id": "0".repeat(64), "pubkey": ME, "created_at": created_at, "kind": kind, "tags": tags, "content": content, "sig": "0".repeat(128)})
}

fn ev(v: &Value) -> Event {
    Event::from_value(v).unwrap()
}

fn with(mut v: Value, key: &str, val: Value) -> Value {
    v[key] = val;
    v
}

fn wrap_to(keys: &n::Keys, to: &str) -> String {
    // The outside of a wrap (dm/src/wrap.rs): the receiver's p, a silent
    // tag, an expiration; the content is the sealed text, base64.
    let content = "A".repeat(1400) + "==";
    signed(keys, kind::GIFT_WRAP, &[&["p", to], &["silent"], &["expiration", "1900000000"]], &content, NOW - 3600)
}

// ---- events ----

#[test]
fn a_wrap_reads_and_checks() {
    let keys = n::Keys::generate();
    let text = wrap_to(&keys, ME);
    let e = Event::parse(&text).unwrap();
    assert_eq!(e.json(), text, "the text goes on as it came");
    assert_eq!(e.kind(), 1059);
    assert_eq!(e.created_at(), NOW - 3600);
    assert_eq!(e.pubkey().to_hex(), keys.public_key().to_hex());
    assert_eq!(e.first_value("p"), Some(ME));
    assert_eq!(e.first_value("silent"), Some(""), "a tag of its name alone");
    assert_eq!(e.expiration(), Some(1_900_000_000));
    assert_eq!(e.tag_count(), 3);
    assert_eq!(e.content().len(), 1402);
    assert!(e.verify_id() && e.verify_sig() && e.verify());
    assert!(e.owned.is_empty(), "nothing had an escape: nothing was copied");
    let n_event = n::Event::from_json(&text).unwrap();
    assert_eq!(e.id().to_hex(), n_event.id.to_hex());
}

#[test]
fn a_changed_field_fails_the_id_and_a_changed_sig_the_signature() {
    let keys = n::Keys::generate();
    let text = signed(&keys, 1, &[], "hello", NOW);
    let v: Value = serde_json::from_str(&text).unwrap();
    let e = ev(&with(v.clone(), "content", json!("hellO")));
    assert!(!e.verify_id());
    let mut sig = v["sig"].as_str().unwrap().to_string();
    sig.replace_range(0..2, if &sig[0..2] == "00" { "01" } else { "00" });
    let e = ev(&with(v.clone(), "sig", json!(sig)));
    assert!(e.verify_id() && !e.verify_sig() && !e.verify());
    let other = n::Keys::generate().public_key().to_hex();
    assert!(!ev(&with(v, "pubkey", json!(other))).verify_sig());
}

#[test]
fn escapes_are_read_and_the_id_is_of_the_canonical_text() {
    let keys = n::Keys::generate();
    let content = "line\nnext \"quoted\" back\\slash / tab\t é 💬 \u{1} \u{7f}";
    let text = signed(&keys, 14, &[&["subject", "a\"b"], &["p", ME]], content, NOW);
    let e = Event::parse(&text).unwrap();
    assert_eq!(e.content(), content);
    assert_eq!(e.first_value("subject"), Some("a\"b"));
    assert!(e.verify(), "{text}");
    // The same strings escaped otherwise: the id holds, the text is kept.
    let other = text.replace("back\\\\slash / tab", "back\\u005cslash \\/ tab");
    assert_ne!(other, text);
    let e2 = Event::parse(&other).unwrap();
    assert_eq!(e2.content(), content);
    assert!(e2.verify_id());
    assert_eq!(e2.json(), other);
}

#[test]
fn the_text_is_trimmed_and_shared_without_a_copy() {
    let keys = n::Keys::generate();
    let text = signed(&keys, 1, &[], "x", NOW);
    let padded = bytes::Bytes::from(format!(" \n{text}\t "));
    let e = Event::from_bytes(padded.clone()).unwrap();
    assert_eq!(e.json(), text);
    let inside = padded.as_ptr() as usize..padded.as_ptr() as usize + padded.len();
    assert!(inside.contains(&(e.json_bytes().as_ptr() as usize)), "a slice of the same buffer");
    assert!(Event::parse(&format!("\u{a0}{text}")).is_err(), "only JSON's whitespace");
}

#[test]
fn a_key_twice_in_an_event_is_not_json_we_read() {
    let base = raw(1, json!([]), "x", NOW).to_string();
    let twice = base.replacen("\"kind\":1", "\"kind\":1,\"kind\":2", 1);
    assert!(matches!(Event::parse(&twice), Err(EventError::Json(m)) if m.contains("twice")), "{twice}");
    let extra = base.replacen("{", "{\"x\":1,\"x\":2,", 1);
    assert!(matches!(Event::parse(&extra), Err(EventError::Json(_))));
    let nested = base.replacen("{", "{\"x\":{\"k\":[{\"a\":1,\"a\":1}]},", 1);
    assert!(matches!(Event::parse(&nested), Err(EventError::Json(_))));
    assert!(matches!(Event::parse(&format!("{base} 1")), Err(EventError::Json(_))));
    assert!(matches!(Event::parse("[1]"), Err(EventError::NotObject)));
    assert!(matches!(Event::parse("\"x\""), Err(EventError::NotObject)));
}

#[test]
fn fields_other_than_the_seven_are_dropped_and_the_text_written_anew() {
    let keys = n::Keys::generate();
    let text = signed(&keys, 1, &[&["t", "x"]], "hi\n", NOW);
    let more = text.replacen('{', "{\"relay\":\"wss://x\",\"seen\":{\"a\":[1,2]},", 1);
    let e = Event::parse(&more).unwrap();
    assert!(!e.json().contains("relay") && !e.json().contains("seen"));
    assert!(e.verify(), "the seven fields are the same");
    let back: Value = serde_json::from_str(e.json()).unwrap();
    assert_eq!(back, serde_json::from_str::<Value>(&text).unwrap());
}

#[test]
fn each_field_is_of_its_type() {
    let base = raw(1, json!([["t", "x"]]), "x", NOW);
    let cases: Vec<(Value, EventError)> = vec![
        (with(base.clone(), "id", json!("A".repeat(64))), EventError::Id),
        (with(base.clone(), "id", json!("a".repeat(63))), EventError::Id),
        (with(base.clone(), "id", json!(5)), EventError::Id),
        (with(base.clone(), "pubkey", json!(ME.to_uppercase())), EventError::PubKey),
        (with(base.clone(), "sig", json!("a".repeat(127))), EventError::Sig),
        (with(base.clone(), "sig", json!("F".repeat(128))), EventError::Sig),
        (with(base.clone(), "created_at", json!(-1)), EventError::CreatedAt),
        (with(base.clone(), "created_at", json!(1.5)), EventError::CreatedAt),
        (with(base.clone(), "created_at", json!("1800000000")), EventError::CreatedAt),
        (with(base.clone(), "kind", json!(65536)), EventError::Kind),
        (with(base.clone(), "kind", json!(1.0)), EventError::Kind),
        (with(base.clone(), "content", json!(null)), EventError::Content),
        (with(base.clone(), "content", json!(["x"])), EventError::Content),
        (with(base.clone(), "tags", json!({"t": "x"})), EventError::Tags),
        (with(base.clone(), "tags", json!(["t"])), EventError::Tags),
        (with(base.clone(), "tags", json!([["t", 1]])), EventError::Tags),
        (with(base.clone(), "tags", json!([["t", "x"], []])), EventError::EmptyTag),
        (with(base.clone(), "tags", json!([["p", "xyz"]])), EventError::FixedTag('p')),
        (with(base.clone(), "tags", json!([["p"]])), EventError::FixedTag('p')),
        (with(base.clone(), "tags", json!([["e", OTHER.to_uppercase()]])), EventError::FixedTag('e')),
        (with(base.clone(), "tags", json!([["expiration", "soon"]])), EventError::Expiration),
        (with(base.clone(), "tags", json!([["expiration", "99"]])), EventError::Expiration),
        (with(base.clone(), "tags", json!([["expiration", "-5"]])), EventError::Expiration),
        // strfry's order: the id before the kind.
        (with(with(base.clone(), "kind", json!(-1)), "id", json!("x")), EventError::Id),
    ];
    for (v, want) in cases {
        assert_eq!(Event::from_value(&v).unwrap_err(), want, "{v}");
    }
    for field in ["id", "pubkey", "created_at", "kind", "tags", "content", "sig"] {
        let mut v = base.clone();
        v.as_object_mut().unwrap().remove(field);
        assert_eq!(Event::from_value(&v).unwrap_err(), EventError::Missing(field));
    }
    // What strfry took: `p` of 64 hex with more after it, a long other tag,
    // the first expiration alone read.
    let ok = with(base.clone(), "tags", json!([["p", ME, "wss://r", "x"], ["expiration", "1900000000"], ["expiration", "x"]]));
    assert_eq!(ev(&ok).expiration(), Some(1_900_000_000));
    assert_eq!(ev(&with(base.clone(), "kind", json!(65535))).kind(), 65535);
    assert_eq!(ev(&with(base, "created_at", json!(0))).created_at(), 0);
}

#[test]
fn a_deletion_deletes_by_address_only_its_own() {
    let base = raw(kind::DELETION, json!([]), "", NOW);
    let a = |v: &str| with(base.clone(), "tags", json!([["a", v]]));
    assert!(Event::from_value(&a(&format!("30078:{ME}:veydan.relations.v1"))).is_ok());
    assert!(Event::from_value(&a(&format!("0:{ME}:"))).is_ok());
    assert!(Event::from_value(&a(&format!("0:{ME}"))).is_ok(), "no d at all");
    assert_eq!(Event::from_value(&a(&format!("30078:{OTHER}:x"))).unwrap_err(), EventError::DeletesOthers);
    assert_eq!(Event::from_value(&a("30078:nope:x")).unwrap_err(), EventError::ATag);
    assert_eq!(Event::from_value(&a(&format!("x:{ME}:d"))).unwrap_err(), EventError::ATag);
    let not_a_deletion = with(a(&format!("30078:{OTHER}:x")), "kind", json!(1));
    assert!(Event::from_value(&not_a_deletion).is_ok());
}

#[test]
fn tags_are_read_by_name() {
    let e = ev(&raw(
        30078,
        json!([["d", "veydan.relations.v1"], ["p", ME], ["p", OTHER, "wss://r"], ["d", "second"], ["k"]]),
        "",
        NOW,
    ));
    assert_eq!(e.d(), "veydan.relations.v1", "the first d");
    assert_eq!(e.values("p").collect::<Vec<_>>(), [ME, OTHER]);
    assert_eq!(e.values("k").collect::<Vec<_>>(), [""]);
    assert_eq!(e.first_value("x"), None);
    let t = e.tag(2).unwrap();
    assert_eq!((t.name(), t.value(), t.get(2), t.len()), ("p", Some(OTHER), Some("wss://r"), 3));
    assert_eq!(t.iter().collect::<Vec<_>>(), ["p", OTHER, "wss://r"]);
    assert!(e.tag(5).is_none());
    assert_eq!(e.tags().len(), 5);
    assert_eq!(ev(&raw(30078, json!([]), "", NOW)).d(), "");
    assert_eq!(ev(&raw(30078, json!([["d"]]), "", NOW)).d(), "");
}

#[test]
fn expiration_is_reached_at_its_second() {
    let e = ev(&raw(30078, json!([["expiration", "1000"]]), "", 500));
    assert!(!e.expired_at(999));
    assert!(e.expired_at(1000), "strfry: expiration <= now");
    assert!(e.expired_at(1001));
    assert!(!ev(&raw(1, json!([]), "", 500)).expired_at(u64::MAX));
}

#[test]
fn the_class_of_a_kind() {
    for (k, c) in [
        (0, Class::Replaceable),
        (1, Class::Regular),
        (3, Class::Replaceable),
        (5, Class::Regular),
        (9, Class::Regular),
        (1059, Class::Regular),
        (9999, Class::Regular),
        (10000, Class::Replaceable),
        (10050, Class::Replaceable),
        (10390, Class::Replaceable),
        (19999, Class::Replaceable),
        (20000, Class::Ephemeral),
        (21059, Class::Ephemeral),
        (22242, Class::Ephemeral),
        (29999, Class::Ephemeral),
        (30000, Class::Addressable),
        (30315, Class::Addressable),
        (39999, Class::Addressable),
        (40000, Class::Regular),
        (65535, Class::Regular),
    ] {
        assert_eq!(Class::of(k), c, "kind {k}");
    }
    assert!(Class::Replaceable.is_replaced() && Class::Addressable.is_replaced() && !Class::Regular.is_replaced());
}

#[test]
fn of_one_address_the_newer_stays_and_at_a_tie_the_lower_id() {
    let at = |t: u64, id: &str| ev(&with(raw(0, json!([]), "", t), "id", json!(id)));
    let (low, high) = ("1".repeat(64), "2".repeat(64));
    assert!(replaces(&at(11, &high), &at(10, &low)));
    assert!(!replaces(&at(10, &low), &at(11, &high)));
    assert!(replaces(&at(10, &low), &at(10, &high)), "a tie: the lower id");
    assert!(!replaces(&at(10, &high), &at(10, &low)));
    assert!(!replaces(&at(10, &low), &at(10, &low)), "never itself");
    let e = ev(&raw(30078, json!([["d", "x"]]), "", NOW));
    assert_eq!(e.address().map(|a| (a.kind, a.d)), Some((30078, "x")));
    assert_eq!(ev(&raw(10050, json!([["d", "x"]]), "", NOW)).address().map(|a| a.d), Some(""), "replaceable: no d");
    assert!(ev(&raw(1, json!([]), "", NOW)).address().is_none());
}

#[test]
fn the_limits_and_the_clock() {
    let e = |kind: u16, tags: Value, t: u64| ev(&raw(kind, tags, "", t));
    assert_eq!(e(1, json!([]), NOW + 900).check(&EL, NOW), Ok(()));
    assert!(matches!(e(1, json!([]), NOW + 901).check(&EL, NOW), Err(Defect::TooNew { .. })));
    assert_eq!(e(1059, json!([]), NOW - EL.max_age_secs).check(&EL, NOW), Ok(()));
    assert!(matches!(e(1059, json!([]), NOW - EL.max_age_secs - 1).check(&EL, NOW), Err(Defect::TooOld { .. })));
    assert_eq!(e(21059, json!([]), NOW - 60).check(&EL, NOW), Ok(()));
    assert!(matches!(e(21059, json!([]), NOW - 61).check(&EL, NOW), Err(Defect::EphemeralTooOld { .. })));
    assert_eq!(e(1, json!([]), 0).check(&EL, 10), Ok(()), "no underflow near zero");
    assert_eq!(e(1, json!([["expiration", "1800000000"]]), NOW).check(&EL, NOW), Err(Defect::Expired { expiration: NOW }));
    assert_eq!(e(1, json!([["expiration", "1800000001"]]), NOW).check(&EL, NOW), Ok(()));
    let long = "v".repeat(1025);
    assert_eq!(
        e(1, json!([["t", long]]), NOW).check(&EL, NOW),
        Err(Defect::TagValueTooLarge { bytes: 1025, max: 1024 })
    );
    assert_eq!(e(1, json!([["t", "v".repeat(1024)]]), NOW).check(&EL, NOW), Ok(()));
    assert_eq!(e(1, json!([["subject", long]]), NOW).check(&EL, NOW), Ok(()), "strfry measured one-letter tags only");
    let many: Vec<Value> = (0..2001).map(|i| json!(["t", i.to_string()])).collect();
    assert_eq!(
        e(1, Value::Array(many.clone()), NOW).check(&EL, NOW),
        Err(Defect::TooManyTags { count: 2001, max: 2000 })
    );
    assert_eq!(e(1, Value::Array(many[..2000].to_vec()), NOW).check(&EL, NOW), Ok(()));
    let big = ev(&raw(1, json!([]), &"x".repeat(131_072), NOW));
    assert!(matches!(big.check(&EL, NOW), Err(Defect::TooLarge { max: 131_072, .. })));
    let small = EventLimits { max_bytes: 10_000_000, ..EL };
    assert_eq!(big.check(&small, NOW), Ok(()));
}

// ---- filters ----

fn filter(v: Value) -> Result<Filter, FilterError> {
    Filter::from_value(&v, &FL)
}

#[test]
fn the_filters_the_apps_send_are_read() {
    let mut ds: Vec<String> = (0..16).map(|i| if i == 0 { "veydan.relations.v1".into() } else { format!("veydan.relations.v1.{i}") }).collect();
    // Written back sorted, as they are kept.
    ds.sort();
    for f in [
        json!({"kinds": [1059, 21059], "#p": [ME], "since": 1_799_800_000u64}),
        json!({"kinds": [1059], "#p": [ME], "since": 1, "until": 2, "limit": 50}),
        json!({"kinds": [1059], "#p": [ME], "since": 0, "limit": 2000}),
        json!({"kinds": [0], "authors": [ME, OTHER]}),
        json!({"kinds": [0], "authors": [ME], "limit": 1}),
        json!({"kinds": [3], "authors": [ME], "limit": 1}),
        json!({"kinds": [10050], "authors": [ME]}),
        json!({"kinds": [10390], "authors": [OTHER]}),
        json!({"kinds": [0, 10050, 10390], "authors": [ME, OTHER]}),
        json!({"kinds": [30078], "authors": [ME], "#d": ds}),
        json!({"kinds": [9, 20009], "#h": [ME, "g2"], "since": 100}),
        json!({"kinds": [9], "#h": [ME], "until": 500, "limit": 200}),
        json!({"kinds": [30315], "authors": [ME, OTHER], "#d": ["veydan"]}),
        json!({"kinds": [30315], "authors": [ME], "#d": ["veydan-focus"]}),
        json!({"kinds": [1390], "#h": ["c1"], "#s": ["s1"], "#c": ["feed"]}),
        json!({"kinds": [1390], "#h": ["c1"], "#e": [OTHER]}),
        json!({"kinds": [30078], "#d": ["code"], "limit": 0}),
        json!({"kinds": [0], "limit": 0}),
        json!({"ids": [OTHER]}),
        json!({}),
    ] {
        let parsed = filter(f.clone()).unwrap_or_else(|e| panic!("{f}: {e}"));
        let back: Value = serde_json::from_str(&parsed.to_json()).unwrap();
        assert_eq!(back, f, "written back as it was read");
    }
}

#[test]
fn a_filter_is_read_as_strictly_as_vguard_and_strfry_read_it() {
    let bad: &[(Value, FilterError)] = &[
        (json!([1059]), FilterError::NotObject),
        (json!({"kinds": [1059.5], "#p": [ME]}), FilterError::Kinds),
        (json!({"kinds": ["1059"]}), FilterError::Kinds),
        (json!({"kinds": [70000]}), FilterError::Kinds),
        (json!({"kinds": [-1]}), FilterError::Kinds),
        (json!({"kinds": 1059}), FilterError::NotList("kinds".into())),
        (json!({"#p": ME}), FilterError::NotList("#p".into())),
        (json!({"#p": [1]}), FilterError::NotStrings("#p".into())),
        (json!({"ids": ["bbbb"]}), FilterError::Ids),
        (json!({"ids": [OTHER.to_uppercase()]}), FilterError::Ids),
        (json!({"authors": ["x"]}), FilterError::Authors),
        (json!({"#p": [ME.to_uppercase()]}), FilterError::FixedTag('p')),
        (json!({"#e": ["abc"]}), FilterError::FixedTag('e')),
        (json!({"#d": ["d".repeat(256)]}), FilterError::TagValueTooLong('d')),
        (json!({"since": -1}), FilterError::Number("since")),
        (json!({"until": "1"}), FilterError::Number("until")),
        (json!({"limit": 1.5}), FilterError::Number("limit")),
        (json!({"search": "x"}), FilterError::UnknownKey("search".into())),
        (json!({"#pp": ["x"]}), FilterError::TagName("#pp".into())),
        (json!({"#1": ["x"]}), FilterError::TagName("#1".into())),
        (json!({"#": ["x"]}), FilterError::TagName("#".into())),
        (json!({"#a": ["x"], "#b": ["x"], "#c": ["x"], "#d": ["x"]}), FilterError::TooManyTags { max: 3 }),
    ];
    for (f, want) in bad {
        assert_eq!(filter(f.clone()).as_ref().unwrap_err(), want, "{f}");
    }
    assert!(filter(json!({"#d": ["d".repeat(255)]})).is_ok());
    assert!(filter(json!({"#a": ["x"], "#b": ["x"], "#c": ["x"]})).is_ok(), "three names, as strfry");
    assert!(matches!(Filter::parse(r##"{"#p":["a"],"#p":["b"]}"##, &FL), Err(FilterError::Json(_))));
    assert!(Filter::parse(r#"{"kinds":[1],"limit":5}"#, &FL).is_ok());
    // Kept sorted, each value once.
    let f = filter(json!({"kinds": [9, 1, 9], "#h": ["b", "a", "b"], "authors": [OTHER, ME, ME]})).unwrap();
    assert_eq!(f.kinds(), Some(&[1, 9][..]));
    assert_eq!(f.tag(b'h').unwrap().iter().map(|v| &**v).collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(f.authors().unwrap().len(), 2);
}

#[test]
fn what_the_policy_and_the_store_ask_of_a_filter() {
    let f = |v: Value| filter(v).unwrap();
    assert!(f(json!({})).can_give_kind(1059), "no kinds is every kind");
    assert!(f(json!({"kinds": []})).can_give_kind(1059), "an empty list too, as vguard read it");
    assert!(f(json!({"kinds": [0, 1059]})).can_give_kind(1059));
    assert!(!f(json!({"kinds": [0, 3]})).can_give_kind(1059));
    assert!(f(json!({"ids": [OTHER], "kinds": [1059]})).by_ids());
    assert!(!f(json!({"ids": []})).by_ids());
    assert!(f(json!({"ids": []})).never() && f(json!({"kinds": []})).never() && f(json!({"#h": []})).never());
    assert!(f(json!({"since": 5, "until": 4})).never());
    assert!(!f(json!({"since": 5, "until": 5})).never());
    assert!(!f(json!({"kinds": [0], "limit": 0})).has_key(), "kinds alone: a peer's");
    assert!(f(json!({"#d": ["x"]})).has_key() && f(json!({"authors": [ME]})).has_key());
    assert!(f(json!({"kinds": [0, 10050]})).only_kinds(|k| Class::of(k).is_replaced()));
    assert!(f(json!({"kinds": [0, 10050, 10390]})).only_kinds(|k| Class::of(k).is_replaced()));
    assert!(!f(json!({})).only_kinds(|_| true));
    let g = f(json!({"#h": ["a", "b"], "#p": [ME], "#d": ["x"]}));
    assert_eq!(g.tag_names().collect::<Vec<_>>(), b"dhp");
    let mut g = g;
    g.retain_tag_values(b'h', |v| v != "a");
    assert_eq!(g.tag(b'h').unwrap().len(), 1);
    g.retain_tag_values(b'h', |_| false);
    assert!(g.never(), "every group taken out: nothing left to ask");
    g.set_tag(b'h', None).unwrap();
    assert!(g.tag(b'h').is_none());
    assert!(g.set_tag(b'p', Some(vec!["x".into()])).is_err(), "checked as when read");
    g.set_kinds(Some(vec![9, 1, 1]));
    assert_eq!(g.kinds(), Some(&[1, 9][..]));
    let mut a = f(json!({"authors": [ME, OTHER]}));
    a.retain_authors(|k| k.to_hex() != ME);
    assert_eq!(a.authors().unwrap().len(), 1);
}

#[test]
fn matching_follows_nip01() {
    let f = |v: Value| filter(v).unwrap();
    let wrap = ev(&raw(1059, json!([["p", ME], ["expiration", "1900000000"]]), "x", 100));
    assert!(f(json!({"kinds": [1059, 21059], "#p": [ME], "since": 100})).matches(&wrap), "since inclusive");
    assert!(f(json!({"kinds": [1059], "#p": [ME], "until": 100})).matches(&wrap), "until inclusive");
    assert!(!f(json!({"kinds": [1059], "#p": [ME], "since": 101})).matches(&wrap));
    assert!(!f(json!({"kinds": [1059], "#p": [ME], "until": 99})).matches(&wrap));
    assert!(!f(json!({"kinds": [1059], "#p": [OTHER]})).matches(&wrap));
    assert!(f(json!({"#p": [OTHER, ME]})).matches(&wrap), "values ORed");
    assert!(!f(json!({"kinds": [9]})).matches(&wrap));
    assert!(f(json!({})).matches(&wrap), "an empty filter matches all");
    assert!(f(json!({"limit": 0})).matches(&wrap), "limit takes no part");
    assert!(!f(json!({"kinds": []})).matches(&wrap), "an empty list matches nothing");
    assert!(!f(json!({"#p": []})).matches(&wrap));
    assert!(f(json!({"authors": [ME]})).matches(&wrap));
    assert!(!f(json!({"authors": [OTHER]})).matches(&wrap));
    assert!(f(json!({"ids": ["0".repeat(64)]})).matches(&wrap));
    let post = ev(&raw(1390, json!([["h", "c1"], ["s", "s1"], ["c", "feed"], ["e", OTHER]]), "x", 100));
    assert!(f(json!({"kinds": [1390], "#h": ["c1"], "#s": ["s1"], "#c": ["feed"]})).matches(&post), "tags ANDed");
    assert!(!f(json!({"kinds": [1390], "#h": ["c1"], "#s": ["s2"], "#c": ["feed"]})).matches(&post));
    assert!(f(json!({"#h": ["c1"], "#e": [OTHER]})).matches(&post));
    assert!(!f(json!({"#t": ["x"]})).matches(&post), "a tag the event has not");
    // A tag of its name alone is "" to a filter; an addressable event
    // without d has d "".
    let bare = ev(&raw(1, json!([["t"]]), "", 1));
    assert!(f(json!({"#t": [""]})).matches(&bare));
    let card = ev(&raw(30390, json!([]), "", 1));
    assert!(f(json!({"#d": [""]})).matches(&card));
    assert!(!f(json!({"#d": [""]})).matches(&ev(&raw(30390, json!([["d", "x"]]), "", 1))));
    assert!(!f(json!({"#d": [""]})).matches(&ev(&raw(1, json!([]), "", 1))), "a regular one has no d");
    // Names are case-sensitive; only one-letter names are tags to ask.
    let upper = ev(&raw(1, json!([["P", "x"], ["pp", "x"]]), "", 1));
    assert!(f(json!({"#P": ["x"]})).matches(&upper));
    assert!(!f(json!({"#p": [ME]})).matches(&upper));
    // A value strfry did not index is never matched (and never asked).
    let long = ev(&raw(1, json!([["t", "v".repeat(256)]]), "", 1));
    assert_eq!(long.indexed_tags().count(), 0);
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
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len() as u64) as usize]
    }
    fn some<T: Clone>(&mut self, of: &[T], max: u64) -> Vec<T> {
        (0..self.below(max + 1)).map(|_| self.pick(of).clone()).collect()
    }
}

/// `Filter::matches` written again the plainest way, on the JSON values.
fn reference_matches(f: &Value, e: &Value) -> bool {
    let has = |key: &str, v: &Value| f.get(key).is_none_or(|list| list.as_array().unwrap().contains(v));
    if !has("ids", &e["id"]) || !has("authors", &e["pubkey"]) || !has("kinds", &e["kind"]) {
        return false;
    }
    let t = e["created_at"].as_u64().unwrap();
    if f.get("since").is_some_and(|s| t < s.as_u64().unwrap()) || f.get("until").is_some_and(|u| t > u.as_u64().unwrap()) {
        return false;
    }
    let kind = e["kind"].as_u64().unwrap();
    let tags = e["tags"].as_array().unwrap();
    for (key, values) in f.as_object().unwrap() {
        let Some(name) = key.strip_prefix('#') else { continue };
        let values = values.as_array().unwrap();
        let mut any = tags.iter().any(|tag| {
            let tag = tag.as_array().unwrap();
            tag[0] == name && values.contains(tag.get(1).unwrap_or(&json!("")))
        });
        let has_d = tags.iter().any(|tag| tag[0] == "d");
        if name == "d" && (30000..40000).contains(&kind) && !has_d {
            any |= values.contains(&json!(""));
        }
        if !any {
            return false;
        }
    }
    true
}

#[test]
fn matching_agrees_with_a_plain_reference_on_random_events() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let hexes: Vec<String> = (0..4).map(|i| format!("{i:x}").repeat(64)).collect();
    let words = ["", "a", "b", "veydan", "feed"];
    let kinds = [0u16, 1, 3, 9, 1059, 1390, 10050, 10390, 20009, 21059, 30078, 30315, 30390];
    let names = ["p", "e", "h", "d", "c", "t", "subject"];
    let mut checked = 0;
    let mut matched = 0;
    for _ in 0..400 {
        let tags: Vec<Value> = (0..rng.below(5))
            .map(|_| {
                let name = *rng.pick(&names);
                let value = if name == "p" || name == "e" { rng.pick(&hexes).clone() } else { rng.pick(&words).to_string() };
                if name != "p" && name != "e" && rng.below(5) == 0 { json!([name]) } else { json!([name, value]) }
            })
            .collect();
        let mut v = raw(*rng.pick(&kinds), Value::Array(tags), "x", 100 + rng.below(5));
        v["id"] = json!(rng.pick(&hexes));
        v["pubkey"] = json!(rng.pick(&hexes));
        let event = ev(&v);
        let event_json: Value = serde_json::from_str(event.json()).unwrap();
        for _ in 0..50 {
            let mut f = serde_json::Map::new();
            if rng.below(4) == 0 {
                f.insert("ids".into(), json!(rng.some(&hexes, 2)));
            }
            if rng.below(3) == 0 {
                f.insert("authors".into(), json!(rng.some(&hexes, 2)));
            }
            if rng.below(2) == 0 {
                f.insert("kinds".into(), json!(rng.some(&kinds, 3)));
            }
            for name in ["p", "e", "h", "d", "c"] {
                if rng.below(4) == 0 {
                    let pool: Vec<String> =
                        if name == "p" || name == "e" { hexes.clone() } else { words.iter().map(|w| w.to_string()).collect() };
                    f.insert(format!("#{name}"), json!(rng.some(&pool, 3)));
                }
            }
            if rng.below(3) == 0 {
                f.insert("since".into(), json!(100 + rng.below(5)));
            }
            if rng.below(3) == 0 {
                f.insert("until".into(), json!(100 + rng.below(5)));
            }
            let fv = Value::Object(f);
            let Ok(parsed) = Filter::from_value(&fv, &FilterLimits { max_tag_names: 5 }) else {
                panic!("{fv}");
            };
            let want = reference_matches(&fv, &event_json);
            assert_eq!(parsed.matches(&event), want, "{fv} on {}", event.json());
            // A filter that matches an event listens on a key it travels under.
            if want {
                matched += 1;
                if let Listen::Keys(keys) = parsed.listen() {
                    let under = event.live_keys();
                    assert!(keys.iter().any(|k| under.contains(k)), "{fv} on {}: {keys:?} vs {under:?}", event.json());
                }
            }
            checked += 1;
        }
    }
    assert_eq!(checked, 20_000);
    assert!(matched > 1_000, "the generator makes matches too: {matched}");
}

// ---- frames ----

fn parse(frame: &str) -> Result<ClientMsg, MsgError> {
    ClientMsg::parse(frame, &ML)
}

#[test]
fn every_verb_of_a_client_is_read() {
    let keys = n::Keys::generate();
    let text = wrap_to(&keys, ME);
    let Ok(ClientMsg::Event(e)) = parse(&format!("[\"EVENT\",{text}]")) else { panic!() };
    assert_eq!(e.json(), text);
    let Ok(ClientMsg::Event(e)) = parse(&format!(" [ \"EVENT\" ,\n {text} ] ")) else { panic!() };
    assert_eq!(e.json(), text);
    let auth = signed(&keys, kind::AUTH, &[&["challenge", "c1"], &["relay", "wss://r.example.org/?key=k"]], "", NOW);
    let Ok(ClientMsg::Auth(a)) = parse(&format!("[\"AUTH\",{auth}]")) else { panic!() };
    assert_eq!(a.first_value("challenge"), Some("c1"));
    let req = json!(["REQ", "dm-live", {"kinds": [1059, 21059], "#p": [ME], "since": 5}, {"kinds": [0], "authors": [OTHER]}]);
    let Ok(ClientMsg::Req { sub, filters }) = parse(&req.to_string()) else { panic!() };
    assert_eq!((sub.as_str(), filters.len()), ("dm-live", 2));
    assert!(matches!(parse(r#"["REQ","s"]"#), Ok(ClientMsg::Req { filters, .. }) if filters.is_empty()), "the policy refuses it");
    assert!(matches!(parse(r#"["COUNT","c",{"kinds":[0]}]"#), Ok(ClientMsg::Count { .. })));
    assert!(matches!(parse(r#"["CLOSE","s"]"#), Ok(ClientMsg::Close(s)) if &*s == "s"));
    let neg = json!(["NEG-OPEN", "n", {"kinds": [1059], "#p": [ME]}, "6100000200"]);
    assert!(matches!(parse(&neg.to_string()), Ok(ClientMsg::NegOpen { message, .. }) if message == "6100000200"));
    assert!(matches!(parse(r#"["NEG-MSG","n","61"]"#), Ok(ClientMsg::NegMsg { .. })));
    assert!(matches!(parse(r#"["NEG-CLOSE","n"]"#), Ok(ClientMsg::NegClose(_))));
    // An escape in the verb, or more parts after the event: the whole way.
    let Ok(ClientMsg::Event(e)) = parse(&format!("[\"\\u0045VENT\",{text}]")) else { panic!() };
    assert!(e.verify());
    assert!(matches!(parse(&format!("[\"EVENT\",{text},1]")), Ok(ClientMsg::Event(_))));
    assert!(matches!(parse(r#"["RE\u0051","s",{"kinds":[1]}]"#), Ok(ClientMsg::Req { .. })));
}

#[test]
fn an_event_frame_held_as_bytes_is_not_copied() {
    let keys = n::Keys::generate();
    let frame = bytes::Bytes::from(format!("[\"EVENT\",{}]", wrap_to(&keys, ME)));
    let Ok(ClientMsg::Event(e)) = ClientMsg::parse_bytes(frame.clone(), &ML) else { panic!() };
    let at = e.json_bytes().as_ptr() as usize;
    assert!((frame.as_ptr() as usize..frame.as_ptr() as usize + frame.len()).contains(&at));
    assert!(ClientMsg::parse_bytes(bytes::Bytes::from_static(b"[\"EVENT\",\xff]"), &ML).is_err());
}

#[test]
fn a_frame_that_does_not_read_says_what_its_answer_needs() {
    let e = |frame: &str| parse(frame).unwrap_err();
    for frame in ["not json", "{\"a\":1}", "[]", "[1,\"s\"]", "[\"EVENT\"", ""] {
        let m = e(frame);
        assert!(m.verb.is_none() && m.sub.is_none() && m.event_id.is_none(), "{frame}: {m:?}");
    }
    assert_eq!(e("[1]").to_string(), "a message is a JSON array with its verb first");
    assert!(matches!(e(r#"["HELLO",1]"#).kind, MsgErrorKind::UnknownVerb(v) if v == "HELLO"));
    // A key twice anywhere: unreadable, a NOTICE.
    let m = e(r##"["REQ","x",{"kinds":[1059],"#p":["a"],"#p":["b"]}]"##);
    assert!(matches!(m.kind, MsgErrorKind::Json(ref t) if t.contains("twice")) && m.sub.is_none());
    let twice = format!(r#"["EVENT",{{"pubkey":"{ME}","pubkey":"{OTHER}"}}]"#);
    assert!(matches!(e(&twice).kind, MsgErrorKind::Json(_)));
    // Subscription ids: 1..=max bytes.
    assert!(matches!(e(r#"["REQ","",{}]"#).kind, MsgErrorKind::SubId { max: 64 }));
    assert!(matches!(e(&format!("[\"REQ\",\"{}\",{{}}]", "s".repeat(65))).kind, MsgErrorKind::SubId { .. }));
    assert!(parse(&format!("[\"REQ\",\"{}\",{{}}]", "s".repeat(64))).is_ok());
    assert!(matches!(e(r#"["CLOSE",5]"#).kind, MsgErrorKind::SubId { .. }));
    // A bad filter: the question's sub, for a CLOSED.
    let m = e(r#"["REQ","q",{"kinds":[1]},{"kinds":["x"]}]"#);
    assert_eq!((m.verb, m.sub.as_deref()), (Some(Verb::Req), Some("q")));
    assert_eq!(m.kind, MsgErrorKind::Filter(FilterError::Kinds));
    assert_eq!(m.to_string(), "kinds are numbers 0..65535");
    let m = e(&json!(["NEG-OPEN", "n", {"kinds": [1059]}]).to_string());
    assert_eq!(m.to_string(), "NEG-OPEN is [\"NEG-OPEN\", <id>, <filter>, <message>]");
    assert_eq!(m.sub.as_deref(), Some("n"));
    assert!(matches!(e(r#"["NEG-MSG","n"]"#).kind, MsgErrorKind::Shape(_)));
    // A bad event that reads as JSON: its id, for an OK false.
    let bad = raw(1, json!([["p", "short"]]), "", NOW);
    let m = e(&format!("[\"EVENT\",{bad}]"));
    assert_eq!(m.kind, MsgErrorKind::Event(EventError::FixedTag('p')));
    assert_eq!(m.event_id.map(|i| i.to_hex()), Some("0".repeat(64)));
    let m = e(&json!(["\u{45}VENT", with(bad.clone(), "kind", json!("x"))]).to_string().replace("EVENT", "\\u0045VENT"));
    assert_eq!((m.kind, m.event_id.is_some()), (MsgErrorKind::Event(EventError::Kind), true));
    let m = e(&format!("[\"EVENT\",{}]", with(bad, "id", json!("nope"))));
    assert!(m.event_id.is_none(), "no id to answer: a NOTICE");
    assert!(matches!(e(r#"["EVENT","sub",{}]"#).kind, MsgErrorKind::Shape(_)));
    assert!(matches!(e(r#"["AUTH"]"#).kind, MsgErrorKind::Shape(_)));
    // A fault in the event and broken JSON after it: unreadable.
    let m = e(r#"["EVENT",{"id":"x","kind":1,]"#);
    assert!(matches!(m.kind, MsgErrorKind::Json(_)), "{m:?}");
}

#[test]
fn a_client_frame_goes_round() {
    let keys = n::Keys::generate();
    let event = Event::parse(&signed(&keys, 9, &[&["h", "g1"]], "m \"q\"", NOW)).unwrap();
    let sub = |s: &str| SubId::new(s, 64).unwrap();
    let f = |v: Value| filter(v).unwrap();
    for msg in [
        ClientMsg::Event(event.clone()),
        ClientMsg::Auth(event),
        ClientMsg::Req { sub: sub("a \"b\""), filters: vec![f(json!({"kinds": [1059], "#p": [ME], "since": 3})), f(json!({}))] },
        ClientMsg::Count { sub: sub("c"), filters: vec![f(json!({"kinds": [9], "#h": ["x"]}))] },
        ClientMsg::Close(sub("a")),
        ClientMsg::NegOpen { sub: sub("n"), filter: f(json!({"ids": [OTHER]})), message: "61".into() },
        ClientMsg::NegMsg { sub: sub("n"), message: "6162".into() },
        ClientMsg::NegClose(sub("n")),
    ] {
        let text = msg.to_json();
        assert_eq!(parse(&text).unwrap(), msg, "{text}");
        serde_json::from_str::<Value>(&text).unwrap();
    }
}

#[test]
fn a_relay_frame_is_written_with_the_event_spliced_in() {
    let keys = n::Keys::generate();
    let text = wrap_to(&keys, ME);
    let e = Event::parse(&text).unwrap();
    let id = *e.id();
    assert_eq!(RelayMsg::Event { sub: "dm-live", event: &e }.to_json(), format!("[\"EVENT\",\"dm-live\",{text}]"));
    let rows: Vec<(RelayMsg, Value)> = vec![
        (RelayMsg::Eose("s"), json!(["EOSE", "s"])),
        (RelayMsg::Ok { id: &id, taken: true, message: "" }, json!(["OK", id.to_hex(), true, ""])),
        (
            RelayMsg::Ok { id: &id, taken: false, message: "invalid: \"x\"\n" },
            json!(["OK", id.to_hex(), false, "invalid: \"x\"\n"]),
        ),
        (RelayMsg::Closed { sub: "s", message: "restricted: x" }, json!(["CLOSED", "s", "restricted: x"])),
        (RelayMsg::Notice("invalid: y"), json!(["NOTICE", "invalid: y"])),
        (RelayMsg::Auth("c0ffee"), json!(["AUTH", "c0ffee"])),
        (RelayMsg::Count { sub: "c", count: 0 }, json!(["COUNT", "c", {"count": 0}])),
        (RelayMsg::NegMsg { sub: "n", message: "61" }, json!(["NEG-MSG", "n", "61"])),
        (RelayMsg::NegErr { sub: "n", message: "error: x" }, json!(["NEG-ERR", "n", "error: x"])),
    ];
    for (msg, want) in rows {
        let text = msg.to_json();
        assert_eq!(text, want.to_string(), "compact, as serde_json writes it");
    }
    let mut buf = b"tail:".to_vec();
    RelayMsg::Eose("s").write(&mut buf);
    assert_eq!(buf, b"tail:[\"EOSE\",\"s\"]", "appended");
}

#[test]
fn the_verb_is_peeked_without_reading_the_rest() {
    assert_eq!(peek_verb(r#"["EVENT",{"id":"x"}]"#).map(|v| v.0), Some("EVENT"));
    assert_eq!(peek_verb(" \n[ \"REQ\" ,\"s\",{}]").map(|v| v.0), Some("REQ"));
    assert_eq!(peek_verb(r#"["RE\u0051","s",{}]"#), None, "an escape: read it whole");
    assert_eq!(peek_verb(r#"{"REQ":1}"#), None);
    assert_eq!(peek_verb("[1]"), None);
}

#[test]
fn a_subscription_id_is_one_to_max_bytes() {
    assert!(SubId::new("", 64).is_none());
    assert!(SubId::new("a", 64).is_some());
    assert!(SubId::new(&"é".repeat(32), 64).is_some(), "bytes, not chars");
    assert!(SubId::new(&"é".repeat(33), 64).is_none());
    assert_eq!(SubId::new("x", 1).unwrap().as_str(), "x");
}

// ---- live keys and routing ----

#[test]
fn an_event_travels_under_its_author_id_and_tags() {
    let e = ev(&raw(1390, json!([["h", "c1"], ["p", OTHER], ["p", OTHER], ["e", OTHER], ["subject", "x"], ["t", "v".repeat(300)]]), "", 1));
    let keys = e.live_keys();
    let me = PubKey::from_hex(ME).unwrap();
    let other = PubKey::from_hex(OTHER).unwrap();
    assert_eq!(
        keys,
        vec![
            LiveKey::Author(me),
            LiveKey::Id(EventId([0; 32])),
            LiveKey::H("c1".into()),
            LiveKey::P(other),
            LiveKey::Tag(b'e', OTHER.into()),
        ],
        "each once; no long value, no long name"
    );
    let card = ev(&raw(30390, json!([]), "", 1));
    assert!(card.live_keys().contains(&LiveKey::Tag(b'd', "".into())));
}

#[test]
fn the_routing_key_keeps_a_mailbox_in_one_part() {
    let me = PubKey::from_hex(ME).unwrap();
    let wrap = ev(&raw(1059, json!([["p", OTHER], ["p", ME]]), "", 1));
    assert_eq!(wrap.routing_key(), RoutingKey::Mailbox(PubKey::from_hex(OTHER).unwrap()), "the first p");
    assert_eq!(ev(&raw(9, json!([["h", "g1"], ["h", "g2"]]), "", 1)).routing_key(), RoutingKey::Group("g1"));
    assert_eq!(ev(&raw(1390, json!([["h", "c1"]]), "", 1)).routing_key(), RoutingKey::Group("c1"));
    assert_eq!(ev(&raw(30390, json!([["h", "c1"], ["d", "x"]]), "", 1)).routing_key(), RoutingKey::Author(me), "addressable: by its author");
    assert_eq!(ev(&raw(0, json!([]), "", 1)).routing_key(), RoutingKey::Author(me));
    assert_eq!(ev(&raw(1059, json!([]), "", 1)).routing_key(), RoutingKey::Author(me), "a wrap without p");
    assert_eq!(ev(&raw(14, json!([["p", OTHER]]), "", 1)).routing_key(), RoutingKey::Author(me), "only a wrap goes by p");
    // FNV-1a 64: "a" is 0xaf63dc4c8601ec8c, "foobar" 0x85944171f73967e8.
    assert_eq!(RoutingKey::Group("a").part(u32::MAX), (0xaf63_dc4c_8601_ec8c_u64 % u64::from(u32::MAX)) as u32);
    assert_eq!(RoutingKey::Group("foobar").part(1000), (0x8594_4171_f739_67e8_u64 % 1000) as u32);
    assert_eq!(RoutingKey::Group("x").part(0), 0, "no parts is one part");
    assert_eq!(RoutingKey::Mailbox(me).part(64), RoutingKey::Author(me).part(64), "a key is a key");
}

#[test]
fn a_filter_listens_on_the_key_that_names_its_events() {
    let f = |v: Value| filter(v).unwrap().listen();
    let me = PubKey::from_hex(ME).unwrap();
    let other = PubKey::from_hex(OTHER).unwrap();
    assert_eq!(f(json!({"kinds": [1059, 21059], "#p": [ME], "since": 1})), Listen::Keys(vec![LiveKey::P(me)]));
    assert_eq!(f(json!({"kinds": [9, 20009], "#h": ["g1", "g2"]})), Listen::Keys(vec![LiveKey::H("g1".into()), LiveKey::H("g2".into())]));
    assert_eq!(f(json!({"kinds": [0], "authors": [ME, OTHER]})), Listen::Keys(vec![LiveKey::Author(me), LiveKey::Author(other)]));
    assert_eq!(
        f(json!({"kinds": [30315], "authors": [ME, OTHER], "#d": ["veydan"]})),
        Listen::Keys(vec![LiveKey::Author(me), LiveKey::Author(other)]),
        "a d every beat shares is no key to listen on"
    );
    assert_eq!(f(json!({"kinds": [1390], "#h": ["c1"], "#c": ["feed"]})), Listen::Keys(vec![LiveKey::H("c1".into())]));
    assert_eq!(f(json!({"kinds": [30078], "#d": ["code"], "limit": 0})), Listen::Keys(vec![LiveKey::Tag(b'd', "code".into())]));
    assert_eq!(f(json!({"ids": [OTHER], "#p": [ME, OTHER]})), Listen::Keys(vec![LiveKey::Id(EventId(other.0))]));
    assert_eq!(f(json!({"#p": [ME], "authors": [OTHER]})), Listen::Keys(vec![LiveKey::P(me)]), "a tie: p first");
    assert_eq!(f(json!({"kinds": [0], "limit": 0})), Listen::Everything);
    assert_eq!(f(json!({})), Listen::Everything);
    assert_eq!(f(json!({"ids": []})), Listen::Keys(vec![]), "matches nothing: listens on nothing");
}
