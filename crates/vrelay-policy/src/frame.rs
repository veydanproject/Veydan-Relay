// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! One text frame of a client, as the old stack read it: vguard first, and
//! strfry behind it for what vguard passed on (the recorded
//! answers of the old stack).
//!
//! vguard read REQ, COUNT, NEG-OPEN and AUTH itself (and EVENT on a server
//! that is not open, or while somebody is denied); everything else went to
//! strfry as it came, which then said what it said of it. So the words of a
//! frame vrelay-proto did not read depend on its verb, and some frames
//! vrelay-proto reads were refused by strfry (a frame that does not start
//! with `[`, a CLOSE of three parts, a subscription id with a quote in it):
//! [`judge`] keeps both.
//!
//! Where strfry's words carried the text of its JSON parser (tao json) or
//! vguard's carried serde's, the verb and the prefix are kept and the
//! detail is ours: those are listed as deliberate differences.

use std::time::Instant;

use bytes::Bytes;
use serde_json::{Map, Value};
use vrelay_proto::{json, peek_verb, ClientMsg, EventError, FilterError, MsgError, MsgErrorKind, MsgLimits, SubId};

use crate::lists::Lists;
use crate::read::{hex_fault, sub_fault};
use crate::session::{Session, Settings};
use crate::words::{self, Frame, OkId};
use crate::{auth, read, write, Action, Question, Reply, Verdict, WriteVerdict};

/// The longest subscription id vguard took (session.rs:22): above it its
/// own NOTICE, at or below it strfry's words.
const VGUARD_SUB_ID: usize = 256;

fn notice(text: String) -> Reply {
    Reply::send(vec![Frame::notice(text)])
}

fn strfry(text: &str) -> Reply {
    Reply::send(vec![words::strfry_notice(text)])
}

/// One text frame of a client, at `now` (unix seconds) and `at`; `limits`
/// those of `ClientMsg::parse_bytes`. Held frames are judged again by the
/// same call after [`Session::wait_over`].
pub fn judge(session: &mut Session, settings: &Settings, lists: &Lists, frame: &Bytes, limits: &MsgLimits, now: u64, at: Instant) -> Action {
    judge_with(session, settings, lists, frame, limits, now, at, &mut |_| true)
}

/// [`judge`], with `spend` asked once for every EVENT before its id and
/// signature are checked (past the wait for the AUTH and the lists, which
/// check none): false refuses it `OK false "rate-limited: slow down"`
/// unchecked, so a flood of bad signatures costs the caller's tokens, not
/// a check each (the third security review, F-D). An AUTH is no write and
/// asks nothing of it.
#[allow(clippy::too_many_arguments)]
pub fn judge_with(
    session: &mut Session,
    settings: &Settings,
    lists: &Lists,
    frame: &Bytes,
    limits: &MsgLimits,
    now: u64,
    at: Instant,
    spend: &mut dyn FnMut(&vrelay_proto::Event) -> bool,
) -> Action {
    let Ok(text) = std::str::from_utf8(frame) else {
        return Action::Reply(notice(format!("invalid: {}", words::NOT_A_MESSAGE)));
    };
    let msg = match ClientMsg::parse_bytes(frame.clone(), limits) {
        Ok(m) => m,
        Err(e) => {
            let reply = unread(session, settings, lists, text, &e, now);
            if let Some(sub) = &reply.ends {
                session.close(sub);
                session.close_sync(sub);
            }
            return Action::Reply(reply);
        }
    };
    // strfry read only a frame that starts with `[` (RelayIngester.cpp:18, 85).
    let strfry_reads = text.starts_with('[');
    let unparseable = || Action::Reply(strfry("bad msg: unparseable message"));
    let verdict = |session: &mut Session, v: Verdict| match v {
        Verdict::Pass(run) if !strfry_reads => {
            if !run.replaces {
                session.close(&run.sub);
                session.close_sync(&run.sub);
            }
            unparseable()
        }
        Verdict::Pass(run) => Action::Run(run),
        Verdict::Hold { challenge, .. } => Action::Hold { challenge },
        Verdict::Refuse(r) | Verdict::Answer(r) => Action::Reply(r),
    };
    match msg {
        ClientMsg::Event(e) => match write::write_with(session, settings, lists, &e, now, at, spend) {
            WriteVerdict::Take if !strfry_reads => unparseable(),
            WriteVerdict::Take => Action::Take(e),
            WriteVerdict::Hold { challenge } => Action::Hold { challenge },
            WriteVerdict::Refuse(f) => Action::Reply(Reply::send(vec![f])),
        },
        ClientMsg::Auth(e) => Action::Reply(Reply::send(vec![auth::auth(session, settings, lists, &e, now)])),
        ClientMsg::Req { sub, filters } => {
            let v = read::read(session, settings, lists, Question::Req { sub, filters });
            verdict(session, v)
        }
        ClientMsg::Count { sub, filters } => {
            let v = read::read(session, settings, lists, Question::Count { sub, filters });
            verdict(session, v)
        }
        ClientMsg::NegOpen { sub, filter, message } => {
            let v = read::read(session, settings, lists, Question::NegOpen { sub, filter, message });
            verdict(session, v)
        }
        // vguard passed these on unread: strfry's checks.
        _ if !strfry_reads => unparseable(),
        ClientMsg::Close(sub) => match strfry_close(text) {
            Some(r) => Action::Reply(r),
            None => {
                session.close(&sub);
                Action::Close(sub)
            }
        },
        ClientMsg::NegClose(sub) => match sub_fault(&sub) {
            Some(why) => Action::Reply(strfry(&format!("negentropy error: {why}"))),
            None => {
                session.close_sync(&sub);
                Action::CloseSync(sub)
            }
        },
        ClientMsg::NegMsg { sub, message } => match hex_fault(&message).or_else(|| sub_fault(&sub).map(str::to_string)) {
            Some(why) => Action::Reply(strfry(&format!("negentropy error: {why}"))),
            None => Action::SyncMsg { sub, message },
        },
    }
}

/// vguard's way to the verb: the plain string first, or the whole frame
/// read strictly (session.rs:61-70).
fn vguard_verb(text: &str) -> Option<String> {
    if let Some((v, _)) = peek_verb(text) {
        return Some(v.to_string());
    }
    match json::parse_strict(text) {
        Ok(Value::Array(items)) => items.first().and_then(Value::as_str).map(str::to_string),
        _ => None,
    }
}

/// The parts of a frame read strictly, or why not (message.rs:32-38).
fn parts(text: &str) -> Result<Vec<Value>, String> {
    match json::parse_strict(text)? {
        Value::Array(items) if items.first().is_some_and(Value::is_string) => Ok(items),
        _ => Err("a message is an array with its verb first".into()),
    }
}

/// What a frame vrelay-proto did not read is answered with.
fn unread(session: &Session, settings: &Settings, lists: &Lists, text: &str, e: &MsgError, now: u64) -> Reply {
    // Too long to hold an event the relay takes: answered unread, as its
    // event would be once read (strfry's words, events.cpp:166), so the
    // cost of such a frame is its length, not its shape.
    if let MsgErrorKind::TooLarge { .. } = e.kind {
        return match e.event_id {
            Some(id) => Reply::send(vec![Frame::ok(id, false, format!("invalid: {e}"))]),
            None => notice(format!("invalid: {e}")),
        };
    }
    let Some(verb) = vguard_verb(text) else {
        // session.rs:250-252.
        return notice(format!("invalid: {}", words::NOT_A_MESSAGE));
    };
    let event_by_vguard = !settings.is_open() || lists.denying();
    let by_vguard = matches!(verb.as_str(), "REQ" | "COUNT" | "NEG-OPEN" | "AUTH") || (verb == "EVENT" && event_by_vguard && !session.is_peer());
    if !by_vguard {
        return by_strfry(settings, text, &verb, e, now);
    }
    let items = match parts(text) {
        Ok(items) => items,
        // session.rs:382-385: serde's words, after `invalid: `.
        Err(why) => return notice(format!("invalid: {why}")),
    };
    match verb.as_str() {
        "AUTH" => unread_auth(&items, e),
        "EVENT" => by_strfry(settings, text, &verb, e, now),
        _ => unread_question(&items, &verb, e),
    }
}

/// An AUTH that did not read: vguard's words (session.rs:526-542,
/// auth.rs:26-35, 64-65).
fn unread_auth(items: &[Value], e: &MsgError) -> Reply {
    let Some(event) = items.get(1) else {
        return notice(format!("invalid: {}", words::AUTH_CARRIES_AN_EVENT));
    };
    let id: String = event.get("id").and_then(Value::as_str).unwrap_or_default().chars().take(vrelay_proto::ID_HEX_LEN).collect();
    let why = match &e.kind {
        // serde's own words for a missing field.
        MsgErrorKind::Event(EventError::Missing(field)) => format!("missing field `{field}`"),
        // serde's were `invalid type: …, expected struct EventIntermediate`.
        MsgErrorKind::Shape(_) => "not an object".into(),
        MsgErrorKind::Event(ev) => proto_event_words(ev),
        _ => e.to_string(),
    };
    Reply::send(vec![Frame::ok(OkId::Text(id), false, format!("invalid: {}", words::auth_not_an_event(&why)))])
}

/// A REQ, a COUNT or a NEG-OPEN that did not read (session.rs:381-511,
/// then strfry's words for what vguard passed on).
fn unread_question(items: &[Value], verb: &str, e: &MsgError) -> Reply {
    let raw = items.get(1).and_then(Value::as_str).filter(|s| !s.is_empty() && s.len() <= VGUARD_SUB_ID);
    let Some(raw) = raw else {
        return notice(format!("invalid: a subscription id is a string of 1 to {VGUARD_SUB_ID} bytes"));
    };
    let sync = verb == "NEG-OPEN";
    match &e.kind {
        // Longer than vrelay takes, as long as vguard took: strfry's words
        // (Subscription.h:13), a CLOSED for a REQ (RelayIngester.cpp:57) and a
        // NOTICE for a sync (76).
        MsgErrorKind::SubId { .. } => {
            let why = "invalid subscription id length";
            match SubId::new(raw, VGUARD_SUB_ID) {
                Some(sub) if !sync => Reply::send(vec![words::strfry_bad_req(&sub, why)]),
                _ => strfry(&format!("negentropy error: {why}")),
            }
        }
        // session.rs:461-462: four parts, else NEG-ERR; with four, a message
        // that is no string went to strfry (RelayIngester.cpp:296).
        MsgErrorKind::Shape(s) if sync => match (&e.sub, items.len()) {
            (_, 4) => strfry("negentropy error: negentropy payload not a string"),
            (Some(sub), _) => Reply::ending(vec![Frame::neg_err(sub, format!("invalid: {s}"))], sub),
            (None, _) => notice(format!("invalid: {s}")),
        },
        MsgErrorKind::Filter(f) => {
            let Some(sub) = &e.sub else {
                return notice(format!("invalid: {e}"));
            };
            let (by_vguard, text) = filter_words(f);
            match (by_vguard, sync) {
                (true, true) => Reply::ending(vec![Frame::neg_err(sub, format!("invalid: {text}"))], sub),
                // A COUNT holds no subscription (session.rs:443).
                (true, false) if verb == "REQ" => Reply::ending(vec![Frame::closed(sub, format!("invalid: {text}"))], sub),
                (true, false) => Reply::send(vec![Frame::closed(sub, format!("invalid: {text}"))]),
                (false, true) => strfry(&format!("negentropy error: {text}")),
                (false, false) => Reply::send(vec![words::strfry_bad_req(sub, &text)]),
            }
        }
        _ => notice(format!("invalid: {e}")),
    }
}

/// The words of a filter vguard or strfry did not read, and whether it was
/// vguard: vguard's are `invalid: …` and end an open subscription of the id
/// (session.rs:436-446); strfry's are `ERROR: bad req: …` and leave it
/// (RelayIngester.cpp:57, before a subscription is replaced).
fn filter_words(e: &FilterError) -> (bool, String) {
    match e {
        // policy.rs:79-123: what vguard read itself.
        FilterError::Json(j) => (true, j.clone()),
        FilterError::NotObject | FilterError::Ids | FilterError::Kinds => (true, e.to_string()),
        FilterError::NotList(k) | FilterError::NotStrings(k) if matches!(k.as_str(), "ids" | "kinds" | "#p" | "#h") => (true, e.to_string()),
        // strfry filters.h:130.
        FilterError::NotList(k) => (false, format!("{k} not an array")),
        // strfry filters.h:193; tao's get_string of another type (its words
        // are not pinned).
        FilterError::NotStrings(k) => (false, format!("error parsing {k}: not a string")),
        // strfry filters.h:157, 28-29: a key of the wrong length.
        FilterError::Authors => (false, "error parsing authors: filter item too small".into()),
        // strfry filters.h:193, 28-29.
        FilterError::FixedTag(c) => (false, format!("error parsing #{c}: filter item too small")),
        FilterError::TagValueTooLong(c) => (false, format!("error parsing #{c}: filter item too large")),
        // strfry filters.h:196-200.
        FilterError::Number(k) => (false, format!("error parsing {k}")),
        // strfry filters.h:202.
        FilterError::UnknownKey(k) => (false, format!("unrecognised filter item: {k}")),
        // strfry filters.h:190, 193.
        FilterError::TagName(k) => (false, format!("error parsing {k}: unindexed tag filter")),
        // strfry filters.h:206.
        FilterError::TooManyTags { .. } => (false, "too many tags in filter".into()),
        // vrelay's own bounds of a list (neither had them): vguard's form,
        // `invalid:`, which ends an open subscription of the id.
        FilterError::TooLong { .. } | FilterError::TooBroad { .. } => (true, e.to_string()),
    }
}

/// What strfry said of a frame vguard passed on unread (RelayIngester.cpp).
fn by_strfry(settings: &Settings, text: &str, verb: &str, e: &MsgError, now: u64) -> Reply {
    if !text.starts_with('[') {
        return strfry("bad msg: unparseable message");
    }
    let items = match json::parse_strict(text) {
        Ok(Value::Array(items)) => items,
        // tao's words (`tao::json::events::from_string:1:16: expected value`)
        // are not ours: the prefix, then serde's.
        Ok(_) => return strfry("bad msg: message is not an array"),
        Err(why) => return strfry(&format!("bad msg: {why}")),
    };
    if items.len() < 2 {
        return strfry("bad msg: too few array elements");
    }
    match verb {
        "EVENT" => strfry_event(settings, &items[1], e, now),
        "CLOSE" => strfry_close(text).unwrap_or_else(|| strfry("bad close: invalid subscription id length")),
        v if v.starts_with("NEG-") => strfry_neg(&items, v),
        _ => strfry("bad msg: unknown cmd"),
    }
}

/// A CLOSE as strfry read it (RelayIngester.cpp:229-233); None when it
/// took it.
fn strfry_close(text: &str) -> Option<Reply> {
    let bad = |why: &str| Some(strfry(&format!("bad close: {why}")));
    let Ok(Value::Array(items)) = json::parse_strict(text) else {
        return Some(strfry("bad msg: unparseable message"));
    };
    if items.len() < 2 {
        return Some(strfry("bad msg: too few array elements"));
    }
    if items.len() != 2 {
        return bad("arr too small/big");
    }
    let Some(sub) = items[1].as_str() else {
        return bad("CLOSE subscription id was not a string");
    };
    if sub.is_empty() || SubId::new(sub, VGUARD_SUB_ID).is_none() {
        return bad("invalid subscription id length");
    }
    sub_fault(sub).and_then(bad)
}

/// NEG-MSG, NEG-CLOSE and an unknown NEG- verb as strfry read them
/// (RelayIngester.cpp:69-77, 277-307).
fn strfry_neg(items: &[Value], verb: &str) -> Reply {
    let neg = |why: &str| strfry(&format!("negentropy error: {why}"));
    let Some(sub) = items[1].as_str() else {
        return neg("NEG-OPEN subscription id was not a string");
    };
    match verb {
        "NEG-MSG" => {
            let Some(m) = items.get(2) else {
                // tao's `at` past the end (basic_value.hpp:374).
                return neg(&format!("JSON array index '2' out of bound '{}'", items.len()));
            };
            let Some(m) = m.as_str() else {
                return neg("negentropy payload not a string");
            };
            if let Some(why) = hex_fault(m) {
                return neg(&why);
            }
            neg(sub_fault(sub).unwrap_or("invalid subscription id length"))
        }
        "NEG-CLOSE" => neg(sub_fault(sub).unwrap_or("invalid subscription id length")),
        _ => neg("unknown command"),
    }
}

/// An EVENT strfry did not take (RelayIngester.cpp:32-38): `OK false
/// "invalid: …"` with the id as it came (`?` when it is no string), or a
/// NOTICE when the object has no `id` at all (the lookup of the id for the
/// OK threw, RelayIngester.cpp:35, 88).
fn strfry_event(settings: &Settings, event: &Value, e: &MsgError, now: u64) -> Reply {
    let Value::Object(obj) = event else {
        return Reply::send(vec![Frame::ok(OkId::Text("?".into()), false, "invalid: event is not an object")]);
    };
    let Some(id) = obj.get("id") else {
        return strfry("bad msg: JSON object key \"id\" not found");
    };
    let id = OkId::Text(id.as_str().unwrap_or("?").to_string());
    let why = match strfry_event_fault(settings, obj, now) {
        Some(why) => why,
        // strfry would have taken it; vrelay-proto is stricter (a
        // deliberate difference): its own fault, in strfry's style.
        None => match &e.kind {
            MsgErrorKind::Event(ev) => proto_event_words(ev),
            _ => e.to_string(),
        },
    };
    Reply::send(vec![Frame::ok(id, false, format!("invalid: {why}"))])
}

/// The words of vrelay-proto's own fault of an event, where strfry would
/// have said nothing.
fn proto_event_words(e: &EventError) -> String {
    match e {
        EventError::Missing(field) => format!("JSON object key \"{field}\" not found"),
        other => other.to_string(),
    }
}

/// strfry's hoytech::from_hex with `allowUnevenSize = false`.
fn from_hex(s: &str) -> Result<Vec<u8>, String> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    if !s.len().is_multiple_of(2) {
        return Err("uneven size input to from_hex".into());
    }
    if let Some(c) = s.bytes().find(|c| !c.is_ascii_hexdigit()) {
        return Err(format!("unexpected character in from_hex: {c}"));
    }
    Ok((0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap_or_default()).collect())
}

/// strfry's parseUint64 (misc.cpp:95-103), with what `std::stoull` threw.
fn parse_uint64(s: &str) -> Result<u64, String> {
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err("non-digit character".into());
    }
    s.parse::<u64>().map_err(|_| "stoull".to_string())
}

/// The first fault strfry found in an event object, in its order
/// (events.cpp:7-167: the fields, the tags, the clock, the id, the
/// signature, the size); None when it found none.
fn strfry_event_fault(settings: &Settings, v: &Map<String, Value>, now: u64) -> Option<String> {
    fn get<'a>(v: &'a Map<String, Value>, k: &str) -> Result<&'a Value, String> {
        v.get(k).ok_or_else(|| format!("JSON object key \"{k}\" not found"))
    }
    let limits = &settings.event;
    let fault = || -> Result<bool, String> {
        let id = from_hex(get(v, "id")?.as_str().ok_or("event id field was not a string")?)?;
        let pubkey_text = get(v, "pubkey")?.as_str().ok_or("event pubkey field was not a string")?;
        let pubkey = from_hex(pubkey_text)?;
        let created_at = get(v, "created_at")?.as_u64().ok_or("event created_at field was not an integer")?;
        let kind = get(v, "kind")?.as_u64().ok_or("event kind field was not an integer")?;
        if id.len() != vrelay_proto::ID_HEX_LEN / 2 {
            return Err("unexpected id size".into());
        }
        if pubkey.len() != vrelay_proto::ID_HEX_LEN / 2 {
            return Err("unexpected pubkey size".into());
        }
        get(v, "content")?.as_str().ok_or("event content field was not a string")?;
        let tags = get(v, "tags")?.as_array().ok_or("tags field not an array")?;
        if tags.len() > limits.max_tags {
            return Err(format!("too many tags: {}", tags.len()));
        }
        let mut expiration: u64 = 0;
        for tag in tags {
            let tag = tag.as_array().ok_or("tag in tags field was not an array")?;
            let name = tag.first().ok_or("too few fields in tag")?.as_str().ok_or("tag name was not a string")?;
            let val = match tag.get(1) {
                Some(x) => x.as_str().ok_or("tag val was not a string")?,
                None => "",
            };
            if name.len() == 1 {
                if val.len() > limits.max_tag_value_bytes {
                    return Err(format!("tag val too large: {}", val.len()));
                }
                if name == "e" || name == "p" {
                    if val.len() != vrelay_proto::ID_HEX_LEN {
                        return Err(format!("unexpected size for fixed-size tag: {name}"));
                    }
                    from_hex(val)?;
                } else if name == "a" && kind == u64::from(vrelay_proto::kind::DELETION) {
                    // parseATag: its words are not pinned; a key of another
                    // is "can't delete other user's events".
                    let key = val.split(':').nth(1).and_then(|k| from_hex(k).ok());
                    match key {
                        Some(k) if k != pubkey => return Err("can't delete other user's events".into()),
                        Some(_) => {}
                        None => return Ok(false),
                    }
                }
            } else if name == "expiration" && expiration == 0 {
                expiration = parse_uint64(val)?;
                if expiration < 100 {
                    return Err("invalid expiration".into());
                }
            }
        }
        // events.cpp:118-135: the clock. An ephemeral kind has no expiration
        // of its own for strfry.
        let ephemeral = u16::try_from(kind).is_ok_and(|k| vrelay_proto::Class::of(k) == vrelay_proto::Class::Ephemeral);
        let age = if ephemeral { limits.max_ephemeral_age_secs } else { limits.max_age_secs };
        if created_at < now.saturating_sub(age) {
            return Err(if ephemeral { "ephemeral event expired" } else { "created_at too early" }.into());
        }
        if created_at > now.saturating_add(limits.max_future_secs) {
            return Err("created_at too late".into());
        }
        if !ephemeral && expiration > 1 && expiration <= now {
            return Err("event expired".into());
        }
        // events.cpp:105-112: the hash of the fields as they came, then the
        // signature.
        let serial = Value::Array(vec![0.into(), v["pubkey"].clone(), v["created_at"].clone(), v["kind"].clone(), v["tags"].clone(), v["content"].clone()]);
        if ring::digest::digest(&ring::digest::SHA256, serial.to_string().as_bytes()).as_ref() != id.as_slice() {
            return Err("bad event id".into());
        }
        let sig = from_hex(get(v, "sig")?.as_str().ok_or("event sig was not a string")?)?;
        let (Ok(sig), Ok(key), Ok(msg)) = (<[u8; 64]>::try_from(sig.as_slice()), <[u8; 32]>::try_from(pubkey.as_slice()), <[u8; 32]>::try_from(id.as_slice())) else {
            return Err("verify sig: bad input size".into());
        };
        let Ok(key) = secp256k1::XOnlyPublicKey::from_byte_array(&key) else {
            return Err("verify sig: bad pubkey".into());
        };
        let sig = secp256k1::schnorr::Signature::from_byte_array(sig);
        if secp256k1::Secp256k1::verification_only().verify_schnorr(&sig, &msg, &key).is_err() {
            return Err("bad signature".into());
        }
        // events.cpp:157-166: the seven fields alone, then the size.
        let seven: Map<String, Value> = ["content", "created_at", "id", "kind", "pubkey", "sig", "tags"].iter().map(|k| (k.to_string(), v[*k].clone())).collect();
        let size = Value::Object(seven).to_string().len();
        if size > limits.max_bytes {
            return Err(format!("event too large: {size}"));
        }
        Ok(true)
    };
    fault().err()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::tests::settings;

    #[test]
    fn strfry_reads_hex_and_numbers_as_it_did() {
        assert_eq!(from_hex("0aFF"), Ok(vec![0x0a, 0xff]));
        assert_eq!(from_hex("0x0a"), Ok(vec![0x0a]));
        assert_eq!(from_hex("abc"), Err("uneven size input to from_hex".into()));
        assert_eq!(from_hex("zz"), Err("unexpected character in from_hex: 122".into()));
        assert_eq!(hex_fault("6zz"), Some("unexpected character in from_hex: 122".into()));
        assert_eq!(hex_fault("61"), None);
        assert_eq!(parse_uint64("12"), Ok(12));
        assert_eq!(parse_uint64("1d"), Err("non-digit character".into()));
        assert_eq!(parse_uint64(""), Err("stoull".into()));
        assert_eq!(sub_fault("ид"), Some("invalid character in subscription id"));
        assert_eq!(sub_fault("a\"b"), Some("invalid character in subscription id"));
        assert_eq!(sub_fault("channel:aaaa:feed@srv"), None);
    }

    #[test]
    fn the_faults_of_an_event_in_strfrys_order() {
        let s = settings();
        let now = 1_800_000_000;
        let base = || -> Map<String, Value> {
            serde_json::from_str(&format!(r#"{{"id":"{}","pubkey":"{}","created_at":{now},"kind":1,"tags":[],"content":"f","sig":"{}"}}"#, "ab".repeat(32), "cd".repeat(32), "00".repeat(64))).unwrap()
        };
        let with = |k: &str, v: Value| {
            let mut m = base();
            m.insert(k.into(), v);
            strfry_event_fault(&s, &m, now)
        };
        assert_eq!(with("created_at", "1".into()).as_deref(), Some("event created_at field was not an integer"));
        assert_eq!(with("tags", serde_json::json!([["t", 1]])).as_deref(), Some("tag val was not a string"));
        assert_eq!(with("tags", serde_json::json!({})).as_deref(), Some("tags field not an array"));
        assert_eq!(with("tags", serde_json::json!([[]])).as_deref(), Some("too few fields in tag"));
        assert_eq!(with("tags", serde_json::json!(["t"])).as_deref(), Some("tag in tags field was not an array"));
        assert_eq!(with("tags", serde_json::json!([["expiration", "soon"]])).as_deref(), Some("non-digit character"));
        assert_eq!(with("tags", serde_json::json!([["expiration", "99"]])).as_deref(), Some("invalid expiration"));
        assert_eq!(with("tags", serde_json::json!([["p", "ab"]])).as_deref(), Some("unexpected size for fixed-size tag: p"));
        assert_eq!(with("id", 1.into()).as_deref(), Some("event id field was not a string"));
        assert_eq!(with("id", "abc".into()).as_deref(), Some("uneven size input to from_hex"));
        assert_eq!(with("id", "abcd".into()).as_deref(), Some("unexpected id size"));
        assert_eq!(with("kind", (-1).into()).as_deref(), Some("event kind field was not an integer"));
        let mut no_pubkey = base();
        no_pubkey.remove("pubkey");
        assert_eq!(strfry_event_fault(&s, &no_pubkey, now).as_deref(), Some("JSON object key \"pubkey\" not found"));
        assert_eq!(with("created_at", (now + 1000).into()).as_deref(), Some("created_at too late"));
        // The fields read, the id is not theirs.
        assert_eq!(strfry_event_fault(&s, &base(), now).as_deref(), Some("bad event id"));
    }
}
