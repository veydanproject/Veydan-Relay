// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The words of the answers, one place, each with where it comes from.
//!
//! The clients already installed read the prefixes (`auth-required:`,
//! `restricted:`, `blocked:`, `invalid:`, `rate-limited:`, `error:`) and
//! some of the texts themselves: a word
//! here is the word the old stack said, vguard's where vguard answered,
//! strfry 1.1.3's (tag 1.1.3, commit 16c00df0) where strfry did. A strfry
//! text is cited as `strfry <file>:<line>`; its NOTICE and the CLOSED of a
//! bad question carry `ERROR: ` before the text (RelayServer.h:252, 260).
//!
//! [`Frame`] is an answer of the relay that owns what it says, so that a
//! verdict can be kept and sent later; [`Frame::write`] makes its JSON.

use std::borrow::Cow;

use vrelay_proto::{EventId, RelayMsg, SubId};

// ---- vguard: who reads what (policy.rs) ----

/// policy.rs:133
pub const WRAPS_BY_P: &str = "gift wraps (kind 1059, 21059, or no kinds) are given by #p of the key you signed in with";
/// policy.rs:139
pub const WRAPS_SIGN_IN: &str = "gift wraps are given to the key that signed in";
/// policy.rs:143
pub const WRAPS_OWN_KEY: &str = "gift wraps are given to their own key only";
/// policy.rs:152
pub const GROUPS_BY_H: &str = "events of groups (kind 9, 20009, or no kinds) are given by #h";
/// policy.rs:166
pub const NEEDS_A_FILTER: &str = "a question needs a filter";

// ---- vrelay: what the contract keeps for peers ----

/// An event of a kind of `RETENTION_KINDS` whose term ended before it came
/// (an outbox that held it through days offline): the store would keep it
/// a second and its sender take the OK for a delivery. The apps installed
/// take `invalid:` for final.
pub const PAST_TERM: &str = "invalid: older than this relay keeps";
/// A filter of a client that names no key: with `restricted: ` before it.
pub const KINDS_ALONE: &str = "a filter of kinds alone (no ids, authors, #p, #h, #d, #e, #c or #s) is for peers";
/// A COUNT of a client: with `restricted: ` before it.
pub const COUNT_FOR_PEERS: &str = "COUNT is answered for peers only";
/// Live keys past `SUBS_MAX_KEYS_PER_SUB`.
pub const TOO_MANY_KEYS_IN_ONE: &str = "error: too many keys in one question";
/// Live keys past `SUBS_MAX_KEYS_PER_CONN`.
pub const TOO_MANY_KEYS: &str = "error: too many keys on this connection";
/// Live keys past `SUBS_MAX_KEYS_PER_ADDR` or `SUBS_MAX_KEYS_PER_NET`.
pub const TOO_MANY_KEYS_ADDR: &str = "error: too many keys from this address";
/// A filter of presence (kinds kept in memory, `#d` a shared name) that
/// names no author: with `restricted: ` before it.
pub const PRESENCE_BY_AUTHORS: &str = "presence is given by authors";
/// A sync with no turn of the store in time (the app asks by a REQ).
pub const NEG_BUSY: &str = "error: the relay is busy, ask again later";

/// policy.rs:169: `at most {max} filters in one question`.
pub fn too_many_filters(max: usize) -> String {
    format!("at most {max} filters in one question")
}

// ---- vguard: the session (session.rs) ----

/// session.rs:420
pub const TOO_MANY_SUBS: &str = "error: too many subscriptions on this connection";
/// session.rs:485
pub const TOO_MANY_SYNCS: &str = "error: too many syncs on this connection";
/// session.rs:474, with `restricted: ` before it (policy.rs:46).
pub const GROUP_DENIED: &str = "group denied";
/// session.rs:287
pub const BLOCKED_KEY: &str = "blocked: key denied";
/// session.rs:293
pub const BLOCKED_GROUP: &str = "blocked: group denied";
/// session.rs:551
pub const AUTH_KEY_DENIED: &str = "restricted: key denied";
/// session.rs:559
pub const AUTH_OTHER_KEY: &str = "restricted: this connection is signed in with another key";
/// session.rs:251: a frame with no verb vguard could read.
pub const NOT_A_MESSAGE: &str = "a message is a JSON array with its verb first";
/// session.rs:532
pub const AUTH_CARRIES_AN_EVENT: &str = "AUTH carries an event";
/// proxy.rs:490: a binary frame of a client.
pub const BINARY_FRAME: &str = "invalid: binary frames are not taken";

// ---- vguard: the AUTH (auth.rs), each after `invalid: ` (session.rs:540) ----

/// auth.rs:67
pub const AUTH_KIND: &str = "an AUTH is of kind 22242";
/// auth.rs:71
pub const AUTH_BAD_SIG: &str = "the id or the signature does not check";
/// auth.rs:74
pub const AUTH_CLOCK: &str = "created_at is too far from now";
/// auth.rs:76
pub const AUTH_NO_CHALLENGE: &str = "no challenge tag";
/// auth.rs:78
pub const AUTH_NOT_OURS: &str = "not the challenge of this connection";
/// auth.rs:80
pub const AUTH_NO_RELAY: &str = "no relay tag";
/// auth.rs:82
pub const AUTH_OTHER_RELAY: &str = "the relay tag names another relay";

/// auth.rs:65: `not an event: {why}`.
pub fn auth_not_an_event(why: &dyn std::fmt::Display) -> String {
    format!("not an event: {why}")
}

// ---- vguard: the access modes (access.rs:104-116) ----

/// access.rs:110
pub const FOR_MEMBERS: &str = "this server is for its members";
/// access.rs:111
pub const NOT_A_MEMBER_ASK: &str = "not a member of this server; ask its admin for an invite";
/// access.rs:112
pub const NOT_A_MEMBER: &str = "not a member of this server";
/// access.rs:113
pub const SIGN_IN_TO_WRITE: &str = "sign in to write on this server";
/// access.rs:114
pub const AUTHORS_WRITE: &str = "on this server only its authors write";
/// access.rs:115
pub const WRAPS_TO_AUTHORS: &str = "a guest writes to the authors of this server only";
/// access.rs:116
pub const OWN_LISTS: &str = "a guest writes its own profile and relay lists only";
/// access.rs:104
pub const SLOW_DOWN: &str = "rate-limited: slow down";

// ---- strfry: after the store ----

/// strfry RelayIngester.cpp:193, RelayWriter.cpp:96: OK **true**.
pub const DUPLICATE: &str = "duplicate: have this event";
/// strfry RelayWriter.cpp:99: an older replaceable or addressable event,
/// OK false.
pub const REPLACED: &str = "replaced: have newer event";
/// strfry RelayWriter.cpp:101: an event a kind 5 of its author deleted
/// before it came, OK false.
pub const DELETED: &str = "deleted: user requested deletion";

// ---- strfry: what a peer meets ----

/// strfry RelayReqWorker.cpp:47 (NOTICE, after `ERROR: `).
pub const TOO_MANY_REQS: &str = "too many concurrent REQs";
/// strfry RelayNegentropy.cpp:221 (NOTICE, after `ERROR: `).
pub const TOO_MANY_NEGS: &str = "too many concurrent NEG requests";
/// strfry RelayIngester.cpp:202, a REQ without a filter.
pub const ARR_TOO_SMALL: &str = "arr too small";
/// strfry RelayIngester.cpp:204, more filters than maxReqFilterSize.
pub const ARR_TOO_BIG: &str = "arr too big";

// ---- strfry: the sync (NIP-77), NEG-ERR ----

/// strfry RelayNegentropy.cpp:243: a NEG-MSG of a sync that is not open.
pub const NEG_UNKNOWN: &str = "closed: unknown subscription handle";
/// strfry RelayNegentropy.cpp:108: a message negentropy does not read.
pub const NEG_PROTOCOL: &str = "PROTOCOL-ERROR";
/// strfry RelayNegentropy.cpp:156: more events than maxSyncEvents. strfry
/// put the limit as a fourth element of the NEG-ERR; it is left out.
pub const NEG_TOO_MANY: &str = "blocked: too many query results";

// ---- new in vrelay ----

/// No `stored` from a writer within `BUS_STORED_TIMEOUT_MS`: the app
/// sends again, and the write is the same write.
pub const NOT_STORED_IN_TIME: &str = "error: not stored in time, try again";
/// The queue or the store refused or was not reached.
pub const NOT_STORED: &str = "error: not stored, try again";
/// The history of a question could not be read.
pub const NOT_READ: &str = "error: the stored events could not be read, ask again";

/// The `ERROR: ` strfry put before its own notices and closings.
const STRFRY_ERROR: &str = "ERROR: ";

/// The id of an `OK`: an event's, or the text strfry or vguard echoed when
/// there was none to read (`?`, or what the `id` field held).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OkId {
    Event(EventId),
    Text(String),
}

impl From<EventId> for OkId {
    fn from(id: EventId) -> Self {
        OkId::Event(id)
    }
}

impl From<&EventId> for OkId {
    fn from(id: &EventId) -> Self {
        OkId::Event(*id)
    }
}

/// An answer of the relay, owned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// `["OK", <id>, <taken>, <message>]`
    Ok { id: OkId, taken: bool, message: Cow<'static, str> },
    /// `["CLOSED", <sub>, <message>]`
    Closed { sub: SubId, message: Cow<'static, str> },
    /// `["NEG-ERR", <sub>, <message>]`
    NegErr { sub: SubId, message: Cow<'static, str> },
    /// `["NOTICE", <message>]`
    Notice(Cow<'static, str>),
    /// `["AUTH", <challenge>]`
    Auth(String),
    /// `["EOSE", <sub>]`
    Eose(SubId),
    /// `["COUNT", <sub>, {"count": <n>}]`
    Count { sub: SubId, count: u64 },
}

impl Frame {
    pub fn ok(id: impl Into<OkId>, taken: bool, message: impl Into<Cow<'static, str>>) -> Frame {
        Frame::Ok { id: id.into(), taken, message: message.into() }
    }

    pub fn closed(sub: &SubId, message: impl Into<Cow<'static, str>>) -> Frame {
        Frame::Closed { sub: sub.clone(), message: message.into() }
    }

    pub fn neg_err(sub: &SubId, message: impl Into<Cow<'static, str>>) -> Frame {
        Frame::NegErr { sub: sub.clone(), message: message.into() }
    }

    pub fn notice(message: impl Into<Cow<'static, str>>) -> Frame {
        Frame::Notice(message.into())
    }

    /// The text it carries: the message of an OK, a CLOSED, a NEG-ERR or a
    /// NOTICE.
    pub fn message(&self) -> Option<&str> {
        match self {
            Frame::Ok { message, .. } | Frame::Closed { message, .. } | Frame::NegErr { message, .. } | Frame::Notice(message) => {
                Some(message)
            }
            _ => None,
        }
    }

    /// The frame as compact JSON, appended to `out`.
    pub fn write(&self, out: &mut Vec<u8>) {
        let msg = match self {
            Frame::Ok { id: OkId::Event(id), taken, message } => RelayMsg::Ok { id, taken: *taken, message },
            Frame::Ok { id: OkId::Text(id), taken, message } => {
                let v = serde_json::json!(["OK", id, taken, message]);
                out.extend_from_slice(v.to_string().as_bytes());
                return;
            }
            Frame::Closed { sub, message } => RelayMsg::Closed { sub, message },
            Frame::NegErr { sub, message } => RelayMsg::NegErr { sub, message },
            Frame::Notice(m) => RelayMsg::Notice(m),
            Frame::Auth(c) => RelayMsg::Auth(c),
            Frame::Eose(sub) => RelayMsg::Eose(sub),
            Frame::Count { sub, count } => RelayMsg::Count { sub, count: *count },
        };
        msg.write(out);
    }

    /// The frame as a string.
    pub fn to_json(&self) -> String {
        let mut out = Vec::new();
        self.write(&mut out);
        String::from_utf8(out).unwrap_or_default()
    }
}

// ---- the answers after the store and the bus ----

/// `OK true ""`: stored, or (ephemeral, presence) handed to the live
/// subjects. Also the OK of a sign-in.
pub fn accepted(id: &EventId) -> Frame {
    Frame::ok(id, true, "")
}

/// `Put::Duplicate` / `Outcome::Duplicate`: `OK true "duplicate: have this
/// event"`.
pub fn duplicate(id: &EventId) -> Frame {
    Frame::ok(id, true, DUPLICATE)
}

/// `Put::Older` / `Outcome::Older`: `OK false "replaced: have newer
/// event"`.
pub fn older(id: &EventId) -> Frame {
    Frame::ok(id, false, REPLACED)
}

/// An event a deletion of its author removed before it came (strfry kept
/// the deletions); vrelay's store has no such outcome yet.
pub fn deleted(id: &EventId) -> Frame {
    Frame::ok(id, false, DELETED)
}

/// `Outcome::Refused(text)`: the writer's own words, as they are.
pub fn writer_refused(id: &EventId, text: &str) -> Frame {
    Frame::ok(id, false, text.to_string())
}

/// A failure of the queue or of the store: `OK false "error: …"`.
pub fn not_stored(id: &EventId) -> Frame {
    Frame::ok(id, false, NOT_STORED)
}

/// No word of a writer in time: `OK false "error: …"`.
pub fn not_stored_in_time(id: &EventId) -> Frame {
    Frame::ok(id, false, NOT_STORED_IN_TIME)
}

/// A shape of filter the tables do not serve (`StoreError::Unsupported`):
/// `CLOSED "unsupported: <why>"`, or `NEG-ERR` for a sync.
pub fn unsupported(sub: &SubId, why: &str, sync: bool) -> Frame {
    let text = format!("unsupported: {why}");
    if sync {
        Frame::neg_err(sub, text)
    } else {
        Frame::closed(sub, text)
    }
}

/// The store failed a question: `CLOSED "error: …"`, or `NEG-ERR`.
pub fn not_read(sub: &SubId, sync: bool) -> Frame {
    if sync {
        Frame::neg_err(sub, NOT_READ)
    } else {
        Frame::closed(sub, NOT_READ)
    }
}

/// A NEG-MSG of a sync that is not open.
pub fn neg_unknown(sub: &SubId) -> Frame {
    Frame::neg_err(sub, NEG_UNKNOWN)
}

/// A NEG-MSG negentropy does not read.
pub fn neg_protocol(sub: &SubId) -> Frame {
    Frame::neg_err(sub, NEG_PROTOCOL)
}

/// A sync of more events than `LIMITS_MAX_SYNC_EVENTS`.
pub fn neg_too_many(sub: &SubId) -> Frame {
    Frame::neg_err(sub, NEG_TOO_MANY)
}

/// A binary frame of a client.
pub fn binary_frame() -> Frame {
    Frame::notice(BINARY_FRAME)
}

/// A NOTICE of strfry: `ERROR: <text>`.
pub(crate) fn strfry_notice(text: &str) -> Frame {
    Frame::notice(format!("{STRFRY_ERROR}{text}"))
}

/// The CLOSED of a question strfry did not read: `ERROR: bad req: <why>`.
pub(crate) fn strfry_bad_req(sub: &SubId, why: &str) -> Frame {
    Frame::closed(sub, format!("{STRFRY_ERROR}bad req: {why}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sub(s: &str) -> SubId {
        SubId::new(s, 64).unwrap()
    }

    #[test]
    fn the_frames_are_json() {
        let id = EventId([0xab; 32]);
        assert_eq!(accepted(&id).to_json(), format!(r#"["OK","{}",true,""]"#, "ab".repeat(32)));
        assert_eq!(duplicate(&id).to_json(), format!(r#"["OK","{}",true,"duplicate: have this event"]"#, "ab".repeat(32)));
        assert_eq!(older(&id).to_json(), format!(r#"["OK","{}",false,"replaced: have newer event"]"#, "ab".repeat(32)));
        assert_eq!(Frame::ok(OkId::Text("?".into()), false, "invalid: x").to_json(), r#"["OK","?",false,"invalid: x"]"#);
        assert_eq!(Frame::closed(&sub("s"), "restricted: x").to_json(), r#"["CLOSED","s","restricted: x"]"#);
        assert_eq!(Frame::neg_err(&sub("s"), "auth-required: x").to_json(), r#"["NEG-ERR","s","auth-required: x"]"#);
        assert_eq!(Frame::Auth("c".into()).to_json(), r#"["AUTH","c"]"#);
        assert_eq!(Frame::notice("n").to_json(), r#"["NOTICE","n"]"#);
        assert_eq!(Frame::Eose(sub("s")).to_json(), r#"["EOSE","s"]"#);
        assert_eq!(Frame::Count { sub: sub("c"), count: 0 }.to_json(), r#"["COUNT","c",{"count":0}]"#);
        assert_eq!(binary_frame().to_json(), r#"["NOTICE","invalid: binary frames are not taken"]"#);
        assert_eq!(unsupported(&sub("s"), "a filter of kinds alone", false).message(), Some("unsupported: a filter of kinds alone"));
        assert!(matches!(unsupported(&sub("s"), "x", true), Frame::NegErr { .. }));
        assert!(not_stored(&id).message().unwrap().starts_with("error: "));
        assert!(not_stored_in_time(&id).message().unwrap().starts_with("error: "));
        assert_eq!(writer_refused(&id, "blocked: x").message(), Some("blocked: x"));
    }

    #[test]
    fn the_prefixes_the_app_reads() {
        // The app gives up after these.
        for final_word in [BLOCKED_KEY, BLOCKED_GROUP] {
            assert!(final_word.starts_with("blocked: "));
        }
        assert!(SLOW_DOWN.starts_with("rate-limited: "));
        assert!(DUPLICATE.starts_with("duplicate: "));
        assert!(TOO_MANY_SUBS.starts_with("error: ") && TOO_MANY_SYNCS.starts_with("error: "));
        assert!(NOT_STORED.starts_with("error: ") && NOT_READ.starts_with("error: "));
    }
}
