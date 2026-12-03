// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The frames of both sides (NIP-01, NIP-42, NIP-45, NIP-77).
//!
//! A client's frame is read once. An EVENT (and an AUTH) goes the short
//! way: the verb is peeked, the event object is cut out of the frame and
//! read in place, its text kept without a copy. Any other frame, and an
//! EVENT the short way cannot be sure of, is read whole and strictly.
//!
//! A relay's frame is written into a buffer; an EVENT carries the event's
//! own text, spliced in as it is.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::Value;

use crate::event::{Event, EventError, JSON_WS};
use crate::filter::{Filter, FilterError, FilterLimits, ListLimits};
use crate::json::{self, Sink};
use crate::keys::EventId;

/// The limits of reading a client's frame; filled by the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MsgLimits {
    /// Bytes of a subscription id (compat: 64).
    pub max_sub_id_bytes: usize,
    pub filter: FilterLimits,
    /// The lists of each filter of a question.
    pub lists: ListLimits,
    /// The longest frame of an EVENT or an AUTH that is read at all: the
    /// largest event and its wrapping. A longer one is refused before it
    /// is parsed ([`MsgErrorKind::TooLarge`]), as its event would be after.
    pub max_event_frame_bytes: usize,
}

impl MsgLimits {
    /// The limits of tools and tests: `filter`, and nothing else bounded.
    pub const fn unbounded(max_sub_id_bytes: usize, filter: FilterLimits) -> MsgLimits {
        MsgLimits { max_sub_id_bytes, filter, lists: ListLimits::NONE, max_event_frame_bytes: usize::MAX }
    }
}

/// A subscription id: 1 to the caller's number of bytes. Cheap to clone.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubId(Arc<str>);

impl SubId {
    /// `s` when it is 1..=`max` bytes.
    pub fn new(s: &str, max: usize) -> Option<SubId> {
        (!s.is_empty() && s.len() <= max).then(|| SubId(Arc::from(s)))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SubId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::ops::Deref for SubId {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

/// The verb of a client's frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Verb {
    Event,
    Req,
    Close,
    Auth,
    Count,
    NegOpen,
    NegMsg,
    NegClose,
}

impl Verb {
    pub fn parse(s: &str) -> Option<Verb> {
        Some(match s {
            "EVENT" => Verb::Event,
            "REQ" => Verb::Req,
            "CLOSE" => Verb::Close,
            "AUTH" => Verb::Auth,
            "COUNT" => Verb::Count,
            "NEG-OPEN" => Verb::NegOpen,
            "NEG-MSG" => Verb::NegMsg,
            "NEG-CLOSE" => Verb::NegClose,
            _ => return None,
        })
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Verb::Event => "EVENT",
            Verb::Req => "REQ",
            Verb::Close => "CLOSE",
            Verb::Auth => "AUTH",
            Verb::Count => "COUNT",
            Verb::NegOpen => "NEG-OPEN",
            Verb::NegMsg => "NEG-MSG",
            Verb::NegClose => "NEG-CLOSE",
        }
    }
}

/// A client's frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientMsg {
    /// `["EVENT", <event>]`
    Event(Event),
    /// `["REQ", <sub>, <filter>…]`: zero filters is read, and is the
    /// policy's to refuse (`invalid: a question needs a filter`).
    Req { sub: SubId, filters: Vec<Filter> },
    /// `["CLOSE", <sub>]`
    Close(SubId),
    /// `["AUTH", <event>]`
    Auth(Event),
    /// `["COUNT", <sub>, <filter>…]`
    Count { sub: SubId, filters: Vec<Filter> },
    /// `["NEG-OPEN", <sub>, <filter>, <message hex>]`
    NegOpen { sub: SubId, filter: Filter, message: String },
    /// `["NEG-MSG", <sub>, <message hex>]`
    NegMsg { sub: SubId, message: String },
    /// `["NEG-CLOSE", <sub>]`
    NegClose(SubId),
}

/// Why a client's frame is not read, with what the answer needs: the verb,
/// the subscription and the event's id when they could be read. With an
/// `event_id` the answer is `OK false "invalid: …"`; with a `sub`, for a
/// question, `CLOSED` (or `NEG-ERR`); else `NOTICE "invalid: …"`. That is
/// the policy's to choose; `Display` gives the text after `invalid: `.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MsgError {
    pub verb: Option<Verb>,
    pub sub: Option<SubId>,
    pub event_id: Option<EventId>,
    pub kind: MsgErrorKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MsgErrorKind {
    /// Not JSON, or a key twice in one object.
    Json(String),
    /// Not an array with a string first.
    NotAMessage,
    /// A verb this relay does not know.
    UnknownVerb(String),
    /// The subscription id is not a string of 1..=max bytes.
    SubId { max: usize },
    /// The parts of the frame are not those of its verb (the text says
    /// which).
    Shape(&'static str),
    /// The event does not read.
    Event(EventError),
    /// A filter does not read.
    Filter(FilterError),
    /// An EVENT or an AUTH frame longer than
    /// [`MsgLimits::max_event_frame_bytes`], not parsed: `bytes` is its
    /// object's (strfry's number for an event written compact).
    TooLarge { bytes: usize },
}

impl fmt::Display for MsgError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.kind {
            MsgErrorKind::Json(e) => f.write_str(e),
            MsgErrorKind::NotAMessage => f.write_str("a message is a JSON array with its verb first"),
            MsgErrorKind::UnknownVerb(v) => write!(f, "unknown message type {v:.20}"),
            MsgErrorKind::SubId { max } => write!(f, "a subscription id is a string of 1 to {max} bytes"),
            MsgErrorKind::Shape(s) => f.write_str(s),
            MsgErrorKind::Event(e) => e.fmt(f),
            MsgErrorKind::Filter(e) => e.fmt(f),
            MsgErrorKind::TooLarge { bytes } => write!(f, "event too large: {bytes}"),
        }
    }
}

impl std::error::Error for MsgError {}

fn err(verb: Option<Verb>, kind: MsgErrorKind) -> MsgError {
    MsgError { verb, sub: None, event_id: None, kind }
}

/// The first element of a frame, when it is a plain string: the cheap
/// way, without reading the rest. Its end is the index after the closing
/// quote. None when the string has an escape or the text is no array.
pub fn peek_verb(text: &str) -> Option<(&str, usize)> {
    let t = text.trim_start_matches(JSON_WS).strip_prefix('[')?;
    let t = t.trim_start_matches(JSON_WS).strip_prefix('"')?;
    let end = t.find(['"', '\\'])?;
    if t.as_bytes()[end] != b'"' {
        return None;
    }
    let start = text.len() - t.len();
    Some((&t[..end], start + end + 1))
}

/// The range of the object of `["EVENT", {…}]` (or AUTH): what follows the
/// verb's comma up to the closing bracket, trimmed. It is the object only
/// if it reads as one value; the reader checks that.
fn object_range(text: &str, after_verb: usize) -> Option<(usize, usize)> {
    let rest = text[after_verb..].trim_start_matches(JSON_WS).strip_prefix(',')?;
    let rest = rest.trim_start_matches(JSON_WS);
    if !rest.starts_with('{') {
        return None;
    }
    let start = text.len() - rest.len();
    let end = text.trim_end_matches(JSON_WS).strip_suffix(']')?.trim_end_matches(JSON_WS).len();
    (end > start).then_some((start, end))
}

impl ClientMsg {
    /// Reads a frame of text (an EVENT's text is copied once).
    pub fn parse(frame: &str, limits: &MsgLimits) -> Result<ClientMsg, MsgError> {
        if let Some(e) = Self::oversized(frame, limits) {
            return Err(e);
        }
        if let Some(fast) = Self::event_in_place(frame, |a, b| Bytes::copy_from_slice(&frame.as_bytes()[a..b])) {
            return fast;
        }
        Self::parse_whole(frame, limits)
    }

    /// Reads a frame held as bytes: an EVENT keeps a slice of them, no
    /// copy. Bytes that are not UTF-8 are no frame of text.
    pub fn parse_bytes(frame: Bytes, limits: &MsgLimits) -> Result<ClientMsg, MsgError> {
        let text = std::str::from_utf8(&frame).map_err(|e| err(None, MsgErrorKind::Json(e.to_string())))?;
        if let Some(e) = Self::oversized(text, limits) {
            return Err(e);
        }
        if let Some(fast) = Self::event_in_place(text, |a, b| frame.slice(a..b)) {
            return fast;
        }
        Self::parse_whole(text, limits)
    }

    /// An EVENT or an AUTH too long to be an event the relay takes, told by
    /// its length and its verb alone: nothing of it is parsed, so its cost
    /// is the same whatever it holds. The id is read when it is the first
    /// key of the object (as every client writes it), for the `OK`.
    fn oversized(text: &str, limits: &MsgLimits) -> Option<MsgError> {
        if text.len() <= limits.max_event_frame_bytes {
            return None;
        }
        let (verb, after) = peek_verb(text)?;
        let verb = match verb {
            "EVENT" => Verb::Event,
            "AUTH" => Verb::Auth,
            _ => return None,
        };
        let (a, b) = object_range(text, after).unwrap_or((after, text.len()));
        Some(MsgError { verb: Some(verb), sub: None, event_id: leading_id(&text[a..b]), kind: MsgErrorKind::TooLarge { bytes: b - a } })
    }

    /// The short way of an EVENT or an AUTH. None: read the frame whole.
    fn event_in_place(
        text: &str,
        cut: impl FnOnce(usize, usize) -> Bytes,
    ) -> Option<Result<ClientMsg, MsgError>> {
        let (verb, after) = peek_verb(text)?;
        let verb = match verb {
            "EVENT" => Verb::Event,
            "AUTH" => Verb::Auth,
            _ => return None,
        };
        let (a, b) = object_range(text, after)?;
        match Event::parse_shared(cut(a, b)) {
            Ok(e) => Some(Ok(if verb == Verb::Event { ClientMsg::Event(e) } else { ClientMsg::Auth(e) })),
            // Not one JSON object: maybe more parts, maybe no JSON; the
            // whole reading tells which.
            Err(EventError::Json(_)) => None,
            Err(e) => Some(Err(MsgError {
                verb: Some(verb),
                sub: None,
                event_id: id_in(&text[a..b]),
                kind: MsgErrorKind::Event(e),
            })),
        }
    }

    /// Reads the frame whole and strictly.
    fn parse_whole(text: &str, limits: &MsgLimits) -> Result<ClientMsg, MsgError> {
        let v = json::parse_strict(text).map_err(|e| err(None, MsgErrorKind::Json(e)))?;
        let items = match v {
            Value::Array(items) if items.first().is_some_and(Value::is_string) => items,
            _ => return Err(err(None, MsgErrorKind::NotAMessage)),
        };
        let name = items[0].as_str().unwrap_or_default();
        let Some(verb) = Verb::parse(name) else {
            return Err(err(None, MsgErrorKind::UnknownVerb(name.to_string())));
        };
        let fail = |kind| err(Some(verb), kind);
        match verb {
            Verb::Event | Verb::Auth => {
                let Some(ev) = items.get(1).filter(|e| e.is_object()) else {
                    return Err(fail(MsgErrorKind::Shape(if verb == Verb::Event {
                        "EVENT carries an event"
                    } else {
                        "AUTH carries an event"
                    })));
                };
                match Event::from_value(ev) {
                    Ok(e) if verb == Verb::Event => Ok(ClientMsg::Event(e)),
                    Ok(e) => Ok(ClientMsg::Auth(e)),
                    Err(e) => Err(MsgError {
                        verb: Some(verb),
                        sub: None,
                        event_id: ev.get("id").and_then(Value::as_str).and_then(EventId::from_hex),
                        kind: MsgErrorKind::Event(e),
                    }),
                }
            }
            _ => {
                let max = limits.max_sub_id_bytes;
                let sub = items
                    .get(1)
                    .and_then(Value::as_str)
                    .and_then(|s| SubId::new(s, max))
                    .ok_or_else(|| fail(MsgErrorKind::SubId { max }))?;
                let with_sub = |kind| MsgError { verb: Some(verb), sub: Some(sub.clone()), event_id: None, kind };
                let filters = |from: &[Value]| -> Result<Vec<Filter>, MsgError> {
                    from.iter()
                        .map(|f| Filter::from_value_within(f, &limits.filter, &limits.lists).map_err(|e| with_sub(MsgErrorKind::Filter(e))))
                        .collect()
                };
                match verb {
                    Verb::Req => Ok(ClientMsg::Req { filters: filters(&items[2..])?, sub }),
                    Verb::Count => Ok(ClientMsg::Count { filters: filters(&items[2..])?, sub }),
                    Verb::Close => Ok(ClientMsg::Close(sub)),
                    Verb::NegClose => Ok(ClientMsg::NegClose(sub)),
                    Verb::NegOpen => {
                        const SHAPE: &str = "NEG-OPEN is [\"NEG-OPEN\", <id>, <filter>, <message>]";
                        let (4, Some(message)) = (items.len(), items.get(3).and_then(Value::as_str)) else {
                            return Err(with_sub(MsgErrorKind::Shape(SHAPE)));
                        };
                        let filter = Filter::from_value_within(&items[2], &limits.filter, &limits.lists)
                            .map_err(|e| with_sub(MsgErrorKind::Filter(e)))?;
                        Ok(ClientMsg::NegOpen { message: message.to_string(), filter, sub })
                    }
                    Verb::NegMsg => match items.get(2).and_then(Value::as_str) {
                        Some(m) => Ok(ClientMsg::NegMsg { message: m.to_string(), sub }),
                        None => Err(with_sub(MsgErrorKind::Shape("NEG-MSG is [\"NEG-MSG\", <id>, <message>]"))),
                    },
                    Verb::Event | Verb::Auth => unreachable!("read above"),
                }
            }
        }
    }

    /// The verb.
    pub fn verb(&self) -> Verb {
        match self {
            ClientMsg::Event(_) => Verb::Event,
            ClientMsg::Req { .. } => Verb::Req,
            ClientMsg::Close(_) => Verb::Close,
            ClientMsg::Auth(_) => Verb::Auth,
            ClientMsg::Count { .. } => Verb::Count,
            ClientMsg::NegOpen { .. } => Verb::NegOpen,
            ClientMsg::NegMsg { .. } => Verb::NegMsg,
            ClientMsg::NegClose(_) => Verb::NegClose,
        }
    }

    /// The frame as compact JSON into `out` (a client's side: the probe,
    /// a peer, the tests).
    pub fn write(&self, out: &mut Vec<u8>) {
        out.put(b"[\"");
        out.put(self.verb().as_str().as_bytes());
        out.put(b"\"");
        match self {
            ClientMsg::Event(e) | ClientMsg::Auth(e) => {
                out.put(b",");
                out.put(e.json_bytes());
            }
            ClientMsg::Req { sub, filters } | ClientMsg::Count { sub, filters } => {
                out.put(b",");
                json::write_str(out, sub);
                for f in filters {
                    out.put(b",");
                    f.write_json(out);
                }
            }
            ClientMsg::Close(sub) | ClientMsg::NegClose(sub) => {
                out.put(b",");
                json::write_str(out, sub);
            }
            ClientMsg::NegOpen { sub, filter, message } => {
                out.put(b",");
                json::write_str(out, sub);
                out.put(b",");
                filter.write_json(out);
                out.put(b",");
                json::write_str(out, message);
            }
            ClientMsg::NegMsg { sub, message } => {
                out.put(b",");
                json::write_str(out, sub);
                out.put(b",");
                json::write_str(out, message);
            }
        }
        out.put(b"]");
    }

    pub fn to_json(&self) -> String {
        let mut out = Vec::new();
        self.write(&mut out);
        String::from_utf8(out).unwrap_or_default()
    }
}

/// The `id` of an event object that did not read, when it is a plain
/// 64-hex string at its top level: what an `OK false` needs.
fn id_in(object: &str) -> Option<EventId> {
    leading_id(object).or_else(|| json::top_str(object, "id").as_deref().and_then(EventId::from_hex))
}

/// The id of an event object whose first key is `id` and its value a plain
/// 64-hex string, read without reading the rest.
fn leading_id(object: &str) -> Option<EventId> {
    let t = object.strip_prefix('{')?.trim_start_matches(JSON_WS).strip_prefix("\"id\"")?;
    let t = t.trim_start_matches(JSON_WS).strip_prefix(':')?.trim_start_matches(JSON_WS).strip_prefix('"')?;
    let hex = t.get(..crate::ID_HEX_LEN)?;
    t[crate::ID_HEX_LEN..].starts_with('"').then(|| EventId::from_hex(hex))?
}

/// A relay's frame, borrowed from what it says.
#[derive(Debug, Clone, Copy)]
pub enum RelayMsg<'a> {
    /// `["EVENT", <sub>, <event>]`, the event's own text.
    Event { sub: &'a str, event: &'a Event },
    /// `["EOSE", <sub>]`
    Eose(&'a str),
    /// `["OK", <id>, <taken>, <message>]`
    Ok { id: &'a EventId, taken: bool, message: &'a str },
    /// `["CLOSED", <sub>, <message>]`
    Closed { sub: &'a str, message: &'a str },
    /// `["NOTICE", <message>]`
    Notice(&'a str),
    /// `["AUTH", <challenge>]`
    Auth(&'a str),
    /// `["COUNT", <sub>, {"count": <n>}]`
    Count { sub: &'a str, count: u64 },
    /// `["NEG-MSG", <sub>, <message hex>]`
    NegMsg { sub: &'a str, message: &'a str },
    /// `["NEG-ERR", <sub>, <message>]`
    NegErr { sub: &'a str, message: &'a str },
}

impl RelayMsg<'_> {
    /// The frame as compact JSON, appended to `out`.
    pub fn write(&self, out: &mut Vec<u8>) {
        let head = |out: &mut Vec<u8>, verb: &[u8], first: &str| {
            out.put(b"[\"");
            out.put(verb);
            out.put(b"\",");
            json::write_str(out, first);
        };
        match self {
            RelayMsg::Event { sub, event } => {
                out.reserve(event.json().len() + sub.len() + 16);
                head(out, b"EVENT", sub);
                out.put(b",");
                out.put(event.json_bytes());
            }
            RelayMsg::Eose(sub) => head(out, b"EOSE", sub),
            RelayMsg::Ok { id, taken, message } => {
                head(out, b"OK", &id.hex());
                out.put(if *taken { b",true," } else { b",false," });
                json::write_str(out, message);
            }
            RelayMsg::Closed { sub, message } => {
                head(out, b"CLOSED", sub);
                out.put(b",");
                json::write_str(out, message);
            }
            RelayMsg::Notice(m) => head(out, b"NOTICE", m),
            RelayMsg::Auth(c) => head(out, b"AUTH", c),
            RelayMsg::Count { sub, count } => {
                head(out, b"COUNT", sub);
                out.put(b",{\"count\":");
                json::write_u64(out, *count);
                out.put(b"}");
            }
            RelayMsg::NegMsg { sub, message } => {
                head(out, b"NEG-MSG", sub);
                out.put(b",");
                json::write_str(out, message);
            }
            RelayMsg::NegErr { sub, message } => {
                head(out, b"NEG-ERR", sub);
                out.put(b",");
                json::write_str(out, message);
            }
        }
        out.put(b"]");
    }

    /// The frame as a string.
    pub fn to_json(&self) -> String {
        let mut out = Vec::new();
        self.write(&mut out);
        String::from_utf8(out).unwrap_or_default()
    }
}
