// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! An event (NIP-01), read once from its JSON text and kept with that text.
//!
//! The text goes on untouched: into the queue, the store and every EVENT
//! frame. The fields are read from it without copies where they can be: a
//! string with no escape in it (the content of a wrap, a tag value) is a
//! range of the text, and only a string with escapes is unescaped apart.
//!
//! What is refused is what strfry 1.1.3 refused when it read an event
//! (`events.cpp`, `nostrJsonToPackedEvent`), with a key twice refused as
//! vguard refuses it. The limits an operator sets are checked apart, by
//! [`Event::check`], against [`EventLimits`].

use std::borrow::Cow;
use std::fmt;
use std::sync::LazyLock;

use bitcoin_hashes::{sha256, HashEngine};
use bytes::Bytes;
use secp256k1::{schnorr, Secp256k1, VerifyOnly, XOnlyPublicKey};
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::Value;

use crate::json::{self, KeySet, Sink, StrictSkip};
use crate::keys::{EventId, PubKey, Sig};
use crate::{hex, kind, INDEXED_TAG_VALUE_MAX};

/// What kind of keeping a kind asks for (NIP-01).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    /// Stored, each event for itself.
    Regular,
    /// 0, 3, 10000–19999: the newest of a key and a kind stays.
    Replaceable,
    /// 20000–29999: handed to the live subscribers, never stored.
    Ephemeral,
    /// 30000–39999: the newest of a key, a kind and a `d` stays.
    Addressable,
}

impl Class {
    /// The class of a kind, by the ranges of NIP-01.
    pub const fn of(kind: u16) -> Class {
        match kind {
            0 | 3 | 10000..=19999 => Class::Replaceable,
            20000..=29999 => Class::Ephemeral,
            30000..=39999 => Class::Addressable,
            _ => Class::Regular,
        }
    }

    /// Replaceable or addressable: one event per address stays.
    pub const fn is_replaced(self) -> bool {
        matches!(self, Class::Replaceable | Class::Addressable)
    }
}

/// Whether `a` takes the place of `b`, two events of one address: the newer
/// `created_at`, and at a tie the lower id (NIP-01; strfry's
/// `isEventABeforeEventB`). An event never replaces itself.
pub fn replaces(a: &Event, b: &Event) -> bool {
    newer(a.created_at, &a.id, b.created_at, &b.id)
}

/// [`replaces`] on the two numbers that decide it, for a store that holds
/// only them.
pub fn newer(a_created_at: u64, a_id: &EventId, b_created_at: u64, b_id: &EventId) -> bool {
    a_created_at > b_created_at || (a_created_at == b_created_at && a_id < b_id)
}

/// The address of a replaceable or addressable event: one of them stays
/// per address. `d` is "" for a replaceable kind, and for an addressable
/// one without a `d` tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Address<'a> {
    pub kind: u16,
    pub pubkey: &'a PubKey,
    pub d: &'a str,
}

/// Why the text is not an event. The words of a refusal are the policy's;
/// `Display` gives strfry's where there are some.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventError {
    /// Not JSON, or a key twice in one object (the frame is unreadable).
    Json(String),
    /// Not a JSON object.
    NotObject,
    /// A field is missing.
    Missing(&'static str),
    /// `id` is not 64 lowercase hex.
    Id,
    /// `pubkey` is not 64 lowercase hex.
    PubKey,
    /// `created_at` is not an integer 0..2^64.
    CreatedAt,
    /// `kind` is not an integer 0..65535.
    Kind,
    /// `content` is not a string.
    Content,
    /// `tags` is not a list of lists of strings.
    Tags,
    /// A tag with no name.
    EmptyTag,
    /// An `e` or `p` tag whose value is not 64 lowercase hex.
    FixedTag(char),
    /// The first `expiration` tag is not a number of 100 or more.
    Expiration,
    /// An `a` tag of a deletion (kind 5) that cannot be read.
    ATag,
    /// An `a` tag of a deletion (kind 5) names another key's event.
    DeletesOthers,
    /// `sig` is not 128 lowercase hex.
    Sig,
}

impl EventError {
    /// The order strfry reads the fields in: of two faults the one it would
    /// have named.
    fn rank(&self) -> u8 {
        match self {
            EventError::Json(_) | EventError::NotObject => 0,
            EventError::Missing(_) => 1,
            EventError::Id => 2,
            EventError::PubKey => 3,
            EventError::CreatedAt => 4,
            EventError::Kind => 5,
            EventError::Content => 6,
            EventError::Tags => 7,
            EventError::EmptyTag => 8,
            EventError::FixedTag(_) => 9,
            EventError::Expiration => 10,
            EventError::ATag => 11,
            EventError::DeletesOthers => 12,
            EventError::Sig => 13,
        }
    }
}

impl fmt::Display for EventError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            EventError::Json(e) => f.write_str(e),
            EventError::NotObject => f.write_str("event is not an object"),
            EventError::Missing(field) => write!(f, "event has no {field} field"),
            EventError::Id => f.write_str("the id is not 64 lowercase hex"),
            EventError::PubKey => f.write_str("the pubkey is not 64 lowercase hex"),
            EventError::CreatedAt => f.write_str("event created_at field was not an integer"),
            EventError::Kind => f.write_str("event kind field was not an integer 0..65535"),
            EventError::Content => f.write_str("event content field was not a string"),
            EventError::Tags => f.write_str("tags field is not a list of lists of strings"),
            EventError::EmptyTag => f.write_str("too few fields in tag"),
            EventError::FixedTag(name) => write!(f, "unexpected size for fixed-size tag: {name}"),
            EventError::Expiration => f.write_str("invalid expiration"),
            EventError::ATag => f.write_str("unable to read an a tag"),
            EventError::DeletesOthers => f.write_str("can't delete other user's events"),
            EventError::Sig => f.write_str("the sig is not 128 lowercase hex"),
        }
    }
}

impl std::error::Error for EventError {}

/// The limits of an event an operator sets (spec/config.md); filled by the
/// caller. The old stack's numbers are in spec/compat.md, section 6.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventLimits {
    /// Bytes of the event's JSON text.
    pub max_bytes: usize,
    /// Tags of one event.
    pub max_tags: usize,
    /// Bytes of the value of a tag whose name is one letter (strfry checks
    /// no other tag).
    pub max_tag_value_bytes: usize,
    /// How far ahead of now `created_at` may be.
    pub max_future_secs: u64,
    /// How far behind now `created_at` may be.
    pub max_age_secs: u64,
    /// How far behind now the `created_at` of an ephemeral event may be.
    pub max_ephemeral_age_secs: u64,
}

/// Why an event that reads is not taken: a limit or the clock. The words
/// of the refusal are the policy's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Defect {
    /// The JSON text is larger than the limit.
    TooLarge { bytes: usize, max: usize },
    /// More tags than the limit.
    TooManyTags { count: usize, max: usize },
    /// The value of a one-letter tag is larger than the limit.
    TagValueTooLarge { bytes: usize, max: usize },
    /// `created_at` is further ahead than the limit.
    TooNew { created_at: u64, latest: u64 },
    /// `created_at` is further behind than the limit.
    TooOld { created_at: u64, earliest: u64 },
    /// An ephemeral event older than its own limit.
    EphemeralTooOld { created_at: u64, earliest: u64 },
    /// Past its `expiration` (NIP-40): `expiration <= now`.
    Expired { expiration: u64 },
}

impl fmt::Display for Defect {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Defect::TooLarge { bytes, max } => write!(f, "event too large: {bytes} bytes, at most {max}"),
            Defect::TooManyTags { count, max } => write!(f, "too many tags: {count}, at most {max}"),
            Defect::TagValueTooLarge { bytes, max } => write!(f, "tag val too large: {bytes} bytes, at most {max}"),
            Defect::TooNew { .. } => f.write_str("created_at too late"),
            Defect::TooOld { .. } => f.write_str("created_at too early"),
            Defect::EphemeralTooOld { .. } => f.write_str("ephemeral event expired"),
            Defect::Expired { .. } => f.write_str("event expired"),
        }
    }
}

/// A range of text: of the JSON when the high bit of `start` is clear, of
/// the unescaped strings when it is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Span {
    start: u32,
    len: u32,
}

const OWNED: u32 = 1 << 31;

/// An event. Clone is a copy of a few vectors; share it as `Arc<Event>`.
#[derive(Clone)]
pub struct Event {
    json: Bytes,
    id: EventId,
    pubkey: PubKey,
    sig: Sig,
    created_at: u64,
    kind: u16,
    expiration: Option<u64>,
    content: Span,
    /// Every element of every tag, in order.
    spans: Vec<Span>,
    /// Tag `i` is `spans[bounds[i]..bounds[i + 1]]`.
    bounds: Vec<u32>,
    /// The strings that had escapes, unescaped.
    pub(crate) owned: String,
}

/// The whitespace of JSON.
pub(crate) const JSON_WS: [char; 4] = [' ', '\t', '\n', '\r'];

/// The text of `bytes`, which is UTF-8 cut at char boundaries.
fn utf8(bytes: &[u8]) -> &str {
    debug_assert!(std::str::from_utf8(bytes).is_ok());
    // SAFETY: `Event::json` is made only from a `&str` (or bytes checked to
    // be UTF-8), and every span of it is the range of a `&str` serde_json
    // borrowed from that text, so it starts and ends at char boundaries.
    unsafe { std::str::from_utf8_unchecked(bytes) }
}

impl Event {
    /// Reads an event from its JSON text (copied once).
    pub fn parse(text: &str) -> Result<Event, EventError> {
        Event::parse_shared(Bytes::copy_from_slice(text.as_bytes()))
    }

    /// Reads an event from its JSON text without a copy: the event keeps
    /// `json` (a slice of a frame keeps the frame's buffer).
    pub fn from_bytes(json: Bytes) -> Result<Event, EventError> {
        std::str::from_utf8(&json).map_err(|e| EventError::Json(e.to_string()))?;
        Event::parse_shared(json)
    }

    /// Reads an event from a JSON value (written to text first; the rare
    /// way, for a frame read whole).
    pub fn from_value(value: &Value) -> Result<Event, EventError> {
        if !value.is_object() {
            return Err(EventError::NotObject);
        }
        Event::parse(&value.to_string())
    }

    /// `json` is UTF-8.
    pub(crate) fn parse_shared(json: Bytes) -> Result<Event, EventError> {
        let text = utf8(&json);
        let start = text.len() - text.trim_start_matches(JSON_WS).len();
        let end = text.trim_end_matches(JSON_WS).len().max(start);
        let json = if start > 0 || end < text.len() { json.slice(start..end) } else { json };
        let parts = Builder::read(utf8(&json))?;
        let extra = parts.extra;
        let event = parts.build(json);
        if extra {
            // strfry kept the seven fields alone: so do we, and the text
            // that goes on is written anew without the others.
            return Event::parse_shared(Bytes::from(event.canonical_json()));
        }
        Ok(event)
    }

    fn text(&self, s: Span) -> &str {
        let start = (s.start & !OWNED) as usize;
        let end = start + s.len as usize;
        if s.start & OWNED != 0 {
            &self.owned[start..end]
        } else {
            utf8(&self.json[start..end])
        }
    }

    /// The id as the event gives it (see [`Event::verify_id`]).
    pub fn id(&self) -> &EventId {
        &self.id
    }
    pub fn pubkey(&self) -> &PubKey {
        &self.pubkey
    }
    pub fn sig(&self) -> &Sig {
        &self.sig
    }
    pub fn created_at(&self) -> u64 {
        self.created_at
    }
    pub fn kind(&self) -> u16 {
        self.kind
    }
    /// The content, unescaped.
    pub fn content(&self) -> &str {
        self.text(self.content)
    }

    /// The JSON text that goes on: the text it came in, trimmed (written
    /// anew only when it held fields other than the seven).
    pub fn json(&self) -> &str {
        utf8(&self.json)
    }

    /// The same text as shared bytes, for the queue and the store.
    pub fn json_bytes(&self) -> &Bytes {
        &self.json
    }

    /// The number of tags.
    pub fn tag_count(&self) -> usize {
        self.bounds.len() - 1
    }

    /// Tag `i`.
    pub fn tag(&self, i: usize) -> Option<Tag<'_>> {
        let (a, b) = (*self.bounds.get(i)? as usize, *self.bounds.get(i + 1)? as usize);
        Some(Tag { event: self, spans: &self.spans[a..b] })
    }

    /// The tags in order.
    pub fn tags(&self) -> Tags<'_> {
        Tags { event: self, next: 0 }
    }

    /// The value of the first tag named `name`: "" when that tag has its
    /// name alone (as strfry reads it), None when there is no such tag.
    pub fn first_value(&self, name: &str) -> Option<&str> {
        self.tags().find(|t| t.name() == name).map(|t| t.value().unwrap_or(""))
    }

    /// The value of every tag named `name`, in order ("" for a tag with its
    /// name alone).
    pub fn values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.tags().filter(move |t| t.name() == name).map(|t| t.value().unwrap_or(""))
    }

    /// The `d` of the event: the value of its first `d` tag, "" without one.
    pub fn d(&self) -> &str {
        self.first_value("d").unwrap_or("")
    }

    /// The time of the first `expiration` tag (NIP-40).
    pub fn expiration(&self) -> Option<u64> {
        self.expiration
    }

    /// Whether the event is past its `expiration` at `t`: from the second
    /// it names on (strfry: `expiration <= now`).
    pub fn expired_at(&self, t: u64) -> bool {
        self.expiration.is_some_and(|e| e <= t)
    }

    pub fn class(&self) -> Class {
        Class::of(self.kind)
    }

    /// The address of a replaceable or addressable event.
    pub fn address(&self) -> Option<Address<'_>> {
        match self.class() {
            Class::Replaceable => Some(Address { kind: self.kind, pubkey: &self.pubkey, d: "" }),
            Class::Addressable => Some(Address { kind: self.kind, pubkey: &self.pubkey, d: self.d() }),
            _ => None,
        }
    }

    /// The tags a filter can ask for: those whose name is one letter, by
    /// name and value ("" for a name alone), but a value longer than
    /// [`INDEXED_TAG_VALUE_MAX`] (strfry did not index it). An addressable
    /// event without a `d` tag gives `d` "" too (NIP-01). The store, the
    /// live keys and [`crate::Filter::matches`] all read tags through this.
    pub fn indexed_tags(&self) -> IndexedTags<'_> {
        IndexedTags { tags: self.tags(), virtual_d: self.class() == Class::Addressable }
    }

    /// The id the event's fields give: sha256 of
    /// `[0,<pubkey>,<created_at>,<kind>,<tags>,<content>]`.
    pub fn compute_id(&self) -> EventId {
        let mut e = sha256::HashEngine::new();
        self.write_id_text(&mut e);
        EventId(sha256::Hash::from_engine(e).to_byte_array())
    }

    fn write_id_text<S: Sink>(&self, out: &mut S) {
        out.put(b"[0,\"");
        out.put(self.pubkey.hex().as_bytes());
        out.put(b"\",");
        json::write_u64(out, self.created_at);
        out.put(b",");
        json::write_u64(out, u64::from(self.kind));
        out.put(b",");
        self.write_tags(out);
        out.put(b",");
        self.write_string(out, self.content);
        out.put(b"]");
    }

    fn write_tags<S: Sink>(&self, out: &mut S) {
        out.put(b"[");
        for (i, tag) in self.tags().enumerate() {
            if i > 0 {
                out.put(b",");
            }
            out.put(b"[");
            for (j, s) in tag.spans.iter().enumerate() {
                if j > 0 {
                    out.put(b",");
                }
                self.write_string(out, *s);
            }
            out.put(b"]");
        }
        out.put(b"]");
    }

    /// A string of the event as JSON. One that came with no escape is the
    /// same text in canonical form (only `"`, `\` and control characters
    /// are escaped, and none of them can stand in JSON unescaped), so it is
    /// copied as it is.
    fn write_string<S: Sink>(&self, out: &mut S, s: Span) {
        if s.start & OWNED == 0 {
            out.put(b"\"");
            out.put(self.text(s).as_bytes());
            out.put(b"\"");
        } else {
            json::write_str(out, self.text(s));
        }
    }

    /// Whether the id is the hash of the fields.
    pub fn verify_id(&self) -> bool {
        self.compute_id() == self.id
    }

    /// Whether the signature is the key's over the id (BIP-340). It does
    /// not check the id: call [`Event::verify_id`] first.
    pub fn verify_sig(&self) -> bool {
        static SECP: LazyLock<Secp256k1<VerifyOnly>> = LazyLock::new(Secp256k1::verification_only);
        let Ok(key) = XOnlyPublicKey::from_byte_array(&self.pubkey.0) else {
            return false;
        };
        let sig = schnorr::Signature::from_byte_array(self.sig.0);
        SECP.verify_schnorr(&sig, &self.id.0, &key).is_ok()
    }

    /// The id, then the signature.
    pub fn verify(&self) -> bool {
        self.verify_id() && self.verify_sig()
    }

    /// The limits and the clock, `now` in unix seconds. Cheapest first;
    /// the id and the signature are the caller's next step.
    pub fn check(&self, limits: &EventLimits, now: u64) -> Result<(), Defect> {
        if self.json.len() > limits.max_bytes {
            return Err(Defect::TooLarge { bytes: self.json.len(), max: limits.max_bytes });
        }
        if self.tag_count() > limits.max_tags {
            return Err(Defect::TooManyTags { count: self.tag_count(), max: limits.max_tags });
        }
        for tag in self.tags() {
            if tag.name().len() == 1 {
                let bytes = tag.value().map_or(0, str::len);
                if bytes > limits.max_tag_value_bytes {
                    return Err(Defect::TagValueTooLarge { bytes, max: limits.max_tag_value_bytes });
                }
            }
        }
        let ephemeral = self.class() == Class::Ephemeral;
        let age = if ephemeral { limits.max_ephemeral_age_secs } else { limits.max_age_secs };
        let earliest = now.saturating_sub(age);
        if self.created_at < earliest {
            let (created_at, earliest) = (self.created_at, earliest);
            return Err(if ephemeral {
                Defect::EphemeralTooOld { created_at, earliest }
            } else {
                Defect::TooOld { created_at, earliest }
            });
        }
        let latest = now.saturating_add(limits.max_future_secs);
        if self.created_at > latest {
            return Err(Defect::TooNew { created_at: self.created_at, latest });
        }
        if let Some(expiration) = self.expiration.filter(|e| *e <= now) {
            return Err(Defect::Expired { expiration });
        }
        Ok(())
    }

    /// The seven fields as compact JSON, strings in canonical form.
    pub fn canonical_json(&self) -> String {
        let mut out: Vec<u8> = Vec::with_capacity(self.json.len());
        out.put(b"{\"id\":\"");
        out.put(self.id.hex().as_bytes());
        out.put(b"\",\"pubkey\":\"");
        out.put(self.pubkey.hex().as_bytes());
        out.put(b"\",\"created_at\":");
        json::write_u64(&mut out, self.created_at);
        out.put(b",\"kind\":");
        json::write_u64(&mut out, u64::from(self.kind));
        out.put(b",\"tags\":");
        self.write_tags(&mut out);
        out.put(b",\"content\":");
        self.write_string(&mut out, self.content);
        out.put(b",\"sig\":\"");
        out.put(self.sig.hex().as_bytes());
        out.put(b"\"}");
        // Made of strings of the event and ASCII alone.
        String::from_utf8(out).unwrap_or_default()
    }
}

impl Sink for sha256::HashEngine {
    fn put(&mut self, bytes: &[u8]) {
        self.input(bytes);
    }
}

impl PartialEq for Event {
    /// The same text.
    fn eq(&self, other: &Event) -> bool {
        self.json == other.json
    }
}
impl Eq for Event {}

impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Event({})", self.json())
    }
}

/// A tag of an event: its name, then its values.
#[derive(Clone, Copy)]
pub struct Tag<'a> {
    event: &'a Event,
    spans: &'a [Span],
}

impl<'a> Tag<'a> {
    /// The first element (a tag has at least one).
    pub fn name(&self) -> &'a str {
        self.get(0).unwrap_or("")
    }
    /// The second element.
    pub fn value(&self) -> Option<&'a str> {
        self.get(1)
    }
    /// Element `i`.
    pub fn get(&self, i: usize) -> Option<&'a str> {
        self.spans.get(i).map(|s| self.event.text(*s))
    }
    /// The number of elements.
    pub fn len(&self) -> usize {
        self.spans.len()
    }
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }
    /// The elements.
    pub fn iter(&self) -> impl Iterator<Item = &'a str> + 'a {
        let event = self.event;
        self.spans.iter().map(move |s| event.text(*s))
    }
}

impl fmt::Debug for Tag<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// The tags of an event, in order.
#[derive(Clone)]
pub struct Tags<'a> {
    event: &'a Event,
    next: usize,
}

impl<'a> Iterator for Tags<'a> {
    type Item = Tag<'a>;
    fn next(&mut self) -> Option<Tag<'a>> {
        let tag = self.event.tag(self.next)?;
        self.next += 1;
        Some(tag)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let left = self.event.tag_count() - self.next;
        (left, Some(left))
    }
}

impl ExactSizeIterator for Tags<'_> {}

/// See [`Event::indexed_tags`]: `(name, value)`, the name one ASCII letter.
#[derive(Clone)]
pub struct IndexedTags<'a> {
    tags: Tags<'a>,
    /// An addressable event that has shown no `d` tag yet.
    virtual_d: bool,
}

impl<'a> Iterator for IndexedTags<'a> {
    type Item = (u8, &'a str);
    fn next(&mut self) -> Option<(u8, &'a str)> {
        for tag in self.tags.by_ref() {
            let name = tag.name().as_bytes();
            if name.len() != 1 || !name[0].is_ascii_alphabetic() {
                continue;
            }
            if name[0] == b'd' {
                self.virtual_d = false;
            }
            let value = tag.value().unwrap_or("");
            if value.len() <= INDEXED_TAG_VALUE_MAX {
                return Some((name[0], value));
            }
        }
        if std::mem::take(&mut self.virtual_d) {
            return Some((b'd', ""));
        }
        None
    }
}

// ---- reading ----

const F_ID: u8 = 1;
const F_PUBKEY: u8 = 2;
const F_CREATED_AT: u8 = 4;
const F_KIND: u8 = 8;
const F_TAGS: u8 = 16;
const F_CONTENT: u8 = 32;
const F_SIG: u8 = 64;

/// The fields as they are read. A fault of a field is noted and reading
/// goes on, so that a text that is not JSON further on is told as such
/// (the frame is unreadable then, not the event).
struct Builder<'t> {
    text: &'t str,
    id: EventId,
    pubkey: PubKey,
    sig: Sig,
    created_at: u64,
    kind: u16,
    content: Span,
    spans: Vec<Span>,
    bounds: Vec<u32>,
    owned: String,
    seen: u8,
    extra: bool,
    /// The keys outside the seven, each once.
    extra_keys: KeySet<'t>,
    expiration: Option<u64>,
    err: Option<EventError>,
}

/// What reading gives, free of the text it was read from.
struct Parts {
    id: EventId,
    pubkey: PubKey,
    sig: Sig,
    created_at: u64,
    kind: u16,
    expiration: Option<u64>,
    content: Span,
    spans: Vec<Span>,
    bounds: Vec<u32>,
    owned: String,
    extra: bool,
}

impl<'t> Builder<'t> {
    fn read(text: &'t str) -> Result<Parts, EventError> {
        let mut b = Builder {
            text,
            id: EventId([0; 32]),
            pubkey: PubKey([0; 32]),
            sig: Sig([0; 64]),
            created_at: 0,
            kind: 0,
            content: Span { start: 0, len: 0 },
            spans: Vec::with_capacity(8),
            bounds: Vec::with_capacity(5),
            owned: String::new(),
            seen: 0,
            extra: false,
            extra_keys: KeySet::default(),
            expiration: None,
            err: None,
        };
        b.bounds.push(0);
        let mut d = serde_json::Deserializer::from_str(text);
        let is_object = EventSeed(&mut b).deserialize(&mut d).map_err(|e| EventError::Json(e.to_string()))?;
        d.end().map_err(|e| EventError::Json(e.to_string()))?;
        if !is_object {
            return Err(EventError::NotObject);
        }
        for (bit, name) in [
            (F_ID, "id"),
            (F_PUBKEY, "pubkey"),
            (F_CREATED_AT, "created_at"),
            (F_KIND, "kind"),
            (F_TAGS, "tags"),
            (F_CONTENT, "content"),
            (F_SIG, "sig"),
        ] {
            if b.seen & bit == 0 {
                b.fail(EventError::Missing(name));
            }
        }
        if b.err.is_none() {
            b.check_tags();
        }
        match b.err.take() {
            Some(e) => Err(e),
            None => Ok(Parts {
                id: b.id,
                pubkey: b.pubkey,
                sig: b.sig,
                created_at: b.created_at,
                kind: b.kind,
                expiration: b.expiration,
                content: b.content,
                spans: b.spans,
                bounds: b.bounds,
                owned: b.owned,
                extra: b.extra,
            }),
        }
    }

    fn fail(&mut self, e: EventError) {
        if self.err.as_ref().is_none_or(|old| e.rank() < old.rank()) {
            self.err = Some(e);
        }
    }

    fn span(&mut self, s: Cow<'t, str>) -> Span {
        if let Cow::Borrowed(b) = &s {
            let base = self.text.as_ptr() as usize;
            let at = b.as_ptr() as usize;
            if at >= base && at + b.len() <= base + self.text.len() {
                return Span { start: (at - base) as u32, len: b.len() as u32 };
            }
        }
        let start = self.owned.len() as u32 | OWNED;
        self.owned.push_str(&s);
        Span { start, len: s.len() as u32 }
    }

    fn span_text(&self, s: Span) -> &str {
        let start = (s.start & !OWNED) as usize;
        let end = start + s.len as usize;
        if s.start & OWNED != 0 {
            &self.owned[start..end]
        } else {
            &self.text[start..end]
        }
    }

    /// The tags strfry read for meaning: `e` and `p` (64 hex), the first
    /// `expiration`, the `a` of a deletion.
    fn check_tags(&mut self) {
        let mut expiration_seen = false;
        let mut fault = None;
        let mut expiration = None;
        for w in self.bounds.windows(2) {
            let spans = &self.spans[w[0] as usize..w[1] as usize];
            let name = self.span_text(spans[0]);
            let value = spans.get(1).map_or("", |s| self.span_text(*s));
            match name {
                "e" | "p" if !hex::is_lower_hex(value.as_bytes(), 64) => {
                    fault = Some(EventError::FixedTag(name.chars().next().unwrap_or('?')));
                }
                "expiration" if !expiration_seen => {
                    expiration_seen = true;
                    match parse_digits(value) {
                        Some(t) if t >= 100 => expiration = Some(t),
                        _ => fault = Some(EventError::Expiration),
                    }
                }
                "a" if self.kind == kind::DELETION => match a_tag_key(value) {
                    None => fault = Some(EventError::ATag),
                    Some(k) if k != self.pubkey => fault = Some(EventError::DeletesOthers),
                    Some(_) => {}
                },
                _ => {}
            }
            if fault.is_some() {
                break;
            }
        }
        if let Some(f) = fault {
            self.fail(f);
        }
        self.expiration = expiration;
    }
}

impl Parts {
    fn build(self, json: Bytes) -> Event {
        Event {
            json,
            id: self.id,
            pubkey: self.pubkey,
            sig: self.sig,
            created_at: self.created_at,
            kind: self.kind,
            expiration: self.expiration,
            content: self.content,
            spans: self.spans,
            bounds: self.bounds,
            owned: self.owned,
        }
    }
}

/// A decimal number of digits alone.
fn parse_digits(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// The key of an `a` tag: `<kind>:<pubkey hex>:<d>` (the `d` may be absent).
fn a_tag_key(value: &str) -> Option<PubKey> {
    let mut parts = value.splitn(3, ':');
    let kind = parts.next()?;
    parse_digits(kind).filter(|k| *k <= u64::from(u16::MAX))?;
    PubKey::from_hex(parts.next()?)
}

/// One value of the event, of whatever type it turned out to be.
enum Field<'t> {
    Str(Cow<'t, str>),
    U64(u64),
    Other,
}

struct FieldSeed;

impl<'t> DeserializeSeed<'t> for FieldSeed {
    type Value = Field<'t>;
    fn deserialize<D: Deserializer<'t>>(self, d: D) -> Result<Field<'t>, D::Error> {
        d.deserialize_any(FieldVisitor)
    }
}

struct FieldVisitor;

impl<'t> Visitor<'t> for FieldVisitor {
    type Value = Field<'t>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("JSON")
    }
    fn visit_borrowed_str<E>(self, v: &'t str) -> Result<Field<'t>, E> {
        Ok(Field::Str(Cow::Borrowed(v)))
    }
    fn visit_str<E>(self, v: &str) -> Result<Field<'t>, E> {
        Ok(Field::Str(Cow::Owned(v.to_string())))
    }
    fn visit_string<E>(self, v: String) -> Result<Field<'t>, E> {
        Ok(Field::Str(Cow::Owned(v)))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Field<'t>, E> {
        Ok(Field::U64(v))
    }
    fn visit_i64<E>(self, _: i64) -> Result<Field<'t>, E> {
        Ok(Field::Other)
    }
    fn visit_f64<E>(self, _: f64) -> Result<Field<'t>, E> {
        Ok(Field::Other)
    }
    fn visit_bool<E>(self, _: bool) -> Result<Field<'t>, E> {
        Ok(Field::Other)
    }
    fn visit_unit<E>(self) -> Result<Field<'t>, E> {
        Ok(Field::Other)
    }
    fn visit_seq<A: SeqAccess<'t>>(self, seq: A) -> Result<Field<'t>, A::Error> {
        skip_seq(seq).map(|()| Field::Other)
    }
    fn visit_map<A: MapAccess<'t>>(self, map: A) -> Result<Field<'t>, A::Error> {
        skip_map(map).map(|()| Field::Other)
    }
}

fn skip_seq<'t, A: SeqAccess<'t>>(mut seq: A) -> Result<(), A::Error> {
    while seq.next_element_seed(StrictSkip)?.is_some() {}
    Ok(())
}

fn skip_map<'t, A: MapAccess<'t>>(map: A) -> Result<(), A::Error> {
    KeySet::default().skip_map(map)
}

/// The event object; its value is whether it was an object at all.
struct EventSeed<'b, 't>(&'b mut Builder<'t>);

impl<'t> DeserializeSeed<'t> for EventSeed<'_, 't> {
    type Value = bool;
    fn deserialize<D: Deserializer<'t>>(self, d: D) -> Result<bool, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'t> Visitor<'t> for EventSeed<'_, 't> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an event")
    }
    fn visit_bool<E>(self, _: bool) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_i64<E>(self, _: i64) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_u64<E>(self, _: u64) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_f64<E>(self, _: f64) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_str<E>(self, _: &str) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_unit<E>(self) -> Result<bool, E> {
        Ok(false)
    }
    fn visit_seq<A: SeqAccess<'t>>(self, seq: A) -> Result<bool, A::Error> {
        skip_seq(seq).map(|()| false)
    }

    fn visit_map<A: MapAccess<'t>>(self, mut map: A) -> Result<bool, A::Error> {
        let b = self.0;
        while let Some(key) = map.next_key_seed(FieldSeed)? {
            let Field::Str(key) = key else { continue };
            let bit = match &*key {
                "id" => F_ID,
                "pubkey" => F_PUBKEY,
                "created_at" => F_CREATED_AT,
                "kind" => F_KIND,
                "tags" => F_TAGS,
                "content" => F_CONTENT,
                "sig" => F_SIG,
                _ => 0,
            };
            if bit == 0 {
                b.extra_keys.note(key)?;
                b.extra = true;
                map.next_value_seed(StrictSkip)?;
                continue;
            }
            if b.seen & bit != 0 {
                return Err(json::twice(&key));
            }
            b.seen |= bit;
            if bit == F_TAGS {
                map.next_value_seed(TagsSeed(b))?;
                continue;
            }
            let value = map.next_value_seed(FieldSeed)?;
            match (bit, value) {
                (F_ID, Field::Str(s)) => match EventId::from_hex(&s) {
                    Some(id) => b.id = id,
                    None => b.fail(EventError::Id),
                },
                (F_PUBKEY, Field::Str(s)) => match PubKey::from_hex(&s) {
                    Some(k) => b.pubkey = k,
                    None => b.fail(EventError::PubKey),
                },
                (F_SIG, Field::Str(s)) => match Sig::from_hex(&s) {
                    Some(sig) => b.sig = sig,
                    None => b.fail(EventError::Sig),
                },
                (F_CREATED_AT, Field::U64(n)) => b.created_at = n,
                (F_KIND, Field::U64(n)) if n <= u64::from(u16::MAX) => b.kind = n as u16,
                (F_CONTENT, Field::Str(s)) => b.content = b.span(s),
                (F_ID, _) => b.fail(EventError::Id),
                (F_PUBKEY, _) => b.fail(EventError::PubKey),
                (F_SIG, _) => b.fail(EventError::Sig),
                (F_CREATED_AT, _) => b.fail(EventError::CreatedAt),
                (F_KIND, _) => b.fail(EventError::Kind),
                _ => b.fail(EventError::Content),
            }
        }
        Ok(true)
    }
}

struct TagsSeed<'b, 't>(&'b mut Builder<'t>);

impl<'t> DeserializeSeed<'t> for TagsSeed<'_, 't> {
    type Value = ();
    fn deserialize<D: Deserializer<'t>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'t> Visitor<'t> for TagsSeed<'_, 't> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("tags")
    }
    fn visit_seq<A: SeqAccess<'t>>(self, mut seq: A) -> Result<(), A::Error> {
        let b = self.0;
        while seq.next_element_seed(TagSeed(&mut *b))?.is_some() {}
        Ok(())
    }
    fn visit_map<A: MapAccess<'t>>(self, map: A) -> Result<(), A::Error> {
        self.0.fail(EventError::Tags);
        skip_map(map)
    }
    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
}

struct TagSeed<'b, 't>(&'b mut Builder<'t>);

impl<'t> DeserializeSeed<'t> for TagSeed<'_, 't> {
    type Value = ();
    fn deserialize<D: Deserializer<'t>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'t> Visitor<'t> for TagSeed<'_, 't> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a tag")
    }
    fn visit_seq<A: SeqAccess<'t>>(self, mut seq: A) -> Result<(), A::Error> {
        let b = self.0;
        let first = b.spans.len();
        while let Some(item) = seq.next_element_seed(FieldSeed)? {
            match item {
                Field::Str(s) => {
                    let span = b.span(s);
                    b.spans.push(span);
                }
                _ => b.fail(EventError::Tags),
            }
        }
        if b.spans.len() == first {
            b.fail(EventError::EmptyTag);
        } else {
            b.bounds.push(b.spans.len() as u32);
        }
        Ok(())
    }
    fn visit_map<A: MapAccess<'t>>(self, map: A) -> Result<(), A::Error> {
        self.0.fail(EventError::Tags);
        skip_map(map)
    }
    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        self.0.fail(EventError::Tags);
        Ok(())
    }
}
