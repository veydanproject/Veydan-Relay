// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A filter of a question (NIP-01), read as strictly as vguard and strfry
//! read it together, and matched against an event.
//!
//! What is refused: a key strfry did not know, a tag key that is not `#`
//! and one letter, ids, authors and `#e`/`#p` values that are not 64
//! lowercase hex, kinds out of 0..65535, a tag value longer than strfry
//! indexed, `since`/`until`/`limit` that are not whole numbers, more tag
//! names than the limit. An empty list is taken and matches nothing
//! (strfry's `neverMatch`); the policy reads it as vguard did
//! ([`Filter::can_give_kind`]).

use std::fmt;

use serde_json::{Map, Value};

use crate::event::Event;
use crate::json::{self, Sink};
use crate::keys::{EventId, PubKey};
use crate::INDEXED_TAG_VALUE_MAX;

/// The limits of a filter an operator sets; filled by the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterLimits {
    /// Tag names in one filter (strfry: 3, "too many tags in filter").
    pub max_tag_names: usize,
}

/// The longest lists of one filter of a client; filled
/// by the caller. A filter over one is refused whole (`invalid:`), never
/// cut: a cut filter would answer another question. Neither strfry nor
/// vguard had them; the frame alone bounded a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListLimits {
    pub max_ids: usize,
    pub max_authors: usize,
    pub max_kinds: usize,
    /// Values of one tag (`#p`, `#h`, `#d`, …).
    pub max_tag_values: usize,
    /// The lengths of all the lists of the filter multiplied: what it can
    /// expand to where the lists are crossed (the presence of the network
    /// is looked up by author × kind × `d`).
    pub max_product: usize,
}

impl ListLimits {
    /// No bound: the filters of a peer's own code, the store, the tests.
    pub const NONE: ListLimits =
        ListLimits { max_ids: usize::MAX, max_authors: usize::MAX, max_kinds: usize::MAX, max_tag_values: usize::MAX, max_product: usize::MAX };
}

/// Why a filter is not read. `Display` gives vguard's words where it had
/// some (the text of `CLOSED "invalid: …"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterError {
    /// Not JSON, or a key twice in one object.
    Json(String),
    NotObject,
    /// The field is not a list.
    NotList(String),
    /// The list holds a value that is not a string.
    NotStrings(String),
    /// An id that is not 64 lowercase hex.
    Ids,
    /// An author that is not 64 lowercase hex.
    Authors,
    /// A kind that is not a number 0..65535.
    Kinds,
    /// A value of `#e` or `#p` that is not 64 lowercase hex.
    FixedTag(char),
    /// A tag value longer than [`INDEXED_TAG_VALUE_MAX`].
    TagValueTooLong(char),
    /// `since`, `until` or `limit` is not a whole number 0..2^64.
    Number(&'static str),
    /// A key strfry did not know.
    UnknownKey(String),
    /// `#` and not one letter.
    TagName(String),
    /// More tag names than the limit.
    TooManyTags { max: usize },
    /// A list longer than its limit ([`ListLimits`]): `ids`, `authors`,
    /// `kinds` or a tag (`#d`).
    TooLong { list: String, max: usize },
    /// The lists multiplied are more than [`ListLimits::max_product`].
    TooBroad { max: usize },
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FilterError::Json(e) => f.write_str(e),
            FilterError::NotObject => f.write_str("a filter is an object"),
            FilterError::NotList(k) => write!(f, "{k:.40} is not a list"),
            FilterError::NotStrings(k) => write!(f, "{k:.40} holds a value that is not a string"),
            FilterError::Ids => f.write_str("ids are full event ids, 64 hex"),
            FilterError::Authors => f.write_str("authors are full keys, 64 hex"),
            FilterError::Kinds => f.write_str("kinds are numbers 0..65535"),
            FilterError::FixedTag(c) => write!(f, "#{c} holds full ids or keys, 64 hex"),
            FilterError::TagValueTooLong(c) => {
                write!(f, "#{c} holds a value longer than {INDEXED_TAG_VALUE_MAX} bytes")
            }
            FilterError::Number(k) => write!(f, "{k} is a whole number"),
            FilterError::UnknownKey(k) => write!(f, "unrecognised filter item: {k:.40}"),
            FilterError::TagName(k) => write!(f, "unindexed tag filter: {k:.40}"),
            FilterError::TooManyTags { max } => write!(f, "too many tags in filter: at most {max}"),
            FilterError::TooLong { list, max } => write!(f, "at most {max} values of {list:.40} in one filter"),
            FilterError::TooBroad { max } => write!(f, "at most {max} combinations of ids, authors, kinds and tag values in one filter"),
        }
    }
}

impl std::error::Error for FilterError {}

/// The values asked of one tag name: sorted, each once.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TagFilter {
    name: u8,
    values: Vec<Box<str>>,
}

impl TagFilter {
    /// The letter.
    pub fn name(&self) -> u8 {
        self.name
    }
    /// The values, sorted, each once.
    pub fn values(&self) -> &[Box<str>] {
        &self.values
    }
    /// Whether `value` is one of them.
    pub fn contains(&self, value: &str) -> bool {
        if self.values.len() <= 8 {
            return self.values.iter().any(|v| &**v == value);
        }
        self.values.binary_search_by(|v| (**v).cmp(value)).is_ok()
    }
}

/// A filter. Its lists are kept sorted and each value once: change them
/// through the setters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Filter {
    ids: Option<Vec<EventId>>,
    authors: Option<Vec<PubKey>>,
    kinds: Option<Vec<u16>>,
    /// Sorted by name.
    tags: Vec<TagFilter>,
    since: Option<u64>,
    until: Option<u64>,
    limit: Option<u64>,
}

fn sorted<T: Ord>(mut v: Vec<T>) -> Vec<T> {
    v.sort_unstable();
    v.dedup();
    v
}

fn strings<'a>(key: &str, v: &'a Value) -> Result<Vec<&'a str>, FilterError> {
    let Value::Array(items) = v else {
        return Err(FilterError::NotList(key.to_string()));
    };
    items.iter().map(|i| i.as_str().ok_or_else(|| FilterError::NotStrings(key.to_string()))).collect()
}

fn number(key: &'static str, v: &Value) -> Result<u64, FilterError> {
    v.as_u64().ok_or(FilterError::Number(key))
}

impl Filter {
    /// A filter that asks for everything (no field).
    pub fn new() -> Filter {
        Filter::default()
    }

    /// Reads a filter from its JSON text; a key twice is refused.
    pub fn parse(text: &str, limits: &FilterLimits) -> Result<Filter, FilterError> {
        let v = json::parse_strict(text).map_err(FilterError::Json)?;
        Filter::from_value(&v, limits)
    }

    /// [`Filter::parse`] with the lists bounded.
    pub fn parse_within(text: &str, limits: &FilterLimits, lists: &ListLimits) -> Result<Filter, FilterError> {
        let v = json::parse_strict(text).map_err(FilterError::Json)?;
        Filter::from_value_within(&v, limits, lists)
    }

    /// Reads a filter from a value read strictly (`json::parse_strict`).
    /// Fields are read in the order of their keys, as strfry read them.
    /// No bound on its lists: [`Filter::from_value_within`] for a client's.
    pub fn from_value(value: &Value, limits: &FilterLimits) -> Result<Filter, FilterError> {
        Filter::from_value_within(value, limits, &ListLimits::NONE)
    }

    /// [`Filter::from_value`] with the lists bounded: a list is measured
    /// before a value of it is read, the product once all are read.
    pub fn from_value_within(value: &Value, limits: &FilterLimits, lists: &ListLimits) -> Result<Filter, FilterError> {
        let Value::Object(map) = value else {
            return Err(FilterError::NotObject);
        };
        let f = Filter::from_map(map, limits, lists)?;
        if f.product() > lists.max_product {
            return Err(FilterError::TooBroad { max: lists.max_product });
        }
        Ok(f)
    }

    /// The lengths of its lists multiplied (1 for a filter of none).
    pub fn product(&self) -> usize {
        let lens = [self.ids.as_ref().map(Vec::len), self.authors.as_ref().map(Vec::len), self.kinds.as_ref().map(Vec::len)];
        let tags = self.tags.iter().map(|t| Some(t.values.len()));
        lens.into_iter().chain(tags).flatten().fold(1usize, usize::saturating_mul)
    }

    fn from_map(map: &Map<String, Value>, limits: &FilterLimits, lists: &ListLimits) -> Result<Filter, FilterError> {
        let mut f = Filter::default();
        for (key, v) in map {
            let max = match key.as_str() {
                "ids" => lists.max_ids,
                "authors" => lists.max_authors,
                "kinds" => lists.max_kinds,
                k if k.starts_with('#') => lists.max_tag_values,
                _ => usize::MAX,
            };
            if matches!(v, Value::Array(items) if items.len() > max) {
                return Err(FilterError::TooLong { list: key.clone(), max });
            }
            match key.as_str() {
                "ids" => {
                    let ids = strings(key, v)?;
                    let ids = ids.iter().map(|s| EventId::from_hex(s)).collect::<Option<Vec<_>>>();
                    f.ids = Some(sorted(ids.ok_or(FilterError::Ids)?));
                }
                "authors" => {
                    let keys = strings(key, v)?;
                    let keys = keys.iter().map(|s| PubKey::from_hex(s)).collect::<Option<Vec<_>>>();
                    f.authors = Some(sorted(keys.ok_or(FilterError::Authors)?));
                }
                "kinds" => {
                    let Value::Array(items) = v else {
                        return Err(FilterError::NotList(key.clone()));
                    };
                    let kinds = items
                        .iter()
                        .map(|k| k.as_u64().filter(|k| *k <= u64::from(u16::MAX)).map(|k| k as u16))
                        .collect::<Option<Vec<_>>>();
                    f.kinds = Some(sorted(kinds.ok_or(FilterError::Kinds)?));
                }
                "since" => f.since = Some(number("since", v)?),
                "until" => f.until = Some(number("until", v)?),
                "limit" => f.limit = Some(number("limit", v)?),
                k if k.starts_with('#') => {
                    let name = match k.as_bytes() {
                        [b'#', c] if c.is_ascii_alphabetic() => *c,
                        _ => return Err(FilterError::TagName(k.to_string())),
                    };
                    let values = strings(key, v)?;
                    f.tags.push(TagFilter { name, values: check_tag_values(name, values)? });
                    if f.tags.len() > limits.max_tag_names {
                        return Err(FilterError::TooManyTags { max: limits.max_tag_names });
                    }
                }
                k => return Err(FilterError::UnknownKey(k.to_string())),
            }
        }
        // The keys came sorted, `#` before letters: the tags are sorted.
        f.tags.sort_unstable_by_key(|t| t.name);
        Ok(f)
    }

    // ---- reading ----

    pub fn ids(&self) -> Option<&[EventId]> {
        self.ids.as_deref()
    }
    pub fn authors(&self) -> Option<&[PubKey]> {
        self.authors.as_deref()
    }
    pub fn kinds(&self) -> Option<&[u16]> {
        self.kinds.as_deref()
    }
    /// The tag filters, sorted by name.
    pub fn tags(&self) -> &[TagFilter] {
        &self.tags
    }
    /// The values asked of tag `name` (a letter).
    pub fn tag(&self, name: u8) -> Option<&[Box<str>]> {
        self.tags.iter().find(|t| t.name == name).map(|t| t.values.as_slice())
    }
    /// The names of the tags asked, sorted.
    pub fn tag_names(&self) -> impl Iterator<Item = u8> + '_ {
        self.tags.iter().map(|t| t.name)
    }
    pub fn since(&self) -> Option<u64> {
        self.since
    }
    pub fn until(&self) -> Option<u64> {
        self.until
    }
    pub fn limit(&self) -> Option<u64> {
        self.limit
    }

    /// Whether the filter can give an event of `kind`. No `kinds`, or an
    /// empty list, is every kind, as vguard read it: an empty list matches
    /// nothing, but the rules of who reads what do not lean on that.
    pub fn can_give_kind(&self, kind: u16) -> bool {
        match self.kinds.as_deref() {
            None | Some([]) => true,
            Some(ks) => ks.binary_search(&kind).is_ok(),
        }
    }

    /// Whether every kind it can give is one of `of` (false for no kinds).
    pub fn only_kinds(&self, of: impl Fn(u16) -> bool) -> bool {
        match self.kinds.as_deref() {
            None | Some([]) => false,
            Some(ks) => ks.iter().all(|k| of(*k)),
        }
    }

    /// Full ids name its events: a non-empty `ids` (vguard passed such a
    /// filter whatever else it held).
    pub fn by_ids(&self) -> bool {
        self.ids.as_ref().is_some_and(|i| !i.is_empty())
    }

    /// Whether it names a key of the store: ids, authors or a tag. A filter
    /// of kinds alone (or of nothing) is for a peer, served live only.
    pub fn has_key(&self) -> bool {
        self.ids.is_some() || self.authors.is_some() || !self.tags.is_empty()
    }

    /// Whether it can match nothing: a list that is empty (strfry dropped
    /// such a filter), or `since` after `until`.
    pub fn never(&self) -> bool {
        self.ids.as_ref().is_some_and(Vec::is_empty)
            || self.authors.as_ref().is_some_and(Vec::is_empty)
            || self.kinds.as_ref().is_some_and(Vec::is_empty)
            || self.tags.iter().any(|t| t.values.is_empty())
            || matches!((self.since, self.until), (Some(s), Some(u)) if s > u)
    }

    // ---- changing ----

    pub fn set_ids(&mut self, ids: Option<Vec<EventId>>) {
        self.ids = ids.map(sorted);
    }
    pub fn set_authors(&mut self, authors: Option<Vec<PubKey>>) {
        self.authors = authors.map(sorted);
    }
    pub fn set_kinds(&mut self, kinds: Option<Vec<u16>>) {
        self.kinds = kinds.map(sorted);
    }
    /// Sets the values of tag `name` (None takes the tag out). The values
    /// are checked as when read.
    pub fn set_tag(&mut self, name: u8, values: Option<Vec<String>>) -> Result<(), FilterError> {
        if !name.is_ascii_alphabetic() {
            return Err(FilterError::TagName(format!("#{}", name as char)));
        }
        self.tags.retain(|t| t.name != name);
        if let Some(values) = values {
            let values = check_tag_values(name, values.iter().map(String::as_str).collect())?;
            self.tags.push(TagFilter { name, values });
            self.tags.sort_unstable_by_key(|t| t.name);
        }
        Ok(())
    }
    /// Keeps the authors `keep` says yes to.
    pub fn retain_authors(&mut self, keep: impl FnMut(&PubKey) -> bool) {
        if let Some(a) = &mut self.authors {
            a.retain(keep);
        }
    }
    /// Keeps the values of tag `name` that `keep` says yes to.
    pub fn retain_tag_values(&mut self, name: u8, mut keep: impl FnMut(&str) -> bool) {
        if let Some(t) = self.tags.iter_mut().find(|t| t.name == name) {
            t.values.retain(|v| keep(v));
        }
    }
    pub fn set_since(&mut self, since: Option<u64>) {
        self.since = since;
    }
    pub fn set_until(&mut self, until: Option<u64>) {
        self.until = until;
    }
    pub fn set_limit(&mut self, limit: Option<u64>) {
        self.limit = limit;
    }

    // ---- matching ----

    /// Whether `e` is one this filter asks for: every field that is there
    /// holds (several tags ANDed, the values of one ORed), `since` and
    /// `until` inclusive. `limit` does not take part.
    pub fn matches(&self, e: &Event) -> bool {
        if let Some(ks) = &self.kinds {
            if ks.binary_search(&e.kind()).is_err() {
                return false;
            }
        }
        if self.since.is_some_and(|s| e.created_at() < s) || self.until.is_some_and(|u| e.created_at() > u) {
            return false;
        }
        if let Some(ids) = &self.ids {
            if ids.binary_search(e.id()).is_err() {
                return false;
            }
        }
        if let Some(authors) = &self.authors {
            if authors.binary_search(e.pubkey()).is_err() {
                return false;
            }
        }
        self.tags
            .iter()
            .all(|t| e.indexed_tags().any(|(name, value)| name == t.name && t.contains(value)))
    }

    // ---- writing ----

    /// The filter as compact JSON into `out`.
    pub fn write_json(&self, out: &mut Vec<u8>) {
        let mut first = true;
        let mut key = |out: &mut Vec<u8>, k: &str| {
            out.put(if first { b"{" } else { b"," });
            first = false;
            json::write_str(out, k);
            out.put(b":");
        };
        if let Some(ids) = &self.ids {
            key(out, "ids");
            write_list(out, ids.iter().map(|i| i.hex()), |out, h| json::write_str(out, &h));
        }
        if let Some(authors) = &self.authors {
            key(out, "authors");
            write_list(out, authors.iter().map(|a| a.hex()), |out, h| json::write_str(out, &h));
        }
        if let Some(kinds) = &self.kinds {
            key(out, "kinds");
            write_list(out, kinds.iter(), |out, k| json::write_u64(out, u64::from(*k)));
        }
        for t in &self.tags {
            key(out, &format!("#{}", t.name as char));
            write_list(out, t.values.iter(), |out, v| json::write_str(out, v));
        }
        for (k, v) in [("since", self.since), ("until", self.until), ("limit", self.limit)] {
            if let Some(v) = v {
                key(out, k);
                json::write_u64(out, v);
            }
        }
        if first {
            out.put(b"{");
        }
        out.put(b"}");
    }

    /// The filter as compact JSON.
    pub fn to_json(&self) -> String {
        let mut out = Vec::new();
        self.write_json(&mut out);
        String::from_utf8(out).unwrap_or_default()
    }
}

fn write_list<T>(out: &mut Vec<u8>, items: impl Iterator<Item = T>, mut one: impl FnMut(&mut Vec<u8>, T)) {
    out.put(b"[");
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.put(b",");
        }
        one(out, item);
    }
    out.put(b"]");
}

fn check_tag_values(name: u8, values: Vec<&str>) -> Result<Vec<Box<str>>, FilterError> {
    let fixed = name == b'e' || name == b'p';
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        if fixed && !crate::hex::is_lower_hex(v.as_bytes(), 64) {
            return Err(FilterError::FixedTag(name as char));
        }
        if v.len() > INDEXED_TAG_VALUE_MAX {
            return Err(FilterError::TagValueTooLong(name as char));
        }
        out.push(Box::from(v));
    }
    Ok(sorted(out))
}
