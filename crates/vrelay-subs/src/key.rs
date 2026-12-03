// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The keys of the index: a [`LiveKey`] as the index holds it, and the
//! view of a key an event is looked up by without making a `LiveKey` (no
//! allocation for a tag's text on the hot path).

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};

use vrelay_proto::{Event, LiveKey, PubKey};

/// The code of the author and of the id in a [`View`]; a tag's code is its
/// letter, so they never meet.
const AUTHOR_CODE: u8 = 0;
const ID_CODE: u8 = 1;

/// The bit of each field in a subscription's mask: a tag's letter (a–z,
/// A–Z), the author, the id, every event, and one for any other name.
pub(crate) const AUTHOR_BIT: u64 = 1 << 63;
pub(crate) const ID_BIT: u64 = 1 << 62;
pub(crate) const EVERYTHING_BIT: u64 = 1 << 61;
const OTHER_BIT: u64 = 1 << 60;
/// Not a field: the mark of a closed subscription (see `Sub`).
pub(crate) const CLOSED_BIT: u64 = 1 << 59;
const UPPER_FROM: u8 = 26;

/// A key as seen, borrowed: what the hash and the equality of the index
/// are made of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum View<'a> {
    /// The author, the id, or a `p` (by its bytes).
    Bytes(u8, [u8; 32]),
    /// Any other tag, by its text.
    Text(u8, &'a str),
}

impl View<'_> {
    /// The bit of the field of this key.
    pub(crate) fn bit(&self) -> u64 {
        let code = match self {
            View::Bytes(c, _) | View::Text(c, _) => *c,
        };
        match code {
            AUTHOR_CODE => AUTHOR_BIT,
            ID_CODE => ID_BIT,
            name => tag_bit(name),
        }
    }
}

/// The bit of the field of tag `name`.
pub(crate) fn tag_bit(name: u8) -> u64 {
    match name {
        b'a'..=b'z' => 1 << (name - b'a'),
        b'A'..=b'Z' => 1 << (UPPER_FROM + name - b'A'),
        _ => OTHER_BIT,
    }
}

/// The keys of an event as the bus carries it (vrelay-bus
/// `subject::published`): the author, the id and the tags a question may
/// name, each once, the first `most` (`vrelay_config::served`); a `p` that
/// is not a key is skipped. Borrowed: no allocation for a tag's text.
pub(crate) fn event_views(e: &Event, most: usize) -> impl Iterator<Item = View<'_>> {
    let tags = vrelay_config::served::tags(e.indexed_tags(), most);
    [View::Bytes(AUTHOR_CODE, e.pubkey().0), View::Bytes(ID_CODE, e.id().0)].into_iter().chain(tags.into_iter().filter_map(
        |(name, value)| match name {
            b'p' => PubKey::from_hex(value).map(|k| View::Bytes(b'p', k.0)),
            _ => Some(View::Text(name, value)),
        },
    ))
}

/// A live key held by the index: one spelling for one key (a `Tag` of `h`
/// is an `H`, a `Tag` of `p` with a key is a `P`), hashed by its [`View`].
#[derive(Debug, Clone, PartialOrd, Ord)]
pub(crate) struct Key(pub(crate) LiveKey);

impl Key {
    pub(crate) fn new(k: LiveKey) -> Key {
        Key(match k {
            LiveKey::Tag(b'h', v) => LiveKey::H(v),
            LiveKey::Tag(b'p', v) => match PubKey::from_hex(&v) {
                Some(p) => LiveKey::P(p),
                None => LiveKey::Tag(b'p', v),
            },
            k => k,
        })
    }

    pub(crate) fn bit(&self) -> u64 {
        self.view().bit()
    }
}

/// What can be looked up in the index: a held key and a borrowed view
/// alike (the `Borrow` of a trait object lets a `HashMap<Key, _>` be asked
/// with a `View`).
pub(crate) trait Lookup {
    fn view(&self) -> View<'_>;
}

impl Lookup for Key {
    fn view(&self) -> View<'_> {
        match &self.0 {
            LiveKey::Author(k) => View::Bytes(AUTHOR_CODE, k.0),
            LiveKey::Id(i) => View::Bytes(ID_CODE, i.0),
            LiveKey::P(k) => View::Bytes(b'p', k.0),
            LiveKey::H(v) => View::Text(b'h', v),
            LiveKey::Tag(n, v) => View::Text(*n, v),
        }
    }
}

impl Lookup for View<'_> {
    fn view(&self) -> View<'_> {
        *self
    }
}

impl Hash for dyn Lookup + '_ {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.view().hash(h);
    }
}

impl PartialEq for dyn Lookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.view() == other.view()
    }
}

impl Eq for dyn Lookup + '_ {}

impl<'a> Borrow<dyn Lookup + 'a> for Key {
    fn borrow(&self) -> &(dyn Lookup + 'a) {
        self
    }
}

impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.view().hash(h);
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.view() == other.view()
    }
}

impl Eq for Key {}
