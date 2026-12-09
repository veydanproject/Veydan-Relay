// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Which table answers a filter, the same for both
//! stores so that they refuse and leave out the same things.

use vrelay_proto::{kind, Class, EventId, Filter, PubKey};

use crate::StoreError;

/// Kinds not found by their author: each is signed by a key used once and
/// thrown away, so no question names it, and a row of `by_author` and a mark
/// a new key of `author_buckets` would be two writes an event for an index
/// nobody reads: a gift wrap (NIP-59), an event of a
/// group and the journal of a group (Veydan-Space:
/// crates/messenger/groups/src/wire.rs; the apps read both by `#h`), the
/// content of a channel (crates/communities/core/src/wire.rs `seal_content`).
/// New writes only: the rows of such events written before stay until their
/// TTL (the journal's have none: they stay, read by nobody).
pub const NOT_BY_AUTHOR: &[u16] = &[kind::GIFT_WRAP, kind::GROUP_EVENT, kind::GROUP_JOURNAL, CHANNEL_CONTENT];

/// The content of a channel (communities, `KIND_CONTENT`).
const CHANNEL_CONTENT: u16 = 1390;

/// The order a leading tag is chosen in: the tags a
/// question may name a key by, the only ones indexed
/// (`vrelay_config::served`). A filter of other tags alone is not served.
const TAG_ORDER: &[u8] = vrelay_config::served::TAG_NAMES;

/// Which classes of kinds a filter can give.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Classes {
    /// Regular kinds (ephemeral ones are never stored).
    pub regular: bool,
    /// Replaceable or addressable kinds.
    pub replaced: bool,
}

impl Classes {
    pub fn of(filter: &Filter) -> Classes {
        match filter.kinds() {
            None => Classes { regular: true, replaced: true },
            Some(ks) => Classes {
                regular: ks.iter().any(|k| Class::of(*k) == Class::Regular),
                replaced: ks.iter().any(|k| Class::of(*k).is_replaced()),
            },
        }
    }
}

/// How a filter is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Plan {
    /// It can give nothing stored.
    Nothing,
    /// Point reads of `event`.
    Ids(Vec<EventId>),
    /// The partitions of one tag, a value each, merged.
    Tag { name: u8, values: Vec<Box<str>>, classes: Classes },
    /// The partitions of the authors: `by_author` for the regular kinds,
    /// `latest` for the replaced ones.
    Authors { authors: Vec<PubKey>, classes: Classes },
}

impl Plan {
    pub fn of(filter: &Filter) -> Result<Plan, StoreError> {
        if filter.never() || filter.limit() == Some(0) {
            return Ok(Plan::Nothing);
        }
        let classes = Classes::of(filter);
        if !classes.regular && !classes.replaced {
            // Ephemeral kinds alone: never stored.
            return Ok(Plan::Nothing);
        }
        if let Some(ids) = filter.ids() {
            return Ok(Plan::Ids(ids.to_vec()));
        }
        if let Some(authors) = filter.authors() {
            // Authors and replaced kinds only: `latest`, whatever tags.
            if !classes.regular {
                return Ok(Plan::Authors { authors: authors.to_vec(), classes });
            }
        }
        // Of the indexed tags only: another is checked on the rows.
        let lead = filter
            .tags()
            .iter()
            .filter_map(|t| TAG_ORDER.iter().position(|c| *c == t.name()).map(|rank| (t, rank)))
            .min_by_key(|(t, rank)| (t.values().len() > 1, *rank))
            .map(|(t, _)| t);
        if let Some(t) = lead {
            return Ok(Plan::Tag { name: t.name(), values: t.values().to_vec(), classes });
        }
        if let Some(authors) = filter.authors() {
            return Ok(Plan::Authors { authors: authors.to_vec(), classes });
        }
        Err(StoreError::Unsupported("a filter needs ids, authors or a tag of #p, #h, #d, #e, #c, #s".into()))
    }

    /// Whether the plan's rows can be checked without the event's text:
    /// the leading key, the kind, the author and the time say it all. (The
    /// rows of `addr_tag` come with their text all the same: walk.rs.)
    pub fn light(&self, filter: &Filter) -> bool {
        match self {
            Plan::Tag { .. } => filter.tags().len() == 1,
            Plan::Authors { .. } => filter.tags().is_empty(),
            Plan::Nothing | Plan::Ids(_) => false,
        }
    }
}

/// How many a question gives at most.
pub(crate) fn need(filter: &Filter, cap: usize) -> usize {
    match filter.limit() {
        Some(l) => usize::try_from(l).unwrap_or(usize::MAX).min(cap),
        None => cap,
    }
}

/// Whether a stored event of `kind` is found by its author.
pub(crate) fn by_author(kind: u16) -> bool {
    Class::of(kind) == Class::Regular && !NOT_BY_AUTHOR.contains(&kind)
}

/// The order of the answers: `created_at` descending, then the id.
#[cfg(feature = "memory")]
pub(crate) fn order(a: (u64, &EventId), b: (u64, &EventId)) -> std::cmp::Ordering {
    b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vrelay_proto::FilterLimits;

    fn plan(text: &str) -> Result<Plan, StoreError> {
        Plan::of(&Filter::parse(text, &FilterLimits { max_tag_names: 3 }).unwrap())
    }

    #[test]
    fn the_leading_key_is_chosen_as_the_design_says() {
        let k = "a".repeat(64);
        let p = format!(r##"{{"kinds":[1059],"#p":["{k}"],"#h":["g"]}}"##);
        assert!(matches!(plan(&p).unwrap(), Plan::Tag { name: b'p', .. }));
        let one_before_many = format!(r##"{{"#p":["{k}","{}"],"#h":["g"]}}"##, "b".repeat(64));
        assert!(matches!(plan(&one_before_many).unwrap(), Plan::Tag { name: b'h', .. }));
        let latest = format!(r##"{{"kinds":[30078],"authors":["{k}"],"#d":["x"]}}"##);
        assert!(matches!(plan(&latest).unwrap(), Plan::Authors { .. }));
        let note = format!(r##"{{"kinds":[1],"authors":["{k}"],"#t":["x"]}}"##);
        assert!(matches!(plan(&note).unwrap(), Plan::Authors { .. }), "a tag not indexed leads nothing");
        assert!(matches!(plan(r##"{"kinds":[1],"#t":["x"]}"##), Err(StoreError::Unsupported(_))));
        let reply = format!(r##"{{"kinds":[1],"authors":["{k}"],"#e":["{k}"]}}"##);
        assert!(matches!(plan(&reply).unwrap(), Plan::Tag { name: b'e', .. }));
        assert!(matches!(plan(r#"{"kinds":[1]}"#), Err(StoreError::Unsupported(_))));
        // The profiles, the inbox relays and the post-quantum keys of the
        // contacts, and one key on demand: `latest` alone.
        for kinds in ["0,10050,10390", "10390"] {
            let keys = format!(r##"{{"kinds":[{kinds}],"authors":["{k}","{}"]}}"##, "b".repeat(64));
            assert!(matches!(plan(&keys).unwrap(), Plan::Authors { classes: Classes { regular: false, replaced: true }, .. }), "{kinds}");
        }
        assert_eq!(plan(r##"{"kinds":[20009],"#h":["g"]}"##).unwrap(), Plan::Nothing);
        assert_eq!(plan(r##"{"#h":["g"],"limit":0}"##).unwrap(), Plan::Nothing);
    }

    /// The kinds signed by a key used once get no row by their author.
    #[test]
    fn kinds_of_one_time_keys_are_not_indexed_by_author() {
        for k in [kind::GIFT_WRAP, kind::GROUP_EVENT, kind::GROUP_JOURNAL, CHANNEL_CONTENT] {
            assert!(!by_author(k), "{k}");
        }
        for k in [1, kind::DELETION, kind::CHANNEL_JOURNAL] {
            assert!(by_author(k), "{k}");
        }
        assert!(!by_author(kind::PROFILE), "replaceable: in latest");
        assert!(!by_author(kind::PQ_KEY), "replaceable: in latest");
    }
}
