// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The tags a question may name a key by (spec/compat.md 5): `#p`, `#h`,
//! `#d`, `#e`, `#c`, `#s`. Only these are indexed in the store, published
//! live and listened on; the store, the bus and the index of the
//! subscriptions take them from here so that the three agree.
//!
//! Of one event at most `LIMITS_MAX_INDEXED_TAGS` distinct values, the first
//! in its order: an event of 2 000 tags was 2 000 publishes and 2 000 index
//! rows of its whole text (a security review).

use std::collections::HashSet;

/// The names, in the order the store chooses the leading tag of a filter
/// (spec/design.md 2).
pub const TAG_NAMES: &[u8] = b"pedhcs";

/// Whether a question may name a key by tag `name`.
pub fn tag(name: u8) -> bool {
    TAG_NAMES.contains(&name)
}

/// Up to this many a list searched at each value is the cheapest way to
/// keep each once (an event of the apps has a few).
const FEW: usize = 16;

/// Of the indexed tags of an event (`Event::indexed_tags`, in its order):
/// those of a served name, each value once, the first `most`.
pub fn tags<'a>(all: impl Iterator<Item = (u8, &'a str)>, most: usize) -> Vec<(u8, &'a str)> {
    let mut out: Vec<(u8, &'a str)> = Vec::new();
    let mut seen: HashSet<(u8, &'a str)> = HashSet::new();
    for t in all.filter(|(n, _)| tag(*n)) {
        if out.len() >= most {
            break;
        }
        if out.len() < FEW {
            if !out.contains(&t) {
                out.push(t);
            }
            continue;
        }
        if seen.is_empty() {
            seen.extend(out.iter().copied());
        }
        if seen.insert(t) {
            out.push(t);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn served_names_alone_each_once_the_first_most() {
        let all = [(b'p', "a"), (b't', "x"), (b'p', "a"), (b'h', "g"), (b'k', "1"), (b'e', "b"), (b'h', "g")];
        assert_eq!(tags(all.into_iter(), 10), vec![(b'p', "a"), (b'h', "g"), (b'e', "b")]);
        assert_eq!(tags(all.into_iter(), 2), vec![(b'p', "a"), (b'h', "g")]);
        let values: Vec<String> = (0..3000).map(|i| format!("{}", i % 1500)).collect();
        let many: Vec<(u8, &str)> = values.iter().map(|v| (b'p', v.as_str())).collect();
        let got = tags(many.iter().copied(), 64);
        assert_eq!(got.len(), 64);
        assert_eq!(got[63], (b'p', "63"));
        assert_eq!(tags(many.iter().copied(), 100_000).len(), 1500, "each once");
        assert!(tag(b'p') && tag(b's') && !tag(b't') && !tag(b'T'));
    }
}
