// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The keys an event travels under.
//!
//! A live event is published under each of its [`LiveKey`]s; a relay
//! listens on the keys its open subscriptions need. Any event a filter
//! matches carries at least one of the keys [`Filter::listen`] gives, so a
//! relay that listens on them misses nothing (it still runs
//! [`Filter::matches`] on what comes). The subjects of NATS are made of
//! these keys by the bus.
//!
//! The routing key picks the part of the write queue: one mailbox is
//! always one part, so its order holds.

use crate::event::{Class, Event};
use crate::filter::Filter;
use crate::keys::{EventId, PubKey};
use crate::kind;

/// A key of the live subjects.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LiveKey {
    /// `vr.l.p.<pubkey>`: a `p` tag (a mailbox).
    P(PubKey),
    /// `vr.l.h.<id>`: an `h` tag (a group, a channel).
    H(Box<str>),
    /// `vr.l.t.<name>.<value>`: any other one-letter tag.
    Tag(u8, Box<str>),
    /// `vr.l.a.<pubkey>`: the author.
    Author(PubKey),
    /// `vr.l.id.<id>`: the id.
    Id(EventId),
}

/// What a relay listens on for a filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listen {
    /// These keys: every event the filter matches comes under one of them.
    /// Empty for a filter that matches nothing.
    Keys(Vec<LiveKey>),
    /// No key narrows it (kinds alone, or nothing): only a peer asks so,
    /// and it is served from the stream of every live event.
    Everything,
}

/// The key of the part of the write queue an event goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RoutingKey<'a> {
    /// The first `p` of a gift wrap (1059): the receiver's mailbox.
    Mailbox(PubKey),
    /// The first `h` of a regular event: a group's or a channel's.
    Group(&'a str),
    /// The author, for everything else.
    Author(PubKey),
}

impl RoutingKey<'_> {
    /// The part of `parts` (at least 1): FNV-1a 64 of the key's text (hex
    /// for a key), so every relay and writer of any version agrees.
    pub fn part(&self, parts: u32) -> u32 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mut eat = |bytes: &[u8]| {
            for b in bytes {
                h ^= u64::from(*b);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        };
        match self {
            RoutingKey::Mailbox(k) | RoutingKey::Author(k) => eat(k.hex().as_bytes()),
            RoutingKey::Group(g) => eat(g.as_bytes()),
        }
        (h % u64::from(parts.max(1))) as u32
    }
}

impl Event {
    /// The live keys the event is published under: its author, its id and
    /// each of its indexed tags ([`Event::indexed_tags`]), each once.
    pub fn live_keys(&self) -> Vec<LiveKey> {
        let mut keys = Vec::with_capacity(2 + self.tag_count());
        keys.push(LiveKey::Author(*self.pubkey()));
        keys.push(LiveKey::Id(*self.id()));
        for (name, value) in self.indexed_tags() {
            let key = match name {
                // A `p` is 64 hex: the reading of the event made sure.
                b'p' => match PubKey::from_hex(value) {
                    Some(k) => LiveKey::P(k),
                    None => continue,
                },
                b'h' => LiveKey::H(value.into()),
                _ => LiveKey::Tag(name, value.into()),
            };
            keys.push(key);
        }
        first_of_each(keys)
    }

    /// The routing key of the write queue: the first `p` of a gift wrap,
    /// the first `h` of a regular event (a group's or a channel's), else
    /// the author. A replaceable or addressable event always goes by its
    /// author, so the versions of one address share a part.
    pub fn routing_key(&self) -> RoutingKey<'_> {
        if self.kind() == kind::GIFT_WRAP {
            if let Some(k) = self.first_value("p").and_then(PubKey::from_hex) {
                return RoutingKey::Mailbox(k);
            }
        }
        if self.class() == Class::Regular {
            if let Some(h) = self.first_value("h") {
                return RoutingKey::Group(h);
            }
        }
        RoutingKey::Author(*self.pubkey())
    }
}

/// Up to this many keys (a usual event's few) a list searched at each key
/// is the cheapest way to keep each once.
const FEW_KEYS: usize = 16;

/// `keys` with each kept once, at its first place. An event may hold 2 000
/// tags: a list searched at each one was 2 million comparisons an event
/// (a security review); past a few, the places are sorted by key instead.
fn first_of_each(keys: Vec<LiveKey>) -> Vec<LiveKey> {
    if keys.len() <= FEW_KEYS {
        let mut out: Vec<LiveKey> = Vec::with_capacity(keys.len());
        for k in keys {
            if !out.contains(&k) {
                out.push(k);
            }
        }
        return out;
    }
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_unstable_by(|a, b| keys[*a].cmp(&keys[*b]).then(a.cmp(b)));
    let mut keep = vec![false; keys.len()];
    for (i, at) in order.iter().enumerate() {
        keep[*at] = i == 0 || keys[order[i - 1]] != keys[*at];
    }
    keys.into_iter().zip(keep).filter_map(|(k, keep)| keep.then_some(k)).collect()
}

impl Filter {
    /// The live keys a relay listens on for this filter. A key that names
    /// one thing (`ids`, `p`, `h`, `e`, `s`, `authors`) goes before one
    /// that many events share (`d` "veydan" is every presence beat of the
    /// network, `c` "feed" every post): of the first sort the one with the
    /// fewest values (at a tie in that order), and only without any of
    /// them the other tags, the fewest values first (`d`, `c`, the rest by
    /// name). [`Listen::Everything`] when it names none of them.
    pub fn listen(&self) -> Listen {
        const NAMING: &[u8] = b"phes";
        const SHARED: &[u8] = b"dc";
        let mut best: Option<(bool, usize, u32, Listen)> = None;
        let mut offer = |shared: bool, count: usize, rank: u32, make: &dyn Fn() -> Vec<LiveKey>| {
            if best.as_ref().is_none_or(|(s, c, r, _)| (shared, count, rank) < (*s, *c, *r)) {
                best = Some((shared, count, rank, Listen::Keys(make())));
            }
        };
        if let Some(ids) = self.ids() {
            offer(false, ids.len(), 0, &|| ids.iter().map(|i| LiveKey::Id(*i)).collect());
        }
        for t in self.tags() {
            let (shared, rank) = if let Some(i) = NAMING.iter().position(|c| *c == t.name()) {
                (false, 1 + i as u32)
            } else if let Some(i) = SHARED.iter().position(|c| *c == t.name()) {
                (true, i as u32)
            } else {
                (true, 10 + u32::from(t.name()))
            };
            offer(shared, t.values().len(), rank, &|| {
                t.values()
                    .iter()
                    .filter_map(|v| match t.name() {
                        b'p' => PubKey::from_hex(v).map(LiveKey::P),
                        b'h' => Some(LiveKey::H(v.clone())),
                        n => Some(LiveKey::Tag(n, v.clone())),
                    })
                    .collect()
            });
        }
        if let Some(authors) = self.authors() {
            offer(false, authors.len(), 100, &|| authors.iter().map(|a| LiveKey::Author(*a)).collect());
        }
        best.map_or(Listen::Everything, |(_, _, _, l)| l)
    }
}
