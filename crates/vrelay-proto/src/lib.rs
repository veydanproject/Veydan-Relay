// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! vrelay-proto: the words of the protocol, as VRelay reads and writes them.
//!
//! No I/O, no async, no config. The facts of the protocol live here as
//! constants (kinds, lengths, NIPs); a number an operator may change is an
//! argument ([`EventLimits`], [`FilterLimits`], [`MsgLimits`]), filled by
//! the caller from vrelay-config.
//!
//! The hot path of a relay of a million connections: a frame is read once,
//! an event keeps the JSON text it came in and hands it on untouched, and
//! what need not be copied is not.

mod event;
mod filter;
mod hex;
pub mod json;
mod keys;
mod live;
mod msg;
pub mod stats;

pub use event::{newer, replaces, Address, Class, Defect, Event, EventError, EventLimits, IndexedTags, Tag, Tags};
pub use filter::{Filter, FilterError, FilterLimits, ListLimits, TagFilter};
pub use hex::Hex;
pub use keys::{EventId, PubKey, Sig};
pub use live::{Listen, LiveKey, RoutingKey};
pub use msg::{peek_verb, ClientMsg, MsgError, MsgErrorKind, MsgLimits, RelayMsg, SubId, Verb};

/// Hex digits of an event id or a key.
pub const ID_HEX_LEN: usize = 64;
/// Hex digits of a signature.
pub const SIG_HEX_LEN: usize = 128;
/// Bytes of a tag value a filter can ask for: strfry did not index a
/// longer one (`MAX_INDEXED_TAG_VAL_SIZE`), so no filter matched it.
pub const INDEXED_TAG_VALUE_MAX: usize = 255;

/// The NIPs VRelay speaks (the `supported_nips` of NIP-11): the basics,
/// deletion, the document, expiration, sign-in, COUNT, negentropy.
pub const NIPS: &[u16] = &[1, 9, 11, 40, 42, 45, 77];

/// The kinds the relay or its policy knows by number.
pub mod kind {
    /// A profile (replaceable).
    pub const PROFILE: u16 = 0;
    /// A follow list (replaceable).
    pub const FOLLOWS: u16 = 3;
    /// A deletion (NIP-09).
    pub const DELETION: u16 = 5;
    /// An event of a group, under its `h`.
    pub const GROUP_EVENT: u16 = 9;
    /// The journal of a group (its operations and the chain of its keys),
    /// under its `h`, kept for ever.
    pub const GROUP_JOURNAL: u16 = 1009;
    /// A gift wrap (NIP-59), given by its `p`.
    pub const GIFT_WRAP: u16 = 1059;
    /// The sealed content of a channel, under its `h`.
    pub const CHANNEL_CONTENT: u16 = 1390;
    /// The open journal of a channel.
    pub const CHANNEL_JOURNAL: u16 = 1391;
    /// An epoch of a channel's scope.
    pub const CHANNEL_EPOCH: u16 = 1392;
    /// A snapshot of a channel's readers.
    pub const CHANNEL_SNAPSHOT: u16 = 1393;
    /// A relay list (NIP-65).
    pub const RELAY_LIST: u16 = 10002;
    /// An inbox relay list (NIP-17).
    pub const DM_RELAYS: u16 = 10050;
    /// The post-quantum key of an account (replaceable): its ML-KEM key,
    /// published, written and read as the inbox relay list is.
    pub const PQ_KEY: u16 = 10390;
    /// The ephemeral twin of a group event: a «typing» under its `h`.
    pub const GROUP_TYPING: u16 = 20009;
    /// The ephemeral wrap of a «typing» to a person, given by its `p`.
    pub const TYPING_WRAP: u16 = 21059;
    /// A «typing» under a channel's post (ephemeral).
    pub const CHANNEL_TYPING: u16 = 21390;
    /// The sign-in (NIP-42).
    pub const AUTH: u16 = 22242;
    /// App data (NIP-78): relations, link codes.
    pub const APP_DATA: u16 = 30078;
    /// A note to a peer's devices.
    pub const PEER_NOTE: u16 = 30079;
    /// Presence and focus (addressable, kept in memory only).
    pub const PRESENCE: u16 = 30315;
    /// The card of a channel (addressable).
    pub const CHANNEL_CARD: u16 = 30390;
    /// The heartbeat of a channel's keeper (addressable).
    pub const KEEPER_HEARTBEAT: u16 = 30391;
}

#[cfg(test)]
mod tests;
