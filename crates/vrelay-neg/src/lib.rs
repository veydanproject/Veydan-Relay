// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! vrelay-neg: the relay's half of NIP-77 (negentropy, protocol version
//! 0x61), answered as strfry 1.1.3 answered it (RelayNegentropy.cpp).
//!
//! One open sync is a [`Sync`]: the sealed set of `(created_at, id)` its
//! filter gave and the responder of the `negentropy` crate over it. A
//! message comes in as hex and the answer goes out as hex. A refusal is a
//! [`NegError`]; its words are the caller's (vrelay-policy, words.rs).
//!
//! Memory: [`ITEM_BYTES`] (40) an item while the sync is open, twice that
//! for the moment of [`Sync::open`] (the caller's vector and the sealed
//! one). Nothing else grows with the set.

use std::fmt;

use negentropy::{Id, Item, Negentropy, NegentropyStorageBase, NegentropyStorageVector};
use vrelay_proto::EventId;

mod hex;
mod walk;

/// Bytes an item of an open sync takes: its time and its id, as the
/// crate's storage keeps them.
pub const ITEM_BYTES: usize = std::mem::size_of::<Item>();

/// The least frame the crate's responder takes (`Negentropy::new` refuses
/// less), in its bytes: a fact of the crate, not a setting.
const RESPONDER_FLOOR: u64 = 4096;

/// Why a message is not answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NegError {
    /// The message is no negentropy: strfry's `NEG-ERR "PROTOCOL-ERROR"`,
    /// and the sync is over (strfry removed it). The text is the reason
    /// as the reference implementation gives it, for the log.
    Protocol(String),
    /// The hex does not read: strfry's NOTICE `ERROR: negentropy error:
    /// <this>`, and nothing changes (a NEG-OPEN opens nothing, a NEG-MSG
    /// leaves its sync open).
    BadHex(String),
    /// The filter gave more than `limit` items: strfry's `NEG-ERR
    /// "blocked: too many query results"`; nothing is opened.
    TooMany { limit: usize },
}

impl fmt::Display for NegError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            NegError::Protocol(why) => write!(f, "negentropy: {why}"),
            NegError::BadHex(why) => f.write_str(why),
            NegError::TooMany { limit } => write!(f, "more than {limit} items to sync"),
        }
    }
}

impl std::error::Error for NegError {}

fn protocol(e: negentropy::Error) -> NegError {
    NegError::Protocol(e.to_string())
}

/// One open sync (one NEG-OPEN): owns its sealed item set.
pub struct Sync {
    responder: Negentropy<'static, NegentropyStorageVector>,
    items: usize,
}

impl fmt::Debug for Sync {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("Sync").field("items", &self.items).finish()
    }
}

impl Sync {
    /// Opens a sync and answers its first message.
    ///
    /// `items`: `(created_at, id)` of everything the filter gives, in any
    /// order, duplicates allowed. `message`: the client's hex.
    /// `frame_limit`: the largest answer, in bytes of hex (the JSON around
    /// it is the caller's); 0 is no limit, and a limit below what the
    /// crate takes (8192 of hex) is raised to it. `max_items`: more items
    /// than this are [`NegError::TooMany`] (the setting
    /// `LIMITS_MAX_SYNC_EVENTS`; the store may read one more to know).
    ///
    /// The checks go in strfry's order: the hex (its ingester), the number
    /// of items (its query), the message (its negentropy).
    pub fn open(
        items: Vec<(u64, EventId)>,
        message: &str,
        frame_limit: usize,
        max_items: usize,
    ) -> Result<(Sync, String), NegError> {
        let query = hex::decode(message)?;
        if items.len() > max_items {
            return Err(NegError::TooMany { limit: max_items });
        }
        let mut storage = NegentropyStorageVector::with_capacity(items.len());
        for (at, id) in items {
            storage.insert(at, Id::from_byte_array(id.0)).map_err(protocol)?;
        }
        storage.seal().map_err(protocol)?;
        let count = storage.size().map_err(protocol)?;
        let responder = Negentropy::owned(storage, responder_frame(frame_limit)).map_err(protocol)?;
        let mut sync = Sync { responder, items: count };
        let answer = sync.answer(&query)?;
        Ok((sync, answer))
    }

    /// Answers a further message (NEG-MSG) of this sync.
    pub fn message(&mut self, message: &str) -> Result<String, NegError> {
        let query = hex::decode(message)?;
        self.answer(&query)
    }

    /// The items of the sealed set, duplicates gone.
    pub fn items(&self) -> usize {
        self.items
    }

    /// The bytes the set holds, about.
    pub fn heap_bytes(&self) -> usize {
        self.items * ITEM_BYTES
    }

    fn answer(&mut self, query: &[u8]) -> Result<String, NegError> {
        walk::check(query)?;
        let out = self.responder.reconcile(query).map_err(protocol)?;
        Ok(hex::encode(&out))
    }
}

/// The crate's frame limit for an answer of at most `frame_limit` hex.
///
/// The crate counts binary bytes and stops a range once its answer passes
/// the limit less 200, then ends it with one fingerprint: an answer stays
/// some 50 bytes under the limit. Hex doubles every byte.
fn responder_frame(frame_limit: usize) -> u64 {
    if frame_limit == 0 {
        return 0;
    }
    ((frame_limit / 2) as u64).max(RESPONDER_FLOOR)
}
