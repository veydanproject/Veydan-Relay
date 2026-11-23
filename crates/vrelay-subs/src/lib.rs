// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! vrelay-subs: who of this relay's connections waits for a live event
//! (spec/design.md, sections 1 and 4).
//!
//! - [`Index`]: the open subscriptions of the process by live key. A live
//!   event comes from the bus once per process; [`Index::matches`] finds
//!   the subscriptions under its keys and checks only those.
//! - [`Presence`]: the last presence of each key, kept in memory in place
//!   of the store.
//! - [`fan_out`]: the frames of a live event, made once per distinct
//!   subscription id, handed to a sink of the caller.
//!
//! How the net crate drives it:
//!
//! 1. On a REQ that passes the policy: [`Index::add`] first (the live
//!    events from now on are caught), then the stored answer, `EOSE`, then
//!    the live ones the connection had queued meanwhile, each once.
//! 2. On a CLOSE, [`Index::remove`]; when the socket goes,
//!    [`Index::remove_conn`].
//! 3. Every [`Interest`] answered goes, as keys, to one task that calls
//!    [`Listened::settle`] and tells the bus `listen`/`unlisten` from its
//!    answer.
//! 4. The task that reads the bus calls [`fan_out`] for each event and
//!    gives each frame to its connection's queue.
//!
//! The live part of a subscription: `since` and `until` hold as written
//! (a live event dated outside them is not given), `limit` does not: it
//! bounds the stored answer only (spec/compat.md, section 5).

mod fanout;
mod index;
mod key;
mod presence;

pub use fanout::{fan_out, fan_out_subs, FanOut, Frame};
pub use index::{keys_of, listen_of, ConnId, Index, Interest, Listened};
pub use presence::Presence;
