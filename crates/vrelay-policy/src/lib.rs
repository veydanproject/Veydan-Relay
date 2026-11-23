// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! vrelay-policy: what vguard decided in front of strfry, as a library the
//! connection task calls (spec/design.md 4; spec/compat.md is the
//! contract). There is no proxy and no upstream relay: what vguard passed
//! on is a [`Run`] or a [`Action::Take`], what it answered itself is a
//! [`Reply`], and what strfry answered is in [`words`] too.
//!
//! Pure decisions: no sockets, no async, no clock of its own (the caller
//! passes `now`, unix seconds, and `at`, an [`Instant`] for the rates), no
//! random of its own (the caller passes the bytes), and every number from
//! vrelay-config ([`Settings`]). The one module that touches the disk is
//! [`files`], the access files of a team or a channel, kept here so that
//! the files and the codes vguard made keep working byte for byte.
//!
//! The connection task:
//!
//! 1. on connect: [`Session::new`], then [`Session::connect`] with 16
//!    random bytes, and send the `AUTH` it gives (a client's, when
//!    [`Settings::challenge_at_open`]; else none);
//! 2. on every text frame: [`judge`] (it reads the frame with
//!    vrelay-proto), and do what the [`Action`] says;
//! 3. on [`Action::Hold`]: keep that frame and every later one but an AUTH
//!    (which is judged at once), at most `AUTH_MAX_HELD_FRAMES` and
//!    `AUTH_MAX_HELD_BYTES`. With `challenge`: first wait
//!    `AUTH_CHALLENGE_WAIT_MS`, then send [`Session::challenge`] (16 random
//!    bytes). Then wait `AUTH_WAIT_MS` for the AUTH. When the AUTH is
//!    answered, the time runs out or one frame more does not fit:
//!    [`Session::wait_over`], then [`judge`] every kept frame again, in
//!    order (the frame that did not fit last);
//! 4. on a stored or live event for a client: [`Lists::hands_out`];
//! 5. on the outcome of a write: [`words::accepted`], [`words::duplicate`],
//!    [`words::older`], [`words::writer_refused`], [`words::not_stored`],
//!    [`words::not_stored_in_time`]; on a failed question:
//!    [`words::unsupported`], [`words::not_read`] (and [`Session::close`]);
//! 6. a binary frame of a client: [`words::binary_frame`].
//!
//! The HTTP side: [`api::Api::handle`] for every request of
//! `/.well-known/veydan-access/v1/*` and `/_access`.

use vrelay_proto::{ClientMsg, Event, Filter, SubId};

pub mod access;
pub mod api;
pub mod auth;
pub mod files;
pub mod frame;
pub mod invites;
pub mod lists;
pub mod nip98;
pub mod read;
pub mod session;
pub mod words;
pub mod write;

pub use frame::{judge, judge_with};
pub use lists::{Lists, Refreshes};
pub use session::{Bucket, Role, Session, Settings};
pub use words::{Frame, OkId};
pub use write::WriteVerdict;

/// A question of a client: what [`read::read`] judges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Question {
    Req { sub: SubId, filters: Vec<Filter> },
    Count { sub: SubId, filters: Vec<Filter> },
    NegOpen { sub: SubId, filter: Filter, message: String },
}

impl Question {
    /// The frame it came in, to be held and judged again.
    pub fn into_msg(self) -> ClientMsg {
        match self {
            Question::Req { sub, filters } => ClientMsg::Req { sub, filters },
            Question::Count { sub, filters } => ClientMsg::Count { sub, filters },
            Question::NegOpen { sub, filter, message } => ClientMsg::NegOpen { sub, filter, message },
        }
    }
}

/// What a question asks of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Asked {
    /// The stored events, `EOSE`, then the live ones.
    Req,
    /// `["COUNT", <sub>, {"count": n}]` of the stored events.
    Count,
    /// A sync (NIP-77) with its first message, hex.
    Sync { message: String },
}

/// A question to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub sub: SubId,
    pub asked: Asked,
    /// The filters to run: as they came, or without the closed groups
    /// (`rewritten`). A sync has one.
    pub filters: Vec<Filter>,
    pub rewritten: bool,
    /// A subscription (or a sync) of this id is open: it ends, and this
    /// one takes its place.
    pub replaces: bool,
}

/// Frames to send, and an open subscription (or sync) that ends with them,
/// without a frame of its own: a refused or emptied question that would
/// have replaced it (strfry replaced it, vguard sent it a CLOSE).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub frames: Vec<Frame>,
    pub ends: Option<SubId>,
}

impl Reply {
    pub fn send(frames: Vec<Frame>) -> Reply {
        Reply { frames, ends: None }
    }

    pub fn ending(frames: Vec<Frame>, sub: &SubId) -> Reply {
        Reply { frames, ends: Some(sub.clone()) }
    }
}

/// What a REQ, a COUNT or a NEG-OPEN comes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Run it.
    Pass(Run),
    /// It needs the sign-in and the connection has not signed in yet:
    /// hold it (with every frame after it but an AUTH) until the AUTH is
    /// answered or the wait ends, then judge it again. Once a connection.
    /// `challenge`: no challenge is out; give one first (see [`Action::Hold`]).
    Hold { question: Question, challenge: bool },
    /// Refused: send the frames.
    Refuse(Reply),
    /// Answered here, nothing to run: an empty `EOSE` or `COUNT` 0.
    Answer(Reply),
}

/// What one frame of a client comes to: all the connection task needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Run the question; end the open one of its id first when
    /// `replaces`.
    Run(Run),
    /// Take the event: ephemeral (20000–29999) and presence to the live
    /// subjects, the rest to the queue; answer by the outcome.
    Take(Event),
    /// Hold this frame and every one after it but an AUTH; judge them all
    /// again after [`Session::wait_over`]. `challenge`: no challenge is out:
    /// wait `AUTH_CHALLENGE_WAIT_MS`, send [`Session::challenge`], then
    /// wait for the AUTH (the old stack's way, spec/vguard.md "Signing in").
    Hold { challenge: bool },
    /// Send the frames; end `ends` when given.
    Reply(Reply),
    /// End the subscription (a CLOSE: no answer, an unknown one is silent).
    Close(SubId),
    /// End the sync (a NEG-CLOSE).
    CloseSync(SubId),
    /// The next message of a sync: to the sync of `sub`, or
    /// [`words::neg_unknown`] when none is open.
    SyncMsg { sub: SubId, message: String },
}

/// Lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from(DIGITS[usize::from(b >> 4)]));
        s.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    s
}
