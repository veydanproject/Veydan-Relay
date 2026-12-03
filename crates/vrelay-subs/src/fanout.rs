// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The fan-out: a live event to every subscription that takes it.
//!
//! The frame `["EVENT",<sub>,<event>]` differs between two recipients only
//! by the subscription id. So a [`Frame`] is made once per distinct id
//! text: a head of a few bytes, the event's own text shared (no copy), and
//! a tail; each recipient gets a clone of it (a count up). The frame in one
//! piece, for a socket that wants one buffer, is made at most once per
//! frame, by the first recipient that asks, in its own task.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use vrelay_proto::{Event, RelayMsg, SubId};

use crate::index::{ConnId, Index};

const VERB: &[u8] = b"[\"EVENT\",";
const TAIL: &[u8] = b"]";

struct Inner {
    /// `["EVENT","<sub>",`
    head: Box<[u8]>,
    /// The event's JSON text, shared with the event.
    event: Bytes,
    whole: OnceLock<Bytes>,
}

/// The frame of a live event to one subscription id. Cheap to clone.
#[derive(Clone)]
pub struct Frame(Arc<Inner>);

impl Frame {
    /// The frame of `event` to subscription `sub`: the bytes
    /// [`RelayMsg::Event`] writes, kept in three parts.
    pub fn new(sub: &str, event: &Event) -> Frame {
        Frame::with(&mut Vec::new(), sub, event)
    }

    /// [`Frame::new`] with a buffer of the caller's for the escaping.
    fn with(scratch: &mut Vec<u8>, sub: &str, event: &Event) -> Frame {
        // The id as a JSON string, escaped as the protocol crate escapes:
        // `["EOSE",<sub>]` holds it between the verb and the bracket.
        scratch.clear();
        RelayMsg::Eose(sub).write(scratch);
        let quoted = &scratch[b"[\"EOSE\",".len()..scratch.len() - TAIL.len()];
        let mut head = Vec::with_capacity(VERB.len() + quoted.len() + 1);
        head.extend_from_slice(VERB);
        head.extend_from_slice(quoted);
        head.push(b',');
        Frame(Arc::new(Inner { head: head.into(), event: event.json_bytes().clone(), whole: OnceLock::new() }))
    }

    /// The three parts, for a vectored write: head, event, tail.
    pub fn parts(&self) -> [&[u8]; 3] {
        [&self.0.head, &self.0.event, TAIL]
    }

    /// Bytes of the whole frame.
    pub fn len(&self) -> usize {
        self.0.head.len() + self.0.event.len() + TAIL.len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    /// The frame in one piece: made by the first caller (a copy of the
    /// event's text), shared by every other recipient of this frame.
    pub fn bytes(&self) -> Bytes {
        self.0
            .whole
            .get_or_init(|| {
                let mut out = Vec::with_capacity(self.len());
                for p in self.parts() {
                    out.extend_from_slice(p);
                }
                Bytes::from(out)
            })
            .clone()
    }

    /// Appends the frame to `out`.
    pub fn write(&self, out: &mut Vec<u8>) {
        out.reserve(self.len());
        for p in self.parts() {
            out.extend_from_slice(p);
        }
    }
}

impl std::fmt::Debug for Frame {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("Frame").field("head", &String::from_utf8_lossy(&self.0.head)).field("len", &self.len()).finish()
    }
}

/// What a fan-out did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FanOut {
    /// Subscriptions handed the event.
    pub recipients: usize,
    /// Frames made: the distinct subscription ids among them.
    pub frames: usize,
}

/// Hands `event` to every subscription of `index` that takes it: `sink`
/// gets the connection and the frame, once per subscription. `sink` runs
/// under the index's read locks, as [`Index::matches`] says: a `try_send`
/// to the connection's queue, never a wait.
pub fn fan_out(index: &Index, event: &Event, mut sink: impl FnMut(ConnId, Frame)) -> FanOut {
    fan_out_subs(index, event, |conn, _, frame| sink(conn, frame))
}

/// [`fan_out`] that tells the sink the subscription id too: for a caller
/// that holds some subscriptions back (their stored answer is still being
/// sent).
pub fn fan_out_subs(index: &Index, event: &Event, mut sink: impl FnMut(ConnId, &SubId, Frame)) -> FanOut {
    let mut frames: HashMap<SubId, Frame> = HashMap::new();
    let mut scratch = Vec::new();
    let recipients = index.matches(event, |conn, sub| {
        let frame = match frames.get(sub) {
            Some(f) => f.clone(),
            None => {
                let f = Frame::with(&mut scratch, sub, event);
                frames.insert(sub.clone(), f.clone());
                f
            }
        };
        sink(conn, sub, frame);
    });
    FanOut { recipients, frames: frames.len() }
}
