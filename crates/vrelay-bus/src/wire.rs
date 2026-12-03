// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What travels on the bus beside the events: the answers of a writer, and
//! the headers of a message of the queue.
//!
//! A message of answers holds one or more, one a line:
//! `<id, 64 hex><one letter>[<text>]`, `s` stored, `d` duplicate, `o` older,
//! `r` refused with the text of the `OK false` (a line break in it is sent
//! as a space). A message of one answer is the form of the versions before.

use vrelay_proto::{EventId, ID_HEX_LEN};

use crate::{Ack, Outcome};

/// The relay that took the event: its answer goes to it.
pub(crate) const FROM_HEADER: &str = "Vrelay-From";

/// A gone notice of the outbox of a region: the unix second its id is
/// deleted until; none: for ever.
pub(crate) const UNTIL_HEADER: &str = "Vrelay-Gone-Until";

/// One answer more at the end of `out`.
pub(crate) fn push_ack(out: &mut Vec<u8>, ack: &Ack) {
    if !out.is_empty() {
        out.push(b'\n');
    }
    out.extend_from_slice(ack.id.hex().as_bytes());
    match &ack.outcome {
        Outcome::Stored => out.push(b's'),
        Outcome::Duplicate => out.push(b'd'),
        Outcome::Older => out.push(b'o'),
        Outcome::Refused(text) => {
            out.push(b'r');
            out.extend(text.bytes().map(|b| if b == b'\n' { b' ' } else { b }));
        }
    }
}

#[cfg(test)]
pub(crate) fn encode_ack(ack: &Ack) -> bytes::Bytes {
    let mut out = Vec::with_capacity(ID_HEX_LEN + 1);
    push_ack(&mut out, ack);
    bytes::Bytes::from(out)
}

fn decode_one(text: &str) -> Option<Ack> {
    let id = EventId::from_hex(text.get(..ID_HEX_LEN)?)?;
    let rest = text.get(ID_HEX_LEN..)?;
    let outcome = match rest.as_bytes().first()? {
        b's' => Outcome::Stored,
        b'd' => Outcome::Duplicate,
        b'o' => Outcome::Older,
        b'r' => Outcome::Refused(rest[1..].to_string()),
        _ => return None,
    };
    Some(Ack { id, outcome })
}

/// The answers of a message, in their order; `None` when any does not read.
pub(crate) fn decode_acks(bytes: &[u8]) -> Option<Vec<Ack>> {
    let text = std::str::from_utf8(bytes).ok()?;
    text.split('\n').map(decode_one).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_go_and_come_back() {
        let id = EventId([7; 32]);
        let all = [Outcome::Stored, Outcome::Duplicate, Outcome::Older, Outcome::Refused("invalid: event expired".into())];
        for outcome in all.clone() {
            let ack = Ack { id, outcome };
            assert_eq!(decode_acks(&encode_ack(&ack)), Some(vec![ack]));
        }
        assert_eq!(decode_acks(b"zz"), None);
        assert_eq!(decode_acks(format!("{}x", "07".repeat(32)).as_bytes()), None);
        assert_eq!(decode_acks(b""), None);
    }

    #[test]
    fn several_answers_in_one_message() {
        let acks: Vec<Ack> = [Outcome::Refused("a\nb".into()), Outcome::Stored, Outcome::Refused(String::new()), Outcome::Older]
            .into_iter()
            .enumerate()
            .map(|(i, outcome)| Ack { id: EventId([i as u8; 32]), outcome })
            .collect();
        let mut out = Vec::new();
        for a in &acks {
            push_ack(&mut out, a);
        }
        let mut want = acks.clone();
        want[0].outcome = Outcome::Refused("a b".into());
        assert_eq!(decode_acks(&out), Some(want), "a line break of a text is a space");
        // The form of one answer, as the versions before sent it.
        assert_eq!(&encode_ack(&acks[1])[..], format!("{}s", "01".repeat(32)).as_bytes());
    }
}
