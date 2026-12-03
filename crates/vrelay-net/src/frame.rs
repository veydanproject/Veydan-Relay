// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The frames of RFC 6455, the server's side: the head of a client's frame,
//! its unmasking, the head of a frame of ours, the accept key.
//!
//! No extension is ever agreed (no permessage-deflate: no client asks for
//! it), so the three reserved bits must be clear. A frame of ours is never
//! fragmented and never masked.

use base64::Engine as _;

/// A continuation of a fragmented message.
pub(crate) const OP_CONT: u8 = 0x0;
pub(crate) const OP_TEXT: u8 = 0x1;
pub(crate) const OP_BINARY: u8 = 0x2;
pub(crate) const OP_CLOSE: u8 = 0x8;
pub(crate) const OP_PING: u8 = 0x9;
pub(crate) const OP_PONG: u8 = 0xA;

/// The longest payload of a control frame (RFC 6455, 5.5).
pub(crate) const CONTROL_PAYLOAD: usize = 125;

/// What RFC 6455 appends to the key of the handshake (1.3).
const GUID: &[u8] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// `Sec-WebSocket-Accept` for a `Sec-WebSocket-Key`.
pub(crate) fn accept_key(key: &str) -> String {
    let mut ctx = ring::digest::Context::new(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY);
    ctx.update(key.trim().as_bytes());
    ctx.update(GUID);
    base64::engine::general_purpose::STANDARD.encode(ctx.finish())
}

/// Whether a `Sec-WebSocket-Key` is 16 bytes in base64, as RFC 6455 wants.
pub(crate) fn key_is_good(key: &str) -> bool {
    let nonce = base64::engine::general_purpose::STANDARD.decode(key.trim());
    matches!(nonce, Ok(n) if n.len() == 16)
}

/// The head of a client's frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub fin: bool,
    pub op: u8,
    /// The bytes of the payload.
    pub len: u64,
    pub mask: [u8; 4],
    /// The bytes of the head itself.
    pub size: usize,
}

/// Why a frame breaks the protocol (closed with 1002).
pub(crate) type Bad = &'static str;

/// The head at the start of `buf`: `None` until it is all there.
pub(crate) fn head(buf: &[u8]) -> Result<Option<Head>, Bad> {
    let (Some(&b0), Some(&b1)) = (buf.first(), buf.get(1)) else {
        return Ok(None);
    };
    if b0 & 0x70 != 0 {
        return Err("reserved bits set");
    }
    let fin = b0 & 0x80 != 0;
    let op = b0 & 0x0F;
    if !matches!(op, OP_CONT | OP_TEXT | OP_BINARY | OP_CLOSE | OP_PING | OP_PONG) {
        return Err("unknown opcode");
    }
    if b1 & 0x80 == 0 {
        return Err("a client's frame must be masked");
    }
    if op >= OP_CLOSE && (!fin || usize::from(b1 & 0x7F) > CONTROL_PAYLOAD) {
        return Err("a control frame is fragmented or too long");
    }
    let (len, at) = match b1 & 0x7F {
        126 => match buf.get(2..4) {
            Some(b) => (u64::from(u16::from_be_bytes([b[0], b[1]])), 4),
            None => return Ok(None),
        },
        127 => match buf.get(2..10) {
            Some(b) => {
                let n = u64::from_be_bytes(b.try_into().map_err(|_| "length")?);
                if n >> 63 != 0 {
                    return Err("the length's top bit is set");
                }
                (n, 10)
            }
            None => return Ok(None),
        },
        n => (u64::from(n), 2),
    };
    let Some(m) = buf.get(at..at + 4) else {
        return Ok(None);
    };
    Ok(Some(Head { fin, op, len, mask: [m[0], m[1], m[2], m[3]], size: at + 4 }))
}

/// Unmasks `data` in place: eight bytes at a time.
pub(crate) fn unmask(data: &mut [u8], mask: [u8; 4]) {
    let wide = u64::from_ne_bytes([mask[0], mask[1], mask[2], mask[3], mask[0], mask[1], mask[2], mask[3]]);
    let (words, rest) = data.as_chunks_mut::<8>();
    for w in words {
        *w = (u64::from_ne_bytes(*w) ^ wide).to_ne_bytes();
    }
    // The rest starts at a multiple of eight, so of four.
    for (i, b) in rest.iter_mut().enumerate() {
        *b ^= mask[i & 3];
    }
}

/// Appends the head of a whole, unmasked frame of ours.
pub(crate) fn put_head(out: &mut Vec<u8>, op: u8, len: usize) {
    out.push(0x80 | op);
    if len < 126 {
        out.push(len as u8);
    } else if let Ok(n) = u16::try_from(len) {
        out.push(126);
        out.extend_from_slice(&n.to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
}

/// Appends a whole frame of ours.
pub(crate) fn put_frame(out: &mut Vec<u8>, op: u8, payload: &[u8]) {
    put_head(out, op, payload.len());
    out.extend_from_slice(payload);
}

/// The payload of a close frame: the code, and the reason cut to fit a
/// control frame on a character's border.
pub(crate) fn close_payload(code: u16, reason: &str) -> Vec<u8> {
    let room = CONTROL_PAYLOAD - 2;
    let mut end = reason.len().min(room);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    let mut p = Vec::with_capacity(end + 2);
    p.extend_from_slice(&code.to_be_bytes());
    p.extend_from_slice(&reason.as_bytes()[..end]);
    p
}

/// The code of a client's close payload; `None` without one.
pub(crate) fn close_code(payload: &[u8]) -> Option<u16> {
    match payload {
        [a, b, ..] => Some(u16::from_be_bytes([*a, *b])),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_accept_key_of_the_rfc() {
        assert_eq!(accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
        assert!(key_is_good("dGhlIHNhbXBsZSBub25jZQ=="));
        assert!(!key_is_good("c2hvcnQ="));
    }

    #[test]
    fn unmasking_is_its_own_inverse_at_every_length() {
        let mask = [0x37, 0xfa, 0x21, 0x3d];
        for n in 0..40 {
            let plain: Vec<u8> = (0..n).map(|i| i as u8).collect();
            let mut d = plain.clone();
            unmask(&mut d, mask);
            for (i, b) in d.iter().enumerate() {
                assert_eq!(*b, plain[i] ^ mask[i % 4]);
            }
            unmask(&mut d, mask);
            assert_eq!(d, plain);
        }
    }

    #[test]
    fn heads_of_every_length_form() {
        for len in [0usize, 125, 126, 65_535, 65_536, 1 << 20] {
            let mut out = Vec::new();
            put_head(&mut out, OP_TEXT, len);
            // As a client would send it: masked.
            out[1] |= 0x80;
            out.extend_from_slice(&[1, 2, 3, 4]);
            let h = head(&out).unwrap().unwrap();
            assert_eq!((h.fin, h.op, h.len as usize, h.mask, h.size), (true, OP_TEXT, len, [1, 2, 3, 4], out.len()));
            assert_eq!(head(&out[..out.len() - 1]).unwrap(), None, "a head cut short waits");
        }
    }

    #[test]
    fn what_breaks_the_protocol() {
        assert!(head(&[0x81, 0x05]).is_err(), "unmasked");
        assert!(head(&[0xC1, 0x85]).is_err(), "a reserved bit");
        assert!(head(&[0x83, 0x85]).is_err(), "opcode 3");
        assert!(head(&[0x09, 0x80]).is_err(), "a fragmented ping");
        assert!(head(&[0x89, 0xFE]).is_err(), "a ping of 126");
        assert_eq!(head(&[0x81]).unwrap(), None);
    }

    #[test]
    fn a_close_reason_is_cut_on_a_character() {
        let long = "й".repeat(100);
        let p = close_payload(1009, &long);
        assert!(p.len() <= CONTROL_PAYLOAD);
        assert!(std::str::from_utf8(&p[2..]).is_ok());
        assert_eq!(close_code(&p), Some(1009));
        assert_eq!(close_code(&[]), None);
    }
}
