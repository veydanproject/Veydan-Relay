// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The hex of a negentropy message, read as strfry read it and written
//! lowercase.

use crate::NegError;

const DIGITS: &[u8; 16] = b"0123456789abcdef";

/// strfry's `from_hex` (hoytech-cpp hex.h, odd sizes allowed): a `0x`
/// before is dropped, an odd length gets a `0` in front, capitals are
/// taken; the first byte that is no digit is told by its number, as
/// vrelay-policy's `hex_fault` tells it.
pub(crate) fn decode(text: &str) -> Result<Vec<u8>, NegError> {
    let t = text.as_bytes();
    let t = t.strip_prefix(b"0x").unwrap_or(t);
    let mut out = Vec::with_capacity(t.len().div_ceil(2));
    let pairs = match t.len() % 2 {
        0 => t,
        _ => {
            out.push(nibble(t[0])?);
            &t[1..]
        }
    };
    for pair in pairs.as_chunks::<2>().0 {
        let hi = nibble(pair[0])?;
        out.push((hi << 4) | nibble(pair[1])?);
    }
    Ok(out)
}

fn nibble(c: u8) -> Result<u8, NegError> {
    match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        b'A'..=b'F' => Ok(c - b'A' + 10),
        _ => Err(NegError::BadHex(format!("unexpected character in from_hex: {c}"))),
    }
}

/// Lowercase hex of `bytes`.
pub(crate) fn encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[usize::from(b >> 4)] as char);
        out.push(DIGITS[usize::from(b & 0x0f)] as char);
    }
    out
}
