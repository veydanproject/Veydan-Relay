// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Lowercase hex, the only hex of the protocol: an id, a key or a signature
//! in capitals is not taken (the old stack compared them as text).

use std::fmt;

const DIGITS: &[u8; 16] = b"0123456789abcdef";

/// The value of one lowercase hex digit, or 0xff.
const fn nibble_table() -> [u8; 256] {
    let mut t = [0xffu8; 256];
    let mut i = 0;
    while i < 10 {
        t[b'0' as usize + i] = i as u8;
        i += 1;
    }
    let mut i = 0;
    while i < 6 {
        t[b'a' as usize + i] = 10 + i as u8;
        i += 1;
    }
    t
}
static NIBBLE: [u8; 256] = nibble_table();

/// `text` as N bytes, when it is exactly 2N lowercase hex digits.
pub(crate) fn decode<const N: usize>(text: &[u8]) -> Option<[u8; N]> {
    if text.len() != 2 * N {
        return None;
    }
    let mut out = [0u8; N];
    let mut bad = 0u8;
    for (o, pair) in out.iter_mut().zip(text.as_chunks::<2>().0) {
        let hi = NIBBLE[pair[0] as usize];
        let lo = NIBBLE[pair[1] as usize];
        bad |= hi | lo;
        *o = (hi << 4) | (lo & 0x0f);
    }
    // A bad digit is 0xff, the only value with the high bit set.
    (bad & 0x80 == 0).then_some(out)
}

/// Whether `text` is exactly `len` lowercase hex digits.
pub(crate) fn is_lower_hex(text: &[u8], len: usize) -> bool {
    text.len() == len && text.iter().all(|b| NIBBLE[*b as usize] != 0xff)
}

/// Writes `bytes` as lowercase hex into `out` (twice as long).
pub(crate) fn encode_into(bytes: &[u8], out: &mut [u8]) {
    for (b, pair) in bytes.iter().zip(out.as_chunks_mut::<2>().0) {
        pair[0] = DIGITS[(b >> 4) as usize];
        pair[1] = DIGITS[(b & 0x0f) as usize];
    }
}

/// The hex of a fixed number of bytes, on the stack: `N` is the number of
/// digits (64 for an id or a key, 128 for a signature).
#[derive(Clone, Copy)]
pub struct Hex<const N: usize>([u8; N]);

impl<const N: usize> Hex<N> {
    pub(crate) fn of(bytes: &[u8]) -> Self {
        let mut out = [0u8; N];
        encode_into(bytes, &mut out);
        Hex(out)
    }

    /// The digits.
    pub fn as_str(&self) -> &str {
        // The digits are ASCII by construction.
        std::str::from_utf8(&self.0).unwrap_or_default()
    }
}

impl<const N: usize> std::ops::Deref for Hex<N> {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl<const N: usize> fmt::Display for Hex<N> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<const N: usize> fmt::Debug for Hex<N> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_lowercase_hex_of_the_right_length() {
        assert_eq!(decode::<2>(b"0aff"), Some([0x0a, 0xff]));
        assert_eq!(decode::<2>(b"0AFF"), None, "capitals");
        assert_eq!(decode::<2>(b"0af"), None);
        assert_eq!(decode::<2>(b"0afff0"), None);
        assert_eq!(decode::<2>(b"0ag0"), None);
        assert_eq!(decode::<1>(b"\xff\x00"), None);
        assert!(is_lower_hex(b"09af", 4) && !is_lower_hex(b"09aF", 4) && !is_lower_hex(b"09a", 4));
        assert_eq!(Hex::<4>::of(&[0x0a, 0xff]).as_str(), "0aff");
    }
}
