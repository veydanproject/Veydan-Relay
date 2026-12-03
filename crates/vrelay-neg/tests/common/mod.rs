// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What the tests share: random sets, hex, and a reader of answers.

#![allow(dead_code)]

use vrelay_proto::EventId;

/// splitmix64: the same sets on every run.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn id(&mut self) -> [u8; 32] {
        let mut id = [0u8; 32];
        for c in id.chunks_mut(8) {
            c.copy_from_slice(&self.next().to_le_bytes());
        }
        id
    }

    /// `n` items over a span of about n/4 seconds: many share a second.
    pub fn items(&mut self, n: usize) -> Vec<(u64, [u8; 32])> {
        let span = (n as u64 / 4).max(1);
        (0..n).map(|_| (1_700_000_000 + self.next() % span, self.id())).collect()
    }
}

pub fn ids(items: &[(u64, [u8; 32])]) -> Vec<(u64, EventId)> {
    items.iter().map(|&(t, id)| (t, EventId(id))).collect()
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn unhex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "odd hex");
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect()
}

pub fn varint(out: &mut Vec<u8>, mut n: u64) {
    let mut b = vec![(n & 0x7f) as u8];
    n >>= 7;
    while n > 0 {
        b.push(0x80 | (n & 0x7f) as u8);
        n >>= 7;
    }
    b.reverse();
    out.extend_from_slice(&b);
}

fn read_varint(b: &[u8], pos: &mut usize) -> u64 {
    let mut n = 0u64;
    loop {
        let x = b[*pos];
        *pos += 1;
        n = (n << 7) | u64::from(x & 0x7f);
        if x & 0x80 == 0 {
            return n;
        }
    }
}

/// The message of the differential run (its NIP-77 client): one range to
/// infinity with the ids we have as a list.
pub fn have(ids: &[[u8; 32]]) -> String {
    let mut m = vec![0x61];
    varint(&mut m, 0);
    varint(&mut m, 0);
    varint(&mut m, 2);
    varint(&mut m, ids.len() as u64);
    for id in ids {
        m.extend_from_slice(id);
    }
    hex(&m)
}

/// One range of an answer.
#[derive(Debug, PartialEq, Eq)]
pub enum Range {
    Skip { inf: bool },
    Fingerprint { inf: bool },
    Ids { inf: bool, ids: Vec<[u8; 32]> },
}

/// The ranges of an answer in hex.
pub fn ranges(answer: &str) -> Vec<Range> {
    let m = unhex(answer);
    assert_eq!(m[0], 0x61);
    let mut pos = 1;
    let mut out = Vec::new();
    while pos < m.len() {
        let inf = read_varint(&m, &mut pos) == 0;
        pos += read_varint(&m, &mut pos) as usize;
        out.push(match read_varint(&m, &mut pos) {
            0 => Range::Skip { inf },
            1 => {
                pos += 16;
                Range::Fingerprint { inf }
            }
            2 => {
                let n = read_varint(&m, &mut pos) as usize;
                let ids = (0..n).map(|i| m[pos + 32 * i..pos + 32 * (i + 1)].try_into().unwrap()).collect();
                pos += 32 * n;
                Range::Ids { inf, ids }
            }
            x => panic!("mode {x}"),
        });
    }
    assert_eq!(pos, m.len());
    out
}
