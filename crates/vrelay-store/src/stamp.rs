// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The write time of a version of an address, so that Cassandra itself
//! keeps the one NIP-01 keeps, with no read before the write.
//!
//! Cassandra keeps, of two writes of one cell, the one of the larger write
//! time; at equal times a deletion wins, then (both live, neither expiring)
//! the larger value. So the time is `created_at` in microseconds plus a
//! rank below a million that is larger for a lower id: the newer second
//! wins, and in one second the lower id. The rank is the first 20 bits of
//! the id scaled to a million and turned over; two ids of one second with
//! the same rank (one pair in a million) tie, and the value decides: the
//! value of `latest` starts with the id with every bit turned over, so the
//! larger value is again the lower id. What is left: such a tie where one
//! version expires and the other does not (Cassandra then keeps the
//! expiring one).
//!
//! The time stays microseconds since 1970 to within a second, so a plain
//! write of the server's clock still orders sensibly against it.

use vrelay_proto::EventId;

/// Microseconds in a second: the unit of Cassandra's write times.
const MICROS: u64 = 1_000_000;
/// The bits of the id the rank is made of.
const RANK_BITS: u32 = 20;

/// The rank of an id in its second: `MICROS - 1` for the lowest id, 0 for
/// the highest, never down as the id goes up.
fn rank(id: &EventId) -> u64 {
    let b = id.as_bytes();
    let top = (u64::from(b[0]) << 12) | (u64::from(b[1]) << 4) | (u64::from(b[2]) >> 4);
    (MICROS - 1) - ((top * MICROS) >> RANK_BITS)
}

/// The write time of the version `(created_at, id)` of an address.
pub fn write_time(created_at: u64, id: &EventId) -> i64 {
    let t = created_at.saturating_mul(MICROS).saturating_add(rank(id));
    i64::try_from(t).unwrap_or(i64::MAX)
}

/// The latest write time of a second: a deletion at this time removes
/// every version of that second and before.
pub(crate) fn end_of_second(created_at: u64) -> i64 {
    let t = created_at.saturating_mul(MICROS).saturating_add(MICROS - 1);
    i64::try_from(t).unwrap_or(i64::MAX)
}

/// The value cell of `latest`: the id turned over, then the text.
pub(crate) fn latest_value(id: &EventId, json: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(id.as_bytes().len() + json.len());
    v.extend(id.as_bytes().iter().map(|b| !b));
    v.extend_from_slice(json);
    v
}

/// The text of a value of `latest`.
pub(crate) fn latest_json(v: &[u8]) -> Option<&str> {
    let n = std::mem::size_of::<EventId>();
    v.get(n..).and_then(|t| std::str::from_utf8(t).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use vrelay_proto::newer;

    fn id(seed: u64) -> EventId {
        // A cheap spread of bits (splitmix64), four times.
        let mut b = [0u8; 32];
        let mut x = seed;
        for chunk in b.chunks_mut(8) {
            x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = x;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            chunk.copy_from_slice(&(z ^ (z >> 31)).to_be_bytes());
        }
        EventId(b)
    }

    /// What Cassandra keeps of two writes of the cell: the larger time,
    /// then the larger value (neither expiring).
    fn cassandra_keeps_a(ta: i64, va: &[u8], tb: i64, vb: &[u8]) -> bool {
        ta > tb || (ta == tb && va > vb)
    }

    #[test]
    fn the_write_time_and_the_value_keep_what_nip01_keeps() {
        let mut ties = 0;
        for n in 0..200_000u64 {
            let (a, b) = (id(2 * n), id(2 * n + 1));
            for (ca, cb) in [(1_700_000_000, 1_700_000_000), (1_700_000_000, 1_700_000_001), (5, 4)] {
                let (ta, tb) = (write_time(ca, &a), write_time(cb, &b));
                if ta == tb {
                    ties += 1;
                }
                let keeps_a = cassandra_keeps_a(ta, &latest_value(&a, b"x"), tb, &latest_value(&b, b"y"));
                assert_eq!(keeps_a, newer(ca, &a, cb, &b), "{a:?}@{ca} vs {b:?}@{cb}");
            }
        }
        assert!(ties < 10, "a tie of the rank is rare: {ties}");
    }

    #[test]
    fn ids_that_share_their_first_bits_tie_and_the_value_decides() {
        let lo = EventId::from_hex(&format!("00000a{}", "0".repeat(58))).unwrap();
        let hi = EventId::from_hex(&format!("00000b{}", "0".repeat(58))).unwrap();
        assert_eq!(write_time(10, &lo), write_time(10, &hi));
        assert!(latest_value(&lo, b"z") > latest_value(&hi, b"a"), "the lower id has the larger value");
    }

    #[test]
    fn the_rank_spans_one_second_and_the_end_of_it_covers_every_id() {
        let low = EventId([0; 32]);
        let high = EventId([0xff; 32]);
        assert_eq!(write_time(7, &low), 7_999_999);
        assert_eq!(write_time(7, &high), 7_000_000);
        assert_eq!(end_of_second(7), 7_999_999);
        assert!(write_time(8, &high) > end_of_second(7));
        assert_eq!(latest_json(&latest_value(&low, b"{}")), Some("{}"));
    }
}
