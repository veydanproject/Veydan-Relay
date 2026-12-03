// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The answers strfry 1.1.3 gave to the NIP-77 cases of the differential
//! run against the stack it replaces (the recorded answers of the old
//! stack), each that concerns the message itself; and what the reference
//! implementation does with what was not recorded.

mod common;

use common::{have, hex, ranges, Range};
use vrelay_neg::{NegError, Sync};
use vrelay_proto::EventId;

const FRAME: usize = 1 << 20;
const MAX: usize = 1_000_000;

fn e(n: u8) -> [u8; 32] {
    [n; 32]
}

/// e1, e2, e3 at -300, -200, -100, as the cases write them.
fn three() -> Vec<(u64, EventId)> {
    vec![(1_000, EventId(e(0xe3))), (800, EventId(e(0xe1))), (900, EventId(e(0xe2)))]
}

fn list(ids: &[[u8; 32]]) -> Vec<Range> {
    vec![Range::Ids { inf: true, ids: ids.to_vec() }]
}

fn open(items: Vec<(u64, EventId)>, message: &str) -> Result<(Sync, String), NegError> {
    Sync::open(items, message, FRAME, MAX)
}

#[test]
fn reconcile_answers_the_whole_list_whatever_the_client_has() {
    let all = [e(0xe1), e(0xe2), e(0xe3)];
    // nip77.reconcile, step 5: have e1, e2 and one the relay has not.
    let (_, a) = open(three(), &have(&[e(0xe1), e(0xe2), e(0x99)])).unwrap();
    assert_eq!(ranges(&a), list(&all));
    // Step 7: have nothing.
    let (_, a) = open(three(), &have(&[])).unwrap();
    assert_eq!(ranges(&a), list(&all));
    // Step 8: have all three.
    let (mut sync, a) = open(three(), &have(&all)).unwrap();
    assert_eq!(ranges(&a), list(&all));
    // Step 9: a NEG-MSG of e3 alone.
    assert_eq!(ranges(&sync.message(&have(&[e(0xe3)])).unwrap()), list(&all));
}

#[test]
fn the_set_is_what_the_filter_gave() {
    // nip77.limit-and-since-in-the-filter: the store gave e2, e3; then e2.
    let (_, a) = open(vec![(900, EventId(e(0xe2))), (1_000, EventId(e(0xe3)))], &have(&[])).unwrap();
    assert_eq!(ranges(&a), list(&[e(0xe2), e(0xe3)]));
    let (_, a) = open(vec![(900, EventId(e(0xe2)))], &have(&[])).unwrap();
    assert_eq!(ranges(&a), list(&[e(0xe2)]));
    // nip77.over-max-subs: nothing stored, `[inf:ids[]]`.
    let (sync, a) = open(Vec::new(), &have(&[])).unwrap();
    assert_eq!(ranges(&a), list(&[]));
    assert_eq!(sync.items(), 0);
}

#[test]
fn malformed_messages() {
    // nip77.malformed, step 3: `zz`, NOTICE "ERROR: negentropy error:
    // unexpected character in from_hex: 122".
    assert_eq!(open(three(), "zz").unwrap_err(), NegError::BadHex("unexpected character in from_hex: 122".into()));
    // Step 4: version 0x60, `NEG-MSG "v"` with our version alone.
    assert_eq!(open(three(), "60").unwrap().1, "61");
    // Step 5: an empty message, PROTOCOL-ERROR.
    assert!(matches!(open(three(), ""), Err(NegError::Protocol(_))));
    // Step 6: a list of five ids with none after it, PROTOCOL-ERROR.
    assert!(matches!(open(three(), "6100000205"), Err(NegError::Protocol(_))));
}

#[test]
fn a_big_list_of_the_client_gets_the_relays_list() {
    // nip77.big-frames, step 3: 3500 ids of zeros, the answer is [e1].
    let m = format!("610000029b2c{}", "00".repeat(32 * 3500));
    let (_, a) = open(vec![(800, EventId(e(0xe1)))], &m).unwrap();
    assert_eq!(ranges(&a), list(&[e(0xe1)]));
}

#[test]
fn too_many_items_after_the_hex() {
    let four: Vec<_> = (0..4u8).map(|i| (u64::from(i), EventId(e(i)))).collect();
    assert_eq!(Sync::open(four.clone(), &have(&[]), FRAME, 3).unwrap_err(), NegError::TooMany { limit: 3 });
    assert!(Sync::open(four.clone(), &have(&[]), FRAME, 4).is_ok());
    // strfry read the hex in its ingester, before the query counted.
    assert!(matches!(Sync::open(four, "zz", FRAME, 3), Err(NegError::BadHex(_))));
}

#[test]
fn bad_hex_in_a_neg_msg_leaves_the_sync_open() {
    let (mut sync, _) = open(three(), &have(&[])).unwrap();
    assert_eq!(sync.message("61g0").unwrap_err(), NegError::BadHex("unexpected character in from_hex: 103".into()));
    assert_eq!(ranges(&sync.message(&have(&[])).unwrap()).len(), 1);
}

#[test]
fn hex_as_hoytech_reads_it() {
    // `0x` before, capitals, the first bad byte in order, a byte of UTF-8.
    assert_eq!(open(three(), "0x60").unwrap().1, "61");
    assert_eq!(open(three(), "6A").unwrap().1, "61");
    assert_eq!(open(three(), "6x").unwrap_err(), NegError::BadHex("unexpected character in from_hex: 120".into()));
    assert_eq!(open(three(), "é0").unwrap_err(), NegError::BadHex("unexpected character in from_hex: 195".into()));
    // An odd length gets a 0 in front: `061` is 00 61, version 0x00.
    assert!(matches!(open(three(), "061"), Err(NegError::Protocol(_))));
    // `0x` alone is the empty message.
    assert!(matches!(open(three(), "0x"), Err(NegError::Protocol(_))));
}

#[test]
fn what_the_reference_refuses() {
    for m in [
        "50",                   // a version outside 0x60..0x6f
        "70",                   // the same
        "6100",                 // a bound cut short: premature end of varint
        "610080",               // a varint cut short
        "61000003",             // mode 3
        "61000001",             // a fingerprint missing
        "61002100",             // a prefix of 33 bytes
        "61000002ffffffffffffffffff7f", // 2^63 and more ids, none there
    ] {
        assert!(matches!(open(three(), m), Err(NegError::Protocol(_))), "{m}");
    }
    // Every other version of the family is answered with ours alone.
    assert_eq!(open(three(), "6f00000200").unwrap().1, "61");
    // The version alone is an empty answer.
    assert_eq!(open(three(), "61").unwrap().1, "61");
}

#[test]
fn a_sync_moves_between_threads() {
    fn send<T: Send>(_: &T) {}
    let (sync, _) = open(three(), &have(&[])).unwrap();
    send(&sync);
    assert_eq!(sync.heap_bytes(), 3 * vrelay_neg::ITEM_BYTES);
    assert_eq!(vrelay_neg::ITEM_BYTES, 40);
    let _ = hex(&[]);
}
