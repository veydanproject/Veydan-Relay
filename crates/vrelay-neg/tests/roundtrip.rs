// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Whole syncs against the client side of the same `negentropy` crate, as
//! nostr-sdk 0.45.6 drives it (relay/api/sync.rs: the storage vector, a
//! frame limit of 60 000 bytes, `initiate`, `reconcile_with_ids` until it
//! has nothing more to say). Run with `--nocapture` for the table.

mod common;

use std::collections::HashSet;

use common::{hex, ids, unhex, Rng};
use negentropy::{Id, Negentropy, NegentropyStorageVector};
use vrelay_neg::Sync;

/// nostr-sdk's NEGENTROPY_FRAME_SIZE_LIMIT.
const CLIENT_FRAME: u64 = 60_000;
/// strfry's answer: 500 000 bytes, 1 000 000 of hex.
const STRFRY_FRAME: usize = 1_000_000;
/// The default max_frame_bytes less frame_overhead_bytes.
const DEFAULT_FRAME: usize = 262_144 - 1_024;

struct Outcome {
    rounds: usize,
    up: usize,
    down: usize,
    largest: usize,
    have: Vec<Id>,
    need: Vec<Id>,
}

fn sync(relay: &[(u64, [u8; 32])], client: &[(u64, [u8; 32])], frame: usize) -> Outcome {
    sync_with(relay, client, frame, CLIENT_FRAME)
}

fn sync_with(relay: &[(u64, [u8; 32])], client: &[(u64, [u8; 32])], frame: usize, client_frame: u64) -> Outcome {
    let mut storage = NegentropyStorageVector::with_capacity(client.len());
    for &(t, id) in client {
        storage.insert(t, Id::from_byte_array(id)).unwrap();
    }
    storage.seal().unwrap();
    let mut ne = Negentropy::borrowed(&storage, client_frame).unwrap();
    let first = hex(&ne.initiate().unwrap());
    let mut up = first.len();
    let (mut relay_side, mut answer) = Sync::open(ids(relay), &first, frame, usize::MAX).unwrap();
    let (mut have, mut need) = (Vec::new(), Vec::new());
    let (mut rounds, mut down, mut largest) = (0, 0, 0);
    loop {
        rounds += 1;
        down += answer.len();
        largest = largest.max(answer.len());
        if frame != 0 {
            assert!(answer.len() <= frame.max(8192), "answer of {} over {frame}", answer.len());
        }
        match ne.reconcile_with_ids(&unhex(&answer), &mut have, &mut need).unwrap() {
            None => break,
            Some(m) => {
                let m = hex(&m);
                up += m.len();
                answer = relay_side.message(&m).unwrap();
            }
        }
    }
    Outcome { rounds, up, down, largest, have, need }
}

fn set(items: &[(u64, [u8; 32])]) -> HashSet<[u8; 32]> {
    items.iter().map(|x| x.1).collect()
}

/// Checks what the client learned (the relay learns nothing in NIP-77) and
/// gives the ids it was told more than once.
///
/// When the client's own answer passes its frame (60 000 bytes), the crate
/// folds the lists it has just settled into the one fingerprint it ends
/// with, the relay splits that range again, and some ids come a second
/// time: a fact of the protocol's client, which nostr-sdk meets by keeping
/// the ids it has seen (`output.local`, `output.remote`, sync.rs:126-139).
/// The sets are what must be exact.
fn exact(o: &Outcome, relay: &[(u64, [u8; 32])], client: &[(u64, [u8; 32])]) -> usize {
    let (r, c) = (set(relay), set(client));
    let have: HashSet<_> = o.have.iter().map(|i| i.to_bytes()).collect();
    let need: HashSet<_> = o.need.iter().map(|i| i.to_bytes()).collect();
    assert_eq!(have, &c - &r, "have");
    assert_eq!(need, &r - &c, "need");
    o.have.len() - have.len() + o.need.len() - need.len()
}

/// The client's set of each shape, from the relay's.
fn client_of(shape: &str, relay: &[(u64, [u8; 32])], rng: &mut Rng) -> Vec<(u64, [u8; 32])> {
    let n = relay.len();
    match shape {
        "none" => Vec::new(),
        "some" => relay.iter().filter(|_| rng.next().is_multiple_of(2)).copied().collect(),
        "all" => relay.to_vec(),
        "more" => {
            let mut c = relay.to_vec();
            c.extend(rng.items(n / 2 + 1));
            c
        }
        "mixed" => {
            let mut c: Vec<_> = relay.iter().filter(|_| !rng.next().is_multiple_of(10)).copied().collect();
            c.extend(rng.items(n / 10 + 1));
            c
        }
        _ => unreachable!(),
    }
}

/// Every size and shape at a relay frame of `frame` and a client frame of
/// `client_frame`; the ids told twice, summed.
fn table(frame: usize, client_frame: u64) -> usize {
    println!("relay frame {frame} of hex; client frame {client_frame} bytes");
    println!(
        "{:>7} {:>6} {:>7} {:>6} {:>6} {:>5} {:>7} {:>12} {:>12} {:>10}",
        "relay", "client", "items", "have", "need", "twice", "rounds", "up hex", "down hex", "largest"
    );
    let mut rng = Rng(77);
    let mut twice = 0;
    for n in [0, 1, 500, 5_000, 100_000] {
        let relay = rng.items(n);
        for shape in ["none", "some", "all", "more", "mixed"] {
            let client = client_of(shape, &relay, &mut rng);
            let o = sync_with(&relay, &client, frame, client_frame);
            let dup = exact(&o, &relay, &client);
            twice += dup;
            println!(
                "{:>7} {:>6} {:>7} {:>6} {:>6} {:>5} {:>7} {:>12} {:>12} {:>10}",
                n,
                shape,
                client.len(),
                o.have.len(),
                o.need.len(),
                dup,
                o.rounds,
                o.up,
                o.down,
                o.largest
            );
        }
    }
    twice
}

#[test]
fn every_shape_and_size_at_strfrys_frame() {
    table(STRFRY_FRAME, CLIENT_FRAME);
}

#[test]
fn every_shape_and_size_at_the_default_frame() {
    table(DEFAULT_FRAME, CLIENT_FRAME);
}

/// With no frame on the client's side no id comes twice: the relay's cut
/// of its own answers repeats nothing.
#[test]
fn the_relay_tells_no_id_twice() {
    assert_eq!(table(DEFAULT_FRAME, 0), 0);
}


#[test]
fn a_small_frame_takes_several_rounds_and_is_kept() {
    let mut rng = Rng(5);
    let relay = rng.items(20_000);
    for (shape, frame) in [("none", 8_192), ("some", 8_192), ("none", 16_384), ("mixed", 20_000)] {
        let client = client_of(shape, &relay, &mut rng);
        let o = sync(&relay, &client, frame);
        exact(&o, &relay, &client);
        assert!(o.rounds > 5, "{shape} at {frame}: {} rounds", o.rounds);
        assert!(o.largest <= frame);
        println!("{shape} at {frame}: {} rounds, largest {}", o.rounds, o.largest);
    }
}

#[test]
fn below_the_crates_floor_and_without_a_limit() {
    let mut rng = Rng(9);
    let relay = rng.items(5_000);
    // Below 8192 of hex the crate's floor holds.
    let o = sync(&relay, &[], 1_000);
    exact(&o, &relay, &[]);
    assert!(o.largest <= 8_192 && o.rounds > 1);
    // 0: no limit, the whole list in the first answer.
    let o = sync(&relay, &[], 0);
    exact(&o, &relay, &[]);
    assert_eq!(o.largest, o.down);
}

#[test]
fn duplicates_and_shared_seconds() {
    let mut rng = Rng(3);
    let mut relay = rng.items(3_000);
    for x in relay.iter_mut() {
        x.0 = 1_700_000_000; // one second for all
    }
    let twice: Vec<_> = relay.iter().chain(relay.iter()).copied().collect();
    let client: Vec<_> = relay.iter().step_by(3).copied().collect();
    let o = sync(&twice, &client, DEFAULT_FRAME);
    exact(&o, &relay, &client);
}
