// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Timings and memory, ignored by default:
//! `cargo test --release -p vrelay-neg --test bench -- --ignored --nocapture --test-threads 1`.
//!
//! `open` alone (the sort and the seal, message `61`), `open` with the
//! first message of a client that has 99 % of the set, one `message` round
//! after it; the bytes held, and the most held at once, per item.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use common::{hex, ids, unhex, Rng};
use negentropy::{Id, Negentropy, NegentropyStorageVector};
use vrelay_neg::Sync;

struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let n = NOW.fetch_add(l.size(), Ordering::Relaxed) + l.size();
        PEAK.fetch_max(n, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        NOW.fetch_sub(l.size(), Ordering::Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        if new > l.size() {
            let n = NOW.fetch_add(new - l.size(), Ordering::Relaxed) + new - l.size();
            PEAK.fetch_max(n, Ordering::Relaxed);
        } else {
            NOW.fetch_sub(l.size() - new, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

const FRAME: usize = 1_000_000;

fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1e3
}

#[test]
#[ignore]
fn open_and_one_round() {
    println!(
        "{:>9} {:>10} {:>9} {:>9} {:>12} {:>11} {:>11} {:>8}",
        "items", "open ms", "B/item", "peak B/i", "open+1st ms", "1st hex", "round ms", "rnd hex"
    );
    for n in [500, 5_000, 100_000, 1_000_000] {
        let mut rng = Rng(n as u64);
        let relay = rng.items(n);

        // The sort and the seal alone.
        let input = ids(&relay);
        let before = NOW.load(Ordering::Relaxed);
        PEAK.store(before, Ordering::Relaxed);
        let t = Instant::now();
        let (sync, a) = Sync::open(input, "61", FRAME, usize::MAX).unwrap();
        let open_ms = ms(t);
        // From before the input was made: open is given it and frees it.
        let base = before - n * std::mem::size_of::<(u64, vrelay_proto::EventId)>();
        let peak = PEAK.load(Ordering::Relaxed) - base;
        let held = NOW.load(Ordering::Relaxed) - base;
        assert_eq!(a, "61");
        drop(sync);

        // A client with 99 % of the set, as nostr-sdk.
        let mut storage = NegentropyStorageVector::new();
        for &(t, id) in relay.iter().filter(|_| !rng.next().is_multiple_of(100)) {
            storage.insert(t, Id::from_byte_array(id)).unwrap();
        }
        storage.seal().unwrap();
        let mut ne = Negentropy::borrowed(&storage, 60_000).unwrap();
        let first = hex(&ne.initiate().unwrap());
        let input = ids(&relay);
        let t = Instant::now();
        let (mut sync, a) = Sync::open(input, &first, FRAME, usize::MAX).unwrap();
        let first_ms = ms(t);
        let (mut have, mut need) = (Vec::new(), Vec::new());
        let (round_ms, round_len) = match ne.reconcile_with_ids(&unhex(&a), &mut have, &mut need).unwrap() {
            Some(m) => {
                let m = hex(&m);
                let t = Instant::now();
                let b = sync.message(&m).unwrap();
                (ms(t), b.len())
            }
            None => (0.0, 0),
        };
        println!(
            "{:>9} {:>10.2} {:>9.1} {:>9.1} {:>12.2} {:>11} {:>11.2} {:>8}",
            n,
            open_ms,
            held as f64 / n as f64,
            peak as f64 / n as f64,
            first_ms,
            a.len(),
            round_ms,
            round_len
        );
    }
}
