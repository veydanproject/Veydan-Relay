// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A client that asks a large stored answer and never reads it: the frames
//! queued for it are bounded by their bytes (`NET_CLIENT_QUEUE_ANSWER_BYTES`),
//! not by their count alone (256 frames of 60 000 bytes would be 15 MB).

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::*;
use tokio::io::AsyncWriteExt;

const BOUND: usize = 256 * 1024;

#[tokio::test]
async fn a_client_that_never_reads_holds_at_most_the_bytes_of_its_answers() {
    let bound = BOUND.to_string();
    let r = start(vars(&[("VRELAY_NET_CLIENT_QUEUE_ANSWER_BYTES", &bound)])).await;
    let (mut s, code) = raw_ws(r.ws, b"", "").await;
    assert_eq!(code, 101);
    assert_eq!(read_frame(&mut s).await.unwrap().1, b"hello");
    s.write_all(&masked(0x1, b"answers")).await.unwrap();
    // Never read again: the sockets' buffers fill, then the queue, then the
    // handler waits. Wait until nothing more is taken for a while.
    let mut last = usize::MAX;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = ANSWERED.load(Ordering::SeqCst);
        if now == last && now > 0 {
            break;
        }
        last = now;
    }
    let taken = ANSWERED.load(Ordering::SeqCst);
    let st = r.handle.stats();
    // What the queue holds: taken by `send`, not yet written to the socket
    // (bytes_out counts the "hello" too).
    let queued = taken - (st.bytes_out as usize - "hello".len());
    assert!(taken < 400 * 60_000, "the handler waits: {taken} of {} taken", 400 * 60_000);
    assert!(queued <= BOUND, "{queued} bytes of answers queued for a client that does not read; the bound is {BOUND}");
    assert!(st.answers_held_bytes >= 1, "the wait is counted");
    assert_eq!(st.closed_slow, 0, "an answer waits, the connection stays");
    drop(s);
    r.stop().await;
}
