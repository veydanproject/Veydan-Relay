// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The counters of the sockets, and their snapshot for the admin crate.
//!
//! Relaxed atomics; the frames and bytes are added once per read or write
//! of a socket, not once per frame.

use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! counters {
    ($($(#[doc = $d:literal])+ $name:ident,)+) => {
        /// The live counters.
        #[derive(Debug, Default)]
        pub struct Stats {
            $(pub(crate) $name: AtomicU64,)+
        }

        /// The counters at one moment: totals since the start, but `open`
        /// and `open_peers`.
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
        pub struct Snapshot {
            $($(#[doc = $d])+ pub $name: u64,)+
        }

        impl Stats {
            pub fn snapshot(&self) -> Snapshot {
                Snapshot { $($name: self.$name.load(Ordering::Relaxed),)+ }
            }
        }

        impl Snapshot {
            /// `name=value` pairs on one line, for the log.
            pub fn line(&self) -> String {
                let mut parts = Vec::new();
                $(parts.push(format!("{}={}", stringify!($name), self.$name));)+
                parts.join(" ")
            }
        }
    };
}

counters! {
    /// Sockets open now, in the handshake or past it.
    open,
    /// WebSockets of peers open now.
    open_peers,
    /// Sockets accepted.
    accepted,
    /// WebSockets opened (past the gate and the handshake).
    upgraded,
    /// Plain HTTP requests answered, the relay document among them.
    http,
    /// Closed at once: `net.max_connections` were open.
    refused_max_connections,
    /// Closed at once (or 503 after the head): `net.ip_max_connections`.
    refused_ip_connections,
    /// The same: `net.ip6_net_max_connections` of one IPv6 net
    /// (`subs.net_prefix_bits`).
    refused_net_connections,
    /// The same: faster than `net.ip_connects_per_sec` and its burst.
    refused_ip_rate,
    /// The same: the table of addresses was full of open ones.
    refused_address_table,
    /// WebSockets of clients that waited for their turn (`net.upgrades_per_sec`).
    upgrades_paced,
    /// HTTP 503: no turn within the handshake time.
    refused_busy,
    /// HTTP 401: no key, or another key.
    refused_key,
    /// A handshake not done within `net.handshake_secs`.
    handshake_timeout,
    /// A handshake that failed otherwise: a bad head, a bad PROXY header,
    /// a socket gone.
    handshake_failed,
    /// A TLS handshake that failed.
    tls_failed,
    /// Text and binary messages from the clients.
    frames_in,
    /// Their payload bytes.
    bytes_in,
    /// Frames queued by the handlers and written.
    frames_out,
    /// Their payload bytes.
    bytes_out,
    /// Pings sent to quiet clients.
    pings,
    /// Answers that waited because the answers queued to their client held
    /// `net.client_queue_answer_bytes` (a client that reads slowly or not at all).
    answers_held_bytes,
    /// Closed as too slow: the queue to the client was full.
    closed_slow,
    /// Closed with 1009.
    closed_too_large,
    /// Closed with 1002 or 1007.
    closed_protocol,
    /// Closed as idle.
    closed_idle,
    /// Closed by the client.
    closed_client,
    /// Closed by the handler.
    closed_handler,
    /// Closed by the stop of the server.
    closed_shutdown,
    /// Ended by a failed socket.
    closed_io,
}

pub(crate) fn add(c: &AtomicU64, n: u64) {
    if n != 0 {
        c.fetch_add(n, Ordering::Relaxed);
    }
}

pub(crate) fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn dec(c: &AtomicU64) {
    c.fetch_sub(1, Ordering::Relaxed);
}
