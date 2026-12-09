// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! vrelay-net: the sockets of `vrelay serve`.
//!
//! It stands where nginx's relay site and the socket half of vguard stood:
//! TLS (or plain TCP behind a proxy), the PROXY protocol and the real-IP
//! header of trusted proxies, the gate of the keys, the limits of a
//! connection and of an address, the HTTP side, and the WebSocket of each
//! client in one small task. It knows nothing of Nostr beyond the frames:
//! the rest of the relay plugs in through two traits.
//!
//! - [`Handler`]: a WebSocket past the gate. [`Handler::open`] is given a
//!   [`Peer`] and an [`Outbound`]; every text frame is a [`Bytes`] of
//!   UTF-8 to [`Handler::frame`]; frames out are `Bytes` queued on the
//!   `Outbound` from anywhere; [`Flow`] says go on or close.
//! - [`Http`]: a plain request: the access API before the gate
//!   ([`OPEN_PATHS`]), anything else behind it. The relay information
//!   document (NIP-11) is answered here, from the settings.
//!
//! [`Server::bind`] then [`Server::run`]; [`Handle`] for the counters
//! ([`Snapshot`]), the reload of TLS, the stop.
//!
//! The WebSocket is this crate's own (RFC 6455 on tokio, `frame.rs` and
//! `conn.rs`), not tungstenite's: an idle connection holds no buffer at
//! all (see `conn.rs`), which is most of what a connection costs.

mod addr;
mod conn;
mod frame;
mod gate;
mod handler;
mod http;
mod limits;
mod os;
mod outbound;
mod plain;
mod server;
mod stats;
mod tls;

pub use bytes::Bytes;
pub use handler::{End, Flow, Handler, Http, HttpReq, HttpResp, NoHttp, Peer, Role};
pub use limits::{ApiLimits, RateLimit};
pub use os::{host_name, raise_nofile, Nofile};
pub use outbound::{Outbound, SendError};
pub use plain::{bind_plain, serve_plain, PlainLimits, BUSY, FORBIDDEN, UNAUTHORIZED, UNSUPPORTED_MEDIA_TYPE};
pub use server::{Handle, Options, Server};
pub use stats::{Snapshot, Stats};
pub use tls::install_default as install_crypto_provider;
pub use tokio::time::Instant;

/// The paths answered before the gate, by [`Http`] with
/// [`HttpReq::role`] `None`: a `*` at the end is a prefix. The access API
/// (one who joins by an invite has no key yet), the manifest of the
/// network, the page of access.
pub const OPEN_PATHS: &[&str] = &["/.well-known/veydan-access/*", "/manifest.json", "/_access", "/_access/*"];

/// The address the limits of an address count `ip` as, for the shares a
/// handler keeps of its own budgets: IPv4 (and IPv4 in IPv6) whole, IPv6
/// by its first `v6_bits` (`NET_IP6_PREFIX_BITS` for one host, fewer for a
/// wider tier such as a /48). The grouping of the limits of this crate.
pub fn addr_group(ip: std::net::IpAddr, v6_bits: u32) -> std::net::IpAddr {
    limits::group(ip, v6_bits)
}

/// The close codes of RFC 6455 this crate sends, for handlers too.
pub mod close {
    pub const NORMAL: u16 = 1000;
    /// The server stops.
    pub const GOING_AWAY: u16 = 1001;
    pub const PROTOCOL: u16 = 1002;
    /// Text that is not UTF-8.
    pub const INVALID_DATA: u16 = 1007;
    pub const POLICY: u16 = 1008;
    /// A frame over `net.max_frame_bytes`: `frame too large`.
    pub const TOO_LARGE: u16 = 1009;
    pub const INTERNAL: u16 = 1011;
    pub const TRY_AGAIN_LATER: u16 = 1013;
    /// A client that reads too slowly: the queue to it was full. 1008 with
    /// `too slow`: the client broke the relay's rule, not the protocol;
    /// the apps reconnect on any code.
    pub const SLOW: u16 = POLICY;
}

#[cfg(test)]
mod tests {
    use super::server::is_open_path;

    #[test]
    fn the_open_paths() {
        assert!(is_open_path("/.well-known/veydan-access/v1/join"));
        assert!(is_open_path("/manifest.json"));
        assert!(is_open_path("/_access"));
        assert!(is_open_path("/_access/x"));
        assert!(!is_open_path("/_accessx"));
        assert!(!is_open_path("/"));
        assert!(!is_open_path("/manifest.json/x"));
    }
}
