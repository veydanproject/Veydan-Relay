// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The seam: what the rest of the relay implements, and what it is given.
//!
//! [`Handler`] is a WebSocket connection past the gate; [`Http`] is a
//! plain request. The connection task calls them and knows nothing of
//! Nostr beyond the frames: a text frame in is a [`Bytes`] of valid UTF-8,
//! a frame out is a [`Bytes`] queued on an [`Outbound`].

use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};

use bytes::Bytes;

use crate::outbound::Outbound;

/// Who is on the other side, by the key it carried.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    /// The app key, or no key where none is asked: the read policy holds.
    Client,
    /// The peer key: another relay of the mesh, VPush, the checks.
    Peer,
}

/// A connection past the gate, as the handler is told of it.
#[derive(Clone, Debug)]
pub struct Peer {
    /// Unique in this process, from 1.
    pub conn_id: u64,
    /// The client's address: the socket's, or what a trusted proxy said
    /// (PROXY protocol, the real-IP header).
    pub addr: IpAddr,
    /// The socket's own address: the proxy's when there is one.
    pub socket: SocketAddr,
    pub role: Role,
    /// TLS was done here.
    pub tls: bool,
    /// The `Host` of the handshake, as sent.
    pub host: Option<String>,
}

/// What the connection does after a call of the handler.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Flow {
    /// Go on reading.
    Continue,
    /// Send what is queued, then a close frame of this code and reason
    /// (cut to 123 bytes), then end.
    Close(u16, Cow<'static, str>),
}

impl Flow {
    pub fn close(code: u16, reason: impl Into<Cow<'static, str>>) -> Flow {
        Flow::Close(code, reason.into())
    }
}

/// How a connection ended: told to [`Handler::closed`] and counted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    /// The client sent a close frame (its code, if any) or closed the socket.
    Client(Option<u16>),
    /// The handler said [`Flow::Close`], or called [`Outbound::close`].
    Handler(u16),
    /// The queue to the client was full: it read too slowly
    /// ([`crate::close::SLOW`]).
    Slow,
    /// A frame or a message over `net.max_frame_bytes` (1009).
    TooLarge,
    /// A frame that breaks RFC 6455 (1002), or text that is not UTF-8 (1007).
    Protocol(u16),
    /// Nothing from the client for `net.idle_secs`, or a write that made no
    /// way for as long.
    Idle,
    /// The server stops (1001).
    Shutdown,
    /// The socket failed.
    Io,
}

/// A WebSocket connection past the gate. One task a connection calls it;
/// many connections call one handler at once.
///
/// - [`open`](Handler::open) once, before any frame: the handler makes its
///   state and keeps the [`Outbound`] if others must reach the connection
///   (the live events); a frame to send at once (the AUTH challenge) is
///   queued on it.
/// - [`frame`](Handler::frame) for each text frame, in order. The next
///   frame is not read until the future is done, so a slow future holds
///   the client back (TCP does the rest); the frames queued meanwhile are
///   written all the time. A long wait (a question to the store) is better
///   spawned, its answer queued on the `Outbound`. The future may be
///   dropped before it ends (the connection is closed meanwhile).
/// - [`binary`](Handler::binary) for each binary message; its bytes are not
///   kept.
/// - [`wake`](Handler::wake) when the time asked by
///   [`Outbound::wake_at`] comes (the wait for a sign-in); never during
///   `frame`.
/// - [`closed`](Handler::closed) once, at the end, whatever the end was
///   (but not when the runtime itself is dropped).
pub trait Handler: Send + Sync + 'static {
    /// The handler's state of one connection.
    type Conn: Send + 'static;

    fn open(&self, peer: &Peer, out: Outbound) -> Self::Conn;

    /// One text frame (a whole message: fragments are put together), valid
    /// UTF-8.
    fn frame(&self, conn: &mut Self::Conn, text: Bytes) -> impl Future<Output = Flow> + Send;

    fn binary(&self, conn: &mut Self::Conn) -> Flow;

    fn wake(&self, conn: &mut Self::Conn) -> impl Future<Output = Flow> + Send;

    fn closed(&self, conn: Self::Conn, end: End);

    /// The server stops: no new connection is taken, and the open ones are
    /// still read. Before they are ended the handler finishes what it owes
    /// them (the OKs of events in the queue), by `until` at the latest.
    fn stopping(&self, until: tokio::time::Instant) -> impl Future<Output = ()> + Send {
        let _ = until;
        std::future::ready(())
    }
}

/// A plain HTTP request: one a connection, answered and closed.
pub struct HttpReq {
    pub method: String,
    /// The path, without the query.
    pub path: String,
    query: Option<String>,
    /// Names in lower case, values as sent.
    pub headers: Vec<(String, String)>,
    /// At most `access.api_body_bytes`.
    pub body: Bytes,
    /// The client's address, as for a [`Peer`].
    pub addr: IpAddr,
    /// The address the limits of an address count it as: IPv6 by its
    /// prefix (`net.ip6_prefix_bits`). What a rate per address is kept by.
    pub counted_as: IpAddr,
    pub socket: SocketAddr,
    /// `None`: a path answered before the gate ([`crate::OPEN_PATHS`]), so
    /// no key was asked; else the role the key gave.
    pub role: Option<Role>,
    pub tls: bool,
}

impl HttpReq {
    pub(crate) fn new(head: crate::http::Head, body: Bytes, addr: IpAddr, counted_as: IpAddr, socket: SocketAddr, role: Option<Role>, tls: bool) -> Self {
        Self { method: head.method, path: head.path, query: head.query, headers: head.headers, body, addr, counted_as, socket, role, tls }
    }

    /// The first header of this name (any case).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    /// The query, without `?`. It may hold the key: never log it.
    pub fn query(&self) -> Option<&str> {
        self.query.as_deref()
    }

    /// The path and the query as sent (what a NIP-98 request signs). It may
    /// hold the key: never log it.
    pub fn target(&self) -> Cow<'_, str> {
        match &self.query {
            Some(q) => Cow::Owned(format!("{}?{q}", self.path)),
            None => Cow::Borrowed(&self.path),
        }
    }
}

impl fmt::Debug for HttpReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never the query, never the headers: the key may be in either.
        f.debug_struct("HttpReq")
            .field("method", &self.method)
            .field("path", &self.path)
            .field("body", &self.body.len())
            .field("addr", &self.addr)
            .field("role", &self.role)
            .finish_non_exhaustive()
    }
}

/// The answer to an [`HttpReq`]. `Content-Length` and `Connection: close`
/// are added.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl HttpResp {
    /// A status and no body.
    pub fn status(status: u16) -> Self {
        Self { status, headers: Vec::new(), body: Bytes::new() }
    }

    /// A body of JSON.
    pub fn json(status: u16, body: impl Into<Bytes>) -> Self {
        Self { status, headers: vec![("content-type".into(), "application/json".into())], body: body.into() }
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// The plain HTTP side: the access API before the gate, anything else
/// behind it but the relay information document (NIP-11), which this crate
/// answers itself from the settings.
pub trait Http: Send + Sync + 'static {
    fn http(&self, req: HttpReq) -> impl Future<Output = HttpResp> + Send;
}

/// An HTTP side that knows no path: 404 to everything.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoHttp;

impl Http for NoHttp {
    async fn http(&self, _req: HttpReq) -> HttpResp {
        HttpResp::status(crate::http::NOT_FOUND)
    }
}
