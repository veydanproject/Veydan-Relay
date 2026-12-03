// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A plain HTTP/1.1 listener of its own, for an endpoint on loopback (the
//! statistics): the parser of the HTTP side (http.rs), one
//! request a connection, at most so many answered at once. No gate, no
//! TLS, no limits of an address: its callers are on the same host.
//!
//! The same host is not one user: the other services of the machine (the
//! media, the push server, a call node, nginx's workers) reach loopback
//! too, and so does a browser on it (a second security review). So:
//!
//! - every request carries the token of the endpoint (`Authorization:
//!   Bearer <token>`, `STATS_TOKEN_FILE`); without one set, every request
//!   is refused 401;
//! - a request a browser would send (an `Origin` or a `Sec-Fetch-*`
//!   header) is refused 403, and a body that is not
//!   `application/json` 415: a page cannot drive it, whatever it guesses;
//! - at most `max_connections` sockets at once; one more is closed unread;
//!   a failed accept (no file descriptors left) waits before the next.
//!
//! What is refused is answered by the caller's `refuse` with the status:
//! 401, 403, 415 as above, 429 a request over the ones at once (its request
//! is read first, so the answer is not lost to a reset), 413 a head or a
//! body too large, 400 one that does not read.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::handler::{Http, HttpReq, HttpResp};
use crate::http::{self, Head, HeadError};

/// What a plain listener takes.
#[derive(Clone, Debug)]
pub struct PlainLimits {
    /// Requests answered at once; one more is refused 429 at once.
    pub at_once: usize,
    pub max_head_bytes: usize,
    pub max_body_bytes: usize,
    /// What a read of the socket takes at a time.
    pub read_chunk: usize,
    /// The request is read within this, and the answer written.
    pub request_time: Duration,
    /// Sockets held at once, read or waiting; one more is closed unread.
    pub max_connections: usize,
    /// A failed accept waits this long before the next.
    pub accept_retry: Duration,
    /// The token every request carries; `None`: every request is refused.
    pub token: Option<Arc<str>>,
}

/// The status of a request too busy to be answered.
pub const BUSY: u16 = 429;
/// No token, or not the endpoint's.
pub const UNAUTHORIZED: u16 = 401;
/// A request of a browser.
pub const FORBIDDEN: u16 = 403;
/// A body that is not JSON.
pub const UNSUPPORTED_MEDIA_TYPE: u16 = 415;

/// Binds `addr`.
pub async fn bind_plain(addr: SocketAddr) -> std::io::Result<TcpListener> {
    TcpListener::bind(addr).await.map_err(|e| std::io::Error::new(e.kind(), format!("{addr}: {e}")))
}

/// Answers the requests of `listener` with `handler`, for ever (abort the
/// task to stop).
pub async fn serve_plain<A: Http>(listener: TcpListener, handler: Arc<A>, limits: PlainLimits, refuse: fn(u16) -> HttpResp) {
    let turns = Arc::new(Semaphore::new(limits.at_once.max(1)));
    let sockets = Arc::new(Semaphore::new(limits.max_connections.max(1)));
    let limits = Arc::new(limits);
    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                // Out of file descriptors, say: without a pause this loop
                // took a whole core (measured: 2.08 s of CPU in 2 s).
                vrelay_config::rare!(warn, error = %e, "the plain listener: a failed accept");
                tokio::time::sleep(limits.accept_retry).await;
                continue;
            }
        };
        let Ok(held) = sockets.clone().try_acquire_owned() else {
            // More sockets than the endpoint's callers ever hold: closed unread.
            drop(socket);
            continue;
        };
        let (handler, turns, limits) = (handler.clone(), turns.clone(), limits.clone());
        tokio::spawn(async move {
            let turn = turns.try_acquire_owned().ok();
            let _ = timeout(limits.request_time, one(socket, peer, &*handler, &limits, refuse, turn.is_some())).await;
            drop((turn, held));
        });
    }
}

/// Whether two byte strings are equal, in a time that does not tell where
/// they first differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

/// Why a request read whole is refused before its handler, if it is.
fn guard(head: &Head, limits: &PlainLimits) -> Option<u16> {
    // A browser marks its requests: no page reaches the endpoint, a
    // request of its own (a form, a fetch with no-cors) included.
    if head.header("origin").is_some() || head.headers.iter().any(|(n, _)| n.starts_with("sec-fetch-")) {
        return Some(FORBIDDEN);
    }
    let token = limits.token.as_deref()?;
    let given = head.header("authorization").and_then(|v| v.strip_prefix("Bearer ")).map(str::trim);
    if !given.is_some_and(|g| same(g.as_bytes(), token.as_bytes())) {
        return Some(UNAUTHORIZED);
    }
    if head.method == "POST" {
        let json = head.header("content-type").and_then(|v| v.split(';').next()).is_some_and(|t| t.trim().eq_ignore_ascii_case("application/json"));
        if !json {
            return Some(UNSUPPORTED_MEDIA_TYPE);
        }
    }
    None
}

async fn one<A: Http>(mut s: TcpStream, peer: SocketAddr, handler: &A, limits: &PlainLimits, refuse: fn(u16) -> HttpResp, admitted: bool) {
    let resp = match read(&mut s, limits).await {
        Ok(_) if limits.token.is_none() => refuse(UNAUTHORIZED),
        Ok((head, body)) => match guard(&head, limits) {
            Some(status) => refuse(status),
            None if admitted => {
                let resp = handler.http(HttpReq::new(head, body, peer.ip(), peer.ip(), peer, None, false)).await;
                return write(&mut s, &resp).await;
            }
            None => refuse(BUSY),
        },
        Err(HeadError::Status(status)) => refuse(match status {
            http::PAYLOAD_TOO_LARGE | http::HEADERS_TOO_LARGE => http::PAYLOAD_TOO_LARGE,
            _ => http::BAD_REQUEST,
        }),
        Err(HeadError::Gone) => return,
    };
    write(&mut s, &resp).await;
    // What the client still sends is read and dropped until it closes (within
    // the time of the request), so the refusal is not lost to a reset.
    let mut sink = vec![0u8; limits.read_chunk.max(1)];
    while matches!(s.read(&mut sink).await, Ok(n) if n > 0) {}
}

async fn read<S: AsyncRead + Unpin>(s: &mut S, limits: &PlainLimits) -> Result<(Head, bytes::Bytes), HeadError> {
    let mut buf = BytesMut::new();
    let head = http::read_head(s, &mut buf, limits.max_head_bytes, limits.read_chunk).await?;
    let body = http::read_body(s, &head, buf, limits.max_body_bytes).await?;
    Ok((head, body))
}

async fn write<S: AsyncWrite + Unpin>(s: &mut S, resp: &HttpResp) {
    http::send(s, &http::response(resp.status, &resp.headers, &resp.body)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    struct Echo;
    impl Http for Echo {
        async fn http(&self, req: HttpReq) -> HttpResp {
            HttpResp::json(200, format!("{{\"path\":\"{}\"}}", req.path))
        }
    }

    fn refuse(status: u16) -> HttpResp {
        HttpResp::json(status, "{}")
    }

    fn limits(token: Option<&str>) -> PlainLimits {
        PlainLimits {
            at_once: 4,
            max_head_bytes: 8192,
            max_body_bytes: 4096,
            read_chunk: 1024,
            request_time: Duration::from_secs(2),
            max_connections: 3,
            accept_retry: Duration::from_millis(50),
            token: token.map(Into::into),
        }
    }

    async fn status(addr: SocketAddr, head: &str) -> u16 {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(head.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        let _ = timeout(Duration::from_secs(3), s.read_to_end(&mut raw)).await;
        String::from_utf8_lossy(&raw).split(' ').nth(1).and_then(|c| c.parse().ok()).unwrap_or(0)
    }

    /// N9 of the second review: any local user, and a page in a browser on
    /// the host (a plain-text POST needs no preflight), could read the last
    /// seen of anyone and forget anyone's rows.
    #[tokio::test]
    async fn only_the_token_and_no_browser_reach_the_handler() {
        let l = bind_plain("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let addr = l.local_addr().unwrap();
        let task = tokio::spawn(serve_plain(l, Arc::new(Echo), limits(Some("made-up-token-of-a-test-0123456789")), refuse));
        let auth = "Authorization: Bearer made-up-token-of-a-test-0123456789\r\n";
        assert_eq!(status(addr, &format!("GET /stats/v1/now HTTP/1.1\r\nHost: x\r\n{auth}\r\n")).await, 200);
        assert_eq!(status(addr, "GET /stats/v1/now HTTP/1.1\r\nHost: x\r\n\r\n").await, 401, "no token");
        assert_eq!(status(addr, "GET /stats/v1/now HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer made-up-token-of-a-test-012345678\r\n\r\n").await, 401, "another");
        let post = |extra: &str| format!("POST /stats/v1/forget HTTP/1.1\r\nHost: x\r\n{auth}{extra}Content-Length: 2\r\n\r\n{{}}");
        assert_eq!(status(addr, &post("Content-Type: application/json\r\n")).await, 200);
        assert_eq!(status(addr, &post("Content-Type: text/plain\r\n")).await, 415, "the POST of a form or a no-cors fetch");
        assert_eq!(status(addr, &post("")).await, 415);
        assert_eq!(status(addr, &post("Content-Type: application/json\r\nOrigin: http://evil.example\r\n")).await, 403);
        assert_eq!(status(addr, &post("Content-Type: application/json\r\nSec-Fetch-Mode: no-cors\r\n")).await, 403);
        task.abort();
        // No token set: nothing is answered.
        let l = bind_plain("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let addr = l.local_addr().unwrap();
        let task = tokio::spawn(serve_plain(l, Arc::new(Echo), limits(None), refuse));
        assert_eq!(status(addr, &format!("GET /stats/v1/now HTTP/1.1\r\nHost: x\r\n{auth}\r\n")).await, 401);
        task.abort();
    }

    #[tokio::test]
    async fn sockets_past_the_most_are_closed_unread() {
        let l = bind_plain("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let addr = l.local_addr().unwrap();
        let task = tokio::spawn(serve_plain(l, Arc::new(Echo), limits(Some("made-up-token-of-a-test-0123456789")), refuse));
        // Three held open, sending nothing.
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(TcpStream::connect(addr).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut raw = Vec::new();
        let n = timeout(Duration::from_secs(1), s.read_to_end(&mut raw)).await;
        assert!(matches!(n, Ok(Ok(0)) | Ok(Err(_))), "the fourth is closed at once, unanswered: {n:?}");
        drop(held);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let ok = "GET / HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer made-up-token-of-a-test-0123456789\r\n\r\n";
        assert_eq!(status(addr, ok).await, 200, "room again");
        task.abort();
    }
}
