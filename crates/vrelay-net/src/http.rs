// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The HTTP/1.1 of a connection: the head of the request (httparse), its
//! body by `Content-Length`, the answers, the relay information document
//! (NIP-11).
//!
//! One request a connection: every answer says `Connection: close`. A body
//! sent chunked is refused with 411: the clients send a length.

use bytes::{Buf, Bytes, BytesMut};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use vrelay_config::{AccessMode, Config};

pub(crate) const SWITCHING: u16 = 101;
pub(crate) const OK: u16 = 200;
pub(crate) const NO_CONTENT: u16 = 204;
pub(crate) const BAD_REQUEST: u16 = 400;
pub(crate) const UNAUTHORIZED: u16 = 401;
pub(crate) const NOT_FOUND: u16 = 404;
/// 411: a body sent chunked, not by its length.
pub(crate) const CHUNKED: u16 = 411;
pub(crate) const PAYLOAD_TOO_LARGE: u16 = 413;
pub(crate) const UPGRADE_REQUIRED: u16 = 426;
pub(crate) const HEADERS_TOO_LARGE: u16 = 431;
pub(crate) const UNAVAILABLE: u16 = 503;

/// The type of the relay information document.
pub(crate) const NOSTR_JSON: &str = "application/nostr+json";

/// The head of a request.
#[derive(Debug)]
pub(crate) struct Head {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    /// Names in lower case.
    pub headers: Vec<(String, String)>,
}

impl Head {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    /// Whether a header is a list holding `token` (any case).
    pub(crate) fn has_token(&self, name: &str, token: &str) -> bool {
        self.headers.iter().filter(|(n, _)| n == name).any(|(_, v)| v.split(',').any(|t| t.trim().eq_ignore_ascii_case(token)))
    }
}

/// Why a request was not read.
#[derive(Debug)]
pub(crate) enum HeadError {
    /// Answered with this status, then closed.
    Status(u16),
    /// The socket ended or failed: nothing to answer.
    Gone,
}

/// Parses the head at the start of `buf`; `None` while it is not whole.
pub(crate) fn parse_head(buf: &[u8]) -> Result<Option<(Head, usize)>, HeadError> {
    // As many slots as lines: the bound of the head bounds them.
    let lines = buf.iter().filter(|&&b| b == b'\n').count();
    let mut slots = vec![httparse::EMPTY_HEADER; lines];
    let mut req = httparse::Request::new(&mut slots);
    let n = match req.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(_) => return Err(HeadError::Status(BAD_REQUEST)),
    };
    let method = req.method.unwrap_or_default().to_string();
    let target = req.path.unwrap_or("/");
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), Some(q.to_string())),
        None => (target.to_string(), None),
    };
    let headers = req.headers.iter().map(|h| (h.name.to_ascii_lowercase(), String::from_utf8_lossy(h.value).into_owned())).collect();
    Ok(Some((Head { method, path, query, headers }, n)))
}

/// Reads the head: what is in `buf` first, then the socket, `chunk` bytes
/// at a time, at most `limit` bytes. What follows the head stays in `buf`.
///
/// The head is parsed at the first read (what is no HTTP is told at once)
/// and then only when its blank line may have come: parsed again at every
/// read, a head sent a byte at a time cost its length squared. The caller
/// bounds the time (`net.handshake_secs`).
pub(crate) async fn read_head<S: AsyncRead + Unpin>(s: &mut S, buf: &mut BytesMut, limit: usize, chunk: usize) -> Result<Head, HeadError> {
    // The bytes looked at; 0 until the first of them.
    let mut seen = 0;
    loop {
        if !buf.is_empty() && (seen == 0 || may_end(buf, seen)) {
            if let Some((head, n)) = parse_head(buf)? {
                buf.advance(n);
                return Ok(head);
            }
        }
        seen = buf.len();
        if buf.len() >= limit {
            return Err(HeadError::Status(HEADERS_TOO_LARGE));
        }
        buf.reserve(chunk.min(limit - buf.len()).max(1));
        match s.read_buf(buf).await {
            Ok(0) | Err(_) => return Err(HeadError::Gone),
            Ok(_) => {}
        }
    }
}

/// Whether the blank line that ends a head (`\n\n` or `\n\r\n`) may end in
/// what came after the first `seen` bytes.
fn may_end(buf: &[u8], seen: usize) -> bool {
    (seen.saturating_sub(2)..buf.len()).any(|i| buf[i] == b'\n' && (buf.get(i + 1) == Some(&b'\n') || buf.get(i + 1..i + 3) == Some(b"\r\n")))
}

/// Reads the body of `head`, starting with what is in `buf`.
pub(crate) async fn read_body<S: AsyncRead + Unpin>(s: &mut S, head: &Head, mut buf: BytesMut, limit: usize) -> Result<Bytes, HeadError> {
    if head.header("transfer-encoding").is_some() {
        return Err(HeadError::Status(CHUNKED));
    }
    let len = match head.header("content-length") {
        None => 0,
        Some(v) => v.trim().parse::<usize>().map_err(|_| HeadError::Status(BAD_REQUEST))?,
    };
    if len > limit {
        return Err(HeadError::Status(PAYLOAD_TOO_LARGE));
    }
    if buf.len() < len {
        buf.reserve(len - buf.len());
        while buf.len() < len {
            match s.read_buf(&mut buf).await {
                Ok(0) | Err(_) => return Err(HeadError::Gone),
                Ok(_) => {}
            }
        }
    }
    buf.truncate(len);
    Ok(buf.freeze())
}

fn reason(status: u16) -> &'static str {
    match status {
        SWITCHING => "Switching Protocols",
        OK => "OK",
        NO_CONTENT => "No Content",
        BAD_REQUEST => "Bad Request",
        UNAUTHORIZED => "Unauthorized",
        403 => "Forbidden",
        NOT_FOUND => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        CHUNKED => "Length Required",
        PAYLOAD_TOO_LARGE => "Payload Too Large",
        UPGRADE_REQUIRED => "Upgrade Required",
        429 => "Too Many Requests",
        HEADERS_TOO_LARGE => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        UNAVAILABLE => "Service Unavailable",
        _ => "",
    }
}

/// An answer, whole: the status line, the headers, the length, the body.
pub(crate) fn response(status: u16, headers: &[(String, String)], body: &[u8]) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 {status} {}\r\n", reason(status)).into_bytes();
    for (n, v) in headers {
        // A header is one line: a value with a line break is dropped.
        if !n.contains(['\r', '\n', ':']) && !v.contains(['\r', '\n']) {
            out.extend_from_slice(format!("{n}: {v}\r\n").as_bytes());
        }
    }
    out.extend_from_slice(format!("content-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes());
    out.extend_from_slice(body);
    out
}

/// A status and nothing else: what the gate and the limits answer, with
/// no word of why.
pub(crate) fn bare(status: u16) -> Vec<u8> {
    response(status, &[], &[])
}

/// Writes `bytes` and closes the writing side.
pub(crate) async fn send<S: AsyncWrite + Unpin>(s: &mut S, bytes: &[u8]) {
    if s.write_all(bytes).await.is_ok() {
        let _ = s.flush().await;
        let _ = s.shutdown().await;
    }
}

/// The 101 of a WebSocket.
pub(crate) fn switching(accept: &str) -> Vec<u8> {
    format!("HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {accept}\r\n\r\n")
        .into_bytes()
}

/// Whether a request asks for the relay information document.
pub(crate) fn wants_nip11(head: &Head) -> bool {
    head.headers.iter().any(|(n, v)| n == "accept" && v.to_ascii_lowercase().contains(NOSTR_JSON))
}

/// The CORS headers of the document: any page may read it (NIP-11).
fn cors() -> Vec<(String, String)> {
    vec![
        ("access-control-allow-origin".into(), "*".into()),
        ("access-control-allow-headers".into(), "*".into()),
        ("access-control-allow-methods".into(), "GET, OPTIONS".into()),
    ]
}

/// The relay information document (NIP-11) from the sections `info`,
/// `limits`, `net` and `access`.
pub(crate) fn nip11(c: &Config, software: &str, version: &str) -> Vec<u8> {
    let mut doc = Map::new();
    let mut text = |k: &str, v: &str| {
        if !v.is_empty() {
            doc.insert(k.into(), Value::String(v.into()));
        }
    };
    text("name", &c.info.name);
    text("description", &c.info.description);
    text("pubkey", c.info.pubkey.as_deref().unwrap_or(""));
    text("contact", &c.info.contact);
    text("software", software);
    text("version", version);
    doc.insert("supported_nips".into(), json!(vrelay_proto::NIPS));
    // strfry's word that NIP-77 is spoken here (its version of negentropy).
    doc.insert("negentropy".into(), json!(1));
    doc.insert(
        "limitation".into(),
        json!({
            "max_message_length": c.net.max_frame_bytes,
            "max_subscriptions": c.limits.max_subs,
            "max_filters": c.limits.max_filters,
            "max_limit": c.limits.max_filter_limit,
            "max_subid_length": c.limits.max_sub_id_bytes,
            "max_event_tags": c.limits.max_tags,
            "max_content_length": c.limits.max_event_bytes,
            "min_pow_difficulty": 0,
            "auth_required": c.access.mode == AccessMode::Team,
            "payment_required": false,
            "restricted_writes": c.access.mode != AccessMode::Open,
        }),
    );
    let body = serde_json::to_vec(&Value::Object(doc)).unwrap_or_default();
    let mut headers = cors();
    headers.push(("content-type".into(), NOSTR_JSON.into()));
    response(OK, &headers, &body)
}

/// The answer to a preflight of the document.
pub(crate) fn preflight() -> Vec<u8> {
    response(NO_CONTENT, &cors(), &[])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_in_pieces() {
        let req =
            b"GET /x?key=s3cret&a=1 HTTP/1.1\r\nHost: relay.example\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\n\r\nrest";
        for cut in 1..req.len() - 4 {
            assert!(parse_head(&req[..cut]).unwrap().is_none(), "cut at {cut}");
        }
        let (h, n) = parse_head(req).unwrap().unwrap();
        assert_eq!(&req[n..], b"rest");
        assert_eq!((h.method.as_str(), h.path.as_str(), h.query.as_deref()), ("GET", "/x", Some("key=s3cret&a=1")));
        assert_eq!(h.header("host"), Some("relay.example"));
        assert!(h.has_token("connection", "upgrade"));
        assert!(!h.has_token("connection", "close"));
        assert!(parse_head(b"\x16\x03\x01 nonsense\r\n\r\n").is_err());
    }

    #[test]
    fn a_header_with_a_line_break_is_dropped() {
        let r = response(OK, &[("x".into(), "a\r\nset-cookie: y".into())], b"");
        assert!(!String::from_utf8(r).unwrap().contains("set-cookie"));
    }

    /// A client that sends its bytes one at a time, then ends.
    struct Trickle {
        data: Vec<u8>,
        at: usize,
    }

    impl AsyncRead for Trickle {
        fn poll_read(mut self: std::pin::Pin<&mut Self>, _: &mut std::task::Context<'_>, buf: &mut tokio::io::ReadBuf<'_>) -> std::task::Poll<std::io::Result<()>> {
            if let Some(&b) = self.data.get(self.at) {
                buf.put_slice(&[b]);
                self.at += 1;
            }
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_head_sent_a_byte_at_a_time_is_read_once() {
        // 256 KiB of head, a byte a read: parsed again at every read it cost
        // 256 Ki × 128 KiB on average (minutes of a test); now its length.
        let mut req = b"GET /?key=k HTTP/1.1\r\nHost: relay.test\r\n".to_vec();
        while req.len() < 256 * 1024 {
            req.extend_from_slice(format!("X-Pad-{}: {}\r\n", req.len(), "p".repeat(80)).as_bytes());
        }
        req.extend_from_slice(b"\r\nafter");
        let mut s = Trickle { data: req, at: 0 };
        let mut buf = BytesMut::new();
        let head = read_head(&mut s, &mut buf, 1 << 20, 4096).await.unwrap_or_else(|e| panic!("{e:?}"));
        assert_eq!((head.method.as_str(), head.header("host")), ("GET", Some("relay.test")));
        assert!(head.headers.len() > 2_000);
        assert!(b"after".starts_with(&buf[..]), "what follows the head stays: {buf:?}");

        // A bare line feed ends a head too, as httparse reads it.
        let mut s = Trickle { data: b"GET / HTTP/1.1\nHost: x\n\n".to_vec(), at: 0 };
        let head = read_head(&mut s, &mut BytesMut::new(), 1 << 20, 4096).await.unwrap_or_else(|e| panic!("{e:?}"));
        assert_eq!(head.header("host"), Some("x"));

        // What is no HTTP is still told by its first bytes, not at the end.
        let mut s = Trickle { data: b"\x16\x03\x01 a TLS hello on a plain port".to_vec(), at: 0 };
        assert!(matches!(read_head(&mut s, &mut BytesMut::new(), 1 << 20, 4096).await, Err(HeadError::Status(BAD_REQUEST))));
    }
}
