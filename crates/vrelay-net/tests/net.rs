// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The sockets from outside: the gate, the limits, the frames, the HTTP
//! side, the stop. Clients: tungstenite's, and raw bytes where a client
//! must misbehave.

mod common;

use std::time::Duration;

use common::*;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use vrelay_net::{End, Role, SendError};

async fn next_text(w: &mut Ws) -> String {
    loop {
        match tokio::time::timeout(Duration::from_secs(5), w.next()).await.expect("a frame in time") {
            Some(Ok(Message::Text(t))) => return t.to_string(),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            other => panic!("not a text: {other:?}"),
        }
    }
}

fn status_of(e: WsError) -> u16 {
    match e {
        WsError::Http(resp) => {
            assert!(resp.body().as_ref().is_none_or(|b| b.is_empty()), "no word of why");
            resp.status().as_u16()
        }
        other => panic!("not an HTTP refusal: {other:?}"),
    }
}

#[tokio::test]
async fn the_key_in_the_query_or_the_header_and_the_roles() {
    let r = start(vars(&[])).await;
    let mut w = ws(r.ws, &keyed(), &[]).await.unwrap();
    assert_eq!(next_text(&mut w).await, "hello");
    w.send(Message::text("role")).await.unwrap();
    assert_eq!(next_text(&mut w).await, "Client");

    let mut w = ws(r.ws, "/", &[("X-API-Key", APP_KEY)]).await.unwrap();
    assert_eq!(next_text(&mut w).await, "hello");

    let mut peers = Vec::new();
    for (target, headers) in [(format!("/?key={PEER_KEY}"), vec![]), ("/".to_string(), vec![("x-api-key", PEER_KEY)])] {
        let mut w = ws(r.ws, &target, &headers).await.unwrap();
        assert_eq!(next_text(&mut w).await, "hello");
        w.send(Message::text("role")).await.unwrap();
        assert_eq!(next_text(&mut w).await, "Peer");
        peers.push(w);
    }
    assert!(eventually(|| r.handle.stats().open_peers == 2).await);

    assert_eq!(status_of(ws(r.ws, "/", &[]).await.unwrap_err()), 401, "no key");
    assert_eq!(status_of(ws(r.ws, "/?key=wrong", &[]).await.unwrap_err()), 401, "another key");
    assert_eq!(status_of(ws(r.ws, "/", &[("x-api-key", "wrong")]).await.unwrap_err()), 401);
    assert_eq!(status_of(ws(r.ws, &format!("/?key={APP_KEY}x"), &[]).await.unwrap_err()), 401, "a longer key");
    assert_eq!(r.handle.stats().refused_key, 4);
    let s = r.stop().await;
    assert_eq!(s.upgraded, 4);
}

#[tokio::test]
async fn no_key_needed_where_none_is_required() {
    let r = start(vars(&[("VRELAY_GATE_REQUIRE_KEY", "no")])).await;
    let mut w = ws(r.ws, "/", &[]).await.unwrap();
    w.send(Message::text("role")).await.unwrap();
    assert_eq!(next_text(&mut w).await, "hello");
    assert_eq!(next_text(&mut w).await, "Client");
    let mut w = ws(r.ws, &format!("/?key={PEER_KEY}"), &[]).await.unwrap();
    w.send(Message::text("role")).await.unwrap();
    next_text(&mut w).await;
    assert_eq!(next_text(&mut w).await, "Peer", "a peer is still told apart");
    r.stop().await;
}

#[tokio::test]
async fn echo_fragments_binary_and_the_pong_of_a_ping() {
    let r = start(vars(&[])).await;
    let mut w = ws(r.ws, &keyed(), &[]).await.unwrap();
    next_text(&mut w).await;
    let big = "é".repeat(40_000);
    w.send(Message::text(big.clone())).await.unwrap();
    assert_eq!(next_text(&mut w).await, big, "a frame larger than the read buffer");
    w.send(Message::Ping(b"veydan-alive?".to_vec().into())).await.unwrap();
    match w.next().await.unwrap().unwrap() {
        Message::Pong(p) => assert_eq!(&p[..], b"veydan-alive?"),
        m => panic!("{m:?}"),
    }
    w.send(Message::Binary(vec![1, 2, 3].into())).await.unwrap();
    assert_eq!(next_text(&mut w).await, "binary");

    // Fragments, a ping between them, and several frames in one write.
    let (mut s, status) = raw_ws(r.ws, b"", "").await;
    assert_eq!(status, 101);
    let mut bytes = Vec::new();
    let mut first = masked(0x1, b"frag");
    first[0] &= 0x7F;
    bytes.extend(first);
    bytes.extend(masked(0x9, b"p"));
    bytes.extend(masked(0x0, b"ments"));
    bytes.extend(masked(0x1, b"two"));
    s.write_all(&bytes).await.unwrap();
    let mut got = Vec::new();
    while got.len() < 4 {
        let (op, p) = read_frame(&mut s).await.unwrap();
        got.push((op, String::from_utf8(p).unwrap()));
    }
    assert_eq!(got, [(0x1, "hello".into()), (0xA, "p".into()), (0x1, "fragments".into()), (0x1, "two".into())]);
    s.write_all(&masked(0x8, &1000u16.to_be_bytes())).await.unwrap();
    assert_eq!(read_until_close(&mut s).await, Some((1000, String::new())), "the close is answered");
    let s = r.stop().await;
    assert!(s.frames_in >= 4 && s.frames_out >= 6, "{s:?}");
    assert!(s.bytes_in >= 80_000, "{s:?}");
}

#[tokio::test]
async fn a_frame_too_large_is_closed_with_1009() {
    let r = start(vars(&[
        ("VRELAY_NET_MAX_FRAME_BYTES", "4096"),
        ("VRELAY_LIMITS_MAX_EVENT_BYTES", "2048"),
        ("VRELAY_NET_READ_BUFFER_BYTES", "1024"),
    ]))
    .await;
    let (mut s, status) = raw_ws(r.ws, b"", "").await;
    assert_eq!(status, 101);
    // The head alone says it is too large: the payload is never waited for.
    let mut f = masked(0x1, &vec![b'a'; 5000]);
    f.truncate(20);
    s.write_all(&f).await.unwrap();
    assert_eq!(read_until_close(&mut s).await, Some((1009, "frame too large".into())));

    // A message too large in fragments.
    let (mut s, _) = raw_ws(r.ws, b"", "").await;
    let mut a = masked(0x1, &[b'a'; 3000]);
    a[0] &= 0x7F;
    s.write_all(&a).await.unwrap();
    s.write_all(&masked(0x0, &[b'a'; 3000])).await.unwrap();
    assert_eq!(read_until_close(&mut s).await.map(|c| c.0), Some(1009));

    // Under the limit it passes.
    let mut w = ws(r.ws, &keyed(), &[]).await.unwrap();
    next_text(&mut w).await;
    w.send(Message::text("x".repeat(4000))).await.unwrap();
    assert_eq!(next_text(&mut w).await.len(), 4000);
    let s = r.stop().await;
    assert_eq!(s.closed_too_large, 2);
}

#[tokio::test]
async fn broken_frames_are_closed_with_1002_and_bad_text_with_1007() {
    let r = start(vars(&[])).await;
    let (mut s, _) = raw_ws(r.ws, b"", "").await;
    s.write_all(&[0x81, 0x03, b'a', b'b', b'c']).await.unwrap();
    assert_eq!(read_until_close(&mut s).await.map(|c| c.0), Some(1002), "unmasked");
    let (mut s, _) = raw_ws(r.ws, b"", "").await;
    s.write_all(&masked(0x1, &[0xff, 0xfe])).await.unwrap();
    assert_eq!(read_until_close(&mut s).await.map(|c| c.0), Some(1007));
    r.stop().await;
}

#[tokio::test]
async fn the_relay_pings_a_quiet_client_and_closes_an_idle_one() {
    let r = start(vars(&[("VRELAY_NET_PING_SECS", "1"), ("VRELAY_NET_IDLE_SECS", "3")])).await;
    let (mut s, _) = raw_ws(r.ws, b"", "").await;
    let started = std::time::Instant::now();
    assert_eq!(read_frame(&mut s).await.unwrap().0, 0x1, "hello");
    assert_eq!(read_frame(&mut s).await.unwrap().0, 0x9, "a ping");
    let pinged = started.elapsed();
    assert!(pinged >= Duration::from_millis(900) && pinged < Duration::from_millis(2500), "{pinged:?}");
    // The client answers nothing: closed as idle.
    let close = read_until_close(&mut s).await;
    assert_eq!(close, Some((1000, "idle".into())));
    let idle = started.elapsed();
    assert!(idle >= Duration::from_millis(2900) && idle < Duration::from_secs(5), "{idle:?}");

    // A client that answers the pings lives on.
    let mut w = ws(r.ws, &keyed(), &[]).await.unwrap();
    let alive = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if w.next().await.is_none() {
                return false;
            }
        }
    })
    .await;
    assert!(alive.is_err(), "still open after more than the idle time");
    let s = r.stop().await;
    assert_eq!(s.closed_idle, 1);
    assert!(s.pings >= 3, "{s:?}");
}

#[tokio::test]
async fn a_handshake_not_done_in_time_is_dropped() {
    let r = start(vars(&[("VRELAY_NET_HANDSHAKE_SECS", "1")])).await;
    let mut s = TcpStream::connect(r.ws).await.unwrap();
    s.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    let mut b = Vec::new();
    let t = std::time::Instant::now();
    let n = tokio::time::timeout(Duration::from_secs(3), s.read_to_end(&mut b)).await.unwrap().unwrap_or(0);
    assert_eq!(n, 0, "closed without a word");
    assert!(t.elapsed() >= Duration::from_millis(900));
    assert!(eventually(|| r.handle.stats().handshake_timeout == 1).await);
    r.stop().await;
}

#[tokio::test]
async fn the_limits_of_connections_and_of_an_address() {
    // Loopback is no trusted proxy here: its limits hold.
    let untrusted = ("VRELAY_GATE_TRUSTED_PROXIES", "10.255.255.254/32");
    let r = start(vars(&[untrusted, ("VRELAY_NET_MAX_CONNECTIONS", "3"), ("VRELAY_NET_IP_MAX_CONNECTIONS", "3")])).await;
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(ws(r.ws, &keyed(), &[]).await.unwrap());
    }
    let mut s = TcpStream::connect(r.ws).await.unwrap();
    let mut b = Vec::new();
    let n = tokio::time::timeout(Duration::from_secs(3), s.read_to_end(&mut b)).await.unwrap().unwrap_or(0);
    assert_eq!(n, 0, "past max_connections: closed without a word");
    assert_eq!(r.handle.stats().refused_max_connections, 1);
    drop(held);
    r.stop().await;

    let r = start(vars(&[untrusted, ("VRELAY_NET_IP_MAX_CONNECTIONS", "2"), ("VRELAY_NET_IP_CONNECT_BURST", "100")])).await;
    let a = ws(r.ws, &keyed(), &[]).await.unwrap();
    let _b = ws(r.ws, &keyed(), &[]).await.unwrap();
    assert!(ws(r.ws, &keyed(), &[]).await.is_err(), "a third from one address");
    assert_eq!(r.handle.stats().refused_ip_connections, 1);
    drop(a);
    assert!(eventually(|| r.handle.stats().open == 1).await);
    ws(r.ws, &keyed(), &[]).await.expect("room again");
    r.stop().await;

    let r = start(vars(&[untrusted, ("VRELAY_NET_IP_CONNECTS_PER_SEC", "1"), ("VRELAY_NET_IP_CONNECT_BURST", "1")])).await;
    let _a = ws(r.ws, &keyed(), &[]).await.unwrap();
    let _b = ws(r.ws, &keyed(), &[]).await.unwrap();
    assert!(ws(r.ws, &keyed(), &[]).await.is_err(), "a third within the second");
    assert_eq!(r.handle.stats().refused_ip_rate, 1);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    ws(r.ws, &keyed(), &[]).await.expect("one a second");
    r.stop().await;
}

#[tokio::test]
async fn peers_may_be_exempt_from_the_limits_of_an_address() {
    let r = start(vars(&[
        ("VRELAY_GATE_TRUSTED_PROXIES", "10.255.255.254/32"),
        ("VRELAY_NET_IP_MAX_CONNECTIONS", "1"),
        ("VRELAY_NET_IP_LIMITS_PEERS", "false"),
    ]))
    .await;
    let _c = ws(r.ws, &keyed(), &[]).await.unwrap();
    let (s, status) = raw_ws(r.ws, b"", "").await;
    assert_eq!(status, 503, "a second client of one address, after the gate");
    drop(s);
    let peer = format!("/?key={PEER_KEY}");
    let _p1 = ws(r.ws, &peer, &[]).await.unwrap();
    let _p2 = ws(r.ws, &peer, &[]).await.unwrap();
    r.stop().await;
}

#[tokio::test]
async fn a_slow_reader_is_closed_and_the_flood_refused() {
    let r = start(vars(&[("VRELAY_NET_CLIENT_QUEUE_FRAMES", "4")])).await;
    let (mut s, status) = raw_ws(r.ws, b"", "").await;
    assert_eq!(status, 101);
    s.write_all(&masked(0x1, b"flood")).await.unwrap();
    // The client reads nothing; the kernel's buffers fill, then the queue.
    assert!(eventually(|| r.echo.ends.lock().unwrap().contains(&End::Slow)).await, "closed as slow");
    assert_eq!(*FLOOD.lock().unwrap(), Some(SendError::Full));
    let st = r.handle.stats();
    assert_eq!(st.closed_slow, 1);
    // The other connections are not touched.
    let mut w = ws(r.ws, &keyed(), &[]).await.unwrap();
    assert_eq!(next_text(&mut w).await, "hello");
    r.stop().await;
}

fn proxy_v2(src: [u8; 4]) -> Vec<u8> {
    let mut h = b"\r\n\r\n\0\r\nQUIT\n".to_vec();
    h.extend_from_slice(&[0x21, 0x11, 0, 12]);
    h.extend_from_slice(&src);
    h.extend_from_slice(&[127, 0, 0, 1, 0x1f, 0x90, 0x01, 0xbb]);
    h
}

async fn addr_of(s: &mut TcpStream) -> String {
    assert_eq!(read_frame(s).await.unwrap().1, b"hello");
    s.write_all(&masked(0x1, b"addr")).await.unwrap();
    String::from_utf8(read_frame(s).await.unwrap().1).unwrap()
}

#[tokio::test]
async fn the_proxy_protocol_from_a_trusted_proxy_only() {
    let r = start(vars(&[("VRELAY_GATE_PROXY_PROTOCOL", "true")])).await;
    let (mut s, status) = raw_ws(r.ws, &proxy_v2([203, 0, 113, 7]), "").await;
    assert_eq!(status, 101);
    assert_eq!(addr_of(&mut s).await, "203.0.113.7");
    let (mut s, status) = raw_ws(r.ws, b"PROXY TCP4 198.51.100.2 127.0.0.1 5000 443\r\n", "").await;
    assert_eq!(status, 101);
    assert_eq!(addr_of(&mut s).await, "198.51.100.2");
    // A trusted proxy without a header: its own address.
    let (mut s, _) = raw_ws(r.ws, b"", "").await;
    assert_eq!(addr_of(&mut s).await, "127.0.0.1");
    r.stop().await;

    let r = start(vars(&[("VRELAY_GATE_PROXY_PROTOCOL", "true"), ("VRELAY_GATE_TRUSTED_PROXIES", "10.0.0.0/8")])).await;
    let (_s, status) = raw_ws(r.ws, &proxy_v2([203, 0, 113, 7]), "").await;
    assert_eq!(status, 400, "from anyone else a PROXY header is a bad head");
    assert!(r.echo.peers.lock().unwrap().is_empty());
    r.stop().await;
}

#[tokio::test]
async fn the_real_ip_header_from_a_trusted_proxy_only() {
    let r = start(vars(&[])).await;
    let (mut s, _) = raw_ws(r.ws, b"", "X-Real-IP: 203.0.113.9\r\n").await;
    assert_eq!(addr_of(&mut s).await, "203.0.113.9");
    r.stop().await;

    let r = start(vars(&[("VRELAY_GATE_TRUSTED_PROXIES", "10.0.0.0/8")])).await;
    let (mut s, _) = raw_ws(r.ws, b"", "X-Real-IP: 203.0.113.9\r\n").await;
    assert_eq!(addr_of(&mut s).await, "127.0.0.1");
    r.stop().await;

    // Behind the PROXY header of a trusted hub, Cloudflare's header (its
    // address trusted too) names the client.
    let r = start(vars(&[
        ("VRELAY_GATE_PROXY_PROTOCOL", "true"),
        ("VRELAY_GATE_TRUSTED_PROXIES", "127.0.0.1/32,198.51.100.0/24"),
        ("VRELAY_GATE_REAL_IP_HEADER", "CF-Connecting-IP"),
    ]))
    .await;
    let (mut s, _) = raw_ws(r.ws, &proxy_v2([198, 51, 100, 1]), "CF-Connecting-IP: 2001:db8::7\r\n").await;
    assert_eq!(addr_of(&mut s).await, "2001:db8::7");
    let (mut s, _) = raw_ws(r.ws, &proxy_v2([203, 0, 113, 1]), "CF-Connecting-IP: 2001:db8::7\r\n").await;
    assert_eq!(addr_of(&mut s).await, "203.0.113.1", "a client behind the hub cannot name itself");
    r.stop().await;
}

#[tokio::test]
async fn the_relay_information_document() {
    let r = start(vars(&[("VRELAY_INFO_NAME", "Test relay"), ("VRELAY_INFO_CONTACT", "admin@relay.test")])).await;
    let req = |key: &str| format!("GET /?key={key} HTTP/1.1\r\nHost: relay.test\r\nAccept: application/nostr+json\r\n\r\n");
    let (status, head, body) = http(r.ws, &req(APP_KEY)).await;
    assert_eq!(status, 200);
    assert!(head.to_ascii_lowercase().contains("content-type: application/nostr+json"));
    assert!(head.to_ascii_lowercase().contains("access-control-allow-origin: *"));
    let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["name"], "Test relay");
    assert_eq!(doc["contact"], "admin@relay.test");
    assert_eq!(doc["software"], "vrelay");
    assert_eq!(doc["supported_nips"], serde_json::json!(vrelay_proto::NIPS));
    assert_eq!(doc["limitation"]["max_message_length"], 262_144);
    assert_eq!(doc["limitation"]["max_subscriptions"], 200);
    assert!(doc.get("pubkey").is_none(), "none given");
    let (status, _, body) = http(r.ws, &req("wrong")).await;
    assert_eq!((status, body.len()), (401, 0), "behind the gate, no word of why");
    // The HTTP side has it too.
    let (status, _, _) = http(r.http, &req(APP_KEY)).await;
    assert_eq!(status, 200);
    r.stop().await;
}

#[tokio::test]
async fn the_open_paths_before_the_gate_and_the_rest_behind_it() {
    let r = start(vars(&[("VRELAY_ACCESS_API_BODY_BYTES", "256")])).await;
    let (status, _, body) = http(r.http, "GET /.well-known/veydan-access/v1/info HTTP/1.1\r\nHost: x\r\n\r\n").await;
    assert_eq!(status, 200);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!((v["path"].as_str(), v["role"].as_str()), (Some("/.well-known/veydan-access/v1/info"), Some("None")));
    let (status, _, body) =
        http(r.ws, "POST /.well-known/veydan-access/v1/join HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello").await;
    assert_eq!(status, 200);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["body"], 5);
    let (status, _, _) = http(r.ws, "POST /.well-known/veydan-access/v1/join HTTP/1.1\r\nHost: x\r\nContent-Length: 300\r\n\r\n").await;
    assert_eq!(status, 413, "a body over the limit");
    let (status, _, _) = http(r.ws, "POST /_access HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n").await;
    assert_eq!(status, 411);
    let (status, _, _) = http(r.ws, "GET /other HTTP/1.1\r\n\r\n").await;
    assert_eq!(status, 401, "behind the gate");
    let (status, _, body) = http(r.ws, &format!("GET /other?key={PEER_KEY} HTTP/1.1\r\n\r\n")).await;
    assert_eq!(status, 200);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["role"], format!("{:?}", Some(Role::Peer)));
    // No WebSocket on the HTTP side.
    let (_s, status) = raw_ws(r.http, b"", "").await;
    assert_eq!(status, 200, "answered as a plain request");
    r.stop().await;
}

#[tokio::test]
async fn the_handler_closes_after_its_last_words_and_wakes_when_asked() {
    let r = start(vars(&[])).await;
    let mut w = ws(r.ws, &keyed(), &[]).await.unwrap();
    next_text(&mut w).await;
    w.send(Message::text("wake")).await.unwrap();
    assert_eq!(next_text(&mut w).await, "woke");
    w.send(Message::text("close")).await.unwrap();
    assert_eq!(next_text(&mut w).await, "last words");
    match w.next().await.unwrap().unwrap() {
        Message::Close(Some(f)) => assert_eq!((f.code, f.reason.as_str()), (CloseCode::from(4000), "bye")),
        m => panic!("{m:?}"),
    }
    assert!(eventually(|| r.echo.ends.lock().unwrap().contains(&End::Handler(4000))).await);
    r.stop().await;
}

#[tokio::test]
async fn the_stop_closes_every_connection_with_1001() {
    let r = start(vars(&[("VRELAY_NET_SHUTDOWN_SECS", "3")])).await;
    let mut clients = Vec::new();
    for _ in 0..3 {
        let (mut s, _) = raw_ws(r.ws, b"", "").await;
        read_frame(&mut s).await.unwrap();
        clients.push(s);
    }
    let echo = r.echo.clone();
    let addr = r.ws;
    let readers: Vec<_> = clients
        .into_iter()
        .map(|mut s| {
            tokio::spawn(async move {
                let c = read_until_close(&mut s).await;
                // Answer as a client does.
                let _ = s.write_all(&masked(0x8, &1001u16.to_be_bytes())).await;
                c
            })
        })
        .collect();
    // The stop waits for the clients' closes, then ends: it does not hang.
    let snap = tokio::time::timeout(Duration::from_secs(30), r.stop()).await.expect("the stop ends");
    for rd in readers {
        assert_eq!(rd.await.unwrap(), Some((1001, "going away".into())));
    }
    assert_eq!(snap.closed_shutdown, 3);
    assert_eq!(snap.open, 0);
    assert_eq!(echo.ends.lock().unwrap().iter().filter(|e| **e == End::Shutdown).count(), 3);
    assert!(TcpStream::connect(addr).await.is_err(), "no more taken");
}
