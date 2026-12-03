// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The ways one client could make the sockets work or hold for nothing
//! (a security review): a frame never finished, the paths before the
//! gate, a trusted proxy that names no client.

mod common;

use std::time::Duration;

use common::*;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// The answer to `req` sent to `addr`: its status.
async fn status(addr: std::net::SocketAddr, req: &str) -> u16 {
    http(addr, req).await.0
}

#[tokio::test]
async fn a_frame_begun_and_not_finished_in_time_is_closed_too_slow() {
    let r = start(vars(&[("VRELAY_NET_FRAME_SECS", "1")])).await;
    let (mut s, code) = raw_ws(r.ws, b"", "").await;
    assert_eq!(code, 101);
    assert_eq!(read_frame(&mut s).await.unwrap().1, b"hello");
    // The head of a frame of 200 000 bytes and 10 of them; nothing more.
    let frame = masked(0x1, &vec![b'x'; 200_000]);
    s.write_all(&frame[..24]).await.unwrap();
    // Idle would close it in 300 s; the frame's own time ends it first.
    let close = tokio::time::timeout(Duration::from_secs(60), read_until_close(&mut s)).await.expect("closed long before it is idle");
    assert_eq!(close, Some((1008, "too slow".into())));
    assert!(eventually(|| r.handle.stats().closed_slow == 1).await);

    // A frame sent whole, however large, is no slow one.
    let (mut s, _) = raw_ws(r.ws, b"", "").await;
    assert_eq!(read_frame(&mut s).await.unwrap().1, b"hello");
    s.write_all(&frame).await.unwrap();
    assert_eq!(read_frame(&mut s).await.unwrap().1.len(), 200_000, "echoed");
    r.stop().await;
}

#[tokio::test]
async fn the_paths_before_the_gate_count_against_their_address() {
    let one_a_second = [("VRELAY_NET_IP_CONNECTS_PER_SEC", "1"), ("VRELAY_NET_IP_CONNECT_BURST", "1")];
    let open = "GET /.well-known/veydan-access/v1/me HTTP/1.1\r\nHost: x\r\nX-Real-IP: 203.0.113.5\r\n\r\n";
    // Behind the proxy of the kit (loopback, trusted): counted by the
    // address it names. A burst of one above the rate: two, then 503.
    let r = start(vars(&one_a_second)).await;
    assert_eq!(status(r.ws, open).await, 200);
    assert_eq!(status(r.ws, open).await, 200);
    assert_eq!(status(r.ws, open).await, 503, "the third within the second");
    assert_eq!(r.handle.stats().refused_ip_rate, 1);
    let other = open.replace("203.0.113.5", "203.0.113.6");
    assert_eq!(status(r.ws, &other).await, 200, "another address has its own");
    // The question of the media site at each write: counted at once, not by
    // its rate, so the uploads of a client do not spend its connections.
    let media = "GET /_access HTTP/1.1\r\nHost: x\r\nX-Real-IP: 203.0.113.8\r\n\r\n";
    for _ in 0..5 {
        assert_eq!(status(r.http, media).await, 200);
    }
    let (_w, code) = raw_ws(r.ws, b"", "X-Real-IP: 203.0.113.8\r\n").await;
    assert_eq!(code, 101, "its connections keep their turns");
    // The same on the HTTP side, and for the manifest.
    let manifest = "GET /manifest.json HTTP/1.1\r\nHost: x\r\nX-Real-IP: 203.0.113.7\r\n\r\n";
    let answers = [status(r.http, manifest).await, status(r.http, manifest).await, status(r.http, manifest).await];
    assert_eq!(answers, [200, 200, 503]);
    r.stop().await;

    // Facing the network itself, with the limits taken after the gate
    // (peers exempt): the open paths are counted all the same.
    let mut more = one_a_second.to_vec();
    more.extend([("VRELAY_GATE_TRUSTED_PROXIES", "10.255.255.254/32"), ("VRELAY_NET_IP_LIMITS_PEERS", "false")]);
    let r = start(vars(&more)).await;
    let bare = "GET /.well-known/veydan-access/v1/info HTTP/1.1\r\nHost: x\r\n\r\n";
    let answers = [status(r.ws, bare).await, status(r.ws, bare).await, status(r.ws, bare).await];
    assert_eq!(answers, [200, 200, 503]);
    r.stop().await;
}

#[tokio::test]
async fn a_trusted_proxy_that_names_no_client_is_not_let_through_the_limits() {
    // A header that does not read: refused, never taken for the proxy.
    let r = start(vars(&[])).await;
    let (_s, code) = raw_ws(r.ws, b"", "X-Real-IP: not an address\r\n").await;
    assert_eq!(code, 400);
    let bad = "GET /_access HTTP/1.1\r\nHost: x\r\nX-Real-IP: 999.1.1.1\r\n\r\n";
    assert_eq!(status(r.ws, bad).await, 400);
    assert!(r.echo.peers.lock().unwrap().is_empty());
    r.stop().await;

    // No header from loopback: a program of this machine (the probe, the
    // checks), counted by no limit as before.
    let r = start(vars(&[("VRELAY_NET_IP_MAX_CONNECTIONS", "1")])).await;
    let (_a, code_a) = raw_ws(r.ws, b"", "").await;
    let (_b, code_b) = raw_ws(r.ws, b"", "").await;
    assert_eq!((code_a, code_b), (101, 101));
    r.stop().await;

    // No header from a proxy elsewhere (a hub's PROXY header names a
    // trusted address, then nothing): one address, its limits hold.
    let r = start(vars(&[
        ("VRELAY_GATE_PROXY_PROTOCOL", "true"),
        ("VRELAY_GATE_TRUSTED_PROXIES", "127.0.0.1/32,198.51.100.0/24"),
        ("VRELAY_GATE_REAL_IP_HEADER", "CF-Connecting-IP"),
        ("VRELAY_NET_IP_MAX_CONNECTIONS", "1"),
    ]))
    .await;
    let hub = proxy_v2_from([198, 51, 100, 1]);
    let (_a, code_a) = raw_ws(r.ws, &hub, "").await;
    let (_b, code_b) = raw_ws(r.ws, &hub, "").await;
    assert_eq!((code_a, code_b), (101, 503), "the second of one address");
    // With the header the client is counted by its own address.
    let (_c, code_c) = raw_ws(r.ws, &hub, "CF-Connecting-IP: 203.0.113.20\r\n").await;
    assert_eq!(code_c, 101);
    r.stop().await;
}

#[tokio::test]
async fn one_address_cannot_take_every_turn_of_the_new_websockets() {
    // One turn a second, no burst; an address may hold one waiting.
    let r = start(vars(&[
        ("VRELAY_NET_UPGRADES_PER_SEC", "1"),
        ("VRELAY_NET_UPGRADE_BURST", "0"),
        ("VRELAY_NET_IP_UPGRADES_WAITING", "1"),
        ("VRELAY_NET_HANDSHAKE_SECS", "30"),
    ]))
    .await;
    let named = |ip: &str| format!("X-Real-IP: {ip}\r\n");
    let mut waiting = Vec::new();
    for _ in 0..2 {
        // Each waits for its turn: sent, not read yet.
        let mut s = TcpStream::connect(r.ws).await.unwrap();
        let req = format!(
            "GET /?key={APP_KEY} HTTP/1.1\r\nHost: relay.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n{}\r\n",
            named("203.0.113.30")
        );
        s.write_all(req.as_bytes()).await.unwrap();
        waiting.push(s);
    }
    assert!(eventually(|| r.handle.stats().upgrades_paced >= 1).await, "the first waits its turn");
    assert!(eventually(|| r.handle.stats().refused_busy == 1).await, "the second of the same address is refused");
    // Another address still gets a turn of its own.
    let (_s, code) = raw_ws(r.ws, b"", &named("203.0.113.31")).await;
    assert_eq!(code, 101);
    drop(waiting);
    r.stop().await;
}

/// The third security review (F-A): the /64s of one IPv6 /48 filled every
/// connection. The net holds `NET_IP6_NET_MAX_CONNECTIONS`; one more is
/// refused 503 as past the cap of an address, counted on its own; an
/// address of another /48 connects. Its count comes back to zero whatever
/// way a connection ends: thousands of them, each from a /64 of its own,
/// through every end the tests reach (a plain request before and behind
/// the gate, one the gate refuses, a WebSocket closed by the client, by
/// the handler, for a broken frame, dropped, a handshake refused), and
/// then exactly the cap is taken again (a leak here would refuse a whole
/// /48 for ever).
#[tokio::test]
async fn the_connections_of_one_ipv6_net_are_its_cap_and_come_back_on_every_end() {
    const CAP: usize = 64;
    let r = start(vars(&[
        ("VRELAY_NET_IP6_NET_MAX_CONNECTIONS", "64"),
        ("VRELAY_NET_IP_CONNECT_BURST", "1000"),
        ("VRELAY_NET_UPGRADES_PER_SEC", "1000000"),
        ("VRELAY_NET_UPGRADE_BURST", "1000000"),
    ]))
    .await;
    let named = |i: usize| format!("X-Real-IP: 2001:db8:77:{i:x}::1\r\n");
    let plain = |target: &str, i: usize| format!("GET {target} HTTP/1.1\r\nHost: relay.test\r\n{}\r\n", named(i));
    let mut ends = [0usize; 8];
    for i in 0..2_400 {
        let path = i % ends.len();
        match path {
            0 => assert_eq!(status(r.ws, &plain("/manifest.json", i)).await, 200, "before the gate"),
            1 => assert_eq!(status(r.ws, &plain(&format!("/x?key={APP_KEY}"), i)).await, 200, "behind the gate"),
            2 => assert_eq!(status(r.ws, &plain("/x", i)).await, 401, "no key"),
            3 => {
                let (mut s, code) = raw_ws(r.ws, b"", &named(i)).await;
                assert_eq!(code, 101);
                s.write_all(&masked(0x8, &1000u16.to_be_bytes())).await.unwrap();
                assert_eq!(read_until_close(&mut s).await.map(|c| c.0), Some(1000), "closed by the client");
            }
            4 => {
                let (mut s, code) = raw_ws(r.ws, b"", &named(i)).await;
                assert_eq!(code, 101);
                assert_eq!(read_frame(&mut s).await.unwrap().1, b"hello");
                s.write_all(&masked(0x1, b"close")).await.unwrap();
                assert_eq!(read_until_close(&mut s).await, Some((4000, "bye".into())), "closed by the handler");
            }
            5 => {
                let (mut s, code) = raw_ws(r.ws, b"", &named(i)).await;
                assert_eq!(code, 101);
                // Not masked: a broken frame.
                s.write_all(&[0x81, 0x02, b'h', b'i']).await.unwrap();
                assert_eq!(read_until_close(&mut s).await.map(|c| c.0), Some(1002));
            }
            6 => {
                let (s, code) = raw_ws(r.ws, b"", &named(i)).await;
                assert_eq!(code, 101);
                drop(s);
            }
            _ => {
                let req = format!(
                    "GET /?key={APP_KEY} HTTP/1.1\r\nHost: relay.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                     Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 12\r\n{}\r\n",
                    named(i)
                );
                assert_eq!(status(r.ws, &req).await, 426, "a handshake refused after the count");
            }
        }
        ends[path] += 1;
    }
    assert!(ends.iter().all(|n| *n == 300), "{ends:?}");
    assert!(eventually(|| r.handle.stats().open == 0).await, "every socket ended");
    assert_eq!(r.handle.stats().refused_net_connections, 0, "none refused while they came one by one");

    // Exactly the cap again, each from a /64 of its own: nothing was left.
    let mut held = Vec::new();
    for i in 0..CAP {
        let (mut s, code) = raw_ws(r.ws, b"", &format!("X-Real-IP: 2001:db8:77:{:x}::9\r\n", 0x8000 + i)).await;
        assert_eq!(code, 101, "connection {i} of the cap");
        assert_eq!(read_frame(&mut s).await.unwrap().1, b"hello");
        held.push(s);
    }
    let (_s, code) = raw_ws(r.ws, b"", "X-Real-IP: 2001:db8:77:ffff::1\r\n").await;
    assert_eq!(code, 503, "one more of the /48: refused as the cap of an address is");
    assert_eq!(r.handle.stats().refused_net_connections, 1);
    assert_eq!(r.handle.stats().refused_ip_connections, 0);
    let (_o, code) = raw_ws(r.ws, b"", "X-Real-IP: 2001:db8:78::1\r\n").await;
    assert_eq!(code, 101, "another /48 connects");
    let (_v4, code) = raw_ws(r.ws, b"", "X-Real-IP: 203.0.113.40\r\n").await;
    assert_eq!(code, 101, "IPv4 has no net");
    drop(held);
    assert!(eventually(|| r.handle.stats().open == 2).await, "the other /48 and the IPv4 one");
    let (_s, code) = raw_ws(r.ws, b"", "X-Real-IP: 2001:db8:77:ffff::1\r\n").await;
    assert_eq!(code, 101, "room again in the /48");
    r.stop().await;
}

/// A PROXY v2 header of TCP over IPv4 from `src`.
fn proxy_v2_from(src: [u8; 4]) -> Vec<u8> {
    let mut h = b"\r\n\r\n\0\r\nQUIT\n".to_vec();
    h.extend_from_slice(&[0x21, 0x11, 0, 12]);
    h.extend_from_slice(&src);
    h.extend_from_slice(&[127, 0, 0, 1, 0x1f, 0x90, 0x01, 0xbb]);
    h
}
