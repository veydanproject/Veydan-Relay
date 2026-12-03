// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What the tests share: settings in a directory of their own, an echo
//! handler, an HTTP side that tells what it was asked, and clients (a raw
//! one and tungstenite's).

#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::WebSocketStream;
use vrelay_config::{Config, Live};
use vrelay_net::{End, Flow, Handle, Handler, Http, HttpReq, HttpResp, Options, Outbound, Peer, SendError, Server, Snapshot};

pub const APP_KEY: &str = "app-key-of-the-tests";
pub const PEER_KEY: &str = "peer-key-of-the-tests";

static SEQ: AtomicUsize = AtomicUsize::new(0);

/// A directory of a test's own, removed by nobody: the temp dir is.
pub fn dir() -> PathBuf {
    let d = std::env::temp_dir().join(format!("vrelay-net-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// The settings of a test: loopback, port 0, the two keys; `more` on top.
pub fn vars(more: &[(&str, &str)]) -> Vec<(String, String)> {
    let d = dir();
    std::fs::write(d.join("app.key"), APP_KEY).unwrap();
    std::fs::write(d.join("peer.key"), PEER_KEY).unwrap();
    let mut v: Vec<(String, String)> = vec![
        ("VRELAY_ENV_FILE".into(), d.join("none.env").display().to_string()),
        ("VRELAY_NET_LISTEN".into(), "127.0.0.1:0".into()),
        ("VRELAY_NET_HTTP_LISTEN".into(), "127.0.0.2:0".into()),
        ("VRELAY_GATE_APP_KEY_FILE".into(), d.join("app.key").display().to_string()),
        ("VRELAY_GATE_PEER_KEY_FILE".into(), d.join("peer.key").display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS".into(), "relay.test".into()),
    ];
    for (k, val) in more {
        v.retain(|(n, _)| n != k);
        v.push((k.to_string(), val.to_string()));
    }
    v
}

/// What the echo handler saw.
#[derive(Default)]
pub struct Echo {
    pub peers: Mutex<Vec<Peer>>,
    pub ends: Mutex<Vec<End>>,
    pub flood: Mutex<Option<SendError>>,
}

pub struct EchoConn {
    out: Outbound,
    peer: Peer,
}

impl Handler for Echo {
    type Conn = EchoConn;

    fn open(&self, peer: &Peer, out: Outbound) -> EchoConn {
        self.peers.lock().unwrap().push(peer.clone());
        out.try_send(Bytes::from_static(b"hello")).unwrap();
        EchoConn { out, peer: peer.clone() }
    }

    async fn frame(&self, c: &mut EchoConn, text: Bytes) -> Flow {
        match &text[..] {
            b"close" => {
                let _ = c.out.send(Bytes::from_static(b"last words")).await;
                return Flow::close(4000, "bye");
            }
            b"role" => {
                let _ = c.out.send(Bytes::from(format!("{:?}", c.peer.role))).await;
            }
            b"addr" => {
                let _ = c.out.send(Bytes::from(c.peer.addr.to_string())).await;
            }
            b"wake" => c.out.wake_after(Duration::from_millis(50)),
            // A large stored answer: 400 frames of 60 000 bytes, each sent
            // as the relay sends one (waiting for room), counted as taken.
            b"answers" => {
                let big = Bytes::from(vec![b'x'; 60_000]);
                for _ in 0..400 {
                    if c.out.send(big.clone()).await.is_err() {
                        break;
                    }
                    ANSWERED.fetch_add(big.len(), Ordering::SeqCst);
                }
            }
            b"flood" => {
                let out = c.out.clone();
                let big = Bytes::from(vec![b'x'; 60_000]);
                tokio::spawn(async move {
                    let err = loop {
                        if let Err(e) = out.try_send(big.clone()) {
                            break e;
                        }
                        tokio::task::yield_now().await;
                    };
                    // Kept by the test through the handler.
                    FLOOD.lock().unwrap().replace(err);
                });
            }
            _ => {
                let _ = c.out.send(text).await;
            }
        }
        Flow::Continue
    }

    fn binary(&self, c: &mut EchoConn) -> Flow {
        let _ = c.out.try_send(Bytes::from_static(b"binary"));
        Flow::Continue
    }

    async fn wake(&self, c: &mut EchoConn) -> Flow {
        let _ = c.out.send(Bytes::from_static(b"woke")).await;
        Flow::Continue
    }

    fn closed(&self, _c: EchoConn, end: End) {
        self.ends.lock().unwrap().push(end);
    }
}

/// The error the flood ended with (one test floods).
pub static FLOOD: Mutex<Option<SendError>> = Mutex::new(None);

/// The bytes of the answers `answers` got queued (one test asks it).
pub static ANSWERED: AtomicUsize = AtomicUsize::new(0);

/// An HTTP side that answers what it was asked.
pub struct Api;

impl Http for Api {
    async fn http(&self, req: HttpReq) -> HttpResp {
        let body = format!(
            "{{\"method\":\"{}\",\"path\":\"{}\",\"role\":\"{:?}\",\"addr\":\"{}\",\"body\":{}}}",
            req.method,
            req.path,
            req.role,
            req.addr,
            req.body.len()
        );
        HttpResp::json(200, body)
    }
}

pub struct Running {
    pub ws: SocketAddr,
    pub http: SocketAddr,
    pub handle: Handle,
    pub echo: Arc<Echo>,
    pub live: Arc<Live>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<Snapshot>>,
}

impl Running {
    /// Stops the server; the counters at the end.
    pub async fn stop(mut self) -> Snapshot {
        let _ = self.stop.take().unwrap().send(());
        self.task.take().unwrap().await.unwrap()
    }
}

pub async fn start(vars: Vec<(String, String)>) -> Running {
    let config = Config::load_from(vars).unwrap_or_else(|p| panic!("{p}"));
    let live = Arc::new(Live::new(config));
    let echo = Arc::new(Echo::default());
    let server = Server::bind(live.clone(), echo.clone(), Arc::new(Api), Options::default()).await.unwrap();
    let ws = server.ws_addrs()[0];
    let http = server.http_addr().unwrap();
    let handle = server.handle();
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = rx.await;
    }));
    Running { ws, http, handle, echo, live, stop: Some(tx), task: Some(task) }
}

pub type Ws = WebSocketStream<TcpStream>;

/// tungstenite's client: `target` is the path and query.
pub async fn ws(addr: SocketAddr, target: &str, headers: &[(&str, &str)]) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let tcp = TcpStream::connect(addr).await?;
    let mut req = format!("ws://{addr}{target}").into_client_request()?;
    for (k, v) in headers {
        let name = tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(k.as_bytes()).unwrap();
        req.headers_mut().insert(name, v.parse().unwrap());
    }
    tokio_tungstenite::client_async(req, tcp).await.map(|(w, _)| w)
}

pub fn keyed() -> String {
    format!("/?key={APP_KEY}")
}

/// One request of plain HTTP; the status, the head and the body.
pub async fn http(addr: SocketAddr, req: &str) -> (u16, String, Vec<u8>) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut all = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut all)).await;
    split_response(&all)
}

pub fn split_response(all: &[u8]) -> (u16, String, Vec<u8>) {
    let end = all.windows(4).position(|w| w == b"\r\n\r\n").map_or(all.len(), |p| p + 4);
    let head = String::from_utf8_lossy(&all[..end]).into_owned();
    let status = head.split(' ').nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    (status, head, all[end.min(all.len())..].to_vec())
}

/// The raw handshake of a WebSocket, after `pre` (a PROXY header).
pub async fn raw_ws(addr: SocketAddr, pre: &[u8], extra_headers: &str) -> (TcpStream, u16) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /?key={APP_KEY} HTTP/1.1\r\nHost: relay.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n{extra_headers}\r\n"
    );
    let mut bytes = pre.to_vec();
    bytes.extend_from_slice(req.as_bytes());
    s.write_all(&bytes).await.unwrap();
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match s.read(&mut b).await {
            Ok(1) => head.push(b[0]),
            _ => break,
        }
    }
    let status = split_response(&head).0;
    (s, status)
}

/// A client's frame: masked.
pub fn masked(op: u8, payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0x80 | op];
    let len = payload.len();
    if len < 126 {
        f.push(0x80 | len as u8);
    } else if len <= 0xFFFF {
        f.push(0x80 | 126);
        f.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        f.push(0x80 | 127);
        f.extend_from_slice(&(len as u64).to_be_bytes());
    }
    let mask = [0x11, 0x22, 0x33, 0x44];
    f.extend_from_slice(&mask);
    f.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    f
}

/// A server's frame, read raw: the opcode and the payload; `None` at the end.
pub async fn read_frame(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut h = [0u8; 2];
    s.read_exact(&mut h).await.ok()?;
    let mut len = u64::from(h[1] & 0x7F);
    if len == 126 {
        let mut b = [0u8; 2];
        s.read_exact(&mut b).await.ok()?;
        len = u64::from(u16::from_be_bytes(b));
    } else if len == 127 {
        let mut b = [0u8; 8];
        s.read_exact(&mut b).await.ok()?;
        len = u64::from_be_bytes(b);
    }
    let mut p = vec![0u8; len as usize];
    s.read_exact(&mut p).await.ok()?;
    Some((h[0] & 0x0F, p))
}

/// Reads frames until a close one; its code and reason.
pub async fn read_until_close(s: &mut TcpStream) -> Option<(u16, String)> {
    loop {
        let (op, p) = read_frame(s).await?;
        if op == 0x8 {
            let code = u16::from_be_bytes([p[0], p[1]]);
            return Some((code, String::from_utf8_lossy(&p[2..]).into_owned()));
        }
    }
}

/// Waits until `f` is true, 5 s at most.
pub async fn eventually(mut f: impl FnMut() -> bool) -> bool {
    for _ in 0..500 {
        if f() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}
