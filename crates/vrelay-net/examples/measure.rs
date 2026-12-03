// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The measurement of the sockets: memory per idle connection, CPU per
//! frame in and out, the rate of accepts. Two processes, so that the
//! client's memory is not counted:
//!
//! ```text
//! cargo run --release -p vrelay-net --example measure -- server 127.0.0.1:9100 [tls]
//! cargo run --release -p vrelay-net --example measure -- client 127.0.0.1:9100 <conns> [tls]
//! ```
//!
//! The server answers `!stats` (its RSS, its CPU time, its open sockets),
//! `!sync` (`ok`, once all before it is done), echoes a frame that starts
//! with `e` and drops any other. Any server that speaks this (the
//! tungstenite and fastwebsockets ones of the comparison did) is measured
//! by the same client. With `tls` the server writes its certificate to
//! `$TMPDIR/vrelay-measure-cert.der` and the client trusts it.
//!
//! The client opens `<conns>` idle connections from 127.0.0.1-16 (a source
//! address has ~28 000 ports), then 100 busy ones that send 20 000 frames
//! of 1500 bytes each, dropped, then echoed.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use vrelay_config::{Config, Live};
use vrelay_net::{End, Flow, Handler, NoHttp, Options, Outbound, Peer, Server};

const KEY: &str = "measure-key";
const FRAME: usize = 1500;

fn cert_path() -> std::path::PathBuf {
    std::env::temp_dir().join("vrelay-measure-cert.der")
}

/// RSS in KiB and CPU time (user + system) in microseconds of this process.
pub fn usage() -> (u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let rss = status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let us = |t: libc::timeval| t.tv_sec as u64 * 1_000_000 + t.tv_usec as u64;
    (rss, us(ru.ru_utime) + us(ru.ru_stime))
}

struct Bench {
    open: std::sync::atomic::AtomicU64,
}

impl Handler for Bench {
    type Conn = Outbound;
    fn open(&self, _peer: &Peer, out: Outbound) -> Outbound {
        self.open.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        out
    }
    async fn frame(&self, out: &mut Outbound, text: Bytes) -> Flow {
        match text.first() {
            Some(b'!') if &text[..] == b"!stats" => {
                let (rss, cpu) = usage();
                let open = self.open.load(std::sync::atomic::Ordering::Relaxed);
                let _ = out.send(Bytes::from(format!("{{\"rss_kb\":{rss},\"cpu_us\":{cpu},\"open\":{open}}}"))).await;
            }
            Some(b'!') => {
                let _ = out.send(Bytes::from_static(b"ok")).await;
            }
            Some(b'e') => {
                let _ = out.send(text).await;
            }
            _ => {}
        }
        Flow::Continue
    }
    fn binary(&self, _out: &mut Outbound) -> Flow {
        Flow::Continue
    }
    async fn wake(&self, _out: &mut Outbound) -> Flow {
        Flow::Continue
    }
    fn closed(&self, _out: Outbound, _end: End) {
        self.open.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

async fn server(addr: SocketAddr, tls: bool) {
    let d = std::env::temp_dir().join(format!("vrelay-measure-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("app.key"), KEY).unwrap();
    let mut vars: Vec<(String, String)> = vec![
        ("VRELAY_ENV_FILE".into(), d.join("none.env").display().to_string()),
        ("VRELAY_NET_LISTEN".into(), addr.to_string()),
        ("VRELAY_NET_HTTP_LISTEN".into(), "127.0.0.2:0".into()),
        ("VRELAY_GATE_APP_KEY_FILE".into(), d.join("app.key").display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS".into(), "measure".into()),
        // Loopback is a trusted proxy: no limits of an address.
        ("VRELAY_GATE_TRUSTED_PROXIES".into(), "127.0.0.0/8".into()),
        ("VRELAY_NET_MAX_CONNECTIONS".into(), "2000000".into()),
        ("VRELAY_NET_PING_SECS".into(), "3000".into()),
        ("VRELAY_NET_IDLE_SECS".into(), "3600".into()),
        ("VRELAY_NET_HANDSHAKE_SECS".into(), "120".into()),
    ];
    if tls {
        let ck = rcgen::generate_simple_self_signed(vec!["measure".to_string()]).unwrap();
        std::fs::write(d.join("cert.pem"), ck.cert.pem()).unwrap();
        std::fs::write(d.join("key.pem"), ck.signing_key.serialize_pem()).unwrap();
        std::fs::write(cert_path(), ck.cert.der()).unwrap();
        vars.push(("VRELAY_TLS_MODE".into(), "files".into()));
        vars.push(("VRELAY_TLS_CERT_FILE".into(), d.join("cert.pem").display().to_string()));
        vars.push(("VRELAY_TLS_KEY_FILE".into(), d.join("key.pem").display().to_string()));
    }
    let live = Arc::new(Live::new(Config::load_from(vars).unwrap_or_else(|p| panic!("{p}"))));
    let bench = Arc::new(Bench { open: Default::default() });
    let s = Server::bind(live, bench, Arc::new(NoHttp), Options::default()).await.unwrap();
    println!("listening {:?} tls={tls}", s.ws_addrs());
    s.run(std::future::pending()).await;
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Stream for T {}
type Conn = Box<dyn Stream>;

struct Dial {
    addr: SocketAddr,
    tls: Option<tokio_rustls::TlsConnector>,
}

impl Dial {
    async fn tcp(&self, i: usize) -> std::io::Result<TcpStream> {
        let src: SocketAddr = format!("127.0.0.{}:0", 1 + i % 16).parse().unwrap();
        let s = TcpSocket::new_v4()?;
        s.bind(src)?;
        s.connect(self.addr).await
    }

    async fn ws(&self, i: usize) -> std::io::Result<Conn> {
        let tcp = self.tcp(i).await?;
        tcp.set_nodelay(true)?;
        let mut s: Conn = match &self.tls {
            None => Box::new(tcp),
            Some(c) => {
                let name = rustls::pki_types::ServerName::try_from("measure").unwrap();
                Box::new(c.connect(name, tcp).await?)
            }
        };
        let req = format!(
            "GET /?key={KEY} HTTP/1.1\r\nHost: measure\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        s.write_all(req.as_bytes()).await?;
        s.flush().await?;
        let mut head = Vec::new();
        let mut b = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if s.read(&mut b).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            head.push(b[0]);
        }
        if !head.starts_with(b"HTTP/1.1 101") {
            return Err(std::io::Error::other(String::from_utf8_lossy(&head).into_owned()));
        }
        Ok(s)
    }
}

fn masked(payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0x81];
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
    let mask = [0x5a, 0x17, 0xc3, 0x81];
    f.extend_from_slice(&mask);
    f.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    f
}

/// The payload of the next text frame, pings and pongs skipped.
async fn read_text<S: AsyncRead + Unpin>(s: &mut S) -> std::io::Result<Vec<u8>> {
    loop {
        let mut h = [0u8; 2];
        s.read_exact(&mut h).await?;
        let mut len = u64::from(h[1] & 0x7F);
        if len == 126 {
            let mut b = [0u8; 2];
            s.read_exact(&mut b).await?;
            len = u64::from(u16::from_be_bytes(b));
        } else if len == 127 {
            let mut b = [0u8; 8];
            s.read_exact(&mut b).await?;
            len = u64::from_be_bytes(b);
        }
        let mut p = vec![0u8; len as usize];
        s.read_exact(&mut p).await?;
        if h[0] & 0x0F == 0x1 {
            return Ok(p);
        }
    }
}

async fn stats(c: &mut Conn) -> (u64, u64, u64) {
    c.write_all(&masked(b"!stats")).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&read_text(c).await.unwrap()).unwrap();
    let n = |k: &str| v[k].as_u64().unwrap_or(0);
    (n("rss_kb"), n("cpu_us"), n("open"))
}

async fn client(addr: SocketAddr, conns: usize, tls: bool) {
    let tls = tls.then(|| {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(rustls::pki_types::CertificateDer::from(std::fs::read(cert_path()).unwrap())).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let c = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tokio_rustls::TlsConnector::from(Arc::new(c))
    });
    let dial = Arc::new(Dial { addr, tls });
    let mut control = dial.ws(0).await.unwrap();
    let (rss0, _, _) = stats(&mut control).await;

    // Idle connections, 1000 handshakes at a time.
    let started = Instant::now();
    let mut idle: Vec<Conn> = Vec::with_capacity(conns);
    let mut next = 0;
    while idle.len() < conns {
        let batch: Vec<_> = (next..(next + 1000).min(conns))
            .map(|i| {
                let d = dial.clone();
                tokio::spawn(async move { d.ws(i + 1).await })
            })
            .collect();
        next += batch.len();
        for b in batch {
            match b.await.unwrap() {
                Ok(c) => idle.push(c),
                Err(e) => {
                    eprintln!("connection {}: {e}", idle.len());
                    return;
                }
            }
        }
        if next >= conns {
            break;
        }
    }
    let took = started.elapsed();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (rss1, _, open) = stats(&mut control).await;
    let per = (rss1.saturating_sub(rss0)) as f64 * 1024.0 / conns as f64;
    println!(
        "idle: {conns} connections (server counts {open}) in {:.2} s = {:.0}/s; RSS {rss0} KiB -> {rss1} KiB: {:.0} bytes a connection",
        took.as_secs_f64(),
        conns as f64 / took.as_secs_f64(),
        per
    );

    // Busy: 100 connections, 20 000 frames each; dropped, then echoed.
    let busy_n = 100;
    let frames = 20_000;
    let mut busy = Vec::new();
    for i in 0..busy_n {
        busy.push(dial.ws(conns + 1 + i).await.unwrap());
    }
    let mut drop_frame = vec![b'd'; FRAME];
    drop_frame[1] = b'x';
    let echo_frame = {
        let mut f = vec![b'x'; FRAME];
        f[0] = b'e';
        f
    };
    for (what, payload) in [("in", drop_frame), ("echo", echo_frame)] {
        let wire = Arc::new(masked(&payload));
        let (_, cpu0, _) = stats(&mut control).await;
        let t = Instant::now();
        let tasks: Vec<_> = busy
            .drain(..)
            .map(|c| {
                let wire = wire.clone();
                tokio::spawn(async move {
                    let (mut r, mut w) = tokio::io::split(c);
                    let echo = what == "echo";
                    let reader = tokio::spawn(async move {
                        if echo {
                            for _ in 0..frames {
                                read_text(&mut r).await.unwrap();
                            }
                        }
                        let ok = read_text(&mut r).await.unwrap();
                        assert_eq!(ok, b"ok");
                        r
                    });
                    let mut batch = Vec::with_capacity(wire.len() * 32);
                    for i in 0..frames {
                        batch.extend_from_slice(&wire);
                        if (i + 1) % 32 == 0 {
                            w.write_all(&batch).await.unwrap();
                            batch.clear();
                        }
                    }
                    batch.extend_from_slice(&masked(b"!sync"));
                    w.write_all(&batch).await.unwrap();
                    let r = reader.await.unwrap();
                    r.unsplit(w)
                })
            })
            .collect();
        for t in tasks {
            busy.push(t.await.unwrap());
        }
        let wall = t.elapsed();
        let (_, cpu1, _) = stats(&mut control).await;
        let n = (busy_n * frames) as f64;
        println!(
            "{what}: {} frames of {FRAME} bytes in {:.2} s ({:.0} frames/s); server CPU {:.0} ms = {:.2} us a frame",
            n,
            wall.as_secs_f64(),
            n / wall.as_secs_f64(),
            (cpu1 - cpu0) as f64 / 1000.0,
            (cpu1 - cpu0) as f64 / n
        );
    }
    drop(idle);
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let tls = args.iter().any(|a| a == "tls");
    match args.get(1).map(String::as_str) {
        Some("server") => server(args[2].parse().unwrap(), tls).await,
        Some("client") => client(args[2].parse().unwrap(), args[3].parse().unwrap(), tls).await,
        _ => eprintln!("measure server <addr> [tls] | measure client <addr> <conns> [tls]"),
    }
}
