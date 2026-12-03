// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The live side of the bus on NATS: one connection of its own that holds
//! every live subscription of a relay.
//!
//! The client of NATS gives each subscription a channel of its own, about
//! 5 KB, and a relay listens on hundreds of thousands of keys. Here a key
//! is its subject and a number (the `sid` of the protocol), and every
//! message of every subscription is read by one task, which hands each
//! event on once. The plain protocol of NATS, the part a subscriber needs:
//! `INFO`, `CONNECT`, `SUB`, `UNSUB`, `PING`/`PONG`, `MSG`/`HMSG`, `-ERR`.
//!
//! - `listen` returns when the server has the subscriptions (a `PING`
//!   after them answered), so an event published after it is heard;
//!   `unlisten` takes effect at once here: a message of a subscription no
//!   longer held is dropped, whatever the server sends after.
//! - A lost connection is made again with every subscription, and
//!   [`Gaps::reconnects`] grows (what was published meanwhile is not
//!   heard). A ping goes every `BUS_PING_SECS`; one unanswered by the next
//!   is a lost connection.
//! - Plain TCP, with no password, a name and a password, or a .creds file
//!   (its JWT, and the nonce signed with its seed). A server that asks TLS
//!   is refused here: the bus then subscribes through the client of NATS
//!   (`NatsBus`), as before.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use base64::Engine;
use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::warn;
use vrelay_proto::Event;

use crate::dedup::Seen;
use crate::regions::{BeatId, RegionWatch};
use crate::{BusError, Gaps, Settings};

/// The subscriptions held: by subject, and by sid for the messages.
#[derive(Default)]
struct Subs {
    by_subject: HashMap<Arc<str>, u64>,
    by_sid: HashMap<u64, Arc<str>>,
}

enum Cmd {
    /// Lines of the protocol to send.
    Write(Vec<u8>),
    /// Told when the server has read everything before.
    Flush(oneshot::Sender<bool>),
    /// Where the events go.
    Out(mpsc::Sender<Arc<Event>>),
    /// These sids are the beats of regions (by name), told to the watch.
    Beats(HashMap<u64, Arc<str>>, Arc<RegionWatch>),
}

/// The live connection of a relay.
pub(crate) struct LiveConn {
    subs: Arc<Mutex<Subs>>,
    next_sid: AtomicU64,
    cmds: mpsc::UnboundedSender<Cmd>,
}

fn other(e: impl std::fmt::Display) -> BusError {
    BusError::Other(e.to_string())
}

fn lock(m: &Mutex<Subs>) -> std::sync::MutexGuard<'_, Subs> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl LiveConn {
    /// Connects to the servers of `s` (`Err` when none takes this client,
    /// as one that asks TLS), then keeps the connection for ever.
    pub(crate) async fn connect(s: Arc<Settings>, gaps: Arc<watch::Sender<Gaps>>) -> Result<LiveConn, BusError> {
        let auth = Auth::of(&s)?;
        let first = dial_any(&s, &auth).await?;
        let subs = Arc::new(Mutex::new(Subs::default()));
        let (cmds, rx) = mpsc::unbounded_channel();
        let seen = Seen::new(s.dedup_window, s.queue_events);
        tokio::spawn(run(first, rx, subs.clone(), s, auth, gaps, seen));
        Ok(LiveConn { subs, next_sid: AtomicU64::new(1), cmds })
    }

    fn send(&self, cmd: Cmd) -> Result<(), BusError> {
        self.cmds.send(cmd).map_err(|_| BusError::Other("the live side of the bus is stopped".into()))
    }

    /// Subscribes to the subjects not held yet; returns when the server
    /// has them (or at once while the connection is lost: they are sent
    /// when it is back).
    pub(crate) async fn listen(&self, subjects: impl IntoIterator<Item = String>) -> Result<(), BusError> {
        let mut lines = Vec::new();
        {
            let mut subs = lock(&self.subs);
            for subject in subjects {
                if subs.by_subject.contains_key(subject.as_str()) {
                    continue;
                }
                let sid = self.next_sid.fetch_add(1, Ordering::Relaxed);
                push_sub(&mut lines, &subject, sid);
                let subject: Arc<str> = subject.into();
                subs.by_subject.insert(subject.clone(), sid);
                subs.by_sid.insert(sid, subject);
            }
        }
        if lines.is_empty() {
            return Ok(());
        }
        self.send(Cmd::Write(lines))?;
        let (tx, rx) = oneshot::channel();
        self.send(Cmd::Flush(tx))?;
        rx.await.map(|_| ()).map_err(|_| BusError::Other("the live side of the bus is stopped".into()))
    }

    /// Lets go of the subjects: nothing of them is handed on from now.
    pub(crate) fn unlisten<'a>(&self, subjects: impl IntoIterator<Item = &'a str>) -> Result<(), BusError> {
        let mut lines = Vec::new();
        {
            let mut subs = lock(&self.subs);
            for subject in subjects {
                if let Some(sid) = subs.by_subject.remove(subject) {
                    subs.by_sid.remove(&sid);
                    lines.extend_from_slice(format!("UNSUB {sid}\r\n").as_bytes());
                }
            }
        }
        if lines.is_empty() {
            return Ok(());
        }
        self.send(Cmd::Write(lines))
    }

    /// The events from now go to `tx`.
    pub(crate) fn out(&self, tx: mpsc::Sender<Arc<Event>>) -> Result<(), BusError> {
        self.send(Cmd::Out(tx))
    }

    /// Hears the beats of regions (`(subject, region)`), told to `watch`,
    /// and tells it when the connection is lost and back. Returns when the
    /// server has the subscriptions, as `listen`.
    pub(crate) async fn hear_beats(&self, beats: Vec<(String, String)>, watch: Arc<RegionWatch>) -> Result<(), BusError> {
        let mut lines = Vec::new();
        let mut sids = HashMap::new();
        {
            let mut subs = lock(&self.subs);
            for (subject, region) in beats {
                if subs.by_subject.contains_key(subject.as_str()) {
                    continue;
                }
                let sid = self.next_sid.fetch_add(1, Ordering::Relaxed);
                push_sub(&mut lines, &subject, sid);
                let subject: Arc<str> = subject.into();
                subs.by_subject.insert(subject.clone(), sid);
                subs.by_sid.insert(sid, subject);
                sids.insert(sid, region.into());
            }
        }
        // The task knows the sids before their first message can come.
        self.send(Cmd::Beats(sids, watch))?;
        self.send(Cmd::Write(lines))?;
        let (tx, rx) = oneshot::channel();
        self.send(Cmd::Flush(tx))?;
        rx.await.map(|_| ()).map_err(|_| BusError::Other("the live side of the bus is stopped".into()))
    }
}

fn push_sub(out: &mut Vec<u8>, subject: &str, sid: u64) {
    out.extend_from_slice(b"SUB ");
    out.extend_from_slice(subject.as_bytes());
    out.extend_from_slice(format!(" {sid}\r\n").as_bytes());
}

/// How this client signs in.
#[derive(Clone)]
enum Auth {
    None,
    Password { user: String, pass: String },
    /// The JWT of a .creds file and the seed that signs the nonce.
    Creds { jwt: String, seed: String },
}

impl Auth {
    fn of(s: &Settings) -> Result<Auth, BusError> {
        match (&s.credentials, &s.password) {
            (Some(c), _) => {
                let text = c.expose();
                let after = |mark: &str| {
                    let mut lines = text.lines().skip_while(|l| !l.contains(mark));
                    lines.next()?;
                    lines.map(str::trim).find(|l| !l.is_empty()).map(str::to_string)
                };
                match (after("BEGIN NATS USER JWT"), after("BEGIN USER NKEY SEED")) {
                    (Some(jwt), Some(seed)) => Ok(Auth::Creds { jwt, seed }),
                    _ => Err(BusError::Other("the credentials of NATS: not a .creds file".into())),
                }
            }
            (None, Some(p)) => Ok(Auth::Password { user: s.username.clone(), pass: p.expose().to_string() }),
            (None, None) => Ok(Auth::None),
        }
    }

    /// The `CONNECT` of the protocol for a server that gave `nonce`.
    fn connect_line(&self, nonce: Option<&str>) -> Result<Vec<u8>, BusError> {
        let mut o = serde_json::json!({
            "verbose": false, "pedantic": false, "tls_required": false, "name": "vrelay-live", "lang": "rust",
            "version": env!("CARGO_PKG_VERSION"), "protocol": 1, "echo": true, "headers": true, "no_responders": false,
        });
        match self {
            Auth::None => {}
            Auth::Password { user, pass } => {
                o["user"] = user.as_str().into();
                o["pass"] = pass.as_str().into();
            }
            Auth::Creds { jwt, seed } => {
                let kp = nkeys::KeyPair::from_seed(seed).map_err(|e| BusError::Other(format!("the seed of the credentials: {e}")))?;
                let sig = kp.sign(nonce.unwrap_or_default().as_bytes()).map_err(other)?;
                o["jwt"] = jwt.as_str().into();
                o["sig"] = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig).into();
            }
        }
        let mut line = b"CONNECT ".to_vec();
        line.extend_from_slice(o.to_string().as_bytes());
        line.extend_from_slice(b"\r\nPING\r\n");
        Ok(line)
    }
}

/// A connection made and signed in, and what it had read past the `PONG`.
struct Conn {
    tcp: TcpStream,
    rbuf: BytesMut,
}

/// The address of a server URL: `nats://host:port`, `host:port`, `host`.
fn address(url: &str) -> Result<String, BusError> {
    let rest = match url.split_once("://") {
        Some(("nats", rest)) => rest,
        Some((scheme, _)) => return Err(BusError::Other(format!("{scheme}:// is not for the live connection"))),
        None => url,
    };
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h).trim_end_matches('/');
    let has_port = host.rsplit_once(':').is_some_and(|(_, p)| p.parse::<u16>().is_ok()) && !host.ends_with(']');
    // The port of NATS when none is given.
    Ok(if has_port { host.to_string() } else { format!("{host}:4222") })
}

/// The longest line of the protocol taken (`INFO` of a large cluster with
/// its addresses, `MSG` with the longest subject): longer is a broken
/// connection, never a buffer that grows.
pub(crate) const MAX_CONTROL_LINE: usize = 64 * 1024;

/// The room of a read of the live connection: a buffer grows by this, not
/// by what a line announces.
const READ_ROOM: usize = 64 * 1024;

/// Where the next `\r\n` of `buf` is, looked for from `from` (the bytes
/// before were looked at already: one look a byte, not one a read).
fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    let from = from.saturating_sub(1).min(buf.len());
    buf[from..].windows(2).position(|w| w == b"\r\n").map(|i| from + i)
}

/// Reads up to the end of a line into `buf`; the line without its `\r\n`.
async fn read_line(tcp: &mut TcpStream, buf: &mut BytesMut) -> Result<String, BusError> {
    let mut scanned = 0;
    loop {
        if let Some(i) = find_crlf(buf, scanned) {
            let line = buf.split_to(i + 2);
            return Ok(String::from_utf8_lossy(&line[..i]).into_owned());
        }
        scanned = buf.len();
        if buf.len() > MAX_CONTROL_LINE {
            return Err(BusError::Other("a line of NATS longer than MAX_CONTROL_LINE".into()));
        }
        buf.reserve(4096);
        if tcp.read_buf(buf).await.map_err(|e| BusError::Unavailable(e.to_string()))? == 0 {
            return Err(BusError::Unavailable("NATS closed the connection".into()));
        }
    }
}

async fn dial(url: &str, s: &Settings, auth: &Auth) -> Result<Conn, BusError> {
    let addr = address(url)?;
    let handshake = async {
        let mut tcp = TcpStream::connect(&addr).await.map_err(|e| BusError::Unavailable(format!("{addr}: {e}")))?;
        let _ = tcp.set_nodelay(true);
        let mut rbuf = BytesMut::new();
        let info = read_line(&mut tcp, &mut rbuf).await?;
        let info: serde_json::Value = serde_json::from_str(info.strip_prefix("INFO ").unwrap_or("{}")).map_err(other)?;
        if info["tls_required"].as_bool() == Some(true) {
            return Err(BusError::Other(format!("{addr} asks TLS")));
        }
        tcp.write_all(&auth.connect_line(info["nonce"].as_str())?).await.map_err(|e| BusError::Unavailable(e.to_string()))?;
        loop {
            let line = read_line(&mut tcp, &mut rbuf).await?;
            match line.as_str() {
                "PONG" => return Ok(Conn { tcp, rbuf }),
                "PING" => tcp.write_all(b"PONG\r\n").await.map_err(|e| BusError::Unavailable(e.to_string()))?,
                l if l.starts_with("-ERR") => return Err(BusError::Other(format!("{addr}: {l}"))),
                _ => {}
            }
        }
    };
    tokio::time::timeout(s.connect_timeout, handshake).await.map_err(|_| BusError::Unavailable(format!("{addr}: no answer in time")))?
}

/// The first server of the list that takes the connection.
async fn dial_any(s: &Settings, auth: &Auth) -> Result<Conn, BusError> {
    let mut last = BusError::Unavailable("no server of NATS is given".into());
    for url in &s.servers {
        match dial(url, s, auth).await {
            Ok(c) => return Ok(c),
            Err(e) => last = e,
        }
    }
    Err(last)
}

/// What the task of the connection holds between its connections.
struct State {
    subs: Arc<Mutex<Subs>>,
    out: Option<mpsc::Sender<Arc<Event>>>,
    seen: Seen,
    gaps: Arc<watch::Sender<Gaps>>,
    /// Who waits for each `PONG` to come, in order; `None` the ping of the
    /// connection itself.
    pongs: VecDeque<Option<oneshot::Sender<bool>>>,
    /// The sids of the beats of regions, and their watch.
    beats: HashMap<u64, Arc<str>>,
    watch: Option<Arc<RegionWatch>>,
    /// The id and the signature of each live event are checked
    /// ([`Settings::verify_live`]).
    verify: bool,
}

impl State {
    fn command(&mut self, cmd: Cmd, wbuf: &mut Vec<u8>, connected: bool) {
        match cmd {
            Cmd::Write(lines) => {
                if connected {
                    wbuf.extend_from_slice(&lines);
                }
            }
            Cmd::Flush(tx) => {
                if connected {
                    wbuf.extend_from_slice(b"PING\r\n");
                    self.pongs.push_back(Some(tx));
                } else {
                    let _ = tx.send(false);
                }
            }
            Cmd::Out(tx) => self.out = Some(tx),
            Cmd::Beats(sids, watch) => {
                if !connected {
                    watch.lost();
                }
                self.beats.extend(sids);
                self.watch = Some(watch);
            }
        }
    }

    /// The connection is lost: who waits for a `PONG` is told now, its
    /// subscriptions are sent again with the next.
    fn lost(&mut self) {
        for tx in self.pongs.drain(..).flatten() {
            let _ = tx.send(false);
        }
        if let Some(w) = &self.watch {
            w.lost();
        }
    }

    /// A message of a subscription: handed on once, if it is still held.
    /// A beat of a region is no event: told to the watch, with who beats
    /// (its header).
    fn deliver(&mut self, sid: u64, head: &[u8], payload: bytes::Bytes) {
        if let (Some(region), Some(w)) = (self.beats.get(&sid), &self.watch) {
            w.heard(region, &payload, BeatId::in_headers(head));
            return;
        }
        if !lock(&self.subs).by_sid.contains_key(&sid) {
            return;
        }
        let Ok(event) = Event::from_bytes(payload) else {
            vrelay_config::rare!(warn, sid, "a live event that does not read");
            return;
        };
        // Its id and signature checked once (a copy under another key is
        // the same id, seen): nothing that comes over the bus is believed.
        if !self.seen.first_with(event.id(), Instant::now(), || crate::checked(&event, self.verify)) {
            return;
        }
        if let Some(tx) = &self.out {
            match tx.try_send(Arc::new(event)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => self.gaps.send_modify(|g| {
                    g.told(false, crate::unix_ms());
                }),
                Err(mpsc::error::TrySendError::Closed(_)) => self.out = None,
            }
        }
    }
}

/// What reading the buffer gave.
enum Read {
    /// More bytes are needed.
    More,
    /// The server closed it with this error.
    Err(String),
}

/// One frame of the server, as the live side reads it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Frame {
    /// A message of a subscription: its sid, the headers of an `HMSG`
    /// (empty for a `MSG`; only a beat's are read) and its body.
    Msg { sid: u64, head: bytes::Bytes, payload: bytes::Bytes },
    /// A message longer than the largest this side takes: its bytes are
    /// dropped as they come, never held.
    TooLong { sid: u64, bytes: usize },
    Ping,
    Pong,
    /// `-ERR` and its text.
    Err(String),
    /// `+OK`, `INFO` of the cluster, any other line: nothing to do.
    Other,
}

/// The reader of the frames of the server, every byte of which is taken
/// as hostile (the server, or anyone on the plain TCP between): a line at
/// most [`MAX_CONTROL_LINE`] bytes, a body at most `max_msg` (longer is
/// dropped unheld), every length checked, each byte looked at once.
pub(crate) struct Reader {
    max_msg: usize,
    /// The bytes at the front of the buffer looked at already for the end
    /// of a line.
    scanned: usize,
    /// The bytes of a message too long still to drop.
    skip: usize,
    /// The bytes looked at for the end of a line, all told (one look a
    /// byte: the tests count them).
    looked: usize,
}

impl Reader {
    pub(crate) fn new(max_msg: usize) -> Reader {
        Reader {
            max_msg,
            scanned: 0,
            skip: 0,
            looked: 0,
        }
    }

    /// The next whole frame of `buf`; `Ok(None)`: more bytes are needed;
    /// `Err`: the connection cannot go on.
    pub(crate) fn next(&mut self, buf: &mut BytesMut) -> Result<Option<Frame>, String> {
        if self.skip > 0 {
            let n = self.skip.min(buf.len());
            buf.advance(n);
            self.skip -= n;
            if self.skip > 0 {
                return Ok(None);
            }
        }
        self.looked = self.looked.saturating_add(buf.len().saturating_sub(self.scanned.saturating_sub(1)));
        let Some(i) = find_crlf(buf, self.scanned) else {
            self.scanned = buf.len();
            if buf.len() > MAX_CONTROL_LINE {
                return Err("a line of NATS longer than MAX_CONTROL_LINE".into());
            }
            return Ok(None);
        };
        if i > MAX_CONTROL_LINE {
            return Err("a line of NATS longer than MAX_CONTROL_LINE".into());
        }
        // The line found: the next look starts at its end, whatever comes.
        self.scanned = i;
        let line = &buf[..i];
        let mut words = line.split(|b| *b == b' ' || *b == b'\t').filter(|w| !w.is_empty());
        let verb = words.next().unwrap_or_default();
        let msg = verb.eq_ignore_ascii_case(b"MSG");
        if msg || verb.eq_ignore_ascii_case(b"HMSG") {
            // MSG <subject> <sid> [reply] <bytes>; HMSG ... [reply] <header bytes> <bytes>
            let mut w: [&[u8]; 5] = [&[]; 5];
            let mut n = 0;
            for word in words {
                if n == w.len() {
                    n += 1;
                    break;
                }
                w[n] = word;
                n += 1;
            }
            let num = |b: &[u8]| -> Option<u64> {
                (!b.is_empty() && b.len() <= 20 && b.iter().all(u8::is_ascii_digit)).then(|| std::str::from_utf8(b).ok()?.parse::<u64>().ok()).flatten()
            };
            let (sid, head, total) = match (msg, n) {
                (true, 3 | 4) => (num(w[1]), Some(0), num(w[n - 1])),
                (false, 4 | 5) => (num(w[1]), num(w[n - 2]), num(w[n - 1])),
                _ => (None, None, None),
            };
            let (Some(sid), Some(head), Some(total)) = (sid, head, total) else {
                let shown: String = String::from_utf8_lossy(line).chars().take(120).collect();
                return Err(format!("a frame of NATS that does not read: {shown}"));
            };
            if head > total {
                return Err("a frame of NATS with more header than bytes".into());
            }
            let (Ok(head), Ok(total)) = (usize::try_from(head), usize::try_from(total)) else {
                return Err("a frame of NATS longer than this machine can count".into());
            };
            if total > self.max_msg {
                // Dropped as it comes: the line, then its bytes and their `\r\n`.
                let Some(skip) = total.checked_add(2) else { return Err("a frame of NATS longer than this machine can count".into()) };
                buf.advance(i + 2);
                self.scanned = 0;
                self.skip = skip;
                return Ok(Some(Frame::TooLong { sid, bytes: total }));
            }
            // The line, its bytes and their `\r\n`: no sum here can wrap
            // (each is at most MAX_CONTROL_LINE or max_msg), checked all the same.
            let end = i.checked_add(2).and_then(|x| x.checked_add(total)).and_then(|x| x.checked_add(2));
            let Some(end) = end else { return Err("a frame of NATS longer than this machine can count".into()) };
            if buf.len() < end {
                return Ok(None);
            }
            if &buf[end - 2..end] != b"\r\n" {
                return Err("a frame of NATS whose bytes do not end where its line said".into());
            }
            buf.advance(i + 2);
            let head_bytes = buf.split_to(head).freeze();
            let payload = buf.split_to(total - head).freeze();
            buf.advance(2);
            self.scanned = 0;
            return Ok(Some(Frame::Msg { sid, head: head_bytes, payload }));
        }
        let frame = if line == b"PING" {
            Frame::Ping
        } else if line == b"PONG" {
            Frame::Pong
        } else if line.starts_with(b"-ERR") {
            Frame::Err(String::from_utf8_lossy(line).chars().take(512).collect())
        } else {
            Frame::Other
        };
        buf.advance(i + 2);
        self.scanned = 0;
        Ok(Some(frame))
    }
}

/// Takes every whole frame of `rbuf`; `PONG`s to send go to `wbuf`.
fn frames(st: &mut State, rd: &mut Reader, rbuf: &mut BytesMut, wbuf: &mut Vec<u8>) -> Read {
    loop {
        let frame = match rd.next(rbuf) {
            Ok(Some(f)) => f,
            Ok(None) => return Read::More,
            Err(e) => return Read::Err(e),
        };
        match frame {
            Frame::Msg { sid, head, payload } => st.deliver(sid, &head, payload),
            Frame::TooLong { sid, bytes } => {
                vrelay_config::rare!(warn, sid, bytes, "a live message longer than the largest event: dropped unread");
            }
            Frame::Ping => wbuf.extend_from_slice(b"PONG\r\n"),
            Frame::Pong => {
                if let Some(Some(tx)) = st.pongs.pop_front() {
                    let _ = tx.send(true);
                }
            }
            Frame::Err(t) => {
                // A permissions error leaves the connection open; any other
                // ends it.
                if t.to_ascii_lowercase().contains("permissions violation") {
                    vrelay_config::rare!(warn, "NATS, the live connection: {t}");
                } else {
                    return Read::Err(t);
                }
            }
            Frame::Other => {} // +OK, INFO of the cluster
        }
    }
}

/// The task of the connection: commands, frames, pings; made again when
/// lost.
async fn run(
    first: Conn,
    mut cmds: mpsc::UnboundedReceiver<Cmd>,
    subs: Arc<Mutex<Subs>>,
    s: Arc<Settings>,
    auth: Auth,
    gaps: Arc<watch::Sender<Gaps>>,
    seen: Seen,
) {
    let mut st = State { subs, out: None, seen, gaps, pongs: VecDeque::new(), beats: HashMap::new(), watch: None, verify: s.verify_live };
    let mut conn = Some(first);
    // The last the server was heard from: a gap begins there.
    let mut heard_ms = crate::unix_ms();
    let mut next_try = tokio::time::Instant::now();
    let mut wait = s.reconnect_first;
    loop {
        let Some(Conn { mut tcp, mut rbuf }) = conn.take() else {
            // Lost: commands are taken meanwhile; a new connection is tried
            // at once, then after `BUS_RECONNECT_FIRST_MS` doubled up to the
            // connect timeout (a time fixed beforehand, so the commands that
            // keep coming do not put it off).
            tokio::select! {
                biased;
                cmd = cmds.recv() => match cmd {
                    None => return,
                    Some(cmd) => st.command(cmd, &mut Vec::new(), false),
                },
                _ = tokio::time::sleep_until(next_try) => match dial_any(&s, &auth).await {
                    Ok(mut c) => {
                        let mut lines = Vec::new();
                        for (subject, sid) in &lock(&st.subs).by_subject {
                            push_sub(&mut lines, subject, *sid);
                        }
                        // A PING after them: its PONG tells the server holds
                        // them (what is published from then on is heard).
                        lines.extend_from_slice(b"PING\r\n");
                        if let Err(e) = c.tcp.write_all(&lines).await {
                            next_try = tokio::time::Instant::now() + s.connect_timeout;
                            vrelay_config::rare!(warn, "the live connection to NATS, its subscriptions again: {e}");
                            continue;
                        }
                        let mut told = 0;
                        st.gaps.send_modify(|g| {
                            g.told(true, heard_ms);
                            told = g.reconnects;
                        });
                        let (held, answered) = oneshot::channel();
                        st.pongs.push_back(Some(held));
                        let gaps = st.gaps.clone();
                        tokio::spawn(async move {
                            if answered.await == Ok(true) {
                                gaps.send_modify(|g| {
                                    g.resubscribed = g.resubscribed.max(told);
                                    g.resubscribed_ms = crate::unix_ms();
                                });
                            }
                        });
                        if let Some(w) = &st.watch {
                            w.back(heard_ms);
                        }
                        warn!("the live connection to NATS is back: the subscriptions catch up on what was missed");
                        conn = Some(c);
                        wait = s.reconnect_first;
                    }
                    Err(e) => {
                        next_try = tokio::time::Instant::now() + wait;
                        wait = (wait * 2).min(s.connect_timeout);
                        vrelay_config::rare!(warn, "the live connection to NATS: {e}");
                    }
                },
            }
            continue;
        };
        let mut wbuf: Vec<u8> = Vec::new();
        let mut rd = Reader::new(s.max_message_bytes);
        let mut ping = tokio::time::interval(s.ping);
        ping.reset();
        let why = loop {
            tokio::select! {
                biased;
                cmd = cmds.recv() => {
                    let Some(cmd) = cmd else { return };
                    st.command(cmd, &mut wbuf, true);
                    while let Ok(cmd) = cmds.try_recv() {
                        st.command(cmd, &mut wbuf, true);
                    }
                }
                r = tcp.read_buf(&mut rbuf) => match r {
                    Ok(0) => break "NATS closed it".to_string(),
                    Err(e) => break e.to_string(),
                    Ok(_) => {
                        heard_ms = crate::unix_ms();
                        if let Read::Err(e) = frames(&mut st, &mut rd, &mut rbuf, &mut wbuf) {
                            break e;
                        }
                        // What is left is less than a line and a message
                        // (the reader takes no more): room to read the rest.
                        if rbuf.capacity() - rbuf.len() < READ_ROOM {
                            rbuf.reserve(READ_ROOM);
                        }
                    }
                },
                _ = ping.tick() => {
                    if st.pongs.iter().any(Option::is_none) {
                        break "a ping not answered".to_string();
                    }
                    wbuf.extend_from_slice(b"PING\r\n");
                    st.pongs.push_back(None);
                }
            }
            if !wbuf.is_empty() {
                if let Err(e) = tcp.write_all(&wbuf).await {
                    break e.to_string();
                }
                wbuf.clear();
            }
        };
        warn!("the live connection to NATS is lost: {why}");
        st.lost();
        next_try = tokio::time::Instant::now();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_of_the_urls() {
        assert_eq!(address("nats://127.0.0.1:4222").unwrap(), "127.0.0.1:4222");
        assert_eq!(address("nats://u:p@nats.local").unwrap(), "nats.local:4222");
        assert_eq!(address("10.0.0.1:14222").unwrap(), "10.0.0.1:14222");
        assert_eq!(address("nats://[::1]:4222").unwrap(), "[::1]:4222");
        assert!(address("tls://nats.local:4222").is_err());
    }

    /// All the frames of `input`, fed in pieces of `chunk`, until an error.
    fn read_all(input: &[u8], chunk: usize, max: usize) -> (Vec<Frame>, Option<String>, usize) {
        let mut rd = Reader::new(max);
        let mut buf = BytesMut::new();
        let (mut out, mut most) = (Vec::new(), 0);
        for piece in input.chunks(chunk.max(1)) {
            buf.extend_from_slice(piece);
            most = most.max(buf.len());
            loop {
                match rd.next(&mut buf) {
                    Ok(Some(f)) => out.push(f),
                    Ok(None) => break,
                    Err(e) => return (out, Some(e), most),
                }
            }
        }
        (out, None, most)
    }

    /// The lines of the second security review, each of which stopped the
    /// process (a wrapped bound, then `split_to` past the end: exit 134),
    /// grew the buffer to the memory of the machine, or was looked at again
    /// for each byte that came.
    #[test]
    fn the_lines_of_the_review_neither_stop_nor_grow_the_reader() {
        const MAX: usize = 70_000;
        // A length that wrapped `i + 2 + total + 2`.
        let (frames, err, most) = read_all(b"MSG a 1 18446744073709551613\r\nPING\r\n", 7, MAX);
        assert!(err.is_some() || matches!(frames.first(), Some(Frame::TooLong { .. })), "{frames:?} {err:?}");
        assert!(most < 100);
        // A terabyte announced: dropped as it comes, never held.
        let mut input = b"MSG a 1 1099511627776\r\n".to_vec();
        input.extend(std::iter::repeat_n(b'x', 1 << 20));
        let (frames, err, most) = read_all(&input, 4096, MAX);
        assert_eq!((frames, err), (vec![Frame::TooLong { sid: 1, bytes: 1_099_511_627_776 }], None));
        assert!(most <= 4096 + 64, "the buffer held {most} bytes");
        // A line with no end: refused past the longest line, each byte looked at once.
        let endless = vec![b'M'; 4 * MAX_CONTROL_LINE];
        let mut rd = Reader::new(MAX);
        let mut buf = BytesMut::new();
        let mut err = None;
        for byte in endless.chunks(1) {
            buf.extend_from_slice(byte);
            if let Err(e) = rd.next(&mut buf) {
                err = Some(e);
                break;
            }
        }
        assert!(err.is_some_and(|e| e.contains("longer")), "a line of NATS longer than the most");
        assert!(buf.len() <= MAX_CONTROL_LINE + 2);
        // Looked at again for each byte, the versions before took 2 * 10^9 looks here.
        assert!(rd.looked <= 2 * (MAX_CONTROL_LINE + 2), "one look a byte, not one a read: {}", rd.looked);
        // An HMSG of more header than bytes, numbers that are no numbers.
        for line in [&b"HMSG a 1 10 5\r\n"[..], b"MSG a -1 5\r\n", b"MSG a 1 +5\r\n", b"MSG a 1 5 6 7 8\r\n", b"MSG\r\n", b"HMSG a 1 99999999999999999999999 1\r\n"] {
            let (frames, err, _) = read_all(line, 3, MAX);
            assert!(frames.is_empty() && err.is_some(), "{:?}: {frames:?}", String::from_utf8_lossy(line));
        }
        // Bytes that do not end where the line said.
        let (_, err, _) = read_all(b"MSG a 1 3\r\nabcdef\r\n", 64, MAX);
        assert!(err.is_some_and(|e| e.contains("do not end")));
    }

    #[test]
    fn the_frames_of_the_protocol_read() {
        let input = b"INFO {\"server_id\":\"x\"}\r\n+OK\r\nPING\r\nMSG s.a 7 5\r\nhello\r\nHMSG s.b 8 r.y 12 14\r\nNATS/1.0\r\n\r\nhi\r\nPONG\r\n-ERR 'Permissions Violation for Publish'\r\nMSG s.c 9 0\r\n\r\n";
        for chunk in [1, 2, 3, 5, 64, 4096] {
            let (frames, err, _) = read_all(input, chunk, 1024);
            assert_eq!(err, None);
            assert_eq!(
                frames,
                vec![
                    Frame::Other,
                    Frame::Other,
                    Frame::Ping,
                    Frame::Msg { sid: 7, head: bytes::Bytes::new(), payload: bytes::Bytes::from_static(b"hello") },
                    Frame::Msg { sid: 8, head: bytes::Bytes::from_static(b"NATS/1.0\r\n\r\n"), payload: bytes::Bytes::from_static(b"hi") },
                    Frame::Pong,
                    Frame::Err("-ERR 'Permissions Violation for Publish'".into()),
                    Frame::Msg { sid: 9, head: bytes::Bytes::new(), payload: bytes::Bytes::new() },
                ],
                "in pieces of {chunk}"
            );
        }
        // One byte over the largest message: dropped, and the next frame reads.
        let (frames, err, _) = read_all(b"MSG a 1 6\r\nabcdef\r\nPING\r\n", 2, 5);
        assert_eq!((frames, err), (vec![Frame::TooLong { sid: 1, bytes: 6 }, Frame::Ping], None));
    }

    /// Random and mutated frames, in random pieces: the reader never
    /// panics, never holds more than a line and a message, and never loops
    /// without taking a byte. A seeded loop (no fuzzer in the workspace).
    #[test]
    fn hostile_frames_in_any_pieces() {
        const MAX: usize = 4096;
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut rnd = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let seeds: [&[u8]; 8] = [
            b"MSG vrelay.live.e.a.b.c.1 12 5\r\nhello\r\n",
            b"HMSG s 3 r 22 27\r\nNATS/1.0\r\nNats-TTL: 9\r\n\r\nhello\r\n",
            b"PING\r\n",
            b"PONG\r\n",
            b"-ERR 'Unknown Protocol Operation'\r\n",
            b"INFO {\"max_payload\":1048576}\r\n",
            b"MSG a 1 18446744073709551615\r\n",
            b"MSG  a   1   3 \r\nabc\r\n",
        ];
        let numbers: [&[u8]; 6] = [b"0", b"18446744073709551615", b"18446744073709551616", b"4097", b"4096", b"-1"];
        for round in 0..3000 {
            let mut input = Vec::new();
            for _ in 0..(rnd() % 8 + 1) {
                let mut f = seeds[(rnd() % seeds.len() as u64) as usize].to_vec();
                for _ in 0..(rnd() % 4) {
                    if f.is_empty() {
                        break;
                    }
                    let at = (rnd() % f.len() as u64) as usize;
                    match rnd() % 6 {
                        0 => f[at] = rnd() as u8,
                        1 => {
                            f.remove(at);
                        }
                        2 => f.insert(at, b"\r\n "[(rnd() % 3) as usize]),
                        3 => f.splice(at..at, numbers[(rnd() % numbers.len() as u64) as usize].iter().copied()).for_each(drop),
                        4 => f.truncate(at),
                        _ => f.extend((0..rnd() % 200).map(|_| rnd() as u8)),
                    }
                }
                input.extend(f);
            }
            if round % 7 == 0 {
                input.extend((0..rnd() % 10_000).map(|_| rnd() as u8));
            }
            let chunk = (rnd() % 300 + 1) as usize;
            let (frames, _err, most) = read_all(&input, chunk, MAX);
            assert!(most <= MAX_CONTROL_LINE + MAX + 4 + chunk, "round {round}: the buffer held {most}");
            for f in &frames {
                if let Frame::Msg { payload, .. } = f {
                    assert!(payload.len() <= MAX, "round {round}");
                }
            }
        }
    }

    fn signed(content: &str) -> Event {
        use nostr::prelude as n;
        use nostr::prelude::FinalizeEvent;
        let keys = n::Keys::generate();
        let e = n::EventBuilder::new(n::Kind::from(20_001), content).finalize(&keys).unwrap();
        Event::parse(&e.as_json()).unwrap()
    }

    /// N6 of the second review: what the live side hears was handed on
    /// after a parse of form alone. A copy whose id or signature is false is
    /// dropped, and coming first it does not hide the true one.
    #[tokio::test]
    async fn a_forged_live_event_is_dropped_and_hides_nothing() {
        let (tx, mut rx) = mpsc::channel(8);
        let mut st = State {
            subs: Arc::new(Mutex::new(Subs::default())),
            out: Some(tx),
            seen: Seen::new(std::time::Duration::from_secs(10), 100),
            gaps: Arc::new(watch::channel(Gaps::default()).0),
            pongs: VecDeque::new(),
            beats: HashMap::new(),
            watch: None,
            verify: true,
        };
        lock(&st.subs).by_sid.insert(1, "s".into());
        let good = signed("hello");
        let other_text = good.json().replace("\"hello\"", "\"forged\"");
        let bad_sig = {
            let hex = good.sig().hex();
            let sig = hex.as_str();
            let (first, rest) = sig.split_at(1);
            let flipped = format!("{}{rest}", if first == "0" { '1' } else { '0' });
            good.json().replace(sig, &flipped)
        };
        for forged in [other_text, bad_sig] {
            st.deliver(1, &[], bytes::Bytes::from(forged));
            assert!(rx.try_recv().is_err(), "a forged copy is handed to nobody");
        }
        st.deliver(1, &[], good.json_bytes().clone());
        assert_eq!(rx.try_recv().unwrap().id(), good.id(), "the true one after them is");
        st.deliver(1, &[], good.json_bytes().clone());
        assert!(rx.try_recv().is_err(), "once");
    }

    #[test]
    fn a_creds_file_is_read() {
        let creds = "-----BEGIN NATS USER JWT-----\neyJ0.abc-_=\n------END NATS USER JWT------\n\n\
                     ************************* IMPORTANT *************************\n\n\
                     -----BEGIN USER NKEY SEED-----\nSUAIO3FHUX5PNV2LQIIP7TZ3N4L7TX3W53MQGEIVYFIGA635OZCKEYHFLM\n------END USER NKEY SEED------\n";
        let path = std::env::temp_dir().join(format!("vrelay-live-{}.creds", std::process::id()));
        std::fs::write(&path, creds).unwrap();
        let c = vrelay_config::Config::load_from([
            ("VRELAY_ENV_FILE", "/nonexistent"),
            ("VRELAY_GATE_REQUIRE_KEY", "no"),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
            ("VRELAY_BUS_CREDENTIALS_FILE", path.to_str().unwrap()),
        ])
        .unwrap();
        let _ = std::fs::remove_file(&path);
        let s = crate::Settings::from_config(&c);
        let Ok(Auth::Creds { jwt, seed }) = Auth::of(&s) else { panic!() };
        assert_eq!(jwt, "eyJ0.abc-_=");
        assert!(seed.starts_with("SUAIO3"));
        let line = String::from_utf8(Auth::Creds { jwt, seed }.connect_line(Some("nonce")).unwrap()).unwrap();
        assert!(line.starts_with("CONNECT {") && line.contains("\"sig\":") && line.ends_with("\r\nPING\r\n"));
    }
}
