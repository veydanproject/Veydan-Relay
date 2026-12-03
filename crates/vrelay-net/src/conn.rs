// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! One WebSocket connection: one task, and small while it is idle.
//!
//! - Reading: a socket is read into a buffer of `net.read_buffer_bytes`
//!   that belongs to the thread, not to the connection, and the frames are
//!   cut out of it at once. Only a frame not yet whole is kept, in a buffer
//!   of the connection that is given back when the frame is done. So an
//!   idle connection holds no buffer at all (tungstenite holds its read
//!   buffer for ever: the 190 KB a connection of vguard).
//! - Writing: the queue of the [`Outbound`] is written in batches of up to
//!   `net.max_frame_bytes`; the batch is given back once written.
//! - One timer: the next of the ping (`net.ping_secs` of quiet from the
//!   client), the idle end (`net.idle_secs` of quiet from the client), the
//!   end of a slow reader (what is queued not written within
//!   `net.drain_per_mib_secs` for each MiB written since it waits: a byte
//!   now and then is no way made), the end of a frame begun
//!   (`net.frame_secs`, the time a call of the handler takes not counted)
//!   and the time the handler asked.
//! - A frame not yet whole is kept in a buffer that grows with what came,
//!   at most doubling at a read, never at once to the length its head
//!   announces: a client holds about the bytes it sent, not 256 KiB for a
//!   head of 14 bytes.
//! - A text frame is handed to the handler and awaited; meanwhile the
//!   queue is written all the time, and the client is not read.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::{Instant, Sleep};

use crate::close;
use crate::frame::{self, Head, OP_BINARY, OP_CLOSE, OP_CONT, OP_PING, OP_PONG, OP_TEXT};
use crate::handler::{End, Flow, Handler, Peer};
use crate::outbound::{Ending, Outbound};
use crate::stats::{self, Stats};

/// A MiB, the unit of `Tun::drain`.
const MIB: f64 = (1u64 << 20) as f64;

thread_local! {
    /// The read buffer of the thread: every connection it polls reads here.
    static SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// The settings of a connection, fixed when it opens.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Tun {
    pub ping: Duration,
    pub idle: Duration,
    /// A frame begun is whole within this.
    pub frame: Duration,
    pub max_frame: usize,
    pub close_wait: Duration,
    pub read_chunk: usize,
    /// `net.drain_per_mib_secs`: what is queued for the client is written
    /// within this, and this more for each MiB written meanwhile.
    pub drain: Duration,
}

impl Tun {
    pub(crate) fn of(c: &vrelay_config::Config) -> Self {
        Self {
            ping: c.net.ping_secs,
            idle: c.net.idle_secs,
            frame: c.net.frame_secs,
            max_frame: c.net.max_frame_bytes,
            close_wait: c.net.close_wait_ms,
            read_chunk: c.net.read_buffer_bytes,
            drain: c.net.drain_per_mib_secs,
        }
    }
}

/// A message of the client, whole.
enum In {
    Text(Bytes),
    Binary,
    /// The code and the reason of the close frame.
    Close(Option<u16>, String),
}

enum Ev {
    In(In),
    Wake,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Waiting for the client: read, ping, idle, the handler's time.
    Read,
    /// A call of the handler runs: write only.
    Busy,
}

/// Why the loop stops, and how the connection is closed.
struct Stop {
    end: End,
    /// The close frame to send.
    close: Option<(u16, Cow<'static, str>)>,
    /// Write the queue before it.
    flush: bool,
    /// Wait for the client's close frame after it.
    wait: bool,
}

impl Stop {
    fn io() -> Self {
        Self { end: End::Io, close: None, flush: false, wait: false }
    }
    fn eof() -> Self {
        Self { end: End::Client(None), close: None, flush: false, wait: false }
    }
    fn client(code: Option<u16>, reason: String) -> Self {
        // The code is sent back (RFC 6455, 5.5.1), unless it may not be sent;
        // the reason with it, as tungstenite in vguard echoed it.
        let back = code.filter(|c| (1000..5000).contains(c) && ![1004, 1005, 1006, 1015].contains(c)).unwrap_or(close::NORMAL);
        Self { end: End::Client(code), close: Some((back, if code == Some(back) { Cow::Owned(reason) } else { Cow::Borrowed("") })), flush: false, wait: false }
    }
    fn protocol(code: u16, why: &'static str) -> Self {
        Self { end: End::Protocol(code), close: Some((code, Cow::Borrowed(why))), flush: false, wait: true }
    }
    fn too_large() -> Self {
        Self { end: End::TooLarge, close: Some((close::TOO_LARGE, Cow::Borrowed("frame too large"))), flush: false, wait: true }
    }
    fn idle() -> Self {
        Self { end: End::Idle, close: Some((close::NORMAL, Cow::Borrowed("idle"))), flush: false, wait: false }
    }
    /// A frame begun and not whole in `net.frame_secs`: the client broke the
    /// relay's rule, as one that reads too slowly (1008 `too slow`).
    /// What was queued for the client not written within
    /// `net.drain_per_mib_secs` a MiB: 1008 `too slow`, the rest thrown away.
    fn drain_too_slow() -> Self {
        Self { end: End::Slow, close: Some((close::SLOW, Cow::Borrowed("too slow"))), flush: false, wait: false }
    }
    fn frame_too_slow() -> Self {
        Self { end: End::Slow, close: Some((close::SLOW, Cow::Borrowed("too slow"))), flush: false, wait: false }
    }
    fn handler(code: u16, reason: Cow<'static, str>) -> Self {
        Self { end: End::Handler(code), close: Some((code, reason)), flush: true, wait: true }
    }
    fn of(e: Ending) -> Self {
        match e {
            Ending::Close(code, reason) => Self::handler(code, reason),
            Ending::Slow => Self { end: End::Slow, close: Some((close::SLOW, Cow::Borrowed("too slow"))), flush: false, wait: false },
            Ending::Shutdown => {
                Self { end: End::Shutdown, close: Some((close::GOING_AWAY, Cow::Borrowed("going away"))), flush: true, wait: true }
            }
        }
    }
}

struct Io<S> {
    s: S,
    out: Outbound,
    tun: Tun,
    stats: Arc<Stats>,
    /// The bytes of a frame not yet whole; empty (and unallocated) else.
    rbuf: BytesMut,
    /// The bytes still missing for the frame in `rbuf`, when known.
    need: usize,
    /// A fragmented message being put together.
    msg: Option<(u8, BytesMut)>,
    ready: VecDeque<In>,
    /// The client's close frame was read: nothing more is.
    close_seen: bool,
    eof: bool,
    wbuf: Vec<u8>,
    wpos: usize,
    unflushed: bool,
    pong: Option<Bytes>,
    ping_due: bool,
    last_rx: Instant,
    last_ping: Option<Instant>,
    /// Since when frames wait to be written, and the bytes written since:
    /// a deadline in drained bytes (`Tun::drain`), not in any progress.
    stall: Option<(Instant, u64)>,
    /// Since when a frame (or a message in fragments) is begun and not whole.
    begun: Option<Instant>,
    sleep: Pin<Box<Sleep>>,
    // Counted here, added to `stats` once per read or write.
    frames_in: u64,
    bytes_in: u64,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Io<S> {
    fn new(s: S, out: Outbound, tun: Tun, stats: Arc<Stats>) -> Self {
        let now = Instant::now();
        Self {
            s,
            out,
            tun,
            stats,
            rbuf: BytesMut::new(),
            need: 0,
            msg: None,
            ready: VecDeque::new(),
            close_seen: false,
            eof: false,
            wbuf: Vec::new(),
            wpos: 0,
            unflushed: false,
            pong: None,
            ping_due: false,
            last_rx: now,
            last_ping: None,
            stall: None,
            begun: None,
            sleep: Box::pin(tokio::time::sleep_until(now + tun.idle)),
            frames_in: 0,
            bytes_in: 0,
        }
    }

    fn count_in(&mut self) {
        stats::add(&self.stats.frames_in, std::mem::take(&mut self.frames_in));
        stats::add(&self.stats.bytes_in, std::mem::take(&mut self.bytes_in));
        // After every read: whether a frame is left begun, and since when.
        if self.rbuf.is_empty() && self.msg.is_none() {
            self.begun = None;
        } else if self.begun.is_none() {
            self.begun = Some(self.last_rx);
        }
    }

    /// Cuts the frames out of `buf`; the bytes taken.
    fn parse(&mut self, buf: &[u8]) -> Result<usize, Stop> {
        let mut at = 0;
        while !self.close_seen {
            let h = match frame::head(&buf[at..]) {
                Ok(Some(h)) => h,
                Ok(None) => {
                    self.need = 0;
                    break;
                }
                Err(why) => return Err(Stop::protocol(close::PROTOCOL, why)),
            };
            let len = usize::try_from(h.len).unwrap_or(usize::MAX);
            if h.op < OP_CLOSE {
                let so_far = self.msg.as_ref().map_or(0, |m| m.1.len());
                if len > self.tun.max_frame || so_far.saturating_add(len) > self.tun.max_frame {
                    return Err(Stop::too_large());
                }
            }
            let total = h.size + len;
            let have = buf.len() - at;
            if have < total {
                self.need = total - have;
                break;
            }
            self.on_frame(h, &buf[at + h.size..at + total])?;
            at += total;
        }
        Ok(at)
    }

    fn on_frame(&mut self, h: Head, raw: &[u8]) -> Result<(), Stop> {
        let unmasked = |raw: &[u8]| {
            let mut p = BytesMut::from(raw);
            frame::unmask(&mut p, h.mask);
            p
        };
        match h.op {
            OP_TEXT | OP_BINARY => {
                if self.msg.is_some() {
                    return Err(Stop::protocol(close::PROTOCOL, "a message inside a fragmented one"));
                }
                let p = unmasked(raw);
                if h.fin {
                    self.deliver(h.op, p)?;
                } else {
                    self.msg = Some((h.op, p));
                }
            }
            OP_CONT => {
                let Some((op, mut m)) = self.msg.take() else {
                    return Err(Stop::protocol(close::PROTOCOL, "a continuation of no message"));
                };
                let start = m.len();
                m.extend_from_slice(raw);
                frame::unmask(&mut m[start..], h.mask);
                if h.fin {
                    self.deliver(op, m)?;
                } else {
                    self.msg = Some((op, m));
                }
            }
            OP_PING => self.pong = Some(unmasked(raw).freeze()),
            OP_PONG => {}
            _ => {
                let payload = unmasked(raw);
                let reason = payload.get(2..).and_then(|r| std::str::from_utf8(r).ok()).unwrap_or_default().to_string();
                self.ready.push_back(In::Close(frame::close_code(&payload), reason));
                self.close_seen = true;
            }
        }
        Ok(())
    }

    fn deliver(&mut self, op: u8, p: BytesMut) -> Result<(), Stop> {
        self.frames_in += 1;
        self.bytes_in += p.len() as u64;
        if op == OP_TEXT {
            if std::str::from_utf8(&p).is_err() {
                return Err(Stop::protocol(close::INVALID_DATA, "text that is not UTF-8"));
            }
            self.ready.push_back(In::Text(p.freeze()));
        } else {
            self.ready.push_back(In::Binary);
        }
        Ok(())
    }

    /// Parses what `rbuf` holds, keeping the rest.
    fn parse_kept(&mut self) -> Result<(), Stop> {
        let mut buf = std::mem::take(&mut self.rbuf);
        let n = self.parse(&buf)?;
        buf.advance(n);
        if !buf.is_empty() {
            self.rbuf = buf;
        }
        Ok(())
    }

    /// The room of the next read of a frame not whole, whose `held` bytes
    /// are in `rbuf`: what it still needs, but no more than a read
    /// (`chunk`) or what is held already, so the buffer at most doubles a
    /// read and a head announcing 256 KiB takes 256 KiB only once they came.
    fn room(&self, held: usize, chunk: usize) -> usize {
        match self.need {
            0 => chunk,
            need => need.min(chunk.max(held)),
        }
    }

    /// One read of the socket: `Ok(true)` bytes came, `Ok(false)` the end.
    fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool, Stop>> {
        let chunk = self.tun.read_chunk.max(1);
        if !self.rbuf.is_empty() {
            // A frame is not whole: read into its own buffer, as much as it
            // still needs, in steps (`room`).
            let old = self.rbuf.len();
            let room = self.room(old, chunk);
            self.rbuf.resize(old + room, 0);
            let mut rb = ReadBuf::new(&mut self.rbuf[old..]);
            let res = Pin::new(&mut self.s).poll_read(cx, &mut rb);
            let n = rb.filled().len();
            self.rbuf.truncate(old + n);
            return match res {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(_)) => Poll::Ready(Err(Stop::io())),
                Poll::Ready(Ok(())) if n == 0 => Poll::Ready(Ok(false)),
                Poll::Ready(Ok(())) => {
                    self.last_rx = Instant::now();
                    self.last_ping = None;
                    let r = self.parse_kept();
                    self.count_in();
                    Poll::Ready(r.map(|()| true))
                }
            };
        }
        SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            if scratch.len() < chunk {
                scratch.resize(chunk, 0);
            }
            let mut rb = ReadBuf::new(&mut scratch[..chunk]);
            let res = Pin::new(&mut self.s).poll_read(cx, &mut rb);
            let n = rb.filled().len();
            match res {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(_)) => Poll::Ready(Err(Stop::io())),
                Poll::Ready(Ok(())) if n == 0 => Poll::Ready(Ok(false)),
                Poll::Ready(Ok(())) => {
                    self.last_rx = Instant::now();
                    self.last_ping = None;
                    let data = &scratch[..n];
                    let r = self.parse(data).map(|taken| {
                        let rest = &data[taken..];
                        if !rest.is_empty() {
                            self.rbuf.extend_from_slice(rest);
                        }
                    });
                    self.count_in();
                    Poll::Ready(r.map(|()| true))
                }
            }
        })
    }

    /// Writes the pong, the ping and the queue until the socket is full or
    /// all is written.
    fn poll_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            if self.wpos >= self.wbuf.len() {
                if !self.wbuf.is_empty() {
                    self.wbuf = Vec::new();
                    self.wpos = 0;
                }
                if let Some(p) = self.pong.take() {
                    frame::put_frame(&mut self.wbuf, OP_PONG, &p);
                }
                if self.ping_due {
                    self.ping_due = false;
                    frame::put_frame(&mut self.wbuf, OP_PING, &[]);
                    stats::inc(&self.stats.pings);
                }
                let (frames, bytes) = self.out.drain_into(&mut self.wbuf, self.tun.max_frame);
                stats::add(&self.stats.frames_out, frames);
                stats::add(&self.stats.bytes_out, bytes);
                if self.wbuf.is_empty() {
                    self.stall = None;
                    if self.unflushed {
                        ready!(Pin::new(&mut self.s).poll_flush(cx))?;
                        self.unflushed = false;
                    }
                    return Poll::Ready(Ok(()));
                }
            }
            match Pin::new(&mut self.s).poll_write(cx, &self.wbuf[self.wpos..]) {
                Poll::Ready(Ok(0)) => return Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                Poll::Ready(Ok(n)) => {
                    self.wpos += n;
                    self.out.note_written(n as u64);
                    if let Some((_, written)) = &mut self.stall {
                        *written += n as u64;
                    }
                    self.unflushed = true;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {
                    self.stall.get_or_insert_with(|| (Instant::now(), 0));
                    return Poll::Pending;
                }
            }
        }
    }

    /// The loop of the connection, one step: the next message of the
    /// client, the handler's time, or the end.
    fn poll_step(&mut self, cx: &mut Context<'_>, mode: Mode) -> Poll<Result<Ev, Stop>> {
        self.out.register(cx);
        let mut floor: Option<Instant> = None;
        loop {
            if let Some(e) = self.out.ending() {
                return Poll::Ready(Err(Stop::of(e)));
            }
            if let Poll::Ready(Err(_)) = self.poll_write(cx) {
                return Poll::Ready(Err(Stop::io()));
            }
            if mode == Mode::Read {
                if let Some(m) = self.ready.pop_front() {
                    if self.ready.is_empty() {
                        self.ready = VecDeque::new();
                    }
                    return Poll::Ready(Ok(Ev::In(m)));
                }
                if !self.eof && !self.close_seen {
                    match self.poll_read(cx) {
                        Poll::Ready(Ok(true)) => continue,
                        Poll::Ready(Ok(false)) => {
                            self.eof = true;
                            return Poll::Ready(Err(Stop::eof()));
                        }
                        Poll::Ready(Err(stop)) => return Poll::Ready(Err(stop)),
                        Poll::Pending => {}
                    }
                }
            } else if self.ready.is_empty() && !self.eof && !self.close_seen {
                // The handler is busy with a frame: the socket is still read
                // for its end (what one read brings waits in `ready`, nothing
                // more is read until it is taken). A capacity test: a
                // connection whose question waited was not read, so the end
                // of its socket was not seen, and it held everything it had
                // (its answers, their room, its subscriptions) until the
                // question ended, while the client came back and asked again.
                match self.poll_read(cx) {
                    Poll::Ready(Ok(true)) => continue,
                    Poll::Ready(Ok(false)) => {
                        self.eof = true;
                        return Poll::Ready(Err(Stop::eof()));
                    }
                    Poll::Ready(Err(stop)) => return Poll::Ready(Err(stop)),
                    Poll::Pending => {}
                }
            } else if self.close_seen {
                // The client closed while the handler was busy: it ends now.
                while let Some(m) = self.ready.pop_front() {
                    if let In::Close(code, reason) = m {
                        return Poll::Ready(Err(Stop::client(code, reason)));
                    }
                }
            }
            // The timer: the next thing due.
            let now = floor.map_or_else(Instant::now, |f| f.max(Instant::now()));
            let mut next: Option<Instant> = None;
            let mut due = |at: Instant| next = Some(next.map_or(at, |n: Instant| n.min(at)));
            if let Some((since, written)) = self.stall {
                // A byte now and then is no reading (a security review: a
                // byte a second held the answers of a connection for ever).
                let at = since + self.tun.drain.mul_f64(1.0 + written as f64 / MIB);
                if now >= at {
                    return Poll::Ready(Err(Stop::drain_too_slow()));
                }
                due(at);
            }
            if mode == Mode::Read {
                let idle_at = self.last_rx + self.tun.idle;
                if now >= idle_at {
                    return Poll::Ready(Err(Stop::idle()));
                }
                due(idle_at);
                if let Some(begun) = self.begun {
                    let end = begun + self.tun.frame;
                    if now >= end {
                        return Poll::Ready(Err(Stop::frame_too_slow()));
                    }
                    due(end);
                }
                let ping_at = self.last_ping.unwrap_or(self.last_rx) + self.tun.ping;
                if now >= ping_at {
                    self.ping_due = true;
                    self.last_ping = Some(now);
                    continue;
                }
                due(ping_at);
                if let Some(at) = self.out.wake_due() {
                    if at <= now && self.out.take_wake(now) {
                        return Poll::Ready(Ok(Ev::Wake));
                    }
                    due(at);
                }
            }
            if let Some(at) = next {
                if self.sleep.deadline() != at {
                    self.sleep.as_mut().reset(at);
                }
                if self.sleep.as_mut().poll(cx).is_ready() {
                    floor = Some(at);
                    continue;
                }
            }
            return Poll::Pending;
        }
    }

    /// Runs a call of the handler while the queue is written.
    async fn drive<F: Future<Output = Flow>>(&mut self, fut: F) -> Result<Flow, Stop> {
        let mut fut = std::pin::pin!(fut);
        let start = Instant::now();
        let r = poll_fn(|cx| {
            if let Poll::Ready(flow) = fut.as_mut().poll(cx) {
                return Poll::Ready(Ok(flow));
            }
            match self.poll_step(cx, Mode::Busy) {
                Poll::Ready(Err(stop)) => Poll::Ready(Err(stop)),
                _ => Poll::Pending,
            }
        })
        .await;
        // The client is not read meanwhile: a frame it began waits for us,
        // and that time is not its own.
        if let Some(begun) = &mut self.begun {
            *begun += start.elapsed();
        }
        r
    }

    /// Writes all there is to write.
    async fn write_all_queued(&mut self) -> io::Result<()> {
        poll_fn(|cx| self.poll_write(cx)).await
    }

    /// Reads until the client's close frame or the end, throwing frames away.
    async fn await_close(&mut self) {
        while !self.close_seen && !self.eof {
            match poll_fn(|cx| self.poll_read(cx)).await {
                Ok(true) => self.ready.clear(),
                Ok(false) | Err(_) => return,
            }
        }
    }

    /// Closes the connection as `stop` says, in `net.close_wait_ms` at most.
    async fn finish(&mut self, stop: &Stop) {
        if stop.flush {
            // Refuse new frames, keep the queued ones.
            self.out.end_with(Ending::Close(close::NORMAL, Cow::Borrowed("")));
        } else {
            self.out.shut();
        }
        let wait = self.tun.close_wait;
        let _ = tokio::time::timeout(wait, async {
            if self.write_all_queued().await.is_err() {
                return;
            }
            self.out.shut();
            if let Some((code, reason)) = &stop.close {
                frame::put_frame(&mut self.wbuf, OP_CLOSE, &frame::close_payload(*code, reason));
                if self.write_all_queued().await.is_err() {
                    return;
                }
                if stop.wait {
                    self.await_close().await;
                }
            }
            let _ = self.s.shutdown().await;
        })
        .await;
        self.out.shut();
    }
}

/// Serves one connection after its handshake, to its end. `rest`: the
/// bytes that came after the head of the handshake.
pub(crate) fn serve<'h, H: Handler, S: AsyncRead + AsyncWrite + Unpin + Send + 'h>(
    s: S,
    rest: BytesMut,
    peer: Peer,
    handler: &'h H,
    out: Outbound,
    tun: Tun,
    stats: Arc<Stats>,
) -> impl Future<Output = End> + Send + 'h {
    // Made before the future, so that the future holds only what lives on
    // (the task of a connection is as large as its future).
    let mut io = Io::new(s, out.clone(), tun, stats);
    let mut conn = handler.open(&peer, out);
    drop(peer);
    // The bytes after the head: the first frames, or an empty buffer whose
    // room (a read of the head) is given back now, not at the end.
    let first = if rest.is_empty() {
        drop(rest);
        Ok(())
    } else {
        io.rbuf = rest;
        let r = io.parse_kept();
        io.count_in();
        r
    };
    async move {
        let stop = match first {
            Err(stop) => stop,
            Ok(()) => loop {
                let flow = match poll_fn(|cx| io.poll_step(cx, Mode::Read)).await {
                    Err(stop) => break stop,
                    Ok(Ev::In(In::Text(text))) => match io.drive(handler.frame(&mut conn, text)).await {
                        Ok(flow) => flow,
                        Err(stop) => break stop,
                    },
                    Ok(Ev::In(In::Binary)) => handler.binary(&mut conn),
                    Ok(Ev::In(In::Close(code, reason))) => break Stop::client(code, reason),
                    Ok(Ev::Wake) => match io.drive(handler.wake(&mut conn)).await {
                        Ok(flow) => flow,
                        Err(stop) => break stop,
                    },
                };
                if let Flow::Close(code, reason) = flow {
                    break Stop::handler(code, reason);
                }
            },
        };
        io.finish(&stop).await;
        handler.closed(conn, stop.end.clone());
        stop.end
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn tun() -> Tun {
        Tun {
            ping: Duration::from_secs(55),
            idle: Duration::from_secs(300),
            frame: Duration::from_secs(60),
            max_frame: 262_144,
            close_wait: Duration::from_secs(2),
            read_chunk: 4096,
            drain: Duration::from_secs(300),
        }
    }

    /// The head of a masked text frame of `len` bytes (mask 0: the payload
    /// as sent).
    fn head_of(len: u64) -> Vec<u8> {
        let mut h = vec![0x81, 0x80 | 127];
        h.extend_from_slice(&len.to_be_bytes());
        h.extend_from_slice(&[0, 0, 0, 0]);
        h
    }

    #[tokio::test]
    async fn a_frame_begun_holds_what_came_not_what_its_head_announces() {
        let (mut client, server) = tokio::io::duplex(1 << 20);
        let mut io = Io::new(server, Outbound::new(1, crate::outbound::Caps { frames: 16, live_bytes: 1 << 20, answer_bytes: 1 << 20 }, Arc::new(Stats::default())), tun(), Arc::new(Stats::default()));
        // A head announcing 200 000 bytes and 10 of them; then 90 more, read
        // into the frame's own buffer.
        client.write_all(&head_of(200_000)).await.unwrap();
        client.write_all(&[b'x'; 10]).await.unwrap();
        assert!(matches!(poll_fn(|cx| io.poll_read(cx)).await, Ok(true)));
        assert_eq!(io.rbuf.len(), 14 + 10);
        client.write_all(&[b'x'; 90]).await.unwrap();
        while io.rbuf.len() < 14 + 100 {
            assert!(matches!(poll_fn(|cx| io.poll_read(cx)).await, Ok(true)));
        }
        // Before, the buffer was made the frame's length at once, zeroed:
        // 200 000 bytes for 114 that came.
        assert!(io.rbuf.capacity() <= 4 * 4096, "{} bytes held for {} that came", io.rbuf.capacity(), io.rbuf.len());
        assert!(io.begun.is_some(), "a frame is begun");

        // The rest, in reads of a chunk or of what is held at most: the
        // frame is whole, and nothing is kept.
        let mut rest = vec![b'x'; 200_000 - 100];
        rest.extend_from_slice(&[0x81, 0x80, 0, 0, 0, 0]);
        client.write_all(&rest).await.unwrap();
        while io.ready.len() < 2 {
            assert!(matches!(poll_fn(|cx| io.poll_read(cx)).await, Ok(true)));
            assert!(io.rbuf.capacity() <= 2 * 200_000 + 2 * 4096, "at most doubling: {}", io.rbuf.capacity());
        }
        assert!(matches!(io.ready.pop_front(), Some(In::Text(t)) if t.len() == 200_000));
        assert!(matches!(io.ready.pop_front(), Some(In::Text(t)) if t.is_empty()));
        assert!(io.rbuf.is_empty() && io.begun.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_not_whole_in_its_time_ends_the_connection() {
        let (mut client, server) = tokio::io::duplex(1 << 20);
        let mut io = Io::new(server, Outbound::new(1, crate::outbound::Caps { frames: 16, live_bytes: 1 << 20, answer_bytes: 1 << 20 }, Arc::new(Stats::default())), tun(), Arc::new(Stats::default()));
        client.write_all(&head_of(1000)).await.unwrap();
        // A byte now and then keeps the connection from being idle, not
        // the frame from its end.
        let feed = tokio::spawn(async move {
            for _ in 0..200 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if client.write_all(b"x").await.is_err() {
                    break;
                }
            }
            client
        });
        let Err(stop) = poll_fn(|cx| io.poll_step(cx, Mode::Read)).await else {
            panic!("no message is whole");
        };
        assert!(matches!(stop.end, End::Slow));
        assert_eq!(stop.close.as_ref().map(|(c, r)| (*c, r.as_ref())), Some((close::SLOW, "too slow")));
        drop(feed);
    }

    /// A client that reads `per_sec` bytes a second while 4 MiB of answers
    /// are queued for it (a first sync), at the default floor of the drain
    /// (`net.drain_per_mib_secs` 300, 3.5 KB/s): how much it read, and the
    /// end if it was closed before it read them all.
    async fn first_sync_at(per_sec: usize) -> (usize, Option<End>) {
        use tokio::io::AsyncReadExt;
        const TOTAL: usize = 4 << 20;
        let (mut client, server) = tokio::io::duplex(4096);
        let out = Outbound::new(1, crate::outbound::Caps { frames: 256, live_bytes: 1 << 20, answer_bytes: 1 << 20 }, Arc::new(Stats::default()));
        // Idle is not what is tried here: the client sends nothing.
        let mut io = Io::new(server, out.clone(), Tun { idle: Duration::from_secs(86_400), ..tun() }, Arc::new(Stats::default()));
        let feed = {
            let out = out.clone();
            tokio::spawn(async move {
                for _ in 0..TOTAL / 16_384 {
                    if out.send(Bytes::from(vec![b'x'; 16_384])).await.is_err() {
                        break;
                    }
                }
            })
        };
        let read = tokio::spawn(async move {
            let mut b = vec![0u8; per_sec];
            let mut got = 0usize;
            while got < TOTAL {
                tokio::time::sleep(Duration::from_secs(1)).await;
                match client.read(&mut b).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => got += n,
                }
            }
            // Kept open: its end is not what is tried.
            (got, client)
        });
        let end = tokio::select! {
            r = poll_fn(|cx| io.poll_step(cx, Mode::Read)) => Some(r.err().map_or(End::Io, |s| s.end)),
            _ = async { while !read.is_finished() { tokio::time::sleep(Duration::from_secs(1)).await } } => None,
        };
        drop(io);
        let (got, _client) = read.await.unwrap();
        feed.abort();
        (got, end)
    }

    /// The third security review (F-C): at 120 s a MiB (8.7 KB/s) a phone
    /// on EDGE (about 5 KB/s) was closed `1008 too slow` in its first sync
    /// of a few MiB. At 300 s a MiB, 4 KB/s takes 4 MiB whole (in about
    /// 17 minutes); 2 KB/s, below the floor, is closed.
    #[tokio::test(start_paused = true)]
    async fn a_slow_honest_reader_takes_its_first_sync_and_one_below_the_floor_is_closed() {
        let (got, end) = first_sync_at(4_000).await;
        assert!(end.is_none(), "4 KB/s is above the floor: {end:?}");
        assert!(got >= 4 << 20, "{got}");
        let (got, end) = first_sync_at(2_000).await;
        assert!(matches!(end, Some(End::Slow)), "{end:?}");
        assert!(got < 4 << 20, "closed before it read them all: {got}");
    }

    /// A second security review: a client that read a byte a second made
    /// progress, so its queue was never stalled, and the answers waiting
    /// for it held their memory for ever. What is queued is written within
    /// `net.drain_per_mib_secs` a MiB written, or the connection ends
    /// `1008 too slow` (before `net.idle_secs`, which a byte now and then
    /// from the client would put off too).
    #[tokio::test(start_paused = true)]
    async fn a_client_that_reads_a_byte_a_second_is_closed_too_slow() {
        use tokio::io::AsyncReadExt;
        let (mut client, server) = tokio::io::duplex(64);
        let out = Outbound::new(1, crate::outbound::Caps { frames: 16, live_bytes: 1 << 20, answer_bytes: 1 << 20 }, Arc::new(Stats::default()));
        // A byte now and then from the client would put off the idle end:
        // the drain is what ends it.
        let mut io = Io::new(server, out.clone(), Tun { idle: Duration::from_secs(86_400), ..tun() }, Arc::new(Stats::default()));
        for _ in 0..4 {
            out.try_send(Bytes::from(vec![b'x'; 10_000])).unwrap();
        }
        let read = tokio::spawn(async move {
            let mut b = [0u8; 1];
            let mut got = 0u64;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if client.read_exact(&mut b).await.is_err() {
                    break got;
                }
                got += 1;
            }
        });
        let Err(stop) = poll_fn(|cx| io.poll_step(cx, Mode::Read)).await else {
            panic!("nothing is whole from the client");
        };
        assert!(matches!(stop.end, End::Slow), "{:?}", stop.end);
        assert_eq!(stop.close.as_ref().map(|(c, r)| (*c, r.as_ref())), Some((close::SLOW, "too slow")));
        drop(io);
        let got = read.await.unwrap();
        assert!(got < 40_000, "closed long before the queue was read: {got} bytes");
    }
}
