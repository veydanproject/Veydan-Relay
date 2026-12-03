// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The way to a connection from anywhere: its queue of frames out.
//!
//! One queue a connection, of `net.client_queue_frames` frames of each of
//! two sorts, of `net.client_queue_bytes` bytes of the live ones and of
//! `net.client_queue_answer_bytes` bytes of the answers, so that a client
//! that is catching up on its answers is not taken for a slow one:
//!
//! - an answer to the client's own frame ([`Outbound::send`]) waits for
//!   room, of frames and of bytes: the handler is held back, and with it the
//!   reading of the client, so a client that does not read holds at most
//!   those bytes of answers, however large the answer it asked;
//! - a frame from elsewhere ([`Outbound::try_send`], the live events) never
//!   waits: when the queue is full the client reads too slowly, the frame
//!   is refused with [`SendError::Full`] and the connection is closed with
//!   [`crate::close::SLOW`]; the frames still queued are thrown away.
//!
//! A frame is a [`Bytes`] of the text: one serialised EVENT is shared by
//! every connection it goes to, and copied once, into the socket's batch.
//! An empty queue holds no memory.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Context;
use std::time::Duration;

use bytes::Bytes;
use futures_util::task::AtomicWaker;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::frame;
use crate::stats::{self, Stats};

/// Why a frame was not queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    /// The queue was full: the connection is being closed as too slow.
    Full,
    /// The connection is closing or closed.
    Closed,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            SendError::Full => "the queue to the client is full; the connection is closed",
            SendError::Closed => "the connection is closed",
        })
    }
}

impl std::error::Error for SendError {}

/// How a connection is to end, asked from outside its task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Ending {
    /// Send what is queued, then this close frame.
    Close(u16, Cow<'static, str>),
    /// Too slow: what is queued is thrown away.
    Slow,
    /// The server stops: what is queued is thrown away, 1001 is sent.
    Shutdown,
}

struct State {
    /// The frames, and whether each came by `try_send`.
    queue: VecDeque<(Bytes, bool)>,
    live: usize,
    /// The bytes of the live frames queued.
    live_bytes: usize,
    answers: usize,
    /// The bytes of the answers queued.
    answer_bytes: usize,
    ending: Option<Ending>,
    /// Over: nothing is taken any more.
    shut: bool,
    wake_at: Option<Instant>,
    /// An answer waits for room.
    waiting: bool,
    /// Since when an answer waits for room without one queued, and what
    /// the socket had taken then ([`Outbound::stalled`]).
    room_wait: Option<(Instant, u64)>,
}

pub(crate) struct Shared {
    state: Mutex<State>,
    /// The connection's task.
    task: AtomicWaker,
    /// The answers that wait for room.
    room: Notify,
    /// Those that wait for the end of the connection ([`Outbound::closed`]).
    ended: Notify,
    conn_id: u64,
    cap: usize,
    cap_bytes: usize,
    cap_answer_bytes: usize,
    stats: Arc<Stats>,
    /// The bytes the socket took so far (frames, pings and all).
    written: AtomicU64,
}

/// The room of one queue (the settings of `net`).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Caps {
    /// `client_queue_frames`: frames of each sort.
    pub frames: usize,
    /// `client_queue_bytes`: bytes of the live frames.
    pub live_bytes: usize,
    /// `client_queue_answer_bytes`: bytes of the answers.
    pub answer_bytes: usize,
}

/// A cheap handle (one `Arc`) to queue frames to one connection, from its
/// handler or from any other task.
#[derive(Clone)]
pub struct Outbound {
    sh: Arc<Shared>,
}

impl std::fmt::Debug for Outbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Outbound").field("conn_id", &self.sh.conn_id).finish_non_exhaustive()
    }
}

impl Outbound {
    pub(crate) fn new(conn_id: u64, caps: Caps, stats: Arc<Stats>) -> Self {
        let state = State {
            queue: VecDeque::new(),
            live: 0,
            live_bytes: 0,
            answers: 0,
            answer_bytes: 0,
            ending: None,
            shut: false,
            wake_at: None,
            waiting: false,
            room_wait: None,
        };
        Self {
            sh: Arc::new(Shared {
                state: Mutex::new(state),
                task: AtomicWaker::new(),
                room: Notify::new(),
                ended: Notify::new(),
                conn_id,
                cap: caps.frames.max(1),
                cap_bytes: caps.live_bytes,
                cap_answer_bytes: caps.answer_bytes,
                stats,
                written: AtomicU64::new(0),
            }),
        }
    }

    /// The connection's id ([`crate::Peer::conn_id`]).
    pub fn conn_id(&self) -> u64 {
        self.sh.conn_id
    }

    /// Queues a frame from elsewhere (a live event) without waiting. A full
    /// queue closes the connection as too slow.
    pub fn try_send(&self, text: Bytes) -> Result<(), SendError> {
        let mut s = self.sh.lock();
        if s.shut || s.ending.is_some() {
            return Err(SendError::Closed);
        }
        // One frame alone always goes, however large.
        let too_many_bytes = s.live > 0 && s.live_bytes.saturating_add(text.len()) > self.sh.cap_bytes;
        if s.live >= self.sh.cap || too_many_bytes {
            s.ending = Some(Ending::Slow);
            drop(s);
            self.sh.task.wake();
            return Err(SendError::Full);
        }
        let was_empty = s.queue.is_empty();
        s.live_bytes += text.len();
        s.queue.push_back((text, true));
        s.live += 1;
        drop(s);
        if was_empty {
            self.sh.task.wake();
        }
        Ok(())
    }

    /// Queues an answer, waiting while the answers fill the queue, by their
    /// frames or by their bytes (one answer alone always goes, however
    /// large). Never [`SendError::Full`].
    pub async fn send(&self, text: Bytes) -> Result<(), SendError> {
        let len = text.len();
        let mut text = Some(text);
        let mut counted = false;
        loop {
            let room = self.sh.room.notified();
            tokio::pin!(room);
            room.as_mut().enable();
            {
                let mut s = self.sh.lock();
                if s.shut || s.ending.is_some() {
                    return Err(SendError::Closed);
                }
                let bytes_room = s.answers == 0 || s.answer_bytes.saturating_add(len) <= self.sh.cap_answer_bytes;
                if s.answers < self.sh.cap && bytes_room {
                    let was_empty = s.queue.is_empty();
                    s.queue.push_back((text.take().unwrap_or_default(), false));
                    s.answers += 1;
                    s.answer_bytes += len;
                    s.room_wait = None;
                    drop(s);
                    if was_empty {
                        self.sh.task.wake();
                    }
                    return Ok(());
                }
                if !bytes_room && !counted {
                    counted = true;
                    stats::inc(&self.sh.stats.answers_held_bytes);
                }
                s.waiting = true;
                if s.room_wait.is_none() {
                    s.room_wait = Some((Instant::now(), self.sh.written.load(Ordering::Relaxed)));
                }
            }
            room.await;
        }
    }

    /// Queues a frame of an answer without waiting, whatever the room: for
    /// frames the caller has bounded already (the live events held behind
    /// a stored answer, sent after its `EOSE`). Counted as an answer, so
    /// the next [`Outbound::send`] waits until they are written; never
    /// [`SendError::Full`].
    pub fn push(&self, text: Bytes) -> Result<(), SendError> {
        let mut s = self.sh.lock();
        if s.shut || s.ending.is_some() {
            return Err(SendError::Closed);
        }
        let was_empty = s.queue.is_empty();
        s.answer_bytes += text.len();
        s.queue.push_back((text, false));
        s.answers += 1;
        drop(s);
        if was_empty {
            self.sh.task.wake();
        }
        Ok(())
    }

    /// [`Outbound::close`], and whether this call closed it (not one before).
    pub fn close_first(&self, code: u16, reason: impl Into<Cow<'static, str>>) -> bool {
        let mut s = self.sh.lock();
        if s.shut || s.ending.is_some() {
            return false;
        }
        s.ending = Some(Ending::Close(code, reason.into()));
        drop(s);
        self.sh.task.wake();
        self.sh.ended.notify_waiters();
        true
    }

    /// Closes the connection: what is queued goes first, then a close frame
    /// of `code` and `reason`. A second call changes nothing.
    pub fn close(&self, code: u16, reason: impl Into<Cow<'static, str>>) {
        let mut s = self.sh.lock();
        if s.shut || s.ending.is_some() {
            return;
        }
        s.ending = Some(Ending::Close(code, reason.into()));
        drop(s);
        self.sh.task.wake();
        self.sh.ended.notify_waiters();
    }

    /// Has [`crate::Handler::wake`] called at `at` (in place of any time
    /// asked before).
    pub fn wake_at(&self, at: Instant) {
        self.sh.lock().wake_at = Some(at);
        self.sh.task.wake();
    }

    /// [`Outbound::wake_at`] `after` from now.
    pub fn wake_after(&self, after: Duration) {
        self.wake_at(Instant::now() + after);
    }

    /// Forgets the time asked.
    pub fn cancel_wake(&self) {
        self.sh.lock().wake_at = None;
    }

    /// Waits until the connection is closing or closed ([`Outbound::is_closed`]):
    /// what serves it alone (its stored answers, their waits for room and
    /// for turns of the store) races this and ends with it.
    pub async fn closed(&self) {
        loop {
            let ended = self.sh.ended.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if self.is_closed() {
                return;
            }
            ended.await;
        }
    }

    /// Closing or closed: a frame is no more taken.
    pub fn is_closed(&self) -> bool {
        let s = self.sh.lock();
        s.shut || s.ending.is_some()
    }

    /// Frames waiting to be written.
    pub fn queued(&self) -> usize {
        self.sh.lock().queue.len()
    }

    /// The bytes the socket of the connection took so far: what the client
    /// read, as the rule of `net.drain_per_mib_secs` counts it. The frames
    /// leave the queue a batch at a time (`net.max_frame_bytes`), so the
    /// room of the queue comes back in steps; this comes as the client reads.
    pub fn written(&self) -> u64 {
        self.sh.written.load(Ordering::Relaxed)
    }

    /// How long an answer has waited for room in this queue while the socket
    /// took fewer than `least` bytes: `None` when no answer waits. Bytes taken
    /// count from the last look that found `least` taken (or from the start
    /// of the wait), so one that reads nearly nothing for that long is told
    /// from one whose socket takes its bytes in steps (the buffers of the
    /// kernel, a proxy, a loss on the way): a reader of a few KB a second
    /// starts its time again at each look.
    pub fn stalled(&self, least: u64) -> Option<Duration> {
        let mut s = self.sh.lock();
        let (at, mark) = s.room_wait?;
        let now = Instant::now();
        let written = self.sh.written.load(Ordering::Relaxed);
        if written.saturating_sub(mark) >= least {
            s.room_wait = Some((now, written));
            return Some(Duration::ZERO);
        }
        Some(now.saturating_duration_since(at))
    }

    pub(crate) fn note_written(&self, n: u64) {
        self.sh.written.fetch_add(n, Ordering::Relaxed);
    }

    // The connection's own side.

    /// Registers the task to be woken; before every look at the state.
    pub(crate) fn register(&self, cx: &Context<'_>) {
        self.sh.task.register(cx.waker());
    }

    pub(crate) fn ending(&self) -> Option<Ending> {
        self.sh.lock().ending.clone()
    }

    pub(crate) fn wake_due(&self) -> Option<Instant> {
        self.sh.lock().wake_at
    }

    /// Takes the time asked when it has come.
    pub(crate) fn take_wake(&self, now: Instant) -> bool {
        let mut s = self.sh.lock();
        match s.wake_at {
            Some(at) if at <= now => {
                s.wake_at = None;
                true
            }
            _ => false,
        }
    }

    /// Writes queued frames into `out` while it is below `budget` bytes
    /// (one frame at least); the frames and payload bytes taken.
    pub(crate) fn drain_into(&self, out: &mut Vec<u8>, budget: usize) -> (u64, u64) {
        let mut s = self.sh.lock();
        let (mut frames, mut bytes) = (0u64, 0u64);
        let mut freed = false;
        while out.is_empty() || out.len() < budget {
            let Some((text, live)) = s.queue.pop_front() else { break };
            frame::put_frame(out, frame::OP_TEXT, &text);
            if live {
                s.live -= 1;
                s.live_bytes -= text.len();
            } else {
                s.answers -= 1;
                s.answer_bytes -= text.len();
                freed = true;
            }
            frames += 1;
            bytes += text.len() as u64;
        }
        if s.queue.is_empty() && s.queue.capacity() > 0 {
            s.queue = VecDeque::new();
        }
        let notify = freed && s.waiting;
        if notify {
            s.waiting = false;
        }
        drop(s);
        if notify {
            self.sh.room.notify_waiters();
        }
        (frames, bytes)
    }

    /// The end: nothing is taken any more, the waiting answers are told.
    pub(crate) fn shut(&self) {
        let mut s = self.sh.lock();
        s.shut = true;
        s.queue = VecDeque::new();
        s.live = 0;
        s.live_bytes = 0;
        s.answers = 0;
        s.answer_bytes = 0;
        s.waiting = false;
        s.room_wait = None;
        drop(s);
        self.sh.room.notify_waiters();
        self.sh.ended.notify_waiters();
    }

    /// Asks the end from inside the crate (shutdown), as `close`.
    pub(crate) fn end_with(&self, ending: Ending) {
        let mut s = self.sh.lock();
        if s.shut || s.ending.is_some() {
            return;
        }
        s.ending = Some(ending);
        drop(s);
        self.sh.task.wake();
        self.sh.ended.notify_waiters();
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A queue of `frames` frames, `live_bytes` of live ones, 1 MiB of answers.
    fn q(id: u64, frames: usize, live_bytes: usize) -> Outbound {
        Outbound::new(id, Caps { frames, live_bytes, answer_bytes: 1 << 20 }, Arc::new(Stats::default()))
    }

    #[tokio::test]
    async fn answers_wait_for_room_of_bytes_and_one_large_answer_goes_alone() {
        let stats = Arc::new(Stats::default());
        let out = Outbound::new(3, Caps { frames: 100, live_bytes: 1 << 20, answer_bytes: 10 }, stats.clone());
        out.send(Bytes::from(vec![b'x'; 50])).await.unwrap();
        let o2 = out.clone();
        let waiting = tokio::spawn(async move { o2.send(Bytes::from_static(b"next")).await });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "past the bytes, the next answer waits; the connection stays");
        assert_eq!(out.ending(), None);
        assert_eq!(stats.answers_held_bytes.load(std::sync::atomic::Ordering::Relaxed), 1, "counted once");
        let mut buf = Vec::new();
        out.drain_into(&mut buf, 1 << 20);
        waiting.await.unwrap().unwrap();
        out.send(Bytes::from_static(b"12345")).await.unwrap();
        assert_eq!(out.queued(), 2, "under the bytes, answers go together");
    }

    #[test]
    fn a_full_live_queue_closes_as_slow() {
        let out = q(7, 2, 1 << 20);
        assert_eq!(out.try_send(Bytes::from_static(b"a")), Ok(()));
        assert_eq!(out.try_send(Bytes::from_static(b"b")), Ok(()));
        assert_eq!(out.try_send(Bytes::from_static(b"c")), Err(SendError::Full));
        assert_eq!(out.ending(), Some(Ending::Slow));
        assert_eq!(out.try_send(Bytes::from_static(b"d")), Err(SendError::Closed));
    }

    #[test]
    fn too_many_live_bytes_close_as_slow_but_one_large_frame_goes() {
        let out = q(7, 100, 10);
        assert_eq!(out.try_send(Bytes::from(vec![b'x'; 50])), Ok(()), "alone, it goes");
        let mut buf = Vec::new();
        out.drain_into(&mut buf, 1 << 20);
        assert_eq!(out.try_send(Bytes::from_static(b"12345")), Ok(()));
        assert_eq!(out.try_send(Bytes::from_static(b"12345")), Ok(()));
        assert_eq!(out.try_send(Bytes::from_static(b"1")), Err(SendError::Full));
        assert_eq!(out.ending(), Some(Ending::Slow));
    }

    #[tokio::test]
    async fn a_pushed_frame_never_closes_and_the_next_answer_waits_for_it() {
        let out = q(1, 2, 1 << 20);
        for _ in 0..5 {
            assert_eq!(out.push(Bytes::from_static(b"held")), Ok(()), "past the room, no close");
        }
        assert_eq!(out.ending(), None);
        assert_eq!(out.try_send(Bytes::from_static(b"live")), Ok(()), "the live room is its own");
        let o2 = out.clone();
        let waiting = tokio::spawn(async move { o2.send(Bytes::from_static(b"answer")).await });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "an answer waits while the pushed ones fill the room");
        let mut buf = Vec::new();
        out.drain_into(&mut buf, 1 << 20);
        waiting.await.unwrap().unwrap();
        out.close(1000, "");
        assert_eq!(out.push(Bytes::new()), Err(SendError::Closed));
    }

    #[tokio::test]
    async fn answers_wait_for_room_and_do_not_count_as_live() {
        let out = q(1, 1, 1 << 20);
        out.send(Bytes::from_static(b"one")).await.unwrap();
        // The live frame has its own room.
        out.try_send(Bytes::from_static(b"live")).unwrap();
        let o2 = out.clone();
        let waiting = tokio::spawn(async move { o2.send(Bytes::from_static(b"two")).await });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        let mut buf = Vec::new();
        let (n, _) = out.drain_into(&mut buf, 1);
        assert_eq!(n, 1, "one frame at least");
        waiting.await.unwrap().unwrap();
        assert_eq!(out.queued(), 2);
        out.shut();
        assert_eq!(out.send(Bytes::new()).await, Err(SendError::Closed));
    }

    /// The judgment of a holder that does not read: how long an answer has
    /// waited for room while the socket took fewer than `least` bytes; a
    /// socket that took them starts the time again, an answer queued ends it.
    #[tokio::test(start_paused = true)]
    async fn an_answer_waiting_for_room_is_timed_by_what_the_socket_takes() {
        let out = Outbound::new(9, Caps { frames: 100, live_bytes: 1 << 20, answer_bytes: 10 }, Arc::new(Stats::default()));
        out.send(Bytes::from_static(b"0123456789")).await.unwrap();
        assert_eq!(out.stalled(100), None, "nothing waits");
        let waiting = {
            let out = out.clone();
            tokio::spawn(async move { out.send(Bytes::from_static(b"next")).await })
        };
        while out.stalled(100).is_none() {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(out.stalled(100), Some(Duration::from_secs(10)));
        out.note_written(99);
        assert_eq!(out.stalled(100), Some(Duration::from_secs(10)), "fewer than least: nearly nothing");
        out.note_written(1);
        assert_eq!(out.stalled(100), Some(Duration::ZERO), "least taken: the time starts again");
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(out.stalled(100), Some(Duration::from_secs(3)));
        let mut sink = Vec::new();
        out.drain_into(&mut sink, 1 << 20);
        waiting.await.unwrap().unwrap();
        assert_eq!(out.stalled(100), None, "queued: no answer waits");
    }
}
