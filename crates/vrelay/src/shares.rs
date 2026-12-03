// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The shares of the budgets of the process (a second security review:
//! the first round bounded one request, not what one connection, one
//! address or a handful of them could take of a budget of the process).
//!
//! - An address is an IPv4 address or an IPv6 prefix of
//!   `NET_IP6_PREFIX_BITS` (one host); a net, an IPv6 prefix of
//!   `SUBS_NET_PREFIX_BITS` (one site; for IPv4 the address itself). Each
//!   has an [`Addr`]: its connections, its live keys, its turns of the
//!   store, its buckets of events and of new keys, and what it holds of
//!   the room of the answers. An address with no connection is kept while
//!   a bucket of it is not full again, so connecting anew starts from what
//!   the address has left, never from a full bucket.
//! - [`Room`]: the bytes of the stored answers read and not yet queued to
//!   their connections (`SUBS_ANSWER_BYTES`), with a share of a connection,
//!   of an address and of a net. Room is reserved before a page is read,
//!   given back as its events are queued. A page reserved ahead of the
//!   answer's turn leaves one page of every share free, so an answer whose
//!   turn it is always finds room among its own. The net tier is IPv6's
//!   alone: an IPv4 address is its own net, its share `SUBS_ANSWER_ADDR_BYTES`.
//! - When a share is full the answer waits for room, the answers of one
//!   address in the order they came (one queue an address: a connection
//!   asks one page at a time, so the connections take turns), as long as its
//!   connection is open: room comes back as frames go out, so honest readers
//!   behind one address are slower together, never closed for each other.
//!   Only a holder that reads nothing is closed for another (`1008 too
//!   slow`): an answer of it has waited for room in its queue at least
//!   `SUBS_ANSWER_STUCK_MS` while its socket took fewer than
//!   `SUBS_ANSWER_STUCK_BYTES` (a test of two regions: 800 honest
//!   clients of one address were closed 20 a second when a socket that took
//!   less than 3.5 KB in one window of three seconds was taken for one that
//!   does not read). Of those, the one that holds the most. A page of at
//!   most `SUBS_ANSWER_SMALL_BYTES` is read without waiting for the room of
//!   the process (its shares still count), `SUBS_ANSWER_SMALL_AT_ONCE` at
//!   once.

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant as StdInstant;

use tokio::sync::{Notify, Semaphore};
use vrelay_config::Config;
use vrelay_net::{close, Outbound};
use vrelay_policy::Bucket;

use crate::metrics::{add, Counters};
use crate::relay::lock;



/// The buckets of an address.
pub(crate) struct Buckets {
    pub(crate) events: Bucket,
    pub(crate) bytes: Bucket,
    pub(crate) churn: Bucket,
}

/// One address (or one net) and what it holds.
pub(crate) struct Addr {
    pub(crate) ip: IpAddr,
    conns: AtomicUsize,
    /// Live keys of its connections' subscriptions.
    pub(crate) keys: AtomicUsize,
    /// Bytes of the room of the answers it holds (changed under the lock of
    /// the room).
    room: AtomicUsize,
    /// Its turns of the store (`SUBS_READS_PER_ADDR`) and heavy ones.
    pub(crate) reads: Semaphore,
    pub(crate) heavy: Semaphore,
    pub(crate) buckets: Mutex<Buckets>,
}

impl Addr {
    pub(crate) fn new(ip: IpAddr, c: &Config) -> Addr {
        let l = &c.limits;
        Addr {
            ip,
            conns: AtomicUsize::new(0),
            keys: AtomicUsize::new(0),
            room: AtomicUsize::new(0),
            reads: Semaphore::new(c.subs.reads_per_addr.max(1)),
            heavy: Semaphore::new(c.subs.heavy_reads_per_addr.max(1)),
            buckets: Mutex::new(Buckets {
                events: Bucket::with_burst(u64::from(l.addr_events_per_min), l.addr_events_burst as u64),
                bytes: Bucket::with_burst(l.addr_event_rate_bytes as u64, l.addr_event_burst_bytes as u64),
                churn: Bucket::with_burst(u64::from(c.subs.addr_key_churn_per_min), u64::from(c.subs.addr_key_churn_per_min)),
            }),
        }
    }

    /// Bytes of the room it holds now.
    pub(crate) fn room(&self) -> usize {
        self.room.load(Ordering::Relaxed)
    }

    fn quiet_and_full(&self, at: StdInstant) -> bool {
        if self.conns.load(Ordering::Relaxed) > 0 {
            return false;
        }
        let mut b = lock(&self.buckets);
        b.events.is_full(at) && b.bytes.is_full(at) && b.churn.is_full(at)
    }
}

/// The addresses and nets with a connection, and the quiet ones kept.
#[derive(Default)]
pub(crate) struct Addrs {
    addrs: Mutex<HashMap<IpAddr, Arc<Addr>>>,
    nets: Mutex<HashMap<IpAddr, Arc<Addr>>>,
}

impl Addrs {
    /// A connection of `ip`: its address and its net.
    pub(crate) fn join(&self, ip: IpAddr, c: &Config) -> (Arc<Addr>, Arc<Addr>) {
        let addr_ip = vrelay_net::addr_group(ip, u32::try_from(c.net.ip6_prefix_bits).unwrap_or(128));
        let net_ip = vrelay_net::addr_group(ip, u32::try_from(c.subs.net_prefix_bits).unwrap_or(128));
        let get = |m: &Mutex<HashMap<IpAddr, Arc<Addr>>>, at: IpAddr| {
            let a = lock(m).entry(at).or_insert_with(|| Arc::new(Addr::new(at, c))).clone();
            a.conns.fetch_add(1, Ordering::Relaxed);
            a
        };
        (get(&self.addrs, addr_ip), get(&self.nets, net_ip))
    }

    /// A connection of these went away: one with no other connection and
    /// full buckets is forgotten now, else kept for the sweep.
    /// At most `NET_MAX_CONNECTIONS` quiet ones are kept: past it one is let
    /// go at once.
    pub(crate) fn leave(&self, addr: &Arc<Addr>, net: &Arc<Addr>, c: &Config) {
        let most = c.net.max_connections;
        let at = StdInstant::now();
        for (m, a) in [(&self.addrs, addr), (&self.nets, net)] {
            a.conns.fetch_sub(1, Ordering::Relaxed);
            let mut m = lock(m);
            let quiet = a.quiet_and_full(at) || (m.len() > most && a.conns.load(Ordering::Relaxed) == 0);
            if quiet && m.get(&a.ip).is_some_and(|x| Arc::ptr_eq(x, a)) {
                m.remove(&a.ip);
            }
        }
    }

    /// The quiet ones whose buckets are full again are let go.
    pub(crate) fn sweep(&self) {
        let at = StdInstant::now();
        for m in [&self.addrs, &self.nets] {
            lock(m).retain(|_, a| !a.quiet_and_full(at));
        }
    }

    /// The live keys of the address `ip` (grouped already), if kept.
    pub(crate) fn keys_of(&self, ip: IpAddr) -> Option<usize> {
        lock(&self.addrs).get(&ip).map(|a| a.keys.load(Ordering::Relaxed))
    }

    /// Addresses and nets kept now.
    pub(crate) fn len(&self) -> (usize, usize) {
        (lock(&self.addrs).len(), lock(&self.nets).len())
    }
}

/// Who holds room: a connection, its address and its net.
pub(crate) struct Holder {
    pub(crate) conn: u64,
    pub(crate) out: Option<Outbound>,
    pub(crate) addr: Arc<Addr>,
    pub(crate) net: Arc<Addr>,
}

/// The shares of the room, from the settings at the time of a call.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Caps {
    pub conn: usize,
    pub addr: usize,
    pub net: usize,
    pub page: usize,
    pub small: usize,
    pub small_at_once: usize,
    /// `SUBS_ANSWER_AHEAD_PERCENT`: of every share, what pages read ahead
    /// of their answer's turn may hold.
    pub ahead_percent: usize,
    /// `SUBS_ANSWER_STUCK_MS`: an answer waits for room in the queue of its
    /// connection this long while its socket takes fewer than `stuck_bytes`,
    /// and the connection is taken for one that does not read.
    pub stuck: std::time::Duration,
    /// `SUBS_ANSWER_STUCK_BYTES`.
    pub stuck_bytes: u64,
}

impl Caps {
    pub(crate) fn of(c: &Config, total: usize) -> Caps {
        let s = &c.subs;
        // The net of IPv6 holds its addresses (a rule of the config); an
        // IPv4 address has no net tier.
        let net = s.answer_net_bytes.min(total);
        let addr = s.answer_addr_bytes.min(total);
        let conn = s.answer_conn_bytes.min(addr);
        Caps {
            conn,
            addr,
            net,
            page: s.answer_page_bytes.min(conn).max(1),
            small: s.answer_small_bytes,
            small_at_once: s.answer_small_at_once.max(1),
            ahead_percent: s.answer_ahead_percent,
            stuck: s.answer_stuck_ms,
            stuck_bytes: s.answer_stuck_bytes as u64,
        }
    }

    /// How often a waiting answer looks again for a holder that does not
    /// read, and for its connection closed.
    fn look(&self) -> std::time::Duration {
        self.stuck / 16
    }
}

/// Whether the net tier counts for `who`: IPv6 only.
fn has_net(who: &Holder) -> bool {
    who.net.ip.is_ipv6()
}

/// Why room was not had.
#[derive(Debug, PartialEq, Eq)]
enum Short {
    /// Its own connection holds its share: what it sends gives it back.
    Own,
    /// A share of others (its address, its net, the process) is full.
    Shared,
    /// Another connection of its address waits before it.
    Queued,
}

#[derive(Default)]
struct State {
    /// Bytes held of the process, without the small pages.
    used: usize,
    /// Small pages in flight and their bytes.
    small: usize,
    small_bytes: usize,
    /// What each connection holds.
    conns: HashMap<u64, Held>,
    /// The answers waiting for room, an address at a time, in the order
    /// they came: the connection, the way to see it closed, and the waiter
    /// (to wake the next of the address when one leaves).
    queues: HashMap<IpAddr, VecDeque<(u64, Option<Outbound>, u64)>>,
    /// Every waiter and its wake, and the order they are woken in: room
    /// given back wakes as many as it may serve, from the front, each put
    /// at the back (a capacity test of a restart: every page given back
    /// woke every waiter, each taking this lock, while 19 000 connections
    /// waited; serve burned two cores and its reads were late).
    waiters: HashMap<u64, Arc<Notify>>,
    wake_order: VecDeque<u64>,
    next_waiter: u64,
    /// When the holders were last walked for one that does not read.
    walked: Option<StdInstant>,
}

impl State {
    /// Whether `who` may take room of its address now: no answer of another
    /// connection of the address waits before it. A head whose connection
    /// is gone is let go.
    fn first_of_addr(&mut self, who: &Holder) -> bool {
        let Some(q) = self.queues.get_mut(&who.addr.ip) else { return true };
        while q.front().is_some_and(|(c, out, _)| *c != who.conn && out.as_ref().is_some_and(Outbound::is_closed)) {
            q.pop_front();
        }
        let first = q.front().is_none_or(|(c, _, _)| *c == who.conn);
        if q.is_empty() {
            self.queues.remove(&who.addr.ip);
        }
        first
    }

    /// Wakes `n` waiters from the front of the order, each put at the back.
    fn wake(&mut self, n: usize) {
        let mut woken = 0;
        let mut looked = 0;
        let len = self.wake_order.len();
        while woken < n && looked < len {
            looked += 1;
            let Some(id) = self.wake_order.pop_front() else { break };
            if let Some(w) = self.waiters.get(&id) {
                w.notify_one();
                self.wake_order.push_back(id);
                woken += 1;
            }
        }
    }

    /// Wakes the waiter `id`, if it still waits.
    fn wake_one(&self, id: u64) {
        if let Some(w) = self.waiters.get(&id) {
            w.notify_one();
        }
    }
}

/// What one connection holds of the room.
struct Held {
    bytes: usize,
    /// The way to close it; `None`: the relay's own.
    out: Option<Outbound>,
    addr: IpAddr,
    net: IpAddr,
}

/// The room of the stored answers (`SUBS_ANSWER_BYTES` and its shares).
pub(crate) struct Room {
    total: usize,
    state: Mutex<State>,
    /// A page (`SUBS_ANSWER_PAGE_BYTES`): room given back wakes one waiter
    /// for each page of it, and one more.
    wake_bytes: usize,
}

impl Room {
    pub(crate) fn new(total: usize) -> Room {
        Room { total: total.max(1), state: Mutex::new(State::default()), wake_bytes: 0 }
    }

    /// The room, one waiter woken for each `bytes` given back.
    pub(crate) fn waking_every(mut self, bytes: usize) -> Room {
        self.wake_bytes = bytes;
        self
    }

    pub(crate) fn total(&self) -> usize {
        self.total
    }

    /// What is free of the process now.
    pub(crate) fn free(&self) -> usize {
        self.total.saturating_sub(lock(&self.state).used)
    }

    /// Bytes held now: of the process, and of the small pages.
    pub(crate) fn held(&self) -> (usize, usize) {
        let s = lock(&self.state);
        (s.used, s.small_bytes)
    }

    /// Answers waiting for room now.
    pub(crate) fn waiting(&self) -> usize {
        lock(&self.state).waiters.len()
    }

    /// `n` bytes for `who`; `ahead`: a page read before its answer's turn.
    /// Pages read ahead hold at most `SUBS_ANSWER_AHEAD_PERCENT` of every
    /// share and of the small pages, a page of each left at least: the rest
    /// is for the answers whose turn it is, which alone send and give room
    /// back (a capacity test of a restart: pages read ahead took the room
    /// and every small page, one page was left to 19 000 answers in turn,
    /// and no answer finished).
    fn try_take(&self, who: &Holder, n: usize, caps: &Caps, ahead: bool) -> Result<bool, Short> {
        let mut s = lock(&self.state);
        let cap = |share: usize| if ahead { (share / 100).saturating_mul(caps.ahead_percent).min(share.saturating_sub(caps.page)) } else { share };
        let mine = s.conns.get(&who.conn).map_or(0, |c| c.bytes);
        // A page is never larger than a share (`Caps::of`): alone it fits.
        if mine.saturating_add(n) > cap(caps.conn) {
            return Err(Short::Own);
        }
        if !s.first_of_addr(who) {
            return Err(Short::Queued);
        }
        let net_full = has_net(who) && who.net.room().saturating_add(n) > cap(caps.net);
        if who.addr.room().saturating_add(n) > cap(caps.addr) || net_full {
            return Err(Short::Shared);
        }
        let small_slots = if ahead { (caps.small_at_once.saturating_mul(caps.ahead_percent) / 100).min(caps.small_at_once.saturating_sub(1)) } else { caps.small_at_once };
        let small = n <= caps.small && s.small < small_slots;
        if !small && s.used.saturating_add(n) > cap(self.total) {
            return Err(Short::Shared);
        }
        if small {
            s.small += 1;
            s.small_bytes += n;
        } else {
            s.used += n;
        }
        let e = s.conns.entry(who.conn).or_insert_with(|| Held { bytes: 0, out: who.out.clone(), addr: who.addr.ip, net: who.net.ip });
        e.bytes += n;
        who.addr.room.fetch_add(n, Ordering::Relaxed);
        who.net.room.fetch_add(n, Ordering::Relaxed);
        Ok(small)
    }

    /// Gives back `n` bytes of `who`: of a small page (`small`; `ends`: the
    /// last of it), else of the process; wakes the waiters it may serve.
    fn give(&self, who: &Holder, n: usize, small: bool, ends: bool) {
        if n == 0 && !ends {
            return;
        }
        let mut s = lock(&self.state);
        if small {
            s.small_bytes = s.small_bytes.saturating_sub(n);
            if ends {
                s.small = s.small.saturating_sub(1);
            }
        } else {
            s.used = s.used.saturating_sub(n);
        }
        if let Some(e) = s.conns.get_mut(&who.conn) {
            e.bytes = e.bytes.saturating_sub(n);
            if e.bytes == 0 {
                s.conns.remove(&who.conn);
            }
        }
        who.addr.room.fetch_sub(n.min(who.addr.room()), Ordering::Relaxed);
        who.net.room.fetch_sub(n.min(who.net.room()), Ordering::Relaxed);
        if !s.waiters.is_empty() {
            let pages = n / self.wake_bytes.max(1);
            s.wake(pages.saturating_add(usize::from(ends)).saturating_add(1));
        }
    }

    /// A waiter: its wake, and its number.
    fn waiter_in(&self, wake: &Arc<Notify>) -> u64 {
        let mut s = lock(&self.state);
        s.next_waiter += 1;
        let id = s.next_waiter;
        s.waiters.insert(id, wake.clone());
        s.wake_order.push_back(id);
        id
    }

    /// The waiter `id` waits no more.
    fn waiter_out(&self, id: u64) {
        let mut s = lock(&self.state);
        s.waiters.remove(&id);
        // The numbers of those gone are let go as they come to the front;
        // the order is never more than twice the waiters.
        if s.wake_order.len() > 2 * s.waiters.len() + 1 {
            let State { waiters, wake_order, .. } = &mut *s;
            wake_order.retain(|i| waiters.contains_key(i));
        }
    }

    /// `who` (its waiter `id`) waits for room of its address: in the queue
    /// of the address after those that came before it.
    fn enter(&self, who: &Holder, id: u64) {
        lock(&self.state).queues.entry(who.addr.ip).or_default().push_back((who.conn, who.out.clone(), id));
    }

    /// The waiter `id` of `who` leaves the queue of its address (it has its
    /// room, or gave up); the next of the address is woken.
    fn leave(&self, who: &Holder, id: u64) {
        let mut s = lock(&self.state);
        let next = s.queues.get_mut(&who.addr.ip).and_then(|q| {
            if let Some(i) = q.iter().position(|(_, _, w)| *w == id) {
                q.remove(i);
            }
            q.front().map(|(_, _, w)| *w)
        });
        if s.queues.get(&who.addr.ip).is_some_and(VecDeque::is_empty) {
            s.queues.remove(&who.addr.ip);
        }
        if let Some(w) = next {
            s.wake_one(w);
        }
    }

    /// The share `who` waits for is full: of the connections of that share
    /// that hold room and do not read at all ([`Held::stuck`]), the one that
    /// holds the most is closed `1008 too slow` (its answers end, their room
    /// is given back). A connection that reads, however slowly or in
    /// whatever steps, is never closed for another: the asker waits for the
    /// room it gives back. Whether one was. The holders are walked at most
    /// once every `SUBS_ANSWER_STUCK_MS` / 256 in the process, outside the
    /// lock of the room for what each connection tells (the walk of every
    /// holder by every waiting address under that lock was what serve spent
    /// its cores on in the capacity test).
    fn evict_for(&self, who: &Holder, caps: &Caps, c: &Counters) -> bool {
        let candidates: Vec<(usize, Outbound)> = {
            let mut s = lock(&self.state);
            let now = StdInstant::now();
            if s.walked.is_some_and(|t| now.duration_since(t) < caps.look() / 16) {
                return false;
            }
            s.walked = Some(now);
            let addr_full = who.addr.room().saturating_add(caps.page) > caps.addr;
            let net_full = has_net(who) && who.net.room().saturating_add(caps.page) > caps.net;
            s.conns
                .iter()
                .filter(|(id, h)| {
                    **id != who.conn && h.bytes > 0 && (!addr_full || h.addr == who.addr.ip) && (addr_full || !net_full || h.net == who.net.ip)
                })
                .filter_map(|(_, h)| h.out.clone().map(|o| (h.bytes, o)))
                .collect()
        };
        let largest = candidates
            .into_iter()
            .filter(|(_, o)| !o.is_closed() && o.stalled(caps.stuck_bytes).is_some_and(|d| d >= caps.stuck))
            .max_by_key(|(bytes, _)| *bytes)
            .map(|(_, o)| o);
        match largest {
            // Counted once, whichever asker closed it first.
            Some(out) if out.close_first(close::SLOW, "too slow") => {
                add(&c.answer_evicted);
                vrelay_config::rare!(warn, "a connection that read nothing while it held room of the answers closed for one that needs it");
                true
            }
            Some(_) => false,
            None => false,
        }
    }
}

/// The room one answer holds, given back as it goes and whole when dropped.
pub(crate) struct Hold<'a> {
    room: &'a Room,
    who: &'a Holder,
    /// Bytes held of the process (not small).
    bytes: usize,
    /// Small pages held, each with its bytes.
    small: Vec<usize>,
}

impl<'a> Hold<'a> {
    pub(crate) fn new(room: &'a Room, who: &'a Holder) -> Hold<'a> {
        Hold { room, who, bytes: 0, small: Vec::new() }
    }

    /// `n` more bytes now, if they are there (a read ahead of the turn:
    /// within `SUBS_ANSWER_AHEAD_PERCENT` of every share).
    pub(crate) fn try_grow(&mut self, n: usize, caps: &Caps, ahead: bool) -> bool {
        match self.room.try_take(self.who, n, caps, ahead) {
            Ok(small) => {
                self.note(n, small);
                true
            }
            Err(_) => false,
        }
    }

    fn note(&mut self, n: usize, small: bool) {
        if small {
            self.small.push(n);
        } else {
            self.bytes += n;
        }
    }

    /// `n` more bytes, waited for until `until` in the queue of the address
    /// (a full share of others: after the answers of the address that came
    /// before); woken by room given back (as many as it may serve, in
    /// turns) or every sixteenth of `SUBS_ANSWER_STUCK_MS`, when the first
    /// of its address also looks for a holder of the full share that does
    /// not read, to close it (its room comes back once its answers see it
    /// closed). False: none in time, or the connection closed.
    pub(crate) async fn grow(&mut self, n: usize, caps: &Caps, until: tokio::time::Instant, c: &Counters) -> bool {
        let mut looked: Option<tokio::time::Instant> = None;
        let wake = Arc::new(Notify::new());
        let waiter = Waiter { room: self.room, id: self.room.waiter_in(&wake) };
        let mut queued = InQueue { room: self.room, who: self.who, id: waiter.id, on: false };
        loop {
            let woken = wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            match self.room.try_take(self.who, n, caps, false) {
                Ok(small) => {
                    self.note(n, small);
                    return true;
                }
                Err(Short::Shared) => {
                    queued.enter();
                    if looked.is_none_or(|at| at.elapsed() >= caps.look()) {
                        looked = Some(tokio::time::Instant::now());
                        self.room.evict_for(self.who, caps, c);
                    }
                }
                // Behind another of its address: the first of them looks for
                // a holder that does not read, not every one of them.
                Err(Short::Queued) => queued.enter(),
                // Its own connection holds its share: what it sends gives
                // it back; it keeps no place before the others meanwhile.
                Err(Short::Own) => queued.leave(),
            }
            if self.who.out.as_ref().is_some_and(|o| o.is_closed()) {
                return false;
            }
            let next = until.min(tokio::time::Instant::now() + caps.look());
            if tokio::time::timeout_at(next, woken).await.is_err() && tokio::time::Instant::now() >= until {
                return false;
            }
        }
    }

    /// `n` of what is held given back (an event queued, a page smaller
    /// than reserved): of the small pages first, they bound the count.
    pub(crate) fn give(&mut self, n: usize) {
        let mut n = n;
        while n > 0 {
            let Some(last) = self.small.last_mut() else { break };
            let take = n.min(*last);
            *last -= take;
            n -= take;
            let ends = *last == 0;
            if ends {
                self.small.pop();
            }
            self.room.give(self.who, take, true, ends);
        }
        let n = n.min(self.bytes);
        if n > 0 {
            self.bytes -= n;
            self.room.give(self.who, n, false, false);
        }
    }
}

/// A waiter of the room, let go when dropped (an answer that ends while it
/// waits is woken no more).
struct Waiter<'a> {
    room: &'a Room,
    id: u64,
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.room.waiter_out(self.id);
    }
}

/// The place of a waiting answer in the queue of its address, left when it
/// is dropped (an answer that ends while it waits keeps no place).
struct InQueue<'a> {
    room: &'a Room,
    who: &'a Holder,
    id: u64,
    on: bool,
}

impl InQueue<'_> {
    fn enter(&mut self) {
        if !self.on {
            self.on = true;
            self.room.enter(self.who, self.id);
        }
    }

    fn leave(&mut self) {
        if self.on {
            self.on = false;
            self.room.leave(self.who, self.id);
        }
    }
}

impl Drop for InQueue<'_> {
    fn drop(&mut self) {
        self.leave();
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        for n in std::mem::take(&mut self.small) {
            self.room.give(self.who, n, true, true);
        }
        if self.bytes > 0 {
            self.room.give(self.who, self.bytes, false, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config::load_from([
            ("VRELAY_ENV_FILE", "/nonexistent"),
            ("VRELAY_GATE_REQUIRE_KEY", "no"),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
            ("VRELAY_SUBS_ANSWER_BYTES", "16777216"),
            ("VRELAY_SUBS_ANSWER_ADDR_BYTES", "8388608"),
            // As before the share of the pages read ahead: a page of each share left.
            ("VRELAY_SUBS_ANSWER_AHEAD_PERCENT", "100"),
        ])
        .unwrap()
    }

    fn holder(addrs: &Addrs, c: &Config, conn: u64, ip: &str) -> Holder {
        let (addr, net) = addrs.join(ip.parse().unwrap(), c);
        Holder { conn, out: None, addr, net }
    }

    /// The shares of the room: a connection its 4 MiB, an address its
    /// 8 MiB whatever its connections, a page read ahead of its turn
    /// leaves a page of every share free, and what is given back is free
    /// again for another.
    #[test]
    fn a_connection_and_an_address_take_their_share_of_the_room() {
        let c = config();
        let room = Room::new(16 << 20);
        let caps = Caps::of(&c, room.total());
        assert_eq!((caps.conn, caps.addr, caps.page), (4 << 20, 8 << 20, 1 << 20));
        let addrs = Addrs::default();
        let one = holder(&addrs, &c, 1, "10.0.0.1");
        let two = holder(&addrs, &c, 2, "10.0.0.1");
        let three = holder(&addrs, &c, 3, "10.0.0.1");
        let other = holder(&addrs, &c, 4, "10.9.0.1");
        let (mut h1, mut h2, mut h3, mut h4) = (Hold::new(&room, &one), Hold::new(&room, &two), Hold::new(&room, &three), Hold::new(&room, &other));
        for _ in 0..4 {
            assert!(h1.try_grow(1 << 20, &caps, false));
        }
        assert!(!h1.try_grow(1 << 20, &caps, false), "a connection's share");
        for _ in 0..3 {
            assert!(h2.try_grow(1 << 20, &caps, true), "ahead, while a page of its connection and its address is left");
        }
        assert!(!h2.try_grow(1 << 20, &caps, true), "ahead: the last page of the connection is kept");
        assert!(h3.try_grow(1 << 20, &caps, false), "its turn: the page kept");
        assert!(!h3.try_grow(1 << 20, &caps, false), "the address's share");
        assert!(h4.try_grow(4 << 20, &caps, false), "another address has its own");
        assert_eq!(room.held().0, 12 << 20);
        h1.give(3 << 20);
        assert!(h3.try_grow(1 << 20, &caps, false), "given back, taken by another");
        drop((h1, h2, h3, h4));
        assert_eq!(room.held(), (0, 0));
        assert_eq!(one.addr.room(), 0);
    }

    /// A small page is read past a full room of the process, its shares
    /// still counted, `SUBS_ANSWER_SMALL_AT_ONCE` at once.
    #[test]
    fn a_small_page_never_waits_behind_the_room_of_others() {
        let c = config();
        let room = Room::new(16 << 20);
        let caps = Caps { small_at_once: 2, ..Caps::of(&c, room.total()) };
        let addrs = Addrs::default();
        let big: Vec<Holder> = (0..4).map(|i| holder(&addrs, &c, 10 + i, &format!("10.1.0.{i}"))).collect();
        let mut holds: Vec<Hold<'_>> = big.iter().map(|h| Hold::new(&room, h)).collect();
        for h in holds.iter_mut() {
            assert!(h.try_grow(4 << 20, &caps, false));
        }
        let me = holder(&addrs, &c, 99, "10.2.0.1");
        let mut mine = Hold::new(&room, &me);
        assert!(!mine.try_grow(1 << 20, &caps, false), "the process is full for a page");
        assert!(mine.try_grow(128 << 10, &caps, false) && mine.try_grow(128 << 10, &caps, false), "two small pages");
        assert!(!mine.try_grow(128 << 10, &caps, false), "SUBS_ANSWER_SMALL_AT_ONCE");
        mine.give(256 << 10);
        assert_eq!(room.held().1, 0);
        assert!(mine.try_grow(128 << 10, &caps, false), "a slot given back");
    }
}
