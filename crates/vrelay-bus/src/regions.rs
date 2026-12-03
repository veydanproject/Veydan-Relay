// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The beats of the other regions.
//!
//! Every `serve` publishes a beat of its region every `REGION_BEAT_MS` on
//! `<REGION_BEAT_PREFIX>.<region>`, the age of the oldest event of that
//! relay still waiting for its writer its text (empty: none), and in the
//! header [`BEAT_HEADER`] who beats ([`BeatId`]: the sender, the session
//! of its NATS connection, the number of the beat). A relay hears the
//! beats of the peers on its live connection, the way their live events
//! come (their NATS, the leaf link, this region's NATS), and those of its
//! own region the same way, through this region's NATS only.
//! [`RegionWatch`] keeps, for each peer, when it was last heard:
//!
//! - no beat of any relay of a peer for `REGION_SILENCE_MS`: a gap of that
//!   region, begun at the last beat heard ([`crate::RegionGap`]); a region
//!   of several relays is silent only when none of them is heard, so one
//!   relay restarted is no gap;
//! - its first beat after: the end of the gap;
//! - a break shorter than the silence ([`crate::Break`]): a beat of a
//!   sender heard before whose number is not the next (beats were lost on
//!   the way: a jump, from the last beat of it heard), or whose session is
//!   another (its connection to its NATS was lost and made again, and
//!   what was in flight there is lost: an epoch, from the last beat of it
//!   heard less the silence, for the beats it buffered meanwhile came late
//!   and whole); and, for every peer, this relay's own live connection
//!   lost and back (own, from the last moment it was heard). A sender heard
//!   first proves nothing lost (a relay started; the path was proven by
//!   the others). One that is not heard for the silence while others of
//!   its region are is forgotten: it publishes live only what no catch-up
//!   finds (ephemeral events, presence), the writers of its region publish
//!   the stored ones over the path the others prove, and a connection of
//!   it lost comes back within the silence as an epoch;
//! - while the relay's own live connection is lost, the silence is its
//!   own (a gap of the live bus, caught up from this datacenter, and a
//!   break of every peer once back): no gap of a region opens until
//!   `REGION_SILENCE_MS` after the connection is back, and one that opens
//!   then still begins at the last beat heard;
//! - the same while no beat of its own region was heard for
//!   `REGION_SILENCE_MS` ([`Gaps::quiet`]): the stall is this region's
//!   NATS, this relay's live connection or the process itself, not the
//!   link, and what the peers sent meanwhile is late, not lost (a lost
//!   connection is a gap of the live bus of its own). Without it, a stall
//!   of a few seconds here was a gap of every peer and a catch-up of every
//!   subscription (seen in a load test);
//! - a peer never heard since the start is a gap from the start once the
//!   silence has passed (a relay started during a cut).
//!
//! A beat of the build before (no header) is read for the silence alone; a
//! relay of the build before reads a beat of this one as before (its text
//! is the same, the header is not looked at). One line of the log a gap
//! opened, one a gap closed, one a break.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tracing::{info, warn};

use crate::{unix_ms, Break, BreakKind, Gaps, RegionGap, RECENT_BREAKS};

/// The largest backlog a beat is taken to tell, ms: a day, far past the
/// life of a job of the queue; a catch-up never reaches back further.
pub(crate) const MAX_BEHIND_MS: u64 = 24 * 3600 * 1000;

/// The header of a beat that tells who beats: `<sender> <epoch> <seq>`,
/// the sender 1 to 16 hex digits, the others decimal.
pub const BEAT_HEADER: &str = "Vrelay-Beat";

/// Who beats: one `serve` (a name drawn at its start), the session of its
/// connection to its NATS (one more at each reconnect), and the number of
/// the beat in it (one more each beat).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeatId {
    pub sender: u64,
    pub epoch: u64,
    pub seq: u64,
}

impl BeatId {
    /// The value of [`BEAT_HEADER`].
    pub fn text(&self) -> String {
        format!("{:x} {} {}", self.sender, self.epoch, self.seq)
    }

    /// The value of [`BEAT_HEADER`] read; `None` when it is not one (it
    /// comes from another region over the bus: every byte is checked).
    pub fn read(value: &[u8]) -> Option<BeatId> {
        if value.len() > 64 {
            return None;
        }
        let t = std::str::from_utf8(value).ok()?.trim();
        let mut w = t.split(' ');
        let (s, e, q) = (w.next()?, w.next()?, w.next()?);
        if w.next().is_some() {
            return None;
        }
        let hex = !s.is_empty() && s.len() <= 16 && s.bytes().all(|b| b.is_ascii_hexdigit());
        let dec = |d: &str| (!d.is_empty() && d.len() <= 20 && d.bytes().all(|b| b.is_ascii_digit())).then(|| d.parse::<u64>().ok()).flatten();
        Some(BeatId { sender: hex.then(|| u64::from_str_radix(s, 16).ok()).flatten()?, epoch: dec(e)?, seq: dec(q)? })
    }

    /// The value of [`BEAT_HEADER`] in the headers of an `HMSG`
    /// (`NATS/1.0\r\n` and `Name: value` lines), if there.
    pub fn in_headers(head: &[u8]) -> Option<&[u8]> {
        head.split(|b| *b == b'\n').skip(1).find_map(|line| {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let colon = line.iter().position(|b| *b == b':')?;
            let (name, value) = line.split_at(colon);
            name.trim_ascii().eq_ignore_ascii_case(BEAT_HEADER.as_bytes()).then(|| value[1..].trim_ascii())
        })
    }
}

/// What is known of one sender of a peer.
struct Sender {
    epoch: u64,
    seq: u64,
    /// Its last beat heard, unix ms, and when.
    last_ms: u64,
    last: Instant,
    /// Every event it took before this (unix ms) is done by the writers:
    /// its last beat less the backlog it told.
    done_ms: u64,
}

/// What is known of one peer.
struct Peer {
    name: Arc<str>,
    /// The last beat heard, unix ms (the start of the relay before any).
    last_ms: u64,
    /// When the silence opens a gap.
    deadline: Instant,
    /// The most backlog the beats told in this window of the silence and
    /// in the one before, and when this window began.
    behind_now: u64,
    behind_before: u64,
    window_at: Instant,
    open: bool,
    senders: HashMap<u64, Sender>,
    /// The same of beats that name no sender (the build before), and when
    /// the last came.
    anon: Option<(u64, Instant)>,
}

impl Peer {
    /// What its writers have done ([`RegionGap::clear_ms`]): the least of
    /// what its senders heard within the silence told.
    fn clear(&self, now: Instant, silence: Duration) -> u64 {
        let anon = self.anon.filter(|(_, at)| now.saturating_duration_since(*at) < silence).map(|(d, _)| d);
        self.senders.values().map(|s| s.done_ms).chain(anon).min().unwrap_or(0)
    }

    /// A beat told `done` (its time less its backlog): kept for its sender.
    fn told_done(&mut self, id: Option<BeatId>, done: u64, now: Instant) {
        match id {
            Some(id) => {
                if let Some(s) = self.senders.get_mut(&id.sender).filter(|s| s.epoch == id.epoch && s.seq == id.seq) {
                    s.done_ms = done;
                }
            }
            None => self.anon = Some((done, now)),
        }
    }
}

/// The beats of this relay's own region.
struct Own {
    name: Arc<str>,
    /// The last heard (the start before any).
    last: Instant,
    /// Not heard for the silence: the peers are not judged.
    quiet: bool,
}

struct State {
    peers: Vec<Peer>,
    /// The live connection of this relay is lost.
    lost: bool,
    own: Option<Own>,
}

/// The silence of the peers of this region, told in [`Gaps::regions`].
pub(crate) struct RegionWatch {
    silence: Duration,
    /// `REGION_MAX_SENDERS`: the senders of one peer kept; past it the one
    /// heard longest ago is forgotten.
    max_senders: usize,
    state: Mutex<State>,
    gaps: Arc<watch::Sender<Gaps>>,
}

impl RegionWatch {
    /// Watches `peers` from now, and the beats of `own` (this region) as
    /// the measure of this relay's own path; the silence is looked at
    /// every `every`. `own` none: the peers are judged alone.
    pub(crate) fn start(own: Option<&str>, peers: &[String], silence: Duration, every: Duration, max_senders: usize, gaps: Arc<watch::Sender<Gaps>>) -> Arc<RegionWatch> {
        let (now, ms) = (Instant::now(), unix_ms());
        let peers: Vec<Peer> = peers
            .iter()
            .map(|n| Peer {
                name: n.as_str().into(),
                last_ms: ms,
                deadline: now + silence,
                behind_now: 0,
                behind_before: 0,
                window_at: now,
                open: false,
                senders: HashMap::new(),
                anon: None,
            })
            .collect();
        gaps.send_modify(|g| {
            g.regions = peers.iter().map(|p| RegionGap { region: p.name.to_string(), ..RegionGap::default() }).collect();
        });
        let own = own.map(|n| Own { name: n.into(), last: now, quiet: false });
        let w = Arc::new(RegionWatch { silence, max_senders: max_senders.max(1), state: Mutex::new(State { peers, lost: false, own }), gaps });
        tokio::spawn(tick(Arc::downgrade(&w), every));
        w
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A beat of `region` heard, with its text (the backlog, ms) and the
    /// value of its [`BEAT_HEADER`] (none: a beat of the build before). The
    /// text comes from another region over the bus: one that is not a
    /// number of milliseconds is 0, and a backlog is taken as
    /// [`MAX_BEHIND_MS`] at most (a catch-up reaches back by it); a header
    /// that does not read is none.
    pub(crate) fn heard(&self, region: &str, text: &[u8], id: Option<&[u8]>) {
        let id = id.and_then(|v| {
            let read = BeatId::read(v);
            if read.is_none() {
                vrelay_config::rare!(warn, region, "a beat of a region whose sender does not read: judged by the silence alone");
            }
            read
        });
        let t = std::str::from_utf8(text).ok().map(str::trim);
        let behind = t.filter(|t| !t.is_empty()).map_or(Some(0), |t| {
            (t.len() <= 20 && t.bytes().all(|b| b.is_ascii_digit())).then(|| t.parse::<u64>().ok()).flatten()
        });
        let Some(behind) = behind else {
            vrelay_config::rare!(warn, region, "a beat of a region whose text is not a number of milliseconds: taken as 0");
            return self.heard_ms(region, 0, id);
        };
        if behind > MAX_BEHIND_MS {
            vrelay_config::rare!(warn, region, behind, "a beat of a region that tells a backlog over a day: taken as a day");
        }
        self.heard_ms(region, behind.min(MAX_BEHIND_MS), id)
    }

    fn heard_ms(&self, region: &str, behind: u64, id: Option<BeatId>) {
        let (now, ms) = (Instant::now(), unix_ms());
        let mut st = self.lock();
        if st.own.as_ref().is_some_and(|o| &*o.name == region) {
            return self.own_heard(st, now);
        }
        // One of no peer: nothing to judge.
        let Some(p) = st.peers.iter_mut().find(|p| &*p.name == region) else { return };
        if now.saturating_duration_since(p.window_at) > self.silence && !p.open {
            p.behind_before = p.behind_now;
            p.behind_now = 0;
            p.window_at = now;
        }
        p.behind_now = p.behind_now.max(behind);
        p.last_ms = ms;
        p.deadline = now + self.silence;
        let told = p.behind_now.max(p.behind_before);
        let done = ms.saturating_sub(behind);
        if !p.open {
            let broke = id.and_then(|id| self.judge(p, id, now, ms));
            p.told_done(id, done, now);
            let (name, clear) = (p.name.clone(), p.clear(now, self.silence));
            drop(st);
            self.gaps.send_modify(|g| {
                if let Some(e) = g.regions.iter_mut().find(|e| *e.region == *name) {
                    e.heard_ms = ms;
                    e.clear_ms = clear;
                }
            });
            if let Some((kind, from_ms)) = broke {
                self.broke(&name, kind, from_ms, ms, told);
            }
            return;
        }
        // The gap holds whatever its senders lost: they are known anew.
        p.open = false;
        p.senders.clear();
        p.anon = None;
        if let Some(id) = id {
            p.senders.insert(id.sender, Sender { epoch: id.epoch, seq: id.seq, last_ms: ms, last: now, done_ms: 0 });
        }
        p.told_done(id, done, now);
        let (name, clear) = (p.name.clone(), p.clear(now, self.silence));
        drop(st);
        let mut took = 0;
        self.gaps.send_modify(|g| {
            if let Some(e) = g.regions.iter_mut().find(|e| *e.region == *name) {
                e.heard_ms = ms;
                e.clear_ms = clear;
                e.open = false;
                e.to_ms = ms;
                e.behind_ms = e.behind_ms.max(told);
                e.closed += 1;
                took = ms.saturating_sub(e.from_ms);
            }
        });
        warn!(region = %name, gap_ms = took, "the beats of a region are back: its gap is closed, the open subscriptions catch up from its datacenter");
    }

    /// The beat `id` of a sender of `p` heard: a break, and where it began,
    /// if it shows one.
    fn judge(&self, p: &mut Peer, id: BeatId, now: Instant, ms: u64) -> Option<(BreakKind, u64)> {
        let Some(s) = p.senders.get_mut(&id.sender) else {
            if p.senders.len() >= self.max_senders {
                if let Some(oldest) = p.senders.iter().min_by_key(|(_, s)| s.last).map(|(k, _)| *k) {
                    p.senders.remove(&oldest);
                }
            }
            p.senders.insert(id.sender, Sender { epoch: id.epoch, seq: id.seq, last_ms: ms, last: now, done_ms: 0 });
            return None;
        };
        let kind = if id.epoch != s.epoch {
            BreakKind::Epoch
        } else if id.seq <= s.seq {
            // One heard already (NATS keeps the order of one publisher):
            // nothing to learn, and no place to go back to.
            return None;
        } else if id.seq == s.seq + 1 {
            s.seq = id.seq;
            s.last_ms = ms;
            s.last = now;
            return None;
        } else {
            BreakKind::Jump
        };
        // A jump: lost after the last beat heard. An epoch: the connection
        // was lost before the beats it buffered came, at most a silence
        // before the last of them (else the silence had told it).
        let from_ms = match kind {
            BreakKind::Epoch => s.last_ms.saturating_sub(u64::try_from(self.silence.as_millis()).unwrap_or(u64::MAX)),
            _ => s.last_ms,
        };
        *s = Sender { epoch: id.epoch, seq: id.seq, last_ms: ms, last: now, done_ms: 0 };
        Some((kind, from_ms))
    }

    /// A break of `region` from `from_ms` to `to_ms`, told and logged.
    fn broke(&self, region: &str, kind: BreakKind, from_ms: u64, to_ms: u64, behind_ms: u64) {
        let mut n = 0;
        self.gaps.send_modify(|g| {
            if let Some(e) = g.regions.iter_mut().find(|e| e.region == region) {
                e.breaks += 1;
                match kind {
                    BreakKind::Jump => e.jumps += 1,
                    BreakKind::Epoch => e.epochs += 1,
                    BreakKind::Own => e.own += 1,
                }
                n = e.breaks;
                if e.recent.len() >= RECENT_BREAKS {
                    e.recent.remove(0);
                }
                e.recent.push(Break { n, kind, from_ms, to_ms, behind_ms });
            }
        });
        let why = match kind {
            BreakKind::Jump => "beats of a relay of a region were lost on the way",
            BreakKind::Epoch => "a relay of a region beats in a new session of its NATS",
            BreakKind::Own => "the live connection of this relay was lost and is back",
        };
        warn!(region, ?kind, n, from_ms, to_ms, "{why}: a break of its live stream shorter than the silence, the open subscriptions catch up from its datacenter");
    }

    /// A beat of this region: this relay's own path works; after a quiet
    /// spell each peer has the whole silence again to be heard.
    fn own_heard(&self, mut st: std::sync::MutexGuard<'_, State>, now: Instant) {
        let Some(o) = st.own.as_mut() else { return };
        o.last = now;
        if !o.quiet {
            return;
        }
        o.quiet = false;
        for p in &mut st.peers {
            p.deadline = p.deadline.max(now + self.silence);
        }
    }

    /// The live connection of this relay is lost: its silence is not the
    /// peers', and the beats lost meanwhile are its own break (its senders
    /// are known anew after).
    pub(crate) fn lost(&self) {
        let mut st = self.lock();
        st.lost = true;
        for p in &mut st.peers {
            p.senders.clear();
        }
    }

    /// The live connection is back, lost since `from_ms` (the last moment
    /// it was heard): each peer has the whole silence again to be heard, and
    /// what each sent meanwhile is a break of it.
    pub(crate) fn back(&self, from_ms: u64) {
        let (now, ms) = (Instant::now(), unix_ms());
        let breaks: Vec<(Arc<str>, u64)> = {
            let mut st = self.lock();
            st.lost = false;
            for p in &mut st.peers {
                p.deadline = p.deadline.max(now + self.silence);
                p.senders.clear();
            }
            st.peers.iter().filter(|p| !p.open).map(|p| (p.name.clone(), p.behind_now.max(p.behind_before))).collect()
        };
        for (name, behind) in breaks {
            self.broke(&name, BreakKind::Own, from_ms.min(ms), ms, behind);
        }
    }

    /// Opens the gap of each peer silent past its deadline, unless this
    /// relay hears nothing of its own region either; forgets the senders
    /// not heard for the silence.
    fn look(&self) {
        let now = Instant::now();
        let mut opened = Vec::new();
        let mut went_quiet = None;
        {
            let mut st = self.lock();
            if st.lost {
                return;
            }
            for p in &mut st.peers {
                p.senders.retain(|_, s| now.saturating_duration_since(s.last) < self.silence);
            }
            if let Some(o) = st.own.as_mut() {
                let since = now.saturating_duration_since(o.last);
                if since >= self.silence && !o.quiet {
                    o.quiet = true;
                    went_quiet = Some(since);
                }
            }
            if !st.own.as_ref().is_some_and(|o| o.quiet) {
                for p in st.peers.iter_mut().filter(|p| !p.open && now >= p.deadline) {
                    p.open = true;
                    opened.push((p.name.clone(), p.last_ms, p.behind_now.max(p.behind_before)));
                }
            }
        }
        if let Some(since) = went_quiet {
            self.gaps.send_modify(|g| g.quiet += 1);
            info!(silent_ms = since.as_millis() as u64, "no beat of this region heard in REGION_SILENCE_MS: the stall is here, no gap of another region is judged until they are heard again");
        }
        for (name, from_ms, behind) in opened {
            self.gaps.send_modify(|g| {
                if let Some(e) = g.regions.iter_mut().find(|e| *e.region == *name) {
                    e.open = true;
                    e.from_ms = from_ms;
                    e.to_ms = 0;
                    e.behind_ms = behind;
                    e.opened += 1;
                }
            });
            warn!(region = %name, from_ms, "no beat of a region in REGION_SILENCE_MS: a gap of it, its live events do not reach this one");
        }
    }
}

/// The look at the silence, every `every`, while the watch lives.
async fn tick(w: Weak<RegionWatch>, every: Duration) {
    let mut t = tokio::time::interval(every);
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        t.tick().await;
        let Some(w) = w.upgrade() else { return };
        w.look();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_header_of_a_beat_reads_and_nothing_else_does() {
        let id = BeatId { sender: 0xdead_beef_0123_4567, epoch: 3, seq: 99 };
        assert_eq!(BeatId::read(id.text().as_bytes()), Some(id));
        let head = format!("NATS/1.0\r\nOther: x\r\nvrelay-beat: {}\r\n\r\n", id.text());
        assert_eq!(BeatId::in_headers(head.as_bytes()).and_then(BeatId::read), Some(id));
        assert_eq!(BeatId::in_headers(b"NATS/1.0\r\nOther: x\r\n\r\n"), None);
        assert_eq!(BeatId::in_headers(b""), None);
        for bad in [&b""[..], b"1 2", b"1 2 3 4", b"g 2 3", b"12345678901234567 1 1", b"1 -2 3", b"1 2 99999999999999999999999", b"1  2 3", &[0xff, b' ', b'1', b' ', b'2']] {
            assert_eq!(BeatId::read(bad), None, "{bad:?}");
        }
        assert_eq!(BeatId::read("x".repeat(65).as_bytes()), None);
    }
}
