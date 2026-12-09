// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! One connection as the policy sees it: who it is, the challenges it was
//! given, the key it signed in with, its open subscriptions and syncs, the
//! one wait for the AUTH, and what a guest may still write.
//!
//! The settings it is judged by ([`Settings`]) are taken from vrelay-config
//! by the caller, once a connection or again after a reload.

use std::collections::{HashSet, VecDeque};
use std::time::Instant;

use vrelay_config::{AccessMode, Config, Term};
use vrelay_proto::{EventLimits, FilterLimits, ListLimits, MsgLimits, PubKey, SubId};

use crate::words::Frame;

/// The settings of the policy, from `limits`, `auth` and `access`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// `LIMITS_MAX_SUBS`: open REQs, and apart open syncs, of a connection.
    pub max_subs: usize,
    /// `LIMITS_MAX_SYNCS`: open syncs of a connection of a client.
    pub max_syncs: usize,
    /// `LIMITS_MAX_FILTERS`: filters of one REQ or COUNT.
    pub max_filters: usize,
    /// `AUTH_MAX_CHALLENGES`: challenges a connection keeps.
    pub max_challenges: usize,
    /// `AUTH_WAIT_MS` is above 0: a question before the AUTH waits once.
    pub auth_wait: bool,
    /// A client gets its challenge as the connection opens (true), or, as
    /// the old stack did, on its first question that needs the sign-in,
    /// after `AUTH_CHALLENGE_WAIT_MS` (false; the recorded answers of the old
    /// stack): `AUTH_CHALLENGE_AT_OPEN`.
    pub challenge_at_open: bool,
    /// `AUTH_CLOCK_SKEW_SECS`.
    pub clock_skew_secs: u64,
    /// `AUTH_RELAY_HOSTS`, lower case.
    pub relay_hosts: Vec<String>,
    /// `ACCESS_MODE`.
    pub mode: AccessMode,
    /// `ACCESS_GUEST_KINDS`.
    pub guest_kinds: Vec<u16>,
    /// `PRESENCE_KINDS`: a question of them by `#d` (a name every user
    /// shares) names its authors.
    pub presence_kinds: Vec<u16>,
    /// `ACCESS_GUEST_EVENTS_PER_MIN`.
    pub guest_events_per_min: u32,
    /// The limits of an event (`LIMITS_*`), checked in strfry's order.
    pub event: EventLimits,
    /// The limits of reading a frame: `LIMITS_MAX_SUB_ID_BYTES`,
    /// `LIMITS_MAX_FILTER_TAGS`, `LIMITS_MAX_FILTER_{IDS,AUTHORS,KINDS,
    /// TAG_VALUES,PRODUCT}`, and the longest EVENT frame read at all
    /// (`LIMITS_MAX_EVENT_BYTES` + `LIMITS_FRAME_OVERHEAD_BYTES`); what
    /// [`crate::judge`] is given.
    pub msg: MsgLimits,
    /// The term of keeping (`RETENTION_DAYS` of `RETENTION_KINDS`, with the
    /// allowance of `SUBS_GAP_BACKDATED_*`): an event already past it is
    /// refused, not stored for a second.
    pub term: Term,
}

impl Settings {
    pub fn from_config(c: &Config) -> Settings {
        Settings {
            max_subs: c.limits.max_subs,
            max_syncs: c.limits.max_syncs,
            max_filters: c.limits.max_filters,
            max_challenges: c.auth.max_challenges,
            auth_wait: !c.auth.wait_ms.is_zero(),
            challenge_at_open: c.auth.challenge_at_open,
            clock_skew_secs: c.auth.clock_skew_secs.as_secs(),
            relay_hosts: c.auth.relay_hosts.iter().map(|h| h.to_ascii_lowercase()).collect(),
            mode: c.access.mode,
            guest_kinds: c.access.guest_kinds.clone(),
            presence_kinds: c.presence.addressable_kinds(),
            guest_events_per_min: c.access.guest_events_per_min,
            event: EventLimits {
                max_bytes: c.limits.max_event_bytes,
                max_tags: c.limits.max_tags,
                max_tag_value_bytes: c.limits.max_tag_value_bytes,
                max_future_secs: c.limits.reject_newer_secs.as_secs(),
                max_age_secs: c.limits.reject_older_secs.as_secs(),
                max_ephemeral_age_secs: c.limits.ephemeral_max_age_secs.as_secs(),
            },
            msg: MsgLimits {
                max_sub_id_bytes: c.limits.max_sub_id_bytes,
                filter: FilterLimits { max_tag_names: c.limits.max_filter_tags },
                lists: ListLimits {
                    max_ids: c.limits.max_filter_ids,
                    max_authors: c.limits.max_filter_authors,
                    max_kinds: c.limits.max_filter_kinds,
                    max_tag_values: c.limits.max_filter_tag_values,
                    max_product: c.limits.max_filter_product,
                },
                max_event_frame_bytes: c.limits.max_event_bytes.saturating_add(c.limits.frame_overhead_bytes),
            },
            term: Term::of(c),
        }
    }

    /// The defaults of the table, the relay named `hosts`: for tests and tools.
    pub fn defaults(hosts: &[&str]) -> Settings {
        let hosts = hosts.join(",");
        let config = Config::load_from([("VRELAY_ENV_FILE", "/nonexistent/vrelay.env"), ("VRELAY_AUTH_RELAY_HOSTS", hosts.as_str()), ("VRELAY_GATE_REQUIRE_KEY", "no")])
            .expect("the defaults read");
        Settings::from_config(&config)
    }

    pub fn is_open(&self) -> bool {
        self.mode == AccessMode::Open
    }
}

/// What the connection came with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The app key, or none on a channel server.
    Client,
    /// The peer key: VPush, the checks, the other relays. Reads everything,
    /// never signs in, is never held.
    Peer,
}

/// The events a guest of a channel may still write on one connection:
/// `per_min` at once, refilled by `per_min / 60` a second (access.rs:122-155).
#[derive(Debug, Clone)]
pub struct Bucket {
    per_min: f64,
    tokens: f64,
    at: Option<Instant>,
    /// The most held at once.
    burst: f64,
}

impl Bucket {
    pub fn new(per_min: u32) -> Bucket {
        let per_min = f64::from(per_min.max(1));
        Bucket { per_min, tokens: per_min, at: None, burst: per_min }
    }

    /// `per_min` a minute, refilled evenly, at most `burst` at once (and to
    /// begin with): the rates of events and of bytes of a connection and of
    /// a key (`LIMITS_*_PER_MIN`, `LIMITS_*_BURST`).
    pub fn with_burst(per_min: u64, burst: u64) -> Bucket {
        let (per_min, burst) = (per_min.max(1) as f64, burst.max(1) as f64);
        Bucket { per_min, tokens: burst, at: None, burst }
    }

    /// Whether `n` are left at `at`, refilled; none taken.
    pub fn has(&mut self, at: Instant, n: u64) -> bool {
        self.refill(at);
        self.tokens >= n as f64
    }

    /// Takes `n` (what [`Bucket::has`] said was there; past it the bucket
    /// goes below 0 and refills from there).
    pub fn spend(&mut self, at: Instant, n: u64) {
        self.refill(at);
        self.tokens -= n as f64;
    }

    fn refill(&mut self, at: Instant) {
        if let Some(before) = self.at {
            let secs = at.saturating_duration_since(before).as_secs_f64();
            self.tokens = (self.tokens + secs * self.per_min / 60.0).min(self.burst);
        }
        self.at = Some(at);
    }

    /// One event at `at`: false when none is left.
    pub fn take(&mut self, at: Instant) -> bool {
        if let Some(before) = self.at {
            let secs = at.saturating_duration_since(before).as_secs_f64();
            // The unit of the rate is a minute: a 60th of it a second.
            self.tokens = (self.tokens + secs * self.per_min / 60.0).min(self.burst);
        }
        self.at = Some(at);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// Whether it is full again at `at` (nothing spent that a forgetting
    /// of it would give back).
    pub fn is_full(&mut self, at: Instant) -> bool {
        self.refill(at);
        self.tokens >= self.burst
    }

    /// How long from `at` until `n` are there (zero: now; `n` past the
    /// burst: the time to a full bucket).
    pub fn wait_for(&mut self, at: Instant, n: u64) -> std::time::Duration {
        self.refill(at);
        let need = (n as f64).min(self.burst) - self.tokens;
        if need <= 0.0 {
            return std::time::Duration::ZERO;
        }
        std::time::Duration::from_secs_f64(need * 60.0 / self.per_min)
    }
}

/// One connection.
#[derive(Debug, Clone)]
pub struct Session {
    role: Role,
    /// Unanswered challenges, oldest first; each signs in once.
    challenges: VecDeque<String>,
    signed_in: Option<PubKey>,
    subs: HashSet<SubId>,
    negs: HashSet<SubId>,
    /// A question of this connection has waited for the AUTH already.
    waited: bool,
    bucket: Bucket,
}

impl Session {
    pub fn new(role: Role, settings: &Settings) -> Session {
        Session {
            role,
            challenges: VecDeque::new(),
            signed_in: None,
            subs: HashSet::new(),
            negs: HashSet::new(),
            waited: false,
            bucket: Bucket::new(settings.guest_events_per_min),
        }
    }

    /// The connection is open: with `challenge_at_open` a client gets its
    /// challenge at once, made of 16 random bytes of the
    /// caller's. A peer gets none, and nor does a client otherwise: its
    /// first question that needs the sign-in asks for one
    /// ([`crate::Action::Hold`] with `challenge`).
    pub fn connect(&mut self, settings: &Settings, random: [u8; 16]) -> Option<Frame> {
        match self.role {
            Role::Client if settings.challenge_at_open => Some(self.challenge(settings, random)),
            _ => None,
        }
    }

    /// A further challenge; the oldest is forgotten past `max_challenges`.
    pub fn challenge(&mut self, settings: &Settings, random: [u8; 16]) -> Frame {
        let c = crate::hex(&random);
        while self.challenges.len() >= settings.max_challenges.max(1) {
            self.challenges.pop_front();
        }
        self.challenges.push_back(c.clone());
        Frame::Auth(c)
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn is_peer(&self) -> bool {
        self.role == Role::Peer
    }

    /// The key the connection signed in with.
    pub fn signed_in(&self) -> Option<&PubKey> {
        self.signed_in.as_ref()
    }

    pub fn has_challenge(&self) -> bool {
        !self.challenges.is_empty()
    }

    /// The wait for the AUTH is over: the AUTH was answered, the time ran
    /// out, or too much was held. From now on nothing is held.
    pub fn wait_over(&mut self) {
        self.waited = true;
    }

    /// Whether the connection has waited once already.
    pub fn waited(&self) -> bool {
        self.waited
    }

    /// Whether a question that needs the sign-in is held now, and whether
    /// a challenge must be given first (vguard's `challenge_first`,
    /// session.rs:364-379): not signed in and no wait yet; with no
    /// challenge out it waits for one (`Some(true)`), with one out it waits
    /// for the AUTH when `AUTH_WAIT_MS` allows (`Some(false)`).
    pub(crate) fn hold(&self, settings: &Settings) -> Option<bool> {
        if self.role != Role::Client || self.signed_in.is_some() || self.waited {
            return None;
        }
        match (self.has_challenge(), settings.auth_wait) {
            (false, _) => Some(true),
            (true, true) => Some(false),
            (true, false) => None,
        }
    }

    /// The open REQs.
    pub fn subs(&self) -> usize {
        self.subs.len()
    }

    /// The open syncs.
    pub fn syncs(&self) -> usize {
        self.negs.len()
    }

    pub fn has_sub(&self, sub: &SubId) -> bool {
        self.subs.contains(sub)
    }

    pub fn has_sync(&self, sub: &SubId) -> bool {
        self.negs.contains(sub)
    }

    /// A CLOSE of the client, or a subscription the relay ended itself (a
    /// `CLOSED` of the store): no longer counted. Whether it was open.
    pub fn close(&mut self, sub: &SubId) -> bool {
        self.subs.remove(sub)
    }

    /// A NEG-CLOSE, or a sync the relay ended itself (a `NEG-ERR`).
    pub fn close_sync(&mut self, sub: &SubId) -> bool {
        self.negs.remove(sub)
    }

    pub(crate) fn open_sub(&mut self, sub: &SubId) {
        self.subs.insert(sub.clone());
    }

    pub(crate) fn open_sync(&mut self, sub: &SubId) {
        self.negs.insert(sub.clone());
    }

    pub(crate) fn knows_challenge(&self, c: &str) -> bool {
        self.challenges.iter().any(|x| x == c)
    }

    /// A good AUTH over `challenge`: signed in, the challenge spent.
    pub(crate) fn sign_in(&mut self, key: PubKey, challenge: &str) {
        self.signed_in = Some(key);
        self.challenges.retain(|c| c != challenge);
    }

    pub(crate) fn bucket(&mut self) -> &mut Bucket {
        &mut self.bucket
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_client_is_challenged_at_once_and_a_peer_is_not() {
        let s = Settings::defaults(&["relay.example.org"]);
        let mut c = Session::new(Role::Client, &s);
        let Some(Frame::Auth(first)) = c.connect(&s, [0xab; 16]) else { panic!("a challenge") };
        assert_eq!(first, "ab".repeat(16));
        assert!(c.has_challenge() && c.knows_challenge(&first));
        let mut p = Session::new(Role::Peer, &s);
        assert_eq!(p.connect(&s, [1; 16]), None);
        assert!(!p.has_challenge());
        // At most max_challenges are kept, the oldest go.
        for i in 0..10u8 {
            c.challenge(&s, [i; 16]);
        }
        assert_eq!(c.challenges.len(), s.max_challenges);
        assert!(!c.knows_challenge(&first));
        // The old stack's way: none at open; the first question asks for one.
        let lazy = Settings { challenge_at_open: false, ..s.clone() };
        let mut c = Session::new(Role::Client, &lazy);
        assert_eq!(c.connect(&lazy, [1; 16]), None);
        assert_eq!(c.hold(&lazy), Some(true));
        c.challenge(&lazy, [1; 16]);
        assert_eq!(c.hold(&lazy), Some(false));
        assert_eq!(c.hold(&Settings { auth_wait: false, ..lazy.clone() }), None);
        c.wait_over();
        assert_eq!(c.hold(&lazy), None, "once a connection");
        assert_eq!(Session::new(Role::Peer, &lazy).hold(&lazy), None);
    }

    #[test]
    fn the_settings_are_those_of_the_table() {
        let s = Settings::defaults(&["Relay.Example.org", "r.example.net"]);
        assert_eq!(s.relay_hosts, ["relay.example.org", "r.example.net"]);
        assert_eq!((s.max_subs, s.max_filters, s.max_challenges, s.auth_wait), (200, 200, 4, true));
        assert_eq!(s.clock_skew_secs, 3 * 24 * 3600);
        assert_eq!(s.guest_kinds, [0, 10002, 10050, 10390, 1059, 1390, 21390]);
        assert_eq!(s.guest_events_per_min, 30);
        assert_eq!(s.event.max_bytes, 131_072);
        assert!(s.is_open());
    }

    /// access.rs:411-440.
    #[test]
    fn a_guest_is_slowed_down() {
        let t = Instant::now();
        let mut b = Bucket::new(30);
        for _ in 0..30 {
            assert!(b.take(t));
        }
        assert!(!b.take(t));
        assert!(!b.take(t + Duration::from_secs(1)));
        assert!(b.take(t + Duration::from_secs(2)), "one every two seconds at 30 a minute");
        assert!(!b.take(t + Duration::from_secs(2)));
        let mut later = 0;
        while b.take(t + Duration::from_secs(3600)) {
            later += 1;
        }
        assert_eq!(later, 30, "never more than a minute's worth");
    }
}
