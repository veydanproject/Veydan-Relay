// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The limits of an address: connections at once, and new connections a
//! second with a burst (nginx's `limit_conn` and `limit_req ... nodelay`);
//! and the rates of the access API (vguard's api.rs).
//!
//! Both tables are bounded. The table of connections holds at most
//! `net.max_connections` addresses: an address with an open connection
//! stays, the others are forgotten when room is needed, the one quiet the
//! longest first (a queue of the quiet ones, so a new address costs no
//! walk over the table), so a flood from many addresses costs a burst at
//! most, never memory or a scan.
//!
//! An address of IPv6 is counted by its first `net.ip6_prefix_bits` (a
//! /64): one host holds a whole prefix ([`group`]). Its net, the first
//! `subs.net_prefix_bits` (a /48, the net of the shares of the relay too),
//! has caps of its own over every address in it: the connections at once
//! (`net.ip6_net_max_connections`) and the waiting turns of new WebSockets
//! (`net.ip6_net_upgrades_waiting`), so the /64s of one site cannot take
//! every connection of the relay ([`net_of`]). IPv4 has no wider tier: the
//! address is its own net.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::time::Instant;

/// The address the limits count `ip` as: IPv4 (and IPv4 in IPv6) whole,
/// IPv6 by its first `v6_bits`.
pub(crate) fn group(ip: IpAddr, v6_bits: u32) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(v6) if v6_bits < u128::BITS => {
            let mask = u128::MAX.checked_shl(u128::BITS - v6_bits).unwrap_or(0);
            IpAddr::V6(Ipv6Addr::from(u128::from(v6) & mask))
        }
        other => other,
    }
}

/// The net of `ip` for the wider tier of the limits: IPv6 by its first
/// `bits` (`subs.net_prefix_bits`); `None` for IPv4 (and IPv4 in IPv6),
/// whose address is its own net.
pub(crate) fn net_of(ip: IpAddr, bits: u32) -> Option<IpAddr> {
    match ip.to_canonical() {
        IpAddr::V6(_) => Some(group(ip, bits)),
        IpAddr::V4(_) => None,
    }
}

/// `subs.net_prefix_bits` as the bits of [`net_of`].
pub(crate) fn net_bits(c: &vrelay_config::Config) -> u32 {
    u32::try_from(c.subs.net_prefix_bits).unwrap_or(u128::BITS)
}

/// A token bucket: `cap` tokens, `rate` a second.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn full(cap: f64, now: Instant) -> Self {
        Self { tokens: cap, at: now }
    }

    fn refill(&mut self, now: Instant, rate: f64, cap: f64) {
        let secs = now.saturating_duration_since(self.at).as_secs_f64();
        self.tokens = (self.tokens + secs * rate).min(cap);
        self.at = now;
    }

    /// Takes one token, if there is one.
    fn take(&mut self, now: Instant, rate: f64, cap: f64) -> bool {
        self.refill(now, rate, cap);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    fn is_full(&self, now: Instant, rate: f64, cap: f64) -> bool {
        let mut b = *self;
        b.refill(now, rate, cap);
        b.tokens >= cap
    }
}

/// Why an address was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    Connections,
    /// The net (an IPv6 prefix of `subs.net_prefix_bits`) holds its
    /// connections.
    Net,
    Rate,
    Table,
}

/// The numbers of the table, from `net` at the time of the connection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AddrRules {
    pub max_addresses: usize,
    pub per_addr: usize,
    pub rate: f64,
    pub cap: f64,
    /// `net.ip6_prefix_bits`.
    pub v6_bits: u32,
    /// `net.ip6_net_max_connections`: of every address of one net.
    pub per_net: usize,
    /// `subs.net_prefix_bits`.
    pub net_bits: u32,
}

impl AddrRules {
    pub(crate) fn of(c: &vrelay_config::Config) -> Self {
        let net = &c.net;
        Self {
            max_addresses: net.max_connections,
            per_addr: net.ip_max_connections,
            rate: f64::from(net.ip_connects_per_sec),
            // nginx's burst: so many above the rate, at once.
            cap: net.ip_connect_burst as f64 + 1.0,
            v6_bits: v6_bits(net),
            per_net: net.ip6_net_max_connections,
            net_bits: net_bits(c),
        }
    }
}

/// `net.ip6_prefix_bits` as the bits of [`group`].
pub(crate) fn v6_bits(net: &vrelay_config::Net) -> u32 {
    u32::try_from(net.ip6_prefix_bits).unwrap_or(u128::BITS)
}

struct Entry {
    open: u32,
    bucket: Bucket,
    /// The mark of its last place in the queue of the quiet ones.
    stamp: u64,
}

#[derive(Default)]
struct Table {
    map: HashMap<IpAddr, Entry>,
    /// The addresses with no connection open, the one quiet the longest
    /// first, each with the stamp it had then: an entry whose stamp moved
    /// on (it was used again) is a stale place, skipped when it comes up.
    quiet: VecDeque<(IpAddr, u64)>,
    next_stamp: u64,
    /// The connections open of each IPv6 net with one open; a net leaves
    /// at its last, so the map is bounded by the connections.
    nets: HashMap<IpAddr, u32>,
}

impl Table {
    /// `ip` was used and has no connection open: to the end of the queue.
    fn touch(&mut self, ip: IpAddr) {
        let stamp = self.next_stamp;
        self.next_stamp += 1;
        if let Some(e) = self.map.get_mut(&ip) {
            e.stamp = stamp;
            self.quiet.push_back((ip, stamp));
        }
        // The stale places are dropped once they are more than the live
        // ones: each walk pays for the places pushed since the last.
        if self.quiet.len() > 2 * self.map.len().max(1) {
            let map = &self.map;
            self.quiet.retain(|(ip, s)| map.get(ip).is_some_and(|e| e.open == 0 && e.stamp == *s));
        }
    }

    /// Forgets the address quiet the longest, if there is one. Each place
    /// looked at is taken off the queue: a place is pushed once a use, so
    /// this costs a use, not the table.
    fn forget_one(&mut self) -> bool {
        while let Some((ip, stamp)) = self.quiet.pop_front() {
            if self.map.get(&ip).is_some_and(|e| e.open == 0 && e.stamp == stamp) {
                self.map.remove(&ip);
                return true;
            }
        }
        false
    }
}

/// The connections of each address.
#[derive(Default)]
pub(crate) struct AddrTable {
    table: Mutex<Table>,
}

/// An open connection counted against its address and its net (as they
/// were when it was counted: a reload of the bits changes no slot); given
/// back on drop, the one way a slot ends.
pub(crate) struct Slot {
    table: Arc<AddrTable>,
    ip: IpAddr,
    net: Option<IpAddr>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut t = self.table.lock();
        let quiet = t.map.get_mut(&self.ip).is_some_and(|e| {
            e.open = e.open.saturating_sub(1);
            e.open == 0
        });
        if quiet {
            t.touch(self.ip);
        }
        if let Some(net) = self.net {
            let gone = t.nets.get_mut(&net).is_some_and(|n| {
                *n = n.saturating_sub(1);
                *n == 0
            });
            if gone {
                t.nets.remove(&net);
            }
        }
    }
}

impl AddrTable {
    fn lock(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// One more connection of `ip` (counted by [`group`]), if its limits
    /// let it.
    pub(crate) fn admit(self: &Arc<Self>, ip: IpAddr, now: Instant, r: AddrRules) -> Result<Slot, Refusal> {
        self.admit_as(ip, now, r, true)
    }

    /// One more connection of `ip` held at once, its rate not taken: for
    /// the question nginx asks of each write of the media site (`/_access`
    /// by `auth_request`, as fast as the uploads go), which must not spend
    /// the turns of the client's own connections.
    pub(crate) fn admit_held(self: &Arc<Self>, ip: IpAddr, now: Instant, r: AddrRules) -> Result<Slot, Refusal> {
        self.admit_as(ip, now, r, false)
    }

    fn admit_as(self: &Arc<Self>, ip: IpAddr, now: Instant, r: AddrRules, rate: bool) -> Result<Slot, Refusal> {
        let net = net_of(ip, r.net_bits);
        let ip = group(ip, r.v6_bits);
        let mut t = self.lock();
        let net_open = net.and_then(|n| t.nets.get(&n)).map_or(0, |n| *n as usize);
        if !t.map.contains_key(&ip) {
            if t.map.len() >= r.max_addresses && !t.forget_one() {
                return Err(Refusal::Table);
            }
            t.map.insert(ip, Entry { open: 0, bucket: Bucket::full(r.cap, now), stamp: 0 });
        }
        let e = t.map.get_mut(&ip).ok_or(Refusal::Table)?;
        let verdict = if e.open as usize >= r.per_addr {
            Err(Refusal::Connections)
        } else if net.is_some() && net_open >= r.per_net {
            // Before the rate: one refused spends no turn of its address.
            Err(Refusal::Net)
        } else if rate && !e.bucket.take(now, r.rate, r.cap) {
            Err(Refusal::Rate)
        } else {
            e.open += 1;
            Ok(())
        };
        let quiet = e.open == 0;
        if quiet {
            // Refused with nothing open: it was used, so it is kept the
            // longest (its spent burst is what holds it back).
            t.touch(ip);
        }
        if verdict.is_ok() {
            if let Some(n) = net {
                *t.nets.entry(n).or_default() += 1;
            }
        }
        drop(t);
        verdict.map(|()| Slot { table: self.clone(), ip, net })
    }

    /// The connections counted now against the net `net` (grouped).
    #[cfg(test)]
    pub(crate) fn net_open(&self, net: IpAddr) -> usize {
        self.lock().nets.get(&net).map_or(0, |n| *n as usize)
    }

    /// The nets with a connection counted now: none once every slot is
    /// given back.
    #[cfg(test)]
    pub(crate) fn nets_open(&self) -> usize {
        self.lock().nets.len()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().map.len()
    }

    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.lock().quiet.len()
    }
}

/// A rate a minute per key (an address, a signing key), for the access
/// API: a bucket of `per_min` tokens filled at `per_min` a minute, at most
/// `max_keys` keys; past them a request is refused until room comes, as
/// vguard did.
pub struct RateLimit<K> {
    per_sec: f64,
    cap: f64,
    max_keys: usize,
    map: Mutex<HashMap<K, Bucket>>,
}

impl<K: Hash + Eq> RateLimit<K> {
    pub fn new(per_min: u32, max_keys: usize) -> Self {
        let cap = f64::from(per_min);
        // 60: the seconds of a minute, a unit and no setting.
        Self { per_sec: cap / 60.0, cap, max_keys, map: Mutex::new(HashMap::new()) }
    }

    /// Takes one from the budget of `key`.
    pub fn allow(&self, key: K) -> bool {
        self.allow_at(key, Instant::now())
    }

    pub fn allow_at(&self, key: K, now: Instant) -> bool {
        let mut map = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&key) && map.len() >= self.max_keys {
            map.retain(|_, b| !b.is_full(now, self.per_sec, self.cap));
            if map.len() >= self.max_keys {
                return false;
            }
        }
        map.entry(key).or_insert_with(|| Bucket::full(self.cap, now)).take(now, self.per_sec, self.cap)
    }
}

/// The rates of the access API, from the section `access`: joins by
/// invite per address, and signed requests per address and per key (both
/// budgets apply, so a stream of new keys from one address is held too).
pub struct ApiLimits {
    pub joins: RateLimit<IpAddr>,
    pub signed_by_addr: RateLimit<IpAddr>,
    pub signed_by_key: RateLimit<String>,
}

impl ApiLimits {
    pub fn new(access: &vrelay_config::Access) -> Self {
        let max = access.api_max_addresses;
        Self {
            joins: RateLimit::new(access.joins_per_min, max),
            signed_by_addr: RateLimit::new(access.api_auth_per_min, max),
            signed_by_key: RateLimit::new(access.api_auth_per_min, max),
        }
    }

    /// A join by invite from `addr`.
    pub fn join(&self, addr: IpAddr) -> bool {
        self.joins.allow(addr.to_canonical())
    }

    /// A signed request from `addr` by `key`.
    pub fn signed(&self, addr: IpAddr, key: &str) -> bool {
        self.signed_by_addr.allow(addr.to_canonical()) && self.signed_by_key.allow(key.to_owned())
    }
}

/// The turns of the new WebSockets of the whole relay (`net.upgrades_per_sec`,
/// `net.upgrade_burst`): a token bucket whose tokens may be owed, so the
/// ones past the burst are taken in the order they came, each at its turn.
/// One address (by [`group`]) holds at most `net.ip_upgrades_waiting` turns
/// waiting at once, and one IPv6 net (by [`net_of`]) at most
/// `net.ip6_net_upgrades_waiting` over all its addresses: a few addresses
/// each within its own rate cannot take every turn and push the others
/// past the handshake time.
#[derive(Debug, Default)]
pub(crate) struct Pacer {
    inner: Mutex<PacerInner>,
}

#[derive(Debug, Default)]
struct PacerInner {
    bucket: Option<Bucket>,
    /// The turns waiting, by address; an address leaves at its last.
    waiting: HashMap<IpAddr, usize>,
    /// The same by IPv6 net, apart (a /48 and a /64 may be one number).
    waiting_nets: HashMap<IpAddr, usize>,
}

/// Who asks for a turn: its address as [`group`] counts it, and its IPv6
/// net as [`net_of`] does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Who {
    pub addr: IpAddr,
    pub net: Option<IpAddr>,
}

impl Who {
    pub(crate) fn of(ip: IpAddr, c: &vrelay_config::Config) -> Self {
        Self { addr: group(ip, v6_bits(&c.net)), net: net_of(ip, net_bits(c)) }
    }
}

/// A turn taken: the wait before it; the place it holds among the turns of
/// its address and its net while it waits, given back on drop.
#[derive(Debug)]
pub(crate) struct Turn<'p> {
    pub wait: Duration,
    held: Option<(&'p Pacer, Who)>,
}

/// One place less of `key` in `map`; the key leaves at its last.
fn release(map: &mut HashMap<IpAddr, usize>, key: IpAddr) {
    if let Some(n) = map.get_mut(&key) {
        *n = n.saturating_sub(1);
        if *n == 0 {
            map.remove(&key);
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if let Some((p, who)) = self.held.take() {
            let mut g = p.lock();
            release(&mut g.waiting, who.addr);
            if let Some(net) = who.net {
                release(&mut g.waiting_nets, net);
            }
        }
    }
}

/// Why a turn is not given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoTurn {
    /// The turn comes later than the handshake time.
    Late,
    /// The address holds its share of the waiting turns.
    Share,
}

/// How the turns are given, from `net`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PaceRules {
    pub rate: f64,
    pub burst: f64,
    /// Turns waiting at once of one address.
    pub per_addr: usize,
    /// Turns waiting at once of one IPv6 net.
    pub per_net: usize,
}

impl PaceRules {
    pub(crate) fn of(net: &vrelay_config::Net) -> Self {
        Self {
            rate: f64::from(net.upgrades_per_sec),
            burst: net.upgrade_burst as f64,
            per_addr: net.ip_upgrades_waiting,
            per_net: net.ip6_net_upgrades_waiting,
        }
    }
}

impl Pacer {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, PacerInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// This one's turn, taken: `who` is its address and its net, `None` for
    /// one counted as no client (a trusted proxy itself). Not given
    /// (nothing taken) when it would come later than `most` from now, or
    /// when it would wait and its address or its net holds its share of the
    /// waiting.
    pub(crate) fn turn(&self, who: Option<Who>, now: Instant, r: PaceRules, most: Duration) -> Result<Turn<'_>, NoTurn> {
        let mut g = self.lock();
        let b = g.bucket.get_or_insert_with(|| Bucket::full(r.burst, now));
        b.refill(now, r.rate, r.burst);
        let owed = 1.0 - b.tokens;
        let wait = if owed <= 0.0 { Duration::ZERO } else { Duration::from_secs_f64(owed / r.rate.max(f64::MIN_POSITIVE)) };
        if wait > most {
            return Err(NoTurn::Late);
        }
        let held = match who {
            Some(who) if !wait.is_zero() => {
                let addr_full = g.waiting.get(&who.addr).copied().unwrap_or(0) >= r.per_addr;
                let net_full = who.net.is_some_and(|n| g.waiting_nets.get(&n).copied().unwrap_or(0) >= r.per_net);
                if addr_full || net_full {
                    return Err(NoTurn::Share);
                }
                *g.waiting.entry(who.addr).or_default() += 1;
                if let Some(n) = who.net {
                    *g.waiting_nets.entry(n).or_default() += 1;
                }
                Some((self, who))
            }
            _ => None,
        };
        if let Some(b) = g.bucket.as_mut() {
            b.tokens -= 1.0;
        }
        Ok(Turn { wait, held })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const PACE: PaceRules = PaceRules { rate: 10.0, burst: 2.0, per_addr: 1000, per_net: 1000 };

    /// An IPv4 address: no net of its own.
    fn v4(addr: IpAddr) -> Who {
        Who { addr, net: None }
    }

    fn defaults() -> vrelay_config::Config {
        vrelay_config::Config::load_from([("VRELAY_ENV_FILE", "/nonexistent"), ("VRELAY_GATE_REQUIRE_KEY", "no"), ("VRELAY_AUTH_RELAY_HOSTS", "relay.test")]).unwrap()
    }

    /// The third security review (F-A): about 1 000 /64s of one /48, each
    /// at its 20 connections, took all of `NET_MAX_CONNECTIONS` (20 000),
    /// and every honest connection was refused at the door. At the
    /// defaults the /48 holds `NET_IP6_NET_MAX_CONNECTIONS` (2 000); an
    /// address of another prefix and an IPv4 address connect; an honest
    /// address inside the flooded /48 is refused too (the price of the
    /// tier) until the flood ends, and then the count is back at zero.
    #[test]
    fn one_ipv6_net_cannot_take_every_connection() {
        let c = defaults();
        let r = AddrRules::of(&c);
        assert_eq!((r.max_addresses, r.per_addr, r.per_net, r.v6_bits, r.net_bits), (20_000, 20, 2_000, 64, 48));
        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let ip = |s: String| s.parse::<IpAddr>().unwrap();
        let flooded = ip("2001:db8:aaaa::".into());
        let mut held = Vec::new();
        let (mut by_net, mut other) = (0, 0);
        for n in 0..1000u32 {
            for h in 1..=20u32 {
                match t.admit(ip(format!("2001:db8:aaaa:{n:x}::{h:x}")), now, r) {
                    Ok(s) => held.push(s),
                    Err(Refusal::Net) => by_net += 1,
                    Err(_) => other += 1,
                }
            }
        }
        assert_eq!((held.len(), by_net, other), (2_000, 18_000, 0), "the /48 holds its cap, no more");
        assert_eq!(t.net_open(flooded), 2_000);
        let honest = t.admit(ip("2001:db8:bbbb:1::1".into()), now, r).expect("an address of another /48 connects");
        let v4 = t.admit(ip("203.0.113.1".into()), now, r).expect("an IPv4 address connects");
        assert_eq!(t.admit(ip("2001:db8:aaaa:ffff::1".into()), now, r).err(), Some(Refusal::Net), "an honest address inside the flooded /48 is refused");
        drop(held);
        assert_eq!(t.net_open(flooded), 0, "every slot given back");
        assert!(t.admit(ip("2001:db8:aaaa:ffff::1".into()), now, r).is_ok(), "and then it connects");
        drop((honest, v4));
        assert_eq!(t.nets_open(), 0);
    }

    /// A slot of a net is given back whatever the way: dropped open,
    /// refused by its address, by its rate, by its net, held without a
    /// rate; thousands of them leave no count behind (a leak would refuse a
    /// whole /48 for ever).
    #[test]
    fn the_count_of_a_net_comes_back_to_zero() {
        let r = AddrRules { max_addresses: 500, per_addr: 2, rate: 1.0, cap: 3.0, v6_bits: 64, per_net: 50, net_bits: 48 };
        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let net: IpAddr = "2001:db8:cc::".parse().unwrap();
        let mut held = Vec::new();
        for i in 0..5_000u32 {
            let ip: IpAddr = format!("2001:db8:cc:{:x}::1", i % 700).parse().unwrap();
            let got = if i % 3 == 0 { t.admit_held(ip, now, r) } else { t.admit(ip, now, r) };
            if let Ok(s) = got {
                held.push(s);
            }
            if held.len() > 40 || i % 7 == 0 {
                held.drain(..held.len() / 2);
            }
            assert!(t.net_open(net) <= 50);
            assert_eq!(t.net_open(net), held.len(), "counted as held, at step {i}");
        }
        drop(held);
        assert_eq!(t.net_open(net), 0);
        assert_eq!(t.nets_open(), 0);
    }

    #[test]
    fn the_waiting_turns_of_one_net_are_its_share() {
        let p = Pacer::new();
        let now = Instant::now();
        let most = Duration::from_secs(60);
        // No burst: every turn waits and holds a place.
        let r = PaceRules { rate: 1.0, burst: 0.0, per_addr: 2, per_net: 3 };
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        let six = |s: &str| Who { addr: group(ip(s), 64), net: net_of(ip(s), 48) };
        let a1 = p.turn(Some(six("2001:db8:1:1::1")), now, r, most).unwrap();
        let _a2 = p.turn(Some(six("2001:db8:1:1::2")), now, r, most).unwrap();
        let _b1 = p.turn(Some(six("2001:db8:1:2::1")), now, r, most).unwrap();
        assert_eq!(p.turn(Some(six("2001:db8:1:3::1")), now, r, most).err(), Some(NoTurn::Share), "another /64 of the net: the net's share is taken");
        assert!(p.turn(Some(six("2001:db8:2:1::1")), now, r, most).is_ok(), "another /48 has its own");
        assert!(p.turn(Some(v4(ip("203.0.113.1"))), now, r, most).is_ok(), "IPv4 has no net");
        drop(a1);
        assert!(p.turn(Some(six("2001:db8:1:3::1")), now, r, most).is_ok(), "a turn over gives its place back to the net");
        assert_eq!(net_of(ip("::ffff:203.0.113.1"), 48), None, "IPv4 in IPv6 is IPv4");
    }

    #[test]
    fn new_websockets_wait_their_turn() {
        let p = Pacer::new();
        let now = Instant::now();
        let most = Duration::from_secs(2);
        let wait = |at| p.turn(None, at, PACE, most).map(|t| t.wait);
        assert_eq!(wait(now), Ok(Duration::ZERO));
        assert_eq!(wait(now), Ok(Duration::ZERO), "the burst");
        let w = wait(now).unwrap();
        assert!((w.as_secs_f64() - 0.1).abs() < 1e-6, "then one each tenth of a second: {w:?}");
        let w = wait(now).unwrap();
        assert!((w.as_secs_f64() - 0.2).abs() < 1e-6, "in the order they came: {w:?}");
        for _ in 0..18 {
            wait(now).unwrap();
        }
        assert_eq!(wait(now), Err(NoTurn::Late), "a turn past the handshake time is refused");
        assert!(wait(now + Duration::from_secs(1)).is_ok(), "and taken again a second later");
    }

    #[test]
    fn one_address_holds_its_share_of_the_waiting_turns() {
        let p = Pacer::new();
        let now = Instant::now();
        let most = Duration::from_secs(10);
        let r = PaceRules { per_addr: 2, ..PACE };
        let a: IpAddr = "203.0.113.1".parse().unwrap();
        let b: IpAddr = "203.0.113.2".parse().unwrap();
        // The burst waits for nothing and holds no place.
        let burst: Vec<_> = (0..2).map(|_| p.turn(Some(v4(a)), now, r, most).unwrap()).collect();
        assert!(burst.iter().all(|t| t.wait.is_zero()));
        let first = p.turn(Some(v4(a)), now, r, most).unwrap();
        let _second = p.turn(Some(v4(a)), now, r, most).unwrap();
        assert!(!first.wait.is_zero());
        assert_eq!(p.turn(Some(v4(a)), now, r, most).err(), Some(NoTurn::Share), "its share is taken");
        let other = p.turn(Some(v4(b)), now, r, most).unwrap();
        assert!((other.wait.as_secs_f64() - 0.3).abs() < 1e-6, "another address waits only for the turns before it: {:?}", other.wait);
        drop(first);
        assert!(p.turn(Some(v4(a)), now, r, most).is_ok(), "a turn over gives its place back");
        assert!(p.turn(None, now, r, most).is_ok(), "one counted as no client has no share");
        drop((burst, other));
    }

    #[test]
    fn an_ipv6_prefix_is_one_address() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert_eq!(group(ip("2001:db8:1:2:aaaa::1"), 64), ip("2001:db8:1:2::"));
        assert_eq!(group(ip("2001:db8:1:2:ffff::9"), 64), group(ip("2001:db8:1:2::1"), 64));
        assert_ne!(group(ip("2001:db8:1:3::1"), 64), group(ip("2001:db8:1:2::1"), 64));
        assert_eq!(group(ip("2001:db8::1"), 128), ip("2001:db8::1"), "128: each address");
        assert_eq!(group(ip("2001:db8::1"), 1), ip("::"));
        assert_eq!(group(ip("::ffff:203.0.113.9"), 64), ip("203.0.113.9"), "IPv4 in IPv6 is IPv4, whole");
        assert_eq!(group(ip("203.0.113.9"), 64), ip("203.0.113.9"));

        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let r = AddrRules { max_addresses: 100, per_addr: 2, rate: 1.0, cap: 100.0, v6_bits: 64, per_net: 1_000_000, net_bits: 48 };
        let _a = t.admit(ip("2001:db8:1:2::1"), now, r).unwrap();
        let _b = t.admit(ip("2001:db8:1:2::2"), now, r).unwrap();
        assert_eq!(t.admit(ip("2001:db8:1:2::3"), now, r).err(), Some(Refusal::Connections), "a third address of the /64 is the third connection");
        assert!(t.admit(ip("2001:db8:1:3::1"), now, r).is_ok(), "the next /64 is another address");
    }

    #[test]
    fn a_full_table_takes_a_new_address_without_a_walk() {
        // Before the queue, each new address past a full table walked it
        // (`retain`): here 200 000 × 20 000 steps, minutes of a test; now a
        // few steps each.
        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let r = AddrRules { max_addresses: 20_000, per_addr: 2, rate: 1.0, cap: 3.0, v6_bits: 64, per_net: 1_000_000, net_bits: 48 };
        for i in 0..200_000u32 {
            let ip = IpAddr::from(std::net::Ipv4Addr::from(0x0a00_0000 + i));
            drop(t.admit(ip, now, r).unwrap_or_else(|e| panic!("address {i}: {e:?}")));
            assert!(t.len() <= 20_000);
            assert!(t.queued() <= 2 * t.len().max(1) + 1, "the queue of the quiet stays bounded: {}", t.queued());
        }
        // One with a connection open is never forgotten.
        let held = t.admit("192.0.2.1".parse().unwrap(), now, r).unwrap();
        for i in 0..40_000u32 {
            let ip = IpAddr::from(std::net::Ipv4Addr::from(0x0b00_0000 + i));
            drop(t.admit(ip, now, r).unwrap());
        }
        let held_ip: IpAddr = "192.0.2.1".parse().unwrap();
        assert_eq!(t.admit(held_ip, now, r).map(drop), Ok(()), "its second of the burst");
        assert_eq!(t.admit(held_ip, now, r).map(drop), Ok(()), "its third");
        assert_eq!(t.admit(held_ip, now, r).err(), Some(Refusal::Rate), "its burst of three is spent: it was kept");
        drop(held);
    }

    fn rules() -> AddrRules {
        AddrRules { max_addresses: 3, per_addr: 2, rate: 1.0, cap: 3.0, v6_bits: 64, per_net: 1_000_000, net_bits: 48 }
    }

    #[test]
    fn connections_at_once_and_a_burst() {
        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let ip: IpAddr = "203.0.113.1".parse().unwrap();
        let a = t.admit(ip, now, rules()).unwrap();
        let b = t.admit(ip, now, rules()).unwrap();
        assert_eq!(t.admit(ip, now, rules()).err(), Some(Refusal::Connections));
        drop(a);
        let c = t.admit(ip, now, rules()).unwrap();
        drop((b, c));
        assert_eq!(t.admit(ip, now, rules()).err(), Some(Refusal::Rate), "the burst of three is spent");
        assert!(t.admit(ip, now + Duration::from_secs(1), rules()).is_ok(), "one a second");
    }

    #[test]
    fn the_table_forgets_quiet_addresses_first() {
        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let ips: Vec<IpAddr> = (1..=5).map(|i| format!("198.51.100.{i}").parse().unwrap()).collect();
        let held = t.admit(ips[0], now, rules()).unwrap();
        drop(t.admit(ips[1], now, rules()).unwrap());
        drop(t.admit(ips[2], now, rules()).unwrap());
        // Full; the two closed ones are forgotten, the open one stays.
        drop(t.admit(ips[3], now, rules()).unwrap());
        assert!(t.len() <= 3);
        let _more: Vec<_> = (0..2).map(|_| t.admit(ips[0], now, rules())).collect();
        drop(held);
        assert!(t.len() <= 3);
    }

    #[test]
    fn the_table_full_of_open_addresses_refuses() {
        let t = Arc::new(AddrTable::default());
        let now = Instant::now();
        let r = AddrRules { max_addresses: 2, ..rules() };
        let _a = t.admit("192.0.2.1".parse().unwrap(), now, r).unwrap();
        let _b = t.admit("192.0.2.2".parse().unwrap(), now, r).unwrap();
        assert_eq!(t.admit("192.0.2.3".parse().unwrap(), now, r).err(), Some(Refusal::Table));
    }

    #[test]
    fn ten_joins_a_minute() {
        let l = RateLimit::new(10, 100);
        let now = Instant::now();
        let ip: IpAddr = "203.0.113.9".parse().unwrap();
        for _ in 0..10 {
            assert!(l.allow_at(ip, now));
        }
        assert!(!l.allow_at(ip, now));
        assert!(l.allow_at(ip, now + Duration::from_secs(6)), "one more every six seconds");
        assert!(l.allow_at("203.0.113.10".parse().unwrap(), now), "another address has its own");
    }

    #[test]
    fn a_full_rate_table_refuses_new_keys() {
        let l = RateLimit::new(1, 1);
        let now = Instant::now();
        assert!(l.allow_at(1u8, now));
        assert!(!l.allow_at(2u8, now), "no room for a second key");
        assert!(l.allow_at(2u8, now + Duration::from_secs(60)), "the first is forgotten once full again");
    }
}
