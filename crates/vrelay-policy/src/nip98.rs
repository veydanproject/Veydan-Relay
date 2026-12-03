// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Who is asking the access API: NIP-98, and the authorization of Blossom
//! (kind 24242) for the media host (vguard's nip98.rs).
//!
//! A request carries `Authorization: Nostr <base64 of an event>`: kind
//! 27235, signed by the user's key, naming the address (`u`), the method
//! and the sha256 of the body (`payload`) it was signed for, made within
//! `ACCESS_API_CLOCK_SKEW_SECS` of now. An event opens one request: its id
//! is remembered for as long as it could be used again.

use std::collections::{HashSet, VecDeque};
use std::sync::Mutex;
use std::time::Instant;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use vrelay_config::Config;
use vrelay_proto::Event;

const SCHEME: &str = "Nostr ";
/// The kind of NIP-98.
pub const KIND_HTTP_AUTH: u16 = 27235;
/// The kind of the authorization of Blossom (BUD-01).
pub const KIND_BLOSSOM_AUTH: u16 = 24242;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthError {
    Missing,
    Invalid(String),
    Expired,
    Replay,
    /// As many used events are remembered as may be.
    Busy,
}

/// A signed request whose event has not taken a replay slot yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    /// Hex.
    pub pubkey: String,
    pub event: [u8; 32],
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    crate::hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref())
}

/// The signed event of an `Authorization: Nostr …` header, its id and
/// signature checked (nip98.rs:62-80).
fn event_of(header: Option<&str>, max_header: usize) -> Result<Event, AuthError> {
    let header = header.ok_or(AuthError::Missing)?;
    if header.len() > max_header {
        return Err(AuthError::Invalid("the header is too long".into()));
    }
    let encoded = header.strip_prefix(SCHEME).ok_or_else(|| AuthError::Invalid("the scheme is not Nostr".into()))?;
    let json = STANDARD.decode(encoded.trim()).map_err(|_| AuthError::Invalid("not base64".into()))?;
    let text = std::str::from_utf8(&json).map_err(|_| AuthError::Invalid("not an event".into()))?;
    let event = Event::parse(text).map_err(|_| AuthError::Invalid("not an event".into()))?;
    if !event.verify() {
        return Err(AuthError::Invalid("the id or the signature does not check".into()));
    }
    Ok(event)
}

/// The value of the first tag named `name` that has one (nip98.rs:82-87).
fn tag<'a>(e: &'a Event, name: &str) -> Option<&'a str> {
    e.tags().find(|t| t.name() == name && t.value().is_some()).and_then(|t| t.value())
}

/// The ids of the events used, for as long as they could be used again.
#[derive(Debug, Default)]
struct Seen {
    ids: HashSet<[u8; 32]>,
    order: VecDeque<([u8; 32], Instant)>,
}

impl Seen {
    fn take(&mut self, id: [u8; 32], at: Instant, remember_secs: u64, max: usize) -> Result<(), AuthError> {
        while let Some((old, when)) = self.order.front() {
            if at.saturating_duration_since(*when).as_secs() < remember_secs {
                break;
            }
            self.ids.remove(old);
            self.order.pop_front();
        }
        if self.ids.contains(&id) {
            return Err(AuthError::Replay);
        }
        if self.ids.len() >= max {
            return Err(AuthError::Busy);
        }
        self.ids.insert(id);
        self.order.push_back((id, at));
        Ok(())
    }
}

/// Checks the requests of the API and remembers their events.
#[derive(Debug)]
pub struct Nip98 {
    /// `ACCESS_PUBLIC_URL`, without a trailing slash.
    public_url: String,
    /// `ACCESS_API_CLOCK_SKEW_SECS`.
    window_secs: u64,
    /// `ACCESS_API_MAX_HEADER_BYTES`.
    max_header: usize,
    /// `ACCESS_API_MAX_REMEMBERED`.
    max_remembered: usize,
    seen: Mutex<Seen>,
}

impl Nip98 {
    pub fn new(public_url: &str, window_secs: u64, max_header: usize, max_remembered: usize) -> Nip98 {
        Nip98 { public_url: public_url.trim_end_matches('/').to_string(), window_secs, max_header, max_remembered, seen: Mutex::default() }
    }

    pub fn from_config(c: &Config) -> Nip98 {
        let a = &c.access;
        Nip98::new(a.public_url.as_deref().unwrap_or_default(), a.api_clock_skew_secs.as_secs(), a.api_max_header_bytes, a.api_max_remembered)
    }

    /// The address a request for `path_and_query` is signed for.
    pub fn url_of(&self, path_and_query: &str) -> String {
        format!("{}{}", self.public_url, path_and_query)
    }

    /// The key (hex) that signed the request, its event used up.
    pub fn check(&self, header: Option<&str>, method: &str, path_and_query: &str, body: &[u8], now: u64, at: Instant) -> Result<String, AuthError> {
        let verified = self.verify(header, method, path_and_query, body, now)?;
        self.remember(verified.event, at)?;
        Ok(verified.pubkey)
    }

    /// The signature and the tags of the request, no replay slot taken
    /// (nip98.rs:150-183).
    pub fn verify(&self, header: Option<&str>, method: &str, path_and_query: &str, body: &[u8], now: u64) -> Result<Verified, AuthError> {
        let event = event_of(header, self.max_header)?;
        if event.kind() != KIND_HTTP_AUTH {
            return Err(AuthError::Invalid(format!("the event is not of kind {KIND_HTTP_AUTH}")));
        }
        if event.created_at().abs_diff(now) > self.window_secs {
            return Err(AuthError::Expired);
        }
        match tag(&event, "u") {
            Some(u) if u == self.url_of(path_and_query) => {}
            Some(_) => return Err(AuthError::Invalid("signed for another address".into())),
            None => return Err(AuthError::Invalid("no `u` tag".into())),
        }
        match tag(&event, "method") {
            Some(m) if m.eq_ignore_ascii_case(method) => {}
            Some(_) => return Err(AuthError::Invalid("signed for another method".into())),
            None => return Err(AuthError::Invalid("no `method` tag".into())),
        }
        if !body.is_empty() {
            match tag(&event, "payload") {
                Some(p) if p.eq_ignore_ascii_case(&sha256_hex(body)) => {}
                Some(_) => return Err(AuthError::Invalid("signed for another body".into())),
                None => return Err(AuthError::Invalid("no `payload` tag".into())),
            }
        }
        Ok(Verified { pubkey: event.pubkey().to_hex(), event: *event.id().as_bytes() })
    }

    /// The event of a request is used, at `at`: remembered two windows and
    /// a second (an event dated a window ahead is good now and for two
    /// windows more; the clock counts whole seconds).
    /// How many used events are remembered now.
    pub fn remembered(&self) -> usize {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).ids.len()
    }

    pub fn remember(&self, event: [u8; 32], at: Instant) -> Result<(), AuthError> {
        let remember_secs = self.window_secs.saturating_mul(2).saturating_add(2);
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).take(event, at, remember_secs, self.max_remembered)
    }
}

/// The key (hex) of a Blossom authorization (kind 24242, as the app sends
/// with every upload): signed, its `expiration` still ahead. It is made to
/// be used more than once until then (an upload is retried), so nothing is
/// remembered (nip98.rs:190-206).
pub fn blossom_signer(header: Option<&str>, now: u64, max_header: usize) -> Result<String, AuthError> {
    let event = event_of(header, max_header)?;
    if event.kind() != KIND_BLOSSOM_AUTH {
        return Err(AuthError::Invalid(format!("the event is not of kind {KIND_BLOSSOM_AUTH}")));
    }
    let expiration = tag(&event, "expiration").and_then(|e| e.parse::<u64>().ok()).ok_or_else(|| AuthError::Invalid("no expiration".into()))?;
    if expiration <= now {
        return Err(AuthError::Expired);
    }
    Ok(event.pubkey().to_hex())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use nostr::prelude::*;
    use std::time::Duration;

    pub(crate) const BASE: &str = "https://relay.example.org";
    const PATH: &str = "/.well-known/veydan-access/v1/join";
    const NOW: u64 = 1_800_000_000;

    pub(crate) fn nip98() -> Nip98 {
        Nip98::new(&format!("{BASE}/"), 60, 16 * 1024, 100_000)
    }

    pub(crate) fn header(keys: &Keys, kind: u16, tags: &[(&str, String)], at: u64) -> String {
        let ev = EventBuilder::new(Kind::from(kind), "")
            .tags(tags.iter().map(|(k, v)| Tag::parse([*k, v.as_str()]).unwrap()))
            .custom_created_at(Timestamp::from_secs(at))
            .finalize(keys)
            .unwrap();
        format!("Nostr {}", STANDARD.encode(serde_json::to_vec(&ev).unwrap()))
    }

    pub(crate) fn signed(keys: &Keys, url: &str, method: &str, body: &[u8], at: u64) -> String {
        let mut tags = vec![("u", url.to_string()), ("method", method.to_string())];
        if !body.is_empty() {
            tags.push(("payload", sha256_hex(body)));
        }
        header(keys, KIND_HTTP_AUTH, &tags, at)
    }

    /// nip98.rs:230-258.
    #[test]
    fn a_request_is_signed_for_its_address_method_body_and_minute() {
        let n = nip98();
        let keys = Keys::generate();
        let url = format!("{BASE}{PATH}");
        let body = br#"{"invite":"x"}"#;
        let t = Instant::now();
        let h = signed(&keys, &url, "POST", body, NOW);
        assert_eq!(n.check(Some(&h), "POST", PATH, body, NOW + 30, t), Ok(keys.public_key().to_hex()));
        assert_eq!(n.check(Some(&h), "POST", PATH, body, NOW + 30, t), Err(AuthError::Replay), "once");
        let h = signed(&keys, &url, "POST", body, NOW);
        let h2 = signed(&keys, &url, "POST", body, NOW + 1);
        assert_eq!(n.check(Some(&h), "POST", PATH, body, NOW + 61, t), Err(AuthError::Expired));
        assert_eq!(n.check(Some(&h2), "GET", PATH, body, NOW, t), Err(AuthError::Invalid("signed for another method".into())));
        assert_eq!(n.check(Some(&h2), "POST", "/other", body, NOW, t), Err(AuthError::Invalid("signed for another address".into())));
        assert_eq!(n.check(Some(&h2), "POST", PATH, b"{}", NOW, t), Err(AuthError::Invalid("signed for another body".into())));
        assert_eq!(n.check(None, "POST", PATH, body, NOW, t), Err(AuthError::Missing));
        assert_eq!(n.check(Some("Basic x"), "POST", PATH, body, NOW, t), Err(AuthError::Invalid("the scheme is not Nostr".into())));
        assert_eq!(n.check(Some("Nostr !!"), "POST", PATH, body, NOW, t), Err(AuthError::Invalid("not base64".into())));
        assert_eq!(n.check(Some(&"x".repeat(16 * 1024 + 1)), "POST", PATH, body, NOW, t), Err(AuthError::Invalid("the header is too long".into())));
        let other_kind = header(&keys, 1, &[("u", url.clone()), ("method", "POST".into())], NOW);
        assert_eq!(n.check(Some(&other_kind), "POST", PATH, b"", NOW, t), Err(AuthError::Invalid("the event is not of kind 27235".into())));
        let no_payload = header(&keys, KIND_HTTP_AUTH, &[("u", url.clone()), ("method", "POST".into())], NOW);
        assert_eq!(n.check(Some(&no_payload), "POST", PATH, body, NOW, t), Err(AuthError::Invalid("no `payload` tag".into())));
        // A GET has no body to sign.
        let get = header(&keys, KIND_HTTP_AUTH, &[("u", url.clone()), ("method", "get".into())], NOW);
        assert!(n.check(Some(&get), "GET", PATH, b"", NOW, t).is_ok());
        // A tampered event does not check.
        let mut ev: serde_json::Value = serde_json::from_slice(&STANDARD.decode(&h2["Nostr ".len()..]).unwrap()).unwrap();
        ev["created_at"] = (NOW + 2).into();
        let bad = format!("Nostr {}", STANDARD.encode(ev.to_string()));
        assert_eq!(n.check(Some(&bad), "POST", PATH, body, NOW, t), Err(AuthError::Invalid("the id or the signature does not check".into())));
    }

    /// nip98.rs:260-268.
    #[test]
    fn the_used_events_are_forgotten_after_two_windows() {
        let mut s = Seen::default();
        let t = Instant::now();
        assert!(s.take([1; 32], t, 122, 10).is_ok());
        assert_eq!(s.take([1; 32], t + Duration::from_secs(60), 122, 10), Err(AuthError::Replay));
        assert!(s.take([1; 32], t + Duration::from_secs(122), 122, 10).is_ok());
        assert_eq!(s.order.len(), 1);
        assert!(s.take([2; 32], t + Duration::from_secs(122), 122, 2).is_ok());
        assert_eq!(s.take([3; 32], t + Duration::from_secs(122), 122, 2), Err(AuthError::Busy));
    }

    /// nip98.rs:270-280.
    #[test]
    fn verification_does_not_remember_until_requested() {
        let n = nip98();
        let keys = Keys::generate();
        let h = signed(&keys, &format!("{BASE}{PATH}"), "POST", b"{}", NOW);
        let first = n.verify(Some(&h), "POST", PATH, b"{}", NOW).unwrap();
        let second = n.verify(Some(&h), "POST", PATH, b"{}", NOW).unwrap();
        assert_eq!(first, second);
        let t = Instant::now();
        n.remember(first.event, t).unwrap();
        assert_eq!(n.remember(second.event, t), Err(AuthError::Replay));
    }

    /// nip98.rs:282-294.
    #[test]
    fn a_blossom_authorization_until_its_expiration() {
        let keys = Keys::generate();
        let max = 16 * 1024;
        let h = header(&keys, KIND_BLOSSOM_AUTH, &[("t", "upload".into()), ("expiration", (NOW + 60).to_string())], NOW);
        assert_eq!(blossom_signer(Some(&h), NOW, max), Ok(keys.public_key().to_hex()));
        assert_eq!(blossom_signer(Some(&h), NOW, max), Ok(keys.public_key().to_hex()), "used again");
        assert_eq!(blossom_signer(Some(&h), NOW + 60, max), Err(AuthError::Expired));
        let none = header(&keys, KIND_BLOSSOM_AUTH, &[("t", "upload".into())], NOW);
        assert!(matches!(blossom_signer(Some(&none), NOW, max), Err(AuthError::Invalid(_))));
        let nip98 = header(&keys, KIND_HTTP_AUTH, &[("expiration", (NOW + 60).to_string())], NOW);
        assert!(matches!(blossom_signer(Some(&nip98), NOW, max), Err(AuthError::Invalid(_))));
        assert_eq!(blossom_signer(None, NOW, max), Err(AuthError::Missing));
    }
}
