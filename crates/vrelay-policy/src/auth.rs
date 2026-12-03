// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! NIP-42: which key a connection signed in with (vguard's auth.rs and
//! session.rs).
//!
//! The AUTH is a kind 22242 signed by its key, over a challenge this
//! connection was given and has not signed in with, naming this relay
//! (ws or wss, one of `AUTH_RELAY_HOSTS`; the path and the query, which
//! holds the app key, are not compared), made within `AUTH_CLOCK_SKEW_SECS`
//! of now. Without the name of the relay a relay elsewhere could pass our
//! challenge on to its own user and sign in here as them. A challenge signs
//! in once, so the wide window of the clock opens no replay.

use vrelay_proto::{kind, Event, PubKey};

use crate::lists::Lists;
use crate::session::{Session, Settings};
use crate::words::{self, Frame};

/// The value of the first tag named `name`, when that tag has one
/// (auth.rs:37-45: the first tag of the name decides).
fn tag<'a>(e: &'a Event, name: &str) -> Option<&'a str> {
    e.tags().find(|t| t.name() == name).and_then(|t| t.value())
}

/// Whether `relay` (the `relay` tag) names this relay: ws or wss, one of
/// `hosts` in any case; a path or a query does not matter.
pub fn names_this_relay(hosts: &[String], relay: &str) -> bool {
    let Ok(url) = url::Url::parse(relay) else {
        return false;
    };
    matches!(url.scheme(), "wss" | "ws") && url.host_str().is_some_and(|h| hosts.iter().any(|x| x.eq_ignore_ascii_case(h)))
}

/// The AUTH event against the challenges of `session`, at `now` (unix
/// seconds): the key and the challenge, or why not (auth.rs:58-89).
pub fn verify<'a>(session: &Session, settings: &Settings, e: &'a Event, now: u64) -> Result<(PubKey, &'a str), &'static str> {
    if e.kind() != kind::AUTH {
        return Err(words::AUTH_KIND);
    }
    if !e.verify() {
        return Err(words::AUTH_BAD_SIG);
    }
    if e.created_at().abs_diff(now) > settings.clock_skew_secs {
        return Err(words::AUTH_CLOCK);
    }
    let challenge = tag(e, "challenge").ok_or(words::AUTH_NO_CHALLENGE)?;
    if !session.knows_challenge(challenge) {
        return Err(words::AUTH_NOT_OURS);
    }
    let relay = tag(e, "relay").ok_or(words::AUTH_NO_RELAY)?;
    if !names_this_relay(&settings.relay_hosts, relay) {
        return Err(words::AUTH_OTHER_RELAY);
    }
    Ok((*e.pubkey(), challenge))
}

/// An AUTH of the client: its one `OK` (session.rs:526-583). Signed in on
/// `OK true ""`; a denied key and a second key are refused and leave the
/// connection as it was. The caller ends a wait for the AUTH after this
/// ([`Session::wait_over`]), whatever the answer.
pub fn auth(session: &mut Session, settings: &Settings, lists: &Lists, e: &Event, now: u64) -> Frame {
    let (key, challenge) = match verify(session, settings, e, now) {
        Ok(v) => v,
        Err(why) => return Frame::ok(e.id(), false, format!("invalid: {why}")),
    };
    // A denied key does not sign in: so it reads no gift wrap of its own,
    // the one thing that needs the key.
    if lists.denied.contains(key.hex().as_str()) {
        return Frame::ok(e.id(), false, words::AUTH_KEY_DENIED);
    }
    if session.signed_in().is_some_and(|k| *k != key) {
        return Frame::ok(e.id(), false, words::AUTH_OTHER_KEY);
    }
    let challenge = challenge.to_string();
    session.sign_in(key, &challenge);
    words::accepted(e.id())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::session::Role;
    use nostr::prelude::*;

    pub(crate) const NOW: u64 = 1_800_000_000;
    const DAY: u64 = 24 * 3600;

    pub(crate) fn settings() -> Settings {
        Settings::defaults(&["relay.example.org", "r.example.net"])
    }

    /// A signed event as the app makes it, read by vrelay-proto.
    pub(crate) fn event(keys: &Keys, kind: u16, tags: &[&[&str]], content: &str, at: u64) -> vrelay_proto::Event {
        let tags = tags.iter().map(|t| Tag::parse(t.iter().copied()).unwrap());
        let ev = EventBuilder::new(Kind::from(kind), content).tags(tags).custom_created_at(Timestamp::from_secs(at)).finalize(keys).unwrap();
        vrelay_proto::Event::parse(&serde_json::to_string(&ev).unwrap()).unwrap()
    }

    pub(crate) fn auth_event(keys: &Keys, challenge: &str, relay: &str, at: u64) -> vrelay_proto::Event {
        event(keys, 22242, &[&["challenge", challenge], &["relay", relay]], "", at)
    }

    /// A client session whose challenge is `c1`'s bytes.
    pub(crate) fn client(s: &Settings) -> (Session, String) {
        let mut session = Session::new(Role::Client, s);
        let Some(Frame::Auth(c)) = session.connect(s, [0xc1; 16]) else { panic!("a challenge") };
        (session, c)
    }

    fn refused(f: &Frame, why: &str) -> bool {
        matches!(f, Frame::Ok { taken: false, message, .. } if message == &format!("invalid: {why}"))
    }

    /// auth.rs:121-137.
    #[test]
    fn a_good_auth_signs_in() {
        let s = settings();
        let keys = Keys::generate();
        let (mut session, c) = client(&s);
        let ev = auth_event(&keys, &c, "wss://relay.example.org/?key=appkey", NOW);
        assert_eq!(auth(&mut session, &s, &Lists::none(), &ev, NOW + 5), words::accepted(ev.id()));
        assert_eq!(session.signed_in().unwrap().to_hex(), keys.public_key().to_hex());
        assert!(!session.has_challenge(), "the challenge is spent");
        // An alias, upper case, no path; a phone two days off either way.
        for (relay, at) in [("wss://R.EXAMPLE.NET", NOW), ("ws://relay.example.org", NOW - 2 * DAY), ("wss://relay.example.org", NOW + 2 * DAY)] {
            let (session, c) = client(&s);
            assert!(verify(&session, &s, &auth_event(&keys, &c, relay, at), NOW).is_ok(), "{relay} {at}");
        }
    }

    /// auth.rs:141-202, with the words of each refusal.
    #[test]
    fn what_does_not_sign_in() {
        let s = settings();
        let keys = Keys::generate();
        let (session, c) = client(&s);
        let check = |ev: &vrelay_proto::Event| verify(&session, &s, ev, NOW).map(|_| ());
        assert_eq!(check(&auth_event(&keys, "c2", "wss://relay.example.org", NOW)), Err(words::AUTH_NOT_OURS));
        assert_eq!(check(&auth_event(&keys, &c, "wss://evil.example.com", NOW)), Err(words::AUTH_OTHER_RELAY));
        assert_eq!(check(&auth_event(&keys, &c, "wss://relay.example.org.evil.com", NOW)), Err(words::AUTH_OTHER_RELAY));
        assert_eq!(check(&auth_event(&keys, &c, "https://relay.example.org", NOW)), Err(words::AUTH_OTHER_RELAY));
        assert_eq!(check(&auth_event(&keys, &c, "not a url", NOW)), Err(words::AUTH_OTHER_RELAY));
        for at in [NOW - 4 * DAY, NOW + 4 * DAY] {
            assert_eq!(check(&auth_event(&keys, &c, "wss://relay.example.org", at)), Err(words::AUTH_CLOCK));
        }
        let note = event(&keys, 1, &[&["challenge", &c], &["relay", "wss://relay.example.org"]], "", NOW);
        assert_eq!(check(&note), Err(words::AUTH_KIND));
        assert_eq!(check(&event(&keys, 22242, &[&["relay", "wss://relay.example.org"]], "", NOW)), Err(words::AUTH_NO_CHALLENGE));
        assert_eq!(check(&event(&keys, 22242, &[&["challenge", &c]], "", NOW)), Err(words::AUTH_NO_RELAY));
        // The first challenge tag decides, as in vguard.
        assert_eq!(check(&event(&keys, 22242, &[&["challenge"], &["challenge", &c], &["relay", "wss://relay.example.org"]], "", NOW)), Err(words::AUTH_NO_CHALLENGE));
        // Tampered: the id no longer checks.
        let good = auth_event(&keys, &c, "wss://relay.example.org", NOW);
        let tampered = vrelay_proto::Event::parse(&good.json().replace("\"content\":\"\"", "\"content\":\"x\"")).unwrap();
        assert_eq!(check(&tampered), Err(words::AUTH_BAD_SIG));
    }

    /// session.rs:651-685, 897-902: refusals are answered and sign nobody
    /// in; a second key is refused, the first stays; a challenge signs in once.
    #[test]
    fn a_bad_auth_signs_nobody_in_and_a_challenge_signs_in_once() {
        let s = settings();
        let (keys, other) = (Keys::generate(), Keys::generate());
        let lists = Lists::none();
        let (mut session, c) = client(&s);
        let bad = auth_event(&keys, "c2", "wss://relay.example.org", NOW);
        assert!(refused(&auth(&mut session, &s, &lists, &bad, NOW), words::AUTH_NOT_OURS));
        assert!(refused(&auth(&mut session, &s, &lists, &auth_event(&keys, &c, "wss://elsewhere.example", NOW), NOW), words::AUTH_OTHER_RELAY));
        assert_eq!(session.signed_in(), None);
        let good = auth_event(&keys, &c, "wss://relay.example.org", NOW);
        assert_eq!(auth(&mut session, &s, &lists, &good, NOW), words::accepted(good.id()));
        // The same AUTH again: its challenge has signed in once.
        assert!(refused(&auth(&mut session, &s, &lists, &good, NOW), words::AUTH_NOT_OURS));
        assert!(session.signed_in().is_some(), "the connection stays signed in");
        // A second key over a new challenge: refused, the first stays.
        let Frame::Auth(c2) = session.challenge(&s, [0xc2; 16]) else { panic!() };
        let second = auth_event(&other, &c2, "wss://relay.example.org", NOW);
        assert_eq!(auth(&mut session, &s, &lists, &second, NOW), Frame::ok(second.id(), false, words::AUTH_OTHER_KEY));
        assert_eq!(session.signed_in().unwrap().to_hex(), keys.public_key().to_hex());
        // The same key again over it: fine.
        let again = auth_event(&keys, &c2, "wss://relay.example.org", NOW);
        assert_eq!(auth(&mut session, &s, &lists, &again, NOW), words::accepted(again.id()));
    }

    /// session.rs:946-958: a denied key signs in nowhere.
    #[test]
    fn a_denied_key_signs_in_nowhere() {
        let s = settings();
        let bad = Keys::generate();
        let lists = Lists::fixed(&[&bad.public_key().to_hex()], &[], &[], &[]);
        let (mut session, c) = client(&s);
        let ev = auth_event(&bad, &c, "wss://relay.example.org", NOW);
        assert_eq!(auth(&mut session, &s, &lists, &ev, NOW), Frame::ok(ev.id(), false, "restricted: key denied"));
        assert_eq!(session.signed_in(), None);
        assert!(session.has_challenge(), "the challenge is not spent");
        let good = Keys::generate();
        let ev = auth_event(&good, &c, "wss://relay.example.org", NOW);
        assert_eq!(auth(&mut session, &s, &lists, &ev, NOW), words::accepted(ev.id()));
    }
}
