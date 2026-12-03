// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What is written (vguard's session.rs and access.rs, then strfry's
//! checks of an event).
//!
//! In the order the old stack judged: vguard first (a denied key, a closed
//! group, the access mode), then strfry (the limits, the clock, the id, the
//! signature, the size). What needs the store (a duplicate, an older
//! replaceable, a deletion) is the writer's, answered by [`crate::words`]
//! after the store.

use std::time::Instant;

use vrelay_proto::{Defect, Event, EventLimits};

use crate::access::{self, Who};
use crate::lists::Lists;
use crate::session::{Session, Settings};
use crate::words::{self, Frame};

/// What an EVENT comes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteVerdict {
    /// Take it: to the queue, or (ephemeral, presence) to the live
    /// subjects; the OK follows the outcome ([`words::accepted`],
    /// [`words::duplicate`], [`words::older`], …).
    Take,
    /// Hold it as a question that waits for the AUTH is held
    /// ([`crate::Verdict::Hold`]), then judge it again.
    Hold { challenge: bool },
    /// Answer it with this `OK false`, and nothing more.
    Refuse(Frame),
}

/// strfry's words of a defect (events.cpp), after `invalid: `.
pub fn defect(d: &Defect) -> String {
    match d {
        // events.cpp:115
        Defect::TooLarge { bytes, .. } => format!("event too large: {bytes}"),
        // events.cpp:29
        Defect::TooManyTags { count, .. } => format!("too many tags: {count}"),
        // events.cpp:38
        Defect::TagValueTooLarge { bytes, .. } => format!("tag val too large: {bytes}"),
        // events.cpp:131
        Defect::TooOld { .. } => "created_at too early".into(),
        Defect::EphemeralTooOld { .. } => "ephemeral event expired".into(),
        // events.cpp:132
        Defect::TooNew { .. } => "created_at too late".into(),
        // events.cpp:134
        Defect::Expired { .. } => "event expired".into(),
    }
}

/// strfry's checks of an event that reads, in its order (events.cpp:
/// 107-167): the tags while it read them, the clock, the id, the
/// signature, and the size last.
pub fn check_event(e: &Event, limits: &EventLimits, now: u64) -> Result<(), String> {
    let all_sizes = EventLimits { max_bytes: usize::MAX, ..*limits };
    match e.check(&all_sizes, now) {
        // An ephemeral kind has no expiration of its own for strfry
        // (events.cpp:63-65, 134); `expired` is the last check of `check`.
        Err(Defect::Expired { .. }) if e.class() == vrelay_proto::Class::Ephemeral => {}
        Err(d) => return Err(defect(&d)),
        Ok(()) => {}
    }
    if !e.verify_id() {
        // events.cpp:108
        return Err("bad event id".into());
    }
    if !e.verify_sig() {
        // events.cpp:111
        return Err("bad signature".into());
    }
    if e.json().len() > limits.max_bytes {
        return Err(defect(&Defect::TooLarge { bytes: e.json().len(), max: limits.max_bytes }));
    }
    Ok(())
}

/// An EVENT of `session` at `now` (unix seconds) and `at` (a guest's rate).
pub fn write(session: &mut Session, settings: &Settings, lists: &Lists, e: &Event, now: u64, at: Instant) -> WriteVerdict {
    write_with(session, settings, lists, e, now, at, &mut |_| true)
}

/// [`write`], with `spend` asked before the id and the signature are
/// checked (after the wait for the AUTH, so a held event spends once):
/// false refuses it `rate-limited: slow down`, nothing checked.
pub fn write_with(session: &mut Session, settings: &Settings, lists: &Lists, e: &Event, now: u64, at: Instant, spend: &mut dyn FnMut(&Event) -> bool) -> WriteVerdict {
    if !session.is_peer() {
        // A denied key: no profile, follow list, media authorization or
        // event of a group signed by it is stored (session.rs:285-288). A
        // gift wrap is signed by a key made for it and cannot be told apart.
        if lists.denying() {
            if lists.denied.contains(e.pubkey().hex().as_str()) {
                return WriteVerdict::Refuse(Frame::ok(e.id(), false, words::BLOCKED_KEY));
            }
            // An event of a closed group, by anybody (session.rs:289-294).
            if lists.in_closed_group(e) {
                return WriteVerdict::Refuse(Frame::ok(e.id(), false, words::BLOCKED_GROUP));
            }
        }
        if !settings.is_open() {
            // Before the AUTH an EVENT waits for it as a question does
            // (session.rs:298-303).
            let who = access::who(session, lists);
            if let Some(challenge) = session.hold(settings).filter(|_| who == Who::Anonymous) {
                return WriteVerdict::Hold { challenge };
            }
            if let Err(r) = access::check_event(settings, lists, &who, e, session, at) {
                return WriteVerdict::Refuse(Frame::ok(e.id(), false, r.message()));
            }
        }
    }
    if !spend(e) {
        return WriteVerdict::Refuse(Frame::ok(e.id(), false, words::SLOW_DOWN));
    }
    match check_event(e, &settings.event, now) {
        // Past its term the store would keep it a second: a refusal the
        // sender can tell, not an OK it takes for a delivery.
        Ok(()) if settings.term.past(e.kind(), e.created_at(), now) => WriteVerdict::Refuse(Frame::ok(e.id(), false, words::PAST_TERM)),
        Ok(()) => WriteVerdict::Take,
        Err(why) => WriteVerdict::Refuse(Frame::ok(e.id(), false, format!("invalid: {why}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::tests::{auth_event, client, event, settings, NOW};
    use crate::session::Role;
    use nostr::prelude::Keys;
    use vrelay_config::AccessMode;

    fn t() -> Instant {
        Instant::now()
    }

    fn ok_false(v: &WriteVerdict, prefix: &str) -> bool {
        matches!(v, WriteVerdict::Refuse(Frame::Ok { taken: false, message, .. }) if message.starts_with(prefix))
    }

    fn sign_in(session: &mut Session, s: &Settings, lists: &Lists, keys: &Keys) {
        let crate::words::Frame::Auth(c) = session.challenge(s, [0x77; 16]) else { panic!() };
        let f = crate::auth::auth(session, s, lists, &auth_event(keys, &c, "wss://relay.example.org", NOW), NOW);
        assert!(matches!(f, Frame::Ok { taken: true, .. }), "{f:?}");
    }

    fn wrap(to: &[&str]) -> Event {
        let tags: Vec<[&str; 2]> = to.iter().map(|k| ["p", *k]).collect();
        let tags: Vec<&[&str]> = tags.iter().map(|t| &t[..]).collect();
        event(&Keys::generate(), 1059, &tags, "", NOW)
    }

    /// strfry's checks, its words, its order.
    #[test]
    fn the_words_of_strfry() {
        let s = settings();
        let keys = Keys::generate();
        let good = event(&keys, 1, &[], "hi", NOW);
        assert_eq!(check_event(&good, &s.event, NOW), Ok(()));
        assert_eq!(check_event(&event(&keys, 1, &[], "", NOW + 1000), &s.event, NOW).unwrap_err(), "created_at too late");
        assert_eq!(check_event(&event(&keys, 1, &[], "", NOW - 94_610_000), &s.event, NOW).unwrap_err(), "created_at too early");
        assert_eq!(check_event(&event(&keys, 20009, &[&["h", "g"]], "", NOW - 120), &s.event, NOW).unwrap_err(), "ephemeral event expired");
        assert_eq!(check_event(&event(&keys, 1, &[&["expiration", "1000"]], "", NOW), &s.event, NOW).unwrap_err(), "event expired");
        assert_eq!(check_event(&event(&keys, 20009, &[&["h", "g"], &["expiration", "1000"]], "", NOW), &s.event, NOW), Ok(()), "an ephemeral kind has no expiration for strfry");
        let long = "a".repeat(1025);
        assert_eq!(check_event(&event(&keys, 1, &[&["t", &long]], "", NOW), &s.event, NOW).unwrap_err(), "tag val too large: 1025");
        let many: Vec<[&str; 2]> = (0..2001).map(|_| ["t", "x"]).collect();
        let many: Vec<&[&str]> = many.iter().map(|t| &t[..]).collect();
        assert_eq!(check_event(&event(&keys, 1, &many, "", NOW), &s.event, NOW).unwrap_err(), "too many tags: 2001");
        let big = event(&keys, 1, &[], &"x".repeat(131_072), NOW);
        assert_eq!(check_event(&big, &s.event, NOW).unwrap_err(), format!("event too large: {}", big.json().len()));
        // The size is checked after the id and the signature, as strfry did.
        let forged = Event::parse(&big.json().replacen("xxxx", "yyyy", 1)).unwrap();
        assert_eq!(check_event(&forged, &s.event, NOW).unwrap_err(), "bad event id");
        let sig = good.sig().to_hex();
        let flipped = format!("{}{}", if sig.starts_with('0') { "1" } else { "0" }, &sig[1..]);
        let bad_sig = Event::parse(&good.json().replace(&sig, &flipped)).unwrap();
        assert_eq!(check_event(&bad_sig, &s.event, NOW).unwrap_err(), "bad signature");
        // As an OK.
        let (mut session, _) = client(&s);
        assert_eq!(write(&mut session, &s, &Lists::none(), &bad_sig, NOW, t()), WriteVerdict::Refuse(Frame::ok(bad_sig.id(), false, "invalid: bad signature")));
        assert_eq!(write(&mut session, &s, &Lists::none(), &good, NOW, t()), WriteVerdict::Take);
    }

    /// An event of a kind kept for a term that ended before it came is
    /// refused with a word the apps take for final; the allowance of a kind
    /// dated back counts; a kind outside the term is taken at any age.
    #[test]
    fn an_event_past_its_term_is_refused() {
        const DAY: u64 = 86_400;
        let s = settings();
        let s = Settings { term: vrelay_config::Term { keep: std::time::Duration::from_secs(7 * DAY), ..s.term.clone() }, ..s };
        let keys = Keys::generate();
        let (mut session, _) = client(&s);
        let mut put = |kind: u16, tags: &[&[&str]], at: u64| write(&mut session, &s, &Lists::none(), &event(&keys, kind, tags, "", at), NOW, t());
        let past = |v: &WriteVerdict| ok_false(v, "invalid: older than this relay keeps");
        assert!(past(&put(9, &[&["h", "g"]], NOW - 7 * DAY)));
        assert_eq!(put(9, &[&["h", "g"]], NOW - 7 * DAY + 60), WriteVerdict::Take);
        assert_eq!(put(1059, &[&["p", &"0".repeat(64)]], NOW - 8 * DAY), WriteVerdict::Take, "dated back: two days more");
        assert!(past(&put(1059, &[&["p", &"0".repeat(64)]], NOW - 9 * DAY)));
        for kind in [0, 1009, 1390, 30078] {
            assert_eq!(put(kind, &[&["h", "g"], &["d", "x"]], NOW - 400 * DAY), WriteVerdict::Take, "kind {kind}: kept for ever");
        }
        let forever = Settings { term: vrelay_config::Term { keep: std::time::Duration::ZERO, ..s.term.clone() }, ..s.clone() };
        let (mut session, _) = client(&forever);
        assert_eq!(write(&mut session, &forever, &Lists::none(), &event(&keys, 9, &[&["h", "g"]], "", NOW - 400 * DAY), NOW, t()), WriteVerdict::Take);
    }

    /// session.rs:946-990, proxy.rs:647-686.
    #[test]
    fn a_denied_key_writes_nothing() {
        let s = settings();
        let (bad, good) = (Keys::generate(), Keys::generate());
        let lists = Lists::fixed(&[&bad.public_key().to_hex()], &[], &[], &[]);
        let (mut session, _) = client(&s);
        for kind in [0, 3, 9, 24242] {
            let e = event(&bad, kind, &[], "", NOW);
            assert_eq!(write(&mut session, &s, &lists, &e, NOW, t()), WriteVerdict::Refuse(Frame::ok(e.id(), false, "blocked: key denied")), "kind {kind}");
        }
        assert_eq!(write(&mut session, &s, &lists, &event(&good, 1, &[], "", NOW), NOW, t()), WriteVerdict::Take);
        // A peer writes what it writes.
        let mut peer = Session::new(Role::Peer, &s);
        assert_eq!(write(&mut peer, &s, &lists, &event(&bad, 0, &[], "", NOW), NOW, t()), WriteVerdict::Take);
    }

    /// session.rs:1010-1014, proxy.rs:722-727.
    #[test]
    fn a_closed_group_takes_no_event() {
        let s = settings();
        let lists = Lists::fixed(&[], &["bad"], &[], &[]);
        let (mut session, _) = client(&s);
        let member = Keys::generate();
        let theirs = event(&member, 9, &[&["h", "bad"]], "sealed", NOW);
        assert_eq!(write(&mut session, &s, &lists, &theirs, NOW, t()), WriteVerdict::Refuse(Frame::ok(theirs.id(), false, "blocked: group denied")));
        let both = event(&member, 9, &[&["h", "good"], &["h", "bad"]], "", NOW);
        assert!(ok_false(&write(&mut session, &s, &lists, &both, NOW, t()), "blocked: group denied"), "any h");
        assert_eq!(write(&mut session, &s, &lists, &event(&member, 9, &[&["h", "good"]], "", NOW), NOW, t()), WriteVerdict::Take);
        assert!(lists.hands_out(&event(&member, 9, &[&["h", "good"]], "", NOW)) && !lists.hands_out(&theirs));
    }

    /// session.rs:1042-1085, proxy.rs:781-823.
    #[test]
    fn a_team_waits_for_the_auth_then_admits_its_members_only() {
        let mut s = settings();
        s.mode = AccessMode::Team;
        let (member, guest) = (Keys::generate(), Keys::generate());
        let lists = Lists::fixed(&[], &[], &[&member.public_key().to_hex()], &[]);
        let (mut session, _) = client(&s);
        let e = event(&member, 1, &[], "", NOW);
        assert_eq!(write(&mut session, &s, &lists, &e, NOW, t()), WriteVerdict::Hold { challenge: false });
        session.wait_over();
        assert_eq!(write(&mut session, &s, &lists, &e, NOW, t()), WriteVerdict::Refuse(Frame::ok(e.id(), false, "auth-required: this server is for its members")));
        sign_in(&mut session, &s, &lists, &guest);
        assert!(ok_false(&write(&mut session, &s, &lists, &event(&guest, 0, &[], "", NOW), NOW, t()), "restricted: not a member of this server"));
        let (mut session, _) = client(&s);
        sign_in(&mut session, &s, &lists, &member);
        assert_eq!(write(&mut session, &s, &lists, &e, NOW, t()), WriteVerdict::Take);
        let theirs = Keys::generate().public_key().to_hex();
        assert_eq!(write(&mut session, &s, &lists, &wrap(&[&theirs]), NOW, t()), WriteVerdict::Take, "a wrap is signed by a key of its own");
    }

    /// session.rs:1087-1113, proxy.rs:825-926.
    #[test]
    fn a_channel_gates_writes() {
        let mut s = settings();
        s.mode = AccessMode::Channel;
        let (author, guest, stranger) = (Keys::generate(), Keys::generate(), Keys::generate());
        let (a, g) = (author.public_key().to_hex(), guest.public_key().to_hex());
        let lists = Lists::fixed(&[], &[], &[], &[&a]);
        let (mut session, _) = client(&s);
        let profile = event(&guest, 0, &[], "", NOW);
        assert_eq!(write(&mut session, &s, &lists, &profile, NOW, t()), WriteVerdict::Hold { challenge: false });
        session.wait_over();
        assert!(ok_false(&write(&mut session, &s, &lists, &profile, NOW, t()), "auth-required: sign in to write on this server"));
        sign_in(&mut session, &s, &lists, &guest);
        assert!(ok_false(&write(&mut session, &s, &lists, &event(&guest, 1, &[], "", NOW), NOW, t()), "restricted: on this server only its authors write"));
        assert_eq!(write(&mut session, &s, &lists, &profile, NOW, t()), WriteVerdict::Take);
        assert!(ok_false(&write(&mut session, &s, &lists, &event(&stranger, 0, &[], "", NOW), NOW, t()), "restricted: a guest writes its own"));
        assert_eq!(write(&mut session, &s, &lists, &wrap(&[&a]), NOW, t()), WriteVerdict::Take);
        assert!(ok_false(&write(&mut session, &s, &lists, &wrap(&[&g]), NOW, t()), "restricted: a guest writes to the authors"));
        // The rate: 30 a minute per connection, a refusal costs nothing.
        let at = t();
        let mut taken = 2;
        while write(&mut session, &s, &lists, &profile, NOW, at) == WriteVerdict::Take {
            taken += 1;
        }
        assert_eq!(taken, 30);
        assert!(ok_false(&write(&mut session, &s, &lists, &profile, NOW, at), "rate-limited: slow down"));
        // The author writes anything.
        let (mut session, _) = client(&s);
        sign_in(&mut session, &s, &lists, &author);
        assert_eq!(write(&mut session, &s, &lists, &event(&author, 1, &[], "", NOW), NOW, t()), WriteVerdict::Take);
    }
}
