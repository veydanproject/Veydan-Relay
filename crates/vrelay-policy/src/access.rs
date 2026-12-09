// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Who may use the relay: the access mode of a server (vguard's access.rs,
//! spec/vguard.md "Access modes").
//!
//! - `open`: anybody with the app key; nothing here acts.
//! - `team`: a company's server. Only its members read and write; a member
//!   gets in by an invite code (the access API, [`crate::api`]).
//! - `channel`: a blogger's server. Anybody reads what is public and may
//!   join and comment within `ACCESS_GUEST_KINDS`, at
//!   `ACCESS_GUEST_EVENTS_PER_MIN`; everything else is written by the
//!   members (the authors) alone.
//!
//! There are no accounts: a member is a key of the members file, an admin a
//! key of `ACCESS_ADMINS`, and who a connection is comes from the key it
//! signed in with, never the `pubkey` of an event (a gift wrap and the
//! events of a keeper are signed by keys of their own).

use std::time::Instant;

use vrelay_config::AccessMode;
use vrelay_proto::{kind, Event};

use crate::lists::Lists;
use crate::read::Refusal;
use crate::session::{Session, Settings};
use crate::words;

/// The kinds a guest may write only as itself: the profile, the relay
/// lists (access.rs:118-120) and the post-quantum key, kept beside the
/// inbox relays (the refusal keeps the words of vguard).
const OWN_KINDS: [u16; 4] = [kind::PROFILE, kind::RELAY_LIST, kind::DM_RELAYS, kind::PQ_KEY];

/// A key as a person writes it (npub, or 64 hex in any case), as the files
/// carry it: 64 lowercase hex. None when it is no key on the curve
/// (access.rs:55-67).
pub fn key_hex(s: &str) -> Option<String> {
    use vrelay_config::types::{PubKey as KeyText, Type};
    let s = s.trim();
    let hex = if s.starts_with("npub1") {
        KeyText::parse(s).ok()?
    } else if s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        s.to_ascii_lowercase()
    } else {
        return None;
    };
    // On the curve: an x-only key BIP-340 can lift, as nostr's from_hex.
    let key = vrelay_proto::PubKey::from_hex(&hex)?;
    secp256k1::XOnlyPublicKey::from_byte_array(key.as_bytes()).ok()?;
    Some(hex)
}

/// Who a connection is, for the access mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Who {
    /// Not signed in.
    Anonymous,
    /// Signed in with a key that is neither a member nor an admin.
    Guest(String),
    /// Signed in as a member or an admin.
    Member(String),
}

impl Who {
    pub fn key(&self) -> Option<&str> {
        match self {
            Who::Anonymous => None,
            Who::Guest(k) | Who::Member(k) => Some(k),
        }
    }
}

/// Who `session` is.
pub fn who(session: &Session, lists: &Lists) -> Who {
    match session.signed_in() {
        None => Who::Anonymous,
        Some(k) => {
            let k = k.to_hex();
            if lists.admits(&k) {
                Who::Member(k)
            } else {
                Who::Guest(k)
            }
        }
    }
}

/// Why an EVENT is refused by the access mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    AuthRequired(&'static str),
    Restricted(&'static str),
    RateLimited,
}

impl Refused {
    /// The text of the OK (access.rs:98-107).
    pub fn message(&self) -> String {
        match self {
            Refused::AuthRequired(m) => format!("auth-required: {m}"),
            Refused::Restricted(m) => format!("restricted: {m}"),
            Refused::RateLimited => words::SLOW_DOWN.into(),
        }
    }
}

/// A question (REQ, COUNT, NEG-OPEN) before its filters are looked at: a
/// team answers its members only (access.rs:224-232).
pub fn check_question(settings: &Settings, who: &Who) -> Result<(), Refusal> {
    match (settings.mode, who) {
        (AccessMode::Team, Who::Anonymous) => Err(Refusal::AuthRequired(words::FOR_MEMBERS)),
        (AccessMode::Team, Who::Guest(_)) => Err(Refusal::Restricted(words::NOT_A_MEMBER_ASK)),
        _ => Ok(()),
    }
}

/// An EVENT of `who` (access.rs:234-261). A guest's takes one of its
/// bucket at `at`; a refused one costs nothing.
pub fn check_event(settings: &Settings, lists: &Lists, who: &Who, e: &Event, session: &mut Session, at: Instant) -> Result<(), Refused> {
    let me = match (settings.mode, who) {
        (AccessMode::Open, _) | (_, Who::Member(_)) => return Ok(()),
        (AccessMode::Team, Who::Anonymous) => return Err(Refused::AuthRequired(words::FOR_MEMBERS)),
        (AccessMode::Team, Who::Guest(_)) => return Err(Refused::Restricted(words::NOT_A_MEMBER)),
        (AccessMode::Channel, Who::Anonymous) => return Err(Refused::AuthRequired(words::SIGN_IN_TO_WRITE)),
        (AccessMode::Channel, Who::Guest(me)) => me,
    };
    let k = e.kind();
    if !settings.guest_kinds.contains(&k) {
        return Err(Refused::Restricted(words::AUTHORS_WRITE));
    }
    if k == kind::GIFT_WRAP || k == kind::TYPING_WRAP {
        // To the authors, every one of them: not from a guest to a guest.
        let mut p = e.values("p").peekable();
        if p.peek().is_none() || !p.all(|k| lists.admits(k)) {
            return Err(Refused::Restricted(words::WRAPS_TO_AUTHORS));
        }
    }
    if OWN_KINDS.contains(&k) && !e.pubkey().hex().as_str().eq_ignore_ascii_case(me) {
        return Err(Refused::Restricted(words::OWN_LISTS));
    }
    if !session.bucket().take(at) {
        return Err(Refused::RateLimited);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::tests::{event, settings, NOW};
    use crate::session::Role;
    use nostr::prelude::{Keys, ToBech32};

    fn keys(b: &str) -> Keys {
        Keys::parse(&b.repeat(32)).unwrap()
    }

    fn k(b: &str) -> String {
        keys(b).public_key().to_hex()
    }

    fn with(mode: AccessMode) -> Settings {
        let mut s = settings();
        s.mode = mode;
        s
    }

    /// An event of kind `kind` signed by `signer`, its `p` tags given.
    fn ev(kind: u16, signer: &Keys, p: &[&str]) -> Event {
        let tags: Vec<[&str; 2]> = p.iter().map(|k| ["p", *k]).collect();
        let tags: Vec<&[&str]> = tags.iter().map(|t| &t[..]).collect();
        event(signer, kind, &tags, "", NOW)
    }

    /// access.rs:323-334.
    #[test]
    fn keys_are_read_as_npub_or_hex() {
        let hex = k("01");
        let npub = keys("01").public_key().to_bech32().unwrap();
        assert_eq!(key_hex(&npub).as_deref(), Some(hex.as_str()));
        assert_eq!(key_hex(&hex.to_ascii_uppercase()).as_deref(), Some(hex.as_str()));
        assert_eq!(key_hex(&format!("  {hex} ")).as_deref(), Some(hex.as_str()));
        assert_eq!(key_hex("npub1nope"), None);
        assert_eq!(key_hex(&"zz".repeat(32)), None);
        assert_eq!(key_hex("abc"), None);
        // Hex of 64 that is no point of the curve.
        assert_eq!(key_hex(&"ff".repeat(32)), None, "past the prime");
        assert_eq!(key_hex(&format!("NPUB1{}", npub[5..].to_ascii_uppercase())), None, "vguard took npub1 alone");
    }

    /// access.rs:336-345.
    #[test]
    fn who_is_who() {
        let s = settings();
        let (m, a, g) = (keys("01"), keys("02"), keys("03"));
        let lists = Lists::fixed(&[], &[], &[&m.public_key().to_hex()], &[&a.public_key().to_hex()]);
        assert_eq!(who(&Session::new(Role::Client, &s), &lists), Who::Anonymous);
        for (key, member) in [(&m, true), (&a, true), (&g, false)] {
            let (mut session, c) = crate::auth::tests::client(&s);
            let e = crate::auth::tests::auth_event(key, &c, "wss://relay.example.org", NOW);
            crate::auth::auth(&mut session, &s, &lists, &e, NOW);
            let hex = key.public_key().to_hex();
            assert_eq!(who(&session, &lists), if member { Who::Member(hex) } else { Who::Guest(hex) });
        }
    }

    /// access.rs:347-357.
    #[test]
    fn open_lets_everything_through() {
        let s = settings();
        let lists = Lists::none();
        let mut session = Session::new(Role::Client, &s);
        let t = Instant::now();
        for who in [Who::Anonymous, Who::Guest(k("03"))] {
            assert_eq!(check_question(&s, &who), Ok(()));
            for _ in 0..100 {
                assert_eq!(check_event(&s, &lists, &who, &ev(1, &keys("03"), &[]), &mut session, t), Ok(()));
            }
        }
    }

    /// access.rs:359-375.
    #[test]
    fn a_team_admits_its_members_and_nobody_else() {
        let s = with(AccessMode::Team);
        let (m, a, g) = (k("01"), k("02"), k("03"));
        let lists = Lists::fixed(&[], &[], &[&m], &[&a]);
        let mut session = Session::new(Role::Client, &s);
        let t = Instant::now();
        assert_eq!(check_question(&s, &Who::Anonymous), Err(Refusal::AuthRequired(words::FOR_MEMBERS)));
        assert_eq!(check_question(&s, &Who::Guest(g.clone())), Err(Refusal::Restricted(words::NOT_A_MEMBER_ASK)));
        assert_eq!(check_question(&s, &Who::Member(m.clone())), Ok(()));
        let e = ev(1, &keys("03"), &[]);
        assert_eq!(check_event(&s, &lists, &Who::Anonymous, &e, &mut session, t), Err(Refused::AuthRequired(words::FOR_MEMBERS)));
        assert_eq!(check_event(&s, &lists, &Who::Guest(g.clone()), &e, &mut session, t).unwrap_err().message(), "restricted: not a member of this server");
        // A member writes anything, by any key (a wrap is signed by its own).
        for _ in 0..100 {
            assert_eq!(check_event(&s, &lists, &Who::Member(m.clone()), &ev(1059, &keys("03"), &[&g]), &mut session, t), Ok(()));
        }
    }

    /// access.rs:377-408.
    #[test]
    fn a_channel_reads_free_and_gates_writes() {
        let s = with(AccessMode::Channel);
        let (m, a, g, st) = (k("01"), k("02"), k("03"), k("04"));
        let lists = Lists::fixed(&[], &[], &[&m], &[&a]);
        let guest = Who::Guest(g.clone());
        let mut session = Session::new(Role::Client, &s);
        let t = Instant::now();
        let mut check = |who: &Who, e: Event| check_event(&s, &lists, who, &e, &mut session, t);
        assert_eq!(check_question(&s, &Who::Anonymous), Ok(()));
        assert_eq!(check_question(&s, &guest), Ok(()));
        assert_eq!(check(&Who::Anonymous, ev(0, &keys("03"), &[])), Err(Refused::AuthRequired(words::SIGN_IN_TO_WRITE)));
        // Outside the guest kinds.
        assert_eq!(check(&guest, ev(1, &keys("03"), &[])), Err(Refused::Restricted(words::AUTHORS_WRITE)));
        // Its own profile and lists only.
        assert_eq!(check(&guest, ev(0, &keys("03"), &[])), Ok(()));
        assert_eq!(check(&Who::Guest(g.to_ascii_uppercase()), ev(10002, &keys("03"), &[])), Ok(()));
        assert_eq!(check(&guest, ev(10050, &keys("04"), &[])), Err(Refused::Restricted(words::OWN_LISTS)));
        // The post-quantum key, as the inbox relays.
        assert_eq!(check(&guest, ev(10390, &keys("03"), &[])), Ok(()));
        assert_eq!(check(&guest, ev(10390, &keys("04"), &[])), Err(Refused::Restricted(words::OWN_LISTS)));
        // Wraps to the authors, every one of them.
        assert_eq!(check(&guest, ev(1059, &keys("04"), &[&a])), Ok(()));
        assert_eq!(check(&guest, ev(1059, &keys("04"), &[&m, &a])), Ok(()));
        assert_eq!(check(&guest, ev(1059, &keys("04"), &[&m, &st])), Err(Refused::Restricted(words::WRAPS_TO_AUTHORS)));
        assert_eq!(check(&guest, ev(1059, &keys("04"), &[])), Err(Refused::Restricted(words::WRAPS_TO_AUTHORS)));
        // 21059 is not a guest kind by default.
        assert_eq!(check(&guest, ev(21059, &keys("04"), &[&a])), Err(Refused::Restricted(words::AUTHORS_WRITE)));
        // Joining a community.
        assert_eq!(check(&guest, ev(1390, &keys("03"), &[])), Ok(()));
        // A member writes anything.
        assert_eq!(check(&Who::Member(m.clone()), ev(1, &keys("01"), &[])), Ok(()));
        // A read-only server.
        let mut ro = with(AccessMode::Channel);
        ro.guest_kinds.clear();
        assert_eq!(check_event(&ro, &lists, &guest, &ev(0, &keys("03"), &[]), &mut session, t), Err(Refused::Restricted(words::AUTHORS_WRITE)));
    }

    /// access.rs:410-423.
    #[test]
    fn a_guest_is_slowed_down_and_a_refusal_costs_nothing() {
        let s = with(AccessMode::Channel);
        let lists = Lists::none();
        let guest = Who::Guest(k("03"));
        let mut session = Session::new(Role::Client, &s);
        let t = Instant::now();
        for i in 0..30 {
            assert_eq!(check_event(&s, &lists, &guest, &ev(0, &keys("03"), &[]), &mut session, t), Ok(()), "event {i}");
        }
        assert_eq!(check_event(&s, &lists, &guest, &ev(0, &keys("03"), &[]), &mut session, t), Err(Refused::RateLimited));
        assert_eq!(Refused::RateLimited.message(), "rate-limited: slow down");
        assert_eq!(check_event(&s, &lists, &guest, &ev(1, &keys("03"), &[]), &mut session, t), Err(Refused::Restricted(words::AUTHORS_WRITE)));
    }
}
