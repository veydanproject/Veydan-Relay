// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Who reads what (vguard's policy.rs and session.rs).
//!
//! The relay holds gift wraps (kinds 1059, 21059) addressed by `#p` and
//! the events of groups (9, 20009) named by `#h`. Their contents are
//! sealed, but who gets wraps, when, and which groups talk is metadata,
//! and the app key that lets a client in is public. So a filter that can
//! give a wrap must name by `#p` the key the connection signed in with, and
//! nothing else; a filter that can give a group's event must name groups by
//! `#h`. A filter without `kinds` can give both, so it must do both. A
//! filter of full event ids names its events itself and passes: an id is a
//! hash nobody guesses, and the push of a message carries one. Every other
//! kind is public.
//!
//! A question passes only whole; of several refusals the one that tells
//! the client most answers. Denied authors and closed groups are then
//! taken out, and a question left with nothing is answered here.

use vrelay_proto::{kind, Filter, PubKey, SubId};

use crate::access::{self, Who};
use crate::lists::Lists;
use crate::session::{Session, Settings};
use crate::words::{self, Frame};
use crate::{Asked, Question, Reply, Run, Verdict};

/// Why a filter is not run. The words are NIP-01's prefixes: nostr-sdk
/// signs in and asks again on `auth-required`, and gives up on
/// `restricted`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// The connection has not signed in yet.
    AuthRequired(&'static str),
    /// Signed in, but not for that key; or not narrow enough.
    Restricted(&'static str),
    /// Not a question that can be answered.
    Invalid(String),
}

impl Refusal {
    /// The text of the CLOSED or the NEG-ERR (policy.rs:43-49).
    pub fn message(&self) -> String {
        match self {
            Refusal::AuthRequired(m) => format!("auth-required: {m}"),
            Refusal::Restricted(m) => format!("restricted: {m}"),
            Refusal::Invalid(m) => format!("invalid: {m}"),
        }
    }

    /// The name of its counter.
    pub fn word(&self) -> &'static str {
        match self {
            Refusal::AuthRequired(_) => "auth_required",
            Refusal::Restricted(_) => "restricted",
            Refusal::Invalid(_) => "invalid",
        }
    }

    /// An invalid filter stays invalid, a foreign key stays foreign after
    /// signing in (policy.rs:60-68).
    fn rank(&self) -> u8 {
        match self {
            Refusal::Invalid(_) => 2,
            Refusal::Restricted(_) => 1,
            Refusal::AuthRequired(_) => 0,
        }
    }
}

/// One filter, for a connection signed in as `authed` or not at all
/// (policy.rs:96-160). What vguard refused as `invalid` because it could
/// not read it is refused by vrelay-proto before this.
pub fn check_filter(f: &Filter, authed: Option<&PubKey>) -> Result<(), Refusal> {
    if f.by_ids() {
        return Ok(());
    }
    // At a tie of rank the later refusal answers: vguard took the last of
    // its strongest (`max_by_key`, policy.rs:155), so a filter of no kinds
    // is refused for its groups.
    let mut worst: Option<Refusal> = None;
    let mut refuse = |r: Refusal| {
        if worst.as_ref().is_none_or(|w| r.rank() >= w.rank()) {
            worst = Some(r);
        }
    };
    // First: the words of the wraps and the groups below, of the same rank,
    // answer a filter they refuse too (the recorded `{"kinds":[1059]}`).
    if !keyed(f) {
        refuse(Refusal::Restricted(words::KINDS_ALONE));
    }
    if f.can_give_kind(kind::GIFT_WRAP) || f.can_give_kind(kind::TYPING_WRAP) {
        match f.tag(b'p').filter(|p| !p.is_empty()) {
            None => refuse(Refusal::Restricted(words::WRAPS_BY_P)),
            Some(p) => match authed {
                None => refuse(Refusal::AuthRequired(words::WRAPS_SIGN_IN)),
                Some(me) => {
                    let me = me.hex();
                    if !p.iter().all(|k| **k == *me.as_str()) {
                        refuse(Refusal::Restricted(words::WRAPS_OWN_KEY));
                    }
                }
            },
        }
    }
    if f.can_give_kind(kind::GROUP_EVENT) || f.can_give_kind(kind::GROUP_TYPING) {
        let h = f.tag(b'h').unwrap_or_default();
        if h.is_empty() || h.iter().any(|g| g.is_empty()) {
            refuse(Refusal::Restricted(words::GROUPS_BY_H));
        }
    }
    worst.map_or(Ok(()), Err)
}

/// Whether a filter names a key of the store and of the live bus: ids,
/// authors, or a tag a question may name (`vrelay_config::served`). One
/// that does not (kinds alone, a tag of another name alone) is a peer's:
/// served live from every event of the network.
pub fn keyed(f: &Filter) -> bool {
    f.by_ids() || f.authors().is_some_and(|a| !a.is_empty()) || f.tags().iter().any(|t| vrelay_config::served::tag(t.name()) && !t.values().is_empty())
}

/// The filters of a client's question without those that ask nothing
/// stored (`limit 0`), name no key and break no other rule (`vrelay probe`:
/// `{"kinds":[0],"limit":0}` until its EOSE): answered with nothing, never
/// listened on everything. `None`: none was taken out.
pub fn without_idle_keyless(filters: &[Filter], authed: Option<&PubKey>) -> Option<Vec<Filter>> {
    let idle = |f: &Filter| !keyed(f) && f.limit() == Some(0) && check_filter(f, authed) == Err(Refusal::Restricted(words::KINDS_ALONE));
    if !filters.iter().any(idle) {
        return None;
    }
    Some(filters.iter().filter(|f| !idle(f)).cloned().collect())
}

/// A filter that can give a kind of presence (`PRESENCE_KINDS`) by `#d`
/// with no authors (a second security review: `{"kinds":[30315],"#d":
/// ["veydan"]}` was keyed by its `d`, a name every user's beat shares, and
/// heard every presence beat of the network, live and from memory). The
/// app asks presence by its contacts (`kinds [30315], authors […], #d
/// ["veydan"]`); a `d` that is a secret (a link code,
/// `kinds [30078], #d [code]`) is no kind of presence and passes.
pub fn presence_by_d(filters: &[Filter], presence: &[u16]) -> Option<Refusal> {
    filters
        .iter()
        .any(|f| !f.by_ids() && f.authors().is_none() && f.tag(b'd').is_some() && presence.iter().any(|k| f.can_give_kind(*k)))
        .then_some(Refusal::Restricted(words::PRESENCE_BY_AUTHORS))
}

/// The filters of one REQ or COUNT: all of them pass, or the question does
/// not (policy.rs:164-185).
pub fn check_filters(filters: &[Filter], authed: Option<&PubKey>, max: usize) -> Result<(), Refusal> {
    if filters.is_empty() {
        return Err(Refusal::Invalid(words::NEEDS_A_FILTER.into()));
    }
    if filters.len() > max {
        return Err(Refusal::Invalid(words::too_many_filters(max)));
    }
    let mut worst: Option<Refusal> = None;
    for f in filters {
        if let Err(r) = check_filter(f, authed) {
            if worst.as_ref().is_none_or(|w| r.rank() > w.rank()) {
                worst = Some(r);
            }
        }
    }
    worst.map_or(Ok(()), Err)
}

/// Whether a question asks for the events of denied keys and nothing else:
/// every filter names `authors`, every one of them denied (policy.rs:192-200).
pub fn only_denied_authors(filters: &[Filter], lists: &Lists) -> bool {
    !lists.denied.is_empty()
        && !filters.is_empty()
        && filters.iter().all(|f| match f.authors() {
            Some(a) => !a.is_empty() && a.iter().all(|k| lists.denied.contains(k.hex().as_str())),
            None => false,
        })
}

/// The filters with the closed groups taken out (policy.rs:202-241): every
/// closed id out of each `#h`, and a filter whose every `#h` was closed
/// dropped, since it can give the events of closed groups alone. `None`
/// when no filter names a closed group: the question is run as it came.
/// `Some` of an empty list: nothing is left to ask.
///
/// The ids are taken out rather than the question refused: the app asks
/// for all its groups in one filter, and one closed group must not cut it
/// off from the others.
pub fn without_closed_groups(filters: &[Filter], lists: &Lists) -> Option<Vec<Filter>> {
    if lists.groups.is_empty() {
        return None;
    }
    let names = |f: &Filter| f.tag(b'h').is_some_and(|h| h.iter().any(|g| lists.groups.contains(g)));
    if !filters.iter().any(names) {
        return None;
    }
    let mut out = Vec::with_capacity(filters.len());
    for f in filters {
        if !names(f) {
            out.push(f.clone());
            continue;
        }
        let mut f = f.clone();
        f.retain_tag_values(b'h', |g| !lists.groups.contains(g));
        if f.tag(b'h').is_some_and(|h| !h.is_empty()) {
            out.push(f);
        }
    }
    Some(out)
}

/// The access mode first (a team answers its members only), then the
/// rules of the filters (session.rs:337-344).
fn check_question(settings: &Settings, who: &Who, check: impl FnOnce() -> Result<(), Refusal>) -> Result<(), Refusal> {
    access::check_question(settings, who)?;
    check()
}

/// strfry's own reading of a subscription id it was given (Subscription.h:
/// 13-19), the length aside: a byte below 0x20, a `\`, a `"`, or 0x7f and
/// above (so any letter that is not ASCII).
pub fn sub_fault(sub: &str) -> Option<&'static str> {
    sub.bytes().any(|c| c < 0x20 || c == b'\\' || c == b'"' || c >= 0x7f).then_some("invalid character in subscription id")
}

/// strfry's from_hex of a negentropy message (hoytech/hex.h, the default
/// that takes an odd length and a `0x` before): the first byte that is no
/// hex digit, as a number.
pub fn hex_fault(message: &str) -> Option<String> {
    let m = message.strip_prefix("0x").unwrap_or(message);
    m.bytes().find(|c| !c.is_ascii_hexdigit()).map(|c| format!("unexpected character in from_hex: {c}"))
}

/// What strfry said of a NEG-OPEN vguard passed on: a NOTICE of its
/// negentropy (RelayIngester.cpp:76, 287-296).
fn sync_fault(sub: &SubId, message: &str) -> Option<Frame> {
    let why = sub_fault(sub).map(str::to_string).or_else(|| hex_fault(message))?;
    Some(words::strfry_notice(&format!("negentropy error: {why}")))
}

/// A REQ, a COUNT or a NEG-OPEN of `session` (session.rs:381-511).
pub fn read(session: &mut Session, settings: &Settings, lists: &Lists, q: Question) -> Verdict {
    if session.is_peer() {
        return read_as_peer(session, settings, q);
    }
    let who = access::who(session, lists);
    let authed = session.signed_in().copied();
    match q {
        Question::Req { sub, filters } => question(session, settings, lists, &who, authed.as_ref(), sub, filters, true),
        Question::Count { sub, filters } => question(session, settings, lists, &who, authed.as_ref(), sub, filters, false),
        Question::NegOpen { sub, filter, message } => sync(session, settings, lists, &who, authed.as_ref(), sub, filter, message),
    }
}

#[allow(clippy::too_many_arguments)]
fn question(session: &mut Session, settings: &Settings, lists: &Lists, who: &Who, authed: Option<&PubKey>, sub: SubId, filters: Vec<Filter>, req: bool) -> Verdict {
    if !req {
        // No client uses COUNT; a peer's is answered.
        return Verdict::Refuse(Reply::send(vec![Frame::closed(&sub, Refusal::Restricted(words::COUNT_FOR_PEERS).message())]));
    }
    // A filter of no key that asks nothing stored is answered with nothing
    // (the probe's); the rest of the question as it came.
    let (filters, idle) = match without_idle_keyless(&filters, authed) {
        Some(left) => (left, true),
        None => (filters, false),
    };
    let checked = check_question(settings, who, || {
        let base = if idle && filters.is_empty() { Ok(()) } else { check_filters(&filters, authed, settings.max_filters) };
        match presence_by_d(&filters, &settings.presence_kinds) {
            Some(r) if base.as_ref().err().is_none_or(|w| r.rank() >= w.rank()) => Err(r),
            _ => base,
        }
    });
    if let Err(r) = checked {
        if let Some(challenge) = session.hold(settings).filter(|_| matches!(r, Refusal::AuthRequired(_))) {
            let question = if req { Question::Req { sub, filters } } else { Question::Count { sub, filters } };
            return Verdict::Hold { question, challenge };
        }
        // A REQ that would replace an open subscription ends it: strfry
        // would have replaced it (session.rs:441-445).
        let frames = vec![Frame::closed(&sub, r.message())];
        if req && session.close(&sub) {
            return Verdict::Refuse(Reply::ending(frames, &sub));
        }
        return Verdict::Refuse(Reply::send(frames));
    }
    // The closed groups out of the question; what is left is run.
    let open = without_closed_groups(&filters, lists);
    let left = open.as_deref().unwrap_or(&filters);
    if left.is_empty() || only_denied_authors(left, lists) {
        // Nothing to ask: the answer is empty, and an open subscription of
        // the id ends (session.rs:399-413).
        if !req {
            return Verdict::Answer(Reply::send(vec![Frame::Count { sub, count: 0 }]));
        }
        let frames = vec![Frame::Eose(sub.clone())];
        if session.close(&sub) {
            return Verdict::Answer(Reply::ending(frames, &sub));
        }
        return Verdict::Answer(Reply::send(frames));
    }
    let replaces = req && session.has_sub(&sub);
    if req && !replaces && session.subs() >= settings.max_subs {
        return Verdict::Refuse(Reply::send(vec![Frame::closed(&sub, words::TOO_MANY_SUBS)]));
    }
    // What vguard passed on, strfry read: its own words of the id.
    if let Some(why) = sub_fault(&sub) {
        return Verdict::Refuse(Reply::send(vec![words::strfry_bad_req(&sub, why)]));
    }
    if req && !replaces {
        session.open_sub(&sub);
    }
    let rewritten = open.is_some();
    let filters = open.unwrap_or(filters);
    Verdict::Pass(Run { sub, asked: if req { Asked::Req } else { Asked::Count }, filters, rewritten, replaces })
}

#[allow(clippy::too_many_arguments)]
fn sync(session: &mut Session, settings: &Settings, lists: &Lists, who: &Who, authed: Option<&PubKey>, sub: SubId, filter: Filter, message: String) -> Verdict {
    let mut checked = check_question(settings, who, || check_filter(&filter, authed));
    // A sync of the closed groups alone is refused; of others besides, it
    // goes on without them (session.rs:467-477).
    let open = if checked.is_ok() { without_closed_groups(std::slice::from_ref(&filter), lists) } else { None };
    if open.as_ref().is_some_and(Vec::is_empty) {
        checked = Err(Refusal::Restricted(words::GROUP_DENIED));
    }
    if let Err(r) = checked {
        if let Some(challenge) = session.hold(settings).filter(|_| matches!(r, Refusal::AuthRequired(_))) {
            return Verdict::Hold { question: Question::NegOpen { sub, filter, message }, challenge };
        }
        let frames = vec![Frame::neg_err(&sub, r.message())];
        if session.close_sync(&sub) {
            return Verdict::Refuse(Reply::ending(frames, &sub));
        }
        return Verdict::Refuse(Reply::send(frames));
    }
    let replaces = session.has_sync(&sub);
    if !replaces && session.syncs() >= settings.max_subs.min(settings.max_syncs) {
        return Verdict::Refuse(Reply::send(vec![Frame::neg_err(&sub, words::TOO_MANY_SYNCS)]));
    }
    if let Some(notice) = sync_fault(&sub, &message) {
        return Verdict::Refuse(Reply::send(vec![notice]));
    }
    if !replaces {
        session.open_sync(&sub);
    }
    let rewritten = open.is_some();
    let filters = open.unwrap_or_else(|| vec![filter]);
    Verdict::Pass(Run { sub, asked: Asked::Sync { message }, filters, rewritten, replaces })
}

/// A peer reads everything (spec/vguard.md, "Peers"); what strfry said to
/// it is kept: a REQ without a filter or with too many
/// (RelayIngester.cpp:202-204), too many open (RelayReqWorker.cpp:47,
/// RelayNegentropy.cpp:221).
fn read_as_peer(session: &mut Session, settings: &Settings, q: Question) -> Verdict {
    match q {
        Question::Req { sub, filters } | Question::Count { sub, filters } if filters.is_empty() => {
            Verdict::Refuse(Reply::send(vec![words::strfry_bad_req(&sub, words::ARR_TOO_SMALL)]))
        }
        Question::Req { sub, filters } | Question::Count { sub, filters } if filters.len() > settings.max_filters => {
            Verdict::Refuse(Reply::send(vec![words::strfry_bad_req(&sub, words::ARR_TOO_BIG)]))
        }
        Question::Req { sub, .. } | Question::Count { sub, .. } if sub_fault(&sub).is_some() => {
            let why = sub_fault(&sub).unwrap_or_default();
            Verdict::Refuse(Reply::send(vec![words::strfry_bad_req(&sub, why)]))
        }
        Question::Req { sub, filters } => {
            let replaces = session.has_sub(&sub);
            if !replaces {
                if session.subs() >= settings.max_subs {
                    return Verdict::Refuse(Reply::send(vec![words::strfry_notice(words::TOO_MANY_REQS)]));
                }
                session.open_sub(&sub);
            }
            Verdict::Pass(Run { sub, asked: Asked::Req, filters, rewritten: false, replaces })
        }
        Question::Count { sub, filters } => Verdict::Pass(Run { sub, asked: Asked::Count, filters, rewritten: false, replaces: false }),
        Question::NegOpen { sub, filter, message } => {
            if let Some(notice) = sync_fault(&sub, &message) {
                return Verdict::Refuse(Reply::send(vec![notice]));
            }
            let replaces = session.has_sync(&sub);
            if !replaces {
                if session.syncs() >= settings.max_subs {
                    return Verdict::Refuse(Reply::send(vec![words::strfry_notice(words::TOO_MANY_NEGS)]));
                }
                session.open_sync(&sub);
            }
            Verdict::Pass(Run { sub, asked: Asked::Sync { message }, filters: vec![filter], rewritten: false, replaces })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::tests::{auth_event, client, settings, NOW};
    use crate::session::Role;
    use nostr::prelude::Keys;
    use serde_json::{json, Value};
    use vrelay_config::AccessMode;
    use vrelay_proto::FilterLimits;

    const ME: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const LIMITS: FilterLimits = FilterLimits { max_tag_names: 3 };

    fn f(v: Value) -> Filter {
        Filter::from_value(&v, &LIMITS).unwrap()
    }

    /// F6 of a second security review: presence by `#d` alone heard every
    /// beat of the network; by its authors (the app's) it passes, and a
    /// `d` of another kind (a link code) too.
    #[test]
    fn presence_by_its_shared_d_needs_its_authors() {
        let kinds = [30315];
        let refused = |v: Value| presence_by_d(&[f(v)], &kinds) == Some(Refusal::Restricted(words::PRESENCE_BY_AUTHORS));
        assert!(refused(json!({"kinds": [30315], "#d": ["veydan"]})));
        assert!(refused(json!({"#d": ["veydan"]})), "no kinds: presence among them");
        assert!(refused(json!({"kinds": [1, 30315], "#d": ["veydan-focus"]})));
        assert!(!refused(json!({"kinds": [30315], "authors": [OTHER], "#d": ["veydan"]})), "the app's question");
        assert!(!refused(json!({"kinds": [30078], "#d": ["a-link-code"]})), "a secret of another kind");
        assert!(!refused(json!({"kinds": [30315], "#p": [OTHER]})), "by a key of its own");
    }

    fn sub(s: &str) -> SubId {
        SubId::new(s, 64).unwrap()
    }

    fn word(r: Result<(), Refusal>) -> &'static str {
        match r {
            Ok(()) => "ok",
            Err(r) => r.word(),
        }
    }

    /// policy.rs:331-443, the table of the plan: each filter, signed in or
    /// not, and what comes of it. The rows vguard refused as `invalid`
    /// because it could not read them are refused by vrelay-proto now
    /// (the last block).
    #[test]
    fn the_table() {
        let me = PubKey::from_hex(ME).unwrap();
        let rows: &[(Value, Option<&PubKey>, &str)] = &[
            // Gift wraps.
            (json!({"kinds": [1059]}), Some(&me), "restricted"),
            (json!({"kinds": [1059]}), None, "restricted"),
            (json!({"kinds": [1059], "#p": [OTHER]}), Some(&me), "restricted"),
            (json!({"kinds": [1059], "#p": [ME, OTHER]}), Some(&me), "restricted"),
            (json!({"kinds": [1059], "#p": [ME]}), Some(&me), "ok"),
            (json!({"kinds": [1059], "#p": [ME, ME], "since": 1, "limit": 10}), Some(&me), "ok"),
            (json!({"kinds": [1059], "#p": [ME]}), None, "auth_required"),
            (json!({"kinds": [1059], "#p": []}), Some(&me), "restricted"),
            // The ephemeral «typing» wrap names its receiver as a gift wrap does.
            (json!({"kinds": [21059], "#p": [ME]}), None, "auth_required"),
            (json!({"kinds": [21059], "#p": [OTHER]}), Some(&me), "restricted"),
            (json!({"kinds": [1059, 21059], "#p": [ME]}), Some(&me), "ok"),
            (json!({"kinds": [21059]}), Some(&me), "restricted"),
            // The ephemeral twin of a group event goes by `#h` like kind 9.
            (json!({"kinds": [20009]}), Some(&me), "restricted"),
            (json!({"kinds": [9, 20009], "#h": ["g1"]}), None, "ok"),
            (json!({"kinds": [1059], "authors": [OTHER]}), Some(&me), "restricted"),
            (json!({"kinds": [0, 1059], "#p": [ME]}), Some(&me), "ok"),
            // Groups.
            (json!({"kinds": [9]}), Some(&me), "restricted"),
            (json!({"kinds": [9], "#h": []}), Some(&me), "restricted"),
            (json!({"kinds": [9], "#h": [""]}), Some(&me), "restricted"),
            (json!({"kinds": [9], "#h": ["g1", ""]}), Some(&me), "restricted"),
            (json!({"kinds": [9], "#h": ["g1", "g2"]}), None, "ok"),
            (json!({"kinds": [9], "#h": ["g1"], "since": 5}), Some(&me), "ok"),
            (json!({"kinds": [9, 1059], "#h": ["g1"]}), Some(&me), "restricted"),
            (json!({"kinds": [9, 1059], "#h": ["g1"], "#p": [ME]}), Some(&me), "ok"),
            // No kinds: both rules.
            (json!({}), Some(&me), "restricted"),
            (json!({}), None, "restricted"),
            (json!({"limit": 100}), Some(&me), "restricted"),
            (json!({"kinds": []}), Some(&me), "restricted"),
            (json!({"#p": [ME]}), Some(&me), "restricted"),
            (json!({"#h": ["g1"]}), Some(&me), "restricted"),
            (json!({"#p": [ME], "#h": ["g1"]}), Some(&me), "ok"),
            (json!({"#p": [ME], "#h": ["g1"]}), None, "auth_required"),
            (json!({"authors": [OTHER]}), Some(&me), "restricted"),
            // Public kinds, as before.
            (json!({"kinds": [0], "authors": [OTHER]}), None, "ok"),
            (json!({"kinds": [3], "authors": [ME], "limit": 1}), None, "ok"),
            (json!({"kinds": [10002]}), None, "restricted"),
            // A key the store and the live bus know: kinds
            // alone, or a tag of another name alone, are for peers.
            (json!({"kinds": [1], "#t": ["x"]}), None, "restricted"),
            (json!({"kinds": [1], "#t": ["x"], "authors": [OTHER]}), None, "ok"),
            (json!({"kinds": [1], "#e": [OTHER]}), None, "ok"),
            (json!({"kinds": [0], "limit": 0}), None, "restricted"),
            (json!({"kinds": [10050], "authors": [OTHER]}), None, "ok"),
            // The post-quantum key of another account, as its inbox relays.
            (json!({"kinds": [10390], "authors": [OTHER]}), None, "ok"),
            (json!({"kinds": [0, 10050, 10390], "authors": [ME, OTHER]}), None, "ok"),
            (json!({"kinds": [10390]}), None, "restricted"),
            (json!({"kinds": [30315], "authors": [OTHER], "#d": ["veydan"]}), None, "ok"),
            (json!({"kinds": [30078], "#d": ["x"], "limit": 0}), None, "ok"),
            // Full ids name their events.
            (json!({"ids": [OTHER]}), None, "ok"),
            (json!({"ids": [OTHER], "kinds": [1059]}), None, "ok"),
            (json!({"ids": []}), Some(&me), "restricted"),
        ];
        for (filter, authed, want) in rows {
            assert_eq!(word(check_filter(&f(filter.clone()), *authed)), *want, "{filter} signed in as {authed:?}");
        }
        // What vguard could not read for certain does not read now.
        for bad in [
            json!({"kinds": [1059.5], "#p": [ME]}),
            json!({"kinds": ["1059"], "#p": [ME]}),
            json!({"kinds": [70000]}),
            json!({"kinds": 1059, "#p": [ME]}),
            json!({"kinds": [1059], "#p": ME}),
            json!({"kinds": [1059], "#p": [1]}),
            json!({"kinds": [1059], "#p": [ME.to_uppercase()]}),
            json!({"ids": ["bbbb"]}),
            json!([1059]),
        ] {
            assert!(Filter::from_value(&bad, &LIMITS).is_err(), "{bad}");
        }
    }

    /// policy.rs:445-479.
    #[test]
    fn a_question_passes_only_whole() {
        let me = PubKey::from_hex(ME).unwrap();
        let mine = f(json!({"kinds": [1059], "#p": [ME]}));
        let theirs = f(json!({"kinds": [1059], "#p": [OTHER]}));
        let profiles = f(json!({"kinds": [0], "authors": [OTHER]}));
        assert!(check_filters(&[mine.clone(), profiles.clone()], Some(&me), 10).is_ok());
        assert_eq!(word(check_filters(&[mine.clone(), theirs.clone()], Some(&me), 10)), "restricted");
        assert_eq!(check_filters(&[], Some(&me), 10), Err(Refusal::Invalid("a question needs a filter".into())));
        assert_eq!(check_filters(&[profiles.clone(), profiles.clone()], None, 1), Err(Refusal::Invalid("at most 1 filters in one question".into())));
        // No #p at all: signing in would not help, restricted.
        assert_eq!(word(check_filters(&[mine.clone(), f(json!({"kinds": [1059]}))], None, 10)), "restricted");
        assert_eq!(word(check_filters(&[mine.clone(), theirs], None, 10)), "auth_required", "whose key it is is known after signing in");
        assert_eq!(word(check_filters(&[mine], None, 10)), "auth_required");
        assert!(Refusal::AuthRequired("x").message().starts_with("auth-required: "));
        assert!(Refusal::Restricted("x").message().starts_with("restricted: "));
        assert!(Refusal::Invalid("x".into()).message().starts_with("invalid: "));
    }

    /// policy.rs:290-317.
    #[test]
    fn denied_authors_and_closed_groups_are_taken_out() {
        let groups = Lists::fixed(&[], &["bad"], &[], &[]);
        let none = Lists::none();
        let mixed = [f(json!({"kinds": [9], "#h": ["bad", "good"], "limit": 5})), f(json!({"kinds": [0], "authors": [ME]}))];
        assert_eq!(without_closed_groups(&mixed, &none), None, "nobody closed: as it came");
        assert_eq!(without_closed_groups(&[f(json!({"kinds": [9], "#h": ["good"]}))], &groups), None, "no closed group named");
        assert_eq!(without_closed_groups(&mixed, &groups), Some(vec![f(json!({"kinds": [9], "#h": ["good"], "limit": 5})), mixed[1].clone()]));
        assert_eq!(without_closed_groups(&[f(json!({"kinds": [9], "#h": ["bad"]})), mixed[1].clone()], &groups), Some(vec![mixed[1].clone()]), "a filter of the closed alone goes");
        assert_eq!(without_closed_groups(&[f(json!({"#h": ["bad"], "kinds": [9, 11]}))], &groups), Some(vec![]), "nothing left to ask");

        let denied = Lists::fixed(&[ME], &[], &[], &[]);
        assert!(only_denied_authors(&[f(json!({"authors": [ME], "kinds": [0]}))], &denied));
        assert!(only_denied_authors(&[f(json!({"authors": [ME]})), f(json!({"authors": [ME], "kinds": [3]}))], &denied));
        assert!(!only_denied_authors(&[f(json!({"authors": [ME, OTHER]}))], &denied), "another author is asked too");
        assert!(!only_denied_authors(&[f(json!({"authors": [ME]})), f(json!({"kinds": [0]}))], &denied), "a filter without authors");
        assert!(!only_denied_authors(&[f(json!({"authors": []}))], &denied));
        assert!(!only_denied_authors(&[], &denied));
        assert!(!only_denied_authors(&[f(json!({"authors": [ME]}))], &none));
    }

    fn req(s: &str, filters: &[Value]) -> Question {
        Question::Req { sub: sub(s), filters: filters.iter().cloned().map(f).collect() }
    }

    fn count(s: &str, filters: &[Value]) -> Question {
        Question::Count { sub: sub(s), filters: filters.iter().cloned().map(f).collect() }
    }

    fn neg(s: &str, filter: Value) -> Question {
        Question::NegOpen { sub: sub(s), filter: f(filter), message: "61".into() }
    }

    fn passed(v: &Verdict) -> bool {
        matches!(v, Verdict::Pass(_))
    }

    /// Refused with a frame of `verb` whose text starts with `prefix`.
    fn refused(v: &Verdict, verb: &str, prefix: &str) -> bool {
        let Verdict::Refuse(r) = v else { return false };
        r.frames.iter().any(|fr| {
            let j: Value = serde_json::from_str(&fr.to_json()).unwrap();
            j[0] == verb && j[2].as_str().unwrap_or_default().starts_with(prefix)
        })
    }

    fn sign_in(session: &mut Session, s: &Settings, keys: &Keys, lists: &Lists) {
        let Frame::Auth(c) = session.challenge(s, [0x5a; 16]) else { panic!() };
        let f = crate::auth::auth(session, s, lists, &auth_event(keys, &c, "wss://relay.example.org/?key=k", NOW), NOW);
        assert!(matches!(f, Frame::Ok { taken: true, .. }), "{f:?}");
    }

    /// session.rs:687-815: REQ, COUNT and NEG-OPEN keep the rules.
    #[test]
    fn req_count_and_neg_open_keep_the_rules() {
        let s = settings();
        let lists = Lists::none();
        let keys = Keys::generate();
        let me = keys.public_key().to_hex();
        let other = Keys::generate().public_key().to_hex();
        let (mut session, _) = client(&s);
        // No wait: refused at once.
        session.wait_over();
        let v = read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [me]})]));
        assert!(refused(&v, "CLOSED", "auth-required:"), "{v:?}");
        sign_in(&mut session, &s, &keys, &lists);

        // A COUNT of a client: no client sends one.
        for filters in [json!({"kinds": [1059], "#p": [me]}), json!({"kinds": [0], "authors": [other]}), json!({"kinds": [1059]})] {
            let v = read(&mut session, &s, &lists, count("k", &[filters]));
            assert!(refused(&v, "CLOSED", "restricted: COUNT is answered for peers only"), "{v:?}");
        }
        // Kinds alone: a peer's; the probe's, asking nothing stored, has EOSE.
        let v = read(&mut session, &s, &lists, req("ka", &[json!({"kinds": [1]})]));
        assert!(refused(&v, "CLOSED", "restricted: a filter of kinds alone"), "{v:?}");
        assert!(refused(&read(&mut session, &s, &lists, req("kt", &[json!({"kinds": [1], "#t": ["x"]})])), "CLOSED", "restricted: a filter of kinds alone"));
        assert_eq!(read(&mut session, &s, &lists, req("probe", &[json!({"kinds": [0], "limit": 0})])), Verdict::Answer(Reply::send(vec![Frame::Eose(sub("probe"))])));
        let Verdict::Pass(run) = read(&mut session, &s, &lists, req("mix", &[json!({"kinds": [0], "limit": 0}), json!({"kinds": [0], "authors": [other]})])) else { panic!() };
        assert_eq!(run.filters.len(), 1, "the idle one taken out");
        assert!(refused(&read(&mut session, &s, &lists, req("lim", &[json!({"limit": 0})])), "CLOSED", "restricted: events of groups"), "no kinds: the words of the groups, as before");
        assert!(refused(&read(&mut session, &s, &lists, neg("kn", json!({"kinds": [0]}))), "NEG-ERR", "restricted: a filter of kinds alone"));
        {
            let q = req;
            assert!(passed(&read(&mut session, &s, &lists, q("a", &[json!({"kinds": [1059], "#p": [me]})]))));
            assert!(refused(&read(&mut session, &s, &lists, q("b", &[json!({"kinds": [1059]})])), "CLOSED", "restricted:"));
            assert!(refused(&read(&mut session, &s, &lists, q("c", &[json!({"kinds": [1059], "#p": [other]})])), "CLOSED", "restricted:"));
            assert!(refused(&read(&mut session, &s, &lists, q("d", &[json!({"kinds": [9]})])), "CLOSED", "restricted:"));
            assert!(passed(&read(&mut session, &s, &lists, q("e", &[json!({"kinds": [9], "#h": ["g"]})]))));
            assert!(refused(&read(&mut session, &s, &lists, q("f", &[json!({})])), "CLOSED", "restricted:"));
            assert!(refused(&read(&mut session, &s, &lists, q("g", &[])), "CLOSED", "invalid: a question needs a filter"));
            assert!(passed(&read(&mut session, &s, &lists, q("h", &[json!({"kinds": [0], "authors": [other]})]))));
            assert!(refused(&read(&mut session, &s, &lists, q("i", &[json!({"kinds": [3]})])), "CLOSED", "restricted:"));
            // One bad filter spoils the question.
            assert!(refused(&read(&mut session, &s, &lists, q("j", &[json!({"kinds": [0], "authors": [OTHER]}), json!({"kinds": [1059], "#p": [other]})])), "CLOSED", "restricted:"));
        }
        assert!(passed(&read(&mut session, &s, &lists, neg("n", json!({"kinds": [1059], "#p": [me]})))));
        assert!(refused(&read(&mut session, &s, &lists, neg("n", json!({"kinds": [1059]}))), "NEG-ERR", "restricted:"));
        assert!(refused(&read(&mut session, &s, &lists, neg("n2", json!({"kinds": [1059], "#p": [other]}))), "NEG-ERR", "restricted:"));
        assert!(refused(&read(&mut session, &s, &lists, neg("n3", json!({}))), "NEG-ERR", "restricted:"));
        assert!(refused(&read(&mut session, &s, &lists, neg("n4", json!({"kinds": [9]}))), "NEG-ERR", "restricted:"));
        assert!(passed(&read(&mut session, &s, &lists, neg("n5", json!({"kinds": [9], "#h": ["g"]})))));
    }

    /// session.rs:817-843: a refused replacement ends the open one.
    #[test]
    fn a_refused_replacement_ends_the_open_subscription() {
        let s = settings();
        let lists = Lists::none();
        let keys = Keys::generate();
        let me = keys.public_key().to_hex();
        let (mut session, _) = client(&s);
        sign_in(&mut session, &s, &keys, &lists);
        assert!(passed(&read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [me]})]))));
        let Verdict::Pass(run) = read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [me]}), json!({"kinds": [0], "authors": [OTHER]})])) else { panic!() };
        assert!(run.replaces && run.asked == Asked::Req && run.filters.len() == 2);
        let Verdict::Refuse(r) = read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059]})])) else { panic!() };
        assert_eq!(r.ends, Some(sub("dm")));
        assert!(!session.has_sub(&sub("dm")));
        assert!(passed(&read(&mut session, &s, &lists, neg("n", json!({"kinds": [1059], "#p": [me]})))));
        let Verdict::Refuse(r) = read(&mut session, &s, &lists, neg("n", json!({"kinds": [1059]}))) else { panic!() };
        assert_eq!(r.ends, Some(sub("n")));
        // A refused COUNT ends nothing: it holds no subscription.
        assert!(passed(&read(&mut session, &s, &lists, req("c", &[json!({"kinds": [0], "authors": [OTHER]})]))));
        let Verdict::Refuse(r) = read(&mut session, &s, &lists, count("c", &[json!({"kinds": [1059]})])) else { panic!() };
        assert_eq!(r.ends, None);
        assert!(session.has_sub(&sub("c")));
    }

    /// session.rs:845-867, proxy.rs limits_hold.
    #[test]
    fn subscriptions_are_counted_and_freed() {
        let mut s = settings();
        s.max_subs = 2;
        let lists = Lists::none();
        let (mut session, _) = client(&s);
        let q = |id: &str| req(id, &[json!({"kinds": [0], "authors": [OTHER]})]);
        assert!(passed(&read(&mut session, &s, &lists, q("a"))));
        assert!(passed(&read(&mut session, &s, &lists, q("b"))));
        assert!(passed(&read(&mut session, &s, &lists, q("a"))), "a replacement is no new subscription");
        let v = read(&mut session, &s, &lists, q("c"));
        assert!(refused(&v, "CLOSED", "error: too many subscriptions on this connection"), "{v:?}");
        assert!(session.close(&sub("a")));
        assert!(passed(&read(&mut session, &s, &lists, q("c"))));
        // The relay ended one itself (a CLOSED of the store).
        assert!(session.close(&sub("b")));
        assert!(passed(&read(&mut session, &s, &lists, q("d"))));
        assert!(refused(&read(&mut session, &s, &lists, q("e")), "CLOSED", "error:"));
        // A COUNT is no subscription.
        assert!(refused(&read(&mut session, &s, &lists, count("e", &[json!({"kinds": [0], "authors": [OTHER]})])), "CLOSED", "restricted: COUNT"));
        // Syncs are counted apart.
        for id in ["n1", "n2"] {
            assert!(passed(&read(&mut session, &s, &lists, neg(id, json!({"kinds": [0], "authors": [OTHER]})))));
        }
        assert!(refused(&read(&mut session, &s, &lists, neg("n3", json!({"kinds": [0], "authors": [OTHER]}))), "NEG-ERR", "error: too many syncs on this connection"));
        assert!(session.close_sync(&sub("n1")));
        assert!(passed(&read(&mut session, &s, &lists, neg("n3", json!({"kinds": [0], "authors": [OTHER]})))));
    }

    /// session.rs:910-944, proxy.rs:365-455: a question before the AUTH
    /// waits for it once; what needs no key never waits.
    #[test]
    fn a_question_before_the_auth_waits_once() {
        let s = settings();
        let lists = Lists::none();
        let keys = Keys::generate();
        let me = keys.public_key().to_hex();
        let (mut session, _) = client(&s);
        let v = read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [me]})]));
        let Verdict::Hold { question: held, challenge: false } = v else { panic!("{v:?}") };
        assert!(matches!(read(&mut session, &s, &lists, neg("n", json!({"kinds": [1059], "#p": [me]}))), Verdict::Hold { .. }));
        assert!(passed(&read(&mut session, &s, &lists, req("p", &[json!({"kinds": [0], "authors": [OTHER]})]))), "needs no key");
        // The AUTH came: the held question passes.
        sign_in(&mut session, &s, &keys, &lists);
        session.wait_over();
        assert!(passed(&read(&mut session, &s, &lists, held)));

        // The wait ran out without an AUTH: refused, and no second wait.
        let (mut session, _) = client(&s);
        let Verdict::Hold { question: held, .. } = read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [me]})])) else { panic!() };
        session.wait_over();
        assert!(refused(&read(&mut session, &s, &lists, held), "CLOSED", "auth-required: gift wraps are given to the key that signed in"));
        let v = read(&mut session, &s, &lists, neg("n", json!({"kinds": [1059], "#p": [me]})));
        assert!(refused(&v, "NEG-ERR", "auth-required:"), "{v:?}");

        // AUTH_WAIT_MS = 0: never a wait.
        let mut no_wait = s.clone();
        no_wait.auth_wait = false;
        let (mut session, _) = client(&no_wait);
        assert!(refused(&read(&mut session, &no_wait, &lists, req("dm", &[json!({"kinds": [1059], "#p": [me]})])), "CLOSED", "auth-required:"));
        // A peer is never held and reads everything.
        let mut peer = Session::new(Role::Peer, &s);
        assert!(passed(&read(&mut peer, &s, &lists, req("w", &[json!({"kinds": [1059]})]))));
        assert!(passed(&read(&mut peer, &s, &lists, req("all", &[json!({})]))));
        assert!(passed(&read(&mut peer, &s, &lists, neg("sync", json!({})))));
    }

    /// session.rs:946-1020, proxy.rs:647-737: a denied author alone or a
    /// closed group alone is answered here as empty; with others, it is
    /// taken out.
    #[test]
    fn denied_and_closed_are_answered_empty_or_taken_out() {
        let s = settings();
        let (bad, good) = (Keys::generate().public_key().to_hex(), Keys::generate().public_key().to_hex());
        let lists = Lists::fixed(&[&bad], &["badg"], &[], &[]);
        let (mut session, _) = client(&s);
        assert_eq!(read(&mut session, &s, &lists, req("p", &[json!({"kinds": [0], "authors": [bad]})])), Verdict::Answer(Reply::send(vec![Frame::Eose(sub("p"))])));
        assert_eq!(read(&mut session, &s, &lists, count("c", &[json!({"kinds": [0, 3], "authors": [bad]})])), Verdict::Refuse(Reply::send(vec![Frame::closed(&sub("c"), "restricted: COUNT is answered for peers only")])));
        assert!(passed(&read(&mut session, &s, &lists, req("q", &[json!({"kinds": [0], "authors": [bad, good]})]))));
        // A REQ that replaces an open one ends that one.
        assert_eq!(read(&mut session, &s, &lists, req("q", &[json!({"authors": [bad], "kinds": [0]})])), Verdict::Answer(Reply::ending(vec![Frame::Eose(sub("q"))], &sub("q"))));
        assert!(!session.has_sub(&sub("q")));
        // Of the closed group alone: empty.
        assert_eq!(read(&mut session, &s, &lists, req("g", &[json!({"kinds": [9], "#h": ["badg"]})])), Verdict::Answer(Reply::send(vec![Frame::Eose(sub("g"))])));
        assert_eq!(read(&mut session, &s, &lists, count("c", &[json!({"kinds": [9], "#h": ["badg"]})])), Verdict::Refuse(Reply::send(vec![Frame::closed(&sub("c"), "restricted: COUNT is answered for peers only")])));
        // With others: the closed one taken out, the rest run.
        let Verdict::Pass(run) = read(&mut session, &s, &lists, req("m", &[json!({"kinds": [9], "#h": ["good", "badg"], "since": 5}), json!({"kinds": [9], "#h": ["badg"]})])) else { panic!() };
        assert_eq!(run.filters, vec![f(json!({"kinds": [9], "#h": ["good"], "since": 5}))]);
        assert!(run.rewritten);
        let Verdict::Pass(run) = read(&mut session, &s, &lists, req("o", &[json!({"kinds": [9], "#h": ["good"]})])) else { panic!() };
        assert!(!run.rewritten, "untouched");
        // A sync of it alone: refused; with another: without it.
        let v = read(&mut session, &s, &lists, neg("n", json!({"kinds": [9], "#h": ["badg"]})));
        assert!(refused(&v, "NEG-ERR", "restricted: group denied"), "{v:?}");
        let Verdict::Pass(run) = read(&mut session, &s, &lists, neg("n2", json!({"kinds": [9], "#h": ["badg", "good"]}))) else { panic!() };
        assert_eq!((run.filters, run.asked), (vec![f(json!({"kinds": [9], "#h": ["good"]}))], Asked::Sync { message: "61".into() }));
    }

    /// session.rs:1042-1085, proxy.rs team_mode_admits_members_and_nobody_else.
    #[test]
    fn a_team_answers_its_members_only() {
        let mut s = settings();
        s.mode = AccessMode::Team;
        let (member, guest) = (Keys::generate(), Keys::generate());
        let m = member.public_key().to_hex();
        let lists = Lists::fixed(&[], &[], &[&m], &[]);
        let (mut session, _) = client(&s);
        // Anonymous: a public question waits for the AUTH, then is refused.
        let Verdict::Hold { question: held, .. } = read(&mut session, &s, &lists, req("p", &[json!({"kinds": [0], "authors": [OTHER]})])) else { panic!() };
        session.wait_over();
        assert!(refused(&read(&mut session, &s, &lists, held), "CLOSED", "auth-required: this server is for its members"));
        assert!(refused(&read(&mut session, &s, &lists, neg("n", json!({"kinds": [0], "authors": [OTHER]}))), "NEG-ERR", "auth-required:"));
        // A guest signs in and is refused everything.
        sign_in(&mut session, &s, &guest, &lists);
        assert!(refused(&read(&mut session, &s, &lists, req("p", &[json!({"kinds": [0], "authors": [OTHER]})])), "CLOSED", "restricted: not a member of this server; ask its admin for an invite"));
        assert!(refused(&read(&mut session, &s, &lists, count("c", &[json!({"kinds": [0], "authors": [OTHER]})])), "CLOSED", "restricted: COUNT is answered for peers only"));
        // A member: as on an open server.
        let (mut session, _) = client(&s);
        sign_in(&mut session, &s, &member, &lists);
        assert!(passed(&read(&mut session, &s, &lists, req("p", &[json!({"kinds": [0], "authors": [OTHER]})]))));
        assert!(passed(&read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [m]})]))));
        let theirs = Keys::generate().public_key().to_hex();
        assert!(refused(&read(&mut session, &s, &lists, req("x", &[json!({"kinds": [1059], "#p": [theirs]})])), "CLOSED", "restricted: gift wraps"));
    }

    /// session.rs:1087-1101: a channel reads free.
    #[test]
    fn a_channel_reads_free() {
        let mut s = settings();
        s.mode = AccessMode::Channel;
        let lists = Lists::none();
        let guest = Keys::generate();
        let g = guest.public_key().to_hex();
        let (mut session, _) = client(&s);
        assert!(passed(&read(&mut session, &s, &lists, req("p", &[json!({"kinds": [0, 1], "authors": [OTHER]})]))));
        assert!(passed(&read(&mut session, &s, &lists, req("k", &[json!({"kinds": [0, 10050, 10390], "authors": [OTHER]})]))), "the keys of another account");
        assert!(matches!(read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [g]})])), Verdict::Hold { .. }));
        sign_in(&mut session, &s, &guest, &lists);
        assert!(passed(&read(&mut session, &s, &lists, req("dm", &[json!({"kinds": [1059], "#p": [g]})]))), "its own wraps");
    }

    /// What strfry said to a peer is kept.
    #[test]
    fn a_peer_meets_the_limits_of_strfry() {
        let mut s = settings();
        s.max_subs = 1;
        s.max_filters = 2;
        let lists = Lists::none();
        let mut peer = Session::new(Role::Peer, &s);
        assert_eq!(read(&mut peer, &s, &lists, req("a", &[])), Verdict::Refuse(Reply::send(vec![Frame::closed(&sub("a"), "ERROR: bad req: arr too small")])));
        let three = [json!({"kinds": [0]}), json!({"kinds": [1]}), json!({"kinds": [3]})];
        assert_eq!(read(&mut peer, &s, &lists, req("a", &three)), Verdict::Refuse(Reply::send(vec![Frame::closed(&sub("a"), "ERROR: bad req: arr too big")])));
        assert!(passed(&read(&mut peer, &s, &lists, req("a", &[json!({"kinds": [1059]})]))));
        assert_eq!(read(&mut peer, &s, &lists, req("b", &[json!({})])), Verdict::Refuse(Reply::send(vec![Frame::notice("ERROR: too many concurrent REQs")])));
        assert!(passed(&read(&mut peer, &s, &lists, neg("n", json!({})))));
        assert_eq!(read(&mut peer, &s, &lists, neg("m", json!({}))), Verdict::Refuse(Reply::send(vec![Frame::notice("ERROR: too many concurrent NEG requests")])));
    }
}
