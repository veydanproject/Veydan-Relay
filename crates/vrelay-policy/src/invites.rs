// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The invites of a team or a channel (vguard's invites.rs, spec/vguard.md
//! "Members, admins and invites"), without the files: the caller reads and
//! writes them ([`crate::files`]).
//!
//! A code is `vi1.<id>.<mac>`: `id` 16 hex of random, `mac` the first 16
//! hex of HMAC-SHA256(secret, "veydan.access.invite.v1\n" + id), the
//! secret being the bytes of `ACCESS_SECRET_FILE` as written (its last
//! newline too, as vguard read it). The file of the invites (`invites.json`)
//! lists each id with what is left of it; a code is good when its mac
//! checks, its id is listed, uses are left and it has not expired. The file
//! holds no code: without the secret it opens nothing. The codes and the
//! files vguard made stay good: the same format, the same key.

use ring::hmac;
use serde::{Deserialize, Serialize};
use vrelay_config::Config;

use crate::nip98::AuthError;

/// The first word of a code.
pub const PREFIX: &str = "vi1";
/// What the mac is over, before the id.
const CONTEXT: &str = "veydan.access.invite.v1\n";
/// Hex digits of an id and of a mac: the format of a code.
const ID_DIGITS: usize = 16;
/// Bytes of the HMAC a mac keeps: half the digits.
const MAC_TAKEN: usize = ID_DIGITS / 2;
/// Seconds of a day: the unit of the `_DAYS` settings.
const DAY: u64 = 24 * 60 * 60;
/// The uses and the days of a new invite when none are given: the words of
/// the API (spec/vguard.md, `{"uses":1,"days":7}`) and of `vguard access
/// invite`, so `vrelay access invite` too.
pub const NEW_DEFAULT: (u32, u32) = (1, 7);

/// One invite as `invites.json` lists it (the field order is the file's).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Invite {
    pub id: String,
    #[serde(default)]
    pub label: String,
    pub uses_left: u32,
    /// Unix seconds.
    pub expires_at: u64,
    pub created_at: u64,
}

/// Why a code does not let a key in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Redeem {
    /// Not a code of this server, or revoked.
    Invalid,
    Expired,
    /// Every use of it is taken.
    Used,
    /// The file does not read or cannot be written.
    Io(String),
    /// The signed join event is a replay, or no replay slot is free.
    Auth(AuthError),
}

impl Redeem {
    /// The word of the API (invites.rs:64-74).
    pub fn word(&self) -> &'static str {
        match self {
            Redeem::Invalid => "invite_invalid",
            Redeem::Expired => "invite_expired",
            Redeem::Used => "invite_used",
            Redeem::Io(_) => "internal",
            Redeem::Auth(_) => "auth_invalid",
        }
    }
}

/// The bounds of a new invite and how long an expired one stays listed,
/// from `access`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rules {
    /// `ACCESS_INVITE_MAX_USES`.
    pub max_uses: usize,
    /// `ACCESS_INVITE_MAX_DAYS`, in days.
    pub max_days: u64,
    /// `ACCESS_INVITE_MAX_LABEL_CHARS`.
    pub max_label_chars: usize,
    /// `ACCESS_INVITE_KEEP_DAYS`, in seconds.
    pub keep_secs: u64,
}

impl Rules {
    pub fn from_config(c: &Config) -> Rules {
        Rules {
            max_uses: c.access.invite_max_uses,
            max_days: c.access.invite_max_days.as_secs() / DAY,
            max_label_chars: c.access.invite_max_label_chars,
            keep_secs: c.access.invite_keep_days.as_secs(),
        }
    }
}

/// Whether a new invite of `uses`, `days` and `label` may be made; the
/// text is the `why` of the API (invites.rs:107-119).
pub fn check_new(rules: &Rules, uses: u32, days: u32, label: &str) -> Result<(), String> {
    let uses_ok = usize::try_from(uses).is_ok_and(|u| (1..=rules.max_uses).contains(&u));
    if !uses_ok {
        return Err(format!("uses: 1 to {}", rules.max_uses));
    }
    if !(1..=rules.max_days).contains(&u64::from(days)) {
        return Err(format!("days: 1 to {}", rules.max_days));
    }
    if label.chars().count() > rules.max_label_chars || label.chars().any(char::is_control) {
        return Err(format!("label: at most {} characters, on one line", rules.max_label_chars));
    }
    Ok(())
}

/// The key of the codes.
pub struct InviteKey {
    key: hmac::Key,
}

impl InviteKey {
    /// `secret`: the bytes of the secret file as written.
    pub fn new(secret: &[u8]) -> InviteKey {
        InviteKey { key: hmac::Key::new(hmac::HMAC_SHA256, secret) }
    }

    fn mac(&self, id: &str) -> String {
        let tag = hmac::sign(&self.key, format!("{CONTEXT}{id}").as_bytes());
        crate::hex(&tag.as_ref()[..MAC_TAKEN])
    }

    /// The code of the invite `id`.
    pub fn code_of(&self, id: &str) -> String {
        format!("{PREFIX}.{id}.{}", self.mac(id))
    }

    /// The id of a code whose mac checks; None for anything else. Any case,
    /// spaces around (invites.rs:153-167).
    pub fn id_of(&self, code: &str) -> Option<String> {
        let mut parts = code.trim().split('.');
        let (Some(PREFIX), Some(id), Some(mac), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
            return None;
        };
        let (id, mac) = (id.to_ascii_lowercase(), mac.to_ascii_lowercase());
        if !is_id(&id) || mac.len() != ID_DIGITS {
            return None;
        }
        let want = self.mac(&id);
        // In constant time: the mac is what keeps a code from being guessed.
        let same = want.bytes().zip(mac.bytes()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0;
        same.then_some(id)
    }
}

fn is_id(s: &str) -> bool {
    s.len() == ID_DIGITS && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// An id of 8 random bytes of the caller's.
pub fn new_id(random: [u8; MAC_TAKEN]) -> String {
    crate::hex(&random)
}

/// The invites of the file's text; none when there is no file. The error
/// is serde's, without the path.
pub fn parse(text: Option<&[u8]>) -> Result<Vec<Invite>, String> {
    match text {
        None => Ok(Vec::new()),
        Some(bytes) => serde_json::from_slice(bytes).map_err(|e| e.to_string()),
    }
}

/// The text of the file: the invites but those expired longer than
/// `keep_secs`, pretty JSON and a newline, as vguard wrote it
/// (invites.rs:173-190).
pub fn render(invites: &[Invite], now: u64, keep_secs: u64) -> Vec<u8> {
    let kept: Vec<&Invite> = invites.iter().filter(|i| i.expires_at.saturating_add(keep_secs) > now).collect();
    let mut text = serde_json::to_vec_pretty(&kept).unwrap_or_default();
    text.push(b'\n');
    text
}

/// A new invite in `list`, its id unlike the others (`random` gives the
/// bytes of a try). Checked by [`check_new`] first.
pub fn create(list: &mut Vec<Invite>, rules: &Rules, uses: u32, days: u32, label: &str, now: u64, mut random: impl FnMut() -> [u8; MAC_TAKEN]) -> Result<Invite, String> {
    check_new(rules, uses, days, label)?;
    let id = loop {
        let id = new_id(random());
        if !list.iter().any(|i| i.id == id) {
            break id;
        }
    };
    let invite = Invite { id, label: label.to_string(), uses_left: uses, expires_at: now + u64::from(days) * DAY, created_at: now };
    list.push(invite.clone());
    Ok(invite)
}

/// Takes the invite `id` off the list: false when it was not listed.
pub fn revoke(list: &mut Vec<Invite>, id: &str) -> bool {
    let before = list.len();
    list.retain(|i| i.id != id);
    list.len() != before
}

/// The id of the invite of `code`, checked (invites.rs:248-262): the mac,
/// then the list (`read`, called only for a code whose mac checks), its
/// expiry and uses, then `reserve` (the replay slot of the signed join),
/// and only then one use is taken. The caller writes the list after.
pub fn redeem(
    key: &InviteKey,
    code: &str,
    now: u64,
    read: impl FnOnce() -> Result<Vec<Invite>, String>,
    reserve: impl FnOnce() -> Result<(), AuthError>,
) -> Result<(String, Vec<Invite>), Redeem> {
    let id = key.id_of(code).ok_or(Redeem::Invalid)?;
    let mut list = read().map_err(Redeem::Io)?;
    let invite = list.iter_mut().find(|i| i.id == id).ok_or(Redeem::Invalid)?;
    if invite.expires_at <= now {
        return Err(Redeem::Expired);
    }
    if invite.uses_left == 0 {
        return Err(Redeem::Used);
    }
    reserve().map_err(Redeem::Auth)?;
    invite.uses_left -= 1;
    Ok((id, list))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_800_000_000;

    fn rules() -> Rules {
        Rules { max_uses: 10_000, max_days: 365, max_label_chars: 100, keep_secs: 30 * DAY }
    }

    fn redeem_in(key: &InviteKey, list: &mut Vec<Invite>, code: &str, now: u64) -> Result<String, Redeem> {
        let (id, new) = redeem(key, code, now, || Ok(list.clone()), || Ok(()))?;
        *list = new;
        Ok(id)
    }

    fn counter() -> impl FnMut() -> [u8; 8] {
        let mut n = 0u8;
        move || {
            n += 1;
            [n; 8]
        }
    }

    /// invites.rs:278-316.
    #[test]
    fn a_code_is_made_used_up_and_revoked() {
        let key = InviteKey::new(&[7u8; 32]);
        let mut list = parse(None).unwrap();
        assert!(list.is_empty(), "no file, no invites");
        let i = create(&mut list, &rules(), 1, 7, "for Anna", NOW, counter()).unwrap();
        let code = key.code_of(&i.id);
        assert!(code.starts_with("vi1.") && code.len() == 4 + 16 + 1 + 16, "{code}");
        assert_eq!(i.expires_at, NOW + 7 * 86_400);
        assert_eq!(key.id_of(&code).as_deref(), Some(i.id.as_str()));
        assert_eq!(key.id_of(&code.to_ascii_uppercase().replacen("VI1", "vi1", 1)).as_deref(), Some(i.id.as_str()));
        assert_eq!(redeem_in(&key, &mut list, &code, NOW + 1), Ok(i.id.clone()));
        assert_eq!(redeem_in(&key, &mut list, &code, NOW + 2), Err(Redeem::Used), "a one-use code");
        assert_eq!(list[0].uses_left, 0, "still listed");
        // A bad mac, another secret, a code of nothing.
        let mut bad = code.clone();
        bad.pop();
        bad.push(if code.ends_with('0') { '1' } else { '0' });
        assert_eq!(redeem_in(&key, &mut list, &bad, NOW), Err(Redeem::Invalid));
        assert_eq!(redeem_in(&InviteKey::new(&[8u8; 32]), &mut list, &code, NOW), Err(Redeem::Invalid));
        for junk in ["", "vi1", "vi1..", "vi2.0123456789abcdef.0123456789abcdef", &format!("{code}.x")] {
            assert_eq!(redeem_in(&key, &mut list, junk, NOW), Err(Redeem::Invalid), "{junk}");
        }
        // Expired.
        let i2 = create(&mut list, &rules(), 5, 1, "", NOW, counter()).unwrap();
        assert_ne!(i2.id, i.id, "a new id when the first try is taken");
        assert_eq!(redeem_in(&key, &mut list, &key.code_of(&i2.id), NOW + 86_400), Err(Redeem::Expired));
        // Revoked.
        assert!(revoke(&mut list, &i2.id));
        assert!(!revoke(&mut list, &i2.id));
        assert_eq!(redeem_in(&key, &mut list, &key.code_of(&i2.id), NOW), Err(Redeem::Invalid));
        // Long expired ones are dropped by the next write.
        create(&mut list, &rules(), 1, 1, "", NOW + 40 * 86_400, counter()).unwrap();
        let kept = parse(Some(&render(&list, NOW + 40 * 86_400, rules().keep_secs))).unwrap();
        assert_eq!(kept.len(), 1);
        // Bounds.
        assert_eq!(create(&mut list, &rules(), 0, 7, "", NOW, counter()).unwrap_err(), "uses: 1 to 10000");
        assert_eq!(create(&mut list, &rules(), 1, 0, "", NOW, counter()).unwrap_err(), "days: 1 to 365");
        assert_eq!(create(&mut list, &rules(), 1, 7, "a\nb", NOW, counter()).unwrap_err(), "label: at most 100 characters, on one line");
        assert!(create(&mut list, &rules(), 10_001, 7, "", NOW, counter()).is_err());
        assert!(create(&mut list, &rules(), 1, 366, "", NOW, counter()).is_err());
        assert!(create(&mut list, &rules(), 1, 7, &"я".repeat(100), NOW, counter()).is_ok(), "characters, not bytes");
    }

    /// invites.rs:318-326: a busy replay set does not spend an invite, and
    /// an invalid code never takes a replay slot.
    #[test]
    fn a_busy_replay_set_does_not_spend_an_invite() {
        let key = InviteKey::new(&[7u8; 32]);
        let mut list = Vec::new();
        let i = create(&mut list, &rules(), 1, 7, "busy", NOW, counter()).unwrap();
        let code = key.code_of(&i.id);
        assert_eq!(redeem(&key, &code, NOW, || Ok(list.clone()), || Err(AuthError::Busy)).unwrap_err(), Redeem::Auth(AuthError::Busy));
        assert_eq!(list[0].uses_left, 1);
        assert_eq!(redeem(&key, "vi1.0000000000000000.0000000000000000", NOW, || panic!("not read"), || panic!("no slot")), Err(Redeem::Invalid));
        assert_eq!(redeem(&key, &code, NOW, || Err("gone".into()), || panic!("no slot")), Err(Redeem::Io("gone".into())));
        assert!(redeem_in(&key, &mut list, &code, NOW).is_ok());
        assert_eq!([Redeem::Invalid, Redeem::Expired, Redeem::Used, Redeem::Io(String::new()), Redeem::Auth(AuthError::Replay)].map(|r| r.word()), ["invite_invalid", "invite_expired", "invite_used", "internal", "auth_invalid"]);
    }

    /// The codes and the file of vguard, byte for byte: a code vguard made
    /// with this secret (`openssl rand -hex 32` and its newline, as the kit
    /// lays `access.key`), and the file it wrote.
    #[test]
    fn what_vguard_made_stays_good() {
        let secret = b"3f1c0a9e8b7d6c5f4e3d2c1b0a99887766554433221100ffeeddccbbaa998877\n";
        let key = InviteKey::new(secret);
        // What vguard 0.7.1 (Veydan-Guard, Invites::code_of and create) gave
        // for this secret.
        let want = "vi1.0123456789abcdef.729ad9419224880b";
        assert_eq!(key.id_of("vi1.8c962653c4ce1ec4.16458b53f6653c80").as_deref(), Some("8c962653c4ce1ec4"));
        assert_eq!(key.code_of("0123456789abcdef"), want);
        assert_eq!(key.id_of(&format!("  {}  ", want.to_ascii_uppercase().replacen("VI1", "vi1", 1))).as_deref(), Some("0123456789abcdef"));
        // A trimmed secret is another key: the newline counts.
        assert_eq!(InviteKey::new(&secret[..secret.len() - 1]).id_of(want), None);
        // The file vguard wrote for that invite (3 uses, 7 days, "designers").
        let file = "[\n  {\n    \"id\": \"8c962653c4ce1ec4\",\n    \"label\": \"designers\",\n    \"uses_left\": 3,\n    \"expires_at\": 1794453063,\n    \"created_at\": 1793848263\n  }\n]\n";
        let list = parse(Some(file.as_bytes())).unwrap();
        assert_eq!(list, [Invite { id: "8c962653c4ce1ec4".into(), label: "designers".into(), uses_left: 3, expires_at: 1_794_453_063, created_at: 1_793_848_263 }]);
        assert_eq!(String::from_utf8(render(&list, 1_793_848_263, 30 * DAY)).unwrap(), file);
        assert_eq!(render(&[], NOW, 0), b"[]\n");
        // A label may be missing; an unknown field is refused.
        assert_eq!(parse(Some(br#"[{"id":"0123456789abcdef","uses_left":1,"expires_at":2,"created_at":1}]"#)).unwrap()[0].label, "");
        assert!(parse(Some(br#"[{"id":"x","uses_left":1,"expires_at":2,"created_at":1,"code":"vi1"}]"#)).is_err());
        assert!(parse(Some(b"not json")).is_err());
    }
}
