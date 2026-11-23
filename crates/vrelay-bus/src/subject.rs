// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The subjects of the live bus, made of [`LiveKey`]s (spec/design.md, 3).
//!
//! An event is published once per key of its tags, each subject naming its
//! author and its id too, and the first of them marked:
//!
//! ```text
//! <live>.<o>.<pubkey>.<id>.<key>.<first>     first: 1 the first key, 0 the rest
//! <live>.<o>.<pubkey>.<id>.-.1               an event without a key of a tag
//! ```
//!
//! and a relay subscribes, for each key it listens on:
//!
//! ```text
//! author   <live>.*.<pubkey>.*.*.1     id   <live>.*.*.<id>.*.1
//! a tag    <live>.*.*.*.<key>.*        all  <live>.*.*.*.*.1
//! ```
//!
//! `<o>` is who published it: `e` a stored event (`vrelay write`, after its
//! put), `x` an event that is only live (`vrelay serve`: an ephemeral kind,
//! a presence beat). NATS lets each user publish its own token alone, so a
//! holder of serve's credential cannot say an event is stored
//! (spec/security.md 4.2); a relay listens on both, and checks the id and
//! the signature of whatever comes all the same.
//!
//! So an event costs one publish per key of a tag (at least one), not two
//! more for its author and its id, and a relay that listens on its author,
//! its id or everything hears it once. The key of a tag is one token:
//! `p<pubkey>`, `h<token>`, `t<name><token>`, where the name is a letter or
//! digit, or `-` and its hex.
//!
//! A key is hex or the free text of a tag (a group's id, a `d`). A token
//! never holds `.`, `*`, `>`, a space or anything but `[A-Za-z0-9_-]`, and
//! two values never give one token:
//!
//! - letters, digits and `_` alone, up to [`INDEXED_TAG_VALUE_MAX`] bytes:
//!   the value as it is (hex group ids, `veydan`, `feed`);
//! - anything else up to that length: `-` and the hex of its bytes (`-`
//!   alone for "");
//! - longer: `--` and the sha256 of it in hex. No filter asks for such a
//!   value (strfry never indexed it), so it is only a bound of the length.
//!
//! So a token is at most `2 * INDEXED_TAG_VALUE_MAX + 1` bytes.

use bitcoin_hashes::sha256;
use vrelay_proto::{Event, LiveKey, PubKey, INDEXED_TAG_VALUE_MAX};

const HEX: &[u8; 16] = b"0123456789abcdef";

fn push_hex(out: &mut String, bytes: &[u8]) {
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
}

/// The token of a free value.
pub fn token(value: &str) -> String {
    let raw = !value.is_empty() && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if raw && value.len() <= INDEXED_TAG_VALUE_MAX {
        return value.to_string();
    }
    if value.len() <= INDEXED_TAG_VALUE_MAX {
        let mut out = String::from("-");
        push_hex(&mut out, value.as_bytes());
        return out;
    }
    let mut out = String::from("--");
    push_hex(&mut out, sha256::Hash::hash(value.as_bytes()).as_byte_array());
    out
}

/// The token of the name of a tag: the letter, or `-` and its hex.
fn name_token(name: u8) -> String {
    if name.is_ascii_alphanumeric() {
        char::from(name).to_string()
    } else {
        let mut out = String::from("-");
        push_hex(&mut out, &[name]);
        out
    }
}

/// The one token of the key of a tag; `None` for the author and the id.
fn key_token(key: &LiveKey) -> Option<String> {
    match key {
        LiveKey::P(k) => Some(format!("p{k}")),
        LiveKey::H(h) => Some(format!("h{}", token(h))),
        LiveKey::Tag(name, value) => Some(format!("t{}{}", name_token(*name), token(value))),
        LiveKey::Author(_) | LiveKey::Id(_) => None,
    }
}

/// The keys of the tags `event` is published under: those a question may
/// name (`vrelay_config::served`), each once, the first `most`; a `p` that
/// is no key is passed over, as `Event::live_keys` does.
pub fn tag_keys(event: &Event, most: usize) -> Vec<LiveKey> {
    vrelay_config::served::tags(event.indexed_tags(), most)
        .into_iter()
        .filter_map(|(name, value)| match name {
            b'p' => PubKey::from_hex(value).map(LiveKey::P),
            b'h' => Some(LiveKey::H(value.into())),
            _ => Some(LiveKey::Tag(name, value.into())),
        })
        .collect()
}

/// The token `<o>` of a stored event: published by `vrelay write` alone.
pub const STORED: &str = "e";
/// The token `<o>` of an event that is only live (an ephemeral kind, a
/// presence beat): published by `vrelay serve` alone.
pub const LIVE_ONLY: &str = "x";

/// The subjects `event` is published under (see the module) by a program
/// whose token is `origin` ([`STORED`], [`LIVE_ONLY`]): a publish of its
/// whole text each, so at most `most` and the one of no tag.
pub fn published(prefix: &str, origin: &str, event: &Event, most: usize) -> Vec<String> {
    let head = format!("{prefix}.{origin}.{}.{}.", event.pubkey(), event.id());
    let mut out: Vec<String> = Vec::new();
    for key in tag_keys(event, most).iter().filter_map(key_token) {
        let first = if out.is_empty() { '1' } else { '0' };
        out.push(format!("{head}{key}.{first}"));
    }
    if out.is_empty() {
        out.push(format!("{head}-.1"));
    }
    out
}

/// The subject a relay subscribes to for a live key under `prefix`.
pub fn live(prefix: &str, key: &LiveKey) -> String {
    match key {
        LiveKey::Author(k) => format!("{prefix}.*.{k}.*.*.1"),
        LiveKey::Id(id) => format!("{prefix}.*.*.{id}.*.1"),
        tag => format!("{prefix}.*.*.*.{}.*", key_token(tag).unwrap_or_default()),
    }
}

/// What hears every live event once: the first subject of each.
pub fn live_all(prefix: &str) -> String {
    format!("{prefix}.*.*.*.*.1")
}

/// The subject a presence beat is kept under for every relay: one a
/// address, so the stream keeps the last of each.
pub fn presence(prefix: &str, event: &Event) -> String {
    format!("{prefix}.{}.{}.{}", event.pubkey(), event.kind(), token(event.d()))
}

/// What a lookup of presence asks: an author, a kind, a `d` or every one.
pub fn presence_of(prefix: &str, author: &PubKey, kind: u16, d: Option<&str>) -> String {
    format!("{prefix}.{author}.{kind}.{}", d.map_or_else(|| "*".to_string(), token))
}

/// The subject of a relay's answers.
pub fn ack(prefix: &str, relay: &str) -> String {
    format!("{prefix}.{}", token(relay))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vrelay_proto::PubKey;

    fn safe(t: &str) -> bool {
        !t.is_empty() && t.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }

    #[test]
    fn tokens_are_safe_and_distinct() {
        let values = [
            "", "a", "A", "veydan", "feed", "a.b", "a*", ">", "a b", "-", "--", "-61", "61", "a\nb", "ж", "a_b", "a-b",
            "\u{0}", "..", "*", "a>b",
        ];
        let mut seen = std::collections::HashSet::new();
        for v in values {
            let t = token(v);
            assert!(safe(&t), "{v:?} gave {t:?}");
            assert!(seen.insert(t.clone()), "{v:?} gave a token another value gave: {t:?}");
        }
        assert_eq!(token("veydan"), "veydan");
        assert_eq!(token(""), "-");
        assert_eq!(token("a.b"), "-612e62");
        let long = "x".repeat(INDEXED_TAG_VALUE_MAX + 1);
        let t = token(&long);
        assert!(t.starts_with("--") && t.len() == 2 + 64);
        let edge = "é".repeat(INDEXED_TAG_VALUE_MAX / 2);
        assert!(token(&edge).len() <= 2 * INDEXED_TAG_VALUE_MAX + 1);
    }

    #[test]
    fn subjects_of_the_keys() {
        let k = PubKey([0xab; 32]);
        let ab = "ab".repeat(32);
        assert_eq!(live("vrelay.live", &LiveKey::P(k)), format!("vrelay.live.*.*.*.p{ab}.*"));
        assert_eq!(live("l", &LiveKey::H("g1".into())), "l.*.*.*.hg1.*");
        assert_eq!(live("l", &LiveKey::Tag(b'd', "a b".into())), "l.*.*.*.td-612062.*");
        assert_eq!(live("l", &LiveKey::Tag(b'.', "x".into())), "l.*.*.*.t-2ex.*");
        assert_eq!(live("l", &LiveKey::Author(k)), format!("l.*.{ab}.*.*.1"));
        assert_eq!(live("l", &LiveKey::Id(vrelay_proto::EventId([0xab; 32]))), format!("l.*.*.{ab}.*.1"));
        assert_eq!(ack("vrelay.ack", "serve-1.eu"), "vrelay.ack.-73657276652d312e6575");
        assert_eq!(ack("vrelay.ack", "serve_1"), "vrelay.ack.serve_1");
        assert_eq!(live_all("l"), "l.*.*.*.*.1");
    }

    #[test]
    fn the_keys_of_tags_are_one_token_each_and_distinct() {
        let keys = [
            LiveKey::P(PubKey([1; 32])),
            LiveKey::H("".into()),
            LiveKey::H("a".into()),
            LiveKey::H("-61".into()),
            LiveKey::Tag(b'a', "".into()),
            LiveKey::Tag(b'a', "-61".into()),
            LiveKey::Tag(b'-', "1".into()),
            LiveKey::Tag(b'-', "".into()),
            LiveKey::Tag(b'2', "d1".into()),
            LiveKey::Tag(b'h', "a".into()),
            LiveKey::Tag(b'p', "a".into()),
        ];
        let mut seen = std::collections::HashSet::new();
        for k in &keys {
            let t = key_token(k).unwrap();
            assert!(safe(&t), "{k:?} gave {t:?}");
            assert!(seen.insert(t.clone()), "{k:?} gave a token another key gave: {t:?}");
        }
    }
}
