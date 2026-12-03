// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! JSON as the relay reads and writes it.
//!
//! Read: a key twice in one object, at any depth, is refused, as vguard
//! refuses it (parsers settle it differently, so such a text is not read
//! for certain). Written: compact, strings escaped as NIP-01 serializes
//! them for the id (and as serde_json writes them).

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;

use serde::de::{self, Deserialize, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

/// The whole text as a value; an error when an object in it has a key
/// twice, or when it is not JSON.
pub fn parse_strict(text: &str) -> Result<Value, String> {
    let mut d = serde_json::Deserializer::from_str(text);
    let v = Strict::deserialize(&mut d).map_err(|e| e.to_string())?;
    d.end().map_err(|e| e.to_string())?;
    Ok(v.0)
}

pub(crate) struct Strict(pub Value);

impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(StrictVisitor).map(Strict)
    }
}

struct StrictVisitor;

impl<'de> Visitor<'de> for StrictVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("JSON")
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(serde_json::Number::from_f64(v).map(Value::Number).unwrap_or(Value::Null))
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_string()))
    }
    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(Strict(v)) = seq.next_element()? {
            items.push(v);
        }
        Ok(Value::Array(items))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            // One search of the map a key, not two.
            match out.entry(key) {
                serde_json::map::Entry::Occupied(e) => return Err(twice(e.key())),
                serde_json::map::Entry::Vacant(e) => {
                    let Strict(v) = map.next_value()?;
                    e.insert(v);
                }
            }
        }
        Ok(Value::Object(out))
    }
}

/// The error of a key twice, in vguard's words.
pub(crate) fn twice<E: de::Error>(key: &str) -> E {
    E::custom(format!("the key {key:.40} twice in one object"))
}

/// The keys of one object read so far, to refuse a key twice: a hash set
/// (std's, keyed at random), so an object of n keys costs n. A list
/// searched at each key cost n²: one frame of 256 KiB holds 29 600 keys,
/// half a second of a core (a security review). A key without an
/// escape is borrowed from the text, not copied; the set takes no memory
/// before its first key.
#[derive(Default)]
pub(crate) struct KeySet<'de>(HashSet<Cow<'de, str>>);

impl<'de> KeySet<'de> {
    /// Notes `key`; the error of a key twice when it was noted before.
    pub(crate) fn note<E: de::Error>(&mut self, key: Cow<'de, str>) -> Result<(), E> {
        if self.0.contains(&key) {
            return Err(twice(&key));
        }
        self.0.insert(key);
        Ok(())
    }

    /// Reads the keys of `map` to its end, each value skipped strictly.
    pub(crate) fn skip_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key_seed(KeySeed)? {
            self.note(key)?;
            map.next_value_seed(StrictSkip)?;
        }
        Ok(())
    }
}

/// The string at `name` of the top level of the object `text`, without
/// building the rest (each other value skipped, no key compared): for the
/// `OK` of an event that did not read. None when it is no object, has no
/// such key or another value there.
pub(crate) fn top_str(text: &str, name: &str) -> Option<String> {
    struct Top<'n>(&'n str);
    impl<'de> Visitor<'de> for Top<'_> {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("an object")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Option<String>, A::Error> {
            let mut found = None;
            while let Some(key) = map.next_key_seed(KeySeed)? {
                if key == self.0 && found.is_none() {
                    found = map.next_value_seed(StrOrSkip)?;
                } else {
                    map.next_value::<de::IgnoredAny>()?;
                }
            }
            Ok(found)
        }
    }
    struct StrOrSkip;
    impl<'de> DeserializeSeed<'de> for StrOrSkip {
        type Value = Option<String>;
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Option<String>, D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for StrOrSkip {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("JSON")
        }
        fn visit_str<E>(self, v: &str) -> Result<Option<String>, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_bool<E>(self, _: bool) -> Result<Option<String>, E> {
            Ok(None)
        }
        fn visit_i64<E>(self, _: i64) -> Result<Option<String>, E> {
            Ok(None)
        }
        fn visit_u64<E>(self, _: u64) -> Result<Option<String>, E> {
            Ok(None)
        }
        fn visit_f64<E>(self, _: f64) -> Result<Option<String>, E> {
            Ok(None)
        }
        fn visit_unit<E>(self) -> Result<Option<String>, E> {
            Ok(None)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Option<String>, A::Error> {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Option<String>, A::Error> {
            while map.next_entry::<de::IgnoredAny, de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }
    let mut d = serde_json::Deserializer::from_str(text);
    d.deserialize_map(Top(name)).ok().flatten()
}

/// A key, borrowed from the text when it has no escape.
struct KeySeed;

impl<'de> DeserializeSeed<'de> for KeySeed {
    type Value = Cow<'de, str>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Cow<'de, str>, D::Error> {
        d.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeySeed {
    type Value = Cow<'de, str>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a key")
    }
    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Cow<'de, str>, E> {
        Ok(Cow::Borrowed(v))
    }
    fn visit_str<E>(self, v: &str) -> Result<Cow<'de, str>, E> {
        Ok(Cow::Owned(v.to_string()))
    }
    fn visit_string<E>(self, v: String) -> Result<Cow<'de, str>, E> {
        Ok(Cow::Owned(v))
    }
}

/// Skips a value of any shape, still refusing a key twice inside it.
pub(crate) struct StrictSkip;

impl<'de> Deserialize<'de> for StrictSkip {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(SkipVisitor).map(|()| StrictSkip)
    }
}

impl<'de> DeserializeSeed<'de> for StrictSkip {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(SkipVisitor)
    }
}

struct SkipVisitor;

impl<'de> Visitor<'de> for SkipVisitor {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("JSON")
    }
    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }
    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_none<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element::<StrictSkip>()?.is_some() {}
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        KeySet::default().skip_map(map)
    }
}

/// Where written JSON goes: a buffer, or the hash of an id.
pub(crate) trait Sink {
    fn put(&mut self, bytes: &[u8]);
}

impl Sink for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

/// Writes `s` as a JSON string, quotes included, escaped as NIP-01 asks:
/// `"` `\` and the control characters; `\b \t \n \f \r` short, the rest
/// as `\u00xx`; nothing else (not `/`, not DEL, not what is above ASCII).
pub(crate) fn write_str<S: Sink>(out: &mut S, s: &str) {
    out.put(b"\"");
    write_str_body(out, s);
    out.put(b"\"");
}

/// The body of a JSON string, without the quotes.
pub(crate) fn write_str_body<S: Sink>(out: &mut S, s: &str) {
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            0x08 => b"\\b",
            0x09 => b"\\t",
            0x0a => b"\\n",
            0x0c => b"\\f",
            0x0d => b"\\r",
            0x00..=0x1f => {
                if start < i {
                    out.put(&bytes[start..i]);
                }
                const HEX: &[u8; 16] = b"0123456789abcdef";
                out.put(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 0xf) as usize]]);
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        if start < i {
            out.put(&bytes[start..i]);
        }
        out.put(esc);
        start = i + 1;
    }
    if start < bytes.len() {
        out.put(&bytes[start..]);
    }
}

/// Writes an unsigned integer in decimal.
pub(crate) fn write_u64<S: Sink>(out: &mut S, mut n: u64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.put(&buf[i..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn esc(s: &str) -> String {
        let mut out = Vec::new();
        write_str(&mut out, s);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn strings_are_escaped_as_serde_json_and_nip01_escape_them() {
        for s in ["", "plain", "a\"b\\c", "line\nnext\ttab\r\u{8}\u{c}", "\u{0}\u{1f}\u{7f}", "/ é 💬 \u{2028}"] {
            assert_eq!(esc(s), serde_json::to_string(s).unwrap(), "{s:?}");
        }
    }

    #[test]
    fn numbers_are_written_in_decimal() {
        for n in [0u64, 7, 10, 1_700_000_000, u64::MAX] {
            let mut out = Vec::new();
            write_u64(&mut out, n);
            assert_eq!(String::from_utf8(out).unwrap(), n.to_string());
        }
    }

    #[test]
    fn a_key_twice_is_refused_at_any_depth() {
        assert!(parse_strict(r##"["REQ","s",{"#p":["a"],"#p":["b"]}]"##).is_err());
        assert!(parse_strict(r#"["REQ","s",{"x":{"k":1,"k":2}}]"#).is_err());
        assert!(parse_strict(r#"["REQ","s",{}] x"#).is_err(), "trailing text");
        let v = parse_strict(r#"["REQ","s",{"kinds":[1059]}]"#).unwrap();
        assert_eq!(v[0], "REQ");
        let mut d = serde_json::Deserializer::from_str(r#"{"a":[{"b":1,"b":2}]}"#);
        assert!(<StrictSkip as Deserialize>::deserialize(&mut d).is_err(), "skipped values are checked too");
    }
}
