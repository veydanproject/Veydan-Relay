// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The gate: the key of a connection, from the
//! query (`?key=`, `gate.key_param`) or the header (`X-API-Key`,
//! `gate.key_header`), as nginx's 10-keys.conf compared them:
//!
//! - the peer key in either: a peer;
//! - else the app key in either: a client;
//! - else, where a key is required (`gate.require_key`: `auto` is yes but
//!   on a channel server), HTTP 401 and nothing more; where none is, a
//!   client.
//!
//! The value of the query is taken as sent, not decoded (nginx's
//! `$arg_key`). Both sides are hashed (SHA-256) and the hashes compared in
//! constant time, so neither the key nor its length shows in the time.

use vrelay_config::{AccessMode, Config, KeyRule, Secret};

use crate::handler::Role;

/// Whether a connection must carry one of the keys.
pub(crate) fn key_required(c: &Config) -> bool {
    match c.gate.require_key {
        KeyRule::Yes => true,
        KeyRule::No => false,
        KeyRule::Auto => c.access.mode != AccessMode::Channel,
    }
}

/// The first value of the parameter `name` in a query, as sent.
pub(crate) fn query_param<'q>(query: &'q str, name: &str) -> Option<&'q str> {
    if name.is_empty() {
        return None;
    }
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (k == name).then_some(v)
    })
}

fn digest(s: &str) -> ring::digest::Digest {
    ring::digest::digest(&ring::digest::SHA256, s.as_bytes())
}

/// Equal, in a time that does not depend on where they differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

fn matches(given: &[ring::digest::Digest], key: Option<&Secret>) -> bool {
    let Some(key) = key else { return false };
    let want = digest(key.expose());
    // Every given value is compared, so that which matched does not show.
    given.iter().fold(false, |hit, g| same(g.as_ref(), want.as_ref()) | hit)
}

/// The role of a connection that carries `query` and `header`; `None`:
/// refused.
pub(crate) fn role(c: &Config, query: Option<&str>, header: Option<&str>) -> Option<Role> {
    let given: Vec<_> = [query.and_then(|q| query_param(q, &c.gate.key_param)), header].into_iter().flatten().map(digest).collect();
    if matches(&given, c.gate.peer_key.as_ref()) {
        return Some(Role::Peer);
    }
    if matches(&given, c.gate.app_key.as_ref()) {
        return Some(Role::Client);
    }
    (!key_required(c)).then_some(Role::Client)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_parameter_as_sent() {
        assert_eq!(query_param("key=a%20b&x=1", "key"), Some("a%20b"));
        assert_eq!(query_param("x=1&key=2&key=3", "key"), Some("2"));
        assert_eq!(query_param("keyx=1&key", "key"), Some(""));
        assert_eq!(query_param("x=1", "key"), None);
        assert_eq!(query_param("key=1", ""), None);
    }

    #[test]
    fn equal_in_constant_time() {
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd"));
        assert!(!same(b"abc", b"ab"));
    }
}
