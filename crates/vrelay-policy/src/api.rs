// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The access API (vguard's api.rs, spec/vguard.md "The access API",
//! "Media access") as one function: a request in, a response out. The net
//! crate reads the request (the method, the path with its query, the
//! `Authorization` header, the body, the client's address) and writes the
//! response; the files of the members and the invites are reached through
//! [`AccessFiles`] ([`crate::files::FileAccess`] on the disk).
//!
//! - `GET  /.well-known/veydan-access/v1/info`: the mode, and whether a join is possible.
//! - `POST …/v1/join` `{"invite": "vi1.…"}`, NIP-98: the signer becomes a member.
//! - `GET  …/v1/me`, NIP-98: member, admin, mode.
//! - admins (NIP-98 by a key of `ACCESS_ADMINS`): `POST …/v1/members`,
//!   `DELETE …/v1/members/<key>`, `POST …/v1/invites`, `GET …/v1/invites`,
//!   `DELETE …/v1/invites/<id>`.
//! - `GET /_access`: nginx's `auth_request` of the media host, by the
//!   Blossom authorization of the upload: 204 or 401, no body.
//!
//! Every other answer is JSON; an error is `{"error": "<word>"}`.

use std::collections::HashMap;
use std::hash::Hash;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::Instant;

use serde::Deserialize;
use serde_json::{json, Value};
use vrelay_config::{AccessMode, Config};

use crate::access::key_hex;
use crate::invites::{self, InviteKey, Redeem, Rules};
use crate::lists::Lists;
use crate::nip98::{self, AuthError, Nip98};

/// Where the API lives under the relay's host.
pub const BASE: &str = "/.well-known/veydan-access/v1";
/// nginx's `auth_request` of the media host.
pub const MEDIA: &str = "/_access";

/// A request of the API.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    /// `GET`, `POST`, `DELETE`, …
    pub method: &'a str,
    /// The path and its query, as the client sent them: what NIP-98 signs.
    pub path_and_query: &'a str,
    /// The `Authorization` header.
    pub authorization: Option<&'a str>,
    pub body: &'a [u8],
    /// The client's address (a trusted proxy's header, else the socket's).
    pub ip: IpAddr,
}

/// A response of the API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    /// `Content-Type: application/json` when there is a body.
    pub json: Option<Vec<u8>>,
}

impl Response {
    fn json(status: u16, v: &Value) -> Response {
        Response { status, json: Some(serde_json::to_vec(v).unwrap_or_default()) }
    }

    fn ok(v: Value) -> Response {
        Response::json(200, &v)
    }

    fn error(status: u16, word: &str) -> Response {
        Response::json(status, &json!({ "error": word }))
    }

    fn empty(status: u16) -> Response {
        Response { status, json: None }
    }

    /// The body as JSON, for tests and logs.
    pub fn value(&self) -> Value {
        self.json.as_deref().and_then(|b| serde_json::from_slice(b).ok()).unwrap_or(Value::Null)
    }
}

/// The files of `ACCESS_MEMBERS_FILE` and `ACCESS_INVITES_FILE`.
pub trait AccessFiles {
    /// Held across a read-modify-write of the files.
    type Lock;
    /// The exclusive lock of `access.lock` beside the members file, shared
    /// with `vrelay access` (access_lock.rs).
    fn lock(&self) -> Result<Self::Lock, String>;
    /// The text of the invites; None when there is no file.
    fn invites(&self) -> Result<Option<Vec<u8>>, String>;
    /// The invites written anew (a temporary file renamed over the old).
    fn save_invites(&self, text: &[u8]) -> Result<(), String>;
    /// The members as the file has them now, 64 lowercase hex.
    fn members(&self) -> Vec<String>;
    /// `key` appended to the members file.
    fn add_member(&self, key: &str) -> Result<(), String>;
    /// The members file written anew with `keys`.
    fn set_members(&self, keys: &[String]) -> Result<(), String>;
    /// The files changed: the members of [`Lists`] are read again.
    fn changed(&self);
}

/// What one key (an address, a signer) did in the minute that runs.
#[derive(Debug)]
struct Counts<K> {
    per: HashMap<K, (Instant, u32)>,
}

impl<K> Default for Counts<K> {
    fn default() -> Self {
        Counts { per: HashMap::new() }
    }
}

/// Whether a minute has passed between `since` and `at`.
fn a_minute_on(since: Instant, at: Instant) -> bool {
    // The unit of the `_PER_MIN` settings.
    at.saturating_duration_since(since).as_secs() >= 60
}

impl<K: Hash + Eq + Clone> Counts<K> {
    /// One more of `key` at `at`, within `per_min` a minute and `max_keys`
    /// counted at once. `strict`: when full, nobody is let in, even a key
    /// counted already (vguard's Joins; its AuthLimits let those in).
    fn allow(&mut self, key: &K, at: Instant, per_min: u32, max_keys: usize, strict: bool) -> bool {
        if self.per.len() >= max_keys {
            self.per.retain(|_, (since, _)| !a_minute_on(*since, at));
            if self.per.len() >= max_keys && (strict || !self.per.contains_key(key)) {
                return false;
            }
        }
        let (since, n) = self.per.entry(key.clone()).or_insert((at, 0));
        if a_minute_on(*since, at) {
            *since = at;
            *n = 0;
        }
        *n += 1;
        *n <= per_min
    }
}

/// The rates of the API, as `access` sets them.
#[derive(Debug, Clone, Copy)]
struct Rates {
    joins_per_min: u32,
    auth_per_min: u32,
    max_addresses: usize,
    body_bytes: usize,
}

#[derive(Debug, Default)]
struct Limits {
    joins: Counts<IpAddr>,
    auth_ip: Counts<IpAddr>,
    auth_key: Counts<String>,
}

/// The API of a server. One for the process; [`Api::handle`] takes `&self`.
pub struct Api {
    mode: AccessMode,
    /// None on an open server: nothing to invite to.
    key: Option<InviteKey>,
    rules: Rules,
    nip98: Nip98,
    rates: Rates,
    limits: Mutex<Limits>,
    /// `ACCESS_API_MAX_HEADER_BYTES`, for `/_access`.
    max_header: usize,
}

/// A refusal: its status and its word.
struct Refuse(u16, &'static str);

impl From<Refuse> for Response {
    fn from(r: Refuse) -> Response {
        Response::error(r.0, r.1)
    }
}

fn auth_failed(e: AuthError) -> Refuse {
    match e {
        AuthError::Busy => Refuse(429, "busy"),
        _ => Refuse(401, "auth_invalid"),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinBody {
    invite: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberBody {
    pubkey: String,
}

/// The defaults of a new invite are the API's own words (spec/vguard.md:
/// `{"uses":1,"days":7,"label":"…"}`, each optional, these the defaults).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InviteBody {
    #[serde(default = "one")]
    uses: u32,
    #[serde(default = "seven")]
    days: u32,
    #[serde(default)]
    label: String,
}

fn one() -> u32 {
    invites::NEW_DEFAULT.0
}

fn seven() -> u32 {
    invites::NEW_DEFAULT.1
}

/// A body of JSON, or an empty one as `{}`.
fn body_of<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, Refuse> {
    let body = if body.is_empty() { b"{}".as_slice() } else { body };
    serde_json::from_slice(body).map_err(|_| Refuse(400, "bad_request"))
}

/// What a path names.
enum Route<'a> {
    Info,
    Join,
    Me,
    Members,
    Member(&'a str),
    Invites,
    Invite(&'a str),
    Media,
}

impl Route<'_> {
    fn of(path: &str) -> Option<Route<'_>> {
        if path == MEDIA {
            return Some(Route::Media);
        }
        let rest = path.strip_prefix(BASE)?.strip_prefix('/')?;
        let one = |s: &str| !s.is_empty() && !s.contains('/');
        Some(match rest {
            "info" => Route::Info,
            "join" => Route::Join,
            "me" => Route::Me,
            "members" => Route::Members,
            "invites" => Route::Invites,
            r => match (r.strip_prefix("members/"), r.strip_prefix("invites/")) {
                (Some(k), _) if one(k) => Route::Member(k),
                (_, Some(i)) if one(i) => Route::Invite(i),
                _ => return None,
            },
        })
    }

    /// Whether the route takes `method` (axum's routes of api.rs:234-246).
    fn takes(&self, method: &str) -> bool {
        match self {
            Route::Info | Route::Me | Route::Media => method == "GET",
            Route::Join | Route::Members => method == "POST",
            Route::Invites => method == "POST" || method == "GET",
            Route::Member(_) | Route::Invite(_) => method == "DELETE",
        }
    }
}

impl Api {
    /// The API of the settings: on a server that is not open the key of
    /// the invites must be there.
    pub fn new(c: &Config) -> Result<Api, String> {
        let a = &c.access;
        let key = match (a.mode, &a.secret) {
            (AccessMode::Open, _) => None,
            (_, Some(s)) => Some(InviteKey::new(s.expose().as_bytes())),
            (_, None) => return Err("VRELAY_ACCESS_SECRET_FILE is needed unless the mode is open".into()),
        };
        Ok(Api {
            mode: a.mode,
            key,
            rules: Rules::from_config(c),
            nip98: Nip98::from_config(c),
            rates: Rates { joins_per_min: a.joins_per_min, auth_per_min: a.api_auth_per_min, max_addresses: a.api_max_addresses, body_bytes: a.api_body_bytes },
            limits: Mutex::default(),
            max_header: a.api_max_header_bytes,
        })
    }

    /// The largest body taken; a larger one is answered 413 before it is
    /// read whole (axum's DefaultBodyLimit in vguard).
    pub fn body_limit(&self) -> usize {
        self.rates.body_bytes
    }

    fn is_open(&self) -> bool {
        self.mode == AccessMode::Open
    }

    /// A request of the API at `now` (unix seconds) and `at`; `random`
    /// gives the 8 bytes of a new invite's id.
    pub fn handle<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, now: u64, at: Instant, random: &mut dyn FnMut() -> [u8; 8]) -> Response {
        let path = req.path_and_query.split('?').next().unwrap_or_default();
        let Some(route) = Route::of(path) else {
            return Response::empty(404);
        };
        if !route.takes(req.method) {
            return Response::empty(405);
        }
        if req.body.len() > self.rates.body_bytes {
            return Response::empty(413);
        }
        let done = match route {
            Route::Info => Ok(self.info()),
            Route::Join => self.join(req, lists, files, now, at),
            Route::Me => self.me(req, lists, now, at),
            Route::Members => self.add_member(req, lists, files, now, at),
            Route::Member(key) => self.remove_member(req, lists, files, key, now, at),
            Route::Invites if req.method == "GET" => self.list_invites(req, lists, files, now, at),
            Route::Invites => self.create_invite(req, lists, files, now, at, random),
            Route::Invite(id) => self.revoke_invite(req, lists, files, id, now, at),
            Route::Media => Ok(self.media(req, lists, now)),
        };
        done.unwrap_or_else(Response::from)
    }

    fn verified(&self, req: &Request<'_>, now: u64) -> Result<nip98::Verified, Refuse> {
        self.nip98.verify(req.authorization, req.method, req.path_and_query, req.body, now).map_err(auth_failed)
    }

    /// The signed requests of an address, taken before the signature is
    /// checked (a bad one spends its turn, not a check of a signature
    /// beyond the rate; the third security review), and of its key after:
    /// both budgets apply, so a stream of new keys from one address cannot
    /// fill the replay set.
    fn limited_addr(&self, ip: IpAddr, at: Instant) -> Result<(), Refuse> {
        let r = self.rates;
        let ok = self.limits.lock().unwrap_or_else(|e| e.into_inner()).auth_ip.allow(&ip, at, r.auth_per_min, r.max_addresses, false);
        ok.then_some(()).ok_or(Refuse(429, "rate_limited"))
    }

    /// The signed requests of a key ([`Self::limited_addr`]).
    fn limited_key(&self, key: &str, at: Instant) -> Result<(), Refuse> {
        let r = self.rates;
        let ok = self.limits.lock().unwrap_or_else(|e| e.into_inner()).auth_key.allow(&key.to_string(), at, r.auth_per_min, r.max_addresses, false);
        ok.then_some(()).ok_or(Refuse(429, "rate_limited"))
    }

    /// An admin's request: the mode is not open, the signer is an admin
    /// (api.rs:211-223).
    fn admin(&self, req: &Request<'_>, lists: &Lists, now: u64, at: Instant) -> Result<&InviteKey, Refuse> {
        let Some(key) = self.key.as_ref().filter(|_| !self.is_open()) else {
            return Err(Refuse(403, "mode_open"));
        };
        self.limited_addr(req.ip, at)?;
        let verified = self.verified(req, now)?;
        self.limited_key(&verified.pubkey, at)?;
        if !lists.is_admin(&verified.pubkey) {
            return Err(Refuse(403, "not_admin"));
        }
        self.nip98.remember(verified.event, at).map_err(auth_failed)?;
        Ok(key)
    }

    fn info(&self) -> Response {
        Response::ok(json!({ "v": 1, "mode": self.mode.as_str(), "invite": !self.is_open(), "join": format!("{BASE}/join") }))
    }

    /// api.rs:263-325.
    fn join<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, now: u64, at: Instant) -> Result<Response, Refuse> {
        let Some(key) = self.key.as_ref().filter(|_| !self.is_open()) else {
            return Err(Refuse(403, "mode_open"));
        };
        let r = self.rates;
        if !self.limits.lock().unwrap_or_else(|e| e.into_inner()).joins.allow(&req.ip, at, r.joins_per_min, r.max_addresses, true) {
            return Err(Refuse(429, "rate_limited"));
        }
        let verified = self.verified(req, now)?;
        let asked: JoinBody = body_of(req.body)?;
        let _lock = files.lock().map_err(|_| Refuse(500, "internal"))?;
        let members = files.members();
        // A member already: nothing to use up.
        if lists.is_admin(&verified.pubkey) || members.contains(&verified.pubkey) {
            self.nip98.remember(verified.event, at).map_err(auth_failed)?;
            return Ok(Response::ok(json!({ "member": true })));
        }
        let read = || invites::parse(files.invites()?.as_deref());
        let reserve = || self.nip98.remember(verified.event, at);
        let (_, list) = match invites::redeem(key, &asked.invite, now, read, reserve) {
            Ok(v) => v,
            Err(Redeem::Io(_)) => return Err(Refuse(500, "internal")),
            Err(Redeem::Auth(e)) => return Err(auth_failed(e)),
            Err(r) => return Err(Refuse(401, r.word())),
        };
        files.save_invites(&invites::render(&list, now, self.rules.keep_secs)).map_err(|_| Refuse(500, "internal"))?;
        files.add_member(&verified.pubkey).map_err(|_| Refuse(500, "internal"))?;
        files.changed();
        Ok(Response::ok(json!({ "member": true })))
    }

    /// api.rs:327-340.
    fn me(&self, req: &Request<'_>, lists: &Lists, now: u64, at: Instant) -> Result<Response, Refuse> {
        self.limited_addr(req.ip, at)?;
        let verified = self.verified(req, now)?;
        self.limited_key(&verified.pubkey, at)?;
        self.nip98.remember(verified.event, at).map_err(auth_failed)?;
        Ok(Response::ok(json!({
            "member": self.is_open() || lists.admits(&verified.pubkey),
            "admin": lists.is_admin(&verified.pubkey),
            "mode": self.mode.as_str(),
        })))
    }

    /// api.rs:342-371.
    fn add_member<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, now: u64, at: Instant) -> Result<Response, Refuse> {
        self.admin(req, lists, now, at)?;
        let asked: MemberBody = body_of(req.body)?;
        let key = key_hex(&asked.pubkey).ok_or(Refuse(400, "bad_key"))?;
        let _lock = files.lock().map_err(|_| Refuse(500, "internal"))?;
        if !files.members().contains(&key) {
            files.add_member(&key).map_err(|_| Refuse(500, "internal"))?;
        }
        files.changed();
        Ok(Response::ok(json!({ "pubkey": key, "member": true })))
    }

    /// api.rs:373-406.
    fn remove_member<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, key: &str, now: u64, at: Instant) -> Result<Response, Refuse> {
        self.admin(req, lists, now, at)?;
        let key = key_hex(key).ok_or(Refuse(400, "bad_key"))?;
        let _lock = files.lock().map_err(|_| Refuse(500, "internal"))?;
        let members = files.members();
        if members.contains(&key) {
            let rest: Vec<String> = members.into_iter().filter(|k| *k != key).collect();
            files.set_members(&rest).map_err(|_| Refuse(500, "internal"))?;
        }
        files.changed();
        Ok(Response::ok(json!({ "pubkey": key, "member": false })))
    }

    /// api.rs:408-427, invites.rs:193-214.
    fn create_invite<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, now: u64, at: Instant, random: &mut dyn FnMut() -> [u8; 8]) -> Result<Response, Refuse> {
        let key = self.admin(req, lists, now, at)?;
        let asked: InviteBody = body_of(req.body)?;
        if let Err(why) = invites::check_new(&self.rules, asked.uses, asked.days, &asked.label) {
            return Ok(Response::json(400, &json!({ "error": "bad_request", "why": why })));
        }
        let internal = |_| Refuse(500, "internal");
        let _lock = files.lock().map_err(internal)?;
        let mut list = files.invites().and_then(|t| invites::parse(t.as_deref())).map_err(internal)?;
        let invite = invites::create(&mut list, &self.rules, asked.uses, asked.days, &asked.label, now, &mut *random).map_err(internal)?;
        files.save_invites(&invites::render(&list, now, self.rules.keep_secs)).map_err(internal)?;
        Ok(Response::ok(json!({ "code": key.code_of(&invite.id), "id": invite.id, "expires_at": invite.expires_at })))
    }

    /// api.rs:429-441.
    fn list_invites<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, now: u64, at: Instant) -> Result<Response, Refuse> {
        self.admin(req, lists, now, at)?;
        let list = files.invites().and_then(|t| invites::parse(t.as_deref())).map_err(|_| Refuse(500, "internal"))?;
        Ok(Response { status: 200, json: Some(serde_json::to_vec(&list).unwrap_or_default()) })
    }

    /// api.rs:443-463, invites.rs:216-229.
    fn revoke_invite<F: AccessFiles>(&self, req: &Request<'_>, lists: &Lists, files: &F, id: &str, now: u64, at: Instant) -> Result<Response, Refuse> {
        self.admin(req, lists, now, at)?;
        let internal = |_| Refuse(500, "internal");
        let _lock = files.lock().map_err(internal)?;
        let mut list = files.invites().and_then(|t| invites::parse(t.as_deref())).map_err(internal)?;
        if !invites::revoke(&mut list, id) {
            return Err(Refuse(404, "not_found"));
        }
        files.save_invites(&invites::render(&list, now, self.rules.keep_secs)).map_err(internal)?;
        Ok(Response::ok(json!({ "revoked": id })))
    }

    /// 204 for an upload signed by a member or an admin, 401 for anything
    /// else; no body (api.rs:465-473).
    fn media(&self, req: &Request<'_>, lists: &Lists, now: u64) -> Response {
        match nip98::blossom_signer(req.authorization, now, self.max_header) {
            Ok(key) if self.is_open() || lists.admits(&key) => Response::empty(204),
            _ => Response::empty(401),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nip98::tests::{header, signed, BASE as URL};
    use crate::nip98::KIND_BLOSSOM_AUTH;
    use nostr::prelude::{Keys, ToBech32};
    use std::cell::RefCell;
    use std::time::Duration;

    const NOW: u64 = 1_800_000_000;

    /// The files in memory.
    #[derive(Default)]
    struct Mem {
        invites: RefCell<Option<Vec<u8>>>,
        members: RefCell<Vec<String>>,
        changed: RefCell<u32>,
        broken: bool,
    }

    impl AccessFiles for Mem {
        type Lock = ();
        fn lock(&self) -> Result<(), String> {
            if self.broken {
                Err("no lock".into())
            } else {
                Ok(())
            }
        }
        fn invites(&self) -> Result<Option<Vec<u8>>, String> {
            Ok(self.invites.borrow().clone())
        }
        fn save_invites(&self, text: &[u8]) -> Result<(), String> {
            *self.invites.borrow_mut() = Some(text.to_vec());
            Ok(())
        }
        fn members(&self) -> Vec<String> {
            self.members.borrow().clone()
        }
        fn add_member(&self, key: &str) -> Result<(), String> {
            self.members.borrow_mut().push(key.to_string());
            Ok(())
        }
        fn set_members(&self, keys: &[String]) -> Result<(), String> {
            *self.members.borrow_mut() = keys.to_vec();
            Ok(())
        }
        fn changed(&self) {
            *self.changed.borrow_mut() += 1;
        }
    }

    fn config(mode: &str, admins: &[String]) -> Config {
        let admins = admins.join(",");
        let vars = [
            ("VRELAY_ENV_FILE", "/nonexistent/vrelay.env".to_string()),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.example.org".into()),
            ("VRELAY_GATE_REQUIRE_KEY", "no".into()),
            ("VRELAY_ACCESS_MODE", mode.into()),
            ("VRELAY_ACCESS_MEMBERS_FILE", "/nonexistent/members.txt".into()),
            ("VRELAY_ACCESS_INVITES_FILE", "/nonexistent/invites.json".into()),
            ("VRELAY_ACCESS_PUBLIC_URL", URL.into()),
            ("VRELAY_ACCESS_ADMINS", admins),
        ];
        let secret = (mode != "open").then(secret_file);
        let mut c = Config::load_from(vars.iter().cloned().chain(secret.clone().map(|s| ("VRELAY_ACCESS_SECRET_FILE", s)))).unwrap();
        if let Some(s) = secret {
            let _ = std::fs::remove_file(s);
        }
        // The members are the test's own.
        c.access.members_file = None;
        c
    }

    fn secret_file() -> String {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!("vrelay-policy-api-secret-{}-{n}", std::process::id()));
        std::fs::write(&p, [b'k'; 32]).unwrap();
        p.display().to_string()
    }

    struct World {
        api: Api,
        lists: Lists,
        files: Mem,
        admin: Keys,
        at: Instant,
        /// Each signed request a second of its own, so no two are one event.
        tick: std::cell::Cell<u64>,
    }

    impl World {
        fn new(mode: &str) -> World {
            let admin = Keys::generate();
            let c = config(mode, &[admin.public_key().to_hex()]);
            let lists = Lists::fixed(&[], &[], &[], &[&admin.public_key().to_hex()]);
            World { api: Api::new(&c).unwrap(), lists, files: Mem::default(), admin, at: Instant::now(), tick: Default::default() }
        }

        fn call(&self, keys: Option<&Keys>, method: &str, path: &str, body: &[u8], ip: &str) -> Response {
            self.tick.set(self.tick.get() + 1);
            let at = NOW - 30 + self.tick.get() % 60;
            let auth = keys.map(|k| signed(k, &format!("{URL}{path}"), method, body, at));
            let req = Request { method, path_and_query: path, authorization: auth.as_deref(), body, ip: ip.parse().unwrap() };
            let mut n = 0u8;
            let mut random = move || {
                n += 1;
                [n; 8]
            };
            self.api.handle(&req, &self.lists, &self.files, NOW, self.at, &mut random)
        }

        fn ask(&self, keys: &Keys, method: &str, path: &str, body: &str) -> (u16, Value) {
            let r = self.call(Some(keys), method, path, body.as_bytes(), "198.51.100.7");
            (r.status, r.value())
        }
    }

    fn p(rest: &str) -> String {
        format!("{BASE}/{rest}")
    }

    #[test]
    fn info_says_the_mode() {
        let w = World::new("team");
        let r = w.call(None, "GET", &p("info"), b"", "198.51.100.1");
        assert_eq!((r.status, r.value()), (200, json!({"v": 1, "mode": "team", "invite": true, "join": "/.well-known/veydan-access/v1/join"})));
        let open = World::new("open");
        assert_eq!(open.call(None, "GET", &p("info"), b"", "198.51.100.1").value()["invite"], false);
        assert_eq!(w.call(None, "GET", &p("nope"), b"", "198.51.100.1").status, 404);
        assert_eq!(w.call(None, "POST", &p("info"), b"", "198.51.100.1").status, 405);
        assert_eq!(w.call(None, "GET", "/elsewhere", b"", "198.51.100.1").status, 404);
        assert_eq!(w.call(None, "POST", &p("join"), &[b' '; 16 * 1024 + 1], "198.51.100.1").status, 413);
    }

    /// proxy.rs:1132-1192, spec/vguard.md: a join by an invite, then the key
    /// is a member.
    #[test]
    fn a_join_with_an_invite() {
        let w = World::new("team");
        let (status, made) = w.ask(&w.admin, "POST", &p("invites"), r#"{"uses":1,"days":7,"label":"designers"}"#);
        assert_eq!(status, 200, "{made}");
        let code = made["code"].as_str().unwrap().to_string();
        assert!(code.starts_with("vi1.") && made["id"].as_str().unwrap().len() == 16);
        assert_eq!(made["expires_at"], NOW + 7 * 86_400);
        let joiner = Keys::generate();
        let body = format!(r#"{{"invite":"{code}"}}"#);
        assert_eq!(w.ask(&joiner, "POST", &p("join"), &body), (200, json!({"member": true})));
        assert_eq!(w.files.members(), [joiner.public_key().to_hex()]);
        assert_eq!(*w.files.changed.borrow(), 1);
        // Used up: a second key is told so; the first is a member already.
        assert_eq!(w.ask(&Keys::generate(), "POST", &p("join"), &body), (401, json!({"error": "invite_used"})));
        assert_eq!(w.ask(&joiner, "POST", &p("join"), &body), (200, json!({"member": true})), "a member already: nothing to use up");
        // The rest of the words.
        assert_eq!(w.ask(&Keys::generate(), "POST", &p("join"), r#"{"invite":"vi1.0000000000000000.0000000000000000"}"#), (401, json!({"error": "invite_invalid"})));
        assert_eq!(w.ask(&Keys::generate(), "POST", &p("join"), r#"{"code":"x"}"#), (400, json!({"error": "bad_request"})));
        assert_eq!(w.call(None, "POST", &p("join"), body.as_bytes(), "198.51.100.8").value(), json!({"error": "auth_invalid"}));
        // The same signed request twice: once. A used-up code takes no
        // replay slot, so a new one of two uses.
        let (_, two) = w.ask(&w.admin, "POST", &p("invites"), r#"{"uses":2}"#);
        let body = format!(r#"{{"invite":"{}"}}"#, two["code"].as_str().unwrap());
        let fresh = Keys::generate();
        let auth = signed(&fresh, &format!("{URL}{}", p("join")), "POST", body.as_bytes(), NOW);
        let req = Request { method: "POST", path_and_query: &p("join"), authorization: Some(&auth), body: body.as_bytes(), ip: "198.51.100.9".parse().unwrap() };
        let mut r = || [9u8; 8];
        assert_eq!(w.api.handle(&req, &w.lists, &w.files, NOW, w.at, &mut r).value(), json!({"member": true}));
        assert_eq!(w.api.handle(&req, &w.lists, &w.files, NOW, w.at, &mut r).value(), json!({"error": "auth_invalid"}), "the replay");
        // An open server: nothing to join.
        let open = World::new("open");
        assert_eq!(open.ask(&joiner, "POST", &p("join"), &body), (403, json!({"error": "mode_open"})));
    }

    /// proxy.rs:1008-1021: invalid joins of fresh keys take no replay slot,
    /// and ten joins a minute from one address.
    #[test]
    fn joins_are_limited_by_address() {
        let w = World::new("team");
        let bad = r#"{"invite":"vi1.0000000000000000.0000000000000000"}"#;
        for _ in 0..10 {
            assert_eq!(w.call(Some(&Keys::generate()), "POST", &p("join"), bad.as_bytes(), "198.51.100.1").value(), json!({"error": "invite_invalid"}));
        }
        assert_eq!(w.call(Some(&Keys::generate()), "POST", &p("join"), bad.as_bytes(), "198.51.100.1").value(), json!({"error": "rate_limited"}));
        assert_eq!(w.call(Some(&Keys::generate()), "POST", &p("join"), bad.as_bytes(), "198.51.100.2").status, 401, "another address");
        assert_eq!(w.api.nip98.remembered(), 0, "no replay slot taken");
        let mut c = Counts::default();
        let (a, t) = ("198.51.100.1".parse::<IpAddr>().unwrap(), Instant::now());
        for _ in 0..10 {
            assert!(c.allow(&a, t, 10, 100, true));
        }
        assert!(!c.allow(&a, t, 10, 100, true));
        assert!(c.allow(&a, t + Duration::from_secs(60), 10, 100, true), "the next minute");
    }

    /// The third security review: the rate of an address is taken before
    /// the NIP-98 signature is checked, so requests that fail the check
    /// spend it too, and a flood of them is refused 429 unchecked.
    #[test]
    fn a_signature_that_fails_spends_the_rate_of_its_address() {
        let w = World::new("team");
        for _ in 0..60 {
            assert_eq!(w.call(None, "GET", &p("me"), b"", "198.51.100.8").status, 401, "no signature");
        }
        assert_eq!(w.call(None, "GET", &p("me"), b"", "198.51.100.8").value(), json!({"error": "rate_limited"}), "checked no more");
        let good = w.call(Some(&Keys::generate()), "GET", &p("me"), b"", "198.51.100.8");
        assert_eq!((good.status, good.value()), (429, json!({"error": "rate_limited"})), "the budget is spent");
    }

    /// api.rs:492-510, proxy.rs:1023-1051: me and the admin's requests are
    /// limited by address and by key.
    #[test]
    fn me_and_admin_requests_are_limited_by_address_and_key() {
        let w = World::new("team");
        let k = Keys::generate();
        assert_eq!(w.ask(&k, "GET", &p("me"), ""), (200, json!({"member": false, "admin": false, "mode": "team"})));
        assert_eq!(w.ask(&w.admin, "GET", &p("me"), ""), (200, json!({"member": true, "admin": true, "mode": "team"})));
        for _ in 0..58 {
            assert_eq!(w.ask(&Keys::generate(), "GET", &p("me"), "").0, 200);
        }
        assert_eq!(w.ask(&Keys::generate(), "GET", &p("me"), ""), (429, json!({"error": "rate_limited"})));
        assert_eq!(w.call(Some(&Keys::generate()), "GET", &p("me"), b"", "198.51.100.99").status, 200, "another address");
        let mut by_key = Counts::<String>::default();
        let t = Instant::now();
        for _ in 0..60 {
            assert!(by_key.allow(&"same-key".to_string(), t, 60, 100, false));
        }
        assert!(!by_key.allow(&"same-key".to_string(), t, 60, 100, false));
        // A full table lets in who it counts already, not a new one.
        let mut full = Counts::<u8>::default();
        assert!(full.allow(&1, t, 60, 1, false) && full.allow(&1, t, 60, 1, false) && !full.allow(&2, t, 60, 1, false));
        let open = World::new("open");
        assert_eq!(open.ask(&k, "GET", &p("me"), ""), (200, json!({"member": true, "admin": false, "mode": "open"})));
    }

    /// proxy.rs:1223-1285: the admin endpoints need an admin key.
    #[test]
    fn admin_endpoints_need_an_admin_key() {
        let w = World::new("team");
        let stranger = Keys::generate();
        for (method, path, body) in [("POST", p("invites"), "{}"), ("GET", p("invites"), ""), ("POST", p("members"), "{}"), ("DELETE", p("invites/0123456789abcdef"), "")] {
            assert_eq!(w.ask(&stranger, method, &path, body), (403, json!({"error": "not_admin"})), "{method} {path}");
            assert_eq!(w.call(None, method, &path, body.as_bytes(), "198.51.100.3").value(), json!({"error": "auth_invalid"}));
        }
        let open = World::new("open");
        assert_eq!(open.ask(&open.admin, "GET", &p("invites"), ""), (403, json!({"error": "mode_open"})));
        // Members by an admin, as npub or hex.
        let m = Keys::generate();
        let npub = m.public_key().to_bech32().unwrap();
        let hex = m.public_key().to_hex();
        assert_eq!(w.ask(&w.admin, "POST", &p("members"), &format!(r#"{{"pubkey":"{npub}"}}"#)), (200, json!({"pubkey": hex, "member": true})));
        assert_eq!(w.ask(&w.admin, "POST", &p("members"), &format!(r#"{{"pubkey":"{hex}"}}"#)).0, 200);
        assert_eq!(w.files.members(), std::slice::from_ref(&hex), "not twice");
        assert_eq!(w.ask(&w.admin, "POST", &p("members"), r#"{"pubkey":"nope"}"#), (400, json!({"error": "bad_key"})));
        assert_eq!(w.ask(&w.admin, "DELETE", &p(&format!("members/{npub}")), ""), (200, json!({"pubkey": hex, "member": false})));
        assert!(w.files.members().is_empty());
        assert_eq!(w.ask(&w.admin, "DELETE", &p("members/nope"), ""), (400, json!({"error": "bad_key"})));
        // Invites: made with the defaults, listed, revoked.
        let (status, made) = w.ask(&w.admin, "POST", &p("invites"), "");
        assert_eq!(status, 200);
        assert_eq!(made["expires_at"], NOW + 7 * 86_400, "seven days by default");
        let (_, list) = w.ask(&w.admin, "GET", &p("invites"), "");
        assert_eq!(list, json!([{"id": made["id"], "label": "", "uses_left": 1, "expires_at": made["expires_at"], "created_at": NOW}]));
        assert_eq!(w.ask(&w.admin, "POST", &p("invites"), r#"{"uses":0}"#), (400, json!({"error": "bad_request", "why": "uses: 1 to 10000"})));
        assert_eq!(w.ask(&w.admin, "POST", &p("invites"), r#"{"uses":1,"extra":1}"#), (400, json!({"error": "bad_request"})));
        let id = made["id"].as_str().unwrap();
        assert_eq!(w.ask(&w.admin, "DELETE", &p(&format!("invites/{id}")), ""), (200, json!({"revoked": id})));
        assert_eq!(w.ask(&w.admin, "DELETE", &p(&format!("invites/{id}")), ""), (404, json!({"error": "not_found"})));
        // A lock that cannot be taken.
        let broken = World { files: Mem { broken: true, ..Mem::default() }, ..World::new("team") };
        assert_eq!(broken.ask(&broken.admin, "POST", &p("invites"), ""), (500, json!({"error": "internal"})));
    }

    /// proxy.rs:1205-1221, api.rs:465-473.
    #[test]
    fn media_access_takes_a_member_upload() {
        let mut w = World::new("channel");
        let member = Keys::generate();
        w.lists = Lists::fixed(&[], &[], &[&member.public_key().to_hex()], &[]);
        let upload = |k: &Keys, until: u64| header(k, KIND_BLOSSOM_AUTH, &[("t", "upload".into()), ("expiration", until.to_string())], NOW);
        let media = |w: &World, auth: Option<String>| {
            let req = Request { method: "GET", path_and_query: MEDIA, authorization: auth.as_deref(), body: b"", ip: "198.51.100.4".parse().unwrap() };
            w.api.handle(&req, &w.lists, &w.files, NOW, w.at, &mut || [0; 8])
        };
        assert_eq!(media(&w, Some(upload(&member, NOW + 60))), Response { status: 204, json: None });
        assert_eq!(media(&w, Some(upload(&member, NOW + 60))).status, 204, "used again");
        assert_eq!(media(&w, Some(upload(&Keys::generate(), NOW + 60))).status, 401);
        assert_eq!(media(&w, Some(upload(&member, NOW))).status, 401, "expired");
        assert_eq!(media(&w, None), Response { status: 401, json: None });
        let open = World::new("open");
        assert_eq!(media(&open, Some(upload(&Keys::generate(), NOW + 60))).status, 204);
    }
}
