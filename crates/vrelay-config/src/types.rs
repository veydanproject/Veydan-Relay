// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The types of the table: how a value reads from its text, how it is
//! shown again, and the number its range is checked on.
//!
//! A type here is a marker (`Secs`, `List<Addr>`); the field of the
//! section has its [`Type::Out`] (`Duration`, `Vec<SocketAddr>`).

use std::fmt;
use std::marker::PhantomData;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Seconds in a day: the unit of [`Days`].
const DAY_SECS: u64 = 24 * 60 * 60;
/// The longest identifier Cassandra takes for a keyspace.
const MAX_IDENT: usize = 48;
/// The bytes of a key of Nostr.
const KEY_BYTES: usize = 32;

/// How a parameter reads and shows.
pub trait Type {
    /// What the field of the section holds.
    type Out: Clone + PartialEq + fmt::Debug + Send + Sync + 'static;
    /// Read from the file named by `<NAME>_FILE`, never from `<NAME>`.
    const SECRET: bool = false;
    /// The end of the variable's name, the unit: `_SECS`, `_BYTES`.
    const SUFFIX: &'static str = "";
    /// What the reference calls it.
    fn name() -> String;
    /// The value of `text`; an error says why not, without the text.
    fn parse(text: &str) -> Result<Self::Out, String>;
    /// The text of `value`, as it would be written.
    fn show(value: &Self::Out) -> String;
    /// The number the range of the table is checked on, in the unit of
    /// the name; `None`: the type has no range.
    fn measure(_value: &Self::Out) -> Option<u64> {
        None
    }
}

fn whole(text: &str) -> Result<u64, String> {
    let t = text.trim();
    if t.is_empty() || !t.bytes().all(|b| b.is_ascii_digit()) {
        return Err("not a whole number".into());
    }
    t.parse::<u64>().map_err(|_| "too large".into())
}

fn whole_as<T: TryFrom<u64>>(text: &str) -> Result<T, String> {
    T::try_from(whole(text)?).map_err(|_| "too large".into())
}

fn measure_of<T: Copy + TryInto<u64>>(v: T) -> Option<u64> {
    v.try_into().ok()
}

macro_rules! number {
    ($(#[doc = $d:literal])+ $name:ident, $out:ty, $what:literal, $suffix:literal) => {
        $(#[doc = $d])+
        pub struct $name;
        impl Type for $name {
            type Out = $out;
            const SUFFIX: &'static str = $suffix;
            fn name() -> String {
                $what.into()
            }
            fn parse(text: &str) -> Result<$out, String> {
                whole_as::<$out>(text)
            }
            fn show(value: &$out) -> String {
                value.to_string()
            }
            fn measure(value: &$out) -> Option<u64> {
                measure_of(*value)
            }
        }
    };
}

number!(/// A size, `usize`.
    Bytes, usize, "bytes", "_BYTES");
number!(/// A size that may pass 4 GiB, `u64`.
    Bytes64, u64, "bytes", "_BYTES");
number!(/// A number of things, `usize`.
    Count, usize, "number", "");
number!(/// A rate, `u32` a minute.
    PerMin, u32, "number per minute", "_PER_MIN");
number!(/// A rate, `u32` a second.
    PerSec, u32, "number per second", "_PER_SEC");
number!(/// A kind of event of Nostr, `u16`.
    EventKind, u16, "event kind", "");

macro_rules! duration {
    ($(#[doc = $d:literal])+ $name:ident, $what:literal, $suffix:literal, $from:expr, $to:expr) => {
        $(#[doc = $d])+
        pub struct $name;
        impl Type for $name {
            type Out = Duration;
            const SUFFIX: &'static str = $suffix;
            fn name() -> String {
                $what.into()
            }
            fn parse(text: &str) -> Result<Duration, String> {
                let n = whole(text)?;
                ($from)(n).ok_or_else(|| "too large".to_string())
            }
            fn show(value: &Duration) -> String {
                ($to)(value).to_string()
            }
            fn measure(value: &Duration) -> Option<u64> {
                Some(($to)(value))
            }
        }
    };
}

duration!(/// A time in whole seconds.
    Secs, "seconds", "_SECS", |n| Some(Duration::from_secs(n)), |d: &Duration| d.as_secs());
duration!(/// A time in whole milliseconds.
    Millis, "milliseconds", "_MS", |n| Some(Duration::from_millis(n)), |d: &Duration| {
        u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
    });
duration!(/// A time in whole days; 0 is `Duration::ZERO`.
    Days, "days", "_DAYS", |n: u64| n.checked_mul(DAY_SECS).map(Duration::from_secs), |d: &Duration| d.as_secs() / DAY_SECS);

/// `true` or `false` (also yes/no, on/off, 1/0).
pub struct Flag;
impl Type for Flag {
    type Out = bool;
    fn name() -> String {
        "true or false".into()
    }
    fn parse(text: &str) -> Result<bool, String> {
        match text.trim().to_ascii_lowercase().as_str() {
            "true" | "yes" | "on" | "1" => Ok(true),
            "false" | "no" | "off" | "0" => Ok(false),
            _ => Err("not true or false".into()),
        }
    }
    fn show(value: &bool) -> String {
        value.to_string()
    }
}

/// Any text, as written; may be empty.
pub struct Text;
impl Type for Text {
    type Out = String;
    fn name() -> String {
        "text".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        Ok(text.to_string())
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// A name of a keyspace, a stream or a consumer: letters, digits and `_`,
/// a letter first, at most 48.
pub struct Ident;
impl Type for Ident {
    type Out = String;
    fn name() -> String {
        "identifier".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        let t = text.trim();
        let first_ok = t.chars().next().is_some_and(|c| c.is_ascii_alphabetic());
        if !first_ok || t.len() > MAX_IDENT || !t.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!("not an identifier (a letter, then letters, digits or _, at most {MAX_IDENT})"));
        }
        Ok(t.to_string())
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// A subject of NATS without wildcards: `a.b.c`.
pub struct Subject;
impl Type for Subject {
    type Out = String;
    fn name() -> String {
        "NATS subject".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        let t = text.trim();
        let token_ok = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        if !t.split('.').all(token_ok) {
            return Err("not a subject of NATS (tokens of letters, digits, _ or -, split by dots)".into());
        }
        Ok(t.to_string())
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// A host name, kept in lower case: `relay.example.org`.
pub struct Host;
impl Type for Host {
    type Out = String;
    fn name() -> String {
        "host name".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        let t = text.trim();
        if t.is_empty() || !t.chars().all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-') {
            return Err("not a host name (no scheme, port or path)".into());
        }
        Ok(t.to_ascii_lowercase())
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// A socket address: `127.0.0.1:7778`, `[::1]:7778`.
pub struct Addr;
impl Type for Addr {
    type Out = SocketAddr;
    fn name() -> String {
        "socket address".into()
    }
    fn parse(text: &str) -> Result<SocketAddr, String> {
        text.trim().parse().map_err(|_| "not an address with a port (ip:port)".into())
    }
    fn show(value: &SocketAddr) -> String {
        value.to_string()
    }
}

/// A host (a name or an address) and a port: `cassandra:9042`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostPort {
    pub host: String,
    pub port: u16,
}

impl fmt::Display for HostPort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

impl Type for HostPort {
    type Out = HostPort;
    fn name() -> String {
        "host:port".into()
    }
    fn parse(text: &str) -> Result<HostPort, String> {
        let bad = || "not host:port".to_string();
        let (host, port) = text.trim().rsplit_once(':').ok_or_else(bad)?;
        let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
        let port: u16 = port.parse().map_err(|_| bad())?;
        if host.is_empty() || port == 0 || host.contains(char::is_whitespace) {
            return Err(bad());
        }
        Ok(HostPort { host: host.to_string(), port })
    }
    fn show(value: &HostPort) -> String {
        value.to_string()
    }
}

/// A URL: `nats://127.0.0.1:4222`.
pub struct Url;
impl Type for Url {
    type Out = url::Url;
    fn name() -> String {
        "URL".into()
    }
    fn parse(text: &str) -> Result<url::Url, String> {
        url::Url::parse(text.trim()).map_err(|e| format!("not a URL ({e})"))
    }
    fn show(value: &url::Url) -> String {
        value.as_str().to_string()
    }
}

/// The address requests are signed for (NIP-98), as vguard's
/// `access.public_url`: `https://host[:port][/path]`, or `http://` to this
/// machine; no trailing slash, no query. Kept as written.
pub struct BaseUrl;
impl Type for BaseUrl {
    type Out = String;
    fn name() -> String {
        "https URL".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        let u = text.trim();
        let url = url::Url::parse(u).map_err(|_| "not a URL".to_string())?;
        if u.ends_with('/') {
            return Err("ends with a slash; the paths are added to it".into());
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err("has a query or a fragment".into());
        }
        let local = || {
            url.host_str()
                .is_some_and(|h| h == "localhost" || h == "[::1]" || h.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()))
        };
        match url.scheme() {
            "https" => Ok(u.to_string()),
            "http" if local() => Ok(u.to_string()),
            _ => Err("not https (http only to this machine)".into()),
        }
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// An absolute path.
pub struct Path;
impl Type for Path {
    type Out = PathBuf;
    fn name() -> String {
        "absolute path".into()
    }
    fn parse(text: &str) -> Result<PathBuf, String> {
        let p = PathBuf::from(text.trim());
        if !p.is_absolute() {
            return Err("not an absolute path".into());
        }
        Ok(p)
    }
    fn show(value: &PathBuf) -> String {
        value.display().to_string()
    }
}

/// A key of Nostr, as npub or 64 hex; 64 lowercase hex once read.
pub struct PubKey;
impl Type for PubKey {
    type Out = String;
    fn name() -> String {
        "npub or 64 hex".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        let t = text.trim();
        if t.len() == 2 * KEY_BYTES && t.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(t.to_ascii_lowercase());
        }
        npub_hex(t).ok_or_else(|| "not an npub or a key of 64 hex".into())
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// The 64 hex of an npub (NIP-19, bech32), checksum checked.
pub(crate) fn npub_hex(text: &str) -> Option<String> {
    const CHARSET: &[u8] = b"qpzry9x8gf2tvdw0s3jn54khce6mua7l";
    const HRP: &str = "npub";
    const CHECKSUM: usize = 6;
    const GEN: [u32; 5] = [0x3b6a_57b2, 0x2650_8e6d, 0x1ea1_19fa, 0x3d42_33dd, 0x2a14_62b3];
    let lower = text.to_ascii_lowercase();
    if lower != text && text.to_ascii_uppercase() != text {
        return None;
    }
    let data = lower.strip_prefix(HRP)?.strip_prefix('1')?;
    let values: Vec<u8> = data
        .bytes()
        .map(|c| CHARSET.iter().position(|&x| x == c).and_then(|p| u8::try_from(p).ok()))
        .collect::<Option<_>>()?;
    if values.len() <= CHECKSUM {
        return None;
    }
    let mut chk: u32 = 1;
    let hrp = HRP.bytes().map(|b| b >> 5).chain([0]).chain(HRP.bytes().map(|b| b & 31));
    for v in hrp.chain(values.iter().copied()) {
        let top = chk >> 25;
        chk = ((chk & 0x01ff_ffff) << 5) ^ u32::from(v);
        for (i, g) in GEN.iter().enumerate() {
            if (top >> i) & 1 == 1 {
                chk ^= g;
            }
        }
    }
    if chk != 1 {
        return None;
    }
    let mut bytes = Vec::with_capacity(KEY_BYTES);
    let (mut acc, mut bits) = (0u32, 0u32);
    for &v in &values[..values.len() - CHECKSUM] {
        acc = (acc << 5) | u32::from(v);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            bytes.push(u8::try_from((acc >> bits) & 0xff).ok()?);
        }
    }
    if bits >= 5 || (acc & ((1 << bits) - 1)) != 0 || bytes.len() != KEY_BYTES {
        return None;
    }
    Some(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// A network: `127.0.0.1/32`, `10.0.0.0/8`, `::1/128`; a bare address is
/// the network of that one address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cidr {
    pub addr: IpAddr,
    pub prefix: u8,
}

impl Cidr {
    fn bits(addr: IpAddr) -> (u128, u8) {
        match addr {
            IpAddr::V4(a) => (u128::from(u32::from(a)), 32),
            IpAddr::V6(a) => (u128::from(a), 128),
        }
    }

    fn mask(prefix: u8, width: u8) -> u128 {
        let all = if width == 128 { u128::MAX } else { (1u128 << width) - 1 };
        let host = width - prefix;
        if host >= 128 {
            0
        } else {
            all & !((1u128 << host) - 1)
        }
    }

    /// Whether `ip` is in the network (an IPv4 mapped into IPv6 counts as
    /// IPv4).
    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        if self.addr.is_ipv4() != ip.is_ipv4() {
            return false;
        }
        let (net, width) = Self::bits(self.addr);
        let (a, _) = Self::bits(ip);
        let m = Self::mask(self.prefix, width);
        a & m == net & m
    }
}

impl fmt::Display for Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

impl Type for Cidr {
    type Out = Cidr;
    fn name() -> String {
        "network (CIDR)".into()
    }
    fn parse(text: &str) -> Result<Cidr, String> {
        let t = text.trim();
        let (a, p) = t.split_once('/').map_or((t, None), |(a, p)| (a, Some(p)));
        let addr: IpAddr = a.parse().map_err(|_| "not an address or a network".to_string())?;
        let width = Self::bits(addr).1;
        let prefix = match p {
            None => width,
            Some(p) => p.parse::<u8>().ok().filter(|&p| p <= width).ok_or_else(|| format!("the prefix is not 0..={width}"))?,
        };
        let (bits, _) = Self::bits(addr);
        if bits & !Self::mask(prefix, width) != 0 {
            return Err("the address has bits past the prefix".into());
        }
        Ok(Cidr { addr, prefix })
    }
    fn show(value: &Cidr) -> String {
        value.to_string()
    }
}

/// A secret read from a file: never printed (its `Debug` is `***`), never
/// taken from a variable.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(Arc<str>);

impl Secret {
    /// The secret itself: for the one place that uses it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// A secret: the text of the file named by `<NAME>_FILE`, trimmed.
pub struct SecretFile;
impl Type for SecretFile {
    type Out = Option<Secret>;
    const SECRET: bool = true;
    fn name() -> String {
        "file of a secret (trimmed)".into()
    }
    fn parse(text: &str) -> Result<Option<Secret>, String> {
        let t = text.trim();
        Ok((!t.is_empty()).then(|| Secret(t.into())))
    }
    fn show(value: &Option<Secret>) -> String {
        if value.is_some() { "***".into() } else { String::new() }
    }
}

/// A secret: the bytes of the file named by `<NAME>_FILE` as they are, the
/// last newline too (vguard's `access.key` is read so).
pub struct RawSecretFile;
impl Type for RawSecretFile {
    type Out = Option<Secret>;
    const SECRET: bool = true;
    fn name() -> String {
        "file of a secret (as written)".into()
    }
    fn parse(text: &str) -> Result<Option<Secret>, String> {
        Ok((!text.is_empty()).then(|| Secret(text.into())))
    }
    fn show(value: &Option<Secret>) -> String {
        SecretFile::show(value)
    }
}

/// A secret key of 32 bytes: the file named by `<NAME>_FILE` holds 64 hex
/// characters on one line (lower or upper case); kept as 64 lower-case hex.
pub struct HexKeyFile;
impl Type for HexKeyFile {
    type Out = Option<Secret>;
    const SECRET: bool = true;
    fn name() -> String {
        "file of a key of 64 hex".into()
    }
    fn parse(text: &str) -> Result<Option<Secret>, String> {
        let t = text.trim();
        if t.is_empty() {
            return Ok(None);
        }
        if t.len() != 2 * KEY_BYTES || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("not {} hex characters", 2 * KEY_BYTES));
        }
        Ok(Some(Secret(t.to_ascii_lowercase().into())))
    }
    fn show(value: &Option<Secret>) -> String {
        SecretFile::show(value)
    }
}

/// A name of a process in the store: `[a-z0-9.-]`, 1 to 64 characters;
/// empty: none given (the caller takes the host name).
pub struct NodeName;
impl Type for NodeName {
    type Out = String;
    fn name() -> String {
        "name of a node ([a-z0-9.-], at most 64), or empty".into()
    }
    fn parse(text: &str) -> Result<String, String> {
        let t = text.trim();
        if t.is_empty() || node_name_ok(t) {
            return Ok(t.to_string());
        }
        Err(format!("not a name of a node: [a-z0-9.-], 1 to {MAX_NODE_NAME} characters"))
    }
    fn show(value: &String) -> String {
        value.clone()
    }
}

/// The longest name of a node.
pub const MAX_NODE_NAME: usize = 64;

/// Whether `name` is a name of a node: `[a-z0-9.-]{1,64}`.
pub fn node_name_ok(name: &str) -> bool {
    (1..=MAX_NODE_NAME).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
}

/// A list, comma separated; empty: no item.
pub struct List<T>(PhantomData<T>);
impl<T: Type> Type for List<T> {
    type Out = Vec<T::Out>;
    fn name() -> String {
        format!("{}, comma separated", T::name())
    }
    fn parse(text: &str) -> Result<Vec<T::Out>, String> {
        text.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| T::parse(s).map_err(|why| format!("{s:?}: {why}")))
            .collect()
    }
    fn show(value: &Vec<T::Out>) -> String {
        value.iter().map(T::show).collect::<Vec<_>>().join(",")
    }
}

/// Copies a datacenter, comma separated: `eu:1,us:1`; empty: none. The
/// names as Cassandra reports them (case counts): letters, digits, `_`,
/// `-`, `.`. A name twice, or no number, does not read; the range of a
/// number is a rule of the store (`rules.rs`).
pub struct DcFactors;
impl Type for DcFactors {
    type Out = Vec<(String, usize)>;
    fn name() -> String {
        "datacenter:copies, comma separated".into()
    }
    fn parse(text: &str) -> Result<Vec<(String, usize)>, String> {
        let mut out: Vec<(String, usize)> = Vec::new();
        for item in text.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (dc, n) = item.split_once(':').ok_or_else(|| format!("{item:?}: not datacenter:copies"))?;
            let dc = dc.trim();
            let name_ok = !dc.is_empty() && dc.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
            if !name_ok {
                return Err(format!("{item:?}: not a name of a datacenter (letters, digits, _, - or .)"));
            }
            let n = whole_as::<usize>(n).map_err(|why| format!("{item:?}: {why}"))?;
            if out.iter().any(|(d, _)| d == dc) {
                return Err(format!("{dc:?}: twice"));
            }
            out.push((dc.to_string(), n));
        }
        Ok(out)
    }
    fn show(value: &Vec<(String, usize)>) -> String {
        value.iter().map(|(dc, n)| format!("{dc}:{n}")).collect::<Vec<_>>().join(",")
    }
}

/// A value or nothing; empty: nothing.
pub struct Opt<T>(PhantomData<T>);
impl<T: Type> Type for Opt<T> {
    type Out = Option<T::Out>;
    const SUFFIX: &'static str = T::SUFFIX;
    fn name() -> String {
        format!("{}, or empty", T::name())
    }
    fn parse(text: &str) -> Result<Option<T::Out>, String> {
        if text.trim().is_empty() {
            Ok(None)
        } else {
            T::parse(text).map(Some)
        }
    }
    fn show(value: &Option<T::Out>) -> String {
        value.as_ref().map(T::show).unwrap_or_default()
    }
    fn measure(value: &Option<T::Out>) -> Option<u64> {
        value.as_ref().and_then(T::measure)
    }
}

/// One of some words: the enum is its own type.
macro_rules! choice {
    ($(#[doc = $d:literal])+ $name:ident { $($(#[doc = $vd:literal])+ $var:ident = $word:literal,)+ }) => {
        $(#[doc = $d])+
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub enum $name {
            $($(#[doc = $vd])+ $var,)+
        }
        impl $name {
            /// The words, as written.
            pub const WORDS: &'static [&'static str] = &[$($word),+];
            /// The word of the value.
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$var => $word,)+
                }
            }
        }
        impl Type for $name {
            type Out = $name;
            fn name() -> String {
                format!("one of {}", Self::WORDS.join(", "))
            }
            fn parse(text: &str) -> Result<$name, String> {
                let t = text.trim();
                $(if t.eq_ignore_ascii_case($word) {
                    return Ok(Self::$var);
                })+
                Err(format!("not one of {}", Self::WORDS.join(", ")))
            }
            fn show(value: &$name) -> String {
                value.as_str().into()
            }
        }
    };
}

choice!(/// How the client sockets are encrypted.
TlsMode {
    /// Plain: a proxy in front does TLS (nginx today).
    Off = "off",
    /// vrelay itself, with the certificate and key files of `TLS`.
    Files = "files",
});

choice!(/// Whether a connection must carry the app key or the peer key.
KeyRule {
    /// Required unless the access mode is `channel` (as nginx's gate).
    Auto = "auto",
    /// Always required.
    Yes = "yes",
    /// Never required (a key given is still told apart: a peer).
    No = "no",
});

choice!(/// Who may use the relay (vguard's access modes).
AccessMode {
    /// Anybody with the app key.
    Open = "open",
    /// Only the members.
    Team = "team",
    /// Members write; guests read and write a few kinds.
    Channel = "channel",
});

choice!(/// The consistency level of Cassandra.
Consistency {
    /// Any node, a hint counts (writes only).
    Any = "any",
    /// One replica.
    One = "one",
    /// Two replicas.
    Two = "two",
    /// Three replicas.
    Three = "three",
    /// A majority of all replicas.
    Quorum = "quorum",
    /// Every replica.
    All = "all",
    /// A majority in the local datacenter.
    LocalQuorum = "local_quorum",
    /// A majority in every datacenter (writes only).
    EachQuorum = "each_quorum",
    /// One replica in the local datacenter.
    LocalOne = "local_one",
});

choice!(/// The least level written to the log.
LogLevel {
    /// Errors only.
    Error = "error",
    /// And warnings.
    Warn = "warn",
    /// And what happens.
    Info = "info",
    /// And details.
    Debug = "debug",
    /// Everything.
    Trace = "trace",
});

choice!(/// How a line of the log is written.
LogFormat {
    /// For a person and the journal.
    Text = "text",
    /// One JSON object a line.
    Json = "json",
});
