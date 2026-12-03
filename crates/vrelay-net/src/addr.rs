// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The client's address: the socket's, or what a trusted proxy says.
//!
//! - The PROXY protocol (v1 or v2, `gate.proxy_protocol`): a header before
//!   anything else, read only on a socket from `gate.trusted_proxies`. A
//!   trusted proxy may also come without one (a check of health): then the
//!   socket's address stands.
//! - The real-IP header (`gate.real_ip_header`): believed only when the
//!   request comes from a trusted proxy (after the PROXY header, if any:
//!   Cloudflare's address through a hub is still Cloudflare's).
//!
//! From anybody else both are bytes like any other: a PROXY header is a bad
//! HTTP head, the header is ignored.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use vrelay_config::Cidr;

/// Whether `ip` is one of the trusted proxies.
pub(crate) fn trusted(ip: IpAddr, proxies: &[Cidr]) -> bool {
    proxies.iter().any(|c| c.contains(ip))
}

/// The start of a v2 header.
const V2_SIGNATURE: &[u8] = b"\r\n\r\n\0\r\nQUIT\n";
/// The start of a v1 header.
const V1_SIGNATURE: &[u8] = b"PROXY ";
/// The longest v1 line, CRLF included (the spec of the protocol, 2.1).
const V1_LINE: usize = 107;

/// What the start of a stream says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Proxy {
    /// More bytes are needed to tell.
    Partial,
    /// No PROXY header: nothing to take.
    Absent,
    /// A header of so many bytes; the source, unless LOCAL or UNKNOWN.
    Header(usize, Option<IpAddr>),
}

/// Reads a PROXY header at the start of `buf`.
pub(crate) fn proxy_header(buf: &[u8]) -> Result<Proxy, &'static str> {
    let prefix_of = |sig: &[u8]| buf.len() < sig.len() && sig.starts_with(buf);
    if prefix_of(V2_SIGNATURE) || prefix_of(V1_SIGNATURE) {
        return Ok(Proxy::Partial);
    }
    if buf.starts_with(V2_SIGNATURE) {
        return v2(buf);
    }
    if buf.starts_with(V1_SIGNATURE) {
        return v1(buf);
    }
    Ok(Proxy::Absent)
}

fn v2(buf: &[u8]) -> Result<Proxy, &'static str> {
    let at = V2_SIGNATURE.len();
    let Some(fixed) = buf.get(at..at + 4) else {
        return Ok(Proxy::Partial);
    };
    let (ver_cmd, family) = (fixed[0], fixed[1]);
    let len = usize::from(u16::from_be_bytes([fixed[2], fixed[3]]));
    if ver_cmd >> 4 != 2 {
        return Err("PROXY v2: not version 2");
    }
    let start = at + 4;
    let Some(body) = buf.get(start..start + len) else {
        return Ok(Proxy::Partial);
    };
    let total = start + len;
    match ver_cmd & 0x0F {
        // LOCAL: the proxy's own connection.
        0 => return Ok(Proxy::Header(total, None)),
        1 => {}
        _ => return Err("PROXY v2: an unknown command"),
    }
    let src = match family >> 4 {
        1 => body.get(..4).map(|b| IpAddr::V4(Ipv4Addr::new(b[0], b[1], b[2], b[3]))),
        2 => body.get(..16).and_then(|b| <[u8; 16]>::try_from(b).ok()).map(|b| IpAddr::V6(Ipv6Addr::from(b))),
        _ => None,
    };
    if matches!(family >> 4, 1 | 2) && src.is_none() {
        return Err("PROXY v2: the addresses are cut short");
    }
    Ok(Proxy::Header(total, src))
}

fn v1(buf: &[u8]) -> Result<Proxy, &'static str> {
    let window = &buf[..buf.len().min(V1_LINE)];
    let Some(end) = window.windows(2).position(|w| w == b"\r\n") else {
        return if buf.len() >= V1_LINE { Err("PROXY v1: no end of line") } else { Ok(Proxy::Partial) };
    };
    let line = std::str::from_utf8(&buf[..end]).map_err(|_| "PROXY v1: not text")?;
    let mut words = line.split(' ').skip(1);
    let src = match words.next() {
        Some("TCP4") | Some("TCP6") => {
            let ip = words.next().and_then(|w| w.parse::<IpAddr>().ok()).ok_or("PROXY v1: a bad source address")?;
            Some(ip)
        }
        Some("UNKNOWN") => None,
        _ => return Err("PROXY v1: an unknown protocol"),
    };
    Ok(Proxy::Header(end + 2, src))
}

/// The address in a real-IP header: the last of a list (the one the
/// trusted proxy added), with or without a port.
pub(crate) fn real_ip(value: &str) -> Option<IpAddr> {
    let last = value.rsplit(',').next()?.trim();
    last.parse::<IpAddr>()
        .ok()
        .or_else(|| last.parse::<SocketAddr>().ok().map(|s| s.ip()))
        .or_else(|| last.strip_prefix('[').and_then(|l| l.strip_suffix(']')).and_then(|l| l.parse().ok()))
        .map(|ip: IpAddr| ip.to_canonical())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v2_header(cmd: u8, family: u8, body: &[u8]) -> Vec<u8> {
        let mut h = V2_SIGNATURE.to_vec();
        h.push(0x20 | cmd);
        h.push(family);
        h.extend_from_slice(&(body.len() as u16).to_be_bytes());
        h.extend_from_slice(body);
        h
    }

    #[test]
    fn v2_tcp4_tcp6_and_local() {
        let mut h = v2_header(1, 0x11, &[203, 0, 113, 7, 10, 0, 0, 1, 0x1f, 0x90, 0x01, 0xbb]);
        let n = h.len();
        h.extend_from_slice(b"GET / HTTP/1.1\r\n");
        assert_eq!(proxy_header(&h), Ok(Proxy::Header(n, Some("203.0.113.7".parse().unwrap()))));
        for cut in 0..n {
            assert_eq!(proxy_header(&h[..cut]), Ok(Proxy::Partial), "cut at {cut}");
        }
        let mut six = [0u8; 36];
        six[..16].copy_from_slice(&"2001:db8::5".parse::<Ipv6Addr>().unwrap().octets());
        let h6 = v2_header(1, 0x21, &six);
        assert_eq!(proxy_header(&h6), Ok(Proxy::Header(h6.len(), Some("2001:db8::5".parse().unwrap()))));
        let local = v2_header(0, 0x00, &[]);
        assert_eq!(proxy_header(&local), Ok(Proxy::Header(16, None)));
        assert!(proxy_header(&v2_header(1, 0x11, &[1, 2])).is_err());
    }

    #[test]
    fn v1_lines() {
        let l = b"PROXY TCP4 198.51.100.22 203.0.113.7 35646 443\r\nGET";
        assert_eq!(proxy_header(l), Ok(Proxy::Header(l.len() - 3, Some("198.51.100.22".parse().unwrap()))));
        assert_eq!(proxy_header(b"PROXY UNKNOWN\r\n"), Ok(Proxy::Header(15, None)));
        assert_eq!(proxy_header(b"PROXY TCP4 1.2"), Ok(Proxy::Partial));
        assert_eq!(proxy_header(b"PRO"), Ok(Proxy::Partial));
        assert!(proxy_header(&b"PROXY x".repeat(20)).is_err());
        assert!(proxy_header(b"PROXY TCP4 nonsense 1.2.3.4 1 2\r\n").is_err());
    }

    #[test]
    fn anything_else_is_no_header() {
        assert_eq!(proxy_header(b"GET / HTTP/1.1\r\n"), Ok(Proxy::Absent));
        assert_eq!(proxy_header(&[0x16, 0x03, 0x01]), Ok(Proxy::Absent), "a TLS hello");
    }

    #[test]
    fn real_ip_forms() {
        assert_eq!(real_ip(" 203.0.113.9 "), Some("203.0.113.9".parse().unwrap()));
        assert_eq!(real_ip("10.0.0.1, 203.0.113.9"), Some("203.0.113.9".parse().unwrap()));
        assert_eq!(real_ip("[2001:db8::1]:443"), Some("2001:db8::1".parse().unwrap()));
        assert_eq!(real_ip("::ffff:203.0.113.9"), Some("203.0.113.9".parse().unwrap()));
        assert_eq!(real_ip("nonsense"), None);
    }
}
