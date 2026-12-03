// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What the system is asked directly: the open-files limit, TCP keepalive,
//! IPv6 only on an IPv6 listener.

use std::io;
use std::os::fd::AsRawFd;

/// The open-files limit after [`raise_nofile`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nofile {
    pub soft: u64,
    pub hard: u64,
    /// The soft limit holds the connections wanted.
    pub enough: bool,
}

/// Raises the soft open-files limit to the hard one; warns when it is
/// below `want` (`net.max_connections`): past it accept fails, and waits
/// `net.accept_retry_ms` each time.
pub fn raise_nofile(want: usize) -> io::Result<Nofile> {
    let mut r = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: a plain call with a pointer to a local of the right type.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if r.rlim_cur < r.rlim_max {
        let raised = libc::rlimit { rlim_cur: r.rlim_max, rlim_max: r.rlim_max };
        // SAFETY: as above.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
            r = raised;
        } else {
            tracing::warn!(error = %io::Error::last_os_error(), "the open-files limit could not be raised");
        }
    }
    let (soft, hard): (u64, u64) = (r.rlim_cur, r.rlim_max);
    let enough = soft >= want as u64;
    if !enough {
        tracing::warn!(soft, hard, want, "the open-files limit is below VRELAY_NET_MAX_CONNECTIONS (LimitNOFILE of the unit)");
    }
    Ok(Nofile { soft, hard, enough })
}

fn set_flag(fd: libc::c_int, level: libc::c_int, name: libc::c_int) -> io::Result<()> {
    set_int(fd, level, name, 1)
}

/// The send buffer of a socket (`net.send_buffer_bytes`): the kernel holds
/// no more than this of what is written and not yet read by the client, so
/// the rest waits in the queue of the connection, where the relay sees it.
pub(crate) fn send_buffer(s: &impl AsRawFd, bytes: usize) -> io::Result<()> {
    set_int(s.as_raw_fd(), libc::SOL_SOCKET, libc::SO_SNDBUF, libc::c_int::try_from(bytes).unwrap_or(libc::c_int::MAX))
}

fn set_int(fd: libc::c_int, level: libc::c_int, name: libc::c_int, on: libc::c_int) -> io::Result<()> {
    // SAFETY: an int option of a socket this process owns.
    let r = unsafe {
        libc::setsockopt(fd, level, name, (&on as *const libc::c_int).cast(), std::mem::size_of::<libc::c_int>() as libc::socklen_t)
    };
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// TCP keepalive on a socket (`net.tcp_keepalive`), with the system's times.
pub(crate) fn keepalive(s: &impl AsRawFd) -> io::Result<()> {
    set_flag(s.as_raw_fd(), libc::SOL_SOCKET, libc::SO_KEEPALIVE)
}

/// IPv6 only, so that `[::]:443` and `0.0.0.0:443` can both be listened on.
pub(crate) fn v6_only(s: &impl AsRawFd) -> io::Result<()> {
    set_flag(s.as_raw_fd(), libc::IPPROTO_IPV6, libc::IPV6_V6ONLY)
}

/// The host name of the machine (`uname`'s node name), lower case: what
/// `STATS_NODE` is when not given. A unit with `ProcSubset=pid` sees no
/// `/proc/sys/kernel/hostname`; the system call answers still.
pub fn host_name() -> Option<String> {
    let mut u: libc::utsname = unsafe { std::mem::zeroed() };
    if unsafe { libc::uname(&mut u) } != 0 {
        return None;
    }
    let bytes: Vec<u8> = u.nodename.iter().take_while(|c| **c != 0).map(|c| *c as u8).collect();
    let name = String::from_utf8(bytes).ok()?.trim().to_ascii_lowercase();
    (!name.is_empty()).then_some(name)
}
