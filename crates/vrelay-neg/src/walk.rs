// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A message read through once as the reference implementation reads it
//! (hoytech/negentropy, cpp, the one strfry 1.1.3 builds), before the
//! crate answers it. The crate takes a varint cut short as ended where the
//! reference refuses it (`premature end of varint`), so `6100` would get
//! `61` from the crate and PROTOCOL-ERROR from strfry; the rest the crate
//! refuses as the reference does.
//!
//! One difference is left: the reference stops reading where its answer
//! fills the frame, and a broken tail after that point passed there. Here
//! the whole message must read.

use negentropy::{FINGERPRINT_SIZE, ID_SIZE, PROTOCOL_VERSION};

use crate::NegError;

/// The version bytes of the protocol's family: another of them is answered
/// with our version alone, one outside is refused.
const VERSIONS: std::ops::RangeInclusive<u8> = 0x60..=0x6f;
const MODE_SKIP: u64 = 0;
const MODE_FINGERPRINT: u64 = 1;
const MODE_IDLIST: u64 = 2;

fn fault(why: &str) -> NegError {
    NegError::Protocol(why.to_string())
}

/// Whether `m` reads as a whole.
pub(crate) fn check(m: &[u8]) -> Result<(), NegError> {
    let Some((&version, mut rest)) = m.split_first() else {
        return Err(fault("parse ends prematurely"));
    };
    if !VERSIONS.contains(&version) {
        return Err(fault("invalid negentropy protocol version byte"));
    }
    if u64::from(version) != PROTOCOL_VERSION {
        // Answered with the version alone; the rest is not read.
        return Ok(());
    }
    while !rest.is_empty() {
        varint(&mut rest)?; // the bound's time
        let prefix = varint(&mut rest)?;
        take(&mut rest, prefix)?;
        if prefix > ID_SIZE as u64 {
            return Err(fault("bad id size for Bound"));
        }
        match varint(&mut rest)? {
            MODE_SKIP => {}
            MODE_FINGERPRINT => take(&mut rest, FINGERPRINT_SIZE as u64)?,
            MODE_IDLIST => {
                let n = varint(&mut rest)?;
                let bytes = n.checked_mul(ID_SIZE as u64).ok_or_else(|| fault("parse ends prematurely"))?;
                take(&mut rest, bytes)?;
            }
            _ => return Err(fault("unexpected mode")),
        }
    }
    Ok(())
}

/// A varint of the protocol (base 128, big end first); as the reference,
/// one longer than a u64 keeps its low bits.
fn varint(m: &mut &[u8]) -> Result<u64, NegError> {
    let mut n: u64 = 0;
    loop {
        let Some((&b, rest)) = m.split_first() else {
            return Err(fault("premature end of varint"));
        };
        *m = rest;
        n = (n << 7) | u64::from(b & 0x7f);
        if b & 0x80 == 0 {
            return Ok(n);
        }
    }
}

fn take(m: &mut &[u8], n: u64) -> Result<(), NegError> {
    let n = usize::try_from(n).ok().filter(|&n| n <= m.len()).ok_or_else(|| fault("parse ends prematurely"))?;
    *m = &m[n..];
    Ok(())
}
