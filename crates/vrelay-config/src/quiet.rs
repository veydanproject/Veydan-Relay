// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! A warning that comes again and again, written once in a while.
//!
//! One [`Quiet`] a place of the code that warns of each event or each
//! connection: the first time it is written with its details, then at most
//! once every `LOG_QUIET_SECS`, with how many came since the line before.
//! The time is the settings' (every [`crate::Config`] read sets it), so a
//! reload changes it everywhere.
//!
//! ```ignore
//! static REFUSED: Quiet = Quiet::new();
//! if let Some(more) = REFUSED.pass() {
//!     warn!(more, "the queue did not take an event: {err}");
//! }
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// `LOG_QUIET_SECS` in milliseconds; 0 until the first settings are read.
static EVERY_MS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn set_every(d: Duration) {
    EVERY_MS.store(u64::try_from(d.as_millis()).unwrap_or(u64::MAX), Ordering::Relaxed);
}

fn every() -> Duration {
    match EVERY_MS.load(Ordering::Relaxed) {
        // No settings read in this process: the default of the table.
        0 => crate::find(crate::Log::PARAMS, "quiet_secs").default.parse().map(Duration::from_secs).unwrap_or(Duration::ZERO),
        ms => Duration::from_millis(ms),
    }
}

/// A warning of one place of the code, written at most once every
/// `LOG_QUIET_SECS` with `more`: how many came since the line before and
/// were not written. The caller names `tracing` among its dependencies.
///
/// ```ignore
/// vrelay_config::rare!(warn, id = %id, "the queue did not take an event: {err}");
/// ```
#[macro_export]
macro_rules! rare {
    ($level:ident, $($arg:tt)+) => {{
        static QUIET: $crate::Quiet = $crate::Quiet::new();
        if let Some(more) = QUIET.pass() {
            ::tracing::$level!(more, $($arg)+);
        }
    }};
}

/// One kind of warning: when it was last written, and how many came since.
pub struct Quiet {
    state: Mutex<(Option<Instant>, u64)>,
}

impl Default for Quiet {
    fn default() -> Self {
        Self::new()
    }
}

impl Quiet {
    pub const fn new() -> Quiet {
        Quiet { state: Mutex::new((None, 0)) }
    }

    /// `Some(n)`: write it now; `n` came since the line before and were not
    /// written. `None`: counted, kept quiet.
    pub fn pass(&self) -> Option<u64> {
        self.pass_at(Instant::now(), every())
    }

    fn pass_at(&self, now: Instant, every: Duration) -> Option<u64> {
        let mut s = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match s.0 {
            Some(at) if now.saturating_duration_since(at) < every => {
                s.1 += 1;
                None
            }
            _ => {
                let more = std::mem::take(&mut s.1);
                s.0 = Some(now);
                Some(more)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_then_one_an_interval_with_the_count() {
        let q = Quiet::new();
        let t0 = Instant::now();
        let every = Duration::from_secs(10);
        assert_eq!(q.pass_at(t0, every), Some(0), "the first, with its details");
        for i in 1..=1000 {
            assert_eq!(q.pass_at(t0 + Duration::from_millis(i), every), None);
        }
        assert_eq!(q.pass_at(t0 + every, every), Some(1000), "then one line: a thousand more came");
        assert_eq!(q.pass_at(t0 + every + Duration::from_secs(1), every), None);
        assert_eq!(q.pass_at(t0 + every * 3, every), Some(1));
    }

    #[test]
    fn the_default_of_the_table_before_any_settings() {
        assert!(!every().is_zero());
    }
}
