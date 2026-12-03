// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The time from an EVENT taken to its writer's stored answer, over the
//! last `STATS_STORED_WINDOW_SECS` (`stored_p50_ms`,
//! `stored_p95_ms`): a ring of one slot a second, each a histogram of
//! eight buckets an octave of milliseconds (a bucket is about 9 % wide),
//! so a percentile is told within that.

use std::sync::Mutex;
use std::time::Duration;

/// Buckets an octave.
const PER_OCTAVE: f64 = 8.0;
/// Buckets of a slot: up to 2^24 ms (over four hours), the last holds
/// anything longer.
const BUCKETS: usize = 24 * 8;

struct Slot {
    /// The second it counts (unix); another second: empty.
    second: u64,
    counts: Vec<u32>,
}

/// The ring.
pub(crate) struct Window {
    slots: Mutex<Vec<Slot>>,
}

fn bucket(ms: f64) -> usize {
    let b = (ms.max(0.0) + 1.0).log2() * PER_OCTAVE;
    (b as usize).min(BUCKETS - 1)
}

/// The middle of a bucket, in milliseconds, to a tenth.
fn middle(b: usize) -> f64 {
    let lo = 2f64.powf(b as f64 / PER_OCTAVE) - 1.0;
    let hi = 2f64.powf((b + 1) as f64 / PER_OCTAVE) - 1.0;
    ((lo + hi) * 5.0).round() / 10.0
}

impl Window {
    pub(crate) fn new(window: Duration) -> Window {
        let n = usize::try_from(window.as_secs()).unwrap_or(usize::MAX).max(1);
        Window { slots: Mutex::new((0..n).map(|_| Slot { second: 0, counts: vec![0; BUCKETS] }).collect()) }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Slot>> {
        self.slots.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// One time, at the unix second `now`.
    pub(crate) fn record(&self, took: Duration, now: u64) {
        let mut slots = self.lock();
        let n = slots.len() as u64;
        let slot = &mut slots[(now % n) as usize];
        if slot.second != now {
            slot.second = now;
            slot.counts.iter_mut().for_each(|c| *c = 0);
        }
        let b = bucket(took.as_secs_f64() * 1000.0);
        slot.counts[b] = slot.counts[b].saturating_add(1);
    }

    /// The median and the 95th percentile of the window ending at `now`;
    /// `None` when nothing was stored in it.
    pub(crate) fn p50_p95(&self, now: u64) -> Option<(f64, f64)> {
        let slots = self.lock();
        let n = slots.len() as u64;
        let mut sum = vec![0u64; BUCKETS];
        for s in slots.iter().filter(|s| s.second <= now && now - s.second < n) {
            for (t, c) in sum.iter_mut().zip(&s.counts) {
                *t += u64::from(*c);
            }
        }
        let total: u64 = sum.iter().sum();
        if total == 0 {
            return None;
        }
        let at = |q: f64| {
            let rank = ((total as f64) * q).ceil().max(1.0) as u64;
            let mut seen = 0;
            for (b, c) in sum.iter().enumerate() {
                seen += c;
                if seen >= rank {
                    return middle(b);
                }
            }
            middle(BUCKETS - 1)
        };
        Some((at(0.5), at(0.95)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_of_the_window() {
        let w = Window::new(Duration::from_secs(60));
        assert_eq!(w.p50_p95(1000), None);
        for i in 0..100u64 {
            // 1 ms … 100 ms, one a millisecond, over ten seconds.
            w.record(Duration::from_millis(i + 1), 1000 + i / 10);
        }
        let (p50, p95) = w.p50_p95(1010).unwrap();
        assert!((p50 - 50.0).abs() <= 50.0 * 0.1, "{p50}");
        assert!((p95 - 95.0).abs() <= 95.0 * 0.1, "{p95}");
        // A minute later every slot is out of the window.
        assert_eq!(w.p50_p95(1070), None);
        // A slot of a second come round again counts anew.
        w.record(Duration::from_millis(3), 1070);
        let (p50, _) = w.p50_p95(1070).unwrap();
        assert!(p50 < 4.0, "{p50}");
        assert_eq!(bucket(0.0), 0);
        assert_eq!(bucket(1e12), BUCKETS - 1);
    }
}
