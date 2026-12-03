// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The ids of the live events heard lately: an event published under three
//! keys a relay listens to comes three times, back to back, and is handed
//! on once. Bounded by time and by count, whichever comes first.

use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};

use vrelay_proto::EventId;

pub(crate) struct Seen {
    window: Duration,
    cap: usize,
    ids: HashSet<EventId>,
    order: VecDeque<(Instant, EventId)>,
}

impl Seen {
    pub(crate) fn new(window: Duration, cap: usize) -> Seen {
        Seen { window, cap: cap.max(1), ids: HashSet::new(), order: VecDeque::new() }
    }

    /// Whether `id` is new: true the first time within the window.
    #[cfg(test)]
    pub(crate) fn first(&mut self, id: &EventId, now: Instant) -> bool {
        self.first_with(id, now, || true)
    }

    /// Whether `id` is new and its event `good`: an id seen within the
    /// window is false without a look; a new one is remembered only when
    /// `good()` says so, so a forged copy that comes first does not hide
    /// the true one, and each event is checked once whatever its copies.
    pub(crate) fn first_with(&mut self, id: &EventId, now: Instant, good: impl FnOnce() -> bool) -> bool {
        while let Some((at, old)) = self.order.front() {
            if now.duration_since(*at) < self.window {
                break;
            }
            self.ids.remove(old);
            self.order.pop_front();
        }
        if self.ids.contains(id) || !good() {
            return false;
        }
        while self.order.len() >= self.cap {
            if let Some((_, old)) = self.order.pop_front() {
                self.ids.remove(&old);
            }
        }
        self.ids.insert(*id);
        self.order.push_back((now, *id));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn once_within_the_window_and_the_count() {
        let t = Instant::now();
        let mut s = Seen::new(Duration::from_secs(1), 2);
        let (a, b, c) = (EventId([1; 32]), EventId([2; 32]), EventId([3; 32]));
        assert!(s.first(&a, t));
        assert!(!s.first(&a, t));
        assert!(s.first(&b, t));
        assert!(s.first(&c, t), "a goes: the count is 2");
        assert!(s.first(&a, t));
        assert!(!s.first(&c, t + Duration::from_millis(500)));
        assert!(s.first(&c, t + Duration::from_secs(2)), "past the window");
    }

    #[test]
    fn a_copy_that_fails_its_check_hides_nothing() {
        let t = Instant::now();
        let mut s = Seen::new(Duration::from_secs(1), 8);
        let a = EventId([1; 32]);
        let mut looks = 0;
        assert!(!s.first_with(&a, t, || false), "a forged copy first");
        assert!(s.first_with(&a, t, || true), "the true one after it is still new");
        assert!(!s.first_with(&a, t, || {
            looks += 1;
            true
        }));
        assert_eq!(looks, 0, "a copy of an id seen is not checked again");
    }
}
