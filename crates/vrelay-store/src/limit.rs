// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! How many calls the store is given at once, by what it does
//! (spec/design.md, 5, "The limit of the store"): the writer's puts and the
//! relay's stored reads each have one.
//!
//! An additive-increase, multiplicative-decrease limit between a floor and
//! a ceiling (`WRITE_CONCURRENCY_FLOOR` and `WRITE_CONCURRENCY`;
//! `SUBS_READ_CONCURRENCY_FLOOR` and `SUBS_READ_CONCURRENCY`), as TCP's
//! window:
//!
//! - a call the store did not answer ([`StoreError::Unavailable`]: not
//!   reached, its request timeout, a broken connection), or answered later
//!   than `STORE_LIMIT_LATENCY_MS`, cuts the limit to
//!   `STORE_LIMIT_KEEP_PERCENT` of it, at most once a round: only a call
//!   begun after the last cut cuts again, so the hundreds of calls that one
//!   stall times out together cut once, and the next cut waits for calls
//!   made at the lower limit. A stall is thus given fewer requests, not
//!   more, until it answers;
//! - a call answered in time adds `STORE_LIMIT_STEP` / limit: a round of
//!   answers in time adds the step, and the limit climbs back by itself;
//! - any other error (a bad statement, a shape not served) tells nothing of
//!   the store's load.
//!
//! The places are taken in the order asked (a fair semaphore); a lower
//! limit takes effect as the calls in flight end, none is stopped.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::StoreError;

/// The numbers of one limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitSettings {
    /// The fewest calls at once.
    pub floor: usize,
    /// The most, and the start.
    pub ceiling: usize,
    /// What a round of answers in time adds.
    pub step: usize,
    /// A call slower than this a round of its statements cuts.
    pub latency: Duration,
    /// The statements of a call sent at once (`STORE_POINT_READS`): a call
    /// of `n` statements is `n / per_round` rounds, each allowed `latency`.
    pub per_round: usize,
    /// The share kept at a cut, percent.
    pub keep_percent: usize,
    /// Late or unanswered calls of different callers in one round that
    /// make a cut (`STORE_LIMIT_LATE_CALLERS`).
    pub late_callers: usize,
}

impl LimitSettings {
    /// The writer's: `WRITE_CONCURRENCY_FLOOR` to `WRITE_CONCURRENCY`.
    pub fn writes(c: &vrelay_config::Config) -> LimitSettings {
        LimitSettings::of(c, c.write.concurrency_floor, c.write.concurrency)
    }

    /// The relay's stored reads: `SUBS_READ_CONCURRENCY_FLOOR` to
    /// `SUBS_READ_CONCURRENCY`.
    pub fn reads(c: &vrelay_config::Config) -> LimitSettings {
        LimitSettings::of(c, c.subs.read_concurrency_floor, c.subs.read_concurrency)
    }

    fn of(c: &vrelay_config::Config, floor: usize, ceiling: usize) -> LimitSettings {
        let ceiling = ceiling.max(1);
        LimitSettings {
            floor: floor.clamp(1, ceiling),
            ceiling,
            step: c.store.limit_step,
            latency: c.store.limit_latency_ms,
            per_round: c.store.point_reads.max(1),
            keep_percent: c.store.limit_keep_percent,
            late_callers: c.store.limit_late_callers.max(1),
        }
    }

    /// A limit that never moves (a test, a tool).
    pub fn fixed(n: usize) -> LimitSettings {
        let n = n.max(1);
        // The floor at the ceiling: a cut and a climb end where they began.
        LimitSettings { floor: n, ceiling: n, step: 0, latency: Duration::MAX, per_round: 1, keep_percent: 0, late_callers: 1 }
    }
}

/// Why the limit is where it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Reason {
    /// At the ceiling, as it started or climbed back.
    #[default]
    Ceiling,
    /// Cut: a call the store did not answer.
    NotAnswered,
    /// Cut: a call answered later than the latency.
    Slow,
    /// Climbing back after a cut.
    Climbing,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Ceiling => "ceiling",
            Reason::NotAnswered => "not answered",
            Reason::Slow => "slow",
            Reason::Climbing => "climbing",
        }
    }
}

/// The limit now, for the counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LimitState {
    /// Calls allowed at once now.
    pub limit: usize,
    pub ceiling: usize,
    /// Places held now.
    pub in_flight: usize,
    pub reason: Reason,
    /// Cuts since the start.
    pub cuts: u64,
    /// The lowest the limit has been since the start.
    pub lowest: usize,
}

struct State {
    /// The limit, with the fraction the increases add up.
    limit: f64,
    /// The places of the ceiling held back from the semaphore (the ceiling
    /// less the limit): taken of those free, the rest owed by the places
    /// that come back.
    withheld: usize,
    owed: usize,
    /// One more at each cut: a call begun before it does not cut again.
    round: u64,
    reason: Reason,
    cuts: u64,
    lowest: usize,
    /// The callers late in this round, until there are enough for a cut.
    late: Vec<u64>,
}

/// One limit. Share it as `Arc<Limiter>`.
pub struct Limiter {
    s: LimitSettings,
    places: Arc<Semaphore>,
    st: Mutex<State>,
    /// The callers of `Place::call`, each one of its own (from the top
    /// half, apart from the callers named by `Place::call_by`).
    callers: std::sync::atomic::AtomicU64,
}

/// A place: dropped, it is given back (or kept back, when the limit was
/// cut meanwhile).
pub struct Place {
    limiter: Arc<Limiter>,
    permit: Option<OwnedSemaphorePermit>,
}

/// How a call ended, as the limit reads it.
enum Felt {
    InTime,
    Late,
    NotAnswered,
    Nothing,
}

fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Limiter {
    pub fn new(s: LimitSettings) -> Arc<Limiter> {
        let ceiling = s.ceiling.max(1);
        let s = LimitSettings { ceiling, floor: s.floor.clamp(1, ceiling), ..s };
        Arc::new(Limiter {
            places: Arc::new(Semaphore::new(ceiling)),
            st: Mutex::new(State {
                limit: ceiling as f64,
                withheld: 0,
                owed: 0,
                round: 0,
                reason: Reason::Ceiling,
                cuts: 0,
                lowest: ceiling,
                late: Vec::new(),
            }),
            callers: std::sync::atomic::AtomicU64::new(1 << 63),
            s,
        })
    }

    pub fn settings(&self) -> LimitSettings {
        self.s
    }

    /// Waits for a place, in the order asked.
    pub async fn acquire(self: &Arc<Self>) -> Result<Place, AcquireError> {
        let permit = self.places.clone().acquire_owned().await?;
        Ok(Place { limiter: self.clone(), permit: Some(permit) })
    }

    /// No place is free now: a call waits.
    pub fn full(&self) -> bool {
        self.places.available_permits() == 0
    }

    pub fn state(&self) -> LimitState {
        let st = lock(&self.st);
        let limit = self.s.ceiling - st.withheld;
        LimitState {
            limit,
            ceiling: self.s.ceiling,
            in_flight: (limit + st.owed).saturating_sub(self.places.available_permits()),
            reason: st.reason,
            cuts: st.cuts,
            lowest: st.lowest,
        }
    }

    /// The round now: what a call begun now is counted in.
    fn round(&self) -> u64 {
        lock(&self.st).round
    }

    /// Makes the semaphore hold `limit` places: the difference held back
    /// or given out.
    fn settle(&self, st: &mut State) {
        let want = self.s.ceiling - (st.limit.floor() as usize).clamp(self.s.floor, self.s.ceiling);
        if want > st.withheld {
            let more = want - st.withheld;
            let taken = self.places.forget_permits(more);
            st.owed += more - taken;
        } else if want < st.withheld {
            let mut back = st.withheld - want;
            let paid = back.min(st.owed);
            st.owed -= paid;
            back -= paid;
            self.places.add_permits(back);
        }
        st.withheld = want;
        st.lowest = st.lowest.min(self.s.ceiling - want);
    }

    fn felt(&self, round: u64, who: u64, how: Felt) {
        let mut st = lock(&self.st);
        match how {
            Felt::Nothing => {}
            Felt::InTime => {
                if st.limit < self.s.ceiling as f64 {
                    // Never below the floor, which is at least one.
                    st.limit = (st.limit + self.s.step as f64 / st.limit).min(self.s.ceiling as f64);
                    st.reason = if st.limit >= self.s.ceiling as f64 { Reason::Ceiling } else { Reason::Climbing };
                    self.settle(&mut st);
                }
            }
            Felt::Late | Felt::NotAnswered => {
                if round != st.round {
                    return;
                }
                // One caller alone (a slow question) is no sign of the store.
                if !st.late.contains(&who) {
                    st.late.push(who);
                }
                if st.late.len() < self.s.late_callers {
                    return;
                }
                st.late.clear();
                st.round += 1;
                st.cuts += 1;
                st.reason = if matches!(how, Felt::Late) { Reason::Slow } else { Reason::NotAnswered };
                st.limit = (st.limit * self.s.keep_percent as f64 / 100.0).max(self.s.floor as f64);
                self.settle(&mut st);
            }
        }
    }
}

impl Place {
    /// A call of the store in this place: timed, and what it tells of the
    /// store taken into the limit.
    pub async fn call<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        F: Future<Output = Result<T, StoreError>>,
    {
        let who = self.limiter.callers.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.call_by(who, f).await
    }

    /// [`Place::call`] of the caller `who` (a connection): its late calls
    /// count once toward a cut (`STORE_LIMIT_LATE_CALLERS`).
    pub async fn call_by<T, F>(&self, who: u64, f: F) -> Result<T, StoreError>
    where
        F: Future<Output = Result<T, StoreError>>,
    {
        let l = &self.limiter;
        let round = l.round();
        let since = Instant::now();
        // The statements it sends, counted by the budget of its question: a
        // wide page is many rounds of them, each allowed `latency` (a
        // capacity test of a restart: pages of many point reads, each fast,
        // were judged whole against 500 ms, and the limit halved every
        // 1.4 s with the store at a third of its cores).
        let sent = || crate::budget::current().map_or(0, |b| b.spent().0);
        let before = sent();
        let r = f.await;
        let statements = usize::try_from(sent().saturating_sub(before)).unwrap_or(usize::MAX);
        let rounds = u32::try_from(statements.div_ceil(l.s.per_round.max(1)).max(1)).unwrap_or(u32::MAX);
        let how = match &r {
            Ok(_) if since.elapsed() > l.s.latency.saturating_mul(rounds) => Felt::Late,
            Ok(_) => Felt::InTime,
            Err(StoreError::Unavailable(_)) => Felt::NotAnswered,
            Err(_) => Felt::Nothing,
        };
        l.felt(round, who, how);
        r
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else { return };
        let mut st = lock(&self.limiter.st);
        if st.owed > 0 {
            st.owed -= 1;
            permit.forget();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> LimitSettings {
        LimitSettings { floor: 4, ceiling: 64, step: 1, latency: Duration::from_millis(100), per_round: 64, keep_percent: 50, late_callers: 1 }
    }

    #[tokio::test]
    async fn one_stall_cuts_once_and_answers_climb_back() {
        let l = Limiter::new(settings());
        let places: Vec<Place> = futures_util::future::join_all((0..64).map(|_| l.acquire())).await.into_iter().map(|p| p.unwrap()).collect();
        assert!(l.full());
        // Every call in flight times out together: one cut.
        let begun = Arc::new(tokio::sync::Barrier::new(places.len() + 1));
        let calls: Vec<_> = places
            .into_iter()
            .map(|p| {
                let begun = begun.clone();
                tokio::spawn(async move {
                    let _ = p
                        .call(async move {
                            begun.wait().await;
                            Err::<(), _>(StoreError::Unavailable("timeout".into()))
                        })
                        .await;
                    p
                })
            })
            .collect();
        begun.wait().await;
        let mut places = Vec::new();
        for c in calls {
            places.push(c.await.unwrap());
        }
        let s = l.state();
        assert_eq!((s.limit, s.cuts, s.reason), (32, 1, Reason::NotAnswered));
        drop(places);
        assert_eq!(l.places.available_permits(), 32, "the places owed were kept back");
        // A call of the round after the cut cuts again.
        let p = l.acquire().await.unwrap();
        let _ = p.call(async { Err::<(), _>(StoreError::Unavailable("timeout".into())) }).await;
        drop(p);
        assert_eq!(l.state().limit, 16);
        // Answers in time: a round of them adds one.
        for _ in 0..17 {
            let p = l.acquire().await.unwrap();
            p.call(async { Ok::<(), StoreError>(()) }).await.unwrap();
        }
        let s = l.state();
        assert_eq!((s.limit, s.reason), (17, Reason::Climbing));
        for _ in 0..5000 {
            let p = l.acquire().await.unwrap();
            p.call(async { Ok::<(), StoreError>(()) }).await.unwrap();
        }
        let s = l.state();
        assert_eq!((s.limit, s.reason, s.lowest), (64, Reason::Ceiling, 16));
        assert_eq!(l.places.available_permits(), 64);
    }

    #[tokio::test]
    async fn never_below_the_floor_and_other_errors_tell_nothing() {
        let l = Limiter::new(settings());
        for _ in 0..20 {
            let p = l.acquire().await.unwrap();
            let _ = p.call(async { Err::<(), _>(StoreError::Unavailable("down".into())) }).await;
        }
        assert_eq!(l.state().limit, 4);
        let p = l.acquire().await.unwrap();
        let _ = p.call(async { Err::<(), _>(StoreError::Other("a bad row".into())) }).await;
        assert_eq!(l.state().limit, 4);
    }

    /// A capacity test of a restart: a page of many point reads, each fast,
    /// was judged whole against the latency, and the limit halved every
    /// 1.4 s while the store used a third of its cores. A call is judged by
    /// the rounds of its statements: 640 in 600 ms (ten rounds of 64, 60 ms
    /// each) cut nothing; 64 in 150 ms (one round, slow) still cut.
    #[tokio::test(start_paused = true)]
    async fn a_wide_page_of_fast_statements_cuts_nothing_a_slow_one_does() {
        use crate::budget::{within, Budget};
        let l = Limiter::new(settings());
        let call = |n: usize, took: Duration| {
            let l = l.clone();
            async move {
                let p = l.acquire().await.unwrap();
                within(Budget::new(1_000_000, 1_000_000, usize::MAX), p.call(async {
                    for _ in 0..n {
                        crate::budget::statement()?;
                    }
                    tokio::time::sleep(took).await;
                    Ok::<(), StoreError>(())
                }))
                .await
                .unwrap();
            }
        };
        call(640, Duration::from_millis(600)).await;
        assert_eq!((l.state().cuts, l.state().limit), (0, 64), "ten rounds of fast statements: in time");
        call(64, Duration::from_millis(150)).await;
        assert_eq!((l.state().reason, l.state().limit), (Reason::Slow, 32), "one round, slow: cut");
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_answer_cuts() {
        let l = Limiter::new(settings());
        let p = l.acquire().await.unwrap();
        p.call(async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok::<(), StoreError>(())
        })
        .await
        .unwrap();
        assert_eq!(l.state().reason, Reason::Slow);
        assert_eq!(l.state().limit, 32);
    }

    /// A security review: one client's slow questions (a COUNT of a
    /// million items) cut the turns of every client to the floor. A cut
    /// needs `late_callers` different callers late in one round.
    #[tokio::test(start_paused = true)]
    async fn one_slow_caller_cuts_nothing_many_do() {
        let l = Limiter::new(LimitSettings { late_callers: 3, ..settings() });
        let slow = || async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok::<(), StoreError>(())
        };
        for _ in 0..50 {
            let p = l.acquire().await.unwrap();
            p.call_by(7, slow()).await.unwrap();
        }
        assert_eq!((l.state().limit, l.state().cuts), (64, 0), "one caller, however often late");
        for who in [1, 2] {
            let p = l.acquire().await.unwrap();
            p.call_by(who, slow()).await.unwrap();
        }
        assert_eq!((l.state().limit, l.state().cuts), (32, 1), "the third caller late in the round cuts");
        let p = l.acquire().await.unwrap();
        let _ = p.call_by(9, async { Err::<(), _>(StoreError::Unavailable("timeout".into())) }).await;
        assert_eq!(l.state().cuts, 1, "a new round needs its own callers");
    }
}
