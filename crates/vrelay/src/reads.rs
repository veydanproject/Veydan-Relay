// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The turns of the store for the stored answers (a REQ, a COUNT, a
//! NEG-OPEN, a catch-up after a gap): admission, not failure.
//!
//! - At most `SUBS_READ_CONCURRENCY` reads at once for the relay, and of
//!   them at most `SUBS_READS_PER_CONN` for one connection. A read waits
//!   for its connection's turn, then for the relay's; both queues are in
//!   the order asked, so a connection with sixty subscriptions has four in
//!   the relay's queue at most and the others' turns come between its own.
//!   A question that waits is no failure: the client has its EOSE later.
//! - A read the store did not answer (not reached, its request timeout) is
//!   asked again `SUBS_READ_TRIES` times in all, with a wait doubled from
//!   `SUBS_READ_RETRY_FIRST_MS`, a turn each time.
//! - What it could not read within `SUBS_READ_WAIT_MS` of waiting, or in
//!   its tries, is [`Failed::Busy`]: the connection is closed `1013 try
//!   again later`, and the app comes back and asks everything again. A
//!   `CLOSED "error: …"` would end the subscription in the app (nostr-sdk
//!   0.45 removes a subscription closed with `error:` and never asks it
//!   again on that connection), so a live connection would hear nothing of
//!   it from then on.

use std::future::Future;

use tokio::time::{timeout_at, Instant};
use vrelay_store::StoreError;

use crate::metrics::add;
use crate::relay::{Relay, Shared};

/// Why a stored answer has none.
#[derive(Debug)]
pub(crate) enum Failed {
    /// A shape the tables do not serve: `CLOSED "unsupported: …"`.
    Unsupported(String),
    /// The store answered with an error that asking again would not mend:
    /// `CLOSED "error: …"`.
    Broken(StoreError),
    /// Not read in time: the connection is closed to come back later.
    Busy(String),
}

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failed::Unsupported(w) => write!(f, "unsupported: {w}"),
            Failed::Broken(e) => write!(f, "{e}"),
            Failed::Busy(w) => write!(f, "not read in time: {w}"),
        }
    }
}

impl Relay {
    /// A read of the store for a stored answer of `sh`, in its turn.
    pub(crate) async fn read<T, F, Fut>(&self, sh: &Shared, ask: F) -> Result<T, Failed>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, StoreError>>,
    {
        self.read_tries(sh, self.live.get().subs.read_tries, false, ask).await
    }

    /// A heavy read (a sync's items, a peer's COUNT, a REQ of more than
    /// `SUBS_HEAVY_IDS` ids): in its connection's turn and one of the
    /// `SUBS_HEAVY_READS` turns, never one of the usual questions', and
    /// out of the limit that follows the store (a heavy question is slow by
    /// its size, not by the store's load).
    pub(crate) async fn read_heavy<T, F, Fut>(&self, sh: &Shared, ask: F) -> Result<T, Failed>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, StoreError>>,
    {
        add(&self.counters.heavy_reads);
        self.read_tries(sh, self.live.get().subs.read_tries, true, ask).await
    }

    /// One read of a page in another region's datacenter, of no
    /// connection, asked once: a question of the catch-up of a region gap
    /// (catchup.rs), which serves every subscription of its key and goes on
    /// from where it stopped in a later round. Out of this datacenter's
    /// turns and its limit, as the settle's reads are (answer.rs,
    /// `read_remote`): a read across the ocean is slow by its round trips,
    /// and held a turn here, and taught the limit that this store was slow
    /// (a load test: the limit fell to its floor, and every round died at
    /// `SUBS_READ_DEADLINE_MS`). The round bounds how many are in flight
    /// (`SUBS_GAP_QUERIES`); each has `REGION_CATCHUP_READ_DEADLINE_MS`.
    pub(crate) async fn read_region<T, Fut>(&self, ask: Fut) -> Result<T, Failed>
    where
        Fut: Future<Output = Result<T, StoreError>>,
    {
        let wait = self.live.get().region.catchup_read_deadline_ms;
        catchup_answer(tokio::time::timeout(wait, ask).await, "REGION_CATCHUP_READ_DEADLINE_MS", wait)
    }

    /// One read of this datacenter for a question of the catch-up of the
    /// live bus (catchup.rs): the relay's own duty, not a client's question,
    /// so out of the turns of a connection and of an address (all the
    /// clients behind one carrier's NAT had eight turns for the catch-up of
    /// every one of them: 67 s in a test of two regions). It takes a place of the
    /// relay's limit of the store (`SUBS_READ_CONCURRENCY`, adaptive), as
    /// every read of this datacenter does, within `SUBS_READ_DEADLINE_MS`;
    /// the round bounds how many are in flight (`SUBS_GAP_QUERIES`).
    pub(crate) async fn read_local<T, Fut>(&self, ask: Fut) -> Result<T, Failed>
    where
        Fut: Future<Output = Result<T, StoreError>>,
    {
        let wait = self.live.get().subs.read_deadline_ms;
        let end = Instant::now() + self.live.get().subs.read_wait_ms;
        let Ok(Ok(place)) = timeout_at(end, self.reads.acquire()).await else {
            return Err(Failed::Busy("no place of the store within SUBS_READ_WAIT_MS".into()));
        };
        catchup_answer(tokio::time::timeout(wait, place.call(ask)).await, "SUBS_READ_DEADLINE_MS", wait)
    }
}

/// What a read of a catch-up came to.
fn catchup_answer<T>(r: Result<Result<T, StoreError>, tokio::time::error::Elapsed>, deadline: &str, wait: std::time::Duration) -> Result<T, Failed> {
    match r {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(StoreError::Unsupported(why))) => Err(Failed::Unsupported(why)),
        Ok(Err(e @ StoreError::Unavailable(_))) => Err(Failed::Busy(format!("1 try: {e}"))),
        Ok(Err(e)) => Err(Failed::Broken(e)),
        Err(_) => Err(Failed::Busy(format!("no answer within {deadline} ({} ms)", wait.as_millis()))),
    }
}

impl Relay {

    /// `ask` within `SUBS_READ_DEADLINE_MS`; past it, a try the store did
    /// not answer.
    async fn deadline<T, Fut>(&self, ask: Fut) -> Result<T, StoreError>
    where
        Fut: Future<Output = Result<T, StoreError>>,
    {
        let wait = self.live.get().subs.read_deadline_ms;
        match tokio::time::timeout(wait, ask).await {
            Ok(r) => r,
            Err(_) => {
                add(&self.counters.read_deadline);
                Err(StoreError::Unavailable(format!("no answer within SUBS_READ_DEADLINE_MS ({} ms)", wait.as_millis())))
            }
        }
    }

    /// [`Relay::read`] tried at most `most` times.
    pub(crate) async fn read_tries<T, F, Fut>(&self, sh: &Shared, most: usize, heavy: bool, mut ask: F) -> Result<T, Failed>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, StoreError>>,
    {
        let c = self.live.get();
        let s = &c.subs;
        let until = Instant::now() + s.read_wait_ms;
        let mut delay = s.read_retry_first_ms;
        let mut tries = 0usize;
        let who = sh.out.conn_id();
        loop {
            if !heavy && self.reads.full() {
                add(&self.counters.read_queued);
            }
            // The connection's turn, then its address's (the many connections
            // of one address queue behind each other, not before the other
            // addresses), then the relay's.
            let mut waits = std::pin::pin!(async {
                let mine = sh.reads.acquire().await;
                let addr = if heavy { sh.holder.addr.heavy.acquire().await } else { sh.holder.addr.reads.acquire().await };
                let all = if heavy { Turn::Heavy(self.heavy.clone().acquire_owned().await.ok()) } else { Turn::Usual(self.reads.acquire().await.ok()) };
                (mine, addr, all)
            });
            // A stored answer waits for its turn as long as its connection is
            // open (its task ends with it): turns taken by others are a queue,
            // not a store that cannot answer, and closing it `1013` made the
            // client come back and ask everything again (a capacity test of a
            // restart under 20 000 clients: 52 653 closes, each a new
            // connection that asked again, and no convergence). A heavy
            // question (a sync) is refused past `SUBS_READ_WAIT_MS` as before:
            // the app asks by a REQ.
            let turn = match timeout_at(until, waits.as_mut()).await {
                Err(_) if !heavy => {
                    add(&self.counters.read_waited);
                    Ok(waits.await)
                }
                t => t,
            };
            let permits = match turn {
                Ok((Ok(mine), Ok(addr), all)) if all.held() => (mine, addr, all),
                Ok(_) => return Err(Failed::Busy("the relay is stopping".into())),
                Err(_) => {
                    add(&self.counters.read_busy);
                    return Err(Failed::Busy(format!("no turn of the store in {} ms", s.read_wait_ms.as_millis())));
                }
            };
            tries += 1;
            let r = match &permits.2 {
                // One caller's slow reads count once toward a cut of the
                // limit (`STORE_LIMIT_LATE_CALLERS`).
                Turn::Usual(Some(place)) => place.call_by(who, self.deadline(ask())).await,
                _ => self.deadline(ask()).await,
            };
            match r {
                Ok(v) => return Ok(v),
                Err(StoreError::Unsupported(why)) => return Err(Failed::Unsupported(why)),
                Err(e @ StoreError::Unavailable(_)) if tries >= most => {
                    add(&self.counters.read_busy);
                    return Err(Failed::Busy(format!("{tries} tries: {e}")));
                }
                Err(StoreError::Unavailable(why)) => {
                    add(&self.counters.read_retried);
                    vrelay_config::rare!(warn, tries, "a stored answer was not read, asked again: {why}");
                }
                Err(e) => return Err(Failed::Broken(e)),
            }
            drop(permits);
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2);
        }
    }
}

/// A turn of the store: one of the limit that follows it, or a heavy one.
enum Turn {
    Usual(Option<vrelay_store::Place>),
    Heavy(Option<tokio::sync::OwnedSemaphorePermit>),
}

impl Turn {
    fn held(&self) -> bool {
        match self {
            Turn::Usual(p) => p.is_some(),
            Turn::Heavy(p) => p.is_some(),
        }
    }
}
