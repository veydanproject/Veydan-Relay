// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The counters of `serve` beyond those of the sockets: what the clients
//! asked and wrote, what the writers answered, what the live bus brought.
//! One line in the log every `ADMIN_METRICS_SECS` (target
//! `vrelay::metrics`), as vguard wrote its own.

use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! counters {
    ($($(#[doc = $d:literal])+ $name:ident,)+) => {
        /// The counters, from the start of the process.
        #[derive(Default)]
        pub struct Counters {
            $($(#[doc = $d])+ pub $name: AtomicU64,)+
        }

        impl Counters {
            /// `name=value` pairs on one line.
            pub fn line(&self) -> String {
                let mut parts = Vec::new();
                $(parts.push(format!("{}={}", stringify!($name), self.$name.load(Ordering::Relaxed)));)+
                parts.join(" ")
            }
        }
    };
}

counters! {
    /// Text frames of the clients.
    frames,
    /// Questions run: REQ.
    reqs,
    /// COUNT.
    counts,
    /// NEG-OPEN.
    syncs,
    /// Questions held for a sign-in.
    held,
    /// Stored answers that failed (`CLOSED "error: …"`).
    read_failed,
    /// Reads of the store that found every turn of the relay taken.
    read_queued,
    /// Reads of the store asked again after the store did not answer.
    read_retried,
    /// Reads given up (no turn in time, or every try failed).
    read_busy,
    /// Reads of a stored answer that waited past `SUBS_READ_WAIT_MS` for
    /// their turn, and went on waiting.
    read_waited,
    /// Connections closed `1013 try again later` for a read given up.
    closed_busy,
    /// Stored events sent.
    stored_sent,
    /// Stored answers stopped by a REQ that replaced their id.
    answers_replaced,
    /// Pages of a merge of sources given back to wait for room holding none.
    answer_rewound,
    /// Events taken: to the queue.
    submitted,
    /// Events the queue knew from an earlier job, looked for in the store.
    resend_looked,
    /// Of them, not in the store: waited for as a job on its way.
    resend_unknown,
    /// Of those, no word in `BUS_STORED_TIMEOUT_MS`: `error:`, sent again.
    resend_unstored,
    /// Ephemeral events taken (live and the memory).
    ephemeral,
    /// Presence taken (live and the memory).
    presence,
    /// Presence questions asked of the beats every relay keeps
    /// (`PRESENCE_SHARED`).
    presence_recalls,
    /// The beats they brought.
    presence_recalled,
    /// Of them, not answered (the relay answered from its own memory).
    presence_recall_failed,
    /// Presence beats taken here that NATS did not take to keep.
    presence_remember_failed,
    /// The stream of the presence of the network made again after a
    /// restart of NATS.
    presence_stream_made,
    /// Looks at that stream that failed (not there and not made: the user
    /// of serve may not).
    presence_stream_missing,
    /// Presence questions of more addresses than
    /// `PRESENCE_RECALL_MAX_SUBJECTS`: answered from this relay's memory.
    presence_recall_broad,
    /// Presence questions that found no turn of a lookup within
    /// `PRESENCE_LOOKUP_MS` (`PRESENCE_RECALLS`, a connection's
    /// `SUBS_READS_PER_CONN`): answered from this relay's memory.
    presence_recall_busy,
    /// REQs refused for their live keys (`SUBS_MAX_KEYS_PER_SUB`,
    /// `SUBS_MAX_KEYS_PER_CONN`).
    keys_refused,
    /// REQs whose keys would pass `SUBS_MAX_KEYS`: the connection closed
    /// `1013`.
    keys_full,
    /// Events refused `rate-limited: slow down` (`LIMITS_*EVENTS*`,
    /// `LIMITS_EVENT_*_BYTES`) after their signature was checked: spent by
    /// another connection of the key or the address meanwhile.
    rate_limited,
    /// Events refused `rate-limited: slow down` before their id and
    /// signature were checked (every rate is looked at first, the events of
    /// the connection and of the address spent then): the most of them.
    rate_limited_unchecked,
    /// Stored answers that waited past `SUBS_READ_WAIT_MS` for room of
    /// `SUBS_ANSWER_BYTES` or a share of it (kept pending, never closed).
    answer_bytes_busy,
    /// Connections closed `1008 too slow` for another that needed the share
    /// of `SUBS_ANSWER_BYTES*` they held: an answer of each had waited
    /// `SUBS_ANSWER_STUCK_MS` for room in its queue while its socket took
    /// fewer than `SUBS_ANSWER_STUCK_BYTES`.
    answer_evicted,
    /// Stored answers (or what was asked again after one) that stopped at
    /// `SUBS_ANSWER_MAX_EVENTS`.
    answer_capped,
    /// Filters of a REQ that were the same as one before them: asked once.
    filters_collapsed,
    /// REQs refused for the live keys of their address
    /// (`SUBS_MAX_KEYS_PER_ADDR`, `SUBS_MAX_KEYS_PER_NET`).
    keys_addr_refused,
    /// REQs that waited for the rate of new keys (`SUBS_KEY_CHURN_*`,
    /// `SUBS_ADDR_KEY_CHURN_PER_MIN`).
    keys_churn_waited,
    /// The keys changed waiting for the bus grew past their bound: the
    /// keys heard were set by a walk of the index instead.
    nudges_reconciled,
    /// Connections closed `1008 too slow` by a catch-up they did not read.
    catchup_slow_closed,
    /// Syncs answered `NEG-ERR` for no turn of the store in time (the app
    /// asks by a REQ).
    syncs_busy,
    /// Questions refused for what they would cost the store
    /// (`STORE_MAX_STATEMENTS`, `STORE_MAX_READ_BYTES`, the rows of a sync).
    questions_refused,
    /// Syncs refused for their items (`LIMITS_MAX_SYNC_ITEMS*`).
    syncs_refused,
    /// Heavy questions read (`SUBS_HEAVY_READS`).
    heavy_reads,
    /// Tries of a stored answer given up at `SUBS_READ_DEADLINE_MS`.
    read_deadline,
    /// Subscriptions closed `restricted:` because their key is no member
    /// any more (team mode).
    members_closed,
    /// Submits tried again that the queue knew (it took the try before):
    /// waited for the writer's word, not answered `duplicate:`.
    submit_retry_known,
    /// Answers of the writers: stored.
    ok_stored,
    /// Duplicates.
    ok_duplicate,
    /// Older than what is kept.
    ok_older,
    /// Refused by a writer.
    ok_refused,
    /// Answered later than `BUS_STORED_TIMEOUT_MS` (a writer behind, the
    /// event in the queue all along).
    ok_late,
    /// Taken by the queue, no word of a writer in `BUS_QUEUED_WAIT_SECS`:
    /// waited for no more.
    ok_unanswered,
    /// Answered `OK true` at `BUS_STORED_TIMEOUT_MS` without a word: its own
    /// live copy had come back to its connection, so it is stored.
    ok_seen,
    /// Answered `OK true` without a word: found in the store after the
    /// connection of the answers came back.
    ok_checked,
    /// The queue refused or was not reached in `BUS_STORED_TIMEOUT_MS`.
    submit_failed,
    /// Submits tried again (the queue not there for a moment).
    submit_retried,
    /// Events refused at once: the waiting room of the submits was full.
    submit_crowded,
    /// Live events from the bus.
    live_events,
    /// Frames of live events handed to connections.
    live_frames,
    /// Live events held back behind a stored answer.
    live_held,
    /// Subscriptions whose live events held behind a stored answer went
    /// past `NET_CLIENT_QUEUE_FRAMES`: the rest were dropped, and asked of
    /// the store again after the answer (no connection is closed for it).
    live_overflow,
    /// Those questions asked again.
    live_reasked,
    /// The events they sent.
    live_resent,
    /// Gaps of the live bus (a reconnect, events lost).
    gaps,
    /// Rounds of catching up after gaps.
    gap_rounds,
    /// Questions to the store of the catch-ups.
    gap_reasked,
    /// Of them, not read.
    gap_failed,
    /// Events sent by the catch-ups (missed live).
    gap_sent,
    /// Subscriptions whose catch-up after a gap of the live bus read
    /// `SUBS_GAP_MAX_EVENTS` of a filter: older events may have been left.
    gap_capped,
    /// Gaps of other regions opened (no beat for `REGION_SILENCE_MS`).
    region_gaps_opened,
    /// Of them, closed (a beat came back).
    region_gaps_closed,
    /// Breaks of the live stream of other regions shorter than
    /// `REGION_SILENCE_MS`, a catch-up each: beats of
    /// a relay there lost on the way (a jump).
    region_breaks_jump,
    /// The same: a relay there beats in a new session of its NATS (an
    /// epoch).
    region_breaks_epoch,
    /// The same: this relay's own live connection lost and back, one for
    /// each peer.
    region_breaks_own,
    /// Catch-ups of a region asked by a gap or a break.
    region_catchups,
    /// Gaps or breaks joined to a catch-up that waited: its window widened,
    /// no round more.
    region_catchups_joined,
    /// Trailing passes of the catch-ups of a region: the same window read
    /// again once its writers were done and the interest back (rounds in
    /// `region_rounds` too).
    region_trailing,
    /// The events they sent (in `region_sent` too): stored after the first
    /// pass read them.
    region_trailing_sent,
    /// Trailing passes of the catch-ups of the live bus, once its
    /// subscriptions were held again.
    gap_trailing,
    /// The events they sent (in `gap_sent` too).
    gap_trailing_sent,
    /// Pages of this datacenter the catch-ups of the live bus read (one
    /// question a key, out of the turns of the clients).
    gap_pages,
    /// Connections closed `1013` because a catch-up of theirs was given up
    /// (its store could not be read): they come back and ask again.
    catchup_given_up_closed,
    /// Pages of a catch-up that came back empty while the store told more
    /// (left for the next round, never taken for the end).
    catchup_empty_pages,
    /// Live copies not sent a subscription because a catch-up had sent it
    /// the event from the store before the copy came.
    live_caught,
    /// Times the live connection came back (`Gaps::reconnects`).
    reconnects,
    /// Of them, the latest whose subscriptions the server held again (a
    /// PING after them answered: `Gaps::resubscribed`).
    resubscribed,
    /// Questions of a catch-up the store refused (`STORE_MAX_*`, a shape it
    /// does not read): their subscriptions miss what they held.
    catchup_unsupported,
    /// Rounds of the catch-up of a region gap, from its datacenter.
    region_rounds,
    /// Of them, ended by a read of that datacenter that failed (tried again
    /// later, or given up).
    region_rounds_failed,
    /// Events those rounds sent (in `gap_sent` too).
    region_sent,
    /// Subscriptions whose catch-up of a region read
    /// `REGION_CATCHUP_MAX_EVENTS` of a filter: older events may have been
    /// left.
    region_capped,
    /// Times no beat of this region was heard for `REGION_SILENCE_MS`: the
    /// stall was here, and no gap of another region was judged meanwhile.
    region_quiet,
    /// Second looks of a REQ that made this relay listen to a new key
    /// (`REGION_SECOND_LOOK_MS`).
    second_looks,
    /// The events they sent: neither its answer nor the live side had.
    second_look_sent,
    /// Stored answers merged with another region's datacenter
    /// (`REGION_SETTLE_SECS`).
    region_merged,
    /// Reads of another region's datacenter that failed (a catch-up, a
    /// merge).
    region_reads_failed,
    /// Requests to the statistics endpoint.
    stats_requests,
    /// Sketches of a day written to the store.
    stats_flushes,
    /// Sketches of a day not written or not read (tried again at the next
    /// tick).
    stats_flush_failed,
    /// Last seen written.
    last_seen_written,
    /// Keys due a write of last seen left for the next sweep: the rate was
    /// spent.
    last_seen_deferred,
    /// Writes of last seen dropped: the queue was full.
    last_seen_dropped,
    /// Keys signed in, never active, gone before `STATS_LAST_SEEN_FIRST_SECS`:
    /// no last seen written.
    last_seen_skipped,
    /// Keys forgotten by `/stats/v1/forget`.
    last_seen_forgotten,
    /// Writes of last seen the store did not take.
    last_seen_failed,
}

pub fn add(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

pub fn add_n(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}
