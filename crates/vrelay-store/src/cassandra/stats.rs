// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The tables of the statistics endpoint:
//! `stats_day` and `stats_last_seen`, made by `vrelay migrate` (schema.rs).
//!
//! The statements are prepared by their first use, not at the open of the
//! store: a relay whose keyspace has not had the migrate that made these
//! tables serves its clients as before, and its statistics fail until it
//! has (and are prepared then, with no restart). The consistency is the
//! store's (`STORE_WRITE_CONSISTENCY`, `STORE_READ_CONSISTENCY`,
//! `LOCAL_QUORUM` by default), in this datacenter: a read of last seen
//! sees what this datacenter's relays confirmed and what the other
//! datacenters' writes have brought here, never waits for another region.

use scylla::client::session::Session;
use scylla::statement::prepared::PreparedStatement;
use scylla::statement::Consistency;
use scylla::value::{CqlDate, CqlTimestamp};
use vrelay_config::Config;

use super::{consistency, fail, other};
use crate::{DayRow, StoreError};

/// A `date` of CQL counts days from 2^31 days before 1970.
const DATE_ZERO: u32 = 1 << 31;

pub(crate) struct StatsStmts {
    day_put: PreparedStatement,
    days_get: PreparedStatement,
    seen_put: PreparedStatement,
    seen_get: PreparedStatement,
    seen_forget: PreparedStatement,
}

fn date(day: u64) -> CqlDate {
    CqlDate(DATE_ZERO.saturating_add(u32::try_from(day).unwrap_or(u32::MAX - DATE_ZERO)))
}

fn day_of(d: CqlDate) -> u64 {
    u64::from(d.0.saturating_sub(DATE_ZERO))
}

fn ttl(secs: u64) -> i32 {
    i32::try_from(secs).unwrap_or(i32::MAX)
}

impl StatsStmts {
    pub(crate) async fn prepare(session: &Session, cfg: &Config) -> Result<StatsStmts, StoreError> {
        let ks = &cfg.store.keyspace;
        let p = |text: String, c: Consistency| async move {
            let mut st = session.prepare(text).await.map_err(|e| match e {
                scylla::errors::PrepareError::ConnectionPoolError(e) => StoreError::Unavailable(e.to_string()),
                e => StoreError::Unavailable(format!("the tables of the statistics are not there or differ (vrelay migrate): {e}")),
            })?;
            st.set_consistency(c);
            st.set_is_idempotent(true);
            Ok::<_, StoreError>(st)
        };
        let (write, read) = (consistency(cfg.store.write_consistency), consistency(cfg.store.read_consistency));
        Ok(StatsStmts {
            day_put: p(format!("INSERT INTO {ks}.stats_day (node, epoch, day, sketch, updated_at) VALUES (?, ?, ?, ?, ?) USING TTL ?"), write).await?,
            days_get: p(
                format!("SELECT day, sketch, updated_at FROM {ks}.stats_day WHERE node = ? AND epoch = ? AND day >= ? AND day <= ?"),
                read,
            )
            .await?,
            seen_put: p(format!("INSERT INTO {ks}.stats_last_seen (pubkey, seen_at) VALUES (?, ?) USING TTL ? AND TIMESTAMP ?"), write).await?,
            seen_get: p(format!("SELECT pubkey, seen_at FROM {ks}.stats_last_seen WHERE pubkey IN ?"), read).await?,
            // At LOCAL_QUORUM whatever the settings: a forget is read back at once.
            seen_forget: p(format!("DELETE FROM {ks}.stats_last_seen USING TIMESTAMP ? WHERE pubkey IN ?"), Consistency::LocalQuorum).await?,
        })
    }
}

fn epoch_int(epoch: u64) -> Result<i32, StoreError> {
    i32::try_from(epoch).map_err(|_| other(format!("the period {epoch} does not fit an int")))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn day_put(session: &Session, st: &StatsStmts, node: &str, epoch: u64, day: u64, sketch: &[u8], ttl_secs: u64, now_ms: i64) -> Result<(), StoreError> {
    session
        .execute_unpaged(&st.day_put, (node, epoch_int(epoch)?, date(day), sketch, CqlTimestamp(now_ms), ttl(ttl_secs)))
        .await
        .map_err(fail)?;
    Ok(())
}

pub(crate) async fn days(session: &Session, st: &StatsStmts, node: &str, epoch: u64, from: u64, to: u64) -> Result<Vec<DayRow>, StoreError> {
    let res = session.execute_unpaged(&st.days_get, (node, epoch_int(epoch)?, date(from), date(to))).await.map_err(fail)?;
    let rows = res.into_rows_result().map_err(fail)?;
    let mut out = Vec::new();
    for row in rows.rows::<(CqlDate, Option<Vec<u8>>, Option<CqlTimestamp>)>().map_err(fail)? {
        let (d, sketch, at) = row.map_err(|e| other(e.to_string()))?;
        if let Some(sketch) = sketch {
            out.push(DayRow { day: day_of(d), sketch, updated_at_ms: at.map_or(0, |t| t.0) });
        }
    }
    Ok(out)
}

pub(crate) async fn seen_put(session: &Session, st: &StatsStmts, pubkey: &[u8; 32], seen_at: u64, ttl_secs: u64) -> Result<(), StoreError> {
    let ms = i64::try_from(seen_at.saturating_mul(1000)).unwrap_or(i64::MAX);
    // The write time of the cell is the time seen, in microseconds: of two
    // writes of one key the later time stays, in whatever order they come.
    let us = ms.saturating_mul(1000);
    session.execute_unpaged(&st.seen_put, (&pubkey[..], CqlTimestamp(ms), ttl(ttl_secs), us)).await.map_err(fail)?;
    Ok(())
}

/// The last seen of `keys` deleted at `now_us`: the tombstone wins over every
/// write before (a write carries the time it tells as its own, `seen_put`), and
/// a later sign-in writes again.
pub(crate) async fn seen_forget(session: &Session, st: &StatsStmts, keys: &[[u8; 32]], now_us: i64) -> Result<(), StoreError> {
    let list: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
    session.execute_unpaged(&st.seen_forget, (now_us, list)).await.map_err(fail)?;
    Ok(())
}

pub(crate) async fn seen_get(session: &Session, st: &StatsStmts, keys: &[[u8; 32]]) -> Result<Vec<([u8; 32], u64)>, StoreError> {
    let list: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
    let res = session.execute_unpaged(&st.seen_get, (list,)).await.map_err(fail)?;
    let rows = res.into_rows_result().map_err(fail)?;
    let mut out = Vec::new();
    for row in rows.rows::<(Vec<u8>, Option<CqlTimestamp>)>().map_err(fail)? {
        let (pk, at) = row.map_err(|e| other(e.to_string()))?;
        let (Ok(pk), Some(at)) = (<[u8; 32]>::try_from(pk.as_slice()), at) else { continue };
        out.push((pk, u64::try_from(at.0 / 1000).unwrap_or(0)));
    }
    Ok(out)
}

pub(crate) async fn cluster_name(session: &Session) -> Result<Option<String>, StoreError> {
    let res = session.query_unpaged("SELECT cluster_name FROM system.local", ()).await.map_err(fail)?;
    let rows = res.into_rows_result().map_err(fail)?;
    let first = rows.rows::<(Option<String>,)>().map_err(fail)?.next();
    match first {
        Some(row) => Ok(row.map_err(|e| other(e.to_string()))?.0),
        None => Ok(None),
    }
}
