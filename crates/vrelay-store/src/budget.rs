// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! What one question may cost the store, every filter, page and try
//! together (a security review: `STORE_MAX_ROWS_SCANNED` counted the rows
//! of one filter, not the statements nor the empty partitions, and each try
//! was asked four times: a REQ of 4 000 `#s` values over 782 days of one
//! author cost 112 000 statements for an empty answer).
//!
//! The caller runs a question in [`within`]; every statement and every row
//! the store reads meanwhile, in that task, is counted against it. Past a
//! bound the read fails [`StoreError::Unsupported`] (the question is one no
//! app asks), or, for the rows, the walk stops with what it found as
//! `STORE_MAX_ROWS_SCANNED` always did ([`Budget::rows_left`]). A read with
//! no budget around it (the writer, the export) is not counted.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::StoreError;

/// The bounds of one question and what it spent.
pub struct Budget {
    statements: AtomicU64,
    rows: AtomicU64,
    bytes: AtomicU64,
    max_statements: u64,
    max_rows: u64,
    max_bytes: u64,
    /// What a store keeps of a page for the next page of the question
    /// (the walks of Cassandra, where they stopped), by a key of its own.
    carry: Mutex<VecDeque<(u64, Box<dyn Any + Send>)>>,
}

impl std::fmt::Debug for Budget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Budget").field("spent", &self.spent()).finish()
    }
}

tokio::task_local! {
    static BUDGET: Arc<Budget>;
}

impl Budget {
    pub fn new(max_statements: usize, max_rows: usize, max_bytes: usize) -> Arc<Budget> {
        Arc::new(Budget {
            statements: AtomicU64::new(0),
            rows: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            max_statements: max_statements as u64,
            max_rows: max_rows as u64,
            max_bytes: max_bytes as u64,
            carry: Mutex::default(),
        })
    }

    /// The bounds of the settings (`STORE_MAX_STATEMENTS`,
    /// `STORE_MAX_ROWS_SCANNED`, `STORE_MAX_READ_BYTES`).
    pub fn of(c: &vrelay_config::Config) -> Arc<Budget> {
        Budget::new(c.store.max_statements, c.store.max_rows_scanned.max(1), c.store.max_read_bytes)
    }

    /// The bounds of the items of one sync: its own rows
    /// (`STORE_MAX_SYNC_ROWS_SCANNED`), the same statements.
    pub fn of_sync(c: &vrelay_config::Config) -> Arc<Budget> {
        Budget::new(c.store.max_statements, c.store.max_sync_rows_scanned.max(1), usize::MAX)
    }

    /// What was spent: statements, rows, bytes.
    pub fn spent(&self) -> (u64, u64, u64) {
        (self.statements.load(Ordering::Relaxed), self.rows.load(Ordering::Relaxed), self.bytes.load(Ordering::Relaxed))
    }

    /// The rows still to be read.
    pub fn rows_left(&self) -> u64 {
        self.max_rows.saturating_sub(self.rows.load(Ordering::Relaxed))
    }

    /// Whether every row the question may read is read.
    pub fn rows_spent(&self) -> bool {
        self.rows_left() == 0
    }
}

/// Runs `f` with `b` as the budget of every read of the store in it.
pub async fn within<F: Future>(b: Arc<Budget>, f: F) -> F::Output {
    BUDGET.scope(b, f).await
}

/// The budget of this task, if any.
pub fn current() -> Option<Arc<Budget>> {
    BUDGET.try_with(|b| b.clone()).ok()
}

/// What the page before left under `key` in the budget of this task, taken.
pub(crate) fn take_carry(key: u64) -> Option<Box<dyn Any + Send>> {
    BUDGET
        .try_with(|b| {
            let mut c = b.carry.lock().unwrap_or_else(|p| p.into_inner());
            let at = c.iter().position(|(k, _)| *k == key)?;
            c.remove(at).map(|(_, v)| v)
        })
        .ok()
        .flatten()
}

/// `value` kept under `key` for the next page, the newest `most` at most;
/// nothing without a budget (no question to go on).
pub(crate) fn keep_carry(key: u64, value: Box<dyn Any + Send>, most: usize) {
    let _ = BUDGET.try_with(|b| {
        let mut c = b.carry.lock().unwrap_or_else(|p| p.into_inner());
        c.retain(|(k, _)| *k != key);
        while c.len() >= most.max(1) {
            c.pop_front();
        }
        c.push_back((key, value));
    });
}

/// One statement is to be sent: past `STORE_MAX_STATEMENTS` of the
/// question, refused.
pub(crate) fn statement() -> Result<(), StoreError> {
    let over = BUDGET
        .try_with(|b| b.statements.fetch_add(1, Ordering::Relaxed) >= b.max_statements)
        .unwrap_or(false);
    if over {
        return Err(StoreError::Unsupported("the question asks the store more than STORE_MAX_STATEMENTS statements".into()));
    }
    Ok(())
}

/// A row of `bytes` of text read; whether the question may read more.
/// Past `STORE_MAX_READ_BYTES` the question is refused.
pub(crate) fn row(bytes: usize) -> Result<bool, StoreError> {
    let (rows_ok, bytes_ok) = BUDGET
        .try_with(|b| {
            let rows = b.rows.fetch_add(1, Ordering::Relaxed) + 1;
            let read = b.bytes.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
            (rows < b.max_rows, read <= b.max_bytes)
        })
        .unwrap_or((true, true));
    if !bytes_ok {
        return Err(StoreError::Unsupported("the question reads more than STORE_MAX_READ_BYTES of the store".into()));
    }
    Ok(rows_ok)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_question_is_counted_over_its_reads_and_nothing_outside_one() {
        assert!(statement().is_ok() && row(10).unwrap(), "no budget: nothing counted");
        let b = Budget::new(3, 2, 100);
        let r = within(b.clone(), async {
            statement()?;
            statement()?;
            statement()?;
            statement()
        })
        .await;
        assert!(matches!(r, Err(StoreError::Unsupported(_))), "the fourth statement is refused");
        let more = within(b.clone(), async { (row(10).unwrap(), row(10).unwrap()) }).await;
        assert_eq!(more, (true, false), "the second row is the last");
        assert!(within(b.clone(), async { row(200) }).await.is_err(), "past the bytes");
        assert_eq!(b.spent().0, 4);
    }
}
