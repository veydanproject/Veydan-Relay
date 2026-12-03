// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Reading the indexes newest first: one walk per key (a tag value or an
//! author) goes down its buckets, reads every shard (and table) of a bucket
//! as a paged stream and merges them; the walks of several keys are merged
//! again. Everything is in the order of the answers, `created_at`
//! descending then the id, as the clustering order of the tables, so a
//! merge only ever compares heads.

use std::collections::VecDeque;

use futures_util::future::try_join_all;
use futures_util::StreamExt;
use scylla::client::pager::TypedRowStream;
use scylla::statement::prepared::PreparedStatement;
use vrelay_proto::{EventId, PubKey};

use super::{fail, other, Inner, Key};
use crate::StoreError;

/// A row of an index: what checks it and, when asked for, the text.
#[derive(Debug, Clone)]
pub(super) struct Row {
    pub created_at: i64,
    pub id: EventId,
    pub kind: i32,
    pub pubkey: PubKey,
    pub expires: Option<i64>,
    pub json: Option<String>,
    /// The write time of the row, when asked for.
    pub written: Option<i64>,
}

type LightRow = (i64, Vec<u8>, i32, Vec<u8>, Option<i64>);
type FullRow = (i64, Vec<u8>, i32, Vec<u8>, Option<i64>, Option<String>);
type ArrivedRow = (i64, Vec<u8>, i32, Vec<u8>, Option<i64>, Option<i64>);

fn bytes32(v: &[u8]) -> Result<[u8; 32], StoreError> {
    v.try_into().map_err(|_| other("a key of the wrong length in the store"))
}

fn light(r: LightRow) -> Result<Row, StoreError> {
    Ok(Row { created_at: r.0, id: EventId(bytes32(&r.1)?), kind: r.2, pubkey: PubKey(bytes32(&r.3)?), expires: r.4, json: None, written: None })
}

fn arrived(r: ArrivedRow) -> Result<Row, StoreError> {
    let mut row = light((r.0, r.1, r.2, r.3, r.4))?;
    row.written = r.5;
    Ok(row)
}

fn full(r: FullRow) -> Result<Row, StoreError> {
    let mut row = light((r.0, r.1, r.2, r.3, r.4))?;
    row.json = r.5;
    Ok(row)
}

enum Pager {
    Light(TypedRowStream<LightRow>),
    Full(TypedRowStream<FullRow>),
    Arrived(TypedRowStream<ArrivedRow>),
}

/// One partition read: a stream and its next row.
struct Part {
    pager: Pager,
    head: Option<Row>,
}

impl Part {
    async fn advance(&mut self) -> Result<(), StoreError> {
        self.head = match &mut self.pager {
            Pager::Light(s) => s.next().await.transpose().map_err(fail)?.map(light).transpose()?,
            Pager::Full(s) => s.next().await.transpose().map_err(fail)?.map(full).transpose()?,
            Pager::Arrived(s) => s.next().await.transpose().map_err(fail)?.map(arrived).transpose()?,
        };
        Ok(())
    }
}

/// Which index tables a walk reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Table {
    ByTag,
    AddrTag,
    ByAuthor,
}

/// The bounds of a walk.
#[derive(Debug, Clone, Copy)]
pub(super) struct Range {
    pub since: i64,
    pub until: i64,
    /// Rows of a page of each partition stream.
    pub page: i32,
    /// Rows without the text.
    pub light: bool,
    /// Only rows written at this time or later (microseconds), without the
    /// text.
    pub arrived: Option<i64>,
}

/// The walk of one key down its buckets.
pub(super) struct Walk {
    key: Key,
    tables: Vec<Table>,
    range: Range,
    /// The buckets left, newest first, with their shards.
    buckets: VecDeque<(i32, i32)>,
    parts: Vec<Part>,
    listed: bool,
}

impl Walk {
    pub fn new(key: Key, tables: Vec<Table>, range: Range) -> Walk {
        Walk { key, tables, range, buckets: VecDeque::new(), parts: Vec::new(), listed: false }
    }

    /// The buckets of the key in the range, from its marks.
    async fn list(&mut self, inner: &Inner) -> Result<(), StoreError> {
        let lo = inner.bucket_of(self.range.since);
        let hi = inner.bucket_of(self.range.until);
        let rows: Vec<(i32, Option<i32>)> = inner.marks(&self.key, lo, hi).await?;
        for (bucket, shards) in rows {
            let shards = shards.unwrap_or(1).max(1);
            match self.buckets.back_mut() {
                Some((b, s)) if *b == bucket => *s = (*s).max(shards),
                _ => self.buckets.push_back((bucket, shards)),
            }
        }
        self.listed = true;
        Ok(())
    }

    /// Whether the rows of `table` come without their text. Those of
    /// `addr_tag` never do: of the versions of one address the newest alone
    /// is given, told by its `d`, which only the text holds (mod.rs,
    /// `newest_only`).
    fn light(&self, table: Table) -> bool {
        self.range.light && table != Table::AddrTag
    }

    fn statement(&self, inner: &Inner, table: Table) -> PreparedStatement {
        let s = &inner.stmts;
        let mut st = match (table, self.light(table)) {
            _ if self.range.arrived.is_some() => match table {
                Table::ByTag => s.by_tag_read_arrived.clone(),
                Table::AddrTag => s.addr_tag_read_arrived.clone(),
                Table::ByAuthor => s.by_author_read_arrived.clone(),
            },
            (Table::ByTag, false) => s.by_tag_read.clone(),
            (Table::ByTag, true) => s.by_tag_read_light.clone(),
            (Table::AddrTag, false) => s.addr_tag_read.clone(),
            (Table::AddrTag, true) => s.addr_tag_read_light.clone(),
            (Table::ByAuthor, false) => s.by_author_read.clone(),
            (Table::ByAuthor, true) => s.by_author_read_light.clone(),
        };
        st.set_page_size(self.range.page);
        st
    }

    async fn open(&self, inner: &Inner, table: Table, bucket: i32, shard: i32) -> Result<Part, StoreError> {
        let st = self.statement(inner, table);
        let (since, until) = (self.range.since, self.range.until);
        inner.charge()?;
        let pager = match &self.key {
            Key::Tag(name, value) => {
                let name = char::from(*name).to_string();
                inner.session.execute_iter(st, (name, value.as_ref(), bucket, shard, since, until)).await
            }
            Key::Author(pk) => inner.session.execute_iter(st, (pk.as_bytes().as_slice(), bucket, shard, since, until)).await,
        }
        .map_err(fail)?;
        let pager = if self.range.arrived.is_some() {
            Pager::Arrived(pager.rows_stream::<ArrivedRow>().map_err(fail)?)
        } else if self.light(table) {
            Pager::Light(pager.rows_stream::<LightRow>().map_err(fail)?)
        } else {
            Pager::Full(pager.rows_stream::<FullRow>().map_err(fail)?)
        };
        let mut part = Part { pager, head: None };
        part.advance().await?;
        Ok(part)
    }

    /// The next row of the key, newest first (of those written since
    /// `arrived`, when asked).
    pub async fn next(&mut self, inner: &Inner) -> Result<Option<Row>, StoreError> {
        loop {
            let row = self.next_any(inner).await?;
            match (row, self.range.arrived) {
                (Some(r), Some(t)) if r.written.is_none_or(|w| w < t) => continue,
                (row, _) => return Ok(row),
            }
        }
    }

    async fn next_any(&mut self, inner: &Inner) -> Result<Option<Row>, StoreError> {
        if !self.listed {
            self.list(inner).await?;
        }
        loop {
            self.parts.retain(|p| p.head.is_some());
            if !self.parts.is_empty() {
                break;
            }
            let Some((bucket, shards)) = self.buckets.pop_front() else {
                return Ok(None);
            };
            let opens = self.tables.iter().flat_map(|t| (0..shards).map(move |s| (*t, s)));
            let parts = try_join_all(opens.map(|(t, s)| self.open(inner, t, bucket, s))).await?;
            self.parts = parts;
        }
        let best = (0..self.parts.len())
            .min_by(|a, b| before(self.parts[*a].head.as_ref(), self.parts[*b].head.as_ref()))
            .unwrap_or(0);
        let row = self.parts[best].head.take();
        self.parts[best].advance().await?;
        Ok(row)
    }
}

/// The order of two heads; an empty one last.
fn before(a: Option<&Row>, b: Option<&Row>) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (Some(a), Some(b)) => b.created_at.cmp(&a.created_at).then_with(|| a.id.cmp(&b.id)),
        (Some(_), None) => Less,
        (None, Some(_)) => Greater,
        (None, None) => Equal,
    }
}

/// The walks of several keys merged; the same event twice (a row under two
/// of the keys) comes once.
///
/// It holds no borrow of the store, so the pages of one question go on
/// where the page before stopped ([`super::Carry`]): the marks of each key
/// are listed once and its partitions opened once in the whole answer, not
/// again for each page (a review: the main group subscription of the app,
/// every group of a server in one filter, 3 900 values, cost about 4 300
/// statements a page and 12 900 for an answer of three pages).
pub(super) struct Merge {
    walks: Vec<Walk>,
    /// The first rows of the walks read at once (`STORE_POINT_READS`).
    at_once: usize,
    heads: Vec<Option<Row>>,
    started: bool,
    last: Option<EventId>,
    /// Rows taken from the walks and not given yet, in order: they come
    /// before any head.
    pub pending: VecDeque<Row>,
}

impl Merge {
    pub fn new(walks: Vec<Walk>, at_once: usize) -> Merge {
        Merge { heads: Vec::new(), walks, at_once: at_once.max(1), started: false, last: None, pending: VecDeque::new() }
    }

    pub async fn next(&mut self, inner: &Inner) -> Result<Option<Row>, StoreError> {
        if let Some(r) = self.pending.pop_front() {
            return Ok(Some(r));
        }
        if !self.started {
            self.started = true;
            let firsts: Vec<_> = self.walks.iter_mut().map(|w| w.next(inner)).collect();
            let firsts: Vec<_> = futures_util::stream::iter(firsts).buffered(self.at_once).collect().await;
            self.heads = firsts.into_iter().collect::<Result<_, _>>()?;
        }
        loop {
            let Some(best) = (0..self.heads.len()).min_by(|a, b| before(self.heads[*a].as_ref(), self.heads[*b].as_ref()))
            else {
                return Ok(None);
            };
            let Some(row) = self.heads[best].take() else {
                return Ok(None);
            };
            self.heads[best] = self.walks[best].next(inner).await?;
            if self.last == Some(row.id) {
                continue;
            }
            self.last = Some(row.id);
            return Ok(Some(row));
        }
    }
}
