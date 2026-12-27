//! Shares one stream between several instances.
//!
//! Final blocks are cut into segments. Each segment has a cursor and a lease of
//! its own, so they can be indexed in any order by anyone. Once all blocks up to
//! the end of a segment are stored, it is merged into the stream: the stream's
//! cursor moves to its end if the hashes link. While there are segments, nobody
//! may move the stream's cursor in any other way, so either the segments are
//! worked on or a single instance follows the chain.
//!
//! A lease is a random token next to the cursor. Every write checks the token in
//! the statement that moves the cursor, so an instance that was only slow, not
//! dead, cannot write anything after another one has taken over. Expiry is
//! judged by the clock of the database alone.

use std::time::Duration;

use async_trait::async_trait;
use indexer_core::{
    Backlog, BlockRange, BlockRef, Commit, Coordinator, Lease, Progress, Rollback, Sink, SinkError,
    Task,
};
use sqlx::{AssertSqlSafe, Postgres, Transaction, postgres::types::PgInterval};
use tracing::info;

use crate::{BlockColumns, PostgresSink, backend, quote, to_block, to_columns, to_i64, to_u64};

#[derive(Debug, Clone, Copy)]
pub struct SharedConfig {
    /// Blocks per segment. One instance works on a segment at a time.
    pub segment_size: u64,
    /// Time after which the work of a dead instance is given to others.
    pub lease: Duration,
}

/// Shares a stream with all instances that use the same database and stream.
pub struct SharedPostgres {
    sink: PostgresSink,
    segment_size: u64,
    lease: Duration,
    interval: PgInterval,
}

impl SharedPostgres {
    pub fn new(sink: PostgresSink, config: SharedConfig) -> Result<Self, SinkError> {
        if config.segment_size == 0 {
            return Err(SinkError::Invalid("segment_size must be at least 1".into()));
        }
        if config.lease.is_zero() {
            return Err(SinkError::Invalid("the lease must not be zero".into()));
        }
        let interval = PgInterval::try_from(config.lease)
            .map_err(|error| SinkError::Invalid(format!("invalid lease: {error}")))?;
        Ok(Self {
            sink,
            segment_size: config.segment_size,
            lease: config.lease,
            interval,
        })
    }

    fn lease(&self, task: Task, owner: String) -> PostgresLease {
        PostgresLease {
            sink: PostgresSink {
                owner: Some(owner.clone()),
                ..self.sink.clone()
            },
            task,
            owner,
            duration: self.lease,
            interval: self.interval,
        }
    }

    /// Moves the stream's cursor over all segments that are complete and
    /// directly follow it. Returns what is left.
    async fn merge(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        stream: &mut Stream,
        start_block: u64,
    ) -> Result<Merged, SinkError> {
        type Row = (
            i64,
            i64,
            Option<i64>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            bool,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT first_block, last_block, block_number, block_hash, parent_hash,
                    COALESCE(lease_until > clock_timestamp(), false)
             FROM _indexer_segments WHERE stream = $1 ORDER BY first_block",
        )
        .bind(&self.sink.stream)
        .fetch_all(&mut **tx)
        .await
        .map_err(backend)?;

        let before = stream.cursor;
        let mut left = vec![];
        for (first, last, number, hash, parent_hash, leased) in rows {
            let range = BlockRange {
                from: to_u64(first)?,
                to: to_u64(last)?,
            };
            let cursor = number
                .zip(hash)
                .map(|(number, hash)| to_block(number, hash))
                .transpose()?;
            let done = cursor.filter(|cursor| cursor.number == range.to);
            let next = stream
                .cursor
                .map_or(start_block, |cursor| cursor.number + 1);
            let Some(end) = done.filter(|_| left.is_empty() && range.from == next) else {
                left.push(Segment {
                    range,
                    is_free: done.is_none() && !leased,
                });
                continue;
            };
            if let Some(cursor) = stream.cursor
                && parent_hash.as_deref() != Some(&cursor.hash.0)
            {
                return Ok(Merged::Mismatch { range, cursor });
            }
            stream.cursor = Some(end);
            stream.finalized = stream.finalized.max(Some(end.number));
        }

        if stream.cursor != before
            && let Some(cursor) = stream.cursor
        {
            let (number, hash) = to_columns(Some(cursor))?;
            // All of it is final, so only the last block is kept to return to.
            sqlx::query(
                "WITH merged AS (
                     DELETE FROM _indexer_segments WHERE stream = $1 AND last_block <= $2
                 ), pruned AS (
                     DELETE FROM _indexer_checkpoints WHERE stream = $1 AND block_number < $2
                 ), checkpoint AS (
                     INSERT INTO _indexer_checkpoints (stream, block_number, block_hash)
                     VALUES ($1, $2, $3)
                 )
                 UPDATE _indexer_streams
                 SET block_number = $2, block_hash = $3, finalized = $4, updated_at = now(),
                     shared_to = CASE WHEN $5 THEN NULL ELSE shared_to END
                 WHERE stream = $1",
            )
            .bind(&self.sink.stream)
            .bind(number)
            .bind(hash)
            .bind(stream.finalized.map(to_i64).transpose()?)
            .bind(left.is_empty())
            .execute(&mut **tx)
            .await
            .map_err(backend)?;
            if left.is_empty() {
                stream.shared_to = None;
            }
            info!(block = cursor.number, "all blocks up to here are complete");
        }
        Ok(Merged::Left(left))
    }

    /// Empties a segment, so that it is indexed again.
    async fn reset(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        range: BlockRange,
    ) -> Result<(), SinkError> {
        let (first, last) = (to_i64(range.from)?, to_i64(range.to)?);
        sqlx::query(
            "UPDATE _indexer_segments
             SET block_number = NULL, block_hash = NULL, parent_hash = NULL,
                 lease_owner = NULL, lease_until = NULL
             WHERE stream = $1 AND first_block = $2",
        )
        .bind(&self.sink.stream)
        .bind(first)
        .execute(&mut **tx)
        .await
        .map_err(backend)?;
        for table in self.sink.tables.iter() {
            let name = quote(&table.name);
            let delete = format!("DELETE FROM {name} WHERE block_number BETWEEN $1 AND $2");
            sqlx::query(AssertSqlSafe(delete))
                .bind(first)
                .bind(last)
                .execute(&mut **tx)
                .await
                .map_err(backend)?;
        }
        Ok(())
    }

    /// Takes over a segment that nobody works on.
    async fn claim(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        range: BlockRange,
    ) -> Result<Option<PostgresLease>, SinkError> {
        // The owner may have renewed the lease since it was read.
        let owner: Option<String> = sqlx::query_scalar(
            "UPDATE _indexer_segments
             SET lease_owner = gen_random_uuid()::text, lease_until = clock_timestamp() + $3
             WHERE stream = $1 AND first_block = $2
               AND COALESCE(lease_until <= clock_timestamp(), true)
             RETURNING lease_owner",
        )
        .bind(&self.sink.stream)
        .bind(to_i64(range.from)?)
        .bind(self.interval)
        .fetch_optional(&mut **tx)
        .await
        .map_err(backend)?;
        Ok(owner.map(|owner| self.lease(Task::Backfill(range), owner)))
    }

    /// Cuts the next segment off the backlog, if it is worth sharing.
    async fn cut(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        stream: &Stream,
        backlog: Backlog,
    ) -> Result<Option<PostgresLease>, SinkError> {
        // Blocks that can still be rolled back must not have segments above.
        if stream.leased || !stream.is_final() {
            return Ok(None);
        }
        let Some(limit) = backlog.limit() else {
            return Ok(None);
        };
        let from = stream
            .shared_to
            .or(stream.cursor.map(|cursor| cursor.number))
            .map_or(backlog.start_block, |last| last + 1);
        let to = limit.min(from.saturating_add(self.segment_size - 1));
        let is_full = to >= from && to - from == self.segment_size - 1;
        let is_last = to >= from && Some(to) == backlog.end_block;
        if !is_full && !is_last {
            return Ok(None);
        }
        // Whoever followed the chain is gone and must not come back.
        sqlx::query(
            "UPDATE _indexer_streams
             SET shared_to = $2, lease_owner = NULL, lease_until = NULL WHERE stream = $1",
        )
        .bind(&self.sink.stream)
        .bind(to_i64(to)?)
        .execute(&mut **tx)
        .await
        .map_err(backend)?;
        let owner: String = sqlx::query_scalar(
            "INSERT INTO _indexer_segments
                 (stream, first_block, last_block, lease_owner, lease_until)
             VALUES ($1, $2, $3, gen_random_uuid()::text, clock_timestamp() + $4)
             RETURNING lease_owner",
        )
        .bind(&self.sink.stream)
        .bind(to_i64(from)?)
        .bind(to_i64(to)?)
        .bind(self.interval)
        .fetch_one(&mut **tx)
        .await
        .map_err(backend)?;
        let range = BlockRange { from, to };
        Ok(Some(self.lease(Task::Backfill(range), owner)))
    }

    async fn follow(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        stream: &Stream,
        backlog: Backlog,
    ) -> Result<PostgresLease, SinkError> {
        // If the chain moved on far while everyone was away, the last blocks
        // must be linked to final ones before the rest can be shared.
        let until = match (stream.cursor, backlog.limit()) {
            (Some(cursor), Some(limit))
                if !stream.is_final()
                    && limit.saturating_sub(cursor.number) > self.segment_size =>
            {
                Some(cursor.number + 1)
            }
            _ => backlog.end_block,
        };
        let owner: String = sqlx::query_scalar(
            "UPDATE _indexer_streams
             SET lease_owner = gen_random_uuid()::text, lease_until = clock_timestamp() + $2
             WHERE stream = $1 RETURNING lease_owner",
        )
        .bind(&self.sink.stream)
        .bind(self.interval)
        .fetch_one(&mut **tx)
        .await
        .map_err(backend)?;
        Ok(self.lease(Task::Follow { until }, owner))
    }
}

struct Stream {
    cursor: Option<BlockRef>,
    finalized: Option<u64>,
    /// End of the last segment, while there are any.
    shared_to: Option<u64>,
    leased: bool,
}

impl Stream {
    fn is_final(&self) -> bool {
        self.cursor
            .is_none_or(|cursor| self.finalized >= Some(cursor.number))
    }
}

struct Segment {
    range: BlockRange,
    is_free: bool,
}

enum Merged {
    Left(Vec<Segment>),
    /// The segment does not continue the chain that ends at `cursor`.
    Mismatch {
        range: BlockRange,
        cursor: BlockRef,
    },
}

#[async_trait]
impl Coordinator for SharedPostgres {
    type Lease = PostgresLease;

    async fn is_followed(&self) -> Result<bool, SinkError> {
        // Segments and a lease on the stream itself never exist together.
        sqlx::query_scalar(
            "SELECT COALESCE(lease_until > clock_timestamp(), false)
             FROM _indexer_streams WHERE stream = $1",
        )
        .bind(&self.sink.stream)
        .fetch_one(&self.sink.pool)
        .await
        .map_err(backend)
    }

    async fn acquire(&self, backlog: Backlog) -> Result<Option<PostgresLease>, SinkError> {
        let mut tx = self.sink.pool.begin().await.map_err(backend)?;
        // The row lock makes instances decide one after the other.
        let (number, hash, finalized, shared_to, leased): (
            Option<i64>,
            Option<Vec<u8>>,
            Option<i64>,
            Option<i64>,
            bool,
        ) = sqlx::query_as(
            "SELECT block_number, block_hash, finalized, shared_to,
                    COALESCE(lease_until > clock_timestamp(), false)
             FROM _indexer_streams WHERE stream = $1 FOR UPDATE",
        )
        .bind(&self.sink.stream)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let mut stream = Stream {
            cursor: number
                .zip(hash)
                .map(|(number, hash)| to_block(number, hash))
                .transpose()?,
            finalized: finalized.map(to_u64).transpose()?,
            shared_to: shared_to.map(to_u64).transpose()?,
            leased,
        };

        let left = match self
            .merge(&mut tx, &mut stream, backlog.start_block)
            .await?
        {
            Merged::Left(left) => left,
            Merged::Mismatch { range, cursor } => {
                self.reset(&mut tx, range).await?;
                tx.commit().await.map_err(backend)?;
                return Err(SinkError::Invalid(format!(
                    "blocks {range} do not continue the chain after {cursor:?} although both \
                     are final; the blocks were removed and will be indexed again, but check \
                     the RPC nodes first"
                )));
            }
        };

        let mut lease = None;
        for segment in left.iter().filter(|segment| segment.is_free) {
            lease = self.claim(&mut tx, segment.range).await?;
            if lease.is_some() {
                break;
            }
        }
        if lease.is_none() {
            lease = self.cut(&mut tx, &stream, backlog).await?;
        }
        if lease.is_none() && left.is_empty() && !stream.leased {
            lease = Some(self.follow(&mut tx, &stream, backlog).await?);
        }
        tx.commit().await.map_err(backend)?;
        Ok(lease)
    }
}

pub struct PostgresLease {
    /// Writes to the stream itself, for [`Task::Follow`].
    sink: PostgresSink,
    task: Task,
    owner: String,
    duration: Duration,
    interval: PgInterval,
}

impl PostgresLease {
    /// Runs a statement on the row that has the lease.
    async fn update(&self, set: &str) -> Result<u64, SinkError> {
        // Tokens are unique, so they identify the row.
        let table = match self.task {
            Task::Backfill(_) => "_indexer_segments",
            Task::Follow { .. } => "_indexer_streams",
        };
        let statement = format!("UPDATE {table} SET {set} WHERE stream = $1 AND lease_owner = $2");
        let result = sqlx::query(AssertSqlSafe(statement))
            .bind(&self.sink.stream)
            .bind(&self.owner)
            .bind(self.interval)
            .execute(&self.sink.pool)
            .await
            .map_err(backend)?;
        Ok(result.rows_affected())
    }
}

/// With a valid lease nobody else moves the cursor.
fn lost(error: SinkError) -> SinkError {
    match error {
        SinkError::CursorConflict { .. } => SinkError::LeaseLost,
        error => error,
    }
}

#[async_trait]
impl Lease for PostgresLease {
    fn task(&self) -> Task {
        self.task
    }

    fn duration(&self) -> Duration {
        self.duration
    }

    async fn renew(&self) -> Result<(), SinkError> {
        match self.update("lease_until = clock_timestamp() + $3").await? {
            0 => Err(SinkError::LeaseLost),
            _ => Ok(()),
        }
    }

    async fn release(&self) -> Result<(), SinkError> {
        // The parameter has to appear, or PostgreSQL cannot tell its type.
        self.update("lease_owner = NULL, lease_until = NULL::timestamptz + $3")
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Sink for PostgresLease {
    async fn load(&self) -> Result<Progress, SinkError> {
        let Task::Backfill(range) = self.task else {
            return self.sink.load().await;
        };
        let (number, hash): BlockColumns = sqlx::query_as(
            "SELECT block_number, block_hash FROM _indexer_segments
             WHERE stream = $1 AND lease_owner = $2",
        )
        .bind(&self.sink.stream)
        .bind(&self.owner)
        .fetch_optional(&self.sink.pool)
        .await
        .map_err(backend)?
        .ok_or(SinkError::LeaseLost)?;
        Ok(Progress {
            cursor: number
                .zip(hash)
                .map(|(number, hash)| to_block(number, hash))
                .transpose()?,
            finalized: Some(range.to),
        })
    }

    async fn checkpoints(&self) -> Result<Vec<BlockRef>, SinkError> {
        match self.task {
            // Final blocks are never rolled back.
            Task::Backfill(_) => Ok(self.load().await?.cursor.into_iter().collect()),
            Task::Follow { .. } => self.sink.checkpoints().await,
        }
    }

    async fn commit(&self, commit: Commit) -> Result<(), SinkError> {
        let Task::Backfill(_) = self.task else {
            return self.sink.commit(commit).await.map_err(lost);
        };
        let (from_number, from_hash) = to_columns(commit.previous)?;
        let (to_number, to_hash) = to_columns(Some(commit.cursor))?;
        let mut tx = self.sink.pool.begin().await.map_err(backend)?;
        let moved = sqlx::query(
            "UPDATE _indexer_segments
             SET block_number = $3, block_hash = $4, parent_hash = COALESCE(parent_hash, $5)
             WHERE stream = $1 AND lease_owner = $2
               AND block_number IS NOT DISTINCT FROM $6
               AND block_hash IS NOT DISTINCT FROM $7",
        )
        .bind(&self.sink.stream)
        .bind(&self.owner)
        .bind(to_number)
        .bind(to_hash)
        .bind(commit.parent_hash.0.to_vec())
        .bind(from_number)
        .bind(from_hash)
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
        if moved != 1 {
            return Err(SinkError::LeaseLost);
        }
        self.sink.insert(&mut tx, &commit.records).await?;
        tx.commit().await.map_err(backend)
    }

    async fn rollback(&self, rollback: Rollback) -> Result<(), SinkError> {
        match self.task {
            Task::Backfill(range) => Err(SinkError::Invalid(format!(
                "blocks {range} are final and cannot be rolled back"
            ))),
            Task::Follow { .. } => self.sink.rollback(rollback).await.map_err(lost),
        }
    }
}
