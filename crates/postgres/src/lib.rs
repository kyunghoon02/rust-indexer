//! PostgreSQL sink. Rows and the cursor change in one transaction, so the
//! table always holds exactly the blocks up to the cursor.

use std::fmt::Write;

use async_trait::async_trait;
use indexer_core::{
    BlockHash, BlockRef, Column, ColumnType, Commit, Progress, Record, Rollback, Sink, SinkError,
    Value,
};
use sqlx::{AssertSqlSafe, PgPool, Postgres, Transaction, postgres::PgPoolOptions};

/// Rows are sent to the server in pieces of about this size.
const COPY_BUFFER: usize = 1 << 20;

#[derive(Debug, Clone)]
pub struct PostgresSinkConfig {
    pub url: String,
    /// Name under which the cursor is stored.
    pub stream: String,
    /// Created for this stream, and used by no other.
    pub table: String,
    /// Describes what the stream indexes. A stored stream refuses to resume
    /// with a different one, since old and new rows would not belong together.
    pub fingerprint: String,
}

pub struct PostgresSink {
    pool: PgPool,
    stream: String,
    table: String,
    columns: &'static [Column],
}

impl PostgresSink {
    /// Connects, and on first use registers the stream and creates its table.
    pub async fn connect(
        config: PostgresSinkConfig,
        columns: &'static [Column],
    ) -> Result<Self, SinkError> {
        validate_table_name(&config.table)?;
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&config.url)
            .await
            .map_err(backend)?;
        let sink = Self {
            pool,
            stream: config.stream,
            table: config.table,
            columns,
        };
        sink.register(&config.fingerprint).await?;
        Ok(sink)
    }

    async fn register(&self, fingerprint: &str) -> Result<(), SinkError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // CREATE TABLE IF NOT EXISTS can still fail when run concurrently.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('rust-indexer'))")
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _indexer_streams (
                stream       text PRIMARY KEY,
                table_name   text NOT NULL UNIQUE,
                fingerprint  text NOT NULL,
                block_number bigint,
                block_hash   bytea,
                updated_at   timestamptz NOT NULL DEFAULT now(),
                CHECK ((block_number IS NULL) = (block_hash IS NULL))
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // Separate because version 0.1 created the table without it.
        sqlx::query("ALTER TABLE _indexer_streams ADD COLUMN IF NOT EXISTS finalized bigint")
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _indexer_checkpoints (
                stream       text   NOT NULL REFERENCES _indexer_streams ON DELETE CASCADE,
                block_number bigint NOT NULL,
                block_hash   bytea  NOT NULL,
                PRIMARY KEY (stream, block_number)
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

        let stored: Option<(String, String)> = sqlx::query_as(
            "SELECT table_name, fingerprint FROM _indexer_streams WHERE stream = $1",
        )
        .bind(&self.stream)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;

        match stored {
            Some((table, stored)) if table == self.table && stored == fingerprint => {}
            Some((table, stored)) => {
                return Err(SinkError::Invalid(format!(
                    "stream {:?} was created for table {table:?} and {stored:?}, but the config \
                     now says table {:?} and {fingerprint:?}; use a new name and table",
                    self.stream, self.table
                )));
            }
            None => self.create_table(&mut tx, fingerprint).await?,
        }
        tx.commit().await.map_err(backend)
    }

    async fn create_table(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        fingerprint: &str,
    ) -> Result<(), SinkError> {
        // Never adopt a table we did not create: it may hold unrelated data.
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&self.table)
            .fetch_one(&mut **tx)
            .await
            .map_err(backend)?;
        if exists {
            return Err(SinkError::Invalid(format!(
                "table {:?} already exists but does not belong to stream {:?}",
                self.table, self.stream
            )));
        }

        let table = &self.table;
        let columns: String = self
            .columns
            .iter()
            .map(|column| format!("{} {} NOT NULL, ", column.name, sql_type(column.ty)))
            .collect();
        // The table name is validated and column names are compile-time constants.
        for statement in [
            format!(
                "CREATE TABLE {table} (
                    block_number bigint NOT NULL,
                    block_hash   bytea  NOT NULL,
                    tx_hash      bytea  NOT NULL,
                    log_index    bigint NOT NULL,
                    {columns}
                    PRIMARY KEY (block_hash, log_index)
                )"
            ),
            // Rolling back a reorg deletes by block number.
            format!("CREATE INDEX ON {table} (block_number)"),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut **tx)
                .await
                .map_err(backend)?;
        }
        sqlx::query(
            "INSERT INTO _indexer_streams (stream, table_name, fingerprint) VALUES ($1, $2, $3)",
        )
        .bind(&self.stream)
        .bind(&self.table)
        .bind(fingerprint)
        .execute(&mut **tx)
        .await
        .map_err(backend)?;
        Ok(())
    }

    /// Loads records with `COPY`. A duplicate key fails the whole commit: the
    /// cursor already prevents replays, so it means a bug that must not be
    /// hidden.
    async fn copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        records: &[Record],
    ) -> Result<(), SinkError> {
        if records.is_empty() {
            return Ok(());
        }
        let mut statement = format!(
            "COPY {} (block_number, block_hash, tx_hash, log_index",
            self.table
        );
        for column in self.columns {
            statement.push_str(", ");
            statement.push_str(column.name);
        }
        statement.push_str(") FROM STDIN");

        // An error drops `tx`, which rolls back. `copy` must still be ended
        // explicitly, or the connection would stay in copy mode.
        let mut copy = tx.copy_in_raw(&statement).await.map_err(backend)?;
        let mut buffer = String::with_capacity(COPY_BUFFER + 1024);
        for record in records {
            if let Err(error) = write_row(&mut buffer, record, self.columns) {
                copy.abort(error.to_string()).await.map_err(backend)?;
                return Err(error);
            }
            if buffer.len() >= COPY_BUFFER {
                copy.send(buffer.as_bytes()).await.map_err(backend)?;
                buffer.clear();
            }
        }
        copy.send(buffer.as_bytes()).await.map_err(backend)?;
        let stored = copy.finish().await.map_err(backend)?;
        if stored == records.len() as u64 {
            Ok(())
        } else {
            Err(SinkError::Invalid(format!(
                "stored {stored} of {} rows",
                records.len()
            )))
        }
    }
}

/// Appends one line in the `COPY` text format. Every value is hex or decimal
/// digits, so nothing needs escaping.
fn write_row(buffer: &mut String, record: &Record, columns: &[Column]) -> Result<(), SinkError> {
    if record.values.len() != columns.len() {
        return Err(SinkError::Invalid(format!(
            "a record has {} values for {} columns",
            record.values.len(),
            columns.len()
        )));
    }
    let number = to_i64(record.block.number)?;
    let log_index = to_i64(record.log_index)?;
    write!(buffer, "{number}\t").expect("writing to a string cannot fail");
    write_hex(buffer, &record.block.hash.0);
    buffer.push('\t');
    write_hex(buffer, &record.tx_hash);
    write!(buffer, "\t{log_index}").expect("writing to a string cannot fail");
    for (value, column) in record.values.iter().zip(columns) {
        buffer.push('\t');
        match (value, column.ty) {
            (Value::Bytes(bytes), ColumnType::Bytes) => write_hex(buffer, bytes),
            (Value::Uint256(digits), ColumnType::Uint256)
                if !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) =>
            {
                buffer.push_str(digits);
            }
            _ => {
                return Err(SinkError::Invalid(format!(
                    "{value:?} is not a valid {:?} for column {}",
                    column.ty, column.name
                )));
            }
        }
    }
    buffer.push('\n');
    Ok(())
}

fn write_hex(buffer: &mut String, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    // The backslash itself is escaped in this format.
    buffer.push_str("\\\\x");
    for byte in bytes {
        buffer.push(char::from(DIGITS[usize::from(byte >> 4)]));
        buffer.push(char::from(DIGITS[usize::from(byte & 15)]));
    }
}

#[async_trait]
impl Sink for PostgresSink {
    async fn load(&self) -> Result<Progress, SinkError> {
        let (number, hash, finalized): (Option<i64>, Option<Vec<u8>>, Option<i64>) =
            sqlx::query_as(
                "SELECT block_number, block_hash, finalized FROM _indexer_streams
                 WHERE stream = $1",
            )
            .bind(&self.stream)
            .fetch_one(&self.pool)
            .await
            .map_err(backend)?;
        Ok(Progress {
            cursor: number
                .zip(hash)
                .map(|(number, hash)| to_block(number, hash))
                .transpose()?,
            finalized: finalized.map(to_u64).transpose()?,
        })
    }

    async fn checkpoints(&self) -> Result<Vec<BlockRef>, SinkError> {
        let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT block_number, block_hash FROM _indexer_checkpoints
             WHERE stream = $1 ORDER BY block_number DESC",
        )
        .bind(&self.stream)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|(number, hash)| to_block(number, hash))
            .collect()
    }

    async fn commit(&self, commit: Commit) -> Result<(), SinkError> {
        let (from_number, from_hash) = to_columns(commit.previous)?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // One statement, since every round trip counts for small commits.
        // Updating the cursor locks the row, so a rival process waits here and
        // then finds that it has moved, in which case nothing is inserted.
        // Rollbacks never go below the newest final checkpoint, so older ones
        // are dropped. That may be the new one, which the subquery cannot see.
        let moved = sqlx::query(
            "WITH moved AS (
                 UPDATE _indexer_streams
                 SET block_number = $2, block_hash = $3, finalized = $4, updated_at = now()
                 WHERE stream = $1
                   AND block_number IS NOT DISTINCT FROM $5
                   AND block_hash IS NOT DISTINCT FROM $6
                 RETURNING stream
             ), pruned AS (
                 DELETE FROM _indexer_checkpoints USING moved
                 WHERE _indexer_checkpoints.stream = moved.stream
                   AND block_number < CASE WHEN $2 <= $4 THEN $2 ELSE (
                       SELECT max(block_number) FROM _indexer_checkpoints
                       WHERE stream = $1 AND block_number <= $4
                   ) END
             )
             INSERT INTO _indexer_checkpoints (stream, block_number, block_hash)
             SELECT stream, $2, $3 FROM moved",
        )
        .bind(&self.stream)
        .bind(to_i64(commit.cursor.number)?)
        .bind(commit.cursor.hash.0.to_vec())
        .bind(commit.finalized.map(to_i64).transpose()?)
        .bind(from_number)
        .bind(from_hash)
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
        if moved != 1 {
            return Err(SinkError::CursorConflict {
                expected: commit.previous,
            });
        }
        self.copy(&mut tx, &commit.records).await?;
        tx.commit().await.map_err(backend)
    }

    async fn rollback(&self, rollback: Rollback) -> Result<(), SinkError> {
        // Block numbers start at 0, so -1 removes everything.
        let keep = rollback.to.map_or(Ok(-1), |block| to_i64(block.number))?;
        let (from_number, from_hash) = to_columns(Some(rollback.previous))?;
        let (to_number, to_hash) = to_columns(rollback.to)?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let moved = sqlx::query(
            "UPDATE _indexer_streams
             SET block_number = $2, block_hash = $3, updated_at = now()
             WHERE stream = $1 AND block_number = $4 AND block_hash = $5",
        )
        .bind(&self.stream)
        .bind(to_number)
        .bind(to_hash)
        .bind(from_number)
        .bind(from_hash)
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
        if moved != 1 {
            return Err(SinkError::CursorConflict {
                expected: Some(rollback.previous),
            });
        }
        sqlx::query("DELETE FROM _indexer_checkpoints WHERE stream = $1 AND block_number > $2")
            .bind(&self.stream)
            .bind(keep)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        // The table name is validated in `connect`.
        let delete = format!("DELETE FROM {} WHERE block_number > $1", self.table);
        sqlx::query(AssertSqlSafe(delete))
            .bind(keep)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }
}

type BlockColumns = (Option<i64>, Option<Vec<u8>>);

fn to_columns(block: Option<BlockRef>) -> Result<BlockColumns, SinkError> {
    let columns = block
        .map(|block| to_i64(block.number).map(|number| (number, block.hash.0.to_vec())))
        .transpose()?;
    Ok(columns.unzip())
}

fn to_block(number: i64, hash: Vec<u8>) -> Result<BlockRef, SinkError> {
    let hash = <[u8; 32]>::try_from(hash)
        .map_err(|_| SinkError::Invalid("a stored block hash is not 32 bytes".into()))?;
    Ok(BlockRef {
        number: to_u64(number)?,
        hash: BlockHash(hash),
    })
}

fn to_u64(value: i64) -> Result<u64, SinkError> {
    u64::try_from(value)
        .map_err(|_| SinkError::Invalid(format!("a stored block number is {value}")))
}

fn sql_type(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Bytes => "bytea",
        ColumnType::Uint256 => "numeric(78, 0)",
    }
}

/// Table names go into SQL text, so only plain lowercase identifiers pass.
fn validate_table_name(name: &str) -> Result<(), SinkError> {
    let mut chars = name.chars();
    let valid = name.len() <= 63
        && chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(SinkError::Invalid(format!(
            "table name {name:?} must be 1-63 characters of a-z, 0-9 and _, starting with a letter"
        )))
    }
}

fn to_i64(value: u64) -> Result<i64, SinkError> {
    i64::try_from(value)
        .map_err(|_| SinkError::Invalid(format!("{value} does not fit in a bigint")))
}

fn backend(error: sqlx::Error) -> SinkError {
    SinkError::Backend(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_written_in_copy_format_and_reject_bad_values() {
        const COLUMNS: &[Column] = &[
            Column {
                name: "data",
                ty: ColumnType::Bytes,
            },
            Column {
                name: "amount",
                ty: ColumnType::Uint256,
            },
        ];
        let write = |values| {
            let record = Record {
                block: BlockRef {
                    number: 5,
                    hash: BlockHash([0xab; 32]),
                },
                tx_hash: [0x0f; 32],
                log_index: 7,
                values,
            };
            let mut buffer = String::new();
            write_row(&mut buffer, &record, COLUMNS).map(|()| buffer)
        };
        let amount = |digits: &str| Value::Uint256(digits.into());
        assert_eq!(
            write(vec![Value::Bytes(vec![]), amount("12")]).unwrap(),
            format!(
                "5\t\\\\x{}\t\\\\x{}\t7\t\\\\x\t12\n",
                "ab".repeat(32),
                "0f".repeat(32)
            )
        );
        // Anything else could smuggle in extra columns or rows.
        for bad in ["", "-1", "1\t2", "1\n", "NaN", "\\N"] {
            assert!(
                write(vec![Value::Bytes(vec![]), amount(bad)]).is_err(),
                "{bad:?}"
            );
        }
        assert!(write(vec![amount("1"), amount("1")]).is_err());
        assert!(write(vec![Value::Bytes(vec![])]).is_err());
    }

    #[test]
    fn table_names_cannot_inject_sql() {
        for good in ["transfers", "t", "usdc_2024"] {
            assert!(validate_table_name(good).is_ok(), "{good}");
        }
        let long = "a".repeat(64);
        for bad in [
            "",
            "1a",
            "_a",
            "A",
            "a-b",
            "a b",
            "a;drop table x",
            "a\"",
            "é",
            &long,
        ] {
            assert!(validate_table_name(bad).is_err(), "{bad}");
        }
    }
}
