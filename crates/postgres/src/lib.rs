//! PostgreSQL sink. Rows and the cursor change in one transaction, so the
//! tables always hold exactly the blocks up to the cursor.
//!
//! Several instances can share a stream through [`SharedPostgres`]. Meanwhile
//! the tables also hold blocks of segments that lie after the cursor.

mod shared;

use std::{fmt::Write, sync::Arc};

use async_trait::async_trait;
use indexer_core::{
    BlockHash, BlockRef, ColumnType, Commit, Contract, Description, POSITION, Progress, Record,
    Rollback, Sink, SinkError, Table, Value, check_tables, group_by_table,
};
use sqlx::{AssertSqlSafe, PgPool, Postgres, Transaction, postgres::PgPoolOptions};

pub use shared::{PostgresLease, SharedConfig, SharedPostgres};

/// Rows are sent to the server in pieces of about this size.
const COPY_BUFFER: usize = 1 << 20;

#[derive(Debug, Clone)]
pub struct PostgresSinkConfig {
    pub url: String,
    /// Name under which the cursor is stored.
    pub stream: String,
    /// Describes what the stream indexes. A stored stream refuses to resume
    /// with a different one, since old and new rows would not belong together.
    pub fingerprint: String,
}

#[derive(Clone)]
pub struct PostgresSink {
    pool: PgPool,
    stream: String,
    tables: Arc<[Table]>,
    /// The lease that allows writing to a shared stream.
    owner: Option<String>,
}

impl PostgresSink {
    /// Connects, and on first use registers the stream and creates its tables.
    /// Each table belongs to this stream only.
    pub async fn connect(
        config: PostgresSinkConfig,
        tables: Vec<Table>,
    ) -> Result<Self, SinkError> {
        check_tables(&tables)?;
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&config.url)
            .await
            .map_err(backend)?;
        let sink = Self {
            pool,
            stream: config.stream,
            tables: tables.into(),
            owner: None,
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

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _indexer_tables (
                table_name text PRIMARY KEY,
                stream     text NOT NULL REFERENCES _indexer_streams ON DELETE CASCADE
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // At most one instance follows the chain, while it has the lease.
        // `shared_to` is the end of the last segment, while there are any.
        sqlx::query(
            "ALTER TABLE _indexer_streams
                 ADD COLUMN IF NOT EXISTS lease_owner text,
                 ADD COLUMN IF NOT EXISTS lease_until timestamptz,
                 ADD COLUMN IF NOT EXISTS shared_to   bigint",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _indexer_segments (
                stream       text   NOT NULL REFERENCES _indexer_streams ON DELETE CASCADE,
                first_block  bigint NOT NULL,
                last_block   bigint NOT NULL,
                block_number bigint,
                block_hash   bytea,
                parent_hash  bytea,
                lease_owner  text,
                lease_until  timestamptz,
                PRIMARY KEY (stream, first_block),
                CHECK (first_block <= last_block),
                CHECK (block_number BETWEEN first_block AND last_block),
                CHECK ((block_number IS NULL) = (block_hash IS NULL)),
                CHECK ((block_number IS NULL) = (parent_hash IS NULL))
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "ALTER TABLE _indexer_tables
                 ADD COLUMN IF NOT EXISTS is_token_transfer boolean NOT NULL DEFAULT false",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // What is not known is null.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _indexer_contracts (
                table_name text  NOT NULL REFERENCES _indexer_tables ON DELETE CASCADE,
                address    bytea NOT NULL,
                name       text,
                symbol     text,
                decimals   smallint CHECK (decimals BETWEEN 0 AND 255),
                PRIMARY KEY (table_name, address)
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // Version 0.1 allowed one table per stream and kept its name there.
        sqlx::raw_sql(
            "DO $$ BEGIN
                IF EXISTS (
                    SELECT FROM pg_attribute
                    WHERE attrelid = '_indexer_streams'::regclass
                      AND attname = 'table_name' AND NOT attisdropped
                ) THEN
                    INSERT INTO _indexer_tables SELECT table_name, stream FROM _indexer_streams;
                    ALTER TABLE _indexer_streams DROP COLUMN table_name;
                END IF;
            END $$",
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;

        let stored: Option<(String, Vec<String>)> = sqlx::query_as(
            "SELECT fingerprint, ARRAY(
                 SELECT table_name FROM _indexer_tables WHERE stream = $1
             ) FROM _indexer_streams WHERE stream = $1",
        )
        .bind(&self.stream)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;

        match stored {
            Some((stored, mut names)) => {
                let mut expected: Vec<_> = self.tables.iter().map(|table| &table.name).collect();
                expected.sort_unstable();
                names.sort_unstable();
                if stored != fingerprint || !names.iter().eq(expected.iter().copied()) {
                    return Err(SinkError::Invalid(format!(
                        "stream {:?} was created for {stored:?} with tables {names:?}, but the \
                         config now says {fingerprint:?} with tables {expected:?}; use a new \
                         name and new tables",
                        self.stream
                    )));
                }
            }
            None => {
                sqlx::query("INSERT INTO _indexer_streams (stream, fingerprint) VALUES ($1, $2)")
                    .bind(&self.stream)
                    .bind(fingerprint)
                    .execute(&mut *tx)
                    .await
                    .map_err(backend)?;
                for table in self.tables.iter() {
                    self.create_table(&mut tx, table).await?;
                }
            }
        }
        tx.commit().await.map_err(backend)
    }

    async fn create_table(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: &Table,
    ) -> Result<(), SinkError> {
        let name = quote(&table.name);
        // Never adopt a table we did not create: it may hold unrelated data.
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&name)
            .fetch_one(&mut **tx)
            .await
            .map_err(backend)?;
        if exists {
            return Err(SinkError::Invalid(format!(
                "table {name} already exists but does not belong to stream {:?}",
                self.stream
            )));
        }

        let columns: String = table
            .columns
            .iter()
            .map(|column| format!("{} {} NOT NULL, ", quote(&column.name), sql_type(column.ty)))
            .collect();
        // All names are validated in `connect`.
        for statement in [
            format!(
                "CREATE TABLE {name} (
                    block_number bigint NOT NULL,
                    block_hash   bytea  NOT NULL,
                    tx_hash      bytea  NOT NULL,
                    log_index    bigint NOT NULL,
                    {columns}
                    PRIMARY KEY (block_hash, log_index)
                )"
            ),
            // Rolling back a reorg deletes by block number.
            format!("CREATE INDEX ON {name} (block_number)"),
        ] {
            sqlx::query(AssertSqlSafe(statement))
                .execute(&mut **tx)
                .await
                .map_err(backend)?;
        }
        sqlx::query("INSERT INTO _indexer_tables (table_name, stream) VALUES ($1, $2)")
            .bind(&table.name)
            .bind(&self.stream)
            .execute(&mut **tx)
            .await
            .map_err(backend)?;
        Ok(())
    }

    /// Stores which contracts each table holds events of. Returns the addresses
    /// of those that are not fully described yet.
    pub async fn register_contracts(
        &self,
        contracts: &[Contract],
    ) -> Result<Vec<Vec<u8>>, SinkError> {
        let (tables, addresses): (Vec<_>, Vec<_>) = contracts
            .iter()
            .map(|contract| (&*contract.table, &*contract.address))
            .unzip();
        let transfers: Vec<_> = contracts.iter().map(|c| c.is_token_transfer).collect();
        // All at once: a reader must not take the first of several tokens for
        // the only one.
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query(
            "INSERT INTO _indexer_contracts (table_name, address)
             SELECT * FROM UNNEST($1::text[], $2::bytea[])
             ORDER BY 1, 2
             ON CONFLICT DO NOTHING",
        )
        .bind(&tables)
        .bind(&addresses)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "UPDATE _indexer_tables SET is_token_transfer = true
             FROM UNNEST($1::text[], $2::boolean[]) AS contracts (name, is_transfer)
             WHERE table_name = name AND is_transfer AND NOT is_token_transfer",
        )
        .bind(&tables)
        .bind(&transfers)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let unknown = sqlx::query_scalar(
            "SELECT DISTINCT address
             FROM _indexer_contracts JOIN _indexer_tables USING (table_name)
             WHERE stream = $1 AND (name IS NULL OR symbol IS NULL OR decimals IS NULL)",
        )
        .bind(&self.stream)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(unknown)
    }

    /// Adds what is known about a contract now. Never forgets what was known.
    pub async fn describe_contract(
        &self,
        address: &[u8],
        description: &Description,
    ) -> Result<(), SinkError> {
        sqlx::query(
            "UPDATE _indexer_contracts AS contract
             SET name = COALESCE(contract.name, $3),
                 symbol = COALESCE(contract.symbol, $4),
                 decimals = COALESCE(contract.decimals, $5)
             FROM _indexer_tables AS stored
             WHERE stored.table_name = contract.table_name
               AND stream = $1 AND address = $2",
        )
        .bind(&self.stream)
        .bind(address)
        .bind(&description.name)
        .bind(&description.symbol)
        .bind(description.decimals.map(i16::from))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    /// Makes sure that no other instances share the stream.
    async fn claim_alone(&self) -> Result<(), SinkError> {
        let (shared, leased): (bool, bool) = sqlx::query_as(
            "UPDATE _indexer_streams
             SET lease_owner = CASE WHEN lease_until > clock_timestamp() THEN lease_owner END
             WHERE stream = $1
             RETURNING shared_to IS NOT NULL, lease_owner IS NOT NULL",
        )
        .bind(&self.stream)
        .fetch_one(&self.pool)
        .await
        .map_err(backend)?;
        if shared {
            return Err(SinkError::Invalid(format!(
                "several instances have started to index stream {:?} in parts; they must \
                 finish that before one can continue alone",
                self.stream
            )));
        }
        if leased {
            return Err(SinkError::Invalid(format!(
                "stream {:?} is in use by an instance that shares it with others",
                self.stream
            )));
        }
        Ok(())
    }

    async fn insert(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        records: &[Record],
    ) -> Result<(), SinkError> {
        let by_table = group_by_table(records, self.tables.len())?;
        for (table, records) in self.tables.iter().zip(&by_table) {
            if !records.is_empty() {
                self.copy(tx, table, records).await?;
            }
        }
        Ok(())
    }

    /// Loads the records of one table with `COPY`. A duplicate key fails the
    /// whole commit: the cursor already prevents replays, so it means a bug
    /// that must not be hidden.
    async fn copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: &Table,
        records: &[&Record],
    ) -> Result<(), SinkError> {
        let mut statement = format!("COPY {} ({}", quote(&table.name), POSITION.join(", "));
        for column in &table.columns {
            statement.push_str(", ");
            statement.push_str(&quote(&column.name));
        }
        statement.push_str(") FROM STDIN");

        // An error drops `tx`, which rolls back. `copy` must still be ended
        // explicitly, or the connection would stay in copy mode.
        let mut copy = tx.copy_in_raw(&statement).await.map_err(backend)?;
        let mut buffer = String::with_capacity(COPY_BUFFER + 1024);
        for record in records {
            if let Err(error) = write_row(&mut buffer, record, table) {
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

/// Appends one line in the `COPY` text format.
fn write_row(buffer: &mut String, record: &Record, table: &Table) -> Result<(), SinkError> {
    let columns = &table.columns;
    if record.values.len() != columns.len() {
        return Err(SinkError::Invalid(format!(
            "a record has {} values for {} columns of table {}",
            record.values.len(),
            columns.len(),
            table.name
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
            (Value::Bool(value), ColumnType::Bool) => {
                buffer.push(if *value { 't' } else { 'f' });
            }
            (Value::Int64(value), ColumnType::Int64) => {
                write!(buffer, "{value}").expect("writing to a string cannot fail");
            }
            (Value::Int256(text), ColumnType::Int256 | ColumnType::Uint256) if is_integer(text) => {
                buffer.push_str(text);
            }
            (Value::Bytes(bytes), ColumnType::Bytes) => write_hex(buffer, bytes),
            (Value::Text(text), ColumnType::Text) | (Value::Json(text), ColumnType::Json)
                if !text.contains('\0') =>
            {
                write_text(buffer, text);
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

fn is_integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Escapes what would otherwise end the value or the row.
fn write_text(buffer: &mut String, text: &str) {
    for c in text.chars() {
        match c {
            '\\' => buffer.push_str("\\\\"),
            '\t' => buffer.push_str("\\t"),
            '\n' => buffer.push_str("\\n"),
            '\r' => buffer.push_str("\\r"),
            c => buffer.push(c),
        }
    }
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
        if self.owner.is_none() {
            self.claim_alone().await?;
        }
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
                   AND lease_owner IS NOT DISTINCT FROM $7
                   AND shared_to IS NULL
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
        .bind(&self.owner)
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
        if moved != 1 {
            return Err(SinkError::CursorConflict {
                expected: commit.previous,
            });
        }
        self.insert(&mut tx, &commit.records).await?;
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
             WHERE stream = $1 AND block_number = $4 AND block_hash = $5
               AND lease_owner IS NOT DISTINCT FROM $6 AND shared_to IS NULL",
        )
        .bind(&self.stream)
        .bind(to_number)
        .bind(to_hash)
        .bind(from_number)
        .bind(from_hash)
        .bind(&self.owner)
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
        for table in self.tables.iter() {
            let name = quote(&table.name);
            let delete = format!("DELETE FROM {name} WHERE block_number > $1");
            sqlx::query(AssertSqlSafe(delete))
                .bind(keep)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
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
        ColumnType::Bool => "boolean",
        ColumnType::Int64 => "bigint",
        ColumnType::Int256 | ColumnType::Uint256 => "numeric(78, 0)",
        ColumnType::Bytes => "bytea",
        ColumnType::Text => "text",
        ColumnType::Json => "jsonb",
    }
}

/// Lets names like `from` and `order` be used. Safe only for validated names.
fn quote(name: &str) -> String {
    format!("\"{name}\"")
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
    use indexer_core::Column;

    use super::*;

    fn table(name: &str, columns: &[(&str, ColumnType)]) -> Table {
        Table {
            name: name.into(),
            columns: columns
                .iter()
                .map(|&(name, ty)| Column {
                    name: name.into(),
                    ty,
                })
                .collect(),
        }
    }

    #[test]
    fn rows_are_written_in_copy_format_and_reject_bad_values() {
        let write = |columns: &[(&str, ColumnType)], values| {
            let record = Record {
                table: 0,
                block: BlockRef {
                    number: 5,
                    hash: BlockHash([0xab; 32]),
                },
                tx_hash: [0x0f; 32],
                log_index: 7,
                values,
            };
            let mut buffer = String::new();
            write_row(&mut buffer, &record, &table("t", columns)).map(|()| buffer)
        };
        let columns = [
            ("a", ColumnType::Bytes),
            ("b", ColumnType::Int256),
            ("c", ColumnType::Int64),
            ("d", ColumnType::Bool),
            ("e", ColumnType::Text),
        ];
        let row = vec![
            Value::Bytes(vec![]),
            Value::Int256("-12".into()),
            Value::Int64(-3),
            Value::Bool(true),
            Value::Text("a\tb\n\\N\r".into()),
        ];
        assert_eq!(
            write(&columns, row.clone()).unwrap(),
            format!(
                "5\t\\\\x{}\t\\\\x{}\t7\t\\\\x\t-12\t-3\tt\ta\\tb\\n\\\\N\\r\n",
                "ab".repeat(32),
                "0f".repeat(32)
            )
        );
        assert!(write(&columns[1..], row).is_err());
        // Anything else could smuggle in extra columns or rows.
        for bad in ["", "-", "--1", "1-", "1\t2", "1\n", "NaN", "\\N"] {
            let result = write(&columns[1..2], vec![Value::Int256(bad.into())]);
            assert!(result.is_err(), "{bad:?}");
        }
        assert!(write(&columns[..1], vec![Value::Int64(1)]).is_err());
        assert!(write(&columns[4..], vec![Value::Text("\0".into())]).is_err());
    }
}
