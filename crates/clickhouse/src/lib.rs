//! ClickHouse sink for finalized blocks.
//!
//! ClickHouse has no transactions over several tables, so rows and the cursor
//! cannot change together. Instead, everything may be written twice: the rows
//! go first and the cursor last, so whatever is stored without a cursor after a
//! crash is simply written again. Final blocks give the same rows every time,
//! and the tables keep one row per position on the chain. The same argument
//! covers two processes that run by mistake: at worst they repeat each other.
//!
//! It would not hold for blocks that a reorg can replace, so those are refused.
//!
//! Duplicates disappear when ClickHouse merges parts, which happens some time
//! later. Queries that need exact results must use `FINAL`.

use std::{io::Write, time::Duration};

use async_trait::async_trait;
use indexer_core::{
    BlockHash, BlockRef, ColumnType, Commit, POSITION, Progress, Record, Rollback, Sink, SinkError,
    Table, Value, check_tables, group_by_table,
};
use percent_encoding::percent_decode_str;
use reqwest::{Client, Url};

/// Survive a power loss like the cursor of other sinks does. By default
/// ClickHouse confirms rows that are only in the page cache.
const DURABLE: &str = "fsync_after_insert = 1, fsync_part_directory = 1";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
pub struct ClickhouseSinkConfig {
    /// `http://user:password@host:8123/database`
    pub url: String,
    /// Name under which the cursor is stored.
    pub stream: String,
    /// Describes what the stream indexes. A stored stream refuses to resume
    /// with a different one, since old and new rows would not belong together.
    pub fingerprint: String,
}

pub struct ClickhouseSink {
    client: Client,
    url: Url,
    user: String,
    password: String,
    database: String,
    stream: String,
    fingerprint: String,
    tables: Vec<Table>,
}

impl ClickhouseSink {
    /// Connects, and on first use creates the tables. Each table belongs to
    /// this stream only.
    pub async fn connect(
        config: ClickhouseSinkConfig,
        tables: Vec<Table>,
    ) -> Result<Self, SinkError> {
        check_tables(&tables)?;
        // The reason is left out on purpose: the URL contains a password.
        let invalid = || SinkError::Invalid("the ClickHouse url is not valid".into());
        let mut url = Url::parse(&config.url).map_err(|_| invalid())?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(SinkError::Invalid(
                "the ClickHouse url must start with http:// or https://".into(),
            ));
        }
        let decode = |text: &str| percent_decode_str(text).decode_utf8_lossy().into_owned();
        let or_default = |text: String| {
            if text.is_empty() {
                "default".into()
            } else {
                text
            }
        };
        let user = or_default(decode(url.username()));
        let password = decode(url.password().unwrap_or_default());
        let database = or_default(decode(url.path().trim_matches('/')));
        url.set_username("").map_err(|()| invalid())?;
        url.set_password(None).map_err(|()| invalid())?;
        url.set_path("/");
        url.set_query(None);

        let client = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(backend)?;
        let sink = Self {
            client,
            url,
            user,
            password,
            database,
            stream: config.stream,
            fingerprint: config.fingerprint,
            tables,
        };
        sink.register().await?;
        Ok(sink)
    }

    async fn register(&self) -> Result<(), SinkError> {
        self.execute(
            &format!(
                "CREATE TABLE IF NOT EXISTS _indexer_cursors (
                    stream       String,
                    block_number UInt64,
                    block_hash   FixedString(32),
                    fingerprint  String,
                    updated_at   DateTime64(3) DEFAULT now64(3)
                ) ENGINE = ReplacingMergeTree(block_number) ORDER BY stream SETTINGS {DURABLE}"
            ),
            &[],
        )
        .await?;

        let is_new = self.cursor().await?.is_none();
        // The comment marks a table as ours. It is set in the same step that
        // creates the table, so a crash cannot leave one without it.
        let comment = format!("rust-indexer {:?}: {}", self.stream, self.fingerprint);
        for table in &self.tables {
            if is_new {
                self.execute(&create_table(table, &comment), &[]).await?;
            }
            let stored = self
                .execute(
                    "SELECT comment FROM system.tables
                     WHERE database = currentDatabase() AND name = {name:String}
                     FORMAT TabSeparatedRaw",
                    &[("name", &table.name)],
                )
                .await?;
            if stored.is_empty() {
                return Err(SinkError::Invalid(format!(
                    "stream {:?} has a cursor, but its table {:?} is gone; use a new name",
                    self.stream, table.name
                )));
            }
            if stored.strip_suffix('\n') != Some(&comment) {
                return Err(SinkError::Invalid(format!(
                    "table {:?} already exists but does not belong to stream {:?} with this \
                     config; use a new name and new tables",
                    table.name, self.stream
                )));
            }
        }
        Ok(())
    }

    /// The highest cursor that was ever stored. All rows up to any cursor were
    /// stored before it, so this holds even if several processes wrote some.
    async fn cursor(&self) -> Result<Option<BlockRef>, SinkError> {
        let row = self
            .execute(
                "SELECT block_number, hex(block_hash), fingerprint FROM _indexer_cursors
                 WHERE stream = {stream:String} ORDER BY block_number DESC LIMIT 1
                 FORMAT TabSeparatedRaw",
                &[("stream", &self.stream)],
            )
            .await?;
        if row.is_empty() {
            return Ok(None);
        }
        let mut fields = row.strip_suffix('\n').unwrap_or(&row).splitn(3, '\t');
        let mut next = || fields.next().unwrap_or_default();
        let (number, hash, fingerprint) = (next(), next(), next());
        if fingerprint != self.fingerprint {
            return Err(SinkError::Invalid(format!(
                "stream {:?} was created for {fingerprint:?}, but the config now says {:?}; use \
                 a new name and new tables",
                self.stream, self.fingerprint
            )));
        }
        let invalid = || SinkError::Invalid(format!("the stored cursor is not valid: {row:?}"));
        Ok(Some(BlockRef {
            number: number.parse().map_err(|_| invalid())?,
            hash: BlockHash(from_hex(hash).ok_or_else(invalid)?),
        }))
    }

    async fn insert(&self, table: &Table, records: &[&Record]) -> Result<(), SinkError> {
        let mut body = vec![];
        for record in records {
            write_row(&mut body, record, table)?;
        }
        let mut statement = format!(
            "INSERT INTO {} ({}",
            quote(&table.name),
            POSITION.join(", ")
        );
        for column in &table.columns {
            statement.push_str(", ");
            statement.push_str(&quote(&column.name));
        }
        statement.push_str(") FORMAT TabSeparated");
        self.send(&[("query", &statement)], body).await?;
        Ok(())
    }

    /// Runs a statement with values for its `{name:Type}` placeholders.
    async fn execute(
        &self,
        statement: &str,
        parameters: &[(&str, &str)],
    ) -> Result<String, SinkError> {
        let parameters: Vec<_> = parameters
            .iter()
            .map(|(name, value)| (format!("param_{name}"), escape(value)))
            .collect();
        let parameters: Vec<_> = parameters
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        self.send(&parameters, statement.into()).await
    }

    async fn send(&self, query: &[(&str, &str)], body: Vec<u8>) -> Result<String, SinkError> {
        let mut url = self.url.clone();
        url.query_pairs_mut()
            .append_pair("database", &self.database)
            // Errors could otherwise follow after a successful status.
            .append_pair("wait_end_of_query", "1")
            // Confirm rows only once they are written.
            .append_pair("async_insert", "0")
            .extend_pairs(query);
        let response = self
            .client
            .post(url)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .body(body)
            .send()
            .await
            .map_err(backend)?;
        let status = response.status();
        let is_error = !status.is_success()
            || response
                .headers()
                .contains_key("X-ClickHouse-Exception-Code");
        let text = response.text().await.map_err(backend)?;
        if is_error {
            let message: String = text.trim().chars().take(500).collect();
            return Err(SinkError::Backend(
                format!("ClickHouse answered {status}: {message}").into(),
            ));
        }
        Ok(text)
    }
}

#[async_trait]
impl Sink for ClickhouseSink {
    async fn load(&self) -> Result<Progress, SinkError> {
        let cursor = self.cursor().await?;
        Ok(Progress {
            cursor,
            finalized: cursor.map(|block| block.number),
        })
    }

    async fn checkpoints(&self) -> Result<Vec<BlockRef>, SinkError> {
        // Final blocks are never rolled back.
        Ok(self.cursor().await?.into_iter().collect())
    }

    async fn commit(&self, commit: Commit) -> Result<(), SinkError> {
        if commit.finalized < Some(commit.cursor.number) {
            return Err(SinkError::Invalid(format!(
                "block {} is not final yet, and ClickHouse can only store final blocks",
                commit.cursor.number
            )));
        }
        // This only reports two processes that run by mistake. If both pass it
        // at the same time, they store the same rows.
        if self.cursor().await? != commit.previous {
            return Err(SinkError::CursorConflict {
                expected: commit.previous,
            });
        }
        let by_table = group_by_table(&commit.records, self.tables.len())?;
        for (table, records) in self.tables.iter().zip(&by_table) {
            if !records.is_empty() {
                self.insert(table, records).await?;
            }
        }
        self.execute(
            "INSERT INTO _indexer_cursors (stream, block_number, block_hash, fingerprint)
             SELECT {stream:String}, {number:UInt64}, unhex({hash:String}), {fingerprint:String}",
            &[
                ("stream", &self.stream),
                ("number", &commit.cursor.number.to_string()),
                ("hash", &commit.cursor.hash.to_string()[2..]),
                ("fingerprint", &self.fingerprint),
            ],
        )
        .await?;
        Ok(())
    }

    async fn rollback(&self, rollback: Rollback) -> Result<(), SinkError> {
        Err(SinkError::Invalid(format!(
            "block {} is final and cannot be rolled back",
            rollback.previous.number
        )))
    }
}

fn create_table(table: &Table, comment: &str) -> String {
    let columns: String = table
        .columns
        .iter()
        .map(|column| format!(", {} {}", quote(&column.name), sql_type(column.ty)))
        .collect();
    format!(
        "CREATE TABLE IF NOT EXISTS {} (
            block_number UInt64,
            block_hash   FixedString(32),
            tx_hash      FixedString(32),
            log_index    UInt64
            {columns}
        ) ENGINE = ReplacingMergeTree ORDER BY (block_number, log_index)
        SETTINGS {DURABLE} COMMENT '{}'",
        quote(&table.name),
        escape(comment)
    )
}

fn sql_type(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Bool => "Bool",
        ColumnType::Int64 => "Int64",
        ColumnType::Int256 => "Int256",
        ColumnType::Uint256 => "UInt256",
        // `String` holds any bytes.
        ColumnType::Bytes | ColumnType::Text | ColumnType::Json => "String",
    }
}

/// Appends one line in the `TabSeparated` format.
fn write_row(buffer: &mut Vec<u8>, record: &Record, table: &Table) -> Result<(), SinkError> {
    let columns = &table.columns;
    if record.values.len() != columns.len() {
        return Err(SinkError::Invalid(format!(
            "a record has {} values for {} columns of table {}",
            record.values.len(),
            columns.len(),
            table.name
        )));
    }
    let write = |buffer: &mut Vec<u8>, number: &dyn std::fmt::Display| {
        write!(buffer, "{number}").expect("writing to a vector cannot fail");
    };
    write(buffer, &record.block.number);
    buffer.push(b'\t');
    write_escaped(buffer, &record.block.hash.0);
    buffer.push(b'\t');
    write_escaped(buffer, &record.tx_hash);
    buffer.push(b'\t');
    write(buffer, &record.log_index);
    for (value, column) in record.values.iter().zip(columns) {
        buffer.push(b'\t');
        match (value, column.ty) {
            (Value::Bool(value), ColumnType::Bool) => write(buffer, value),
            (Value::Int64(value), ColumnType::Int64) => write(buffer, value),
            (Value::Int256(text), ty @ (ColumnType::Int256 | ColumnType::Uint256))
                if is_integer(text, ty == ColumnType::Int256) =>
            {
                buffer.extend(text.bytes());
            }
            (Value::Bytes(bytes), ColumnType::Bytes) => write_escaped(buffer, bytes),
            (Value::Text(text), ColumnType::Text) | (Value::Json(text), ColumnType::Json) => {
                write_escaped(buffer, text.as_bytes());
            }
            _ => {
                return Err(SinkError::Invalid(format!(
                    "{value:?} is not a valid {:?} for column {}",
                    column.ty, column.name
                )));
            }
        }
    }
    buffer.push(b'\n');
    Ok(())
}

fn is_integer(text: &str, signed: bool) -> bool {
    let digits = text
        .strip_prefix('-')
        .filter(|_| signed)
        .unwrap_or(text)
        .as_bytes();
    !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

/// Escapes what would otherwise end the value, the row or a string literal.
fn write_escaped(buffer: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        match byte {
            b'\\' => buffer.extend(b"\\\\"),
            b'\t' => buffer.extend(b"\\t"),
            b'\n' => buffer.extend(b"\\n"),
            b'\r' => buffer.extend(b"\\r"),
            b'\'' => buffer.extend(b"\\'"),
            byte => buffer.push(byte),
        }
    }
}

fn escape(text: &str) -> String {
    let mut buffer = vec![];
    write_escaped(&mut buffer, text.as_bytes());
    String::from_utf8(buffer).expect("escaping adds only ASCII")
}

fn from_hex(text: &str) -> Option<[u8; 32]> {
    let mut bytes = [0; 32];
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}

/// Safe only for names that passed `check_tables`.
fn quote(name: &str) -> String {
    format!("`{name}`")
}

/// The URL is removed because it contains whole statements.
fn backend(error: reqwest::Error) -> SinkError {
    SinkError::Backend(Box::new(error.without_url()))
}

#[cfg(test)]
mod tests {
    use indexer_core::Column;

    use super::*;

    fn write(ty: ColumnType, value: Value) -> Result<Vec<u8>, SinkError> {
        let table = Table {
            name: "t".into(),
            columns: vec![Column {
                name: "a".into(),
                ty,
            }],
        };
        let record = Record {
            table: 0,
            block: BlockRef {
                number: 5,
                hash: BlockHash([b'h'; 32]),
            },
            tx_hash: [b'\t'; 32],
            log_index: 7,
            values: vec![value],
        };
        let mut buffer = vec![];
        write_row(&mut buffer, &record, &table).map(|()| buffer)
    }

    #[test]
    fn rows_cannot_be_broken_by_their_values() {
        let row = write(
            ColumnType::Bytes,
            Value::Bytes(b"\0\t\n\r\\N'\xff".to_vec()),
        )
        .unwrap();
        let expected = [
            b"5\t",
            &b"h".repeat(32)[..],
            b"\t",
            &b"\\t".repeat(32),
            b"\t7\t\0\\t\\n\\r\\\\N\\'\xff\n",
        ];
        assert_eq!(row, expected.concat());

        for bad in ["", "-", "--1", "1-", "1\t2", "1\n", "NaN"] {
            let value = Value::Int256(bad.into());
            assert!(write(ColumnType::Int256, value).is_err(), "{bad:?}");
        }
        assert!(write(ColumnType::Int256, Value::Int256("-1".into())).is_ok());
        assert!(write(ColumnType::Uint256, Value::Int256("-1".into())).is_err());
        assert!(write(ColumnType::Bytes, Value::Int64(1)).is_err());
    }

    #[tokio::test]
    async fn bad_urls_are_reported_without_the_password() {
        for url in ["secret", "postgres://user:secret@localhost/db"] {
            let config = ClickhouseSinkConfig {
                url: url.into(),
                stream: "s".into(),
                fingerprint: String::new(),
            };
            let error = ClickhouseSink::connect(config, vec![]).await.err().unwrap();
            assert!(!error.to_string().contains("secret"), "{error}");
        }
    }
}
