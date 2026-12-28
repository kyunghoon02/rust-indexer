//! What the page shows, read from the tables that the indexer writes.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::Serialize;
use sqlx::{
    AssertSqlSafe, PgPool, Postgres, Transaction,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::time::Instant;

/// Divides every selectable range.
const BUCKETS: i64 = 24;
/// For a whole request, including the time it waits for another one.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Browsers cannot format more.
const MAX_DECIMALS: u32 = 100;

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct StoredTable {
    pub name: String,
    /// PostgreSQL's estimate, once it has analyzed the table. Counting would
    /// read all of it.
    pub rows: Option<i64>,
    /// For transfers of a single ERC-20 token, if it has a symbol.
    pub token: Option<TokenName>,
    /// Seconds since the indexer last stored a block, if it has. Not a time, as
    /// the clock of the browser may be wrong. Unlike the events, never cached.
    pub saved_ago: Option<i64>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct TokenName {
    pub symbol: String,
    pub name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Events {
    pub chain: Option<i64>,
    /// `None` until the indexer has stored something.
    pub blocks: Option<Blocks>,
    pub count: i64,
    /// In block order, each with the same number of blocks. Only the first may
    /// have fewer, if the indexer started in the middle of it.
    pub buckets: Vec<Bucket>,
    /// What the event itself contains, without its position on the chain.
    pub columns: Vec<Column>,
    pub latest: Vec<Event>,
    /// For transfers of a single ERC-20 token whose decimals are known.
    pub token: Option<Token>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Blocks {
    pub first: i64,
    pub last: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Bucket {
    pub blocks: Blocks,
    pub count: i64,
    /// Only for token transfers.
    pub amount: Option<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Column {
    pub name: String,
    /// As PostgreSQL calls it, without the precision.
    #[serde(rename = "type")]
    pub ty: String,
}

/// Values are strings, since JSON numbers are not exact beyond 2^53.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Event {
    pub block: i64,
    pub tx: String,
    pub log_index: i64,
    pub values: Vec<String>,
}

/// Amounts are in the smallest unit of the token.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Token {
    pub symbol: Option<String>,
    pub decimals: u32,
    pub amount: String,
    pub largest: Vec<Event>,
    pub senders: Vec<Address>,
    pub receivers: Vec<Address>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Address {
    pub address: String,
    pub count: i64,
    pub amount: String,
}

impl Events {
    /// How long to show this result. The more blocks, the longer it takes to
    /// load them and the less new ones change. With 12 seconds per block, this
    /// is 0.1% of the time that the blocks took.
    fn max_age(&self) -> Duration {
        let blocks = self
            .blocks
            .map_or(0, |blocks| blocks.last - blocks.first + 1);
        Duration::from_millis(12 * blocks.unsigned_abs())
    }
}

/// Cheap to clone, so that waiting requests can share it.
type Loaded = Result<Arc<Events>, Arc<sqlx::Error>>;
type Cached = Arc<tokio::sync::Mutex<Option<(Instant, Loaded)>>>;

pub struct Database {
    pool: PgPool,
    /// By table and number of blocks.
    cache: Mutex<HashMap<(String, i64), Cached>>,
}

impl Database {
    /// Connects on first use, so the page also starts before the database.
    pub fn new(options: PgConnectOptions) -> Self {
        // Stops queries whose result nobody waits for any more.
        let timeout = format!("{}s", TIMEOUT.as_secs());
        let options = options.options([("statement_timeout", timeout)]);
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with(options);
        Self {
            pool,
            cache: Mutex::default(),
        }
    }

    pub async fn tables(&self) -> sqlx::Result<Vec<StoredTable>> {
        // The indexer creates both when it first runs. Older ones do not know
        // about contracts.
        let (has_tables, has_contracts): (bool, bool) = sqlx::query_as(
            "SELECT to_regclass('_indexer_tables') IS NOT NULL,
                    to_regclass('_indexer_contracts') IS NOT NULL",
        )
        .fetch_one(&self.pool)
        .await?;
        if !has_tables {
            return Ok(vec![]);
        }
        let tokens = if has_contracts {
            "SELECT table_name, min(symbol) AS symbol, min(name) AS name
             FROM _indexer_contracts JOIN _indexer_tables USING (table_name)
             WHERE is_token_transfer
             GROUP BY table_name HAVING count(*) = 1"
        } else {
            "SELECT NULL AS table_name, NULL AS symbol, NULL AS name WHERE false"
        };
        type Row = (
            String,
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<i64>,
        );
        let tables: Vec<Row> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT table_name, NULLIF(reltuples, -1)::bigint, symbol, name,
                    CASE WHEN block_number IS NOT NULL
                         THEN GREATEST(extract(epoch FROM now() - updated_at), 0)::bigint END
             FROM _indexer_tables JOIN _indexer_streams USING (stream)
             LEFT JOIN pg_class ON pg_class.oid = to_regclass(quote_ident(table_name))
             LEFT JOIN ({tokens}) AS tokens USING (table_name)
             ORDER BY 1"
        )))
        .fetch_all(&self.pool)
        .await?;
        let tables = tables
            .into_iter()
            .map(|(table, rows, symbol, name, saved_ago)| StoredTable {
                name: table,
                rows,
                token: symbol.map(|symbol| TokenName { symbol, name }),
                saved_ago,
            });
        Ok(tables.collect())
    }

    /// Events in the last `blocks` stored blocks, or `None` if the indexer has
    /// no such table.
    pub async fn events(
        &self,
        table: &str,
        blocks: i64,
    ) -> Result<Option<Arc<Events>>, Arc<sqlx::Error>> {
        tokio::time::timeout(TIMEOUT, self.cached_events(table, blocks))
            .await
            .unwrap_or_else(|_| {
                let error = std::io::ErrorKind::TimedOut.into();
                Err(Arc::new(sqlx::Error::Io(error)))
            })
    }

    async fn cached_events(
        &self,
        table: &str,
        blocks: i64,
    ) -> Result<Option<Arc<Events>>, Arc<sqlx::Error>> {
        let arrived = Instant::now();
        if !self
            .tables()
            .await?
            .iter()
            .any(|stored| stored.name == table)
        {
            return Ok(None);
        }
        let key = (table.to_owned(), blocks);
        let cached = self.cache.lock().unwrap().entry(key).or_default().clone();
        // Locked while loading, so that many visitors cause only one query.
        let mut cached = cached.lock().await;
        if let Some((at, loaded)) = &*cached {
            let is_fresh = match loaded {
                Ok(events) => at.elapsed() < events.max_age(),
                // Trying again for each request that waited would take forever.
                Err(_) => *at >= arrived,
            };
            if is_fresh {
                return loaded.clone().map(Some);
            }
        }
        let loaded = self.load(table, blocks).await;
        let loaded = loaded.map(Arc::new).map_err(Arc::new);
        *cached = Some((Instant::now(), loaded.clone()));
        loaded.map(Some)
    }

    async fn load(&self, table: &str, blocks: i64) -> sqlx::Result<Events> {
        // One snapshot, so that the parts agree while the indexer is writing.
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        // The table may also have later blocks, while instances share older
        // ones. Up to `last`, there are no gaps.
        let (chain, start, last): (Option<i64>, Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT substring(fingerprint FROM '^evm chain=([0-9]+) ')::bigint,
                    substring(fingerprint FROM '^evm chain=[0-9]+ start=([0-9]+) ')::bigint,
                    block_number
             FROM _indexer_streams JOIN _indexer_tables USING (stream)
             WHERE table_name = $1",
        )
        .bind(table)
        .fetch_one(&mut *tx)
        .await?;
        let columns = columns(&mut tx, table).await?;
        let token = token(&mut tx, table).await?;
        let mut events = Events {
            chain,
            blocks: None,
            count: 0,
            buckets: vec![],
            columns,
            latest: vec![],
            token: None,
        };
        let Some(last) = last else { return Ok(events) };
        let start = start.unwrap_or(0);
        let first = last - blocks + 1;
        let mut reader = Reader {
            tx,
            table: quote(table),
            first,
            last,
        };
        events.blocks = Some(Blocks {
            first: first.max(start),
            last,
        });

        let transfer = match (token, &*events.columns) {
            (Some(token), [_contract, from, to, amount]) => Some((
                token,
                quote(&from.name),
                quote(&to.name),
                quote(&amount.name),
            )),
            _ => None,
        };
        let amount = transfer.as_ref().map(|(.., amount)| &**amount);
        let total;
        (events.count, total, events.buckets) =
            reader.buckets(start, blocks / BUCKETS, amount).await?;
        let position = "block_number DESC, log_index DESC";
        events.latest = reader.events(&events.columns, position).await?;
        if let Some(((symbol, decimals), from, to, amount)) = transfer {
            let largest = format!("{amount} DESC, {position}");
            events.token = Some(Token {
                symbol,
                decimals,
                amount: total.unwrap_or_default(),
                largest: reader.events(&events.columns, &largest).await?,
                senders: reader.addresses(&from, &amount).await?,
                receivers: reader.addresses(&to, &amount).await?,
            });
        }
        Ok(events)
    }
}

/// Symbol and decimals of the token whose transfers the table holds. Amounts of
/// several tokens cannot be added up.
async fn token(
    tx: &mut Transaction<'_, Postgres>,
    table: &str,
) -> sqlx::Result<Option<(Option<String>, u32)>> {
    // An older indexer does not store it, and a failed query would end `tx`.
    let is_stored = "SELECT to_regclass('_indexer_contracts') IS NOT NULL";
    if !sqlx::query_scalar(is_stored).fetch_one(&mut **tx).await? {
        return Ok(None);
    }
    let contracts: Vec<(Option<String>, Option<i16>)> = sqlx::query_as(
        "SELECT symbol, decimals FROM _indexer_contracts JOIN _indexer_tables USING (table_name)
         WHERE table_name = $1 AND is_token_transfer
         LIMIT 2",
    )
    .bind(table)
    .fetch_all(&mut **tx)
    .await?;
    let [(symbol, Some(decimals))] = &*contracts else {
        return Ok(None);
    };
    let decimals = u32::try_from(*decimals).ok().filter(|n| *n <= MAX_DECIMALS);
    Ok(decimals.map(|decimals| (symbol.clone(), decimals)))
}

async fn columns(tx: &mut Transaction<'_, Postgres>, table: &str) -> sqlx::Result<Vec<Column>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT attname::text, format_type(atttypid, NULL) FROM pg_attribute
         WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped
           AND attname NOT IN ('block_number', 'block_hash', 'tx_hash', 'log_index')
         ORDER BY attnum",
    )
    .bind(quote(table))
    .fetch_all(&mut **tx)
    .await?;
    let columns = rows.into_iter().map(|(name, ty)| Column { name, ty });
    Ok(columns.collect())
}

/// Reads rows of `table` from block `first` to `last`. Names are quoted.
struct Reader {
    tx: Transaction<'static, Postgres>,
    table: String,
    first: i64,
    last: i64,
}

impl Reader {
    /// The number of events and the sum of `amount`, for all blocks and for
    /// each bucket of `size` blocks. Leaves out buckets before block `start`.
    async fn buckets(
        &mut self,
        start: i64,
        size: i64,
        amount: Option<&str>,
    ) -> sqlx::Result<(i64, Option<String>, Vec<Bucket>)> {
        let value = amount.unwrap_or("NULL::numeric");
        // The row for all blocks has no bucket.
        let rows: Vec<(Option<i64>, i64, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT bucket, count(*), sum(amount)::text
                 FROM (
                     SELECT (block_number - $1) / $3 AS bucket, {value} AS amount FROM {}
                     WHERE block_number BETWEEN $1 AND $2
                 ) AS events
                 GROUP BY ROLLUP (bucket)",
            self.table
        )))
        .bind(self.first)
        .bind(self.last)
        .bind(size)
        .fetch_all(&mut *self.tx)
        .await?;
        let find = |bucket: Option<i64>| {
            let row = rows.iter().find(|row| row.0 == bucket);
            let (count, sum) = row.map_or((0, None), |row| (row.1, row.2.clone()));
            (count, amount.map(|_| sum.unwrap_or("0".into())))
        };
        let (count, total) = find(None);
        let buckets = (0..BUCKETS)
            .map(|index| (index, self.first + index * size))
            .filter(|(_, first)| first + size > start)
            .map(|(index, first)| {
                let (count, amount) = find(Some(index));
                let blocks = Blocks {
                    first: first.max(start),
                    last: first + size - 1,
                };
                Bucket {
                    blocks,
                    count,
                    amount,
                }
            });
        Ok((count, total, buckets.collect()))
    }

    /// The first 10 events in the given order.
    async fn events(&mut self, columns: &[Column], order: &str) -> sqlx::Result<Vec<Event>> {
        let text = |column: &Column| {
            let name = quote(&column.name);
            match &*column.ty {
                "bytea" => format!("'0x' || encode({name}, 'hex')"),
                _ => format!("{name}::text"),
            }
        };
        let values: Vec<_> = columns.iter().map(text).collect();
        // Picks the rows first, so that only those are converted to text.
        let rows: Vec<(i64, String, i64, Vec<String>)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT block_number, '0x' || encode(tx_hash, 'hex'), log_index, ARRAY[{}]::text[]
             FROM (
                 SELECT * FROM {} WHERE block_number BETWEEN $1 AND $2
                 ORDER BY {order} LIMIT 10
             ) AS events
             ORDER BY {order}",
            values.join(", "),
            self.table
        )))
        .bind(self.first)
        .bind(self.last)
        .fetch_all(&mut *self.tx)
        .await?;
        let events = rows.into_iter();
        let events = events.map(|(block, tx, log_index, values)| Event {
            block,
            tx,
            log_index,
            values,
        });
        Ok(events.collect())
    }

    /// The 10 values of `column` with the highest sum of `amount`.
    async fn addresses(&mut self, column: &str, amount: &str) -> sqlx::Result<Vec<Address>> {
        let rows: Vec<(String, i64, String)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT '0x' || encode({column}, 'hex'), count(*), sum({amount})::text FROM {}
             WHERE block_number BETWEEN $1 AND $2
             GROUP BY {column} ORDER BY sum({amount}) DESC, {column} LIMIT 10",
            self.table
        )))
        .bind(self.first)
        .bind(self.last)
        .fetch_all(&mut *self.tx)
        .await?;
        let addresses = rows.into_iter().map(|(address, count, amount)| Address {
            address,
            count,
            amount,
        });
        Ok(addresses.collect())
    }
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
