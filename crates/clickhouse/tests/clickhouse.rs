//! Needs a server: `docker compose --profile test up -d --wait`, set
//! `TEST_CLICKHOUSE_URL`, then `cargo test -- --include-ignored`. Every test
//! uses its own tables.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use indexer_clickhouse::{ClickhouseSink, ClickhouseSinkConfig};
use indexer_core::*;

const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";
const I256_MIN: &str =
    "-57896044618658097711785492504343953926634992332820282019728792003956564819968";

fn url() -> String {
    std::env::var("TEST_CLICKHOUSE_URL").expect("TEST_CLICKHOUSE_URL must be set")
}

fn column(name: &str, ty: ColumnType) -> Column {
    Column {
        name: name.into(),
        ty,
    }
}

/// The stream's first table has the name of the stream.
fn tables(stream: &str) -> Vec<Table> {
    let table = |name: String| Table {
        name,
        columns: vec![
            column("owner", ColumnType::Bytes),
            column("amount", ColumnType::Uint256),
        ],
    };
    vec![table(stream.into()), table(format!("{stream}_b"))]
}

fn config(test: &str) -> ClickhouseSinkConfig {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    ClickhouseSinkConfig {
        url: url(),
        stream: format!("{test}_{nanos}_{id}"),
        fingerprint: "it's v1 \\ of\tthis".into(),
    }
}

async fn connect(config: &ClickhouseSinkConfig) -> Result<ClickhouseSink, SinkError> {
    ClickhouseSink::connect(config.clone(), tables(&config.stream)).await
}

/// Runs a statement and returns the rows as text.
async fn sql(statement: &str) -> Vec<String> {
    let mut url = reqwest::Url::parse(&url()).unwrap();
    let (user, password) = (
        url.username().to_owned(),
        url.password().unwrap().to_owned(),
    );
    let database = url.path().trim_matches('/').to_owned();
    url.set_username("").unwrap();
    url.set_password(None).unwrap();
    url.set_path("/");
    url.query_pairs_mut()
        .append_pair("database", &database)
        .append_pair("mutations_sync", "1");
    let response = reqwest::Client::new()
        .post(url)
        .header("X-ClickHouse-User", user)
        .header("X-ClickHouse-Key", password)
        .body(statement.to_owned())
        .send()
        .await
        .unwrap();
    let is_success = response.status().is_success();
    let text = response.text().await.unwrap();
    assert!(is_success, "{statement}: {text}");
    text.lines().map(Into::into).collect()
}

fn block(number: u64) -> BlockRef {
    let mut hash = [b'\\'; 32];
    hash[..8].copy_from_slice(&number.to_be_bytes());
    BlockRef {
        number,
        hash: BlockHash(hash),
    }
}

fn record(number: u64, log_index: u64) -> Record {
    Record {
        table: (log_index % 2) as usize,
        block: block(number),
        tx_hash: [b'\n'; 32],
        log_index,
        values: vec![
            Value::Bytes(vec![4; 20]),
            Value::Int256((number * 10 + log_index).to_string()),
        ],
    }
}

fn commit(previous: Option<u64>, cursor: u64, records: Vec<Record>) -> Commit {
    Commit {
        previous: previous.map(block),
        parent_hash: block(cursor).hash,
        cursor: block(cursor),
        finalized: Some(cursor),
        records,
    }
}

#[tokio::test]
#[ignore = "needs TEST_CLICKHOUSE_URL"]
async fn stores_rows_and_resumes_from_the_cursor() {
    let config = config("resume");
    let sink = connect(&config).await.unwrap();
    assert_eq!(sink.load().await.unwrap(), Progress::default());
    // Connecting again before the first commit is fine.
    let sink_again = connect(&config).await.unwrap();
    sink.commit(commit(
        None,
        10,
        vec![record(9, 0), record(9, 1), record(9, 2)],
    ))
    .await
    .unwrap();
    // Blocks without records still move the cursor.
    sink.commit(commit(Some(10), 20, vec![])).await.unwrap();

    let progress = connect(&config).await.unwrap().load().await.unwrap();
    assert_eq!(progress.cursor, Some(block(20)));
    assert_eq!(progress.finalized, Some(20));
    let stream = &config.stream;
    let rows = |table: String| async move {
        sql(&format!(
            "SELECT block_number, lower(hex(block_hash)), hex(tx_hash), log_index, hex(owner),
                    amount FROM {table} FINAL ORDER BY log_index"
        ))
        .await
    };
    let row = |index: u64| {
        let hash = block(9).hash.to_string();
        let (tx, owner) = ("0A".repeat(32), "04".repeat(20));
        format!("9\t{}\t{tx}\t{index}\t{owner}\t{}", &hash[2..], 90 + index)
    };
    assert_eq!(rows(stream.clone()).await, [row(0), row(2)]);
    assert_eq!(rows(format!("{stream}_b")).await, [row(1)]);

    // The other process still believes that nothing is stored.
    let result = sink_again.commit(commit(None, 30, vec![])).await;
    assert!(matches!(result, Err(SinkError::CursorConflict { .. })));
}

#[tokio::test]
#[ignore = "needs TEST_CLICKHOUSE_URL"]
async fn blocks_that_can_change_are_refused() {
    let config = config("final");
    let sink = connect(&config).await.unwrap();
    for finalized in [None, Some(9)] {
        let commit = Commit {
            finalized,
            ..commit(None, 10, vec![record(10, 0)])
        };
        assert!(sink.commit(commit).await.is_err());
    }
    assert_eq!(sink.load().await.unwrap().cursor, None);
    sink.commit(commit(None, 10, vec![])).await.unwrap();
    let rollback = Rollback {
        previous: block(10),
        to: None,
    };
    assert!(sink.rollback(rollback).await.is_err());
    assert_eq!(sink.load().await.unwrap().cursor, Some(block(10)));
}

#[tokio::test]
#[ignore = "needs TEST_CLICKHOUSE_URL"]
async fn tables_and_streams_of_others_are_not_touched() {
    let config = config("owner");
    let sink = connect(&config).await.unwrap();
    let changed = ClickhouseSinkConfig {
        fingerprint: "v2".into(),
        ..config.clone()
    };
    assert!(connect(&changed).await.is_err());
    sink.commit(commit(None, 10, vec![])).await.unwrap();
    assert!(connect(&changed).await.is_err());

    let other = ClickhouseSinkConfig {
        stream: format!("{}_other", config.stream),
        ..config.clone()
    };
    let result = ClickhouseSink::connect(other, tables(&config.stream)).await;
    assert!(result.is_err());

    // Resuming would leave a gap that nobody notices.
    sql(&format!("DROP TABLE {}", config.stream)).await;
    assert!(connect(&config).await.is_err());
}

#[tokio::test]
#[ignore = "needs TEST_CLICKHOUSE_URL"]
async fn every_column_type_survives_the_round_trip() {
    let config = config("types");
    // Reserved words are fine as names.
    let table = Table {
        name: config.stream.clone(),
        columns: vec![
            column("from", ColumnType::Bytes),
            column("order", ColumnType::Bool),
            column("user", ColumnType::Int64),
            column("limit", ColumnType::Int256),
            column("group", ColumnType::Uint256),
            column("select", ColumnType::Text),
            column("table", ColumnType::Json),
        ],
    };
    let sink = ClickhouseSink::connect(config.clone(), vec![table])
        .await
        .unwrap();
    let text = "tab\t newline\n return\r \\N \\. \\ \"quote\" ' 한글 🦀 \u{1} \0";
    let record = Record {
        table: 0,
        values: vec![
            Value::Bytes((0..=255).collect()),
            Value::Bool(true),
            Value::Int64(i64::MIN),
            Value::Int256(I256_MIN.into()),
            Value::Int256(U256_MAX.into()),
            Value::Text(text.into()),
            Value::Json(r#"["1",{"a":"b\\c\n"}]"#.into()),
        ],
        ..record(1, 0)
    };
    sink.commit(commit(None, 1, vec![record])).await.unwrap();

    let rows = sql(&format!(
        "SELECT hex(`from`), `order`, `user`, `limit`, `group`, hex(`select`),
                hex(JSONExtractString(`table`, 2, 'a')) FROM {}",
        config.stream
    ))
    .await;
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02X}")).collect() };
    let bytes: Vec<u8> = (0..=255).collect();
    let expected = [
        &hex(&bytes),
        "true",
        &i64::MIN.to_string(),
        I256_MIN,
        U256_MAX,
        &hex(text.as_bytes()),
        &hex(b"b\\c\n"),
    ];
    assert_eq!(rows, [expected.join("\t")]);
}

/// A chain of final blocks with up to 4 logs each.
struct FinalChain {
    head: u64,
}

fn items(number: u64) -> impl Iterator<Item = (u64, u64)> {
    (0..number % 5).map(move |index| (number, index))
}

#[async_trait]
impl Source for FinalChain {
    type Item = (u64, u64);

    async fn heads(&self) -> Result<Heads, SourceError> {
        Ok(Heads {
            head: self.head,
            hash: None,
            finalized: Some(self.head),
        })
    }

    async fn block_hash(&self, number: u64) -> Result<BlockHash, SourceError> {
        Ok(block(number).hash)
    }

    async fn fetch(&self, range: BlockRange) -> Result<Chunk<Self::Item>, SourceError> {
        Ok(Chunk {
            range,
            parent_hash: block(range.from - 1).hash,
            last: block(range.to),
            items: (range.from..=range.to).flat_map(items).collect(),
        })
    }
}

struct Logs(Vec<Table>);

impl Processor<(u64, u64)> for Logs {
    fn tables(&self) -> &[Table] {
        &self.0
    }

    fn process(&self, &(number, index): &(u64, u64)) -> Result<Option<Record>, ProcessError> {
        Ok(Some(record(number, index)))
    }
}

async fn index(config: &ClickhouseSinkConfig, head: u64, batch: u64) -> Result<(), EngineError> {
    let sink = connect(config).await?;
    let engine = EngineConfig {
        start_block: 1,
        end_block: Some(head),
        batch_size: batch,
        max_batch_size: batch,
        concurrency: 2,
        poll_interval: Duration::from_millis(10),
        max_retries: 0,
        retry_backoff: Duration::from_millis(1),
    };
    let processor = Logs(tables(&config.stream));
    let engine = Engine::new(FinalChain { head }, processor, sink, engine)?;
    engine.run(&CancellationToken::new()).await.map(|_| ())
}

/// Kills two rival processes at arbitrary moments, over and over.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs TEST_CLICKHOUSE_URL"]
async fn kills_and_rivals_leave_neither_gaps_nor_duplicates() {
    const HEAD: u64 = 300;
    let config = config("chaos");
    connect(&config).await.unwrap();
    for table in tables(&config.stream) {
        // Keeps the duplicates, so that they can be counted.
        sql(&format!("SYSTEM STOP MERGES {}", table.name)).await;
    }
    let mut kills = 0;
    for round in 0_u64.. {
        assert!(round < 500, "no progress");
        // Other batch sizes than before, so that repeated writes overlap.
        let run = |seed: u64| {
            let config = config.clone();
            async move {
                let time = Duration::from_millis(15 + seed * 7919 % 120);
                let run = index(&config, HEAD, 3 + seed * 31 % 11);
                match tokio::time::timeout(time, run).await {
                    Ok(Err(EngineError::Sink(SinkError::CursorConflict { .. }))) | Err(_) => 1,
                    Ok(result) => {
                        result.unwrap();
                        0
                    }
                }
            }
        };
        let (a, b) = tokio::join!(run(round * 2), run(round * 2 + 1));
        kills += a + b;
        if connect(&config).await.unwrap().load().await.unwrap().cursor == Some(block(HEAD)) {
            break;
        }
    }
    assert!(kills >= 5, "only {kills} runs were cut short");

    let mut repeated = 0;
    for (table, name) in tables(&config.stream).iter().map(|t| &t.name).enumerate() {
        let expected: Vec<_> = (1..=HEAD)
            .flat_map(items)
            .filter(|(_, index)| index % 2 == table as u64)
            .map(|(number, index)| format!("{number}\t{index}\t{}", number * 10 + index))
            .collect();
        let rows = sql(&format!(
            "SELECT block_number, log_index, amount FROM {name} FINAL
             ORDER BY block_number, log_index"
        ))
        .await;
        assert_eq!(rows, expected, "{name}");
        let stored = sql(&format!("SELECT count() FROM {name}")).await;
        repeated += stored[0].parse::<usize>().unwrap() - expected.len();
    }
    // Otherwise this test would prove nothing.
    assert!(repeated > 0, "no rows were written twice");
}
