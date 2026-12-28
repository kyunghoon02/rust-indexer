//! Needs a database: `docker compose up -d --wait`, set `TEST_DATABASE_URL`,
//! then `cargo test -- --include-ignored`. Every test uses its own tables.

use std::time::{SystemTime, UNIX_EPOCH};

use indexer_core::*;
use indexer_postgres::{PostgresSink, PostgresSinkConfig};
use sqlx::{AssertSqlSafe, PgPool};

const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set")
}

fn column(name: &str, ty: ColumnType) -> Column {
    Column {
        name: name.into(),
        ty,
    }
}

/// The stream's first table has the name of the stream.
fn tables(config: &PostgresSinkConfig) -> Vec<Table> {
    let table = |name: String| Table {
        name,
        columns: vec![
            column("owner", ColumnType::Bytes),
            column("amount", ColumnType::Int256),
        ],
    };
    vec![
        table(config.stream.clone()),
        table(format!("{}_b", config.stream)),
    ]
}

fn config(test: &str) -> PostgresSinkConfig {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let stream = format!("{test}_{nanos}");
    PostgresSinkConfig {
        url: url(),
        stream,
        fingerprint: "v1".into(),
    }
}

async fn connect(config: &PostgresSinkConfig) -> Result<PostgresSink, SinkError> {
    PostgresSink::connect(config.clone(), tables(config)).await
}

fn block(number: u64) -> BlockRef {
    let mut hash = [0; 32];
    hash[..8].copy_from_slice(&number.to_be_bytes());
    BlockRef {
        number,
        hash: BlockHash(hash),
    }
}

fn record(number: u64, log_index: u64) -> Record {
    Record {
        table: 0,
        block: block(number),
        tx_hash: [3; 32],
        log_index,
        values: vec![Value::Bytes(vec![4; 20]), Value::Int256(U256_MAX.into())],
    }
}

fn commit(previous: Option<u64>, cursor: u64, records: Vec<Record>) -> Commit {
    Commit {
        previous: previous.map(block),
        parent_hash: block(previous.unwrap_or(0)).hash,
        cursor: block(cursor),
        finalized: None,
        records,
    }
}

async fn count(config: &PostgresSinkConfig) -> i64 {
    count_in(&config.stream).await
}

async fn count_in(table: &str) -> i64 {
    let pool = PgPool::connect(&url()).await.unwrap();
    sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(&pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn stores_rows_and_resumes_from_the_cursor() {
    let config = config("resume");
    let sink = connect(&config).await.unwrap();
    assert_eq!(sink.load().await.unwrap().cursor, None);
    sink.commit(commit(None, 10, vec![record(9, 0), record(9, 1)]))
        .await
        .unwrap();
    // Blocks without records still move the cursor.
    sink.commit(commit(Some(10), 20, vec![])).await.unwrap();

    let sink = connect(&config).await.unwrap();
    assert_eq!(sink.load().await.unwrap().cursor, Some(block(20)));

    let pool = PgPool::connect(&url()).await.unwrap();
    type Row = (i64, Vec<u8>, i64, Vec<u8>, String);
    let rows: Vec<Row> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT block_number, block_hash, log_index, owner, amount::text FROM {} ORDER BY log_index",
        config.stream
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    let row = |index| {
        (
            9,
            block(9).hash.0.to_vec(),
            index,
            vec![4; 20],
            U256_MAX.to_owned(),
        )
    };
    assert_eq!(rows, [row(0), row(1)]);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn failed_insert_leaves_neither_rows_nor_cursor() {
    let config = config("atomic");
    let sink = connect(&config).await.unwrap();
    sink.commit(commit(None, 10, vec![record(10, 0)]))
        .await
        .unwrap();

    // The duplicate key fails after the cursor update in the same transaction.
    let bad = vec![record(11, 0), record(11, 1), record(11, 1)];
    let error = sink.commit(commit(Some(10), 11, bad)).await.unwrap_err();
    assert!(matches!(error, SinkError::Backend(_)), "{error}");

    assert_eq!(sink.load().await.unwrap().cursor, Some(block(10)));
    assert_eq!(count(&config).await, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn sink_stays_usable_after_an_aborted_copy() {
    let config = config("abort");
    let sink = connect(&config).await.unwrap();
    // More failures than pooled connections, so a stuck one would be noticed.
    for _ in 0..5 {
        let mut bad = record(1, 1);
        bad.values[1] = Value::Int256("1\t2".into());
        let error = sink
            .commit(commit(None, 1, vec![record(1, 0), bad]))
            .await
            .unwrap_err();
        assert!(matches!(error, SinkError::Invalid(_)), "{error}");
        assert_eq!(sink.load().await.unwrap().cursor, None);
        assert_eq!(count(&config).await, 0);
    }
    sink.commit(commit(None, 1, vec![record(1, 0)]))
        .await
        .unwrap();
    assert_eq!(count(&config).await, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn only_one_of_two_rival_processes_commits() {
    let config = config("rivals");
    let (a, b) = tokio::try_join!(connect(&config), connect(&config)).unwrap();
    for start in 0..20 {
        let previous = (start > 0).then_some(start);
        let next = || commit(previous, start + 1, vec![record(start + 1, 0)]);
        let (a, b) = tokio::join!(a.commit(next()), b.commit(next()));
        assert!(a.is_ok() != b.is_ok(), "{a:?} {b:?}");
        let error = a.err().or(b.err()).unwrap();
        assert!(matches!(error, SinkError::CursorConflict { .. }), "{error}");
    }
    assert_eq!(count(&config).await, 20);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn large_commits_exceed_one_copy_buffer() {
    let config = config("large");
    let sink = connect(&config).await.unwrap();
    let records = (0..25_000).map(|index| record(1, index)).collect();
    sink.commit(commit(None, 1, records)).await.unwrap();
    assert_eq!(count(&config).await, 25_000);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn refuses_changed_streams_and_foreign_tables() {
    let config = config("guard");
    connect(&config).await.unwrap();

    let changed = PostgresSinkConfig {
        fingerprint: "v2".into(),
        ..config.clone()
    };
    let error = connect(&changed).await.err().unwrap();
    assert!(matches!(error, SinkError::Invalid(_)), "{error}");

    let error = PostgresSink::connect(config.clone(), tables(&config)[..1].to_vec())
        .await
        .err()
        .unwrap();
    assert!(matches!(error, SinkError::Invalid(_)), "{error}");

    let thief = PostgresSinkConfig {
        stream: format!("{}_thief", config.stream),
        ..config.clone()
    };
    // Its first table is new, but must not be left behind either.
    let stolen = [&tables(&thief)[..1], &tables(&config)[1..]].concat();
    let error = PostgresSink::connect(thief.clone(), stolen).await;
    let error = error.err().unwrap().to_string();
    assert!(error.contains("already exists"), "{error}");
    connect(&thief).await.unwrap();
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn rollback_removes_later_blocks_and_can_be_continued() {
    let config = config("rollback");
    let sink = connect(&config).await.unwrap();
    for number in 1..=5 {
        let previous = (number > 1).then(|| number - 1);
        sink.commit(commit(previous, number, vec![record(number, 0)]))
            .await
            .unwrap();
    }
    let rollback = |previous, to: Option<u64>| Rollback {
        previous: block(previous),
        to: to.map(block),
    };
    sink.rollback(rollback(5, Some(3))).await.unwrap();
    assert_eq!(sink.load().await.unwrap().cursor, Some(block(3)));
    assert_eq!(
        sink.checkpoints().await.unwrap(),
        [block(3), block(2), block(1)]
    );
    assert_eq!(count(&config).await, 3);

    // A process that still believes in the old cursor must not interfere.
    let error = sink.rollback(rollback(5, Some(1))).await.unwrap_err();
    assert!(matches!(error, SinkError::CursorConflict { .. }), "{error}");
    assert_eq!(count(&config).await, 3);

    sink.commit(commit(Some(3), 4, vec![record(4, 0)]))
        .await
        .unwrap();
    assert_eq!(count(&config).await, 4);

    sink.rollback(rollback(4, None)).await.unwrap();
    assert_eq!(sink.load().await.unwrap().cursor, None);
    assert_eq!(sink.checkpoints().await.unwrap(), []);
    assert_eq!(count(&config).await, 0);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn checkpoints_older_than_the_newest_final_one_are_dropped() {
    let sink = connect(&config("prune")).await.unwrap();
    for (number, finalized) in [(10, None), (20, Some(5)), (30, Some(25)), (40, Some(29))] {
        let previous = (number > 10).then(|| number - 10);
        sink.commit(Commit {
            finalized,
            ..commit(previous, number, vec![])
        })
        .await
        .unwrap();
    }
    assert_eq!(
        sink.checkpoints().await.unwrap(),
        [block(40), block(30), block(20)]
    );
    assert_eq!(sink.load().await.unwrap().finalized, Some(29));

    // Once the cursor itself is final, nothing older is needed.
    sink.commit(Commit {
        finalized: Some(90),
        ..commit(Some(40), 50, vec![])
    })
    .await
    .unwrap();
    assert_eq!(sink.checkpoints().await.unwrap(), [block(50)]);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn all_tables_of_a_stream_change_together() {
    let config = config("multi");
    let other = format!("{}_b", config.stream);
    let sink = connect(&config).await.unwrap();
    let in_other = |number, log_index| Record {
        table: 1,
        ..record(number, log_index)
    };
    let mixed = [record(1, 0), in_other(1, 1), record(2, 0), in_other(2, 1)];
    sink.commit(commit(None, 1, mixed[..2].to_vec()))
        .await
        .unwrap();
    sink.commit(commit(Some(1), 2, mixed[2..].to_vec()))
        .await
        .unwrap();
    assert_eq!((count(&config).await, count_in(&other).await), (2, 2));

    // The first table is written before the second one fails.
    let bad = vec![record(3, 0), in_other(3, 1), in_other(3, 1)];
    sink.commit(commit(Some(2), 3, bad)).await.unwrap_err();
    let nowhere = Record {
        table: 2,
        ..record(3, 0)
    };
    sink.commit(commit(Some(2), 3, vec![nowhere]))
        .await
        .unwrap_err();
    assert_eq!((count(&config).await, count_in(&other).await), (2, 2));
    assert_eq!(sink.load().await.unwrap().cursor, Some(block(2)));

    sink.rollback(Rollback {
        previous: block(2),
        to: Some(block(1)),
    })
    .await
    .unwrap();
    assert_eq!((count(&config).await, count_in(&other).await), (1, 1));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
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
            column("select", ColumnType::Text),
            column("table", ColumnType::Json),
        ],
    };
    let sink = PostgresSink::connect(config.clone(), vec![table])
        .await
        .unwrap();
    let text = "tab\t newline\n return\r \\N \\. \\ \"quote\" ' 한글 🦀 \u{1}";
    let values = |sign: &str, text: &str, integer| {
        vec![
            Value::Bytes(vec![0, 255]),
            Value::Bool(integer > 0),
            Value::Int64(integer),
            Value::Int256(format!("{sign}{U256_MAX}")),
            Value::Text(text.into()),
            Value::Json(r#"["1",{"a":"b\\c\n"}]"#.into()),
        ]
    };
    let rows = [values("-", text, i64::MIN), values("", "", i64::MAX)];
    let records = rows.into_iter().zip(0..).map(|(values, index)| Record {
        values,
        ..record(1, index)
    });
    sink.commit(commit(None, 1, records.collect()))
        .await
        .unwrap();

    let pool = PgPool::connect(&url()).await.unwrap();
    type Row = (Vec<u8>, bool, i64, String, String, String);
    let rows: Vec<Row> = sqlx::query_as(AssertSqlSafe(format!(
        r#"SELECT "from", "order", "user", "limit"::text, "select", "table"->1->>'a'
           FROM {} ORDER BY log_index"#,
        config.stream
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    let row = |sign: &str, text: &str, integer| {
        (
            vec![0, 255],
            integer > 0,
            integer,
            format!("{sign}{U256_MAX}"),
            text.to_owned(),
            "b\\c\n".to_owned(),
        )
    };
    assert_eq!(rows, [row("-", text, i64::MIN), row("", "", i64::MAX)]);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn databases_of_version_0_1_are_upgraded() {
    // The metadata tables are shared, so the old ones need a schema of their own.
    let mut config = config("upgrade");
    let schema = config.stream.clone();
    let pool = PgPool::connect(&url()).await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE SCHEMA {schema};
         CREATE TABLE {schema}._indexer_streams (
             stream       text PRIMARY KEY,
             table_name   text NOT NULL UNIQUE,
             fingerprint  text NOT NULL,
             block_number bigint,
             block_hash   bytea,
             updated_at   timestamptz NOT NULL DEFAULT now()
         );
         CREATE TABLE {schema}.old_table (id int);
         INSERT INTO {schema}._indexer_streams (stream, table_name, fingerprint)
         VALUES ('old', 'old_table', 'v0');"
    )))
    .execute(&pool)
    .await
    .unwrap();
    config.url = format!("{}?options=-c%20search_path%3D{schema}", url());

    // Twice, since upgrading must not run again.
    for _ in 0..2 {
        connect(&config).await.unwrap();
    }
    let owners: Vec<(String, String)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT table_name, stream FROM {schema}._indexer_tables ORDER BY table_name"
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    let expected = [
        ("old_table".into(), "old".into()),
        (schema.clone(), schema.clone()),
        (format!("{schema}_b"), schema),
    ];
    assert_eq!(owners, expected);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn contracts_are_described_step_by_step() {
    let (config, other) = (config("contracts"), config("contracts_other"));
    let sink = connect(&config).await.unwrap();
    let address = |byte: u8| vec![byte; 20];
    let contracts = |config: &PostgresSinkConfig| {
        let contract = |table: &str, byte, is_token_transfer| Contract {
            table: table.into(),
            address: address(byte),
            is_token_transfer,
        };
        let second = format!("{}_b", config.stream);
        [
            contract(&config.stream, 1, true),
            contract(&config.stream, 2, true),
            contract(&second, 1, false),
        ]
    };
    let other_sink = connect(&other).await.unwrap();
    other_sink
        .register_contracts(&contracts(&other))
        .await
        .unwrap();

    let mut unknown = sink.register_contracts(&contracts(&config)).await.unwrap();
    unknown.sort();
    assert_eq!(unknown, [address(1), address(2)]);

    // The first attempt only finds out some of it, and a later one the rest.
    let partial = Description {
        symbol: Some("USDC".into()),
        ..Description::default()
    };
    sink.describe_contract(&address(1), &partial).await.unwrap();
    let rest = Description {
        name: Some("USD Coin".into()),
        symbol: None,
        decimals: Some(255),
    };
    sink.describe_contract(&address(1), &rest).await.unwrap();

    // As after a restart.
    let sink = connect(&config).await.unwrap();
    let unknown = sink.register_contracts(&contracts(&config)).await.unwrap();
    assert_eq!(unknown, [address(2)]);

    let pool = PgPool::connect(&url()).await.unwrap();
    type Row = (bool, Vec<u8>, Option<String>, Option<String>, Option<i16>);
    let rows = async |stream: &str| -> Vec<Row> {
        sqlx::query_as(
            "SELECT is_token_transfer, address, name, symbol, decimals
             FROM _indexer_contracts JOIN _indexer_tables USING (table_name)
             WHERE stream = $1 ORDER BY table_name, address",
        )
        .bind(stream)
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let known = |is_transfer| {
        let (name, symbol) = (Some("USD Coin".into()), Some("USDC".into()));
        (is_transfer, address(1), name, symbol, Some(255))
    };
    let nothing = |is_transfer, byte| (is_transfer, address(byte), None, None, None);
    assert_eq!(
        rows(&config.stream).await,
        [known(true), nothing(true, 2), known(false)]
    );
    // The same address can be another contract on another chain.
    assert_eq!(
        rows(&other.stream).await,
        [nothing(true, 1), nothing(true, 2), nothing(false, 1)]
    );
}
