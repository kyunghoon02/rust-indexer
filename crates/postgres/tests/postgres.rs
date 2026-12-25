//! Needs a database: `docker compose up -d --wait`, set `TEST_DATABASE_URL`,
//! then `cargo test -- --include-ignored`. Every test uses its own tables.

use std::time::{SystemTime, UNIX_EPOCH};

use indexer_core::*;
use indexer_postgres::{PostgresSink, PostgresSinkConfig};
use sqlx::{AssertSqlSafe, PgPool};

const COLUMNS: &[Column] = &[
    Column {
        name: "owner",
        ty: ColumnType::Bytes,
    },
    Column {
        name: "amount",
        ty: ColumnType::Uint256,
    },
];
const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set")
}

fn config(test: &str) -> PostgresSinkConfig {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("{test}_{nanos}");
    PostgresSinkConfig {
        url: url(),
        stream: name.clone(),
        table: name,
        fingerprint: "v1".into(),
    }
}

async fn connect(config: &PostgresSinkConfig) -> Result<PostgresSink, SinkError> {
    PostgresSink::connect(config.clone(), COLUMNS).await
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
        block: block(number),
        tx_hash: [3; 32],
        log_index,
        values: vec![Value::Bytes(vec![4; 20]), Value::Uint256(U256_MAX.into())],
    }
}

fn commit(previous: Option<u64>, cursor: u64, records: Vec<Record>) -> Commit {
    Commit {
        previous: previous.map(block),
        cursor: block(cursor),
        finalized: None,
        records,
    }
}

async fn count(config: &PostgresSinkConfig) -> i64 {
    let pool = PgPool::connect(&url()).await.unwrap();
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM {}",
        config.table
    )))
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
        config.table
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
        bad.values[1] = Value::Uint256("1\t2".into());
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

    let thief = PostgresSinkConfig {
        stream: "thief".into(),
        ..config.clone()
    };
    let error = connect(&thief).await.err().unwrap().to_string();
    assert!(error.contains("already exists"), "{error}");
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
