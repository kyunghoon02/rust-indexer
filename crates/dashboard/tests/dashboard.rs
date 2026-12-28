//! The page over tables that the real sink created. Needs a database:
//!
//! ```text
//! docker compose up -d --wait
//! TEST_DATABASE_URL=postgres://indexer:indexer@127.0.0.1:5433/postgres \
//!     cargo test -p indexer-dashboard -- --include-ignored
//! ```

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures::future::join_all;
use indexer_core::{Column, ColumnType, Contract, Description, Table};
use indexer_dashboard::{Address, Blocks, Database, Events, StoredTable, TokenName, router};
use indexer_postgres::{PostgresSink, PostgresSinkConfig};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool, postgres::PgConnectOptions};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

/// A database of its own, since the page shows every table of the indexer.
async fn new_database(test: &str) -> String {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("dashboard_{test}_{nanos}");
    let pool = PgPool::connect(&url).await.unwrap();
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&pool)
        .await
        .unwrap();
    let (server, _) = url.rsplit_once('/').unwrap();
    format!("{server}/{name}")
}

async fn drop_database(url: &str) {
    let (server, name) = url.rsplit_once('/').unwrap();
    let pool = PgPool::connect(&format!("{server}/postgres"))
        .await
        .unwrap();
    // The server of the test may still be connected.
    sqlx::query(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
        .execute(&pool)
        .await
        .unwrap();
}

/// Creates the tables `transfers` of a token and `events`, which start at `start`.
async fn create_tables(url: &str, start: u64) -> PgPool {
    let config = PostgresSinkConfig {
        url: url.into(),
        stream: "test".into(),
        fingerprint: format!("evm chain=1 start={start} transfers: ..."),
    };
    let table = |name: &str, columns: &[(&str, ColumnType)]| Table {
        name: name.into(),
        columns: columns
            .iter()
            .map(|&(name, ty)| Column {
                name: name.into(),
                ty,
            })
            .collect(),
    };
    let transfers = [
        ("contract_address", ColumnType::Bytes),
        ("from", ColumnType::Bytes),
        ("to", ColumnType::Bytes),
        ("amount", ColumnType::Uint256),
    ];
    let events = [
        ("contract_address", ColumnType::Bytes),
        ("order", ColumnType::Int64),
        ("open", ColumnType::Bool),
        ("name", ColumnType::Text),
        ("parts", ColumnType::Json),
    ];
    let tables = vec![table("transfers", &transfers), table("events", &events)];
    let sink = PostgresSink::connect(config, tables).await.unwrap();
    let contract = |table: &str, is_token_transfer| Contract {
        table: table.into(),
        address: vec![0xcc],
        is_token_transfer,
    };
    let contracts = [contract("transfers", true), contract("events", false)];
    sink.register_contracts(&contracts).await.unwrap();
    let token = Description {
        name: Some("USD Coin".into()),
        symbol: Some("USDC".into()),
        decimals: Some(6),
    };
    sink.describe_contract(&[0xcc], &token).await.unwrap();
    PgPool::connect(url).await.unwrap()
}

/// Adds one transfer. The addresses consist of one repeated byte.
async fn transfer(pool: &PgPool, block: i64, index: i64, from: u8, to: u8, amount: &str) {
    sqlx::query(
        "INSERT INTO transfers
             (block_number, block_hash, tx_hash, log_index, contract_address, \"from\", \"to\", amount)
         VALUES ($1, int8send($1), int8send($2), $2, '\\xcc', $3, $4, $5::numeric)",
    )
    .bind(block)
    .bind(index)
    .bind(vec![from; 20])
    .bind(vec![to; 20])
    .bind(amount)
    .execute(pool)
    .await
    .unwrap();
}

async fn store_up_to(pool: &PgPool, block: i64) {
    sqlx::query("UPDATE _indexer_streams SET block_number = $1, block_hash = '\\x00'")
        .bind(block)
        .execute(pool)
        .await
        .unwrap();
}

fn database(url: &str) -> Database {
    Database::new(url.parse().unwrap())
}

async fn load(database: &Database, table: &str) -> Arc<Events> {
    database.events(table, 1_800).await.unwrap().unwrap()
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn sums_token_transfers() {
    let url = new_database("transfers").await;
    let pool = create_tables(&url, 1).await;
    // The first of 24 buckets of 75 blocks starts at 8201.
    store_up_to(&pool, 10_000).await;
    transfer(&pool, 8_200, 0, 9, 9, "1000000").await; // before the range
    transfer(&pool, 8_201, 0, 1, 2, "5").await;
    transfer(&pool, 8_275, 0, 1, 3, "7").await; // last block of the first bucket
    transfer(&pool, 8_276, 0, 2, 3, "7").await;
    transfer(&pool, 10_000, 1, 1, 2, "123456789012345678901234567890").await;
    transfer(&pool, 10_001, 0, 9, 9, "1000000").await; // another instance is still behind

    let database = database(&url);
    let events = load(&database, "transfers").await;
    assert!(
        Arc::ptr_eq(&events, &load(&database, "transfers").await),
        "not cached"
    );
    let blocks = Blocks {
        first: 8_201,
        last: 10_000,
    };
    assert_eq!((events.chain, events.blocks), (Some(1), Some(blocks)));
    assert_eq!(events.count, 4);

    assert_eq!(events.buckets.len(), 24);
    for (bucket, first) in events.buckets.iter().zip((8_201..).step_by(75)) {
        let last = first + 74;
        assert_eq!(bucket.blocks, Blocks { first, last });
        let expected = match first {
            8_201 => (2, "12"),
            8_276 => (1, "7"),
            9_926 => (1, "123456789012345678901234567890"),
            _ => (0, "0"),
        };
        let amount = bucket.amount.as_deref().unwrap();
        assert_eq!((bucket.count, amount), expected, "{first}");
    }

    let numbers = |events: &[indexer_dashboard::Event]| -> Vec<_> {
        events.iter().map(|event| event.block).collect()
    };
    let token = events.token.as_ref().unwrap();
    assert_eq!((token.symbol.as_deref(), token.decimals), (Some("USDC"), 6));
    assert_eq!(token.amount, "123456789012345678901234567909");
    assert_eq!(numbers(&events.latest), [10_000, 8_276, 8_275, 8_201]);
    assert_eq!(numbers(&token.largest), [10_000, 8_276, 8_275, 8_201]);
    let largest = &token.largest[0];
    let [one, two, three] = ["01", "02", "03"].map(|byte| format!("0x{}", byte.repeat(20)));
    let amount = "123456789012345678901234567890";
    assert_eq!(largest.tx, "0x0000000000000001");
    assert_eq!(largest.log_index, 1);
    assert_eq!(largest.values, ["0xcc", &one, &two, amount]);

    let address = |address: &str, count, amount: &str| Address {
        address: address.into(),
        count,
        amount: amount.into(),
    };
    assert_eq!(
        token.senders,
        [
            address(&one, 3, "123456789012345678901234567902"),
            address(&two, 1, "7"),
        ]
    );
    assert_eq!(
        token.receivers,
        [
            address(&two, 2, "123456789012345678901234567895"),
            address(&three, 2, "14"),
        ]
    );
    drop_database(&url).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn shows_any_event_from_the_start_of_the_indexer() {
    let url = new_database("events").await;
    let pool = create_tables(&url, 9_900).await;
    store_up_to(&pool, 10_000).await;
    sqlx::query(
        "INSERT INTO events VALUES
             (9950, '\\x01', '\\x02', 3, '\\xcc', -4, true, 'a \"b\"', '[\"5\", {}]')",
    )
    .execute(&pool)
    .await
    .unwrap();

    let database = database(&url);
    sqlx::query("ANALYZE events").execute(&pool).await.unwrap();
    let table = |name: &str, rows, token| StoredTable {
        name: name.into(),
        rows,
        token,
        saved_ago: None,
    };
    let usdc = TokenName {
        symbol: "USDC".into(),
        name: Some("USD Coin".into()),
    };
    let hour_ago = "UPDATE _indexer_streams SET updated_at = now() - interval '1 hour'";
    sqlx::query(hour_ago).execute(&pool).await.unwrap();
    let mut tables = database.tables().await.unwrap();
    for table in &mut tables {
        let ago = table.saved_ago.take().unwrap();
        assert!((3_600..3_660).contains(&ago), "{ago}");
    }
    assert_eq!(
        tables,
        [
            table("events", Some(1), None),
            table("transfers", None, Some(usdc))
        ]
    );
    assert!(database.events("other", 1_800).await.unwrap().is_none());

    let events = load(&database, "events").await;
    // The indexer read blocks 9900 to 9925 too, and found nothing.
    let bucket = |first, last| Blocks { first, last };
    let buckets: Vec<_> = events
        .buckets
        .iter()
        .map(|b| (b.blocks, b.count, b.amount.is_some()))
        .collect();
    assert_eq!(
        buckets,
        [
            (bucket(9_900, 9_925), 0, false),
            (bucket(9_926, 10_000), 1, false)
        ]
    );
    assert_eq!(events.blocks, Some(bucket(9_900, 10_000)));
    let columns: Vec<_> = events
        .columns
        .iter()
        .map(|column| (&*column.name, &*column.ty))
        .collect();
    assert_eq!(
        columns,
        [
            ("contract_address", "bytea"),
            ("order", "bigint"),
            ("open", "boolean"),
            ("name", "text"),
            ("parts", "jsonb"),
        ]
    );
    assert_eq!(events.latest[0].tx, "0x02");
    assert_eq!(
        events.latest[0].values,
        ["0xcc", "-4", "true", "a \"b\"", "[\"5\", {}]"]
    );
    // Events of the token contract, but no transfers.
    assert_eq!(events.token, None);
    drop_database(&url).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn amounts_need_a_single_token_with_known_decimals() {
    let url = new_database("tokens").await;
    let pool = create_tables(&url, 1).await;
    store_up_to(&pool, 10_000).await;
    transfer(&pool, 10_000, 0, 1, 2, "5").await;
    let decimals = async |change: &'static str| {
        sqlx::raw_sql(change).execute(&pool).await.unwrap();
        let events = load(&database(&url), "transfers").await;
        assert_eq!(events.count, 1);
        events.token.as_ref().map(|token| token.decimals)
    };
    let set = "UPDATE _indexer_contracts SET symbol = NULL, decimals =";
    for (value, expected) in [
        ("0", Some(0)),
        ("100", Some(100)),
        ("101", None),
        ("255", None),
        ("NULL", None),
        ("6", Some(6)),
    ] {
        let change = format!("{set} {value}").leak();
        assert_eq!(decimals(change).await, expected, "{value}");
    }
    // Another token that nothing is known about yet, or that differs.
    let second =
        "INSERT INTO _indexer_contracts (table_name, address) VALUES ('transfers', '\\xdd')";
    assert_eq!(decimals(second).await, None);
    assert_eq!(
        decimals("UPDATE _indexer_contracts SET decimals = 6").await,
        None
    );
    let tokens = async || {
        let tables = database(&url).tables().await.unwrap();
        assert_eq!(tables.len(), 2);
        tables
            .into_iter()
            .filter(|table| table.token.is_some())
            .count()
    };
    assert_eq!(tokens().await, 0, "named after one of two tokens");
    // As an older indexer left it.
    assert_eq!(decimals("DROP TABLE _indexer_contracts").await, None);
    assert_eq!(tokens().await, 0);
    drop_database(&url).await;
}

/// Sends a request to a server on a port of its own.
async fn get(database: Database, path: &str) -> (u16, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(database)).await });
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, body.into())
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn is_empty_until_blocks_are_stored() {
    let url = new_database("empty").await;
    let request = async |path| {
        let (status, body) = get(database(&url), path).await;
        (status, serde_json::from_str(&body).unwrap_or(Value::Null))
    };
    let events = "/api/events?table=events&blocks=1800";
    assert_eq!(request("/api/tables").await, (200, json!([])));
    assert_eq!(request(events).await.0, 404);
    create_tables(&url, 1).await;
    assert_eq!(
        request("/api/tables").await,
        (
            200,
            json!([
                {"name": "events", "rows": null, "token": null, "saved_ago": null},
                {
                    "name": "transfers",
                    "rows": null,
                    "token": {"symbol": "USDC", "name": "USD Coin"},
                    "saved_ago": null,
                },
            ])
        )
    );
    let (status, body) = request(events).await;
    assert_eq!((status, &body["blocks"]), (200, &Value::Null));
    drop_database(&url).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn requests_that_wait_share_a_failure() {
    let url = new_database("failure").await;
    let pool = create_tables(&url, 1).await;
    store_up_to(&pool, 10_000).await;
    // Every load waits for this lock until it is cancelled.
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE transfers IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let options: PgConnectOptions = url.parse().unwrap();
    let database = Database::new(options.options([("lock_timeout", "1s")]));
    let started = Instant::now();
    let results = join_all((0..5).map(|_| database.events("transfers", 1_800))).await;
    assert!(results.iter().all(Result::is_err));
    assert!(started.elapsed() < Duration::from_secs(2), "{started:?}");

    // The failure is not remembered for later requests.
    lock.rollback().await.unwrap();
    assert!(database.events("transfers", 1_800).await.is_ok());
    drop_database(&url).await;
}

#[tokio::test]
async fn answers_without_a_database() {
    let request = async |path| {
        // Nothing listens on this port.
        let (status, body) = get(database("postgres://127.0.0.1:1/none"), path).await;
        assert!(!body.contains("127.0.0.1"), "{body}");
        status
    };
    for path in ["/", "/app.js", "/style.css", "/health"] {
        assert_eq!(request(path).await, 200, "{path}");
    }
    assert_eq!(request("/api/tables").await, 503);
    assert_eq!(request("/api/events?table=events&blocks=1801").await, 400);
    assert_eq!(request("/api/events").await, 400);
}
