//! Real reorgs on a local Anvil chain, end to end into PostgreSQL.
//!
//! Needs `docker compose --profile test up -d --wait` and the variables
//! `TEST_DATABASE_URL` and `TEST_ANVIL_URL`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy::{
    primitives::{Address, B256, U256, hex, keccak256},
    providers::{DynProvider, Provider, ProviderBuilder},
    rpc::types::{Filter, TransactionReceipt},
};
use indexer_core::{CancellationToken, Engine, EngineConfig, Outcome, Processor};
use indexer_evm::{EventConfig, EvmEvents, EvmSource, EvmSourceConfig, Finality, Verification};
use indexer_postgres::{PostgresSink, PostgresSinkConfig};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool};

fn transfer_topic() -> B256 {
    keccak256("Transfer(address,address,uint256)")
}

/// Emits `Transfer(caller, 0x42, calldata)` and `Ping(calldata)` for every call.
fn code() -> Vec<u8> {
    [
        &hex!("60206000600037" "6042" "33" "7f")[..],
        transfer_topic().as_slice(),
        &hex!("60206000a3" "7f"),
        keccak256("Ping(uint256)").as_slice(),
        &hex!("60206000a100"),
    ]
    .concat()
}

/// Creates a contract with this code.
fn deployment(code: &[u8]) -> Vec<u8> {
    let length = u8::try_from(code.len()).unwrap();
    [&[0x60, length][..], &hex!("8060093d393df3"), code].concat()
}

struct Chain {
    provider: DynProvider,
    account: Address,
    contract: Address,
    amount: u64,
}

impl Chain {
    async fn start(url: &str) -> Self {
        let provider = ProviderBuilder::new()
            .connect_http(url.parse().unwrap())
            .erased();
        let accounts: Vec<Address> = provider
            .raw_request("eth_accounts".into(), ())
            .await
            .unwrap();
        let mut chain = Self {
            provider,
            account: accounts[0],
            contract: Address::ZERO,
            amount: 0,
        };
        let deployment = chain
            .send(json!({ "data": hex::encode_prefixed(deployment(&code())) }))
            .await;
        chain.contract = deployment.contract_address.unwrap();
        // Bury the deployment, so that no reorg can remove it.
        chain.request("anvil_mine", json!([20])).await;
        chain
    }

    async fn request(&self, method: &'static str, params: Value) -> Value {
        self.provider
            .raw_request(method.into(), params)
            .await
            .unwrap()
    }

    /// Sends a transaction, which Anvil mines into its own block.
    async fn send(&self, mut transaction: Value) -> TransactionReceipt {
        transaction["from"] = json!(self.account);
        transaction["gas"] = json!("0x30d40");
        let hash = self
            .request("eth_sendTransaction", json!([transaction]))
            .await;
        let hash: B256 = serde_json::from_value(hash).unwrap();
        for _ in 0..200 {
            if let Some(receipt) = self.provider.get_transaction_receipt(hash).await.unwrap() {
                assert!(receipt.status(), "transaction reverted");
                return receipt;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("transaction was not mined");
    }

    async fn transfer(&mut self) {
        self.amount += 1;
        let data = B256::from(U256::from(self.amount));
        self.send(json!({ "to": self.contract, "data": data }))
            .await;
    }

    /// Logs on the canonical chain as (block, block hash, log index, amount).
    async fn logs(&self, topic: B256, from: u64) -> Vec<(i64, Vec<u8>, i64, String)> {
        let filter = Filter::new()
            .address(self.contract)
            .event_signature(topic)
            .from_block(from);
        let logs = self.provider.get_logs(&filter).await.unwrap();
        logs.iter()
            .map(|log| {
                (
                    log.block_number.unwrap() as i64,
                    log.block_hash.unwrap().to_vec(),
                    log.log_index.unwrap() as i64,
                    U256::from_be_slice(&log.inner.data.data).to_string(),
                )
            })
            .collect()
    }
}

/// Waits until the stream has indexed exactly the canonical head, then checks
/// every row.
async fn assert_synced(pool: &PgPool, chain: &Chain, table: &str, start: u64) {
    let head = chain
        .provider
        .get_block_by_number(Default::default())
        .await
        .unwrap()
        .unwrap()
        .header;
    let expected = (Some(head.number as i64), Some(head.hash.to_vec()));
    let mut cursor = (None, None);
    for _ in 0..500 {
        cursor = sqlx::query_as(
            "SELECT block_number, block_hash FROM _indexer_streams WHERE stream = $1",
        )
        .bind(table)
        .fetch_one(pool)
        .await
        .unwrap();
        if cursor == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(cursor, expected, "{table} did not reach the head");

    for (table, topic) in [
        (table.to_owned(), transfer_topic()),
        (format!("{table}_ping"), keccak256("Ping(uint256)")),
    ] {
        let rows: Vec<(i64, Vec<u8>, i64, String)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT block_number, block_hash, log_index, amount::text FROM {table}
             ORDER BY block_number, log_index"
        )))
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(rows, chain.logs(topic, start).await, "{table}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs TEST_DATABASE_URL and TEST_ANVIL_URL"]
async fn database_follows_the_canonical_chain_through_reorgs() {
    let env = |name| std::env::var(name).unwrap_or_else(|_| panic!("{name} must be set"));
    let (database, rpc_url) = (env("TEST_DATABASE_URL"), env("TEST_ANVIL_URL"));
    let pool = PgPool::connect(&database).await.unwrap();
    let mut chain = Chain::start(&rpc_url).await;
    let chain_id = chain.provider.get_chain_id().await.unwrap();
    let start = chain.provider.get_block_number().await.unwrap() - 15;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();

    let shutdown = CancellationToken::new();
    let mut streams = vec![];
    for (name, verification) in [
        ("none", Verification::None),
        ("bloom", Verification::Bloom),
        ("receipts", Verification::Receipts),
    ] {
        let table = format!("reorg_{name}_{nanos}");
        let event = |table: String, event: &str| EventConfig {
            table,
            contracts: vec![chain.contract],
            event: event.into(),
        };
        let events = EvmEvents::new(&[
            event(
                table.clone(),
                "Transfer(address indexed from, address indexed to, uint256 amount)",
            ),
            event(format!("{table}_ping"), "Ping(uint256 amount)"),
        ])
        .unwrap();
        let source = EvmSource::connect(EvmSourceConfig {
            rpc_urls: vec![rpc_url.clone()],
            chain_id,
            events: events.filters(),
            finality: Finality::Confirmations(0),
            verification,
            max_concurrent_requests: 8,
            max_header_batch: 100,
        })
        .await
        .unwrap();
        let sink = PostgresSink::connect(
            PostgresSinkConfig {
                url: database.clone(),
                stream: table.clone(),
                fingerprint: "test".into(),
            },
            events.tables().to_vec(),
        )
        .await
        .unwrap();
        let config = EngineConfig {
            start_block: start,
            end_block: None,
            batch_size: 5,
            max_batch_size: 50,
            concurrency: 4,
            poll_interval: Duration::from_millis(20),
            max_retries: 8,
            retry_backoff: Duration::from_millis(20),
        };
        let engine = Engine::new(source, events, sink, config).unwrap();
        let shutdown = shutdown.clone();
        streams.push((
            table,
            tokio::spawn(async move { engine.run(&shutdown).await }),
        ));
    }

    let mut orphaned = 0;
    // Everything up to 8 blocks below the head is final on this chain.
    for depth in [1, 3, 7, 2, 5, 1, 6, 4] {
        for _ in 0..3 {
            chain.transfer().await;
        }
        for (table, _) in &streams {
            assert_synced(&pool, &chain, table, start).await;
        }
        let before = chain.logs(transfer_topic(), start).await.len();
        // Replaces the last blocks with empty ones of the same height.
        chain.request("anvil_reorg", json!([depth, []])).await;
        // After several hundred blocks, Anvil 1.5 loses the code of contracts in
        // a deep reorg. Without it, the next transfers would have no logs.
        let code = json!([chain.contract, hex::encode_prefixed(code())]);
        chain.request("anvil_setCode", code).await;
        orphaned += before - chain.logs(transfer_topic(), start).await.len();
        for (table, _) in &streams {
            assert_synced(&pool, &chain, table, start).await;
        }
    }
    assert!(orphaned >= 8, "reorgs removed only {orphaned} transfers");

    shutdown.cancel();
    for (_, stream) in streams {
        assert_eq!(stream.await.unwrap().unwrap(), Outcome::Stopped);
    }
}
