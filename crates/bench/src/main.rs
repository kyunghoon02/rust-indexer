//! Reproducible throughput benchmark: a synthetic node with realistic latency
//! and limits, the real engine, and a real PostgreSQL.

mod node;

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use alloy::primitives::U256;
use anyhow::Result;
use clap::Parser;
use indexer_core::{
    BlockHash, BlockRef, CancellationToken, Commit, Engine, EngineConfig, Processor, Record, Sink,
    Value,
};
use indexer_evm::{EventConfig, EvmEvents, EvmSource, EvmSourceConfig, Finality, Verification};
use indexer_postgres::{PostgresSink, PostgresSinkConfig};
use sqlx::{AssertSqlSafe, PgPool};

use crate::node::{CONTRACT, EVENT, NodeConfig, Server};

#[derive(Parser)]
struct Args {
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    database_url: String,
    /// Runs per scenario; the median is reported.
    #[arg(long, default_value_t = 3)]
    runs: usize,
    /// Response time of the synthetic node.
    #[arg(long, default_value_t = 50)]
    latency_ms: u64,
}

struct Measurement {
    elapsed: Duration,
    requests: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let pool = PgPool::connect(&args.database_url).await?;

    println!("| sink only | rows/commit | rows/s | commits/s |\n|---|---:|---:|---:|");
    for (name, commits, rows) in [("bulk", 20, 10_000), ("small", 300, 100), ("tiny", 300, 1)] {
        let mut runs = vec![];
        for _ in 0..args.runs {
            runs.push(sink(&args, &pool, commits, rows).await?);
        }
        let seconds = median(runs).elapsed.as_secs_f64();
        println!(
            "| {name} | {rows} | {:.0} | {:.0} |",
            (commits * rows) as f64 / seconds,
            commits as f64 / seconds
        );
    }

    println!("\n| end to end | verify | blocks/s | rows/s | requests |\n|---|---|---:|---:|---:|");
    let node = NodeConfig {
        head: 0,
        logs_per_block: 100,
        log_interval: 1,
        latency: Duration::from_millis(args.latency_ms),
        max_range: 10_000,
        max_results: 10_000,
        max_batch: 100,
    };
    let sparse = NodeConfig {
        logs_per_block: 1,
        log_interval: 10,
        ..node
    };
    let strict = NodeConfig {
        max_range: 100,
        max_batch: 3,
        ..sparse
    };
    for (name, verification, blocks, node) in [
        ("dense", Verification::None, 2_000, node),
        ("dense", Verification::Bloom, 2_000, node),
        ("sparse", Verification::None, 20_000, sparse),
        ("sparse", Verification::Bloom, 2_000, sparse),
        ("sparse, strict node", Verification::Bloom, 1_000, strict),
    ] {
        let node = NodeConfig {
            head: blocks - 1,
            ..node
        };
        let mut runs = vec![];
        for _ in 0..args.runs {
            runs.push(end_to_end(&args, &pool, verification, node).await?);
        }
        let result = median(runs);
        let seconds = result.elapsed.as_secs_f64();
        let rows = blocks.div_ceil(node.log_interval) * node.logs_per_block;
        println!(
            "| {name} | {verification:?} | {:.0} | {:.0} | {} |",
            blocks as f64 / seconds,
            rows as f64 / seconds,
            result.requests
        );
    }
    Ok(())
}

fn median(mut runs: Vec<Measurement>) -> Measurement {
    runs.sort_by_key(|run| run.elapsed);
    runs.swap_remove(runs.len() / 2)
}

async fn open(args: &Args) -> Result<(PostgresSink, EvmEvents, String)> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let name = format!("bench_{nanos}");
    let events = EvmEvents::new(&[EventConfig {
        table: name.clone(),
        contracts: vec![CONTRACT],
        event: EVENT.into(),
    }])?;
    let sink = PostgresSink::connect(
        PostgresSinkConfig {
            url: args.database_url.clone(),
            stream: name.clone(),
            fingerprint: "bench".into(),
        },
        events.tables().to_vec(),
    )
    .await?;
    Ok((sink, events, name))
}

/// Checks the row count, so that a fast but wrong run cannot pass, and cleans up.
async fn close(pool: &PgPool, table: &str, expected: u64) -> Result<()> {
    let rows: i64 = sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(pool)
        .await?;
    anyhow::ensure!(
        rows as u64 == expected,
        "expected {expected} rows, got {rows}"
    );
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(pool)
        .await?;
    sqlx::query("DELETE FROM _indexer_streams WHERE stream = $1")
        .bind(table)
        .execute(pool)
        .await?;
    Ok(())
}

async fn sink(args: &Args, pool: &PgPool, commits: u64, rows: u64) -> Result<Measurement> {
    let (sink, _, table) = open(args).await?;
    let block = |number: u64| {
        let mut hash = [7; 32];
        hash[..8].copy_from_slice(&number.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes());
        BlockRef {
            number,
            hash: BlockHash(hash),
        }
    };
    let batches: Vec<_> = (0..commits)
        .map(|number| Commit {
            previous: number.checked_sub(1).map(block),
            cursor: block(number),
            finalized: Some(commits),
            records: (0..rows)
                .map(|log_index| Record {
                    table: 0,
                    block: block(number),
                    tx_hash: block(number << 20 | log_index).hash.0,
                    log_index,
                    values: vec![
                        Value::Bytes(CONTRACT.to_vec()),
                        Value::Bytes(vec![1; 20]),
                        Value::Bytes(vec![2; 20]),
                        Value::Int256(U256::from(number * 1_000_000_007 + log_index).to_string()),
                    ],
                })
                .collect(),
        })
        .collect();

    let started = Instant::now();
    for batch in batches {
        sink.commit(batch).await?;
    }
    let elapsed = started.elapsed();
    close(pool, &table, commits * rows).await?;
    Ok(Measurement {
        elapsed,
        requests: 0,
    })
}

async fn end_to_end(
    args: &Args,
    pool: &PgPool,
    verification: Verification,
    node: NodeConfig,
) -> Result<Measurement> {
    let server = Server::start(node).await?;
    let (sink, events, table) = open(args).await?;
    let source = EvmSource::connect(EvmSourceConfig {
        rpc_url: server.url.clone(),
        chain_id: 1,
        events: events.filters(),
        finality: Finality::Finalized,
        verification,
        max_concurrent_requests: 8,
        max_header_batch: 100,
    })
    .await?;
    let engine = Engine::new(
        source,
        events,
        sink,
        EngineConfig {
            start_block: 0,
            end_block: Some(node.head),
            batch_size: 100,
            max_batch_size: 2_000,
            concurrency: 4,
            poll_interval: Duration::from_secs(1),
            max_retries: 3,
            retry_backoff: Duration::from_millis(100),
        },
    )?;

    server.take_requests();
    let started = Instant::now();
    engine.run(&CancellationToken::new()).await?;
    let elapsed = started.elapsed();
    let rows = (node.head + 1).div_ceil(node.log_interval) * node.logs_per_block;
    close(pool, &table, rows).await?;
    Ok(Measurement {
        elapsed,
        requests: server.take_requests(),
    })
}
