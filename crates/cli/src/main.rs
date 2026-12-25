mod config;

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use indexer_core::{CancellationToken, Engine, Outcome, Processor};
use indexer_evm::{Erc20Transfer, EvmSource, EvmSourceConfig};
use indexer_postgres::{PostgresSink, PostgresSinkConfig};
use tracing::info;
use tracing_subscriber::EnvFilter;

use crate::config::{Config, ProcessorConfig, SinkConfig, SourceConfig};

#[derive(Parser)]
#[command(version, about = "Blockchain indexing engine")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Index from the last committed block onwards
    Run {
        #[arg(short, long, default_value = "indexer.yaml")]
        config: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    match Cli::parse().command {
        Command::Run { config } => run(Config::load(&config)?).await,
    }
}

async fn run(config: Config) -> Result<()> {
    let SourceConfig::Evm {
        rpc_url,
        chain_id,
        start_block,
        end_block,
        finality,
        verify,
        max_concurrent_requests,
        max_header_batch,
    } = config.source;
    let ProcessorConfig::Erc20Transfer { contract } = config.processor;
    let SinkConfig::Postgres { url, table } = config.sink;

    let processor = Erc20Transfer;
    let source = EvmSource::connect(EvmSourceConfig {
        rpc_url,
        chain_id,
        contract,
        topic: Erc20Transfer::TOPIC,
        finality: finality.into(),
        verification: verify.into(),
        max_concurrent_requests,
        max_header_batch,
    })
    .await
    .context("could not connect to the source")?;
    let sink = PostgresSink::connect(
        PostgresSinkConfig {
            url,
            stream: config.name,
            table,
            // Only what decides the stored rows; tuning may change freely.
            fingerprint: format!(
                "evm chain={chain_id} erc20_transfer contract={contract} start={start_block}"
            ),
        },
        Processor::columns(&processor),
    )
    .await
    .context("could not open the sink")?;

    let engine = Engine::new(
        source,
        processor,
        sink,
        config.engine.build(start_block, end_block),
    )?;

    let shutdown = CancellationToken::new();
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                info!("shutting down");
                shutdown.cancel();
            }
        }
    });

    match engine.run(&shutdown).await? {
        Outcome::Completed => info!("reached end_block"),
        Outcome::Stopped => info!("stopped; run again to resume"),
    }
    Ok(())
}
