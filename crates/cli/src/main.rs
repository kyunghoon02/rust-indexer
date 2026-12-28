mod config;
mod metrics;

use std::{io::IsTerminal, path::PathBuf, time::Duration};

use alloy::primitives::Address;
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use futures::future::try_join_all;
use indexer_clickhouse::{ClickhouseSink, ClickhouseSinkConfig};
use indexer_core::{CancellationToken, Contract, Engine, Outcome, Processor, SinkError};
use indexer_evm::{EventConfig, EvmEvents, EvmSource, EvmSourceConfig};
use indexer_postgres::{PostgresSink, PostgresSinkConfig, SharedPostgres};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::config::{Config, ProcessorConfig, SinkConfig, SourceConfig};

/// Limits how long the names of the contracts can delay the start.
const DESCRIBE_TIMEOUT: Duration = Duration::from_secs(15);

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
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();

    match Cli::parse().command {
        Command::Run { config } => run(Config::load(&config)?).await,
    }
}

async fn run(config: Config) -> Result<()> {
    let shutdown = shutdown_on_signal()?;
    if let Some(section) = &config.metrics {
        metrics::serve(section.listen).context("could not serve metrics")?;
        info!(address = %section.listen, "serving metrics");
    }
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
    let ProcessorConfig::EvmEvents { events } = config.processor;

    let events: Vec<EventConfig> = events.into_iter().map(Into::into).collect();
    let processor = EvmEvents::new(&events).context("invalid processor config")?;
    let source = EvmSource::connect(EvmSourceConfig {
        rpc_urls: rpc_url.split(',').map(|url| url.trim().into()).collect(),
        chain_id,
        events: processor.filters(),
        finality: finality.into(),
        verification: verify.into(),
        max_concurrent_requests,
        max_header_batch,
    })
    .await
    .context("could not connect to the source")?;
    // Only what decides the stored rows; tuning may change freely.
    // The dashboard reads the chain and the start from it.
    let fingerprint = format!(
        "evm chain={chain_id} start={start_block} {}",
        processor.fingerprint()
    );
    let tables = processor.tables().to_vec();

    let engine = config.engine.build(start_block, end_block);

    let outcome = match config.sink {
        SinkConfig::Postgres { url } => {
            let sink_config = PostgresSinkConfig {
                url,
                stream: config.name,
                fingerprint,
            };
            let sink = PostgresSink::connect(sink_config, tables)
                .await
                .context("could not open the sink")?;
            let contracts = processor.contracts();
            tokio::select! {
                () = shutdown.cancelled() => return Ok(()),
                () = tokio::time::sleep(DESCRIBE_TIMEOUT) => warn!("describing the contracts took too long"),
                result = describe_contracts(&source, &sink, &contracts) => {
                    result.context("could not store the contracts")?;
                }
            }
            match config.cluster {
                Some(cluster) => {
                    let sink = SharedPostgres::new(sink, cluster.into())
                        .context("invalid cluster config")?;
                    let engine = Engine::new(source, processor, sink, engine)?;
                    engine.run_shared(&shutdown).await?
                }
                None => {
                    let engine = Engine::new(source, processor, sink, engine)?;
                    engine.run(&shutdown).await?
                }
            }
        }
        SinkConfig::Clickhouse { url } => {
            let sink_config = ClickhouseSinkConfig {
                url,
                stream: config.name,
                fingerprint,
            };
            let sink = ClickhouseSink::connect(sink_config, tables)
                .await
                .context("could not open the sink")?;
            let engine = Engine::new(source, processor, sink, engine)?;
            engine.run(&shutdown).await?
        }
    };
    match outcome {
        Outcome::Completed => info!("reached end_block"),
        Outcome::Stopped => info!("stopped; run again to resume"),
    }
    Ok(())
}

/// Stores what the contracts say about themselves, such as the decimals of a
/// token. The events do not depend on it: what is missing now is asked for again
/// at the next start.
async fn describe_contracts(
    source: &EvmSource,
    sink: &PostgresSink,
    contracts: &[Contract],
) -> Result<(), SinkError> {
    let unknown = sink.register_contracts(contracts).await?;
    let describe = unknown.iter().map(|address| async {
        let description = source.describe(Address::from_slice(address)).await;
        sink.describe_contract(address, &description).await
    });
    try_join_all(describe).await?;
    Ok(())
}

/// Cancelled on Ctrl+C, and on the SIGTERM that Docker and Kubernetes send.
fn shutdown_on_signal() -> Result<CancellationToken> {
    // As the first process of a container, the indexer would otherwise ignore
    // the signal until it is killed.
    #[cfg(unix)]
    let mut sigterm = {
        use tokio::signal::unix::{SignalKind, signal};
        signal(SignalKind::terminate()).context("could not listen for SIGTERM")?
    };
    let terminated = async move {
        #[cfg(unix)]
        sigterm.recv().await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    };
    let shutdown = CancellationToken::new();
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            tokio::select! {
                Ok(()) = tokio::signal::ctrl_c() => {}
                () = terminated => {}
            }
            info!("shutting down");
            shutdown.cancel();
        }
    });
    Ok(shutdown)
}
