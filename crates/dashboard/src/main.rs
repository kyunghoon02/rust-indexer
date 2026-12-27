use std::{io::IsTerminal, net::SocketAddr};

use anyhow::{Context, Result, ensure};
use clap::Parser;
use indexer_dashboard::{Database, router};
use sqlx::postgres::PgConnectOptions;
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

/// Web page that shows the events stored by the indexer
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// Only needs to be able to read
    #[arg(long, env, hide_env_values = true)]
    database_url: PgConnectOptions,
    #[arg(long, env, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    /// Tables with ERC-20 transfers and the decimals of the token, such as
    /// usdc_transfers=6,dai_transfers=18. The page also shows their amounts
    #[arg(long, env, value_delimiter = ',', value_parser = token)]
    tokens: Vec<(String, u32)>,
}

fn token(value: &str) -> Result<(String, u32)> {
    let (table, decimals) = value.split_once('=').context("expected table=decimals")?;
    let decimals = decimals.parse()?;
    // Browsers cannot format more.
    ensure!(decimals <= 100, "at most 100 decimals are supported");
    Ok((table.into(), decimals))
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

    let cli = Cli::parse();
    let database = Database::new(cli.database_url, cli.tokens.into_iter().collect());
    let listener = TcpListener::bind(cli.listen)
        .await
        .with_context(|| format!("could not listen on {}", cli.listen))?;
    info!(address = %cli.listen, "serving the dashboard");
    axum::serve(listener, router(database))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

/// Ctrl+C, or the SIGTERM that Docker and Kubernetes send.
async fn shutdown_signal() {
    let interrupted = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminated) = signal(SignalKind::terminate()) {
            tokio::select! {
                () = interrupted => {}
                _ = terminated.recv() => {}
            }
            return;
        }
    }
    interrupted.await;
}
