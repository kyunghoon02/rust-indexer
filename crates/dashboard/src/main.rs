use std::{io::IsTerminal, net::SocketAddr};

use anyhow::{Context, Result};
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
    let database = Database::new(cli.database_url);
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
