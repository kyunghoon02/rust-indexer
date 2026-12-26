//! Serves metrics for Prometheus at `/metrics`.

use std::net::SocketAddr;

use anyhow::Result;
use metrics::{Unit, counter, describe_counter, describe_gauge, describe_histogram};
use metrics_exporter_prometheus::PrometheusBuilder;

/// Without fixed buckets the exporter would send quantiles, which cannot be
/// combined across instances.
const BUCKETS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Must run before the first metric is recorded, or that one is lost.
pub fn serve(address: SocketAddr) -> Result<()> {
    PrometheusBuilder::new()
        .set_buckets(&BUCKETS)?
        .with_http_listener(address)
        .install()?;
    describe();
    Ok(())
}

fn describe() {
    describe_gauge!("indexer_head_block", "Highest block that can be indexed");
    describe_gauge!(
        "indexer_committed_block",
        "Last block of the stream committed by this instance"
    );
    describe_gauge!("indexer_batch_blocks", "Blocks per log request");
    describe_gauge!("indexer_task", "1 for the task that a shared instance has");
    describe_histogram!("indexer_commit_seconds", Unit::Seconds, "Time per commit");
    describe_histogram!(
        "indexer_rpc_seconds",
        Unit::Seconds,
        "Time per request to the node"
    );
    describe_counter!(
        "indexer_rpc_requests_total",
        "Requests to the node by result"
    );
    for result in ["ok", "rate_limited", "outage", "refused"] {
        counter!("indexer_rpc_requests_total", "result" => result).absolute(0);
    }
    for (name, description) in [
        ("indexer_blocks_total", "Blocks committed"),
        ("indexer_records_total", "Rows committed"),
        ("indexer_reorgs_total", "Reorgs that were rolled back"),
        (
            "indexer_source_retries_total",
            "Operations repeated after the node failed",
        ),
        (
            "indexer_recovered_logs_total",
            "Logs that the node left out and that receipts brought back",
        ),
        (
            "indexer_leases_lost_total",
            "Tasks that another instance took over",
        ),
    ] {
        describe_counter!(name, description);
        // Otherwise the first event would create the counter at 1, and a rate
        // would miss it.
        counter!(name).absolute(0);
    }
}
