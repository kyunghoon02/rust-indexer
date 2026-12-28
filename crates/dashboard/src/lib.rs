//! Web page that shows the events stored by the indexer.

mod events;

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{StatusCode, header::CONTENT_TYPE},
    response::Html,
    routing::get,
};
use serde::Deserialize;
use tracing::error;

pub use events::{
    Address, Blocks, Bucket, Column, Database, Event, Events, StoredTable, Token, TokenName,
};

/// Numbers of blocks to choose from. On Ethereum, they take about 6 hours, a
/// day and a week.
const RANGES: [i64; 3] = [1_800, 7_200, 50_400];

type Failure = (StatusCode, String);

pub fn router(database: Database) -> Router {
    let script = [(CONTENT_TYPE, "text/javascript; charset=utf-8")];
    let style = [(CONTENT_TYPE, "text/css; charset=utf-8")];
    Router::new()
        .route("/", get(Html(include_str!("../web/index.html"))))
        .route("/app.js", get((script, include_str!("../web/app.js"))))
        .route("/style.css", get((style, include_str!("../web/style.css"))))
        .route("/api/tables", get(tables))
        .route("/api/events", get(events))
        // Does not check the database, since a restart would not fix that.
        .route("/health", get("ok"))
        .with_state(Arc::new(database))
}

async fn tables(State(database): State<Arc<Database>>) -> Result<Json<Vec<StoredTable>>, Failure> {
    let tables = database.tables().await;
    tables.map(Json).map_err(|error| unavailable(&error))
}

#[derive(Deserialize)]
struct Params {
    table: String,
    blocks: i64,
}

async fn events(
    State(database): State<Arc<Database>>,
    Query(params): Query<Params>,
) -> Result<Json<Arc<Events>>, Failure> {
    if !RANGES.contains(&params.blocks) {
        let message = format!("blocks must be one of {RANGES:?}");
        return Err((StatusCode::BAD_REQUEST, message));
    }
    let events = database.events(&params.table, params.blocks).await;
    match events.map_err(|error| unavailable(&error))? {
        Some(events) => Ok(Json(events)),
        None => Err((StatusCode::NOT_FOUND, "no such table".into())),
    }
}

fn unavailable(error: &sqlx::Error) -> Failure {
    error!(%error, "could not read the database");
    let message = "the database is not available".into();
    (StatusCode::SERVICE_UNAVAILABLE, message)
}
