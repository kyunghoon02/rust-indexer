//! Chain- and storage-agnostic indexing engine.
//!
//! Chunks are fetched concurrently but committed strictly in block order by a
//! single committer. The sink stores records and the cursor atomically, so a
//! crash at any point resumes without duplicates or gaps.
//!
//! Every chunk must link to the committed block by parent hash. If it does not,
//! the chain was reorganized: the engine rolls the sink back to the newest
//! checkpoint that is still canonical and indexes again from there.
//!
//! Several instances can share a stream through a [`Coordinator`]. It cuts the
//! final blocks into segments, each of which is indexed as described above, and
//! lets a single instance follow the chain after them.

mod adaptive;
mod engine;
mod error;
mod tables;
mod traits;
mod types;

pub use adaptive::AdaptiveSize;
pub use engine::{Engine, EngineConfig, Outcome};
pub use error::{EngineError, ProcessError, SinkError, SourceError};
pub use tables::{POSITION, check_tables, group_by_table};
pub use tokio_util::sync::CancellationToken;
pub use traits::{Coordinator, Lease, Processor, Sink, Source};
pub use types::{
    Backlog, BlockHash, BlockRange, BlockRef, Chunk, Column, ColumnType, Commit, Contract,
    Description, Heads, Progress, Record, Rollback, Table, Task, Value,
};
