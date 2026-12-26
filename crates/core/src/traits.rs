use async_trait::async_trait;

use crate::{
    error::{ProcessError, SinkError, SourceError},
    types::{
        BlockHash, BlockRange, BlockRef, Chunk, Commit, Heads, Progress, Record, Rollback, Table,
    },
};

/// Reads one kind of data from one chain.
#[async_trait]
pub trait Source: Send + Sync {
    type Item: Send;

    async fn heads(&self) -> Result<Heads, SourceError>;

    /// Hash of the canonical block with this number.
    async fn block_hash(&self, number: u64) -> Result<BlockHash, SourceError>;

    /// Fetches a whole range. Must fail rather than return partial data.
    ///
    /// The engine asks for blocks that are not final one at a time. For those,
    /// the items must belong to exactly the block named in [`Chunk::last`].
    async fn fetch(&self, range: BlockRange) -> Result<Chunk<Self::Item>, SourceError>;
}

/// Turns source items into rows. It must be pure: the engine may process the
/// same item again after a crash and relies on getting the same rows.
pub trait Processor<I>: Send + Sync {
    /// The tables that records go into.
    fn tables(&self) -> &[Table];

    /// Returns `None` to skip the item.
    fn process(&self, item: &I) -> Result<Option<Record>, ProcessError>;
}

#[async_trait]
pub trait Sink: Send + Sync {
    async fn load(&self) -> Result<Progress, SinkError>;

    /// Cursors of past commits that a rollback can return to, newest first and
    /// starting with the current one. Everything older than the newest one that
    /// is at or below [`Progress::finalized`] may be dropped.
    async fn checkpoints(&self) -> Result<Vec<BlockRef>, SinkError>;

    /// Stores records and advances the cursor atomically. Must return
    /// [`SinkError::CursorConflict`] if the stored cursor is not
    /// `commit.previous`.
    async fn commit(&self, commit: Commit) -> Result<(), SinkError>;

    /// Deletes records and checkpoints after `rollback.to` and moves the cursor
    /// there atomically, with the same conflict check as [`Sink::commit`].
    async fn rollback(&self, rollback: Rollback) -> Result<(), SinkError>;
}
