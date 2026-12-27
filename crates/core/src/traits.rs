use std::time::Duration;

use async_trait::async_trait;

use crate::{
    error::{ProcessError, SinkError, SourceError},
    types::{
        Backlog, BlockHash, BlockRange, BlockRef, Chunk, Commit, Heads, Progress, Record, Rollback,
        Table, Task,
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

/// Hands out the work of one stream to several instances.
#[async_trait]
pub trait Coordinator: Send + Sync {
    type Lease: Lease;

    /// Whether another instance follows the chain. There is nothing to acquire
    /// until it stops.
    async fn is_followed(&self) -> Result<bool, SinkError>;

    /// Returns `None` if other instances are busy with all there is to do.
    async fn acquire(&self, backlog: Backlog) -> Result<Option<Self::Lease>, SinkError>;
}

/// The exclusive right to work on one [`Task`], and the sink for it.
///
/// It expires unless it is renewed, so that others can continue the task from
/// its last commit if this instance dies. All writes must fail with
/// [`SinkError::LeaseLost`] once another instance has the task.
#[async_trait]
pub trait Lease: Sink {
    fn task(&self) -> Task;

    /// Time after which the lease expires if it is not renewed.
    fn duration(&self) -> Duration;

    async fn renew(&self) -> Result<(), SinkError>;

    /// Gives the task back early, finished or not.
    async fn release(&self) -> Result<(), SinkError>;
}
