use crate::types::{BlockRange, BlockRef};

#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    /// Worth retrying: timeouts, rate limits, a node that is briefly behind.
    #[error("{0}")]
    Transient(String),
    /// Fewer blocks at once may work. For a single block this is fatal.
    #[error("{0}")]
    RangeTooLarge(String),
    /// Retrying the same request cannot help.
    #[error("{0}")]
    Fatal(String),
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ProcessError(pub String);

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("stored cursor is not {expected:?}; is another process running this stream?")]
    CursorConflict { expected: Option<BlockRef> },
    /// Another instance has taken over, so nothing was written.
    #[error("the lease was lost to another instance")]
    LeaseLost,
    #[error("{0}")]
    Invalid(String),
    #[error("storage error: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("invalid engine config: {0}")]
    Config(&'static str),
    #[error("could not read chain head: {0}")]
    Head(#[source] SourceError),
    #[error("could not fetch blocks {range}: {error}")]
    Fetch {
        range: BlockRange,
        #[source]
        error: SourceError,
    },
    #[error("source returned blocks {got} (last {last:?}) when asked for {want}")]
    WrongRange {
        want: BlockRange,
        got: BlockRange,
        last: BlockRef,
    },
    #[error("could not look up a block to find the common ancestor: {0}")]
    Ancestor(#[source] SourceError),
    /// Rolling back would remove final blocks, so either the node is on the
    /// wrong chain or finality itself failed. Both need a human.
    #[error(
        "the chain changed below finalized block {finalized}: the newest indexed block it \
         still contains is {ancestor:?}; check the RPC node before indexing further"
    )]
    ReorgBelowFinalized {
        finalized: u64,
        ancestor: Option<BlockRef>,
    },
    #[error("could not process blocks {range}: {error}")]
    Process {
        range: BlockRange,
        #[source]
        error: ProcessError,
    },
    #[error(transparent)]
    Sink(#[from] SinkError),
}
