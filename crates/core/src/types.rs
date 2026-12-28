use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockHash(pub [u8; 32]);

impl fmt::Display for BlockHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("0x")?;
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for BlockHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Identifies one block on one fork. A number alone is ambiguous across reorgs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRef {
    pub number: u64,
    pub hash: BlockHash,
}

/// Inclusive range of block numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockRange {
    pub from: u64,
    pub to: u64,
}

impl fmt::Display for BlockRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..={}", self.from, self.to)
    }
}

/// How far a source can be read right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heads {
    /// Highest block to index.
    pub head: u64,
    /// Hash of `head`, if the source learned it on the way. This saves asking
    /// for it again to notice that the block was replaced.
    pub hash: Option<BlockHash>,
    /// Highest block that can no longer be reorganized, if the chain has one.
    pub finalized: Option<u64>,
}

/// Everything a source found in `range`, plus the hashes needed to prove that
/// it connects to the previous chunk.
#[derive(Debug, Clone)]
pub struct Chunk<T> {
    pub range: BlockRange,
    /// Parent hash of block `range.from`.
    pub parent_hash: BlockHash,
    /// Block `range.to`.
    pub last: BlockRef,
    /// Items in chain order.
    pub items: Vec<T>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Bool,
    Int64,
    /// Signed integer of up to 256 bits.
    Int256,
    Uint256,
    Bytes,
    Text,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
}

/// Where a processor wants its records stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub name: String,
    /// In addition to the position on the chain, which every table has.
    pub columns: Vec<Column>,
}

/// A contract whose events a table holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contract {
    pub table: String,
    pub address: Vec<u8>,
    /// Whether the events are transfers of an ERC-20 token.
    pub is_token_transfer: bool,
}

/// What a contract says about itself, as far as that is known.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Description {
    pub name: Option<String>,
    pub symbol: Option<String>,
    pub decimals: Option<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Bool(bool),
    Int64(i64),
    /// For both 256-bit types. Base-10 digits, so that sinks do not need a 256-bit integer type.
    Int256(String),
    Bytes(Vec<u8>),
    Text(String),
    /// A serialized JSON document.
    Json(String),
}

/// One output row. `(block.hash, log_index)` identifies it uniquely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Index into [`crate::Processor::tables`].
    pub table: usize,
    pub block: BlockRef,
    pub tx_hash: [u8; 32],
    pub log_index: u64,
    /// Matches the columns of the table in length and order.
    pub values: Vec<Value>,
}

/// Where a stream stands.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Progress {
    /// Last committed block, or `None` if nothing is committed.
    pub cursor: Option<BlockRef>,
    /// Committed blocks up to here are known to be final and on our chain, so
    /// they are never rolled back. May lie beyond the cursor.
    pub finalized: Option<u64>,
}

/// New rows and the cursor that covers them. A sink applies all of it or
/// nothing.
#[derive(Debug, Clone)]
pub struct Commit {
    /// The cursor this commit builds on. A sink must reject the commit if its
    /// stored cursor differs, which stops two processes sharing one stream.
    pub previous: Option<BlockRef>,
    /// Parent hash of the first block. Equals the hash of `previous`, if any.
    pub parent_hash: BlockHash,
    pub cursor: BlockRef,
    /// New value of [`Progress::finalized`].
    pub finalized: Option<u64>,
    pub records: Vec<Record>,
}

/// Removes every block after `to`. A sink applies all of it or nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rollback {
    /// The cursor being rolled back, checked like [`Commit::previous`].
    pub previous: BlockRef,
    /// The checkpoint to return to, or `None` to empty the stream.
    pub to: Option<BlockRef>,
}

/// What an instance needs to know to pick its next [`Task`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backlog {
    pub start_block: u64,
    pub end_block: Option<u64>,
    /// Blocks up to here are final and can be fetched.
    pub finalized: Option<u64>,
}

impl Backlog {
    /// Last block that is both final and wanted.
    pub fn limit(&self) -> Option<u64> {
        let end = self.end_block.unwrap_or(u64::MAX);
        self.finalized.map(|finalized| finalized.min(end))
    }
}

/// A part of a stream that one instance works on at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Task {
    /// A segment of final blocks, independent of all others.
    Backfill(BlockRange),
    /// Everything after the committed blocks, up to a block or forever.
    Follow { until: Option<u64> },
}
