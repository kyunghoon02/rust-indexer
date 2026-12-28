use std::{
    future::Future,
    time::{Duration, Instant},
};

use futures::{StreamExt, TryStreamExt, stream};
use metrics::{counter, gauge, histogram};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{
    adaptive::AdaptiveSize,
    error::{EngineError, SinkError, SourceError},
    traits::{Coordinator, Lease, Processor, Sink, Source},
    types::{Backlog, BlockRange, BlockRef, Chunk, Commit, Heads, Progress, Rollback, Task},
};

const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Chunks with more items are made smaller, even if the source would allow
/// them. This bounds memory and keeps commits short.
const MAX_ITEMS: usize = 10_000;

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub start_block: u64,
    /// Stop after this block; follow the chain forever if `None`.
    pub end_block: Option<u64>,
    /// Finalized blocks per chunk to start with. The engine then adapts to what
    /// the source accepts. Later blocks are always committed one by one, so
    /// that each can be rolled back on its own.
    pub batch_size: u64,
    /// Upper limit for the adapted size.
    pub max_batch_size: u64,
    /// Chunks fetched at the same time.
    pub concurrency: usize,
    pub poll_interval: Duration,
    /// Attempts in a row after which a failing source is given up on.
    pub max_retries: u32,
    /// Delay before the first retry; doubles on each further one.
    pub retry_backoff: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// `end_block` was reached.
    Completed,
    /// Shutdown was requested.
    Stopped,
}

enum Tip {
    Canonical,
    Replaced,
    Unknown,
}

/// Blocks to index into one sink.
struct Job<'a, K> {
    sink: &'a K,
    start: u64,
    end: Option<u64>,
    /// Whether the sink's cursor is that of the stream, not of a segment.
    is_stream: bool,
}

impl<K> Job<'_, K> {
    fn report(&self, progress: &Progress) {
        if self.is_stream
            && let Some(cursor) = progress.cursor
        {
            gauge!("indexer_committed_block").set(cursor.number as f64);
        }
    }
}

pub struct Engine<S, P, K> {
    source: S,
    processor: P,
    sink: K,
    batch: AdaptiveSize,
    config: EngineConfig,
}

impl<S, P, K> Engine<S, P, K>
where
    S: Source,
    P: Processor<S::Item>,
{
    /// `sink` is a [`Sink`] to use with [`Self::run`], or a [`Coordinator`] to
    /// use with [`Self::run_shared`].
    pub fn new(
        source: S,
        processor: P,
        sink: K,
        config: EngineConfig,
    ) -> Result<Self, EngineError> {
        if config.batch_size == 0 {
            return Err(EngineError::Config("batch_size must be at least 1"));
        }
        if config.max_batch_size < config.batch_size {
            return Err(EngineError::Config("max_batch_size is below batch_size"));
        }
        if config.concurrency == 0 {
            return Err(EngineError::Config("concurrency must be at least 1"));
        }
        if config.end_block.is_some_and(|end| end < config.start_block) {
            return Err(EngineError::Config("end_block is before start_block"));
        }
        Ok(Self {
            source,
            processor,
            sink,
            batch: AdaptiveSize::new(config.batch_size, config.max_batch_size),
            config,
        })
    }

    /// Indexes from the stored cursor until `end_block`, shutdown, or an error.
    /// It is always safe to call again afterwards, in this process or another.
    pub async fn run(&self, shutdown: &CancellationToken) -> Result<Outcome, EngineError>
    where
        K: Sink,
    {
        let job = Job {
            sink: &self.sink,
            start: self.config.start_block,
            end: self.config.end_block,
            is_stream: true,
        };
        self.run_job(&job, shutdown).await
    }

    /// Like [`Self::run`], but shares the work with all other instances that
    /// call this for the same stream, and takes over from those that die.
    pub async fn run_shared(&self, shutdown: &CancellationToken) -> Result<Outcome, EngineError>
    where
        K: Coordinator,
    {
        let EngineConfig {
            start_block,
            end_block,
            ..
        } = self.config;
        loop {
            // Asked first, so that waiting instances send no requests to the
            // source.
            if self.sink.is_followed().await? {
                report_task(None);
                self.pause(shutdown).await;
                if shutdown.is_cancelled() {
                    return Ok(Outcome::Stopped);
                }
                continue;
            }
            let Some(heads) = self.heads(shutdown).await? else {
                return Ok(Outcome::Stopped);
            };
            let backlog = Backlog {
                start_block,
                end_block,
                finalized: heads.finalized.map(|finalized| finalized.min(heads.head)),
            };
            let lease = self.sink.acquire(backlog).await?;
            report_task(lease.as_ref().map(Lease::task));
            let Some(lease) = lease else {
                debug!("other instances are doing all the work, waiting");
                self.pause(shutdown).await;
                continue;
            };

            let task = lease.task();
            match task {
                Task::Backfill(blocks) => info!(%blocks, "working on a segment"),
                Task::Follow { .. } => info!("following the chain"),
            }
            let (start, end) = match task {
                Task::Backfill(range) => (range.from, Some(range.to)),
                Task::Follow { until } => (start_block, until),
            };
            let job = Job {
                sink: &lease,
                start,
                end,
                is_stream: matches!(task, Task::Follow { .. }),
            };
            // If the lease is lost, this may interrupt a commit. That is safe,
            // since the commit cannot succeed any more.
            let result = tokio::select! {
                result = self.run_job(&job, shutdown) => result,
                lost = keep_alive(&lease) => Err(lost.into()),
            };
            if matches!(result, Err(EngineError::Sink(SinkError::LeaseLost))) {
                warn!("another instance has taken over this task");
                counter!("indexer_leases_lost_total").increment(1);
                continue;
            }
            // Otherwise others only have to wait until it expires.
            if let Err(error) = lease.release().await {
                warn!(%error, "could not release the lease");
            }
            match (result?, task) {
                (Outcome::Stopped, _) => return Ok(Outcome::Stopped),
                (Outcome::Completed, Task::Follow { until }) if until == end_block => {
                    return Ok(Outcome::Completed);
                }
                (Outcome::Completed, _) => {}
            }
        }
    }

    /// Returns `None` on shutdown.
    async fn heads(&self, shutdown: &CancellationToken) -> Result<Option<Heads>, EngineError> {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Ok(None),
            heads = self.retry(|| self.source.heads()) => {
                let heads = heads.map_err(EngineError::Head)?;
                gauge!("indexer_head_block").set(heads.head as f64);
                Ok(Some(heads))
            }
        }
    }

    async fn run_job(
        &self,
        job: &Job<'_, impl Sink>,
        shutdown: &CancellationToken,
    ) -> Result<Outcome, EngineError> {
        let mut progress = job.sink.load().await?;
        match progress.cursor {
            Some(block) => info!(block = block.number, "resuming after committed block"),
            None => info!(block = job.start, "nothing committed yet"),
        }
        job.report(&progress);

        loop {
            let Some(heads) = self.heads(shutdown).await? else {
                return Ok(Outcome::Stopped);
            };
            let next = progress.cursor.map_or(job.start, |block| block.number + 1);
            let end = job.end;
            let to = end.map_or(heads.head, |end| end.min(heads.head));

            let intact = if next <= to {
                let range = BlockRange { from: next, to };
                self.index(job, range, heads.finalized, &mut progress, shutdown)
                    .await?
            } else {
                // Nothing new. The committed tip may still have been replaced
                // by a block of the same height, which no child reveals yet.
                match self.check_tip(heads, progress, shutdown).await? {
                    Tip::Canonical if end.is_some_and(|end| next > end) => {
                        return Ok(Outcome::Completed);
                    }
                    Tip::Canonical | Tip::Unknown => {
                        debug!(next, head = heads.head, "waiting for new blocks");
                        self.pause(shutdown).await;
                        true
                    }
                    Tip::Replaced => false,
                }
            };

            if !intact {
                self.recover(job, &mut progress, shutdown).await?;
            }
            if shutdown.is_cancelled() {
                return Ok(Outcome::Stopped);
            }
        }
    }

    /// Indexes `range`, or less on shutdown. Returns `false` if the chain no
    /// longer links to the committed block.
    async fn index(
        &self,
        job: &Job<'_, impl Sink>,
        range: BlockRange,
        finalized: Option<u64>,
        progress: &mut Progress,
        shutdown: &CancellationToken,
    ) -> Result<bool, EngineError> {
        // `buffered` fetches concurrently but yields in order, which is what
        // lets the loop below commit block by block. It also bounds memory to
        // `concurrency` chunks when the sink is slower than the source.
        let mut chunks = stream::iter(plan(range, finalized, &self.batch))
            .map(|range| self.fetch(range))
            .buffered(self.config.concurrency)
            .map_ok(|chunks| stream::iter(chunks.into_iter().map(Ok::<_, EngineError>)))
            .try_flatten();

        loop {
            // Shutdown only interrupts fetching, never a commit in progress.
            let chunk = tokio::select! {
                biased;
                () = shutdown.cancelled() => return Ok(true),
                chunk = chunks.next() => match chunk {
                    Some(chunk) => chunk?,
                    None => return Ok(true),
                },
            };

            if let Some(committed) = progress.cursor
                && committed.hash != chunk.parent_hash
            {
                return Ok(false);
            }

            let records = chunk
                .items
                .iter()
                .filter_map(|item| self.processor.process(item).transpose())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| EngineError::Process {
                    range: chunk.range,
                    error,
                })?;

            // `finalized` was read before this chunk was fetched, so the chunk
            // descends from that block, and so do our blocks below it because
            // they link to this chunk. Raising the mark without such a link
            // would freeze blocks that were orphaned while we were offline.
            let next = Progress {
                cursor: Some(chunk.last),
                finalized: finalized.max(progress.finalized),
            };
            let count = records.len();
            let started = Instant::now();
            job.sink
                .commit(Commit {
                    previous: progress.cursor,
                    parent_hash: chunk.parent_hash,
                    cursor: chunk.last,
                    finalized: next.finalized,
                    records,
                })
                .await?;
            *progress = next;
            histogram!("indexer_commit_seconds").record(started.elapsed());
            counter!("indexer_blocks_total").increment(chunk.range.to - chunk.range.from + 1);
            counter!("indexer_records_total").increment(count as u64);
            job.report(progress);
            info!(blocks = %chunk.range, records = count, "committed");
        }
    }

    async fn check_tip(
        &self,
        heads: Heads,
        progress: Progress,
        shutdown: &CancellationToken,
    ) -> Result<Tip, EngineError> {
        let Some(cursor) = progress.cursor else {
            return Ok(Tip::Unknown);
        };
        if progress.finalized >= Some(cursor.number) {
            return Ok(Tip::Canonical);
        }
        // A lagging node, or a reorg to a shorter chain that is still growing.
        if heads.head < cursor.number {
            return Ok(Tip::Unknown);
        }
        if heads.head == cursor.number
            && let Some(hash) = heads.hash
        {
            return Ok(if hash == cursor.hash {
                Tip::Canonical
            } else {
                Tip::Replaced
            });
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Ok(Tip::Unknown),
            canonical = self.is_canonical(cursor) => Ok(if canonical? {
                Tip::Canonical
            } else {
                Tip::Replaced
            }),
        }
    }

    /// Rolls back to the newest checkpoint that is still canonical.
    async fn recover(
        &self,
        job: &Job<'_, impl Sink>,
        progress: &mut Progress,
        shutdown: &CancellationToken,
    ) -> Result<(), EngineError> {
        let Some(cursor) = progress.cursor else {
            return Ok(());
        };
        let checkpoints = job.sink.checkpoints().await?;
        if checkpoints.first() != Some(&cursor) {
            return Err(
                SinkError::Invalid("stored checkpoints do not match the cursor".into()).into(),
            );
        }
        let ancestor = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(()),
            ancestor = self.find_ancestor(&checkpoints) => ancestor?,
        };

        if ancestor == Some(cursor) {
            // Nodes behind a load balancer can briefly disagree.
            warn!(
                block = cursor.number,
                "next block did not link, but nothing was reorganized"
            );
            self.pause(shutdown).await;
            return Ok(());
        }
        let first_removed = ancestor.map_or(job.start, |block| block.number + 1);
        if let Some(finalized) = progress.finalized
            && first_removed <= finalized
        {
            return Err(EngineError::ReorgBelowFinalized {
                finalized,
                ancestor,
            });
        }

        job.sink
            .rollback(Rollback {
                previous: cursor,
                to: ancestor,
            })
            .await?;
        progress.cursor = ancestor;
        counter!("indexer_reorgs_total").increment(1);
        job.report(progress);
        warn!(
            blocks = %BlockRange { from: first_removed, to: cursor.number },
            "chain reorganized, rolled back"
        );
        Ok(())
    }

    async fn find_ancestor(
        &self,
        checkpoints: &[BlockRef],
    ) -> Result<Option<BlockRef>, EngineError> {
        for &checkpoint in checkpoints {
            if self.is_canonical(checkpoint).await? {
                return Ok(Some(checkpoint));
            }
        }
        Ok(None)
    }

    async fn is_canonical(&self, block: BlockRef) -> Result<bool, EngineError> {
        let hash = self
            .retry(|| self.source.block_hash(block.number))
            .await
            .map_err(EngineError::Ancestor)?;
        Ok(hash == block.hash)
    }

    async fn pause(&self, shutdown: &CancellationToken) {
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = tokio::time::sleep(self.config.poll_interval) => {}
        }
    }

    /// Fetches `range` as one chunk, or as several if the source refuses it.
    async fn fetch(&self, range: BlockRange) -> Result<Vec<Chunk<S::Item>>, EngineError> {
        let mut chunks = vec![];
        let mut from = range.from;
        let mut size = range.to - range.from + 1;
        loop {
            let want = BlockRange {
                from,
                to: range.to.min(from.saturating_add(size - 1)),
            };
            let blocks = want.to - want.from + 1;
            match self.retry(|| self.source.fetch(want)).await {
                Ok(chunk) if chunk.range != want || chunk.last.number != want.to => {
                    return Err(EngineError::WrongRange {
                        want,
                        got: chunk.range,
                        last: chunk.last,
                    });
                }
                Ok(chunk) => {
                    if chunk.items.len() <= MAX_ITEMS {
                        self.batch.succeeded(blocks);
                    } else if blocks > 1 {
                        self.batch.failed(blocks);
                    }
                    gauge!("indexer_batch_blocks").set(self.batch.get() as f64);
                    chunks.push(chunk);
                    if want.to == range.to {
                        return Ok(chunks);
                    }
                    from = want.to + 1;
                }
                Err(SourceError::RangeTooLarge(reason)) if blocks > 1 => {
                    self.batch.failed(blocks);
                    debug!(blocks = %want, %reason, "range is too large, splitting it");
                }
                Err(error) => return Err(EngineError::Fetch { range: want, error }),
            }
            size = self.batch.get();
        }
    }

    async fn retry<T, F, Fut>(&self, mut operation: F) -> Result<T, SourceError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, SourceError>>,
    {
        let mut delay = self.config.retry_backoff;
        let mut attempt = 0;
        loop {
            match operation().await {
                Err(SourceError::Transient(error)) if attempt < self.config.max_retries => {
                    attempt += 1;
                    counter!("indexer_source_retries_total").increment(1);
                    warn!(attempt, ?delay, %error, "source request failed, retrying");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(MAX_BACKOFF);
                }
                result => return result,
            }
        }
    }
}

/// Sets the gauge of the current task to 1 and the others to 0.
fn report_task(task: Option<Task>) {
    let current = match task {
        Some(Task::Backfill(_)) => "backfill",
        Some(Task::Follow { .. }) => "follow",
        None => "idle",
    };
    for name in ["backfill", "follow", "idle"] {
        let value = if name == current { 1.0 } else { 0.0 };
        gauge!("indexer_task", "task" => name).set(value);
    }
}

/// Renews the lease until it is lost.
async fn keep_alive(lease: &impl Lease) -> SinkError {
    loop {
        tokio::time::sleep(lease.duration() / 3).await;
        match lease.renew().await {
            Ok(()) => {}
            Err(SinkError::LeaseLost) => return SinkError::LeaseLost,
            // The storage checks the lease on every write, so continuing is safe.
            Err(error) => warn!(%error, "could not renew the lease"),
        }
    }
}

/// Splits `range` into batches up to the finalized block and single blocks
/// after. It reads the batch size anew for each piece.
fn plan(
    range: BlockRange,
    finalized: Option<u64>,
    batch: &AdaptiveSize,
) -> impl Iterator<Item = BlockRange> {
    let mut next = (range.from <= range.to).then_some(range.from);
    std::iter::from_fn(move || {
        let from = next?;
        let to = match finalized {
            Some(finalized) if finalized >= from => from
                .saturating_add(batch.get() - 1)
                .min(finalized)
                .min(range.to),
            _ => from,
        };
        next = (to < range.to).then(|| to + 1);
        Some(BlockRange { from, to })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_batches_only_finalized_blocks() {
        let plan = |from, to, finalized| -> Vec<_> {
            plan(BlockRange { from, to }, finalized, &AdaptiveSize::new(5, 5))
                .map(|range| (range.from, range.to))
                .collect()
        };
        assert_eq!(plan(0, 8, Some(6)), [(0, 4), (5, 6), (7, 7), (8, 8)]);
        assert_eq!(plan(0, 6, Some(6)), [(0, 4), (5, 6)]);
        assert_eq!(plan(0, 6, Some(90)), [(0, 4), (5, 6)]);
        assert_eq!(plan(7, 8, Some(6)), [(7, 7), (8, 8)]);
        assert_eq!(plan(0, 1, None), [(0, 0), (1, 1)]);
        assert_eq!(plan(0, 1, Some(0)), [(0, 0), (1, 1)]);
        assert_eq!(plan(8, 7, Some(9)), []);
        let max = u64::MAX;
        assert_eq!(plan(max - 1, max, Some(max)), [(max - 1, max)]);
    }

    #[test]
    fn plan_follows_the_batch_size_while_it_changes() {
        let batch = AdaptiveSize::new(4, 100);
        let range = BlockRange { from: 0, to: 99 };
        let mut plan = plan(range, Some(99), &batch).map(|range| (range.from, range.to));
        assert_eq!(plan.next(), Some((0, 3)));
        batch.succeeded(4);
        assert_eq!(plan.next(), Some((4, 11)));
        batch.failed(8);
        assert_eq!(plan.next(), Some((12, 15)));
    }
}
