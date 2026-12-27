//! Engine behaviour against an in-memory chain with injected failures.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use indexer_core::*;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

/// SplitMix64, so that a failing seed can be replayed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

/// The canonical chain. Block `n` is `blocks[n]`, the id of the fork that
/// produced it, which decides both its hash and its items.
struct Chain {
    blocks: Vec<u64>,
    finalized: u64,
    fork: u64,
}

impl Chain {
    fn head(&self) -> u64 {
        self.blocks.len() as u64 - 1
    }

    fn extend(&mut self, count: u64) {
        self.blocks
            .resize(self.blocks.len() + count as usize, self.fork);
    }

    /// Replaces the last `depth` blocks with `count` different ones.
    fn reorg(&mut self, depth: u64, count: u64) {
        self.blocks.truncate(self.blocks.len() - depth as usize);
        self.fork += 1;
        self.extend(count);
    }

    fn block(&self, number: u64) -> BlockRef {
        let mut hash = [0; 32];
        hash[..8].copy_from_slice(&number.to_be_bytes());
        hash[24..].copy_from_slice(&self.blocks[number as usize].to_be_bytes());
        BlockRef {
            number,
            hash: BlockHash(hash),
        }
    }

    fn items(&self, from: u64, to: u64) -> Vec<(BlockRef, u64)> {
        (from..=to)
            .flat_map(|n| {
                let count = (n + self.blocks[n as usize]) % 3;
                (0..count).map(move |index| (self.block(n), index))
            })
            .collect()
    }
}

#[derive(Clone)]
struct FakeSource {
    chain: Arc<Mutex<Chain>>,
    /// Remaining failures for the chunk starting at each block.
    failures: Arc<Mutex<HashMap<u64, u32>>>,
    /// Makes one in ten requests fail.
    flaky: Option<Arc<Mutex<Rng>>>,
    fatal: bool,
    /// Largest range and number of items that one request may cover.
    limits: Arc<Mutex<(u64, usize)>>,
    /// Requests refused because of `limits`.
    refused: Arc<Mutex<u32>>,
}

impl FakeSource {
    /// A chain in which every block is final.
    fn new(head: u64) -> Self {
        Self::with_finalized(head, head)
    }

    fn with_finalized(head: u64, finalized: u64) -> Self {
        Self {
            chain: Arc::new(Mutex::new(Chain {
                blocks: vec![0; head as usize + 1],
                finalized,
                fork: 0,
            })),
            failures: Arc::default(),
            flaky: None,
            fatal: false,
            limits: Arc::new(Mutex::new((u64::MAX, usize::MAX))),
            refused: Arc::default(),
        }
    }

    fn edit(&self, edit: impl FnOnce(&mut Chain)) {
        edit(&mut self.chain.lock().unwrap());
    }

    fn items(&self, from: u64, to: u64) -> Vec<(BlockRef, u64)> {
        self.chain.lock().unwrap().items(from, to)
    }

    fn block(&self, number: u64) -> BlockRef {
        self.chain.lock().unwrap().block(number)
    }

    fn head(&self) -> u64 {
        self.chain.lock().unwrap().head()
    }

    fn fail_sometimes(&self) -> Result<(), SourceError> {
        match &self.flaky {
            Some(rng) if rng.lock().unwrap().below(10) == 0 => {
                Err(SourceError::Transient("flaky".into()))
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl Source for FakeSource {
    type Item = (BlockRef, u64);

    async fn heads(&self) -> Result<Heads, SourceError> {
        self.fail_sometimes()?;
        let chain = self.chain.lock().unwrap();
        Ok(Heads {
            head: chain.head(),
            // Not every source knows it.
            hash: chain
                .head()
                .is_multiple_of(2)
                .then(|| chain.block(chain.head()).hash),
            finalized: Some(chain.finalized),
        })
    }

    async fn block_hash(&self, number: u64) -> Result<BlockHash, SourceError> {
        self.fail_sometimes()?;
        let chain = self.chain.lock().unwrap();
        if number > chain.head() {
            return Err(SourceError::Transient("no such block".into()));
        }
        Ok(chain.block(number).hash)
    }

    async fn fetch(&self, range: BlockRange) -> Result<Chunk<Self::Item>, SourceError> {
        // Later chunks finish first, so any ordering bug becomes visible.
        tokio::time::sleep(Duration::from_millis(20 - range.from % 20)).await;
        self.fail_sometimes()?;
        if self.fatal {
            return Err(SourceError::Fatal("bad request".into()));
        }
        if let Some(left) = self.failures.lock().unwrap().get_mut(&range.from)
            && *left > 0
        {
            *left -= 1;
            return Err(SourceError::Transient("timeout".into()));
        }
        let chain = self.chain.lock().unwrap();
        if range.to > chain.head() {
            return Err(SourceError::Transient("no such block".into()));
        }
        assert!(
            range.from == range.to || range.to <= chain.finalized,
            "{range} is not final and must be fetched block by block"
        );
        let (max_range, max_items) = *self.limits.lock().unwrap();
        let items = chain.items(range.from, range.to);
        if range.to - range.from >= max_range || items.len() > max_items {
            *self.refused.lock().unwrap() += 1;
            return Err(SourceError::RangeTooLarge("too large".into()));
        }
        Ok(Chunk {
            range,
            parent_hash: chain.block(range.from - 1).hash,
            last: chain.block(range.to),
            items,
        })
    }
}

struct FakeProcessor;

impl Processor<(BlockRef, u64)> for FakeProcessor {
    fn tables(&self) -> &[Table] {
        &[]
    }

    fn process(&self, (block, index): &(BlockRef, u64)) -> Result<Option<Record>, ProcessError> {
        Ok(Some(Record {
            table: 0,
            block: *block,
            tx_hash: [0; 32],
            log_index: *index,
            values: vec![],
        }))
    }
}

#[derive(Clone, Copy)]
enum Crash {
    BeforeApply,
    /// The write succeeded but the caller never learned about it.
    AfterApply,
}

#[derive(Default)]
struct State {
    finalized: Option<u64>,
    /// Oldest first; the last one is the cursor.
    checkpoints: Vec<BlockRef>,
    records: Vec<Record>,
    commits: u32,
    /// Target of each rollback.
    rollbacks: Vec<Option<u64>>,
}

#[derive(Clone, Default)]
struct MemorySink {
    state: Arc<Mutex<State>>,
    /// Crash on the write after this many others.
    crash: Arc<Mutex<Option<(u32, Crash)>>>,
    /// Cancelled as soon as this many commits have been applied.
    stop_after: Option<(u32, CancellationToken)>,
}

impl MemorySink {
    fn write(
        &self,
        previous: Option<BlockRef>,
        apply: impl FnOnce(&mut State),
    ) -> Result<(), SinkError> {
        let mut crash = self.crash.lock().unwrap();
        let due = match crash.as_mut() {
            Some((0, _)) => crash.take().map(|(_, kind)| kind),
            Some((left, _)) => {
                *left -= 1;
                None
            }
            None => None,
        };
        if matches!(due, Some(Crash::BeforeApply)) {
            return Err(SinkError::Backend("crash".into()));
        }
        let mut state = self.state.lock().unwrap();
        if state.checkpoints.last().copied() != previous {
            return Err(SinkError::CursorConflict { expected: previous });
        }
        apply(&mut state);
        match due {
            Some(_) => Err(SinkError::Backend("crash".into())),
            None => Ok(()),
        }
    }

    fn cursor(&self) -> Option<BlockRef> {
        self.state.lock().unwrap().checkpoints.last().copied()
    }

    fn stored(&self) -> Vec<(BlockRef, u64)> {
        let state = self.state.lock().unwrap();
        state
            .records
            .iter()
            .map(|record| (record.block, record.log_index))
            .collect()
    }
}

#[async_trait]
impl Sink for MemorySink {
    async fn load(&self) -> Result<Progress, SinkError> {
        Ok(Progress {
            cursor: self.cursor(),
            finalized: self.state.lock().unwrap().finalized,
        })
    }

    async fn checkpoints(&self) -> Result<Vec<BlockRef>, SinkError> {
        let state = self.state.lock().unwrap();
        Ok(state.checkpoints.iter().rev().copied().collect())
    }

    async fn commit(&self, commit: Commit) -> Result<(), SinkError> {
        self.write(commit.previous, |state| {
            state.checkpoints.push(commit.cursor);
            state.finalized = commit.finalized;
            let settled = state
                .checkpoints
                .iter()
                .rposition(|block| Some(block.number) <= commit.finalized);
            state.checkpoints.drain(..settled.unwrap_or(0));
            state.records.extend(commit.records);
            state.commits += 1;
            if let Some((count, token)) = &self.stop_after
                && state.commits == *count
            {
                token.cancel();
            }
        })
    }

    async fn rollback(&self, rollback: Rollback) -> Result<(), SinkError> {
        self.write(Some(rollback.previous), |state| {
            let keep = |block: &BlockRef| rollback.to.is_some_and(|to| block.number <= to.number);
            state.checkpoints.retain(keep);
            state.records.retain(|record| keep(&record.block));
            state.rollbacks.push(rollback.to.map(|block| block.number));
        })
    }
}

fn config(end_block: Option<u64>) -> EngineConfig {
    EngineConfig {
        start_block: 100,
        end_block,
        batch_size: 7,
        max_batch_size: 7,
        concurrency: 4,
        poll_interval: Duration::from_millis(10),
        max_retries: 3,
        retry_backoff: Duration::from_millis(1),
    }
}

fn engine(
    source: &FakeSource,
    sink: &MemorySink,
    config: EngineConfig,
) -> Engine<FakeSource, FakeProcessor, MemorySink> {
    Engine::new(source.clone(), FakeProcessor, sink.clone(), config).unwrap()
}

async fn run(
    source: &FakeSource,
    sink: &MemorySink,
    config: EngineConfig,
) -> Result<Outcome, EngineError> {
    engine(source, sink, config)
        .run(&CancellationToken::new())
        .await
}

#[tokio::test(start_paused = true)]
async fn commits_in_order_even_when_fetches_finish_out_of_order() {
    let (source, sink) = (FakeSource::new(1_000), MemorySink::default());
    let outcome = run(&source, &sink, config(Some(200))).await.unwrap();

    assert_eq!(outcome, Outcome::Completed);
    assert_eq!(sink.stored(), source.items(100, 200));
    assert_eq!(sink.cursor(), Some(source.block(200)));
    // Finalized blocks need no way back, so only the cursor is kept.
    assert_eq!(sink.state.lock().unwrap().checkpoints.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn crash_at_any_commit_converges_to_the_clean_result() {
    let source = FakeSource::new(1_000);
    // 101 blocks in chunks of 7 is 15 commits.
    for commit in 0..15 {
        for kind in [Crash::BeforeApply, Crash::AfterApply] {
            let sink = MemorySink::default();
            *sink.crash.lock().unwrap() = Some((commit, kind));

            let error = run(&source, &sink, config(Some(200))).await.unwrap_err();
            assert!(matches!(error, EngineError::Sink(SinkError::Backend(_))));
            run(&source, &sink, config(Some(200))).await.unwrap();

            assert_eq!(sink.stored(), source.items(100, 200), "commit {commit}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn transient_errors_are_retried_up_to_the_limit() {
    let (source, sink) = (FakeSource::new(1_000), MemorySink::default());
    source.failures.lock().unwrap().insert(107, 3);
    run(&source, &sink, config(Some(120))).await.unwrap();
    assert_eq!(sink.stored(), source.items(100, 120));

    let sink = MemorySink::default();
    source.failures.lock().unwrap().insert(107, 4);
    let error = run(&source, &sink, config(Some(120))).await.unwrap_err();
    assert!(matches!(error, EngineError::Fetch { range, .. } if range.from == 107));
    // The chunk before the failing one is kept; nothing after it leaks through.
    assert_eq!(sink.stored(), source.items(100, 106));
}

#[tokio::test(start_paused = true)]
async fn fatal_errors_are_not_retried() {
    let mut source = FakeSource::new(1_000);
    source.fatal = true;
    let started = tokio::time::Instant::now();
    let error = run(&source, &MemorySink::default(), config(Some(100)))
        .await
        .unwrap_err();
    assert!(matches!(error, EngineError::Fetch { .. }));
    assert_eq!(started.elapsed(), Duration::from_millis(20));
}

#[tokio::test(start_paused = true)]
async fn batches_adapt_to_the_limits_of_the_source() {
    let run = async |limits, max_batch_size| {
        let (source, sink) = (FakeSource::new(10_000), MemorySink::default());
        *source.limits.lock().unwrap() = limits;
        let config = EngineConfig {
            max_batch_size,
            ..config(Some(10_000))
        };
        run(&source, &sink, config).await.unwrap();
        assert_eq!(sink.stored(), source.items(100, 10_000));
        let commits = sink.state.lock().unwrap().commits;
        let refused = *source.refused.lock().unwrap();
        (commits, refused)
    };
    // 9,901 blocks. Without adaption, 7 at a time would be 1,415 commits.
    let (commits, refused) = run((u64::MAX, usize::MAX), 1_000).await;
    assert!(commits < 40, "{commits}");
    assert_eq!(refused, 0);
    for limits in [(100, usize::MAX), (u64::MAX, 100)] {
        let (commits, refused) = run(limits, 1_000).await;
        assert!((99..150).contains(&commits), "{commits} for {limits:?}");
        assert!(refused < 20, "{refused} refused for {limits:?}");
    }
    // Limits below the configured start size work too.
    let (_, refused) = run((1, usize::MAX), 1_000).await;
    assert!(refused < 300, "{refused}");
}

#[tokio::test(start_paused = true)]
async fn a_single_block_that_is_too_large_is_an_error() {
    let source = FakeSource::new(1_000);
    *source.limits.lock().unwrap() = (u64::MAX, 1);
    let error = run(&source, &MemorySink::default(), config(Some(200)))
        .await
        .unwrap_err();
    assert!(
        matches!(error, EngineError::Fetch { range, error: SourceError::RangeTooLarge(_) }
            if range.from == range.to),
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_stops_after_the_current_commit_and_resumes() {
    let source = FakeSource::new(1_000);
    let shutdown = CancellationToken::new();
    let sink = MemorySink {
        stop_after: Some((3, shutdown.clone())),
        ..MemorySink::default()
    };
    let engine = engine(&source, &sink, config(None));
    assert_eq!(engine.run(&shutdown).await.unwrap(), Outcome::Stopped);
    assert_eq!(sink.stored(), source.items(100, 120));

    run(&source, &sink, config(Some(200))).await.unwrap();
    assert_eq!(sink.stored(), source.items(100, 200));
}

#[tokio::test(start_paused = true)]
async fn follows_the_head_and_replaces_reorganized_blocks() {
    let (source, sink) = (FakeSource::with_finalized(110, 105), MemorySink::default());
    let shutdown = CancellationToken::new();
    let engine = engine(&source, &sink, config(None));
    let settle = || tokio::time::sleep(Duration::from_secs(1));
    let (outcome, ()) = tokio::join!(engine.run(&shutdown), async {
        settle().await;
        assert_eq!(sink.stored(), source.items(100, 110));

        source.edit(|chain| chain.reorg(4, 6));
        settle().await;
        assert_eq!(sink.stored(), source.items(100, 112));
        assert_eq!(sink.state.lock().unwrap().rollbacks, [Some(106)]);

        // Same height: no child block reveals this one.
        source.edit(|chain| chain.reorg(1, 1));
        settle().await;
        assert_eq!(sink.stored(), source.items(100, 112));
        assert_eq!(sink.state.lock().unwrap().rollbacks, [Some(106), Some(111)]);
        shutdown.cancel();
    });
    assert_eq!(outcome.unwrap(), Outcome::Stopped);
}

#[test]
fn metrics_match_what_was_stored() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    // The recorder is set per thread, which this runtime never leaves.
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let (source, sink) = (FakeSource::with_finalized(110, 105), MemorySink::default());
            source.failures.lock().unwrap().insert(100, 2);
            run(&source, &sink, config(Some(110))).await.unwrap();
            source.edit(|chain| chain.reorg(4, 6));
            run(&source, &sink, config(Some(112))).await.unwrap();
        });
    });

    let values: HashMap<String, f64> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, value)| {
            let value = match value {
                DebugValue::Counter(value) => value as f64,
                DebugValue::Gauge(value) => value.into_inner(),
                DebugValue::Histogram(_) => return None,
            };
            Some((key.key().name().to_owned(), value))
        })
        .collect();
    for (name, expected) in [
        // 100..=110, then 107..=112 again after the reorg.
        ("indexer_blocks_total", 17.0),
        ("indexer_reorgs_total", 1.0),
        ("indexer_source_retries_total", 2.0),
        ("indexer_committed_block", 112.0),
        ("indexer_head_block", 112.0),
    ] {
        assert_eq!(values.get(name), Some(&expected), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn recovers_when_orphaned_blocks_became_final_height_while_offline() {
    let (source, sink) = (FakeSource::with_finalized(120, 105), MemorySink::default());
    run(&source, &sink, config(Some(120))).await.unwrap();

    source.edit(|chain| {
        chain.reorg(10, 80);
        chain.finalized = 180;
    });
    run(&source, &sink, config(Some(190))).await.unwrap();
    assert_eq!(sink.stored(), source.items(100, 190));
    assert_eq!(sink.state.lock().unwrap().rollbacks, [Some(110)]);
}

#[tokio::test(start_paused = true)]
async fn recovers_when_the_whole_stream_was_orphaned() {
    let (source, sink) = (FakeSource::with_finalized(104, 90), MemorySink::default());
    run(&source, &sink, config(Some(104))).await.unwrap();

    source.edit(|chain| chain.reorg(10, 20));
    run(&source, &sink, config(Some(110))).await.unwrap();
    assert_eq!(sink.stored(), source.items(100, 110));
}

#[tokio::test(start_paused = true)]
async fn halts_without_deleting_when_finalized_blocks_change() {
    let (source, sink) = (FakeSource::with_finalized(120, 110), MemorySink::default());
    run(&source, &sink, config(Some(120))).await.unwrap();
    let before = sink.stored();

    source.edit(|chain| chain.reorg(15, 30));
    let error = run(&source, &sink, config(Some(130))).await.unwrap_err();
    assert!(
        matches!(
            error,
            EngineError::ReorgBelowFinalized {
                finalized: 110,
                ancestor: None
            }
        ),
        "{error}"
    );
    assert_eq!(sink.stored(), before);
    assert_eq!(sink.cursor().unwrap().number, 120);
}

/// The central promise: whatever reorgs, crashes and request failures happen,
/// the result equals indexing the final chain once from scratch.
async fn chaos(seed: u64) -> u32 {
    let mut rng = Rng(seed);
    let mut source = FakeSource::with_finalized(115, 95 + rng.below(20));
    source.flaky = Some(Arc::new(Mutex::new(Rng(!seed))));
    let sink = MemorySink::default();
    let shutdown = CancellationToken::new();
    let config = EngineConfig {
        batch_size: 1 + rng.below(9),
        max_batch_size: 9 + rng.below(30),
        concurrency: 1 + rng.below(6) as usize,
        max_retries: 20,
        ..config(None)
    };

    let index = async {
        // Each iteration is a new process: only the sink survives.
        loop {
            match engine(&source, &sink, config.clone()).run(&shutdown).await {
                Ok(outcome) => return assert_eq!(outcome, Outcome::Stopped),
                Err(EngineError::Sink(SinkError::Backend(_))) => {}
                Err(error) => panic!("seed {seed}: {error}"),
            }
        }
    };
    let disturb = async {
        for _ in 0..60 {
            tokio::time::sleep(Duration::from_millis(rng.below(60))).await;
            if rng.below(8) == 0 {
                // At least 2 items, as single blocks cannot be split.
                *source.limits.lock().unwrap() = (1 + rng.below(20), 2 + rng.below(20) as usize);
            }
            match rng.below(10) {
                0..4 => source.edit(|chain| chain.extend(1 + rng.below(4))),
                4..7 => source.edit(|chain| {
                    let depth = rng.below(chain.head() - chain.finalized + 1);
                    // May leave the chain shorter than before.
                    chain.reorg(depth, rng.below(depth + 3));
                }),
                7..9 => source.edit(|chain| {
                    chain.finalized += rng.below(chain.head() - chain.finalized + 1);
                }),
                _ => {
                    let kind = [Crash::BeforeApply, Crash::AfterApply][rng.below(2) as usize];
                    *sink.crash.lock().unwrap() = Some((rng.below(4) as u32, kind));
                }
            }
        }
        // Outgrow whatever was indexed, then let the engine catch up.
        source.edit(|chain| chain.extend(100));
        *sink.crash.lock().unwrap() = None;
        let caught_up = async {
            while sink.cursor().map(|block| block.number) != Some(source.head()) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(600), caught_up)
            .await
            .is_err()
        {
            panic!("seed {seed}: never caught up");
        }
        shutdown.cancel();
    };
    tokio::join!(index, disturb);

    let chain = source.chain.lock().unwrap();
    assert_eq!(
        sink.cursor(),
        Some(chain.block(chain.head())),
        "seed {seed}"
    );
    assert_eq!(sink.stored(), chain.items(100, chain.head()), "seed {seed}");
    let state = sink.state.lock().unwrap();
    assert!(state.finalized <= Some(chain.finalized), "seed {seed}");
    state.rollbacks.len() as u32
}

async fn chaos_over(seeds: std::ops::Range<u64>) {
    let mut rollbacks = 0;
    let least = 2 * (seeds.end - seeds.start) as u32;
    for seed in seeds {
        rollbacks += chaos(seed).await;
    }
    // Guards against the scenario silently becoming harmless.
    assert!(rollbacks > least, "only {rollbacks} rollbacks");
}

/// Split up only so that the test harness runs the parts in parallel.
macro_rules! chaos_tests {
    ($($name:ident: $seeds:expr,)*) => {$(
        #[tokio::test(start_paused = true)]
        async fn $name() {
            chaos_over($seeds).await;
        }
    )*};
}

chaos_tests! {
    chaos_converges_to_the_clean_result_1: 0..250,
    chaos_converges_to_the_clean_result_2: 250..500,
    chaos_converges_to_the_clean_result_3: 500..750,
    chaos_converges_to_the_clean_result_4: 750..1_000,
}

#[test]
fn rejects_invalid_config() {
    for bad in [
        EngineConfig {
            batch_size: 0,
            ..config(None)
        },
        EngineConfig {
            max_batch_size: 6,
            ..config(None)
        },
        EngineConfig {
            concurrency: 0,
            ..config(None)
        },
        config(Some(99)),
    ] {
        let source = FakeSource::new(0);
        let engine = Engine::new(source, FakeProcessor, MemorySink::default(), bad);
        assert!(matches!(engine, Err(EngineError::Config(_))));
    }
}
