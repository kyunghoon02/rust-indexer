//! Several instances on one stream. Needs a database like `postgres.rs`.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use indexer_core::*;
use indexer_postgres::{
    PostgresLease, PostgresSink, PostgresSinkConfig, SharedConfig, SharedPostgres,
};
use sqlx::{AssertSqlSafe, PgPool};

const START: u64 = 10;

fn url() -> String {
    std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set")
}

fn name(test: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{test}_{nanos}")
}

async fn alone(stream: &str) -> PostgresSink {
    let config = PostgresSinkConfig {
        url: url(),
        stream: stream.into(),
        fingerprint: "v1".into(),
    };
    let table = Table {
        name: stream.into(),
        columns: vec![],
    };
    PostgresSink::connect(config, vec![table]).await.unwrap()
}

async fn shared(stream: &str, segment_size: u64, lease_ms: u64) -> SharedPostgres {
    let config = SharedConfig {
        segment_size,
        lease: Duration::from_millis(lease_ms),
    };
    SharedPostgres::new(alone(stream).await, config).unwrap()
}

/// Rows as (block hash, log index), and the number of segments left.
async fn stored(stream: &str) -> (Vec<(Vec<u8>, i64)>, i64) {
    let pool = PgPool::connect(&url()).await.unwrap();
    let rows = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT block_hash, log_index FROM {stream} ORDER BY block_number, log_index"
    )))
    .fetch_all(&pool)
    .await
    .unwrap();
    let left = sqlx::query_scalar("SELECT count(*) FROM _indexer_segments WHERE stream = $1")
        .bind(stream)
        .fetch_one(&pool)
        .await
        .unwrap();
    (rows, left)
}

/// Lets all leases of the stream expire. With short ones instead, a slow
/// database would decide which of them are still valid.
async fn expire(stream: &str) {
    let pool = PgPool::connect(&url()).await.unwrap();
    for table in ["_indexer_streams", "_indexer_segments"] {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET lease_until = '-infinity'
             WHERE stream = $1 AND lease_until IS NOT NULL"
        )))
        .bind(stream)
        .execute(&pool)
        .await
        .unwrap();
    }
}

/// Block `n` was produced by fork `blocks[n]`, which decides its hash and rows.
struct Chain {
    blocks: Vec<u64>,
    finalized: u64,
}

impl Chain {
    fn new(head: u64, finalized: u64) -> Self {
        Self {
            blocks: vec![0; head as usize + 1],
            finalized,
        }
    }

    fn head(&self) -> u64 {
        self.blocks.len() as u64 - 1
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

    fn records(&self, range: BlockRange) -> Vec<Record> {
        (range.from..=range.to)
            .flat_map(|number| {
                let count = (number + self.blocks[number as usize]) % 3;
                (0..count).map(move |log_index| Record {
                    table: 0,
                    block: self.block(number),
                    tx_hash: [0; 32],
                    log_index,
                    values: vec![],
                })
            })
            .collect()
    }

    fn rows(&self, to: u64) -> Vec<(Vec<u8>, i64)> {
        let records = self.records(BlockRange { from: START, to });
        let row = |record: Record| (record.block.hash.0.to_vec(), record.log_index as i64);
        records.into_iter().map(row).collect()
    }

    fn commit(&self, previous: Option<u64>, range: BlockRange) -> Commit {
        Commit {
            previous: previous.map(|number| self.block(number)),
            parent_hash: self.block(range.from - 1).hash,
            cursor: self.block(range.to),
            finalized: Some(self.finalized),
            records: self.records(range),
        }
    }
}

#[derive(Clone)]
struct FakeSource(Arc<Mutex<Chain>>);

#[async_trait]
impl Source for FakeSource {
    type Item = Record;

    async fn heads(&self) -> Result<Heads, SourceError> {
        let chain = self.0.lock().unwrap();
        Ok(Heads {
            head: chain.head(),
            hash: Some(chain.block(chain.head()).hash),
            finalized: Some(chain.finalized),
        })
    }

    async fn block_hash(&self, number: u64) -> Result<BlockHash, SourceError> {
        let chain = self.0.lock().unwrap();
        if number > chain.head() {
            return Err(SourceError::Transient("no such block".into()));
        }
        Ok(chain.block(number).hash)
    }

    async fn fetch(&self, range: BlockRange) -> Result<Chunk<Record>, SourceError> {
        tokio::time::sleep(Duration::from_millis(1 + range.from % 7)).await;
        let chain = self.0.lock().unwrap();
        if range.to > chain.head() {
            return Err(SourceError::Transient("no such block".into()));
        }
        Ok(Chunk {
            range,
            parent_hash: chain.block(range.from - 1).hash,
            last: chain.block(range.to),
            items: chain.records(range),
        })
    }
}

struct FakeProcessor;

impl Processor<Record> for FakeProcessor {
    fn tables(&self) -> &[Table] {
        &[]
    }

    fn process(&self, record: &Record) -> Result<Option<Record>, ProcessError> {
        Ok(Some(record.clone()))
    }
}

fn engine<K>(
    source: &FakeSource,
    sink: K,
    end: Option<u64>,
) -> Engine<FakeSource, FakeProcessor, K> {
    let config = EngineConfig {
        start_block: START,
        end_block: end,
        batch_size: 4,
        max_batch_size: 4,
        concurrency: 2,
        poll_interval: Duration::from_millis(5),
        max_retries: 20,
        retry_backoff: Duration::from_millis(1),
    };
    Engine::new(source.clone(), FakeProcessor, sink, config).unwrap()
}

/// SplitMix64, so that a failing seed can be replayed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit
    }
}

/// Four instances that keep dying on a chain that keeps growing and changing.
async fn chaos(seed: u64) {
    const END: u64 = 420;
    let mut rng = Rng(seed);
    let stream = name(&format!("chaos{seed}"));
    let segment_size = 5 + rng.below(40);
    let source = FakeSource(Arc::new(Mutex::new(Chain::new(260, 250))));

    let mut instances = vec![];
    for instance in 0..4 {
        let (source, stream) = (source.clone(), stream.clone());
        let mut rng = Rng(seed << 8 | instance);
        instances.push(tokio::spawn(async move {
            let mut crashes = 0;
            loop {
                let engine = engine(&source, shared(&stream, segment_size, 120).await, Some(END));
                let shutdown = CancellationToken::new();
                let run = engine.run_shared(&shutdown);
                if crashes == 12 {
                    return run.await.unwrap();
                }
                // Dropping the engine leaves its lease behind, like a crash.
                let lifetime = Duration::from_millis(5 + rng.below(120));
                match tokio::time::timeout(lifetime, run).await {
                    Ok(outcome) => return outcome.unwrap(),
                    Err(_) => crashes += 1,
                }
            }
        }));
    }

    let mut fork = 0;
    loop {
        tokio::time::sleep(Duration::from_millis(rng.below(20))).await;
        let mut chain = source.0.lock().unwrap();
        let depth = rng.below(chain.head() - chain.finalized + 1);
        if rng.below(3) == 0 {
            let keep = chain.blocks.len() - depth as usize;
            chain.blocks.truncate(keep);
            fork += 1;
        }
        // Nobody can finish before the last change.
        let head = (chain.head() + rng.below(9)).min(END - 1);
        let is_last = head == END - 1;
        let head = if is_last { END } else { head };
        chain.blocks.resize(head as usize + 1, fork);
        let lag = rng.below(12);
        chain.finalized = chain.finalized.max(head.saturating_sub(lag));
        if is_last {
            break;
        }
    }

    for instance in instances {
        assert_eq!(instance.await.unwrap(), Outcome::Completed, "seed {seed}");
    }
    let expected = source.0.lock().unwrap().rows(END);
    assert_eq!(stored(&stream).await, (expected, 0), "seed {seed}");
    let cursor = alone(&stream).await.load().await.unwrap().cursor;
    assert_eq!(cursor, Some(source.0.lock().unwrap().block(END)));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs TEST_DATABASE_URL"]
async fn dying_instances_and_reorgs_converge_to_the_canonical_chain() {
    let runs: Vec<_> = (0..6).map(|seed| tokio::spawn(chaos(seed))).collect();
    for run in runs {
        run.await.unwrap();
    }
}

fn backlog(finalized: u64) -> Backlog {
    Backlog {
        start_block: START,
        end_block: None,
        finalized: Some(finalized),
    }
}

fn range(lease: &PostgresLease) -> BlockRange {
    match lease.task() {
        Task::Backfill(range) => range,
        Task::Follow { .. } => panic!("not a segment"),
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn an_instance_that_lost_its_lease_cannot_write() {
    let stream = name("zombie");
    let chain = Chain::new(100, 29);
    let pool = shared(&stream, 10, 60_000).await;
    let segment = BlockRange { from: 10, to: 19 };

    let slow = pool.acquire(backlog(19)).await.unwrap().unwrap();
    assert_eq!(range(&slow), segment);
    let first = BlockRange { from: 10, to: 14 };
    slow.commit(chain.commit(None, first)).await.unwrap();
    assert!(pool.acquire(backlog(19)).await.unwrap().is_none());

    // Renewing keeps it for longer than it was given for.
    expire(&stream).await;
    slow.renew().await.unwrap();
    assert!(pool.acquire(backlog(19)).await.unwrap().is_none());

    expire(&stream).await;
    let other = pool.acquire(backlog(19)).await.unwrap().unwrap();
    assert_eq!(range(&other), segment);
    assert_eq!(other.load().await.unwrap().cursor, Some(chain.block(14)));

    let rest = chain.commit(Some(14), BlockRange { from: 15, to: 19 });
    let lost = slow.commit(rest.clone()).await.unwrap_err();
    assert!(matches!(lost, SinkError::LeaseLost), "{lost}");
    assert!(matches!(slow.renew().await, Err(SinkError::LeaseLost)));
    assert!(matches!(slow.load().await, Err(SinkError::LeaseLost)));
    // This must not take the lease from its new owner.
    slow.release().await.unwrap();
    other.commit(rest).await.unwrap();
    assert_eq!(stored(&stream).await, (chain.rows(19), 1));

    // The same for whoever follows the chain.
    let leader = pool.acquire(backlog(19)).await.unwrap().unwrap();
    assert_eq!(leader.task(), Task::Follow { until: None });
    assert_eq!(leader.load().await.unwrap().cursor, Some(chain.block(19)));
    assert!(pool.acquire(backlog(29)).await.unwrap().is_none());
    let next = chain.commit(Some(19), BlockRange { from: 20, to: 20 });
    leader.commit(next).await.unwrap();
    expire(&stream).await;
    let next = chain.commit(Some(20), BlockRange { from: 21, to: 21 });
    // Nobody else came, so it may go on.
    leader.commit(next).await.unwrap();
    let successor = pool.acquire(backlog(29)).await.unwrap().unwrap();
    let next = chain.commit(Some(21), BlockRange { from: 22, to: 22 });
    let lost = leader.commit(next.clone()).await.unwrap_err();
    assert!(matches!(lost, SinkError::LeaseLost), "{lost}");
    let rollback = Rollback {
        previous: chain.block(21),
        to: Some(chain.block(20)),
    };
    let lost = leader.rollback(rollback).await.unwrap_err();
    assert!(matches!(lost, SinkError::LeaseLost), "{lost}");
    successor.commit(next).await.unwrap();
    assert_eq!(stored(&stream).await, (chain.rows(22), 0));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn segments_can_finish_in_any_order_but_must_link() {
    let stream = name("order");
    let chain = Chain::new(100, 100);
    let mut wrong = Chain::new(100, 100);
    wrong.blocks[19] = 7;
    let pool = shared(&stream, 10, 10_000).await;

    let first = pool.acquire(backlog(39)).await.unwrap().unwrap();
    let second = pool.acquire(backlog(39)).await.unwrap().unwrap();
    assert_eq!(range(&second), BlockRange { from: 20, to: 29 });

    // Only one of the nodes behind these two has the right block 19.
    second
        .commit(wrong.commit(None, range(&second)))
        .await
        .unwrap();
    second.release().await.unwrap();
    let third = pool.acquire(backlog(39)).await.unwrap().unwrap();
    assert_eq!(range(&third), BlockRange { from: 30, to: 39 });
    assert!(alone(&stream).await.load().await.is_err());
    first
        .commit(chain.commit(None, range(&first)))
        .await
        .unwrap();

    let error = pool.acquire(backlog(39)).await.err().unwrap();
    assert!(error.to_string().contains("20..=29"), "{error}");
    // The segment is empty again and can be done anew.
    let second = pool.acquire(backlog(39)).await.unwrap().unwrap();
    assert_eq!(range(&second), BlockRange { from: 20, to: 29 });
    assert_eq!(second.load().await.unwrap().cursor, None);
    second
        .commit(chain.commit(None, range(&second)))
        .await
        .unwrap();
    third
        .commit(chain.commit(None, range(&third)))
        .await
        .unwrap();

    // Too few blocks for a segment, so one instance continues.
    assert!(!pool.is_followed().await.unwrap());
    let leader = pool.acquire(backlog(45)).await.unwrap().unwrap();
    assert_eq!(leader.task(), Task::Follow { until: None });
    assert!(pool.is_followed().await.unwrap());
    assert_eq!(stored(&stream).await, (chain.rows(39), 0));

    // One that does not share has to wait until that is over.
    let single = alone(&stream).await;
    assert!(matches!(single.load().await, Err(SinkError::Invalid(_))));
    leader.release().await.unwrap();
    assert!(!pool.is_followed().await.unwrap());
    assert_eq!(single.load().await.unwrap().cursor, Some(chain.block(39)));
    let next = chain.commit(Some(39), BlockRange { from: 40, to: 42 });
    single.commit(next).await.unwrap();
    // It is shut out as soon as others begin to share the stream again.
    let fourth = pool.acquire(backlog(60)).await.unwrap().unwrap();
    assert_eq!(range(&fourth), BlockRange { from: 43, to: 52 });
    let next = chain.commit(Some(42), BlockRange { from: 43, to: 44 });
    assert!(matches!(
        single.commit(next).await,
        Err(SinkError::CursorConflict { .. })
    ));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL"]
async fn an_orphaned_tip_is_rolled_back_before_the_rest_is_shared() {
    let stream = name("orphan");
    let source = FakeSource(Arc::new(Mutex::new(Chain::new(40, 30))));
    engine(&source, shared(&stream, 10, 1_000).await, Some(40))
        .run_shared(&CancellationToken::new())
        .await
        .unwrap();
    {
        let mut chain = source.0.lock().unwrap();
        chain.blocks.truncate(36);
        chain.blocks.resize(201, 1);
        chain.finalized = 200;
    }
    let end = Some(200);
    let (a, b) = (
        shared(&stream, 10, 1_000).await,
        shared(&stream, 10, 1_000).await,
    );
    let (a, b) = (engine(&source, a, end), engine(&source, b, end));
    let shutdown = CancellationToken::new();
    let (a, b) = tokio::join!(a.run_shared(&shutdown), b.run_shared(&shutdown));
    assert_eq!(
        (a.unwrap(), b.unwrap()),
        (Outcome::Completed, Outcome::Completed)
    );
    let expected = source.0.lock().unwrap().rows(200);
    assert_eq!(stored(&stream).await, (expected, 0));
}
