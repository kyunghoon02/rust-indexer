use std::{
    future::Future,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use alloy::{
    eips::BlockNumberOrTag,
    providers::{DynProvider, Provider},
    rpc::types::Block,
    transports::http::reqwest::Url,
};
use futures::future::{join_all, select_all};
use indexer_core::{AdaptiveSize, BlockHash, BlockRef, SourceError};
use metrics::{counter, histogram};
use tokio::sync::{Semaphore, SemaphorePermit};
use tracing::{debug, warn};

use crate::{failure::Failure, throttle::Throttle};

/// Header batches start at this size.
const FIRST_BATCH: u64 = 20;
/// Rounds over all endpoints after an outage. The engine retries as well, but
/// it can only repeat a whole chunk, which may take many requests.
const OUTAGE_RETRIES: u32 = 2;
/// Attempts after a rate limit. Giving up would waste all other requests of the
/// chunk and so exceed the limit even more. The throttle sets the pace.
const LIMIT_RETRIES: u32 = 12;

/// How to deal with endpoints that do not answer.
#[derive(Debug, Clone, Copy)]
struct Patience {
    /// Without a limit, one stalled request would hang the indexer forever.
    timeout: Duration,
    /// Longest time without requests to an endpoint that is down.
    max_pause: Duration,
}

const ALONE: Patience = Patience {
    timeout: Duration::from_secs(30),
    max_pause: Duration::from_secs(8),
};
/// Another endpoint can answer instead. Trying one that is down can hold up a
/// chunk until the timeout, so this is rare. But all of them are down if our own
/// network fails, and then this delays the recovery.
const WITH_OTHERS: Patience = Patience {
    timeout: Duration::from_secs(10),
    max_pause: Duration::from_secs(60),
};

/// What is known about the blocks of an endpoint.
#[derive(Debug, Default, Clone, Copy)]
struct Known {
    /// Highest finalized block that it has.
    finalized: u64,
    /// Number of outages. It may come back from one in another state.
    outages: u64,
}

/// One RPC URL and what was learned about its limits, which differ a lot
/// between providers.
pub struct Endpoint {
    /// For metrics and logs. Has no path, where URLs often have API keys.
    host: String,
    pub provider: DynProvider,
    /// Whether it is known to serve the right chain.
    pub serves_chain: AtomicBool,
    known: Mutex<Known>,
    throttle: Throttle,
    /// Headers per HTTP request.
    pub batch: AdaptiveSize,
    /// Smallest number of blocks that a log request was refused for.
    refused: AtomicU64,
    /// Whether it only takes requests for the logs of a few contracts.
    pub few_contracts: AtomicBool,
    permits: Semaphore,
}

impl Endpoint {
    fn new(url: &Url, provider: DynProvider, patience: Patience, max: Limits) -> Self {
        let mut host = url.host_str().unwrap_or_default().to_owned();
        if let Some(port) = url.port() {
            host = format!("{host}:{port}");
        }
        for result in ["ok", "rate_limited", "outage", "refused"] {
            // Otherwise the first event would create the counter at 1, and a
            // rate would miss it.
            counter!("indexer_rpc_requests_total", "endpoint" => host.clone(), "result" => result)
                .absolute(0);
        }
        Self {
            host,
            provider,
            serves_chain: AtomicBool::new(false),
            known: Mutex::default(),
            throttle: Throttle::new(patience.timeout, patience.max_pause),
            batch: AdaptiveSize::new(FIRST_BATCH, max.header_batch),
            refused: AtomicU64::new(u64::MAX),
            few_contracts: AtomicBool::new(false),
            permits: Semaphore::new(max.concurrent_requests),
        }
    }

    /// Waits until a request may be sent.
    pub async fn slot(&self) -> Slot<'_> {
        let permit = self.permits.acquire().await;
        self.throttle.ready().await;
        Slot {
            endpoint: self,
            _permit: permit.expect("the semaphore is never closed"),
        }
    }

    /// Reports that it does not work, or is not usable for now.
    pub fn failed(&self) {
        self.throttle.failed();
        let mut known = self.known.lock().unwrap();
        known.outages += 1;
        known.finalized = 0;
    }

    /// Reports that it returned the logs of this many blocks.
    pub fn took(&self, blocks: u64) {
        self.refused.fetch_max(blocks + 1, Relaxed);
    }

    /// Reports that it refused to return the logs of this many blocks.
    pub fn refused(&self, blocks: u64) {
        self.refused.fetch_min(blocks, Relaxed);
    }
}

/// The right to send one request.
pub struct Slot<'a> {
    pub endpoint: &'a Endpoint,
    _permit: SemaphorePermit<'a>,
}

/// What happened to one request so far.
#[derive(Default)]
pub struct Retries<'a> {
    pub limits: u32,
    rounds: u32,
    /// Endpoints that failed to answer in this round.
    excluded: Vec<&'a Endpoint>,
    had_outage: bool,
    is_transient: bool,
    /// Whether an endpoint answered that it does not have what was asked for.
    is_missing: bool,
}

/// For each endpoint.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub concurrent_requests: usize,
    pub header_batch: u64,
}

/// Sends requests to the first endpoint that can take them.
pub struct Endpoints {
    /// In order of preference.
    pub list: Vec<Endpoint>,
    /// To remove them from errors. Longest first, as one can begin with another.
    urls: Vec<Url>,
    timeout: Duration,
    chain_id: u64,
    /// The highest known finalized block, and when it was read.
    finalized: Mutex<Option<(Instant, Option<BlockRef>)>>,
}

impl Endpoints {
    pub fn new(
        providers: Vec<(Url, DynProvider)>,
        chain_id: u64,
        max: Limits,
    ) -> Result<Self, SourceError> {
        if providers.is_empty() {
            return Err(SourceError::Fatal("rpc_url is empty".into()));
        }
        if !(1..=Semaphore::MAX_PERMITS).contains(&max.concurrent_requests) {
            let message = "max_concurrent_requests is out of range";
            return Err(SourceError::Fatal(message.into()));
        }
        let patience = if providers.len() > 1 {
            WITH_OTHERS
        } else {
            ALONE
        };
        let mut urls: Vec<_> = providers.iter().map(|(url, _)| url.clone()).collect();
        urls.sort_by_key(|url| std::cmp::Reverse(url.as_str().len()));
        let endpoint = |(url, provider)| Endpoint::new(&url, provider, patience, max);
        Ok(Self {
            list: providers.into_iter().map(endpoint).collect(),
            urls,
            timeout: patience.timeout,
            chain_id,
            finalized: Mutex::default(),
        })
    }

    /// Fails if an endpoint serves another chain, or if none works.
    pub async fn check(&self) -> Result<(), SourceError> {
        let check = |endpoint| async move {
            let (mut limits, mut outages) = (0, 0);
            loop {
                let slot = Endpoint::slot(endpoint).await;
                match self.admit(slot.endpoint).await {
                    Err(error) if error.is_rate_limit() && limits < LIMIT_RETRIES => limits += 1,
                    Err(error) if error.is_outage() && outages < OUTAGE_RETRIES => outages += 1,
                    result => return result,
                }
            }
        };
        let results = join_all(self.list.iter().map(check)).await;
        let works = results.iter().any(Result::is_ok);
        for (endpoint, result) in self.list.iter().zip(results) {
            let Err(failure) = result else { continue };
            if !works || matches!(failure, Failure::WrongChain { .. }) {
                return Err(self.error(&Retries::default(), &failure));
            }
            let error = self.message(&failure);
            warn!(endpoint = endpoint.host, %error, "endpoint does not work yet");
        }
        Ok(())
    }

    /// The largest header batch that any endpoint takes.
    pub fn max_batch(&self) -> u64 {
        let sizes = self.list.iter().map(|endpoint| endpoint.batch.get());
        sizes.max().unwrap_or(1)
    }

    /// The finalized block, or one that was finalized up to `max_age` ago.
    pub async fn finalized(&self, max_age: Duration) -> Result<Option<BlockRef>, SourceError> {
        if let Some((read, block)) = *self.finalized.lock().unwrap()
            && read.elapsed() < max_age
        {
            return Ok(block);
        }
        let find = |provider: DynProvider| async move {
            let found = provider.get_block_by_number(BlockNumberOrTag::Finalized);
            let missing = || Failure::Missing("a finalized block".into());
            Ok(found.await?.ok_or_else(missing)?.header)
        };
        let found = match self.request(find).await {
            Ok(header) => Some(BlockRef {
                number: header.number,
                hash: BlockHash(header.hash.0),
            }),
            // Not every chain has one.
            Err((retries, _)) if retries.is_missing && !retries.had_outage => None,
            Err((retries, failure)) => return Err(self.error(&retries, &failure)),
        };
        let mut finalized = self.finalized.lock().unwrap();
        let mut block = finalized.and_then(|(_, block)| block);
        // Endpoints can lag, but nothing that was final stops being so.
        if block.map(|block| block.number) < found.map(|found| found.number) {
            block = found;
        }
        *finalized = Some((Instant::now(), block));
        Ok(block)
    }

    /// Repeats a request until an endpoint answers it or all have failed.
    pub async fn call<T, F>(&self, request: impl Fn(DynProvider) -> F) -> Result<T, SourceError>
    where
        F: Future<Output = Result<T, Failure>>,
    {
        match self.request(request).await {
            Ok(response) => Ok(response),
            Err((retries, failure)) => Err(self.error(&retries, &failure)),
        }
    }

    /// Returns the last failure if there is no answer.
    async fn request<T, F>(
        &self,
        request: impl Fn(DynProvider) -> F,
    ) -> Result<T, (Retries<'_>, Failure)>
    where
        F: Future<Output = Result<T, Failure>>,
    {
        let mut retries = Retries::default();
        loop {
            let slot = self.slot(&retries, 1).await;
            let endpoint = slot.endpoint;
            match self.attempt(slot, request(endpoint.provider.clone())).await {
                Ok(response) => return Ok(response),
                Err(failure) if self.should_retry(&mut retries, endpoint, &failure) => {}
                Err(failure) => return Err((retries, failure)),
            }
        }
    }

    /// Endpoints to try next for a request about this many blocks.
    fn candidates<'a>(
        &'a self,
        retries: &Retries<'a>,
        blocks: u64,
    ) -> impl Iterator<Item = &'a Endpoint> {
        self.list.iter().filter(move |endpoint| {
            let is_excluded = |other: &&Endpoint| std::ptr::eq(*other, *endpoint);
            blocks < endpoint.refused.load(Relaxed) && !retries.excluded.iter().any(is_excluded)
        })
    }

    /// Waits for the first candidate that can take a request.
    pub async fn slot<'a>(&'a self, retries: &Retries<'a>, blocks: u64) -> Slot<'a> {
        let mut candidates: Vec<_> = self.candidates(retries, blocks).collect();
        if candidates.is_empty() {
            // All have refused as many blocks before, but that can change.
            candidates = self.candidates(retries, 0).collect();
        }
        // Polls them in this order, so the first one that is free wins.
        let slots = candidates.iter().map(|endpoint| Box::pin(endpoint.slot()));
        select_all(slots).await.0
    }

    /// Does not ask this endpoint again. Returns whether there is another one
    /// that works. Waiting for one that is down could take long.
    pub fn exclude<'a>(
        &'a self,
        retries: &mut Retries<'a>,
        endpoint: &'a Endpoint,
        blocks: u64,
    ) -> bool {
        retries.excluded.push(endpoint);
        let others = self.candidates(retries, blocks);
        let down: Vec<_> = others.map(|other| other.throttle.is_down()).collect();
        // Later, it may be able to answer.
        retries.is_transient |= down.contains(&true);
        down.contains(&false)
    }

    /// Decides whether to send a failed request again. The throttles take care
    /// of waiting.
    pub fn should_retry<'a>(
        &'a self,
        retries: &mut Retries<'a>,
        endpoint: &'a Endpoint,
        failure: &Failure,
    ) -> bool {
        if matches!(failure, Failure::WrongChain { .. }) {
            return false;
        }
        retries.is_transient |= failure.is_transient();
        retries.is_missing |= matches!(failure, Failure::Missing(_));
        if failure.is_rate_limit() {
            retries.limits += 1;
            return retries.limits <= LIMIT_RETRIES;
        }
        debug!(
            endpoint = endpoint.host,
            error = self.message(failure),
            "request failed"
        );
        retries.had_outage |= failure.is_outage();
        if self.exclude(retries, endpoint, 0) {
            return true;
        }
        if retries.had_outage && retries.rounds < OUTAGE_RETRIES {
            retries.rounds += 1;
            retries.excluded.clear();
            return true;
        }
        false
    }

    /// Sends one request, without retrying.
    pub async fn attempt<T>(
        &self,
        slot: Slot<'_>,
        request: impl Future<Output = Result<T, Failure>>,
    ) -> Result<T, Failure> {
        self.admit(slot.endpoint).await?;
        self.send(slot.endpoint, request).await
    }

    /// Makes sure that the endpoint belongs to the same chain as the others and
    /// has all of its finalized blocks. Otherwise it could leave out the logs of
    /// blocks that it does not have yet, or return blocks of a stale fork, and
    /// we would store them as final. This trusts all nodes behind one URL to be
    /// in the same state, except after an outage.
    async fn admit(&self, endpoint: &Endpoint) -> Result<(), Failure> {
        let provider = &endpoint.provider;
        if !endpoint.serves_chain.load(Relaxed) {
            let request = async { Ok(provider.get_chain_id().await?) };
            let actual = self.send(endpoint, request).await?;
            if actual != self.chain_id {
                return Err(Failure::WrongChain {
                    host: endpoint.host.clone(),
                    actual,
                    expected: self.chain_id,
                });
            }
            endpoint.serves_chain.store(true, Relaxed);
        }
        let finalized = self.finalized.lock().unwrap().and_then(|(_, block)| block);
        let Some(finalized) = finalized else {
            return Ok(());
        };
        loop {
            let before = *endpoint.known.lock().unwrap();
            if before.finalized >= finalized.number {
                return Ok(());
            }
            let number = finalized.number.into();
            let request = async {
                let block = provider.get_block_by_number(number).await?;
                let is_same = |block: Block| block.header.hash.0 == finalized.hash.0;
                block
                    .is_some_and(is_same)
                    .then_some(())
                    .ok_or(Failure::Behind)
            };
            self.send(endpoint, request).await?;
            let mut known = endpoint.known.lock().unwrap();
            if known.outages == before.outages {
                known.finalized = finalized.number;
            }
        }
    }

    async fn send<T>(
        &self,
        endpoint: &Endpoint,
        request: impl Future<Output = Result<T, Failure>>,
    ) -> Result<T, Failure> {
        let Endpoint { host, throttle, .. } = endpoint;
        let started = Instant::now();
        let result = tokio::time::timeout(self.timeout, request)
            .await
            .unwrap_or(Err(Failure::Timeout));
        histogram!("indexer_rpc_seconds", "endpoint" => host.clone()).record(started.elapsed());
        let outcome = result.as_ref().map_or_else(Failure::label, |_| "ok");
        counter!("indexer_rpc_requests_total", "endpoint" => host.clone(), "result" => outcome)
            .increment(1);
        match &result {
            Err(failure) if failure.is_rate_limit() => throttle.limited(),
            Err(failure) if failure.is_unusable() => endpoint.failed(),
            // A refusal is an answer, too.
            _ => throttle.succeeded(),
        }
        result
    }

    /// The failure without URLs, which often contain API keys.
    pub fn message(&self, failure: &Failure) -> String {
        self.urls.iter().fold(failure.to_string(), |message, url| {
            let url = url.as_str();
            message
                .replace(url, "<rpc_url>")
                .replace(url.trim_end_matches('/'), "<rpc_url>")
        })
    }

    pub fn error(&self, retries: &Retries<'_>, failure: &Failure) -> SourceError {
        let message = self.message(failure);
        // Another endpoint may have been able to answer, had it worked.
        if failure.is_fatal() && !retries.is_transient {
            SourceError::Fatal(message)
        } else {
            SourceError::Transient(message)
        }
    }
}
