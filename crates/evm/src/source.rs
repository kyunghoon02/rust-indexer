use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::Mutex,
    time::{Duration, Instant},
};

use alloy::{
    consensus::proofs::calculate_receipt_root,
    eips::{BlockId, BlockNumberOrTag},
    primitives::{Address, B256, Bloom},
    providers::{DynProvider, Provider, ProviderBuilder},
    rpc::{
        client::BatchRequest,
        types::{Block, Filter, Header, Log},
    },
    transports::{RpcError, TransportError, TransportErrorKind},
};
use async_trait::async_trait;
use futures::future::try_join_all;
use indexer_core::{
    AdaptiveSize, BlockHash, BlockRange, BlockRef, Chunk, Heads, Source, SourceError,
};
use metrics::{counter, histogram};
use tokio::sync::Semaphore;
use tracing::{debug, warn};

use crate::throttle::Throttle;

/// Without a limit, one stalled connection would hang the indexer forever.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Attempts after an outage. The engine retries as well, but it can only repeat
/// a whole chunk, which may take many requests.
const OUTAGE_RETRIES: u32 = 2;
const OUTAGE_DELAY: Duration = Duration::from_millis(250);
/// Attempts after a rate limit. Giving up would waste all other requests of the
/// chunk and so exceed the limit even more. The throttle sets the pace.
const LIMIT_RETRIES: u32 = 12;
/// Rate limits in a row after which a batch is assumed to be too large.
const LIMITS_PER_BATCH: u32 = 4;
/// Finality advances every few minutes, and an older block is still final.
const FINALIZED_MAX_AGE: Duration = Duration::from_secs(60);
/// Header batches start at this size.
const FIRST_BATCH: u64 = 20;

/// How settled a block must be before it is indexed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finality {
    Finalized,
    Safe,
    /// This many blocks behind the latest one.
    Confirmations(u64),
}

/// How hard to look for logs that the node left out without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verification {
    /// Trust the node. Cheapest, as finalized blocks need two headers per range.
    None,
    /// Fetch every header. If its bloom filter says that a block may contain
    /// matching logs but the node returned none, look at the receipts. Finds
    /// blocks that are missing entirely, not single logs within a block.
    Bloom,
    /// Read logs only from receipts that hash to the header's receipts root,
    /// which proves that none are missing or altered. Transfers far more data.
    Receipts,
}

/// One event of one contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventFilter {
    pub contract: Address,
    /// Hash of the event's signature.
    pub topic: B256,
}

#[derive(Debug, Clone)]
pub struct EvmSourceConfig {
    pub rpc_url: String,
    /// Checked against the node, so a wrong URL cannot mix chains.
    pub chain_id: u64,
    pub events: Vec<EventFilter>,
    pub finality: Finality,
    pub verification: Verification,
    pub max_concurrent_requests: usize,
    /// Headers per HTTP request; lowered automatically if the node refuses it.
    /// 1 turns batching off.
    pub max_header_batch: u64,
}

/// Reads the logs of some events.
pub struct EvmSource {
    provider: DynProvider,
    permits: Semaphore,
    throttle: Throttle,
    batch: AdaptiveSize,
    events: HashSet<EventFilter>,
    contracts: HashSet<Address>,
    topics: HashSet<B256>,
    /// What each event alone adds to a block's bloom filter.
    blooms: Vec<Bloom>,
    /// The last finalized block and when it was read.
    finalized: Mutex<Option<(Instant, Option<u64>)>>,
    config: EvmSourceConfig,
}

impl EvmSource {
    pub async fn connect(config: EvmSourceConfig) -> Result<Self, SourceError> {
        // The parse error is dropped on purpose: URLs often contain API keys.
        let url = config
            .rpc_url
            .parse()
            .map_err(|_| SourceError::Fatal("rpc_url is not a valid URL".into()))?;
        let provider = ProviderBuilder::new().connect_http(url).erased();
        let source = Self::new(provider, config)?;

        let actual = source
            .call(|| async { source.provider.get_chain_id().await })
            .await?;
        if actual != source.config.chain_id {
            return Err(SourceError::Fatal(format!(
                "rpc_url serves chain {actual}, but chain_id is {}",
                source.config.chain_id
            )));
        }
        Ok(source)
    }

    fn new(provider: DynProvider, config: EvmSourceConfig) -> Result<Self, SourceError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.max_concurrent_requests) {
            return Err(SourceError::Fatal(
                "max_concurrent_requests is out of range".into(),
            ));
        }
        // An empty filter would match every log of the chain.
        if config.events.is_empty() {
            return Err(SourceError::Fatal("there is no event to index".into()));
        }
        let events: HashSet<_> = config.events.iter().copied().collect();
        let bloom = |event: &EventFilter| {
            let mut bloom = Bloom::ZERO;
            bloom.accrue_raw_log(event.contract, &[event.topic]);
            bloom
        };
        Ok(Self {
            contracts: events.iter().map(|event| event.contract).collect(),
            topics: events.iter().map(|event| event.topic).collect(),
            blooms: events.iter().map(bloom).collect(),
            events,
            provider,
            permits: Semaphore::new(config.max_concurrent_requests),
            throttle: Throttle::new(),
            batch: AdaptiveSize::new(FIRST_BATCH, config.max_header_batch),
            finalized: Mutex::default(),
            config,
        })
    }

    /// Sends one request, without retrying.
    async fn attempt<T>(
        &self,
        request: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, Failure> {
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("the semaphore is never closed");
        self.throttle.ready().await;
        let started = Instant::now();
        let result = match tokio::time::timeout(REQUEST_TIMEOUT, request).await {
            Ok(result) => result.map_err(Failure::Rpc),
            Err(_) => Err(Failure::Timeout),
        };
        histogram!("indexer_rpc_seconds").record(started.elapsed());
        let outcome = result.as_ref().map_or_else(Failure::label, |_| "ok");
        counter!("indexer_rpc_requests_total", "result" => outcome).increment(1);
        match &result {
            Ok(_) => self.throttle.succeeded(),
            Err(failure) if failure.is_rate_limit() => self.throttle.limited(),
            Err(_) => {}
        }
        result
    }

    /// Decides whether to send a failed request again, and waits if necessary.
    async fn should_retry(&self, retries: &mut Retries, failure: &Failure) -> bool {
        if failure.is_rate_limit() {
            retries.limits += 1;
            retries.limits <= LIMIT_RETRIES
        } else if failure.is_outage() && retries.outages < OUTAGE_RETRIES {
            debug!(error = self.message(failure), "request failed, retrying");
            tokio::time::sleep(OUTAGE_DELAY * 2u32.pow(retries.outages)).await;
            retries.outages += 1;
            true
        } else {
            false
        }
    }

    async fn call<T, F>(&self, request: impl Fn() -> F) -> Result<T, SourceError>
    where
        F: Future<Output = Result<T, TransportError>>,
    {
        let mut retries = Retries::default();
        loop {
            match self.attempt(request()).await {
                Ok(response) => return Ok(response),
                Err(failure) if self.should_retry(&mut retries, &failure).await => {}
                Err(failure) => return Err(self.describe(&failure)),
            }
        }
    }

    fn message(&self, failure: &Failure) -> String {
        redact(&failure.to_string(), &self.config.rpc_url)
    }

    fn describe(&self, failure: &Failure) -> SourceError {
        let message = self.message(failure);
        if failure.is_transient() {
            SourceError::Transient(message)
        } else {
            SourceError::Fatal(message)
        }
    }

    async fn find_header(&self, block: BlockNumberOrTag) -> Result<Option<Header>, SourceError> {
        let block = self
            .call(|| async { self.provider.get_block_by_number(block).await })
            .await?;
        Ok(block.map(|block| block.header))
    }

    /// The finalized block, or one that was finalized a moment ago.
    async fn finalized(&self) -> Result<Option<u64>, SourceError> {
        let known = *self.finalized.lock().unwrap();
        if let Some((read, number)) = known
            && read.elapsed() < FINALIZED_MAX_AGE
        {
            return Ok(number);
        }
        let header = self.find_header(BlockNumberOrTag::Finalized).await?;
        let number = header.map(|header| header.number);
        *self.finalized.lock().unwrap() = Some((Instant::now(), number));
        Ok(number)
    }

    async fn header(&self, block: BlockNumberOrTag) -> Result<Header, SourceError> {
        self.find_header(block)
            .await?
            .ok_or_else(|| missing(&block))
    }

    /// Fetches headers in order and checks that adjacent ones are linked.
    async fn headers(&self, numbers: &[u64]) -> Result<Vec<Header>, SourceError> {
        let batches = numbers.chunks(self.batch.get() as usize);
        let headers = try_join_all(batches.map(|numbers| self.header_batch(numbers)))
            .await?
            .concat();
        for (header, number) in headers.iter().zip(numbers) {
            if header.number != *number {
                return Err(inconsistent(format!(
                    "got header {} for block {number}",
                    header.number
                )));
            }
        }
        for pair in headers.windows(2) {
            if pair[0].number + 1 == pair[1].number && pair[0].hash != pair[1].parent_hash {
                return Err(inconsistent(format!(
                    "blocks {} and {} are on different forks",
                    pair[0].number, pair[1].number
                )));
            }
        }
        Ok(headers)
    }

    /// Fetches headers in one HTTP request, or in several if the node refuses
    /// a batch of that size.
    async fn header_batch(&self, numbers: &[u64]) -> Result<Vec<Header>, SourceError> {
        let mut headers = Vec::with_capacity(numbers.len());
        let mut size = numbers.len();
        let mut retries = Retries::default();
        while headers.len() < numbers.len() {
            let rest = &numbers[headers.len()..];
            let numbers = &rest[..size.min(rest.len())];
            if let [number] = numbers {
                headers.push(self.header((*number).into()).await?);
                self.batch.succeeded(1);
                size = self.batch.get() as usize;
                continue;
            }
            match self.attempt(self.send_header_batch(numbers)).await {
                Ok(blocks) => {
                    for (block, number) in blocks.into_iter().zip(numbers) {
                        headers.push(block.ok_or_else(|| missing(number))?.header);
                    }
                    self.batch.succeeded(numbers.len() as u64);
                    retries = Retries::default();
                }
                Err(failure) => {
                    if self.should_retry(&mut retries, &failure).await
                        && !(failure.is_rate_limit() && retries.limits >= LIMITS_PER_BATCH)
                    {
                        continue;
                    }
                    if failure.is_outage() {
                        return Err(self.describe(&failure));
                    }
                    debug!(
                        size = numbers.len(),
                        error = self.message(&failure),
                        "header batch failed, using smaller ones"
                    );
                    self.batch.failed(numbers.len() as u64);
                    retries = Retries::default();
                }
            }
            size = self.batch.get() as usize;
        }
        Ok(headers)
    }

    async fn send_header_batch(
        &self,
        numbers: &[u64],
    ) -> Result<Vec<Option<Block>>, TransportError> {
        let mut batch = BatchRequest::new(self.provider.client());
        let calls = numbers
            .iter()
            .map(|&number| {
                let params = (BlockNumberOrTag::from(number), false);
                batch.add_call("eth_getBlockByNumber", &params)
            })
            .collect::<Result<Vec<_>, _>>()?;
        batch.send().await?;
        try_join_all(calls).await
    }

    /// Fetches the logs of several blocks with one request.
    async fn range_logs(&self, range: BlockRange) -> Result<Vec<Log>, SourceError> {
        let filter = self.filter().from_block(range.from).to_block(range.to);
        let mut retries = Retries::default();
        loop {
            match self.attempt(self.provider.get_logs(&filter)).await {
                Ok(logs) => return Ok(logs),
                Err(failure) if range.from < range.to && failure.may_be_too_large() => {
                    return Err(SourceError::RangeTooLarge(self.message(&failure)));
                }
                Err(failure) if self.should_retry(&mut retries, &failure).await => {}
                Err(failure) => return Err(self.describe(&failure)),
            }
        }
    }

    fn filter(&self) -> Filter {
        Filter::new()
            .address(self.contracts.iter().copied().collect::<Vec<_>>())
            .event_signature(self.topics.iter().copied().collect::<Vec<_>>())
    }

    /// Whether [`Self::filter`] covers the log. It cannot express which event
    /// belongs to which contract, so it also returns events of one contract
    /// that are only wanted from another.
    fn is_covered(&self, log: &Log) -> bool {
        self.contracts.contains(&log.address())
            && log
                .topic0()
                .is_some_and(|topic| self.topics.contains(topic))
    }

    fn is_wanted(&self, log: &Log) -> bool {
        log.topic0().is_some_and(|&topic| {
            self.events.contains(&EventFilter {
                contract: log.address(),
                topic,
            })
        })
    }

    /// Whether the header's bloom filter allows for a wanted log. It can be
    /// wrong when it says yes, never when it says no.
    fn may_contain_logs(&self, header: &Header) -> bool {
        let blooms = &self.blooms;
        blooms.iter().any(|bloom| header.logs_bloom.contains(bloom))
    }

    /// Rejects logs that were not asked for or that come from another fork.
    fn check_logs(
        &self,
        logs: &[Log],
        range: BlockRange,
        headers: &[Header],
    ) -> Result<(), SourceError> {
        for log in logs {
            let (Some(number), Some(hash)) = (log.block_number, log.block_hash) else {
                return Err(inconsistent("log without a block"));
            };
            if log.removed {
                return Err(inconsistent(format!("removed log in block {number}")));
            }
            if number < range.from || number > range.to {
                return Err(inconsistent(format!(
                    "log of block {number} for range {range}"
                )));
            }
            if !self.is_covered(log) {
                return Err(inconsistent(format!(
                    "log in block {number} does not match the filter"
                )));
            }
            let header = headers
                .binary_search_by_key(&number, |header| header.number)
                .ok()
                .map(|index| &headers[index]);
            if header.is_some_and(|header| header.hash != hash) {
                return Err(inconsistent(format!(
                    "log and header disagree on the hash of block {number}"
                )));
            }
        }
        Ok(())
    }

    /// Adds the logs of blocks that the node wrongly reported as having none.
    async fn fill_gaps(&self, logs: &mut Vec<Log>, headers: &[Header]) -> Result<(), SourceError> {
        // One log of each block that has any.
        let seen: HashMap<_, _> = logs
            .iter()
            .filter_map(|log| Some((log.block_number?, log)))
            .collect();
        let is_uncovered = |header: &&Header| {
            seen.get(&header.number).is_some_and(|log| {
                let topics = &log.topics()[..1];
                !header.logs_bloom.contains_raw_log(log.address(), topics)
            })
        };
        if let Some(header) = headers.iter().find(is_uncovered) {
            // Some chains leave the filter empty, which would hide every gap.
            return Err(SourceError::Fatal(format!(
                "the bloom filter of block {} does not cover its logs; \
                 use `verify: receipts` or `verify: none` for this chain",
                header.number
            )));
        }
        let suspects = headers
            .iter()
            .filter(|header| !seen.contains_key(&header.number) && self.may_contain_logs(header));
        for (header, missing) in try_join_all(suspects.map(|header| async move {
            Ok::<_, SourceError>((header, self.logs_from_receipts(header).await?))
        }))
        .await?
        {
            if !missing.is_empty() {
                warn!(
                    block = header.number,
                    logs = missing.len(),
                    "node left out logs, recovered them from receipts"
                );
                counter!("indexer_recovered_logs_total").increment(missing.len() as u64);
                logs.extend(missing);
            }
        }
        Ok(())
    }

    /// Reads the matching logs of one block from its receipts, after proving
    /// that the receipts are complete.
    async fn logs_from_receipts(&self, header: &Header) -> Result<Vec<Log>, SourceError> {
        let number = header.number;
        let receipts = self
            .call(|| async {
                self.provider
                    .get_block_receipts(BlockId::hash(header.hash))
                    .await
            })
            .await
            .map_err(|error| match error {
                SourceError::Fatal(error) => SourceError::Fatal(format!(
                    "eth_getBlockReceipts failed, which `verify` needs: {error}"
                )),
                transient => transient,
            })?
            .ok_or_else(|| {
                SourceError::Transient(format!("node does not have receipts of block {number}"))
            })?;

        let hashed: Vec<_> = receipts
            .iter()
            .map(|receipt| receipt.inner.clone().into_primitives_receipt())
            .collect();
        if calculate_receipt_root(&hashed) != header.receipts_root {
            return Err(inconsistent(format!(
                "receipts of block {number} do not match its receipts root"
            )));
        }

        let logs: Vec<Log> = receipts
            .into_iter()
            .flat_map(|receipt| receipt.inner.into_logs())
            .collect();
        // The root covers contents and order but not these annotations.
        for (index, log) in logs.iter().enumerate() {
            if log.block_hash != Some(header.hash)
                || log.block_number != Some(number)
                || log.log_index != Some(index as u64)
            {
                return Err(inconsistent(format!(
                    "log {index} of block {number} is labelled as another log"
                )));
            }
        }
        Ok(logs.into_iter().filter(|log| self.is_wanted(log)).collect())
    }
}

#[async_trait]
impl Source for EvmSource {
    type Item = Log;

    async fn heads(&self) -> Result<Heads, SourceError> {
        let tag = match self.config.finality {
            Finality::Finalized => BlockNumberOrTag::Finalized,
            Finality::Safe => BlockNumberOrTag::Safe,
            Finality::Confirmations(0) => BlockNumberOrTag::Latest,
            Finality::Confirmations(depth) => {
                let latest = self.call(|| async { self.provider.get_block_number().await });
                let (latest, finalized) = tokio::try_join!(latest, self.finalized())?;
                return Ok(Heads {
                    head: latest.saturating_sub(depth),
                    hash: None,
                    finalized,
                });
            }
        };
        let (header, finalized) = if tag == BlockNumberOrTag::Finalized {
            let header = self.header(tag).await?;
            let number = header.number;
            (header, Some(number))
        } else {
            tokio::try_join!(self.header(tag), self.finalized())?
        };
        Ok(Heads {
            head: header.number,
            hash: Some(BlockHash(header.hash.0)),
            finalized,
        })
    }

    async fn block_hash(&self, number: u64) -> Result<BlockHash, SourceError> {
        let headers = self.headers(&[number]).await?;
        Ok(BlockHash(headers[0].hash.0))
    }

    async fn fetch(&self, range: BlockRange) -> Result<Chunk<Log>, SourceError> {
        let verification = self.config.verification;
        let single = range.from == range.to;
        // Two headers are enough to link chunks of finalized blocks.
        let numbers: Vec<u64> = if single || verification != Verification::None {
            (range.from..=range.to).collect()
        } else {
            vec![range.from, range.to]
        };

        let (headers, mut logs) = if verification == Verification::Receipts {
            let headers = self.headers(&numbers).await?;
            let logs = try_join_all(headers.iter().map(|header| self.logs_from_receipts(header)));
            let logs = logs.await?.concat();
            (headers, logs)
        } else if single {
            // Asking by hash ties the logs to this header, even during a reorg.
            let headers = self.headers(&numbers).await?;
            let filter = self.filter().at_block_hash(headers[0].hash);
            let logs = self.call(|| self.provider.get_logs(&filter)).await?;
            (headers, logs)
        } else {
            // The logs go first in the queue for permits: if the node refuses
            // the range, the headers still waiting are never requested.
            let (logs, headers) = tokio::try_join!(self.range_logs(range), self.headers(&numbers))?;
            (headers, logs)
        };
        self.check_logs(&logs, range, &headers)?;
        if verification == Verification::Bloom {
            self.fill_gaps(&mut logs, &headers).await?;
        }
        // Not earlier: any log shows that the node did not skip the block.
        logs.retain(|log| self.is_wanted(log));
        logs.sort_unstable_by_key(|log| (log.block_number, log.log_index));

        let (first, last) = (&headers[0], &headers[headers.len() - 1]);
        Ok(Chunk {
            range,
            parent_hash: BlockHash(first.parent_hash.0),
            last: BlockRef {
                number: last.number,
                hash: BlockHash(last.hash.0),
            },
            items: logs,
        })
    }
}

/// Behind a load balancer, one node can lag the one that gave the head.
fn missing(block: &impl std::fmt::Display) -> SourceError {
    SourceError::Transient(format!("node does not have block {block}"))
}

/// Another attempt may reach a healthy node.
fn inconsistent(problem: impl std::fmt::Display) -> SourceError {
    SourceError::Transient(format!("node returned inconsistent data: {problem}"))
}

/// Failed attempts of one request.
#[derive(Debug, Default)]
struct Retries {
    outages: u32,
    limits: u32,
}

#[derive(Debug)]
enum Failure {
    Timeout,
    Rpc(TransportError),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => write!(f, "no response within {REQUEST_TIMEOUT:?}"),
            Self::Rpc(error) => error.fmt(f),
        }
    }
}

impl Failure {
    /// Kind of failure, for metrics.
    fn label(&self) -> &'static str {
        if self.is_rate_limit() {
            "rate_limited"
        } else if self.is_outage() {
            "outage"
        } else {
            "refused"
        }
    }

    /// The same request may work later.
    fn is_transient(&self) -> bool {
        match self {
            Self::Rpc(RpcError::ErrorResp(payload)) => payload.is_retry_err(),
            Self::Rpc(RpcError::Transport(kind)) if kind.is_retry_err() => true,
            _ => self.is_outage(),
        }
    }

    fn is_rate_limit(&self) -> bool {
        self.is_transient() && !self.is_outage() && !self.is_unanswered()
    }

    /// The node could not be reached or is broken, whatever we ask for.
    fn is_outage(&self) -> bool {
        match self {
            Self::Timeout => true,
            // Connection failures arrive as `Custom`, which alloy does not retry.
            Self::Rpc(RpcError::Transport(TransportErrorKind::Custom(_))) => true,
            Self::Rpc(RpcError::Transport(kind)) => {
                matches!(status(kind), Some(408 | 500..=599))
            }
            // For example an HTML error page or a truncated body.
            Self::Rpc(RpcError::DeserError { .. } | RpcError::NullResp) => true,
            Self::Rpc(_) => false,
        }
    }

    /// A batch got no answer for some call. This is also how a single error
    /// without an id arrives, with which some nodes refuse a whole batch.
    fn is_unanswered(&self) -> bool {
        matches!(
            self,
            Self::Rpc(RpcError::Transport(
                TransportErrorKind::MissingBatchResponse(_)
            ))
        )
    }

    /// Whether a log request for fewer blocks could work. Providers word their
    /// limits in many ways, so every refusal counts unless it is clearly about
    /// something else. If that is wrong, a few more requests bring it down to
    /// one block, where the original error is reported.
    fn may_be_too_large(&self) -> bool {
        match self {
            // The node was still searching.
            Self::Timeout => true,
            Self::Rpc(RpcError::ErrorResp(payload)) => {
                // Some report too many results with the code for rate limits.
                let message = payload.message.to_lowercase();
                !payload.is_retry_err()
                    || ["results", "range", "response size", "too many logs"]
                        .iter()
                        .any(|phrase| message.contains(phrase))
            }
            Self::Rpc(RpcError::Transport(kind)) => {
                matches!(status(kind), Some(400 | 413 | 422 | 504))
            }
            Self::Rpc(_) => false,
        }
    }
}

fn status(error: &TransportErrorKind) -> Option<u16> {
    match error {
        TransportErrorKind::HttpError(error)
        | TransportErrorKind::HttpErrorWithRetryAfter { error, .. } => Some(error.status),
        _ => None,
    }
}

/// HTTP client errors quote the URL, which often contains an API key.
fn redact(message: &str, rpc_url: &str) -> String {
    message
        .replace(rpc_url, "<rpc_url>")
        .replace(rpc_url.trim_end_matches('/'), "<rpc_url>")
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
        task::{Context, Poll},
    };

    use alloy::{
        consensus::{Eip658Value, Receipt, ReceiptEnvelope},
        primitives::LogData,
        providers::mock::{Asserter, MockTransport},
        rpc::{
            client::RpcClient,
            json_rpc::{ErrorPayload, RequestPacket, ResponsePacket},
            types::TransactionReceipt,
        },
        transports::TransportFut,
    };
    use serde_json::{Value, json};
    use tower::Service;

    use super::*;
    const CONTRACT: Address = Address::repeat_byte(9);
    const TOPIC: B256 = B256::repeat_byte(8);
    const RANGE: BlockRange = BlockRange { from: 10, to: 12 };

    /// A node with blocks 5 to 20. Block `n` has `n % 3` transfers, each in its
    /// own transaction after a log of another contract.
    #[derive(Clone)]
    struct Node(Arc<Mutex<State>>);

    struct State {
        blocks: BTreeMap<u64, (Block, Vec<TransactionReceipt>)>,
        /// Applied to every `eth_getLogs` response.
        tamper_logs: fn(&mut Vec<Log>),
        /// Applied to every `eth_getBlockReceipts` response.
        tamper_receipts: fn(&mut Vec<TransactionReceipt>),
        methods: Vec<String>,
        /// Calls in each HTTP request.
        batches: Vec<usize>,
        max_batch: usize,
        max_range: u64,
        /// Fails this many of the next HTTP requests as overloaded.
        outage: usize,
        /// Refuses this many of the next HTTP requests because of a rate limit.
        limited: usize,
    }

    fn hash(number: u64) -> B256 {
        B256::left_padding_from(&number.to_be_bytes())
    }

    fn block(number: u64) -> (Block, Vec<TransactionReceipt>) {
        let log = |index: u64, address| Log {
            inner: alloy::primitives::Log {
                address,
                data: LogData::new_unchecked(vec![TOPIC], vec![1].into()),
            },
            block_hash: Some(hash(number)),
            block_number: Some(number),
            transaction_hash: Some(B256::repeat_byte(index as u8 / 2)),
            log_index: Some(index),
            ..Log::default()
        };
        let receipts: Vec<_> = (0..number % 3)
            .map(|index| TransactionReceipt {
                inner: ReceiptEnvelope::Eip1559(
                    Receipt {
                        status: Eip658Value::Eip658(true),
                        cumulative_gas_used: 21_000 * (index + 1),
                        logs: vec![log(2 * index, Address::ZERO), log(2 * index + 1, CONTRACT)],
                    }
                    .with_bloom(),
                ),
                transaction_hash: B256::repeat_byte(index as u8),
                transaction_index: Some(index),
                block_hash: Some(hash(number)),
                block_number: Some(number),
                gas_used: 21_000,
                effective_gas_price: 1,
                blob_gas_used: None,
                blob_gas_price: None,
                from: Address::ZERO,
                to: Some(CONTRACT),
                contract_address: None,
            })
            .collect();
        let hashed: Vec<_> = receipts
            .iter()
            .map(|receipt| receipt.inner.clone().into_primitives_receipt())
            .collect();

        let mut block: Block = Block::default();
        block.header.hash = hash(number);
        block.header.inner.number = number;
        block.header.inner.parent_hash = hash(number - 1);
        block.header.inner.receipts_root = calculate_receipt_root(&hashed);
        block.header.inner.logs_bloom = receipts.iter().fold(Bloom::ZERO, |bloom, receipt| {
            bloom | *receipt.inner.logs_bloom()
        });
        (block, receipts)
    }

    impl Node {
        fn new() -> Self {
            Self(Arc::new(Mutex::new(State {
                blocks: (5..=20).map(|number| (number, block(number))).collect(),
                tamper_logs: |_| {},
                tamper_receipts: |_| {},
                methods: vec![],
                batches: vec![],
                max_batch: usize::MAX,
                max_range: u64::MAX,
                outage: 0,
                limited: 0,
            })))
        }

        fn edit(&self, edit: impl FnOnce(&mut State)) -> &Self {
            edit(&mut self.0.lock().unwrap());
            self
        }

        fn calls(&self, method: &str) -> usize {
            let state = self.0.lock().unwrap();
            state.methods.iter().filter(|call| *call == method).count()
        }

        fn requests(&self) -> usize {
            self.0.lock().unwrap().methods.len()
        }

        fn source(&self, finality: Finality, verification: Verification) -> EvmSource {
            self.source_of(&[(CONTRACT, TOPIC)], finality, verification)
        }

        fn source_of(
            &self,
            events: &[(Address, B256)],
            finality: Finality,
            verification: Verification,
        ) -> EvmSource {
            let events = events.iter();
            let client = RpcClient::new(self.clone(), true);
            let provider = ProviderBuilder::new().connect_client(client).erased();
            let config = EvmSourceConfig {
                rpc_url: "https://rpc.example".into(),
                chain_id: 1,
                events: events
                    .map(|&(contract, topic)| EventFilter { contract, topic })
                    .collect(),
                finality,
                verification,
                max_concurrent_requests: 2,
                max_header_batch: 100,
            };
            EvmSource::new(provider, config).unwrap()
        }

        fn respond(&self, method: &str, params: &Value) -> Result<Value, &'static str> {
            let mut state = self.0.lock().unwrap();
            state.methods.push(method.into());
            let number = |value: &Value| {
                let digits = value.as_str().unwrap().trim_start_matches("0x");
                u64::from_str_radix(digits, 16).unwrap()
            };
            Ok(match method {
                "eth_blockNumber" => json!("0x14"),
                "eth_getBlockByNumber" => {
                    let number = match params[0].as_str().unwrap() {
                        "finalized" => 12,
                        "safe" => 15,
                        "latest" => 20,
                        _ => number(&params[0]),
                    };
                    json!(state.blocks.get(&number).map(|(block, _)| block))
                }
                "eth_getLogs" => {
                    let filter = &params[0];
                    let by_hash = filter["blockHash"].as_str();
                    if by_hash.is_none()
                        && number(&filter["toBlock"]) - number(&filter["fromBlock"])
                            >= state.max_range
                    {
                        return Err("ranges over 2 blocks are not supported on free plan");
                    }
                    let mut logs: Vec<Log> = state
                        .blocks
                        .iter()
                        .filter(|(n, (block, _))| match by_hash {
                            Some(hash) => block.header.hash.to_string() == hash,
                            None => (number(&filter["fromBlock"])..=number(&filter["toBlock"]))
                                .contains(n),
                        })
                        .flat_map(|(_, (_, receipts))| receipts)
                        .flat_map(|receipt| receipt.inner.logs().to_vec())
                        .filter(|log| {
                            let is_listed = |list: &Value, value: Value| match list {
                                Value::Array(list) => list.contains(&value),
                                one => *one == value,
                            };
                            is_listed(&filter["address"], json!(log.address()))
                                && is_listed(&filter["topics"][0], json!(log.topic0()))
                        })
                        .rev()
                        .collect();
                    (state.tamper_logs)(&mut logs);
                    json!(logs)
                }
                "eth_getBlockReceipts" => {
                    let hash = params[0]["blockHash"].as_str().or(params[0].as_str());
                    let mut receipts = state
                        .blocks
                        .values()
                        .find(|(block, _)| Some(&*block.header.hash.to_string()) == hash)
                        .map(|(_, receipts)| receipts.clone())
                        .unwrap();
                    (state.tamper_receipts)(&mut receipts);
                    json!(receipts)
                }
                _ => panic!("unexpected {method}"),
            })
        }
    }

    impl Service<RequestPacket> for Node {
        type Response = ResponsePacket;
        type Error = TransportError;
        type Future = TransportFut<'static>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, packet: RequestPacket) -> Self::Future {
            let requests = packet.requests();
            {
                let mut state = self.0.lock().unwrap();
                state.batches.push(requests.len());
                if state.outage > 0 {
                    state.outage -= 1;
                    let error = TransportErrorKind::http_error(502, String::new());
                    return Box::pin(async { Err(error) });
                }
                if state.limited > 0 {
                    state.limited -= 1;
                    let error = TransportErrorKind::http_error(429, String::new());
                    return Box::pin(async { Err(error) });
                }
                if requests.len() > state.max_batch {
                    let refusal = r#"{"id":null,"error":{"code":-32044,"message":"too many"}}"#;
                    let refusal = serde_json::from_str(refusal).unwrap();
                    return Box::pin(async { Ok(refusal) });
                }
            }
            let asserter = Asserter::new();
            for request in requests {
                let params = request
                    .params()
                    .map_or(Value::Null, |raw| serde_json::from_str(raw.get()).unwrap());
                match self.respond(request.method(), &params) {
                    Ok(result) => asserter.push_success(&result),
                    Err(message) => asserter.push_failure_msg(message),
                }
            }
            MockTransport::new(asserter).call(packet)
        }
    }

    fn positions(chunk: &Chunk<Log>) -> Vec<(u64, u64)> {
        let position = |log: &Log| (log.block_number.unwrap(), log.log_index.unwrap());
        chunk.items.iter().map(position).collect()
    }

    const MODES: [Verification; 3] = [
        Verification::None,
        Verification::Bloom,
        Verification::Receipts,
    ];
    /// Transfers in blocks 10 to 12.
    const COMPLETE: [(u64, u64); 3] = [(10, 1), (11, 1), (11, 3)];

    #[tokio::test]
    async fn every_mode_returns_the_same_linked_and_sorted_chunk() {
        for mode in MODES {
            let node = Node::new();
            let source = node.source(Finality::Finalized, mode);
            let chunk = source.fetch(RANGE).await.unwrap();
            assert_eq!(chunk.range, RANGE);
            assert_eq!(chunk.parent_hash, BlockHash(hash(9).0));
            assert_eq!(chunk.last.number, 12);
            assert_eq!(chunk.last.hash, BlockHash(hash(12).0));
            assert_eq!(positions(&chunk), COMPLETE, "{mode:?}");
        }
    }

    #[tokio::test]
    async fn events_are_only_taken_from_the_contracts_they_are_wanted_from() {
        const OTHER: B256 = B256::repeat_byte(7);
        // The node also returns `TOPIC` from the first contract.
        let mixed = [(Address::ZERO, OTHER), (CONTRACT, TOPIC)];
        for finality in [Finality::Finalized, Finality::Confirmations(0)] {
            for mode in MODES {
                let node = Node::new();
                let source = node.source_of(&mixed, finality, mode);
                let chunk = source.fetch(RANGE).await.unwrap();
                assert_eq!(positions(&chunk), COMPLETE, "{mode:?}");
                let single = BlockRange { from: 11, to: 11 };
                let chunk = source.fetch(single).await.unwrap();
                assert_eq!(positions(&chunk), COMPLETE[1..], "{mode:?}");
            }
        }

        let node = Node::new();
        let both = [(Address::ZERO, TOPIC), (CONTRACT, TOPIC)];
        let source = node.source_of(&both, Finality::Finalized, Verification::Bloom);
        node.edit(|state| {
            state.tamper_logs = |logs| logs.retain(|log| log.block_number != Some(11))
        });
        let chunk = source.fetch(RANGE).await.unwrap();
        let expected = [(10, 0), (10, 1), (11, 0), (11, 1), (11, 2), (11, 3)];
        assert_eq!(positions(&chunk), expected);
    }

    #[tokio::test]
    async fn unwanted_logs_prove_that_a_block_was_not_skipped() {
        const OTHER: B256 = B256::repeat_byte(7);
        // Nothing matches, but the node returns logs that show it has the blocks.
        let events = [(CONTRACT, OTHER), (Address::repeat_byte(6), TOPIC)];
        let node = Node::new();
        let source = node.source_of(&events, Finality::Finalized, Verification::Bloom);
        // Filters full of collisions, as on a busy chain.
        node.edit(|state| {
            for (block, _) in state.blocks.values_mut() {
                block.header.inner.logs_bloom = Bloom::repeat_byte(0xff);
            }
        });
        let chunk = source.fetch(RANGE).await.unwrap();
        assert_eq!(positions(&chunk), []);
        // Only block 12 has no logs at all.
        assert_eq!(node.calls("eth_getBlockReceipts"), 1);
    }

    #[test]
    #[should_panic(expected = "there is no event to index")]
    fn a_source_without_events_is_refused() {
        Node::new().source_of(&[], Finality::Finalized, Verification::None);
    }

    #[tokio::test]
    async fn modes_cost_what_they_promise() {
        for (mode, headers, logs, receipts) in [
            (Verification::None, 2, 1, 0),
            (Verification::Bloom, 3, 1, 0),
            (Verification::Receipts, 3, 0, 3),
        ] {
            let node = Node::new();
            node.source(Finality::Finalized, mode)
                .fetch(RANGE)
                .await
                .unwrap();
            assert_eq!(node.calls("eth_getBlockByNumber"), headers, "{mode:?}");
            assert_eq!(node.calls("eth_getLogs"), logs, "{mode:?}");
            assert_eq!(node.calls("eth_getBlockReceipts"), receipts, "{mode:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn headers_are_batched_and_batches_shrink_to_the_limit() {
        let range = BlockRange { from: 6, to: 20 };
        for (limit, most) in [(usize::MAX, 2), (4, 10), (1, 20)] {
            let node = Node::new();
            node.edit(|state| state.max_batch = limit);
            let source = node.source(Finality::Finalized, Verification::Bloom);
            let started = tokio::time::Instant::now();
            let chunk = source.fetch(range).await.unwrap();
            assert_eq!(chunk.last.number, 20);
            // A refusal is not a rate limit, so there is nothing to wait for.
            assert_eq!(started.elapsed(), Duration::ZERO);
            // One of the requests is for the logs.
            let used = node.0.lock().unwrap().batches.len();
            assert!(used <= most, "{used} requests with batches up to {limit}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn short_outages_are_ridden_out_without_shrinking_batches() {
        let node = Node::new();
        let source = node.source(Finality::Finalized, Verification::Bloom);
        let before = source.batch.get();
        node.edit(|state| state.outage = 2);
        source.fetch(BlockRange { from: 6, to: 12 }).await.unwrap();
        assert_eq!(source.batch.get(), before);

        node.edit(|state| state.outage = 100);
        let error = source.fetch(RANGE).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limits_repeat_only_the_refused_requests() {
        for mode in MODES {
            let node = Node::new();
            let source = node.source(Finality::Finalized, mode);
            node.edit(|state| state.limited = 15);
            let chunk = source.fetch(RANGE).await.unwrap();
            assert_eq!(positions(&chunk), COMPLETE);
            // 15 refusals, and no more than the usual 6 requests otherwise.
            let used = node.0.lock().unwrap().batches.len();
            assert!(used <= 15 + 6, "{used} requests for {mode:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn endless_rate_limits_are_reported_eventually() {
        let node = Node::new();
        let source = node.source(Finality::Finalized, Verification::Bloom);
        node.edit(|state| state.limited = usize::MAX);
        let error = source.fetch(RANGE).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
    }

    #[tokio::test]
    async fn refused_ranges_are_reported_as_too_large() {
        let node = Node::new();
        node.edit(|state| state.max_range = 2);
        for mode in [Verification::None, Verification::Bloom] {
            let source = node.source(Finality::Finalized, mode);
            let error = source.fetch(RANGE).await.unwrap_err();
            assert!(matches!(error, SourceError::RangeTooLarge(_)), "{error}");
            source.fetch(BlockRange { from: 10, to: 11 }).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_refused_range_does_not_waste_header_requests() {
        let node = Node::new();
        node.edit(|state| {
            state.max_range = 2;
            state.max_batch = 1;
        });
        let source = node.source(Finality::Finalized, Verification::Bloom);
        source.batch.failed(2);
        let range = BlockRange { from: 6, to: 20 };
        source.fetch(range).await.unwrap_err();
        // At most the other of the two concurrent requests.
        assert!(node.calls("eth_getBlockByNumber") <= 2);
    }

    #[tokio::test]
    async fn blocks_left_out_by_the_node_are_recovered() {
        let node = Node::new();
        node.edit(|state| {
            state.tamper_logs = |logs| logs.retain(|log| log.block_number != Some(11))
        });
        let fetch = |mode| {
            let source = node.source(Finality::Finalized, mode);
            async move { positions(&source.fetch(RANGE).await.unwrap()) }
        };
        assert_eq!(fetch(Verification::None).await, [(10, 1)]);
        assert_eq!(fetch(Verification::Bloom).await, COMPLETE);
        assert_eq!(fetch(Verification::Receipts).await, COMPLETE);
    }

    #[tokio::test]
    async fn incomplete_or_relabelled_receipts_are_rejected() {
        let relabel: fn(&mut Vec<TransactionReceipt>) = |receipts| {
            if let Some(receipt) = receipts.first_mut() {
                let ReceiptEnvelope::Eip1559(inner) = &mut receipt.inner else {
                    unreachable!()
                };
                inner.receipt.logs[1].log_index = Some(7);
            }
        };
        let drop_one: fn(&mut Vec<TransactionReceipt>) = |receipts| {
            receipts.pop();
        };
        for (tamper, reason) in [(drop_one, "receipts root"), (relabel, "labelled")] {
            for mode in [Verification::Bloom, Verification::Receipts] {
                let node = Node::new();
                node.edit(|state| {
                    state.tamper_logs = Vec::clear;
                    state.tamper_receipts = tamper;
                });
                let source = node.source(Finality::Finalized, mode);
                let error = source.fetch(RANGE).await.unwrap_err();
                assert!(matches!(error, SourceError::Transient(_)));
                assert!(error.to_string().contains(reason), "{error}");
            }
        }
    }

    #[tokio::test]
    async fn chains_without_bloom_filters_are_reported() {
        let node = Node::new();
        node.edit(|state| {
            for (block, _) in state.blocks.values_mut() {
                block.header.inner.logs_bloom = Bloom::ZERO;
            }
        });
        let source = node.source(Finality::Finalized, Verification::Bloom);
        let error = source.fetch(RANGE).await.unwrap_err();
        assert!(matches!(error, SourceError::Fatal(_)), "{error}");
    }

    #[tokio::test]
    async fn headers_of_different_forks_are_rejected() {
        let node = Node::new();
        node.edit(|state| {
            let (block, _) = state.blocks.get_mut(&11).unwrap();
            block.header.inner.parent_hash = B256::repeat_byte(0xff);
        });
        let source = node.source(Finality::Finalized, Verification::Bloom);
        let error = source.fetch(RANGE).await.unwrap_err().to_string();
        assert!(error.contains("different forks"), "{error}");
    }

    #[tokio::test]
    async fn unusable_logs_are_rejected() {
        let tampers: [fn(&mut Vec<Log>); 4] = [
            |logs| logs[0].block_hash = Some(B256::repeat_byte(0xff)),
            |logs| logs[0].removed = true,
            |logs| logs[0].inner.address = Address::ZERO,
            |logs| logs[0].block_number = Some(13),
        ];
        for tamper in tampers {
            let node = Node::new();
            node.edit(|state| state.tamper_logs = tamper);
            // Block 11 is last, so even the cheapest mode knows its header.
            let source = node.source(Finality::Finalized, Verification::None);
            let range = BlockRange { from: 10, to: 11 };
            let error = source.fetch(range).await.unwrap_err();
            assert!(matches!(error, SourceError::Transient(_)), "{error}");
        }
    }

    #[tokio::test]
    async fn missing_blocks_are_transient() {
        let source = Node::new().source(Finality::Finalized, Verification::None);
        for error in [
            source.fetch(BlockRange { from: 20, to: 21 }).await.err(),
            source.block_hash(21).await.err(),
        ] {
            assert!(matches!(error, Some(SourceError::Transient(_))));
        }
        assert_eq!(source.block_hash(20).await.unwrap().0, hash(20).0);
    }

    #[tokio::test]
    async fn heads_follow_finality() {
        for (finality, head, has_hash) in [
            (Finality::Finalized, 12, true),
            (Finality::Safe, 15, true),
            (Finality::Confirmations(0), 20, true),
            (Finality::Confirmations(3), 17, false),
            (Finality::Confirmations(99), 0, false),
        ] {
            let node = Node::new();
            let source = node.source(finality, Verification::None);
            let expected = Heads {
                head,
                hash: has_hash.then(|| BlockHash(hash(head).0)),
                finalized: Some(12),
            };
            assert_eq!(source.heads().await.unwrap(), expected);
            // From then on, one request is enough.
            let before = node.requests();
            assert_eq!(source.heads().await.unwrap(), expected);
            assert_eq!(node.requests() - before, 1, "{finality:?}");
        }
    }

    fn payload(code: i64, message: &'static str) -> Failure {
        Failure::Rpc(RpcError::ErrorResp(ErrorPayload {
            code,
            message: message.into(),
            data: None,
        }))
    }

    /// Responses of public endpoints, recorded in December 2026.
    #[test]
    fn real_refusals_are_recognized() {
        for (code, message) in [
            (35, "ranges over 100 blocks are not supported on free plan"),
            (-32602, "eth_getLogs is limited to 0 - 50 blocks range"),
            (
                -32602,
                "query returns too many logs, narrow your filter: 20000",
            ),
            // This code usually stands for a rate limit.
            (
                -32005,
                "query returned more than 10000 results. Try with this block range [0x1, 0x2].",
            ),
        ] {
            assert!(payload(code, message).may_be_too_large(), "{message}");
        }
        for message in [
            "Rate limit exceeded. To obtain higher limits, please request a personal token",
            "Rate limit exceeded on Nodies public endpoints. For higher limits, create a free account",
        ] {
            let failure = payload(-32005, message);
            assert!(
                failure.is_transient() && !failure.may_be_too_large(),
                "{message}"
            );
            assert!(!failure.is_outage(), "{message}");
        }
        for (code, message) in [
            (
                31,
                "Batch of more than 3 requests are not allowed on free plan",
            ),
            (-32044, "Too many requests in a batch. Max allowed: 10"),
        ] {
            assert!(!payload(code, message).is_outage(), "{message}");
        }
    }

    #[test]
    fn http_errors_are_classified_and_hide_the_url() {
        for (code, transient, outage, too_large) in [
            (400, false, false, true),
            (401, false, false, false),
            (413, false, false, true),
            (429, true, false, false),
            (502, true, true, false),
            (504, true, true, true),
        ] {
            let failure = Failure::Rpc(TransportErrorKind::http_error(code, String::new()));
            assert_eq!(failure.is_transient(), transient, "{code}");
            assert_eq!(failure.is_outage(), outage, "{code}");
            assert_eq!(failure.may_be_too_large(), too_large, "{code}");
        }

        let source = Node::new().source(Finality::Finalized, Verification::None);
        let url = &source.config.rpc_url;
        let error = TransportErrorKind::custom_str(&format!("sending request for url ({url})"));
        let SourceError::Transient(message) = source.describe(&Failure::Rpc(error)) else {
            panic!("connection errors must be retried");
        };
        assert_eq!(message, "sending request for url (<rpc_url>)");
    }
}
