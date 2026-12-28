use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Mutex, atomic::Ordering::Relaxed},
    time::Duration,
};

use alloy::{
    consensus::{TxType, proofs::calculate_receipt_root},
    eips::{BlockId, BlockNumberOrTag},
    primitives::{Address, B256, Bloom, U64},
    providers::{DynProvider, Provider, ProviderBuilder},
    rpc::{
        client::BatchRequest,
        types::{Block, Filter, Header, Log, TransactionReceipt},
    },
    transports::http::reqwest::Url,
};
use async_trait::async_trait;
use futures::future::try_join_all;
use indexer_core::{BlockHash, BlockRange, BlockRef, Chunk, Heads, Source, SourceError};
use metrics::counter;
use serde::Deserialize;
use serde_json::value::RawValue;
use tracing::{debug, warn};

use crate::{
    endpoints::{Endpoint, Endpoints, Limits, Retries, Slot},
    failure::Failure,
};

/// Rate limits in a row after which a batch is assumed to be too large.
const LIMITS_PER_BATCH: u32 = 4;
/// Contracts per call for nodes that do not take all of them at once. Some
/// public ones allow no more than this.
const FEW_CONTRACTS: usize = 10;
/// Finality advances every few minutes, and an older block is still final.
const FINALIZED_MAX_AGE: Duration = Duration::from_secs(60);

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
    /// The first one is used as long as it keeps up. The others help out when
    /// it is busy, limits the rate, or is down.
    pub rpc_urls: Vec<String>,
    /// Checked against the nodes, so a wrong URL cannot mix chains.
    pub chain_id: u64,
    pub events: Vec<EventFilter>,
    pub finality: Finality,
    pub verification: Verification,
    /// For each URL.
    pub max_concurrent_requests: usize,
    /// Headers per HTTP request; lowered automatically if the node refuses it.
    /// 1 turns batching off.
    pub max_header_batch: u64,
}

/// Reads the logs of some events.
pub struct EvmSource {
    pub(crate) endpoints: Endpoints,
    events: HashSet<EventFilter>,
    contracts: HashSet<Address>,
    topics: HashSet<B256>,
    /// What each event alone adds to a block's bloom filter, by contract.
    blooms: Vec<(Address, Bloom)>,
    /// Roughly the number of blocks in which each contract had logs so far.
    activity: Mutex<HashMap<Address, u64>>,
    config: EvmSourceConfig,
}

struct Answer {
    logs: Vec<Log>,
    /// Contracts that were asked for together. Behind a gateway, each of these
    /// calls can reach another node.
    calls: Vec<Vec<Address>>,
}

impl EvmSource {
    pub async fn connect(config: EvmSourceConfig) -> Result<Self, SourceError> {
        // The parse error is dropped on purpose: URLs often contain API keys.
        let connect = |url: &String| {
            let url: Url = url
                .parse()
                .map_err(|_| SourceError::Fatal("rpc_url is not a valid URL".into()))?;
            let provider = ProviderBuilder::new().connect_http(url.clone()).erased();
            Ok((url, provider))
        };
        let providers = config.rpc_urls.iter().map(connect);
        let source = Self::new(providers.collect::<Result<_, _>>()?, config)?;
        source.endpoints.check().await?;
        Ok(source)
    }

    fn new(
        providers: Vec<(Url, DynProvider)>,
        config: EvmSourceConfig,
    ) -> Result<Self, SourceError> {
        // An empty filter would match every log of the chain.
        if config.events.is_empty() {
            return Err(SourceError::Fatal("there is no event to index".into()));
        }
        let events: HashSet<_> = config.events.iter().copied().collect();
        let bloom = |event: &EventFilter| {
            let mut bloom = Bloom::ZERO;
            bloom.accrue_raw_log(event.contract, &[event.topic]);
            (event.contract, bloom)
        };
        let limits = Limits {
            concurrent_requests: config.max_concurrent_requests,
            header_batch: config.max_header_batch,
        };
        Ok(Self {
            endpoints: Endpoints::new(providers, config.chain_id, limits)?,
            contracts: events.iter().map(|event| event.contract).collect(),
            topics: events.iter().map(|event| event.topic).collect(),
            blooms: events.iter().map(bloom).collect(),
            activity: Mutex::default(),
            events,
            config,
        })
    }

    async fn header(&self, block: BlockNumberOrTag) -> Result<Header, SourceError> {
        let find = |provider: DynProvider| async move {
            let found = provider.get_block_by_number(block).await?;
            found.ok_or_else(|| Failure::Missing(format!("block {block}")))
        };
        Ok(self.endpoints.call(find).await?.header)
    }

    /// Fetches headers in order and checks that adjacent ones are linked.
    async fn headers(&self, numbers: &[u64]) -> Result<Vec<Header>, SourceError> {
        let batches = numbers.chunks(self.endpoints.max_batch() as usize);
        let headers = try_join_all(batches.map(|numbers| self.split_batch(numbers)))
            .await?
            .concat();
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

    /// Fetches headers in one HTTP request, or in several if the endpoint does
    /// not take a batch of that size.
    async fn split_batch(&self, numbers: &[u64]) -> Result<Vec<Header>, SourceError> {
        let mut headers = Vec::with_capacity(numbers.len());
        let mut retries = Retries::default();
        while headers.len() < numbers.len() {
            let slot = self.endpoints.slot(&retries, 1).await;
            let endpoint = slot.endpoint;
            let rest = &numbers[headers.len()..];
            let numbers = &rest[..rest.len().min(endpoint.batch.get() as usize)];
            let request = get_blocks(endpoint, numbers);
            match self.endpoints.attempt(slot, request).await {
                Ok(blocks) => {
                    headers.extend(blocks.into_iter().map(|block| block.header));
                    endpoint.batch.succeeded(numbers.len() as u64);
                    retries = Retries::default();
                }
                Err(failure)
                    if numbers.len() > 1
                        && (failure.is_refusal()
                            || failure.is_rate_limit()
                                && retries.limits + 1 >= LIMITS_PER_BATCH) =>
                {
                    debug!(
                        size = numbers.len(),
                        error = self.endpoints.message(&failure),
                        "header batch failed, using smaller ones"
                    );
                    endpoint.batch.failed(numbers.len() as u64);
                    retries = Retries::default();
                }
                Err(failure)
                    if self
                        .endpoints
                        .should_retry(&mut retries, endpoint, &failure) => {}
                Err(failure) => return Err(self.endpoints.error(&retries, &failure)),
            }
        }
        Ok(headers)
    }

    /// Sends `request` to one endpoint after another until one takes this many
    /// blocks.
    async fn for_blocks<'a, T, F>(
        &'a self,
        blocks: u64,
        request: impl Fn(Slot<'a>) -> F,
    ) -> Result<T, SourceError>
    where
        F: Future<Output = Result<T, Failure>>,
    {
        let mut retries = Retries::default();
        let mut too_large = None;
        loop {
            let slot = self.endpoints.slot(&retries, blocks).await;
            let endpoint = slot.endpoint;
            let failure = match request(slot).await {
                Ok(response) => {
                    endpoint.took(blocks);
                    return Ok(response);
                }
                Err(failure) => failure,
            };
            let may_retry = if blocks > 1 && failure.may_be_too_large() {
                // Others may just answer, so a timeout says little.
                if !failure.is_outage() {
                    endpoint.refused(blocks);
                }
                too_large = Some(self.endpoints.message(&failure));
                self.endpoints.exclude(&mut retries, endpoint, blocks)
            } else {
                self.endpoints
                    .should_retry(&mut retries, endpoint, &failure)
            };
            if !may_retry {
                // Splitting may help one endpoint, however the others failed.
                return Err(too_large.map_or_else(
                    || self.endpoints.error(&retries, &failure),
                    SourceError::RangeTooLarge,
                ));
            }
        }
    }

    /// Fetches the logs of several blocks with one request.
    async fn range_logs(&self, range: BlockRange) -> Result<Answer, SourceError> {
        let filter = self.filter().from_block(range.from).to_block(range.to);
        self.logs(&filter, range.to - range.from + 1).await
    }

    async fn logs(&self, filter: &Filter, blocks: u64) -> Result<Answer, SourceError> {
        self.for_blocks(blocks, |slot| {
            let request = self.get_logs(slot.endpoint, filter);
            self.endpoints.attempt(slot, request)
        })
        .await
    }

    /// Asks an endpoint for all contracts at once, unless it does not take that.
    async fn get_logs(&self, endpoint: &Endpoint, filter: &Filter) -> Result<Answer, Failure> {
        let has_many = self.contracts.len() > FEW_CONTRACTS;
        if !has_many || !endpoint.few_contracts.load(Relaxed) {
            let failure = match endpoint.provider.get_logs(filter).await {
                Ok(logs) => {
                    let calls = vec![self.contracts.iter().copied().collect()];
                    return Ok(Answer { logs, calls });
                }
                Err(error) => Failure::Rpc(error),
            };
            // If it is about something else, the next request fails as well.
            if !has_many || !failure.may_be_too_many_contracts() {
                return Err(failure);
            }
        }
        let answer = self.get_grouped_logs(&endpoint.provider, filter).await?;
        endpoint.few_contracts.store(true, Relaxed);
        Ok(answer)
    }

    /// Asks for a few contracts per call, but with one HTTP request.
    async fn get_grouped_logs(
        &self,
        provider: &DynProvider,
        filter: &Filter,
    ) -> Result<Answer, Failure> {
        let calls = self.groups();
        let mut batch = BatchRequest::new(provider.client());
        let answers = calls
            .iter()
            .map(|contracts| {
                let filter = filter.clone().address(contracts.clone());
                batch.add_call("eth_getLogs", &(filter,))
            })
            .collect::<Result<Vec<_>, _>>()?;
        batch.send().await?;
        let logs: Vec<Vec<Log>> = try_join_all(answers).await?;
        let logs = logs.concat();
        Ok(Answer { logs, calls })
    }

    /// Deals the contracts out so that the busy ones are in different groups.
    /// Then few groups have no logs in a block, which is a reason to fetch its
    /// receipts.
    fn groups(&self) -> Vec<Vec<Address>> {
        let mut contracts: Vec<_> = self.contracts.iter().copied().collect();
        {
            let activity = self.activity.lock().unwrap();
            contracts.sort_by_key(|contract| (Reverse(activity.get(contract)), *contract));
        }
        let count = contracts.len().div_ceil(FEW_CONTRACTS);
        let group = |first| contracts.iter().skip(first).step_by(count).copied();
        (0..count).map(|first| group(first).collect()).collect()
    }

    /// Fetches the logs of some blocks and the first and last header, all from
    /// the same endpoint. If it did not have the blocks, it could say that there
    /// are no logs, and headers from elsewhere would hide that.
    async fn unverified(&self, range: BlockRange) -> Result<(Vec<Header>, Answer), SourceError> {
        let filter = &self.filter();
        self.for_blocks(range.to - range.from + 1, |slot| async move {
            let endpoint = slot.endpoint;
            let header = |slot, number| async move {
                let numbers = [number];
                let request = get_blocks(endpoint, &numbers);
                let mut blocks = self.endpoints.attempt(slot, request).await?;
                Ok::<_, Failure>(blocks.remove(0).header)
            };
            if range.from == range.to {
                let header = header(slot, range.from).await?;
                // Asking by hash ties the logs to this header, even during a reorg.
                let filter = filter.clone().at_block_hash(header.hash);
                let logs = self.get_logs(endpoint, &filter);
                let logs = self.endpoints.attempt(endpoint.slot().await, logs).await?;
                return Ok((vec![header], logs));
            }
            let filter = filter.clone().from_block(range.from).to_block(range.to);
            let logs = self.get_logs(endpoint, &filter);
            let logs = self.endpoints.attempt(slot, logs);
            let first = async { header(endpoint.slot().await, range.from).await };
            let last = async { header(endpoint.slot().await, range.to).await };
            let (logs, first, last) = tokio::try_join!(logs, first, last)?;
            Ok((vec![first, last], logs))
        })
        .await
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

    /// Whether the header's bloom filter allows for a wanted log of these
    /// contracts. It can be wrong when it says yes, never when it says no.
    fn may_contain_logs(&self, header: &Header, contracts: &HashSet<Address>) -> bool {
        self.blooms.iter().any(|(contract, bloom)| {
            contracts.contains(contract) && header.logs_bloom.contains(bloom)
        })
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

    /// Adds the logs of blocks for which a call wrongly returned none.
    async fn fill_gaps(
        &self,
        logs: &mut Vec<Log>,
        calls: &[Vec<Address>],
        headers: &[Header],
    ) -> Result<(), SourceError> {
        // One log of each contract in each block.
        let seen: HashMap<_, _> = logs
            .iter()
            .filter_map(|log| Some(((log.block_number?, log.address()), log)))
            .collect();
        {
            let mut activity = self.activity.lock().unwrap();
            for (_, contract) in seen.keys() {
                *activity.entry(*contract).or_default() += 1;
            }
        }
        let is_uncovered = |header: &&Header| {
            let mut contracts = self.contracts.iter();
            let log = contracts.find_map(|contract| seen.get(&(header.number, *contract)));
            log.is_some_and(|log| {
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
        let suspects = headers.iter().filter_map(|header| {
            let has_logs = |contract: &Address| seen.contains_key(&(header.number, *contract));
            let silent = calls.iter().filter(|call| !call.iter().any(has_logs));
            let silent: HashSet<_> = silent.flatten().copied().collect();
            self.may_contain_logs(header, &silent)
                .then_some((header, silent))
        });
        for (header, missing) in try_join_all(suspects.map(|(header, silent)| async move {
            let mut missing = self.logs_from_receipts(header).await?;
            missing.retain(|log| silent.contains(&log.address()));
            Ok::<_, SourceError>((header, missing))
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

    /// Some chains have transactions of their own, and only they know how their
    /// receipts are hashed. The bloom filter still covers every log.
    fn logs_from_foreign_receipts(
        &self,
        header: &Header,
        receipts: &str,
        error: serde_json::Error,
    ) -> Result<Vec<Log>, SourceError> {
        #[derive(Deserialize)]
        struct Receipt {
            #[serde(rename = "type")]
            kind: Option<U64>,
            logs: Vec<Log>,
        }
        let number = header.number;
        let broken = |error| inconsistent(format!("receipts of block {number}: {error}"));
        let receipts: Vec<Receipt> = serde_json::from_str(receipts).map_err(broken)?;
        let is_foreign = |receipt: &Receipt| {
            let kind = receipt.kind.map(TxType::try_from);
            kind.is_some_and(|kind| kind.is_err())
        };
        if !receipts.iter().any(is_foreign) {
            return Err(broken(error));
        }
        if self.config.verification == Verification::Receipts {
            return Err(SourceError::Fatal(format!(
                "the receipts of block {number} have a format of this chain, which \
                 `verify: receipts` cannot check; use `verify: bloom`"
            )));
        }
        let logs: Vec<Log> = receipts
            .into_iter()
            .flat_map(|receipt| receipt.logs)
            .collect();
        let mut bloom = Bloom::ZERO;
        for log in &logs {
            bloom.accrue_log(&log.inner);
        }
        if bloom != header.logs_bloom {
            return Err(inconsistent(format!(
                "receipts of block {number} do not match its bloom filter"
            )));
        }
        Ok(logs)
    }

    /// Reads the matching logs of one block from its receipts, after proving
    /// that the receipts are complete.
    async fn logs_from_receipts(&self, header: &Header) -> Result<Vec<Log>, SourceError> {
        let number = header.number;
        let find = |provider: DynProvider| async move {
            let block = BlockId::hash(header.hash);
            let method = "eth_getBlockReceipts".into();
            let found: Option<Box<RawValue>> = provider.raw_request(method, (block,)).await?;
            found.ok_or_else(|| Failure::Missing(format!("receipts of block {number}")))
        };
        let receipts = self
            .endpoints
            .call(find)
            .await
            .map_err(|error| match error {
                SourceError::Fatal(error) => SourceError::Fatal(format!(
                    "eth_getBlockReceipts failed, which `verify` needs: {error}"
                )),
                transient => transient,
            })?;

        let logs = match serde_json::from_str::<Vec<TransactionReceipt>>(receipts.get()) {
            Ok(receipts) => {
                let hashed: Vec<_> = receipts
                    .iter()
                    .map(|receipt| receipt.inner.clone().into_primitives_receipt())
                    .collect();
                if calculate_receipt_root(&hashed) != header.receipts_root {
                    return Err(inconsistent(format!(
                        "receipts of block {number} do not match its receipts root"
                    )));
                }
                receipts
                    .into_iter()
                    .flat_map(|receipt| receipt.inner.into_logs())
                    .collect()
            }
            Err(error) => self.logs_from_foreign_receipts(header, receipts.get(), error)?,
        };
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
            Finality::Finalized => {
                let block = self.endpoints.finalized(Duration::ZERO).await?;
                let block = block.ok_or_else(|| {
                    SourceError::Transient("node does not have a finalized block".into())
                })?;
                return Ok(Heads {
                    head: block.number,
                    hash: Some(block.hash),
                    finalized: Some(block.number),
                });
            }
            Finality::Safe => BlockNumberOrTag::Safe,
            Finality::Confirmations(0) => BlockNumberOrTag::Latest,
            Finality::Confirmations(depth) => {
                let latest = self
                    .endpoints
                    .call(|provider| async move { Ok(provider.get_block_number().await?) });
                let finalized = self.endpoints.finalized(FINALIZED_MAX_AGE);
                let (latest, finalized) = tokio::try_join!(latest, finalized)?;
                return Ok(Heads {
                    head: latest.saturating_sub(depth),
                    hash: None,
                    finalized: finalized.map(|block| block.number),
                });
            }
        };
        let finalized = self.endpoints.finalized(FINALIZED_MAX_AGE);
        let (header, finalized) = tokio::try_join!(self.header(tag), finalized)?;
        Ok(Heads {
            head: header.number,
            hash: Some(BlockHash(header.hash.0)),
            finalized: finalized.map(|block| block.number),
        })
    }

    async fn block_hash(&self, number: u64) -> Result<BlockHash, SourceError> {
        let headers = self.headers(&[number]).await?;
        Ok(BlockHash(headers[0].hash.0))
    }

    async fn fetch(&self, range: BlockRange) -> Result<Chunk<Log>, SourceError> {
        let verification = self.config.verification;
        let single = range.from == range.to;
        let numbers: Vec<u64> = (range.from..=range.to).collect();

        let (headers, answer) = if verification == Verification::None {
            self.unverified(range).await?
        } else if verification == Verification::Receipts {
            let headers = self.headers(&numbers).await?;
            let logs = try_join_all(headers.iter().map(|header| self.logs_from_receipts(header)));
            let logs = logs.await?.concat();
            let calls = vec![];
            (headers, Answer { logs, calls })
        } else if single {
            // Asking by hash ties the logs to this header, even during a reorg.
            let headers = self.headers(&numbers).await?;
            let filter = self.filter().at_block_hash(headers[0].hash);
            let answer = self.logs(&filter, 1).await?;
            (headers, answer)
        } else {
            // The logs go first in the queue for permits: if the node refuses
            // the range, the headers still waiting are never requested.
            let answer = self.range_logs(range);
            let (answer, headers) = tokio::try_join!(answer, self.headers(&numbers))?;
            (headers, answer)
        };
        let Answer { mut logs, calls } = answer;
        self.check_logs(&logs, range, &headers)?;
        if verification == Verification::Bloom {
            self.fill_gaps(&mut logs, &calls, &headers).await?;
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

/// Fetches blocks without their transactions in one HTTP request.
async fn get_blocks(endpoint: &Endpoint, numbers: &[u64]) -> Result<Vec<Block>, Failure> {
    let provider = &endpoint.provider;
    let blocks: Vec<Option<Block>> = if let [number] = numbers {
        vec![provider.get_block_by_number((*number).into()).await?]
    } else {
        let mut batch = BatchRequest::new(provider.client());
        let calls = numbers
            .iter()
            .map(|&number| {
                let params = (BlockNumberOrTag::from(number), false);
                batch.add_call("eth_getBlockByNumber", &params)
            })
            .collect::<Result<Vec<_>, _>>()?;
        batch.send().await?;
        try_join_all(calls).await?
    };
    let blocks = blocks.into_iter().zip(numbers);
    blocks
        .map(|(block, number)| {
            block
                .filter(|block| block.header.number == *number)
                .ok_or_else(|| Failure::Missing(format!("block {number}")))
        })
        .collect()
}

/// Another attempt may reach a healthy node.
fn inconsistent(problem: impl std::fmt::Display) -> SourceError {
    SourceError::Transient(format!("node returned inconsistent data: {problem}"))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex, atomic::Ordering::Relaxed},
        task::{Context, Poll},
    };

    use alloy::{
        consensus::{Eip658Value, Receipt, ReceiptEnvelope},
        primitives::LogData,
        providers::mock::{Asserter, MockTransport},
        rpc::{
            client::RpcClient,
            json_rpc::{RequestPacket, ResponsePacket},
        },
        transports::{TransportError, TransportErrorKind, TransportFut},
    };
    use indexer_core::Description;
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
        /// Contracts in one `eth_getLogs`.
        max_addresses: usize,
        /// Fails this many of the next HTTP requests as overloaded.
        outage: usize,
        /// Refuses this many of the next HTTP requests because of a rate limit.
        limited: usize,
        /// Before each response.
        delay: Duration,
        chain: &'static str,
        /// `None` on chains without finality.
        finalized: Option<u64>,
        /// Refuses all requests because of a wrong API key.
        denied: bool,
        /// Answers every call with an error of its own.
        broken: bool,
        /// Applied to the first receipt of every `eth_getBlockReceipts` response.
        tamper_receipt: fn(&mut serde_json::Map<String, Value>),
        /// What `CONTRACT` returns for a function, or why it does not.
        contract: fn(&str) -> Result<&'static str, &'static str>,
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
                max_addresses: usize::MAX,
                outage: 0,
                limited: 0,
                delay: Duration::ZERO,
                chain: "0x1",
                finalized: Some(12),
                denied: false,
                broken: false,
                tamper_receipt: |_| {},
                contract: |_| Err("execution reverted"),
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

        fn provider(&self) -> DynProvider {
            let client = RpcClient::new(self.clone(), true);
            ProviderBuilder::new().connect_client(client).erased()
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
            let config = EvmSourceConfig {
                rpc_urls: vec!["https://rpc.example/key".into()],
                chain_id: 1,
                events: events
                    .map(|&(contract, topic)| EventFilter { contract, topic })
                    .collect(),
                finality,
                verification,
                max_concurrent_requests: 2,
                max_header_batch: 100,
            };
            let url = config.rpc_urls[0].parse().unwrap();
            let source = EvmSource::new(vec![(url, self.provider())], config).unwrap();
            source.endpoints.list[0].serves_chain.store(true, Relaxed);
            source
        }

        fn respond(&self, method: &str, params: &Value) -> Result<Value, &'static str> {
            let mut state = self.0.lock().unwrap();
            state.methods.push(method.into());
            if state.broken {
                return Err("internal error");
            }
            let number = |value: &Value| {
                let digits = value.as_str().unwrap().trim_start_matches("0x");
                u64::from_str_radix(digits, 16).unwrap()
            };
            Ok(match method {
                "eth_blockNumber" => json!("0x14"),
                "eth_chainId" => json!(state.chain),
                "eth_getBlockByNumber" => {
                    let number = match params[0].as_str().unwrap() {
                        "finalized" => state.finalized,
                        "safe" => Some(15),
                        "latest" => Some(20),
                        _ => Some(number(&params[0])),
                    };
                    let found = number.and_then(|number| state.blocks.get(&number));
                    json!(found.map(|(block, _)| block))
                }
                "eth_getLogs" => {
                    let filter = &params[0];
                    if filter["address"].as_array().map_or(1, Vec::len) > state.max_addresses {
                        return Err("A maximum of 10 addresses is allowed.");
                    }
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
                        .map(|(_, receipts)| receipts.clone());
                    if let Some(receipts) = &mut receipts {
                        (state.tamper_receipts)(receipts);
                    }
                    let mut receipts = json!(receipts);
                    if let Some(first) = receipts.get_mut(0).and_then(Value::as_object_mut) {
                        (state.tamper_receipt)(first);
                    }
                    receipts
                }
                "eth_call" => {
                    assert_eq!(params[0]["to"], json!(CONTRACT));
                    assert_eq!(params[0]["input"], params[0]["data"]);
                    assert_eq!(params[1], "latest");
                    json!((state.contract)(params[0]["input"].as_str().unwrap())?)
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
                if state.denied {
                    let error = TransportErrorKind::http_error(401, String::new());
                    return Box::pin(async { Err(error) });
                }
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
            let delay = self.0.lock().unwrap().delay;
            let response = MockTransport::new(asserter).call(packet);
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                response.await
            })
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
    async fn contracts_describe_themselves_as_far_as_they_can() {
        const SIX: &str = "0x0000000000000000000000000000000000000000000000000000000000000006";
        let node = Node::new();
        let source = node.source(Finality::Finalized, Verification::None);
        assert_eq!(source.describe(CONTRACT).await, Description::default());
        assert_eq!(
            node.calls("eth_call"),
            3,
            "asked again after a clear answer"
        );

        node.edit(|state| {
            state.contract = |function| match function {
                "0x95d89b41" => Ok("0x"),
                "0x313ce567" => Ok(SIX),
                _ => Err("method handler crashed"),
            };
            state.limited = 2;
        });
        let expected = Description {
            decimals: Some(6),
            ..Description::default()
        };
        assert_eq!(source.describe(CONTRACT).await, expected);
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
        let before = source.endpoints.max_batch();
        node.edit(|state| state.outage = 2);
        source.fetch(BlockRange { from: 6, to: 12 }).await.unwrap();
        assert_eq!(source.endpoints.max_batch(), before);

        node.edit(|state| state.outage = 100);
        let error = source.fetch(RANGE).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
    }

    /// A source with one endpoint for each node.
    fn source_of_all(nodes: &[&Node], verification: Verification) -> EvmSource {
        let config = nodes[0]
            .source(Finality::Confirmations(0), verification)
            .config;
        let url = |index| format!("https://user:pw@rpc{index}.example/key#key");
        let providers = nodes.iter().enumerate();
        let providers =
            providers.map(|(index, node)| (url(index).parse().unwrap(), node.provider()));
        EvmSource::new(providers.collect(), config).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn other_endpoints_help_out() {
        const LAST: BlockRange = BlockRange { from: 10, to: 10 };
        type Trouble = fn(&mut State);
        // For each trouble, whether it only concerns ranges of blocks.
        let troubles: [(Trouble, bool); 6] = [
            (|state| state.outage = usize::MAX, false),
            (|state| state.limited = usize::MAX, false),
            (|state| state.denied = true, false),
            (|state| state.max_range = 2, true),
            // Without older blocks, or without their receipts.
            (|state| state.blocks.retain(|number, _| *number > 12), false),
            (|state| state.max_batch = 0, false),
        ];
        for mode in MODES {
            for (index, (trouble, only_ranges)) in troubles.into_iter().enumerate() {
                let (first, second) = (Node::new(), Node::new());
                let source = source_of_all(&[&first, &second], mode);
                source.endpoints.check().await.unwrap();
                // One endpoint is enough as long as it keeps up.
                source.block_hash(10).await.unwrap();
                assert_eq!(second.requests(), 1);

                first.edit(trouble);
                let started = tokio::time::Instant::now();
                let chunk = source.fetch(RANGE).await.unwrap();
                assert_eq!(positions(&chunk), COMPLETE, "{mode:?} {index}");
                let chunk = source.fetch(LAST).await.unwrap();
                assert_eq!(positions(&chunk), COMPLETE[..1], "{mode:?} {index}");
                assert_eq!(started.elapsed(), Duration::ZERO, "{mode:?} {index}");
                assert!(only_ranges || second.requests() > 3, "{mode:?} {index}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn endpoints_without_the_finalized_block_are_not_used() {
        let troubles: [fn(&mut State); 2] = [
            // It lags, and would return the logs up to block 12 without an error.
            |state| state.blocks.retain(|number, _| *number <= 12),
            // It is on another fork.
            |state| state.blocks.get_mut(&14).unwrap().0.header.hash = hash(99),
        ];
        let range = BlockRange { from: 10, to: 14 };
        for trouble in troubles {
            for mode in MODES {
                let (first, second) = (Node::new(), Node::new());
                first.edit(|state| state.finalized = Some(14));
                second.edit(trouble);
                let source = source_of_all(&[&first, &second], mode);
                assert_eq!(source.heads().await.unwrap().finalized, Some(14));
                // Now it is the turn of the second one.
                first.edit(|state| state.outage = 1);
                let chunk = source.fetch(range).await.unwrap();
                assert_eq!(
                    positions(&chunk),
                    [(10, 1), (11, 1), (11, 3), (13, 1), (14, 1), (14, 3)],
                    "{mode:?}"
                );
                assert_eq!(chunk.last.hash, BlockHash(hash(14).0));
                assert!(second.requests() > 1, "{mode:?}");
                assert_eq!(second.calls("eth_getLogs"), 0, "{mode:?}");
                assert_eq!(second.calls("eth_getBlockReceipts"), 0, "{mode:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_endpoint_is_checked_again_after_an_outage() {
        let (first, second) = (Node::new(), Node::new());
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        source.heads().await.unwrap();
        // It comes back as another node, which is still syncing.
        first.edit(|state| state.outage = 1);
        source.block_hash(11).await.unwrap();
        first.edit(|state| state.blocks.retain(|number, _| *number < 12));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let before = first.requests();
        source.fetch(RANGE).await.unwrap();
        assert_eq!(first.requests(), before + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn the_finalized_block_comes_from_any_endpoint_and_never_goes_back() {
        let (first, second) = (Node::new(), Node::new());
        first.edit(|state| state.finalized = None);
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        assert_eq!(source.heads().await.unwrap().finalized, Some(12));
        for finalized in [Some(9), None] {
            second.edit(|state| state.finalized = finalized);
            tokio::time::sleep(2 * FINALIZED_MAX_AGE).await;
            assert_eq!(source.heads().await.unwrap().finalized, Some(12));
        }
        // Some chains have none.
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        assert_eq!(source.heads().await.unwrap().finalized, None);
        second.edit(|state| state.denied = true);
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        assert_eq!(source.heads().await.unwrap().finalized, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_range_is_split_even_if_other_endpoints_fail_otherwise() {
        let limited: fn(&mut State) = |state| state.max_range = 2;
        let denied: fn(&mut State) = |state| state.denied = true;
        for mode in [Verification::None, Verification::Bloom] {
            for edits in [[limited, denied], [denied, limited]] {
                let nodes = [Node::new(), Node::new()];
                let source = source_of_all(&[&nodes[0], &nodes[1]], mode);
                source.endpoints.check().await.unwrap();
                nodes[0].edit(edits[0]);
                nodes[1].edit(edits[1]);
                let error = source.fetch(RANGE).await.unwrap_err();
                assert!(matches!(error, SourceError::RangeTooLarge(_)), "{error}");
                source.fetch(BlockRange { from: 10, to: 11 }).await.unwrap();
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_endpoint_that_is_down_is_only_tried_now_and_then() {
        let (first, second) = (Node::new(), Node::new());
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        first.edit(|state| state.outage = usize::MAX);
        source.endpoints.check().await.unwrap();
        let tries = || first.0.lock().unwrap().batches.len();
        let before = tries();
        for _ in 0..3_600 {
            source.block_hash(10).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let tried = tries() - before;
        assert!((55..70).contains(&tried), "{tried} requests in an hour");

        // Once it is back, its chain is checked before anything else.
        first.edit(|state| {
            state.outage = 0;
            state.chain = "0x2";
        });
        let mut result = Ok(BlockHash([0; 32]));
        for _ in 0..120 {
            result = source.block_hash(10).await;
            if result.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let error = result.unwrap_err();
        assert!(matches!(error, SourceError::Fatal(_)), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn endpoints_are_checked_at_the_start() {
        let check = async |edit: fn(&mut State), nodes: &[&Node]| {
            nodes[0].edit(edit);
            let source = source_of_all(nodes, Verification::Bloom);
            source.endpoints.check().await
        };
        let wrong_chain: fn(&mut State) = |state| state.chain = "0x2";
        let down: fn(&mut State) = |state| state.outage = usize::MAX;
        let denied: fn(&mut State) = |state| state.denied = true;

        let Err(SourceError::Fatal(error)) =
            check(wrong_chain, &[&Node::new(), &Node::new()]).await
        else {
            panic!("chains must not be mixed");
        };
        assert_eq!(error, "rpc0.example serves chain 2, but chain_id is 1");
        for edit in [down, denied] {
            check(edit, &[&Node::new(), &Node::new()]).await.unwrap();
        }
        let error = check(down, &[&Node::new()]).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
        let error = check(denied, &[&Node::new()]).await.unwrap_err();
        assert!(matches!(error, SourceError::Fatal(_)), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_endpoint_that_is_down_does_not_hold_up_the_others() {
        let (first, second) = (Node::new(), Node::new());
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        second.edit(|state| state.outage = usize::MAX);
        source.endpoints.check().await.unwrap();
        // Until the second one is only tried once a minute.
        for _ in 0..600 {
            let _ = source.block_hash(21).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        // The first one does not have the newest block yet.
        let started = tokio::time::Instant::now();
        let error = source.block_hash(21).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn an_endpoint_is_used_again_once_it_has_recovered() {
        let (first, second) = (Node::new(), Node::new());
        // The first one no longer has old blocks, but it is always free.
        first.edit(|state| state.blocks.retain(|number, _| *number > 12));
        second.edit(|state| state.outage = usize::MAX);
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        source.endpoints.check().await.unwrap();
        source.block_hash(10).await.unwrap_err();
        second.edit(|state| state.outage = 0);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(source.block_hash(10).await.unwrap().0, hash(10).0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_check_from_before_an_outage_does_not_count() {
        let (first, second) = (Node::new(), Node::new());
        second.edit(|state| state.finalized = None);
        let source = source_of_all(&[&second, &first], Verification::Bloom);
        source.endpoints.check().await.unwrap();
        source.heads().await.unwrap();
        // One check of the finalized block is slow, and meanwhile another
        // request fails.
        second.edit(|state| state.delay = Duration::from_secs(1));
        let slow = source.endpoints.list[0].slot().await;
        let slow = source.endpoints.attempt(slow, async { Ok(()) });
        let failing = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            second.edit(|state| state.outage = 1);
            let endpoint = &source.endpoints.list[0];
            get_blocks(endpoint, &[10]).await.unwrap_err();
            endpoint.failed();
        };
        let before = second.calls("eth_getBlockByNumber");
        let (result, ()) = tokio::join!(slow, failing);
        result.unwrap();
        // So it is checked a second time before it is used.
        assert_eq!(second.calls("eth_getBlockByNumber"), before + 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_is_not_final_while_another_endpoint_is_down() {
        let (first, second) = (Node::new(), Node::new());
        let source = source_of_all(&[&first, &second], Verification::Bloom);
        source.endpoints.check().await.unwrap();
        first.edit(|state| state.outage = usize::MAX);
        second.edit(|state| state.denied = true);
        let error = source.fetch(RANGE).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limits_repeat_only_the_refused_requests() {
        for mode in MODES {
            let node = Node::new();
            let source = node.source(Finality::Finalized, mode);
            // Without verification, all requests go to one endpoint and are
            // repeated together. Otherwise each has its own number of retries.
            let limited = if mode == Verification::None { 10 } else { 15 };
            node.edit(|state| state.limited = limited);
            let chunk = source.fetch(RANGE).await.unwrap();
            assert_eq!(positions(&chunk), COMPLETE);
            // No more than the usual 6 requests otherwise.
            let used = node.0.lock().unwrap().batches.len();
            assert!(used <= limited + 6, "{used} requests for {mode:?}");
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
    async fn many_contracts_are_asked_for_in_groups() {
        let node = Node::new();
        node.edit(|state| state.max_addresses = 10);
        // The one with logs is in one of three groups.
        let mut events: Vec<_> = (100..120)
            .map(|n| (Address::repeat_byte(n), TOPIC))
            .collect();
        events.push((CONTRACT, TOPIC));
        for mode in [Verification::None, Verification::Bloom] {
            let source = node.source_of(&events, Finality::Finalized, mode);
            let calls = node.calls("eth_getLogs");
            let chunk = source.fetch(RANGE).await.unwrap();
            assert_eq!(positions(&chunk), COMPLETE, "{mode:?}");
            // One was refused, and from then on it is no longer tried.
            assert_eq!(node.calls("eth_getLogs") - calls, 1 + 3);
            let block = BlockRange { from: 11, to: 11 };
            let chunk = source.fetch(block).await.unwrap();
            assert_eq!(positions(&chunk), COMPLETE[1..], "{mode:?}");
            assert_eq!(node.calls("eth_getLogs") - calls, 1 + 3 + 3);
        }
        // Whatever else is wrong is still reported as such.
        node.edit(|state| state.max_range = 2);
        let source = node.source_of(&events, Finality::Finalized, Verification::Bloom);
        let error = source.fetch(RANGE).await.unwrap_err();
        assert!(matches!(error, SourceError::RangeTooLarge(_)), "{error}");
    }

    #[tokio::test]
    async fn busy_contracts_are_asked_for_in_different_groups() {
        let mut events = vec![(Address::ZERO, TOPIC), (CONTRACT, TOPIC)];
        let others = (1..3).chain(100..117);
        events.extend(others.map(|n| (Address::repeat_byte(n), TOPIC)));
        let node = Node::new();
        let source = node.source_of(&events, Finality::Finalized, Verification::Bloom);
        let are_together = || {
            let groups = source.groups();
            assert!(groups.iter().all(|group| group.len() == 7) && groups.len() == 3);
            let has_both =
                |group: &Vec<_>| group.contains(&Address::ZERO) && group.contains(&CONTRACT);
            groups.iter().any(has_both)
        };
        assert!(are_together());
        source.fetch(RANGE).await.unwrap();
        assert!(!are_together());
    }

    #[tokio::test]
    async fn a_node_that_lacks_a_block_is_noticed_in_each_group() {
        // Both have logs in blocks 10 and 11, but are asked for separately.
        let mut events = vec![(Address::ZERO, TOPIC), (CONTRACT, TOPIC)];
        events.extend((100..119).map(|n| (Address::repeat_byte(n), TOPIC)));
        let node = Node::new();
        node.edit(|state| state.max_addresses = 10);
        let source = node.source_of(&events, Finality::Finalized, Verification::Bloom);
        let complete = positions(&source.fetch(RANGE).await.unwrap());
        assert_eq!(
            complete,
            [(10, 0), (10, 1), (11, 0), (11, 1), (11, 2), (11, 3)]
        );
        node.edit(|state| {
            state.tamper_logs = |logs| {
                logs.retain(|log| log.address() != CONTRACT || log.block_number != Some(11));
            };
        });
        assert_eq!(positions(&source.fetch(RANGE).await.unwrap()), complete);
        let block = BlockRange { from: 11, to: 11 };
        assert_eq!(
            positions(&source.fetch(block).await.unwrap()),
            complete[2..]
        );
    }

    #[tokio::test]
    async fn a_node_that_fails_the_smallest_request_may_recover() {
        let node = Node::new();
        let source = node.source(Finality::Finalized, Verification::None);
        node.edit(|state| state.broken = true);
        let block = BlockRange { from: 10, to: 10 };
        let error = source.fetch(block).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
        let error = source.heads().await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
        node.edit(|state| state.broken = false);
        source.fetch(block).await.unwrap();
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
        source.endpoints.list[0].batch.failed(2);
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
    async fn receipts_of_other_chains_are_checked_with_the_bloom_filter() {
        let node = Node::new();
        node.edit(|state| {
            state.tamper_receipt = |receipt| {
                receipt.insert("type".into(), json!("0x7e"));
            };
            state.tamper_logs = Vec::clear;
        });
        let source = node.source(Finality::Finalized, Verification::Bloom);
        let chunk = source.fetch(RANGE).await.unwrap();
        assert_eq!(positions(&chunk), COMPLETE);
        let block = BlockRange { from: 11, to: 11 };
        node.edit(|state| {
            state.tamper_receipts = |receipts| {
                for receipt in receipts {
                    let ReceiptEnvelope::Eip1559(inner) = &mut receipt.inner else {
                        unreachable!()
                    };
                    inner.receipt.logs.clear();
                }
            };
        });
        let error = source.fetch(block).await.unwrap_err();
        assert!(matches!(error, SourceError::Transient(_)), "{error}");
        assert!(error.to_string().contains("bloom filter"), "{error}");

        let source = node.source(Finality::Finalized, Verification::Receipts);
        let error = source.fetch(block).await.unwrap_err();
        assert!(matches!(error, SourceError::Fatal(_)), "{error}");
    }

    #[tokio::test]
    async fn broken_receipts_are_not_taken_for_those_of_another_chain() {
        let node = Node::new();
        node.edit(|state| {
            state.tamper_logs = Vec::clear;
            state.tamper_receipt = |receipt| {
                receipt.remove("gasUsed").unwrap();
            };
        });
        for mode in [Verification::Bloom, Verification::Receipts] {
            let source = node.source(Finality::Finalized, mode);
            let error = source.fetch(RANGE).await.unwrap_err();
            assert!(matches!(error, SourceError::Transient(_)), "{error}");
            assert!(error.to_string().contains("gasUsed"), "{error}");
        }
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
            // Once the finalized block was checked, one request is enough.
            source.heads().await.unwrap();
            let before = node.requests();
            assert_eq!(source.heads().await.unwrap(), expected);
            assert_eq!(node.requests() - before, 1, "{finality:?}");
        }
    }

    #[test]
    fn errors_hide_the_urls() {
        let urls = ["https://rpc.example", "https://rpc.example/key"];
        let node = Node::new();
        let config = node.source(Finality::Finalized, Verification::None).config;
        let providers = urls.map(|url| (url.parse().unwrap(), node.provider()));
        let source = EvmSource::new(providers.into(), config).unwrap();
        for url in urls {
            let error = TransportErrorKind::custom_str(&format!("request to {url} failed"));
            let message = source.endpoints.message(&Failure::Rpc(error));
            assert_eq!(message, "request to <rpc_url> failed");
        }
    }
}
