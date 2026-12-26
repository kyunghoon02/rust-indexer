//! A synthetic Ethereum node with a fixed response time and typical limits.

use std::{
    fmt::Write,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use alloy::primitives::{Address, B256, Bloom, b256, hex};
use anyhow::Result;
use axum::{Router, body::Bytes, extract::State, http::StatusCode, routing::post};
use serde_json::Value;

pub const CONTRACT: Address = Address::repeat_byte(9);
pub const EVENT: &str =
    "Transfer(address indexed from_address, address indexed to_address, uint256 amount)";
const TOPIC: B256 = b256!("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef");
/// Server-side work per call inside one HTTP request.
const COST_PER_CALL: Duration = Duration::from_micros(200);

#[derive(Debug, Clone, Copy)]
pub struct NodeConfig {
    pub head: u64,
    pub logs_per_block: u64,
    /// Only every n-th block has logs.
    pub log_interval: u64,
    /// Network round trip plus fixed server time of every HTTP request.
    pub latency: Duration,
    pub max_range: u64,
    pub max_results: u64,
    pub max_batch: usize,
}

struct Node {
    config: NodeConfig,
    requests: AtomicU64,
    bloom: String,
    padding: String,
}

/// Handle to a running node.
pub struct Server {
    pub url: String,
    node: Arc<Node>,
}

impl Server {
    pub async fn start(config: NodeConfig) -> Result<Self> {
        let mut bloom = Bloom::ZERO;
        bloom.accrue_raw_log(CONTRACT, &[TOPIC]);
        let hashes: Vec<_> = (0..150)
            .map(|index| format!("\"{}\"", B256::repeat_byte(index)))
            .collect();
        let node = Arc::new(Node {
            config,
            requests: AtomicU64::new(0),
            bloom: hex::encode_prefixed(bloom),
            padding: hashes.join(","),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let app = Router::new()
            .route("/", post(handle))
            .with_state(node.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Ok(Self { url, node })
    }

    /// HTTP requests served since the last call.
    pub fn take_requests(&self) -> u64 {
        self.node.requests.swap(0, Relaxed)
    }
}

async fn handle(State(node): State<Arc<Node>>, body: Bytes) -> (StatusCode, String) {
    node.requests.fetch_add(1, Relaxed);
    let request: Value = serde_json::from_slice(&body).expect("valid JSON");
    let calls = request.as_array().map_or(1, Vec::len);
    tokio::time::sleep(node.config.latency + COST_PER_CALL * calls as u32).await;
    match request.as_array() {
        Some(calls) if calls.len() > node.config.max_batch => (
            StatusCode::BAD_REQUEST,
            r#"{"jsonrpc":"2.0","id":null,"error":{"code":31,"message":"batch too large"}}"#.into(),
        ),
        Some(calls) => {
            let responses: Vec<_> = calls.iter().map(|call| node.respond(call)).collect();
            (StatusCode::OK, format!("[{}]", responses.join(",")))
        }
        None => (StatusCode::OK, node.respond(&request)),
    }
}

fn number(value: &Value) -> u64 {
    u64::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
}

fn hash(number: u64) -> B256 {
    B256::left_padding_from(&(number + 1).to_be_bytes())
}

impl Node {
    fn respond(&self, call: &Value) -> String {
        let params = &call["params"];
        let result = match call["method"].as_str().unwrap() {
            "eth_chainId" => Ok("\"0x1\"".into()),
            "eth_getBlockByNumber" => Ok(self.block(match params[0].as_str() {
                Some("finalized") => self.config.head,
                _ => number(&params[0]),
            })),
            "eth_getLogs" => self.logs(&params[0]),
            method => panic!("unexpected {method}"),
        };
        let id = &call["id"];
        match result {
            Ok(result) => format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{result}}}"#),
            Err(message) => format!(
                r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32602,"message":"{message}"}}}}"#
            ),
        }
    }

    fn block(&self, number: u64) -> String {
        let zero = B256::ZERO;
        let bloom = if number.is_multiple_of(self.config.log_interval) {
            self.bloom.clone()
        } else {
            hex::encode_prefixed(Bloom::ZERO)
        };
        format!(
            r#"{{"hash":"{}","parentHash":"{}","number":"{number:#x}","logsBloom":"{bloom}","sha3Uncles":"{zero}","miner":"{}","stateRoot":"{zero}","transactionsRoot":"{zero}","receiptsRoot":"{zero}","difficulty":"0x0","gasLimit":"0x1c9c380","gasUsed":"0x5208","timestamp":"0x65000000","extraData":"0x","mixHash":"{zero}","nonce":"0x0000000000000000","baseFeePerGas":"0x7","size":"0x400","uncles":[],"transactions":[{}]}}"#,
            hash(number),
            hash(number.wrapping_sub(1)),
            Address::ZERO,
            self.padding,
        )
    }

    fn logs(&self, filter: &Value) -> Result<String, &'static str> {
        let (from, to) = match filter["blockHash"].as_str() {
            Some(hash) => {
                let block = u64::from_str_radix(&hash[hash.len() - 16..], 16).unwrap() - 1;
                (block, block)
            }
            None => (number(&filter["fromBlock"]), number(&filter["toBlock"])),
        };
        if to - from >= self.config.max_range {
            return Err("block range too large");
        }
        let interval = self.config.log_interval;
        let blocks = (from.next_multiple_of(interval)..=to).step_by(interval as usize);
        if blocks.clone().count() as u64 * self.config.logs_per_block > self.config.max_results {
            return Err("query returned too many results");
        }
        let mut output = String::from("[");
        for block in blocks {
            for index in 0..self.config.logs_per_block {
                if output.len() > 1 {
                    output.push(',');
                }
                write!(
                    output,
                    r#"{{"address":"{CONTRACT}","topics":["{}","{}","{}"],"data":"{}","blockNumber":"{block:#x}","blockHash":"{}","transactionHash":"{}","transactionIndex":"{index:#x}","logIndex":"{index:#x}","removed":false}}"#,
                    TOPIC,
                    B256::left_padding_from(&index.to_be_bytes()),
                    B256::left_padding_from(&block.to_be_bytes()),
                    B256::left_padding_from(&(block * 1_000_000 + index).to_be_bytes()),
                    hash(block),
                    B256::left_padding_from(&(block << 20 | index).to_be_bytes()),
                )
                .unwrap();
            }
        }
        output.push(']');
        Ok(output)
    }
}
