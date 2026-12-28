use std::{net::SocketAddr, path::Path, time::Duration};

use alloy::primitives::Address;
use anyhow::{Context, Result, bail, ensure};
use indexer_core::EngineConfig;
use indexer_evm::{EventConfig, Finality, Verification, known_tokens};
use indexer_postgres::SharedConfig;
use serde::Deserialize;
use serde_yaml_ng::Value;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Identifies the stream; its progress is stored under this name.
    pub name: String,
    pub source: SourceConfig,
    pub processor: ProcessorConfig,
    pub sink: SinkConfig,
    #[serde(default)]
    pub engine: EngineSection,
    /// Share the stream with other instances that have the same config.
    pub cluster: Option<ClusterSection>,
    /// Serve metrics for Prometheus.
    pub metrics: Option<MetricsSection>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceConfig {
    Evm {
        rpc_url: String,
        chain_id: u64,
        start_block: u64,
        end_block: Option<u64>,
        #[serde(default)]
        finality: FinalityConfig,
        #[serde(default)]
        verify: VerifyConfig,
        #[serde(default = "default_max_concurrent_requests")]
        max_concurrent_requests: usize,
        #[serde(default = "default_max_header_batch")]
        max_header_batch: u64,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProcessorConfig {
    EvmEvents {
        /// Symbols of well-known tokens, whose transfers to index.
        #[serde(default)]
        tokens: Vec<String>,
        #[serde(default)]
        events: Vec<EventSection>,
    },
}

impl ProcessorConfig {
    /// All events to index, including the transfers of the tokens.
    pub fn events(self, chain_id: u64) -> Result<Vec<EventConfig>> {
        let Self::EvmEvents { tokens, events } = self;
        let tokens = tokens.iter().map(|symbol| transfers(symbol, chain_id));
        let events = events.into_iter().map(|event| Ok(event.into()));
        let events = tokens.chain(events).collect::<Result<Vec<_>>>()?;
        ensure!(!events.is_empty(), "there is neither a token nor an event");
        Ok(events)
    }
}

fn transfers(symbol: &str, chain_id: u64) -> Result<EventConfig> {
    let known = known_tokens(chain_id);
    let Some((symbol, address)) = known.iter().find(|(s, _)| s.eq_ignore_ascii_case(symbol)) else {
        let known: Vec<_> = known.iter().map(|(symbol, _)| *symbol).collect();
        bail!(
            "token {symbol:?} is not known on chain {chain_id}, only [{}]; \
             give the address of its contract under `events` instead",
            known.join(", ")
        );
    };
    Ok(EventConfig {
        table: format!("{}_transfers", symbol.to_lowercase()),
        contracts: vec![*address],
        event: "Transfer(address indexed from_address, address indexed to_address, uint256 amount)"
            .into(),
    })
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SinkConfig {
    Postgres { url: String },
    Clickhouse { url: String },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventSection {
    table: String,
    contract: OneOrMany,
    event: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged, expecting = "expected an address or a list of addresses")]
enum OneOrMany {
    One(Address),
    Many(Vec<Address>),
}

impl From<EventSection> for EventConfig {
    fn from(section: EventSection) -> Self {
        Self {
            table: section.table,
            contracts: match section.contract {
                OneOrMany::One(contract) => vec![contract],
                OneOrMany::Many(contracts) => contracts,
            },
            event: section.event,
        }
    }
}

fn default_max_concurrent_requests() -> usize {
    8
}

fn default_max_header_batch() -> u64 {
    100
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyConfig {
    None,
    #[default]
    Bloom,
    Receipts,
}

impl From<VerifyConfig> for Verification {
    fn from(config: VerifyConfig) -> Self {
        match config {
            VerifyConfig::None => Self::None,
            VerifyConfig::Bloom => Self::Bloom,
            VerifyConfig::Receipts => Self::Receipts,
        }
    }
}

/// `finalized`, `safe`, `latest`, or a number of confirmations.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(
    untagged,
    expecting = "expected `finalized`, `safe`, `latest` or a number of confirmations"
)]
pub enum FinalityConfig {
    Confirmations(u64),
    Tag(FinalityTag),
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalityTag {
    Finalized,
    Safe,
    Latest,
}

impl Default for FinalityConfig {
    fn default() -> Self {
        Self::Tag(FinalityTag::Finalized)
    }
}

impl From<FinalityConfig> for Finality {
    fn from(config: FinalityConfig) -> Self {
        match config {
            FinalityConfig::Confirmations(depth) => Self::Confirmations(depth),
            FinalityConfig::Tag(FinalityTag::Finalized) => Self::Finalized,
            FinalityConfig::Tag(FinalityTag::Safe) => Self::Safe,
            FinalityConfig::Tag(FinalityTag::Latest) => Self::Confirmations(0),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EngineSection {
    batch_size: u64,
    max_batch_size: u64,
    concurrency: usize,
    poll_interval_ms: u64,
    /// Gives up after this many failed attempts in a row. Without it, waits
    /// until the node works again.
    max_retries: Option<u32>,
}

impl Default for EngineSection {
    fn default() -> Self {
        Self {
            batch_size: 100,
            max_batch_size: 2_000,
            concurrency: 4,
            poll_interval_ms: 5_000,
            max_retries: None,
        }
    }
}

impl EngineSection {
    pub fn build(&self, start_block: u64, end_block: Option<u64>) -> EngineConfig {
        EngineConfig {
            start_block,
            end_block,
            batch_size: self.batch_size,
            max_batch_size: self.max_batch_size,
            concurrency: self.concurrency,
            poll_interval: Duration::from_millis(self.poll_interval_ms),
            max_retries: self.max_retries.unwrap_or(u32::MAX),
            retry_backoff: Duration::from_millis(500),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClusterSection {
    segment_size: u64,
    lease_seconds: u64,
}

impl Default for ClusterSection {
    fn default() -> Self {
        Self {
            segment_size: 50_000,
            lease_seconds: 30,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSection {
    pub listen: SocketAddr,
}

impl From<ClusterSection> for SharedConfig {
    fn from(section: ClusterSection) -> Self {
        Self {
            segment_size: section.segment_size,
            lease: Duration::from_secs(section.lease_seconds),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("could not read {}", path.display()))?;
        Self::parse(&text, |name| std::env::var(name).ok())
            .with_context(|| format!("invalid config {}", path.display()))
    }

    fn parse(text: &str, env: impl Fn(&str) -> Option<String>) -> Result<Self> {
        // Expanding after parsing keeps secrets with YAML syntax in them intact
        // and leaves `${...}` in comments alone.
        let mut value: Value = serde_yaml_ng::from_str(text)?;
        expand(&mut value, &env)?;
        let config: Self = serde_yaml_ng::from_value(value)?;
        config.check()?;
        Ok(config)
    }
}

impl Config {
    fn check(&self) -> Result<()> {
        if let SinkConfig::Clickhouse { .. } = self.sink {
            let SourceConfig::Evm { finality, .. } = &self.source;
            if Finality::from(*finality) != Finality::Finalized {
                bail!("the clickhouse sink cannot undo reorgs and needs `finality: finalized`");
            }
            if self.cluster.is_some() {
                bail!("`cluster` needs the postgres sink");
            }
        }
        Ok(())
    }
}

fn expand(value: &mut Value, env: &impl Fn(&str) -> Option<String>) -> Result<()> {
    match value {
        Value::String(text) => *text = expand_str(text, env)?,
        Value::Sequence(items) => items.iter_mut().try_for_each(|item| expand(item, env))?,
        Value::Mapping(map) => map.values_mut().try_for_each(|item| expand(item, env))?,
        _ => {}
    }
    Ok(())
}

fn expand_str(text: &str, env: &impl Fn(&str) -> Option<String>) -> Result<String> {
    let mut output = String::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("${") {
        let Some((name, tail)) = after.split_once('}') else {
            bail!("`${{` without a closing `}}`");
        };
        let value = env(name).with_context(|| format!("environment variable {name} is not set"))?;
        output.push_str(before);
        output.push_str(&value);
        rest = tail;
    }
    output.push_str(rest);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use indexer_evm::EvmEvents;

    use super::*;

    const EXAMPLE: &str = include_str!("../../../indexer.example.yaml");

    fn env(name: &str) -> Option<String> {
        match name {
            "ETH_RPC_URL" => Some("https://rpc.example/key: #1".into()),
            "DATABASE_URL" => Some("postgres://localhost/db".into()),
            _ => None,
        }
    }

    #[test]
    fn example_config_is_valid() {
        let config = Config::parse(EXAMPLE, env).unwrap();
        let SourceConfig::Evm {
            rpc_url, finality, ..
        } = config.source;
        assert_eq!(rpc_url, "https://rpc.example/key: #1");
        let events = config.processor.events(1).unwrap();
        assert_eq!(events[0].contracts.len(), 1);
        assert_eq!(events[1].contracts.len(), 2);
        assert_eq!(EvmEvents::new(&events).unwrap().filters().len(), 3);
        assert_eq!(Finality::from(finality), Finality::Finalized);
    }

    /// The example with one of its optional sections turned on.
    fn example_with(section: &str) -> Config {
        let start = EXAMPLE.find(&format!("# {section}:")).unwrap();
        let (rest, section) = EXAMPLE.split_at(start);
        let section = section.split("\n\n").next().unwrap();
        let section: Vec<_> = section.lines().map(|line| &line[2..]).collect();
        Config::parse(&format!("{rest}{}", section.join("\n")), env).unwrap()
    }

    /// The events of the example, but with other tokens and events.
    fn events(tokens: &str, events: &str, chain_id: u64) -> Result<Vec<EventConfig>> {
        let start = EXAMPLE.find("  tokens:").unwrap();
        let end = EXAMPLE.find("\nsink:").unwrap();
        let processor = format!("  tokens: {tokens}\n{events}");
        let text = format!("{}{processor}{}", &EXAMPLE[..start], &EXAMPLE[end..]);
        Config::parse(&text, env)?.processor.events(chain_id)
    }

    #[test]
    fn tokens_stand_for_their_transfers() {
        let all = events("[usdc, USDT, wstETH]", "", 1).unwrap();
        let tables: Vec<_> = all.iter().map(|event| &*event.table).collect();
        assert_eq!(
            tables,
            ["usdc_transfers", "usdt_transfers", "wsteth_transfers"]
        );
        assert!(EvmEvents::new(&all).unwrap().contracts()[0].is_token_transfer);
        // Written out, this is the same stream. It can go on after a change.
        let written = events(
            "[]",
            "  events:\n    - table: usdc_transfers\n      \
             contract: \"0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48\"\n      \
             event: Transfer(address indexed from_address, address indexed to_address, uint256 amount)",
            1,
        );
        let fingerprint = |events: &[EventConfig]| EvmEvents::new(events).unwrap().fingerprint();
        assert_eq!(fingerprint(&all[..1]), fingerprint(&written.unwrap()));
    }

    #[test]
    fn only_known_tokens_can_be_given_by_symbol() {
        let error = |tokens, chain| events(tokens, "", chain).unwrap_err().to_string();
        assert!(error("[USDC, NOPE]", 1).contains("NOPE"));
        assert!(error("[USDC, NOPE]", 1).contains("USDT, USDC"));
        assert!(error("[USDC]", 8453).contains("chain 8453"));
        assert!(error("[]", 1).contains("neither"));
    }

    #[test]
    fn optional_sections_of_the_example_are_valid() {
        let config = Config::parse(EXAMPLE, env).unwrap();
        assert!(config.cluster.is_none() && config.metrics.is_none());

        assert!(example_with("metrics").metrics.is_some());
        let shown = SharedConfig::from(example_with("cluster").cluster.unwrap());
        let default = SharedConfig::from(ClusterSection::default());
        assert_eq!(shown.segment_size, default.segment_size);
        assert_eq!(shown.lease, default.lease);
    }

    #[test]
    fn clickhouse_only_takes_final_blocks_from_one_instance() {
        let clickhouse = EXAMPLE.replace("type: postgres", "type: clickhouse");
        assert!(Config::parse(&clickhouse, env).is_ok());
        let latest = clickhouse.replace("finality: finalized", "finality: latest");
        assert!(Config::parse(&latest, env).is_err());
        let shared = format!("{clickhouse}\ncluster: {{}}");
        assert!(Config::parse(&shared, env).is_err());
    }

    #[test]
    fn configs_for_docker_and_kubernetes_are_valid() {
        for text in [
            include_str!("../../../docker/indexer.yaml"),
            include_str!("../../../k8s/base/indexer.yaml"),
        ] {
            let config = Config::parse(text, env).unwrap();
            assert!(config.cluster.is_some());
            assert!(config.metrics.is_some());
        }
    }

    #[test]
    fn missing_variables_and_unknown_fields_are_errors() {
        let error = Config::parse(EXAMPLE, |_| None).unwrap_err().to_string();
        assert!(error.contains("ETH_RPC_URL"), "{error}");

        let typo = EXAMPLE.replace("start_block:", "start_blok:");
        assert!(Config::parse(&typo, env).is_err());
        let typo = EXAMPLE.replace("batch_size:", "batchsize:");
        assert!(Config::parse(&typo, env).is_err());
        assert!(expand_str("${OPEN", &env).is_err());
    }

    #[test]
    fn finality_accepts_tags_and_numbers() {
        for (text, expected) in [
            ("finalized", Some(Finality::Finalized)),
            ("safe", Some(Finality::Safe)),
            ("latest", Some(Finality::Confirmations(0))),
            ("12", Some(Finality::Confirmations(12))),
            ("soon", None),
            ("-1", None),
        ] {
            let parsed = serde_yaml_ng::from_str::<FinalityConfig>(text);
            assert_eq!(parsed.ok().map(Finality::from), expected, "{text}");
        }
    }
}
