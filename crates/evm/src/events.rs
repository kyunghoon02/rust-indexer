use std::collections::HashMap;

use alloy::{
    dyn_abi::{DynSolEvent, DynSolType, DynSolValue, Specifier},
    json_abi::Event,
    primitives::{Address, B256, I256, U256, hex},
    rpc::types::Log,
};
use indexer_core::{
    BlockHash, BlockRef, Column, ColumnType, Contract, ProcessError, Processor, Record, Table,
    Value,
};
use tracing::info;

use crate::source::EventFilter;

/// An event to index, and the table for it.
#[derive(Debug, Clone)]
pub struct EventConfig {
    pub table: String,
    pub contracts: Vec<Address>,
    /// As in Solidity, for example `Transfer(address indexed from, address
    /// indexed to, uint256 value)`. Every parameter becomes a column. The names
    /// are not part of the event's hash, so they can be chosen freely.
    pub event: String,
}

/// Decodes any event that is described by its signature.
#[derive(Debug)]
pub struct EvmEvents {
    tables: Vec<Table>,
    events: Vec<EventDecoder>,
    /// Index into `tables` and `events`.
    lookup: HashMap<(Address, B256), usize>,
}

#[derive(Debug)]
struct EventDecoder {
    event: Event,
    decoder: DynSolEvent,
}

impl EvmEvents {
    pub fn new(configs: &[EventConfig]) -> Result<Self, ProcessError> {
        let mut this = Self {
            tables: vec![],
            events: vec![],
            lookup: HashMap::new(),
        };
        for (index, config) in configs.iter().enumerate() {
            let fail =
                |reason: String| ProcessError(format!("event {:?}: {reason}", config.event.trim()));
            let event = Event::parse(config.event.trim()).map_err(|e| fail(e.to_string()))?;
            if event.anonymous {
                return Err(fail("anonymous events are not supported".into()));
            }
            let decoder = event.resolve().map_err(|e| fail(e.to_string()))?;
            if config.contracts.is_empty() {
                return Err(fail("no contract is given".into()));
            }
            for contract in &config.contracts {
                if let Some(other) = this.lookup.insert((*contract, event.selector()), index) {
                    let other = &configs[other].table;
                    return Err(fail(format!(
                        "contract {contract} is already indexed into table {other:?}"
                    )));
                }
            }

            let mut columns = vec![Column {
                name: "contract_address".into(),
                ty: ColumnType::Bytes,
            }];
            for input in &event.inputs {
                if input.name.is_empty() {
                    return Err(fail("every parameter needs a name".into()));
                }
                let ty = input.resolve().map_err(|e| fail(e.to_string()))?;
                let mut name = column_name(&input.name);
                // Solidity stores only a hash of values that do not fit in a topic.
                let hashed = input.indexed && !is_word(&ty);
                if hashed {
                    name.push_str("_hash");
                }
                let ty = if hashed {
                    ColumnType::Bytes
                } else {
                    column_type(&ty)
                };
                columns.push(Column { name, ty });
            }
            // A wrong type still gives a valid event, just one that never occurs.
            info!(
                table = config.table,
                topic0 = %event.selector(),
                "indexing {}",
                event.full_signature()
            );
            this.tables.push(Table {
                name: config.table.clone(),
                columns,
            });
            this.events.push(EventDecoder { event, decoder });
        }
        Ok(this)
    }

    /// What a source has to fetch.
    pub fn filters(&self) -> Vec<EventFilter> {
        self.lookup
            .keys()
            .map(|&(contract, topic)| EventFilter { contract, topic })
            .collect()
    }

    /// The contracts of each table.
    pub fn contracts(&self) -> Vec<Contract> {
        let contracts = self.lookup.iter().map(|((address, _), &index)| Contract {
            table: self.tables[index].name.clone(),
            address: address.to_vec(),
            is_token_transfer: is_token_transfer(&self.events[index].event),
        });
        contracts.collect()
    }

    /// Everything that decides the stored rows, independent of the order in
    /// which the events were given.
    pub fn fingerprint(&self) -> String {
        let mut events: Vec<_> = self
            .tables
            .iter()
            .zip(&self.events)
            .enumerate()
            .map(|(index, (table, event))| {
                let mut contracts: Vec<_> = self
                    .lookup
                    .iter()
                    .filter(|(_, table)| **table == index)
                    .map(|((contract, _), _)| contract.to_string())
                    .collect();
                contracts.sort_unstable();
                let signature = event.event.full_signature();
                format!("{}: {signature} of {}", table.name, contracts.join(", "))
            })
            .collect();
        events.sort_unstable();
        events.join("; ")
    }
}

/// Whether this is the transfer of an ERC-20 token. That of an NFT has the same
/// types, but its last parameter is the indexed number of the token.
fn is_token_transfer(event: &Event) -> bool {
    let indexed: Vec<_> = event.inputs.iter().map(|input| input.indexed).collect();
    event.signature() == "Transfer(address,address,uint256)" && indexed == [true, true, false]
}

impl Processor<Log> for EvmEvents {
    fn tables(&self) -> &[Table] {
        &self.tables
    }

    fn process(&self, log: &Log) -> Result<Option<Record>, ProcessError> {
        let (Some(number), Some(hash), Some(tx_hash), Some(log_index)) = (
            log.block_number,
            log.block_hash,
            log.transaction_hash,
            log.log_index,
        ) else {
            return Err(ProcessError("log is still pending".into()));
        };
        let fail = |reason: String| {
            ProcessError(format!(
                "log {log_index} of transaction {tx_hash}: {reason}"
            ))
        };

        let topic = log.topic0().copied().unwrap_or_default();
        let table = *self
            .lookup
            .get(&(log.address(), topic))
            .ok_or_else(|| fail("no event is configured for it".into()))?;
        let EventDecoder { event, decoder } = &self.events[table];
        let mismatch = |reason: String| {
            fail(format!(
                "does not match `{}`: {reason}; check the types and which parameters are indexed",
                event.full_signature()
            ))
        };
        let decoded = decoder
            .decode_log_data(&log.inner.data)
            .map_err(|error| mismatch(error.to_string()))?;

        let mut values = Vec::with_capacity(event.inputs.len() + 1);
        values.push(Value::Bytes(log.address().to_vec()));
        let (mut indexed, mut body) = (decoded.indexed.into_iter(), decoded.body.into_iter());
        for input in &event.inputs {
            let next = if input.indexed {
                indexed.next()
            } else {
                body.next()
            };
            let value = next.expect("the decoder returns one value per parameter");
            values.push(
                to_value(value).map_err(|error| mismatch(format!("{}: {error}", input.name)))?,
            );
        }
        Ok(Some(Record {
            table,
            block: BlockRef {
                number,
                hash: BlockHash(hash.0),
            },
            tx_hash: tx_hash.0,
            log_index,
            values,
        }))
    }
}

/// `sqrtPriceX96` becomes `sqrt_price_x96`, since SQL folds upper case.
fn column_name(parameter: &str) -> String {
    let chars: Vec<char> = parameter.trim_matches('_').chars().collect();
    let mut name = String::new();
    for (index, c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() && index > 0 && chars[index - 1] != '_' {
            let after_lower = !chars[index - 1].is_ascii_uppercase();
            let before_lower = chars.get(index + 1).is_some_and(char::is_ascii_lowercase);
            if after_lower || before_lower {
                name.push('_');
            }
        }
        name.push(c.to_ascii_lowercase());
    }
    name
}

/// Whether a value of this type is stored in a topic as it is.
fn is_word(ty: &DynSolType) -> bool {
    !matches!(
        ty,
        DynSolType::String
            | DynSolType::Bytes
            | DynSolType::Array(_)
            | DynSolType::FixedArray(..)
            | DynSolType::Tuple(_)
    )
}

fn column_type(ty: &DynSolType) -> ColumnType {
    match ty {
        DynSolType::Bool => ColumnType::Bool,
        DynSolType::Int(bits) if *bits <= 64 => ColumnType::Int64,
        DynSolType::Uint(bits) if *bits < 64 => ColumnType::Int64,
        DynSolType::Int(_) => ColumnType::Int256,
        DynSolType::Uint(_) => ColumnType::Uint256,
        DynSolType::String => ColumnType::Text,
        DynSolType::Array(_) | DynSolType::FixedArray(..) | DynSolType::Tuple(_) => {
            ColumnType::Json
        }
        _ => ColumnType::Bytes,
    }
}

fn to_value(value: DynSolValue) -> Result<Value, String> {
    Ok(match value {
        DynSolValue::Bool(value) => Value::Bool(value),
        DynSolValue::Int(value, bits) => {
            check_int(value, bits)?;
            match i64::try_from(value) {
                Ok(value) if bits <= 64 => Value::Int64(value),
                _ => Value::Int256(value.to_string()),
            }
        }
        DynSolValue::Uint(value, bits) => {
            check_uint(value, bits)?;
            match i64::try_from(value) {
                Ok(value) if bits < 64 => Value::Int64(value),
                _ => Value::Int256(value.to_string()),
            }
        }
        DynSolValue::Address(address) => Value::Bytes(address.to_vec()),
        DynSolValue::FixedBytes(word, size) => Value::Bytes(word[..size].to_vec()),
        DynSolValue::Function(function) => Value::Bytes(function.to_vec()),
        DynSolValue::Bytes(bytes) => Value::Bytes(bytes),
        DynSolValue::String(text) => Value::Text(clean(text)),
        value => Value::Json(to_json(value)?.to_string()),
    })
}

/// Numbers become strings, since many JSON parsers round large ones.
fn to_json(value: DynSolValue) -> Result<serde_json::Value, String> {
    Ok(match value {
        DynSolValue::Array(values)
        | DynSolValue::FixedArray(values)
        | DynSolValue::Tuple(values) => {
            values.into_iter().map(to_json).collect::<Result<_, _>>()?
        }
        value => match to_value(value)? {
            Value::Bool(value) => value.into(),
            Value::Int64(value) => value.to_string().into(),
            Value::Int256(text) | Value::Text(text) | Value::Json(text) => text.into(),
            Value::Bytes(bytes) => hex::encode_prefixed(bytes).into(),
        },
    })
}

/// The decoder does not check that integers fit in their declared size.
fn check_uint(value: U256, bits: usize) -> Result<(), String> {
    if value.bit_len() <= bits {
        Ok(())
    } else {
        Err(format!("{value} is not a uint{bits}"))
    }
}

fn check_int(value: I256, bits: usize) -> Result<(), String> {
    let unused = 256 - bits;
    if (value << unused).asr(unused) == value {
        Ok(())
    } else {
        Err(format!("{value} is not an int{bits}"))
    }
}

/// A contract can put anything into a string. PostgreSQL cannot store NUL, so
/// it is replaced like invalid UTF-8, which the decoder has replaced already.
fn clean(text: String) -> String {
    if text.contains('\0') {
        text.replace('\0', "\u{fffd}")
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use alloy::primitives::{Bytes, LogData, address, b256, keccak256};

    use super::*;

    const CONTRACT: Address = address!("00000000000000000000000000000000000000cc");
    const FROM: Address = address!("00000000000000000000000000000000000000aa");
    const TO: Address = address!("00000000000000000000000000000000000000bb");
    const TRANSFER: &str =
        "Transfer(address indexed from_address, address indexed to_address, uint256 amount)";

    fn config(table: &str, event: &str) -> EventConfig {
        EventConfig {
            table: table.into(),
            contracts: vec![CONTRACT],
            event: event.into(),
        }
    }

    fn events(event: &str) -> Result<EvmEvents, String> {
        EvmEvents::new(&[config("t", event)]).map_err(|error| error.to_string())
    }

    fn log(topics: Vec<B256>, data: Vec<u8>) -> Log {
        Log {
            inner: alloy::primitives::Log {
                address: CONTRACT,
                data: LogData::new_unchecked(topics, Bytes::from(data)),
            },
            block_hash: Some(B256::repeat_byte(1)),
            block_number: Some(42),
            transaction_hash: Some(B256::repeat_byte(2)),
            log_index: Some(7),
            ..Log::default()
        }
    }

    /// Decodes a log whose parameters after the topics are given as words.
    fn decode(event: &str, indexed: &[B256], data: Vec<u8>) -> Result<Vec<Value>, String> {
        let events = events(event).unwrap();
        let mut topics = vec![events.events[0].event.selector()];
        topics.extend(indexed);
        let record = events.process(&log(topics, data));
        let mut values = record.map_err(|error| error.to_string())?.unwrap().values;
        assert_eq!(values.len(), events.tables()[0].columns.len());
        assert_eq!(values.remove(0), Value::Bytes(CONTRACT.to_vec()));
        Ok(values)
    }

    fn word(value: i64) -> [u8; 32] {
        I256::try_from(value).unwrap().to_be_bytes()
    }

    #[test]
    fn transfers_of_tokens_differ_from_those_of_nfts() {
        let transfer = |event: &str| events(event).unwrap().contracts()[0].is_token_transfer;
        assert!(transfer(TRANSFER));
        for event in [
            "Transfer(address indexed a, address indexed b, uint256 indexed id)",
            "Approval(address indexed a, address indexed b, uint256 amount)",
            "Transfer(address indexed a, address indexed b, uint128 amount)",
        ] {
            assert!(!transfer(event), "{event}");
        }
    }

    #[test]
    fn decodes_transfer_including_the_largest_amount() {
        let events = events(TRANSFER).unwrap();
        let topic = b256!("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef");
        assert_eq!(
            events.filters(),
            [EventFilter {
                contract: CONTRACT,
                topic
            }]
        );
        let names: Vec<_> = events.tables()[0].columns.iter().map(|c| &c.name).collect();
        assert_eq!(
            names,
            ["contract_address", "from_address", "to_address", "amount"]
        );
        let log = log(
            vec![topic, FROM.into_word(), TO.into_word()],
            U256::MAX.to_be_bytes_vec(),
        );
        assert_eq!(
            events.process(&log).unwrap().unwrap(),
            Record {
                table: 0,
                block: BlockRef {
                    number: 42,
                    hash: BlockHash([1; 32])
                },
                tx_hash: [2; 32],
                log_index: 7,
                values: vec![
                    Value::Bytes(CONTRACT.to_vec()),
                    Value::Bytes(FROM.to_vec()),
                    Value::Bytes(TO.to_vec()),
                    Value::Int256(U256::MAX.to_string()),
                ],
            }
        );
    }

    #[test]
    fn parameters_keep_their_order_when_only_some_are_indexed() {
        let values = decode(
            "E(uint8 a, address indexed b, int24 c, bool indexed d)",
            &[FROM.into_word(), B256::from(word(1))],
            [word(255), word(-5)].concat(),
        );
        assert_eq!(
            values.unwrap(),
            [
                Value::Int64(255),
                Value::Bytes(FROM.to_vec()),
                Value::Int64(-5),
                Value::Bool(true),
            ]
        );
    }

    #[test]
    fn every_type_has_a_column_type_that_fits_its_values() {
        for (ty, value, column, expected) in [
            (
                "uint56",
                DynSolValue::Uint(U256::from((1u64 << 56) - 1), 56),
                ColumnType::Int64,
                Value::Int64((1 << 56) - 1),
            ),
            (
                "uint64",
                DynSolValue::Uint(U256::from(u64::MAX), 64),
                ColumnType::Uint256,
                Value::Int256(u64::MAX.to_string()),
            ),
            (
                "int64",
                DynSolValue::Int(I256::try_from(i64::MIN).unwrap(), 64),
                ColumnType::Int64,
                Value::Int64(i64::MIN),
            ),
            (
                "int256",
                DynSolValue::Int(I256::MIN, 256),
                ColumnType::Int256,
                Value::Int256(I256::MIN.to_string()),
            ),
            (
                "uint",
                DynSolValue::Uint(U256::from(1), 256),
                ColumnType::Uint256,
                Value::Int256("1".into()),
            ),
            (
                "bytes4",
                DynSolValue::FixedBytes(B256::repeat_byte(5), 4),
                ColumnType::Bytes,
                Value::Bytes(vec![5; 4]),
            ),
            (
                "bytes",
                DynSolValue::Bytes(vec![]),
                ColumnType::Bytes,
                Value::Bytes(vec![]),
            ),
            (
                "string",
                DynSolValue::String("a\0b\t한".into()),
                ColumnType::Text,
                Value::Text("a\u{fffd}b\t한".into()),
            ),
            (
                "(uint256 x, (bool y, string z)[] w)",
                DynSolValue::Tuple(vec![
                    DynSolValue::Uint(U256::MAX, 256),
                    DynSolValue::Array(vec![DynSolValue::Tuple(vec![
                        DynSolValue::Bool(true),
                        DynSolValue::String("\0\"".into()),
                    ])]),
                ]),
                ColumnType::Json,
                Value::Json(format!(r#"["{}",[[true,"{}\""]]]"#, U256::MAX, '\u{fffd}')),
            ),
            (
                "bytes2[2]",
                DynSolValue::FixedArray(vec![DynSolValue::FixedBytes(B256::ZERO, 2); 2]),
                ColumnType::Json,
                Value::Json(r#"["0x0000","0x0000"]"#.into()),
            ),
        ] {
            let event = format!("E({ty} value)");
            assert_eq!(
                events(&event).unwrap().tables()[0].columns[1].ty,
                column,
                "{ty}"
            );
            let data = DynSolValue::Tuple(vec![value]).abi_encode_params();
            assert_eq!(decode(&event, &[], data).unwrap(), [expected], "{ty}");
        }
    }

    #[test]
    fn indexed_dynamic_values_are_stored_as_their_hash() {
        let event = "E(string indexed name, uint256[] indexed ids)";
        let columns = events(event).unwrap().tables()[0].columns.clone();
        assert_eq!(columns[1].name, "name_hash");
        assert_eq!(columns[2].name, "ids_hash");
        assert!(columns.iter().all(|column| column.ty == ColumnType::Bytes));
        let topics = [keccak256("x"), keccak256("y")];
        assert_eq!(
            decode(event, &topics, vec![]).unwrap(),
            topics.map(|topic| Value::Bytes(topic.to_vec()))
        );
    }

    #[test]
    fn logs_that_do_not_fit_the_signature_are_errors() {
        // ERC-721 has the same signature hash but indexes the token id as well.
        let topics = [FROM.into_word(), TO.into_word(), B256::ZERO];
        let error = decode(TRANSFER, &topics, vec![]).unwrap_err();
        assert!(error.contains("indexed"), "{error}");
        assert!(decode(TRANSFER, &topics[..2], vec![0; 31]).is_err());

        for (ty, value) in [
            ("uint8", 256),
            ("int8", 128),
            ("int8", -129),
            ("uint56", -1),
        ] {
            let error = decode(&format!("E({ty} v)"), &[], word(value).into()).unwrap_err();
            assert!(error.contains("is not a"), "{error}");
        }

        let events = events(TRANSFER).unwrap();
        assert!(events.process(&log(vec![B256::ZERO], vec![])).is_err());
        let mut pending = log(vec![], vec![]);
        pending.block_hash = None;
        assert!(events.process(&pending).is_err());
    }

    #[test]
    fn invalid_events_are_refused() {
        for (event, reason) in [
            ("E(uint256)", "name"),
            ("E(uint256 a) anonymous", "anonymous"),
            ("E(IERC20 token)", "IERC20"),
            ("E(uint7 a)", "uint7"),
            ("Transfer", "expected"),
            (
                "E(bool indexed a, bool indexed b, bool indexed c, bool indexed d)",
                "topic",
            ),
        ] {
            let error = events(event).unwrap_err();
            assert!(error.contains(reason), "{event}: {error}");
        }
        // One log cannot go into two tables.
        let twice = [config("a", TRANSFER), config("b", TRANSFER)];
        assert!(EvmEvents::new(&twice).is_err());
        let nowhere = EventConfig {
            contracts: vec![],
            ..config("a", TRANSFER)
        };
        assert!(EvmEvents::new(&[nowhere]).is_err());
    }

    #[test]
    fn fingerprint_ignores_order_but_not_content() {
        let fingerprint = |configs: &[EventConfig]| EvmEvents::new(configs).unwrap().fingerprint();
        let (a, b) = (config("a", TRANSFER), config("b", "Ping(uint a)"));
        let original = fingerprint(&[a.clone(), b.clone()]);
        assert_eq!(original, fingerprint(&[b.clone(), a.clone()]));
        assert_eq!(
            fingerprint(&[config("b", "event Ping(uint256 a)")]),
            fingerprint(std::slice::from_ref(&b))
        );
        for changed in [
            config("c", "Ping(uint a)"),
            config("b", "Ping(uint renamed)"),
            EventConfig {
                contracts: vec![FROM],
                ..b
            },
        ] {
            assert_ne!(original, fingerprint(&[a.clone(), changed]));
        }
    }

    #[test]
    fn column_names_are_snake_case() {
        for (parameter, expected) in [
            ("amount", "amount"),
            ("_from", "from"),
            ("sqrtPriceX96", "sqrt_price_x96"),
            ("amount0In", "amount0_in"),
            ("tokenID", "token_id"),
            ("URIHash", "uri_hash"),
            ("from_address", "from_address"),
        ] {
            assert_eq!(column_name(parameter), expected);
        }
    }
}
