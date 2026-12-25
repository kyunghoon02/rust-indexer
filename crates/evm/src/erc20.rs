use alloy::{primitives::B256, rpc::types::Log, sol, sol_types::SolEvent};
use indexer_core::{
    BlockHash, BlockRef, Column, ColumnType, ProcessError, Processor, Record, Value,
};

sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

/// Decodes ERC-20 `Transfer` events.
#[derive(Debug, Clone, Copy, Default)]
pub struct Erc20Transfer;

impl Erc20Transfer {
    pub const TOPIC: B256 = Transfer::SIGNATURE_HASH;
}

const COLUMNS: &[Column] = &[
    Column {
        name: "from_address",
        ty: ColumnType::Bytes,
    },
    Column {
        name: "to_address",
        ty: ColumnType::Bytes,
    },
    Column {
        name: "amount",
        ty: ColumnType::Uint256,
    },
];

impl Processor<Log> for Erc20Transfer {
    fn columns(&self) -> &'static [Column] {
        COLUMNS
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

        // ERC-721 shares this signature hash but indexes the token id as well.
        let data = &log.inner.data;
        if data.topics().len() != 3 || data.data.len() != 32 {
            return Err(fail(format!(
                "not an ERC-20 Transfer ({} topics, {} data bytes); is the contract an ERC-721?",
                data.topics().len(),
                data.data.len()
            )));
        }
        let event = Transfer::decode_log_data(data).map_err(|error| fail(error.to_string()))?;

        Ok(Some(Record {
            block: BlockRef {
                number,
                hash: BlockHash(hash.0),
            },
            tx_hash: tx_hash.0,
            log_index,
            values: vec![
                Value::Bytes(event.from.to_vec()),
                Value::Bytes(event.to.to_vec()),
                Value::Uint256(event.value.to_string()),
            ],
        }))
    }
}

#[cfg(test)]
mod tests {
    use alloy::primitives::{Address, Bytes, LogData, U256, address, b256};

    use super::*;

    const FROM: Address = address!("00000000000000000000000000000000000000aa");
    const TO: Address = address!("00000000000000000000000000000000000000bb");

    fn log(topics: Vec<B256>, data: Vec<u8>) -> Log {
        Log {
            inner: alloy::primitives::Log {
                address: Address::ZERO,
                data: LogData::new_unchecked(topics, Bytes::from(data)),
            },
            block_hash: Some(B256::repeat_byte(1)),
            block_number: Some(42),
            transaction_hash: Some(B256::repeat_byte(2)),
            log_index: Some(7),
            ..Log::default()
        }
    }

    #[test]
    fn topic_matches_the_published_signature_hash() {
        assert_eq!(
            Erc20Transfer::TOPIC,
            b256!("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
        );
    }

    #[test]
    fn decodes_transfer_including_the_largest_amount() {
        let log = log(
            vec![Erc20Transfer::TOPIC, FROM.into_word(), TO.into_word()],
            U256::MAX.to_be_bytes_vec(),
        );
        let record = Erc20Transfer.process(&log).unwrap().unwrap();
        assert_eq!(
            record,
            Record {
                block: BlockRef {
                    number: 42,
                    hash: BlockHash([1; 32])
                },
                tx_hash: [2; 32],
                log_index: 7,
                values: vec![
                    Value::Bytes(FROM.to_vec()),
                    Value::Bytes(TO.to_vec()),
                    Value::Uint256(U256::MAX.to_string()),
                ],
            }
        );
        assert_eq!(record.values.len(), Erc20Transfer.columns().len());
    }

    #[test]
    fn rejects_erc721_and_pending_logs() {
        let nft = log(
            vec![
                Erc20Transfer::TOPIC,
                FROM.into_word(),
                TO.into_word(),
                B256::ZERO,
            ],
            vec![],
        );
        let error = Erc20Transfer.process(&nft).unwrap_err().to_string();
        assert!(error.contains("ERC-721"), "{error}");

        let mut pending = log(
            vec![Erc20Transfer::TOPIC, FROM.into_word(), TO.into_word()],
            vec![0; 32],
        );
        pending.block_hash = None;
        assert!(Erc20Transfer.process(&pending).is_err());
    }
}
