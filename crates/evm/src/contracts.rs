//! What contracts say about themselves.

use alloy::{
    dyn_abi::DynSolType,
    network::TransactionBuilder,
    primitives::{Address, U256, hex},
    providers::{DynProvider, Provider},
    rpc::types::TransactionRequest,
    transports::TransportError,
};
use indexer_core::Description;
use tracing::warn;

use crate::{failure::Failure, source::EvmSource};

const NAME: [u8; 4] = hex!("06fdde03");
const SYMBOL: [u8; 4] = hex!("95d89b41");
const DECIMALS: [u8; 4] = hex!("313ce567");

/// Names are only shown to people, but contracts can return any text.
const MAX_CHARS: usize = 100;

impl EvmSource {
    /// Asks a contract for its name, symbol and decimals. What it does not say
    /// is left out, and so is what no endpoint could tell for now.
    pub async fn describe(&self, contract: Address) -> Description {
        let (name, symbol, decimals) = tokio::join!(
            self.ask(contract, NAME),
            self.ask(contract, SYMBOL),
            self.ask(contract, DECIMALS),
        );
        Description {
            name: name.as_deref().and_then(text),
            symbol: symbol.as_deref().and_then(text),
            decimals: decimals.as_deref().and_then(small_number),
        }
    }

    /// Calls a function without parameters on the latest block.
    async fn ask(&self, contract: Address, function: [u8; 4]) -> Option<Vec<u8>> {
        let request = |provider: DynProvider| async move {
            // Some nodes only know the older name of the field, `data`.
            let request = TransactionRequest::default()
                .with_to(contract)
                .with_input(function)
                .with_input_and_data();
            match provider.call(request).latest().await {
                Ok(output) => Ok(Some(output.to_vec())),
                Err(error) if is_revert(&error) => Ok(None),
                Err(error) => Err(Failure::Rpc(error)),
            }
        };
        let answer = self.endpoints.call(request).await;
        answer.unwrap_or_else(|error| {
            let function = hex::encode(function);
            warn!(%contract, function, %error, "could not call the contract");
            None
        })
    }
}

/// Whether the contract itself refused, for example because it does not have
/// the function. Nodes use different codes for that.
fn is_revert(error: &TransportError) -> bool {
    error
        .as_error_resp()
        .is_some_and(|payload| payload.code == 3 || payload.message.contains("revert"))
}

/// Text as `string`, or as `bytes32` from some old tokens.
fn text(output: &[u8]) -> Option<String> {
    let text = if output.len() == 32 {
        let end = output.iter().rposition(|byte| *byte != 0)? + 1;
        String::from_utf8(output[..end].to_vec()).ok()?
    } else {
        let value = DynSolType::String.abi_decode(output).ok()?;
        value.as_str()?.to_owned()
    };
    // PostgreSQL cannot store the character with the number zero.
    let text = text.chars().filter(|char| !char.is_control());
    let text: String = text.take(MAX_CHARS).collect();
    (!text.is_empty()).then_some(text)
}

fn small_number(output: &[u8]) -> Option<u8> {
    let number = U256::from_be_slice(output.get(..32)?);
    u8::try_from(number).ok()
}

#[cfg(test)]
mod tests {
    use alloy::dyn_abi::DynSolValue;

    use super::*;

    fn string(text: &str) -> Vec<u8> {
        DynSolValue::String(text.into()).abi_encode()
    }

    #[test]
    fn text_is_read_as_string_or_bytes32() {
        assert_eq!(text(&string("USD Coin")).as_deref(), Some("USD Coin"));
        // For example `symbol()` of MKR.
        let mut word = [0; 32];
        word[..3].copy_from_slice(b"MKR");
        assert_eq!(text(&word).as_deref(), Some("MKR"));
        // Whatever contracts return, it has to fit into the database.
        let odd = string("Reliability\0Token\n");
        assert_eq!(text(&odd).as_deref(), Some("ReliabilityToken"));
        let long = text(&string(&"é".repeat(5_000))).unwrap();
        assert_eq!(long.chars().count(), MAX_CHARS);
    }

    #[test]
    fn unusable_text_is_left_out() {
        let mut endless = string("abc");
        endless[63] = 0xff;
        for output in [&[][..], &[0; 32], &[0xff; 32], &[1; 7], &endless] {
            assert_eq!(text(output), None, "{output:?}");
        }
        assert_eq!(text(&string("")), None);
        assert_eq!(text(&string("\0")), None);
    }

    #[test]
    fn decimals_are_not_cut_off() {
        let word = |number: U256| number.to_be_bytes::<32>();
        for number in [0, 6, 18, 255] {
            assert_eq!(small_number(&word(U256::from(number))), Some(number));
        }
        for number in [U256::from(256), U256::MAX] {
            assert_eq!(small_number(&word(number)), None);
        }
        assert_eq!(small_number(&[]), None);
        assert_eq!(small_number(&[6]), None);
    }
}
