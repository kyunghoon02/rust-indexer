//! Ethereum-compatible JSON-RPC source and ERC-20 decoding.

mod erc20;
mod source;
mod throttle;

pub use erc20::Erc20Transfer;
pub use source::{EvmSource, EvmSourceConfig, Finality, Verification};
