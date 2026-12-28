//! Addresses of well-known tokens, so that a config can use their symbols.

use alloy::primitives::{Address, address};

/// Tokens on Ethereum. Anyone can deploy a token called USDC, so a symbol says
/// nothing without a list. In December 2026, each of these addresses was the
/// one that CoinGecko lists, and the contract returned the same symbol.
const ETHEREUM: [(&str, Address); 30] = [
    ("USDT", address!("dAC17F958D2ee523a2206206994597C13D831ec7")),
    ("USDC", address!("A0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48")),
    ("WETH", address!("C02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2")),
    ("WBTC", address!("2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599")),
    (
        "cbBTC",
        address!("cbB7C0000aB88B473b1f5aFd9ef808440eed33Bf"),
    ),
    ("DAI", address!("6B175474E89094C44Da98b954EedeAC495271d0F")),
    ("USDS", address!("dC035D45d973E3EC169d2276DDab16f1e407384F")),
    ("USDe", address!("4c9EDD5852cd905f086C759E8383e09bff1E68B3")),
    (
        "sUSDe",
        address!("9D39A5DE30e57443BfF2A8307A4256c8797A3497"),
    ),
    (
        "PYUSD",
        address!("6c3ea9036406852006290770BEdFcAbA0e23A0e8"),
    ),
    (
        "stETH",
        address!("ae7ab96520DE3A18E5e111B5EaAb095312D7fE84"),
    ),
    (
        "wstETH",
        address!("7f39C581F595B53c5cb19bD0b3f8dA6c935E2Ca0"),
    ),
    (
        "weETH",
        address!("Cd5fE23C85820F7B72D0926FC9b05b43E359b7ee"),
    ),
    ("rETH", address!("ae78736Cd615f374D3085123A210448E74Fc6393")),
    ("LINK", address!("514910771AF9Ca656af840dff83E8264EcF986CA")),
    ("UNI", address!("1f9840a85d5aF5bf1D1762F925BDADdC4201F984")),
    ("AAVE", address!("7Fc66500c84A76Ad7e9c93437bFc5Ac33E2DDaE9")),
    ("LDO", address!("5A98FcBEA516Cf06857215779Fd812CA3beF1B32")),
    ("CRV", address!("D533a949740bb3306d119CC777fa900bA034cd52")),
    ("COMP", address!("c00e94Cb662C3520282E6f5717214004A7f26888")),
    ("SKY", address!("56072C95FAA701256059aa122697B133aDEd9279")),
    ("MKR", address!("9f8F72aA9304c8B593d555F12eF6589cC3A579A2")),
    ("ENS", address!("C18360217D8F7Ab5e7c516566761Ea12Ce7F9D72")),
    ("ENA", address!("57e114B691Db790C35207b2e685D4A43181e6061")),
    ("ONDO", address!("fAbA6f8e4a5E8Ab82F62fe7C39859FA577269BE3")),
    ("GRT", address!("c944E90C64B2c07662A292be6244BDf05Cda44a7")),
    ("ARB", address!("B50721BCf8d664c30412Cfbc6cf7a15145234ad1")),
    ("POL", address!("455e53CBB86018Ac2B8092FdCd39d8444aFFC3F6")),
    ("SHIB", address!("95aD61b0a150d79219dCF64E1E6Cc01f0B64C4cE")),
    ("PEPE", address!("6982508145454Ce325dDbE47a25d4ec3d2311933")),
];

/// The well-known tokens of a chain by symbol.
pub fn known_tokens(chain_id: u64) -> &'static [(&'static str, Address)] {
    match chain_id {
        1 => &ETHEREUM,
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn symbols_and_addresses_are_unique() {
        // Tables are named after the symbol in lower case.
        let symbols: HashSet<_> = ETHEREUM.iter().map(|(s, _)| s.to_lowercase()).collect();
        let addresses: HashSet<_> = ETHEREUM.iter().map(|(_, address)| address).collect();
        assert_eq!(symbols.len(), ETHEREUM.len());
        assert_eq!(addresses.len(), ETHEREUM.len());
    }
}
