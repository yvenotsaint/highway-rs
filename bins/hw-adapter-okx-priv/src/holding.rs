//! What an account can hold, and the names for it.

use std::time::Duration;

use hw_crypto_priv::{balance_item, position_item, total_item, Kind, Margin, Slot};
use hw_types::Names;

/// The answers that together have everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    Positions,
    /// Coins and totals of the trading account.
    Trading,
    /// The coins of the funding account.
    Funding,
}

impl hw_crypto_priv::Part for Part {
    fn kind(self) -> Kind {
        match self {
            Self::Positions => Kind::Position,
            Self::Trading | Self::Funding => Kind::Cash,
        }
    }

    /// OKX does not say that an answer already has the change of a moment ago.
    fn looks(self) -> u32 {
        match self {
            Self::Positions | Self::Trading => 2,
            Self::Funding => 1,
        }
    }

    fn longest_silence(self) -> Duration {
        Duration::from_secs(match self {
            Self::Positions | Self::Trading => 30,
            Self::Funding => 120,
        })
    }
}

/// With the names of the exchange, exactly.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holding {
    /// In a swap, a future or an option. OKX can have several that differ only in the currency of
    /// their margin. Nobody has seen that, so they have one path, and are stale if it happens.
    Contract {
        instrument: String,
        currency: String,
        slot: Slot,
        margin: Margin,
    },
    /// Spot with margin. There each of the two currencies can be the margin.
    SpotMargin {
        pair: String,
        currency: String,
        margin: Margin,
    },
    Trading(String),
    Funding(String),
    /// The whole trading account in dollars.
    Total,
    /// The margin for one currency, in accounts where each has its own.
    CurrencyTotal(String),
}

impl hw_crypto_priv::Holding for Holding {
    type Part = Part;

    fn part(&self) -> Part {
        match self {
            Self::Contract { .. } | Self::SpotMargin { .. } => Part::Positions,
            Self::Trading(_) | Self::Total | Self::CurrencyTotal(_) => Part::Trading,
            Self::Funding(_) => Part::Funding,
        }
    }

    fn item(&self) -> String {
        match self {
            Self::Contract {
                instrument,
                slot,
                margin,
                ..
            } => position_item(instrument, None, *slot, *margin),
            Self::SpotMargin {
                pair,
                currency,
                margin,
            } => position_item(pair, Some(currency), Slot::Net, *margin),
            Self::Trading(coin) => balance_item("UTA", coin),
            Self::Funding(coin) => balance_item("FUND", coin),
            Self::Total => total_item("UTA", "USD"),
            // Not UTA: a coin with the name USD would meet the total of the whole account.
            Self::CurrencyTotal(coin) => total_item("UTACCY", coin),
        }
    }

    fn names(&self) -> Names {
        let (code, currency, unit) = match self {
            Self::Contract {
                instrument,
                currency,
                ..
            } => (instrument.as_str(), currency.as_str(), "contract"),
            Self::SpotMargin { pair, currency, .. } => {
                let base = pair.split_once('-').map_or("", |(base, _)| base);
                (pair.as_str(), currency.as_str(), base)
            }
            Self::Trading(coin) | Self::Funding(coin) => (coin.as_str(), coin.as_str(), ""),
            Self::Total => ("", "USD", ""),
            Self::CurrencyTotal(coin) => ("", coin.as_str(), ""),
        };
        Names {
            code: code.to_string(),
            name: String::new(),
            currency: currency.to_string(),
            unit: unit.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::Holding as _;

    use super::*;

    #[test]
    fn every_holding_has_a_path_of_its_own() {
        let contract = |instrument: &str, slot, margin| Holding::Contract {
            instrument: instrument.into(),
            currency: "USDT".into(),
            slot,
            margin,
        };
        let spot = |currency: &str| Holding::SpotMargin {
            pair: "BTC-USDT".into(),
            currency: currency.into(),
            margin: Margin::Isolated,
        };
        let usd = || "USD".to_string();
        for (holding, item) in [
            (
                contract("BTC-USDT-SWAP", Slot::Short, Margin::Cross),
                "POS_BTC-USDT-SWAP_S",
            ),
            (
                contract("BTC-USDT-SWAP", Slot::Net, Margin::Isolated),
                "POS_BTC-USDT-SWAP_I",
            ),
            (spot("BTC"), "POS_BTC-USDT_BTC_I"),
            (spot("USDT"), "POS_BTC-USDT_USDT_I"),
            (Holding::Trading(usd()), "CASH_UTA_USD"),
            (Holding::Funding(usd()), "CASH_FUND_USD"),
            (Holding::Total, "CASH_TOTAL_UTA_USD"),
            (Holding::CurrencyTotal(usd()), "CASH_TOTAL_UTACCY_USD"),
        ] {
            assert_eq!(holding.item(), item);
        }
        // The longest name on OKX.
        let long = contract(
            "ANTHROPIC-USD_UM_XPERP-310912",
            Slot::Long,
            Margin::Isolated,
        );
        assert_eq!(long.item().len(), 32);
        assert!(long.item().ends_with("_L_I"));
        assert_eq!(long.names().code, "ANTHROPIC-USD_UM_XPERP-310912");
    }
}
