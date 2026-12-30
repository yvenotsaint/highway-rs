//! What an account can hold, and the names for it.

use std::cmp::Ordering;
use std::time::Duration;

use hw_crypto_priv::{balance_item, position_item, total_item, Kind, Margin, Slot};
use hw_types::Names;

/// The answers that together have everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    Positions,
    /// Coins and totals.
    Balances,
}

impl hw_crypto_priv::Part for Part {
    fn kind(self) -> Kind {
        match self {
            Self::Positions => Kind::Position,
            Self::Balances => Kind::Cash,
        }
    }

    /// An answer can be given while a settlement runs, so two must lack a position. Coins are
    /// never closed by absence: the program asks for each one that is missing.
    fn looks(self) -> u32 {
        match self {
            Self::Positions => 2,
            Self::Balances => 1,
        }
    }

    fn longest_silence(self) -> Duration {
        Duration::from_secs(match self {
            Self::Positions => 20,
            Self::Balances => 35,
        })
    }
}

/// A position. Its instrument alone says which one it is; the rest is only for [`Names`].
#[derive(Debug, Clone)]
pub(crate) struct Contract {
    pub(crate) name: String,
    /// The currency of profit and margins. Empty if the instrument is not in the list.
    pub(crate) currency: String,
    /// What the size counts.
    pub(crate) unit: String,
}

impl PartialEq for Contract {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for Contract {}

impl PartialOrd for Contract {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Contract {
    fn cmp(&self, other: &Self) -> Ordering {
        self.name.cmp(&other.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holding {
    Position(Contract),
    Coin(String),
    /// The whole account in dollars, with cross collateral.
    CrossTotal,
    /// The margin account of one currency.
    CoinTotal(String),
}

impl hw_crypto_priv::Holding for Holding {
    type Part = Part;

    fn part(&self) -> Part {
        match self {
            Self::Position(_) => Part::Positions,
            Self::Coin(_) | Self::CrossTotal | Self::CoinTotal(_) => Part::Balances,
        }
    }

    fn item(&self) -> String {
        match self {
            Self::Position(contract) => {
                position_item(&contract.name, None, Slot::Net, Margin::Cross)
            }
            Self::Coin(coin) => balance_item("MAIN", coin),
            Self::CrossTotal => total_item("CROSS", "USD"),
            Self::CoinTotal(coin) => total_item("SEG", coin),
        }
    }

    fn names(&self) -> Names {
        let (code, currency, unit) = match self {
            Self::Position(contract) => (
                contract.name.as_str(),
                contract.currency.as_str(),
                contract.unit.as_str(),
            ),
            Self::Coin(coin) => (coin.as_str(), coin.as_str(), ""),
            Self::CrossTotal => ("", "USD", ""),
            Self::CoinTotal(coin) => ("", coin.as_str(), ""),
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
    use hw_crypto::sanitize_symbol;
    use hw_crypto_priv::Holding as _;

    use super::*;

    fn position(name: &str) -> Holding {
        Holding::Position(Contract {
            name: name.to_string(),
            currency: "BTC".to_string(),
            unit: "USD".to_string(),
        })
    }

    #[test]
    fn every_holding_has_a_path_of_its_own_and_positions_that_of_their_price() {
        for (holding, item) in [
            (position("BTC-PERPETUAL"), "POS_BTC-PERPETUAL"),
            (position("BTC_USDC-PERPETUAL"), "POS_BTC_USDC-PERPETUAL"),
            (
                position("AVAX_USDC-30DEC26-4d8-C"),
                "POS_AVAX_USDC-30DEC26-4D8-C",
            ),
            (Holding::Coin("USDC".into()), "CASH_MAIN_USDC"),
            (Holding::CoinTotal("USD".into()), "CASH_TOTAL_SEG_USD"),
            (Holding::CrossTotal, "CASH_TOTAL_CROSS_USD"),
        ] {
            assert_eq!(holding.item(), item);
        }
        // The same name function as for the public prices.
        let name = "AVAX_USDC-30DEC26-4d8-C";
        assert_eq!(
            position(name).item(),
            format!("POS_{}", sanitize_symbol(name))
        );
        // A longer name than fits keeps a hash of the whole one.
        assert_eq!(
            position("INVENTED-LONG-NAME-FS-26MAR27_PERP").item().len(),
            32
        );
    }

    #[test]
    fn a_position_is_the_same_one_whatever_is_known_about_it() {
        let unknown = Holding::Position(Contract {
            name: "BTC-PERPETUAL".into(),
            currency: String::new(),
            unit: String::new(),
        });
        assert_eq!(unknown, position("BTC-PERPETUAL"));
    }
}
