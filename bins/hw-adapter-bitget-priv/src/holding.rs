//! What an account can hold, and the names for it.

use std::time::Duration;

use hw_crypto_priv::{balance_item, position_item, total_item, Kind, Margin, Slot};
use hw_types::Names;

/// The three lists of futures positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Category {
    Usdt,
    Usdc,
    Coin,
}

impl Category {
    pub(crate) const ALL: [Self; 3] = [Self::Usdt, Self::Usdc, Self::Coin];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Usdt => "USDT-FUTURES",
            Self::Usdc => "USDC-FUTURES",
            Self::Coin => "COIN-FUTURES",
        }
    }

    /// The coin that secures a position and counts its profit. `None` for the coin-margined
    /// ones, whose sizes are not published.
    pub(crate) fn margin_coin(self) -> Option<&'static str> {
        match self {
            Self::Usdt => Some("USDT"),
            Self::Usdc => Some("USDC"),
            Self::Coin => None,
        }
    }
}

/// The answers that together have everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    Positions(Category),
    /// Coins and totals of the unified trading account.
    Trading,
    /// The coins of the funding account.
    Funding,
}

impl Part {
    pub(crate) const ALL: [Self; 5] = [
        Self::Positions(Category::Usdt),
        Self::Positions(Category::Usdc),
        Self::Positions(Category::Coin),
        Self::Trading,
        Self::Funding,
    ];

    pub(crate) fn is_positions(self) -> bool {
        matches!(self, Self::Positions(_))
    }
}

/// The age limits of the parts.
const TRADING_AGE: Duration = Duration::from_secs(30);
const FUNDING_AGE: Duration = Duration::from_secs(180);

/// Tests wait for the limits, so theirs are a sixth.
const fn age(real: Duration) -> Duration {
    if cfg!(test) {
        Duration::from_secs(real.as_secs() / 6)
    } else {
        real
    }
}

impl hw_crypto_priv::Part for Part {
    fn kind(self) -> Kind {
        match self {
            Self::Positions(_) => Kind::Position,
            Self::Trading | Self::Funding => Kind::Cash,
        }
    }

    /// A missing holding is closed only after its own proof, see [`crate::proof`]. Until then
    /// the program lists it as unclear, so one load is enough here.
    fn looks(self) -> u32 {
        1
    }

    fn longest_silence(self) -> Duration {
        match self {
            Self::Positions(_) | Self::Trading => age(TRADING_AGE),
            Self::Funding => age(FUNDING_AGE),
        }
    }
}

/// With the names of the exchange, exactly.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holding {
    /// A futures position.
    Contract {
        category: Category,
        symbol: String,
        slot: Slot,
        margin: Margin,
    },
    Trading(String),
    Funding(String),
    /// The whole unified trading account in dollars.
    Total,
}

impl hw_crypto_priv::Holding for Holding {
    type Part = Part;

    fn part(&self) -> Part {
        match self {
            Self::Contract { category, .. } => Part::Positions(*category),
            Self::Trading(_) | Self::Total => Part::Trading,
            Self::Funding(_) => Part::Funding,
        }
    }

    fn item(&self) -> String {
        match self {
            Self::Contract {
                symbol,
                slot,
                margin,
                ..
            } => position_item(symbol, None, *slot, *margin),
            Self::Trading(coin) => balance_item("UTA", coin),
            Self::Funding(coin) => balance_item("FUND", coin),
            Self::Total => total_item("UTA", "USD"),
        }
    }

    fn names(&self) -> Names {
        let (code, currency) = match self {
            Self::Contract {
                category, symbol, ..
            } => (symbol.as_str(), category.margin_coin().unwrap_or("")),
            Self::Trading(coin) | Self::Funding(coin) => (coin.as_str(), coin.as_str()),
            Self::Total => ("", "USD"),
        };
        Names {
            code: code.to_string(),
            name: String::new(),
            currency: currency.to_string(),
            unit: String::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::{Holding as _, Part as _};

    use super::*;

    #[test]
    fn every_holding_has_a_path_of_its_own() {
        let contract = |symbol: &str, slot, margin| Holding::Contract {
            category: Category::Usdt,
            symbol: symbol.into(),
            slot,
            margin,
        };
        let coin = |name: &str| Holding::Trading(name.into());
        for (holding, item) in [
            (
                contract("ACMEUSDT", Slot::Net, Margin::Cross),
                "POS_ACMEUSDT",
            ),
            (
                contract("ACMEUSDT", Slot::Short, Margin::Isolated),
                "POS_ACMEUSDT_S_I",
            ),
            (
                contract("ACMEUSD_CM", Slot::Long, Margin::Cross),
                "POS_ACMEUSD_CM_L",
            ),
            (coin("rACME"), "CASH_UTA_RACME"),
            (Holding::Funding("USDC".into()), "CASH_FUND_USDC"),
            (Holding::Total, "CASH_TOTAL_UTA_USD"),
        ] {
            assert_eq!(holding.item(), item);
        }
        let items: std::collections::BTreeSet<String> = ["STC", "$STC", "Cash+", "CASH"]
            .into_iter()
            .map(|name| coin(name).item())
            .collect();
        assert_eq!(items.len(), 4, "{items:?}");
    }

    #[test]
    fn the_age_limits_are_a_sixth_of_the_real_ones_here() {
        assert_eq!((TRADING_AGE.as_secs(), FUNDING_AGE.as_secs()), (30, 180));
        assert_eq!(Part::Trading.longest_silence().as_secs(), 5);
        assert_eq!(Part::Funding.longest_silence().as_secs(), 30);
    }
}
