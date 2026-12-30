//! What an account can hold, and the names for it.

use std::time::Duration;

use hw_crypto_priv::{balance_item, position_item, total_item, Kind, Margin, Slot};
use hw_types::Names;

/// The answers that together have everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    /// Contracts whose profit is in a stable coin.
    Linear,
    /// Contracts whose profit is in the coin itself.
    Inverse,
    Options,
    /// Coins and totals of the unified account.
    Unified,
    /// The coins of the funding wallet.
    Funding,
}

impl hw_crypto_priv::Part for Part {
    fn kind(self) -> Kind {
        match self {
            Self::Linear | Self::Inverse | Self::Options => Kind::Position,
            Self::Unified | Self::Funding => Kind::Cash,
        }
    }

    /// Bybit says that an answer can be older than the one before, and rows can move between the
    /// pages of a list while it is read.
    fn looks(self) -> u32 {
        2
    }

    fn longest_silence(self) -> Duration {
        Duration::from_secs(match self {
            Self::Linear | Self::Inverse | Self::Options | Self::Unified => 30,
            Self::Funding => 180,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Category {
    Linear,
    Inverse,
    Option,
}

impl Category {
    /// As the exchange writes it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Linear => "linear",
            Self::Inverse => "inverse",
            Self::Option => "option",
        }
    }

    pub(crate) fn of(name: &str) -> Option<Self> {
        let all = [Self::Linear, Self::Inverse, Self::Option];
        all.into_iter().find(|category| category.name() == name)
    }
}

/// With the names of the exchange, exactly.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holding {
    /// The margin mode is that of the whole account, so it is not part of the name.
    Contract {
        category: Category,
        symbol: String,
        /// The currency of its profit and its margins.
        settle: String,
        slot: Slot,
    },
    Unified(String),
    Funding(String),
    /// The whole unified account in dollars.
    Total,
}

impl hw_crypto_priv::Holding for Holding {
    type Part = Part;

    fn part(&self) -> Part {
        match self {
            Self::Contract { category, .. } => match category {
                Category::Linear => Part::Linear,
                Category::Inverse => Part::Inverse,
                Category::Option => Part::Options,
            },
            Self::Unified(_) | Self::Total => Part::Unified,
            Self::Funding(_) => Part::Funding,
        }
    }

    fn item(&self) -> String {
        match self {
            Self::Contract { symbol, slot, .. } => {
                position_item(symbol, None, *slot, Margin::Cross)
            }
            Self::Unified(coin) => balance_item("UTA", coin),
            Self::Funding(coin) => balance_item("FUND", coin),
            Self::Total => total_item("UTA", "USD"),
        }
    }

    fn names(&self) -> Names {
        let (code, currency, unit) = match self {
            Self::Contract {
                category,
                symbol,
                settle,
                ..
            } => {
                let unit = match category {
                    Category::Linear | Category::Option => base_of(symbol, settle),
                    Category::Inverse => "USD",
                };
                (symbol.as_str(), settle.as_str(), unit)
            }
            Self::Unified(coin) | Self::Funding(coin) => (coin.as_str(), coin.as_str(), ""),
            Self::Total => ("", "USD", ""),
        };
        Names {
            code: code.to_string(),
            name: String::new(),
            currency: currency.to_string(),
            unit: unit.to_string(),
        }
    }
}

/// The coin in which sizes are counted: `BTC` in `BTCUSDT`, `BTCUSDT-26MAR27`, `BTCPERP`,
/// `BTC-26MAR27` and `BTC-26MAR27-90000-C-USDT`.
fn base_of<'a>(symbol: &'a str, settle: &str) -> &'a str {
    let start = symbol.split_once('-').map_or(symbol, |(start, _)| start);
    let base = start.strip_suffix(settle);
    base.or_else(|| start.strip_suffix("PERP")).unwrap_or(start)
}

/// The currency of a contract whose profit is in the coin: `BTC` in `BTCUSD` and `BTCUSDH27`.
pub(crate) fn inverse_settle(symbol: &str) -> &str {
    symbol.rsplit_once("USD").map_or("", |(coin, _)| coin)
}

/// Bybit has settled all options in USDT since it writes that into their names.
pub(crate) fn option_settle(symbol: &str) -> &'static str {
    if symbol.ends_with("-USDT") {
        "USDT"
    } else {
        "USDC"
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::Holding as _;

    use super::*;

    fn contract(category: Category, symbol: &str, settle: &str, slot: Slot) -> Holding {
        Holding::Contract {
            category,
            symbol: symbol.into(),
            settle: settle.into(),
            slot,
        }
    }

    #[test]
    fn every_holding_has_a_path_of_its_own() {
        let option = "ACME-29JAN27-537.5-P-USDT";
        for (holding, item) in [
            (
                contract(Category::Linear, "BTCUSDT", "USDT", Slot::Net),
                "POS_BTCUSDT",
            ),
            (
                contract(Category::Linear, "BTCUSDT", "USDT", Slot::Long),
                "POS_BTCUSDT_L",
            ),
            (
                contract(Category::Inverse, "BTCUSD", "BTC", Slot::Short),
                "POS_BTCUSD_S",
            ),
            (
                contract(Category::Option, option, "USDT", Slot::Net),
                "POS_ACME-29JAN27-537_5-P-USDT",
            ),
            (Holding::Unified("USD".into()), "CASH_UTA_USD"),
            (Holding::Funding("USD".into()), "CASH_FUND_USD"),
            (Holding::Total, "CASH_TOTAL_UTA_USD"),
        ] {
            assert_eq!(holding.item(), item);
        }
        let long = "ACME-24SEP27-170000-C-USDT";
        let long = contract(Category::Option, long, "USDT", Slot::Long).item();
        assert_eq!((long.len(), long.ends_with("_L")), (32, true));
    }

    #[test]
    fn units_and_currencies_come_from_the_symbol() {
        for (symbol, settle, unit) in [
            ("BTCUSDT", "USDT", "BTC"),
            ("BTCUSDT-26MAR27", "USDT", "BTC"),
            ("1000BONKUSDT", "USDT", "1000BONK"),
            ("USDCUSDT", "USDT", "USDC"),
            ("BTCPERP", "USDC", "BTC"),
            ("BTC-26MAR27", "USDC", "BTC"),
        ] {
            let names = contract(Category::Linear, symbol, settle, Slot::Net).names();
            assert_eq!((names.code.as_str(), names.unit.as_str()), (symbol, unit));
            assert_eq!(names.currency, settle);
        }
        let inverse = contract(Category::Inverse, "BTCUSD", "BTC", Slot::Net).names();
        assert_eq!(inverse.unit, "USD");
        assert_eq!(inverse_settle("BTCUSD"), "BTC");
        assert_eq!(inverse_settle("BTCUSDH27"), "BTC");
        assert_eq!(inverse_settle("ODD"), "");
        assert_eq!(option_settle("BTC-26MAR27-90000-C-USDT"), "USDT");
        assert_eq!(option_settle("BTC-26MAR27-90000-C"), "USDC");
    }
}
