//! What an account can hold, and the names for it.

use std::cmp::Ordering;
use std::time::Duration;

use hw_crypto_priv::{
    balance_item, position_item, position_limit_item, total_item, Kind, Margin, Slot,
};
use hw_types::Names;

/// The lists that together have everything. One load of a wallet fills one or more of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    Spot,
    UsdmCoins,
    UsdmPositions,
    UsdmLimits,
    CoinmCoins,
    CoinmPositions,
    Cross,
    Isolated,
    OptionCoins,
    OptionPositions,
    /// The coins and totals of portfolio margin. Its positions are in the parts of the futures.
    PmCoins,
    EarnFlexible,
    EarnLocked,
    Fund,
    P2p,
    /// Money in wallets that this program does not read. It never holds anything.
    Unread,
}

pub(crate) const PARTS: [Part; 16] = [
    Part::Spot,
    Part::UsdmCoins,
    Part::UsdmPositions,
    Part::UsdmLimits,
    Part::CoinmCoins,
    Part::CoinmPositions,
    Part::Cross,
    Part::Isolated,
    Part::OptionCoins,
    Part::OptionPositions,
    Part::PmCoins,
    Part::EarnFlexible,
    Part::EarnLocked,
    Part::Fund,
    Part::P2p,
    Part::Unread,
];

impl Part {
    /// The name in the paths of its coins and totals.
    pub(crate) fn wallet(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::UsdmCoins | Self::UsdmPositions | Self::UsdmLimits => "USDM",
            Self::CoinmCoins | Self::CoinmPositions => "COINM",
            Self::Cross => "CROSS",
            Self::Isolated => "ISO",
            Self::OptionCoins | Self::OptionPositions => "OPT",
            Self::PmCoins => "PM",
            Self::EarnFlexible => "EARNF",
            Self::EarnLocked => "EARNL",
            Self::Fund => "FUND",
            Self::P2p => "P2P",
            Self::Unread => "OTHER",
        }
    }
}

impl hw_crypto_priv::Part for Part {
    fn kind(self) -> Kind {
        match self {
            Self::UsdmPositions | Self::CoinmPositions | Self::OptionPositions => Kind::Position,
            Self::UsdmLimits => Kind::Limit,
            Self::Spot
            | Self::UsdmCoins
            | Self::CoinmCoins
            | Self::Cross
            | Self::Isolated
            | Self::OptionCoins
            | Self::PmCoins
            | Self::EarnFlexible
            | Self::EarnLocked
            | Self::Fund
            | Self::P2p
            | Self::Unread => Kind::Cash,
        }
    }

    /// Binance demands two answers before a missing position counts as closed.
    fn looks(self) -> u32 {
        match self {
            Self::UsdmPositions
            | Self::UsdmLimits
            | Self::CoinmPositions
            | Self::OptionPositions
            | Self::EarnFlexible
            | Self::EarnLocked
            | Self::Fund
            | Self::P2p => 2,
            Self::Spot
            | Self::UsdmCoins
            | Self::CoinmCoins
            | Self::Cross
            | Self::Isolated
            | Self::OptionCoins
            | Self::PmCoins
            | Self::Unread => 1,
        }
    }

    /// Not used: the session knows how old the loads of each wallet are.
    fn longest_silence(self) -> Duration {
        Duration::from_secs(90)
    }
}

/// A word that describes a holding and is no part of which one it is. So a row that lacks it is
/// still about the same holding.
#[derive(Debug, Clone, Default)]
pub(crate) struct Label(pub(crate) String);

impl PartialEq for Label {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Label {}

impl PartialOrd for Label {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Label {
    fn cmp(&self, _: &Self) -> Ordering {
        Ordering::Equal
    }
}

/// With the names of the exchange, exactly.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holding {
    Position {
        part: Part,
        symbol: String,
        slot: Slot,
        currency: Label,
    },
    /// The limit of the positions in one symbol.
    Limit {
        symbol: String,
        currency: Label,
    },
    Coin {
        part: Part,
        coin: String,
    },
    /// A coin in the isolated margin of one pair.
    Isolated {
        symbol: String,
        coin: String,
    },
    /// The totals of a margin wallet in one unit.
    Total {
        part: Part,
        unit: String,
    },
}

impl hw_crypto_priv::Holding for Holding {
    type Part = Part;

    fn part(&self) -> Part {
        match self {
            Self::Position { part, .. } | Self::Coin { part, .. } | Self::Total { part, .. } => {
                *part
            }
            Self::Limit { .. } => Part::UsdmLimits,
            Self::Isolated { .. } => Part::Isolated,
        }
    }

    fn item(&self) -> String {
        match self {
            Self::Position { symbol, slot, .. } => {
                position_item(symbol, None, *slot, Margin::Cross)
            }
            Self::Limit { symbol, .. } => position_limit_item(symbol),
            Self::Coin { part, coin } => balance_item(part.wallet(), coin),
            Self::Total { part, unit } => total_item(part.wallet(), unit),
            Self::Isolated { symbol, coin } => {
                balance_item(Part::Isolated.wallet(), &format!("{symbol}_{coin}"))
            }
        }
    }

    fn names(&self) -> Names {
        let (code, currency, unit) = match self {
            Self::Position {
                part,
                symbol,
                currency,
                ..
            } => {
                let is_counted_in_contracts =
                    matches!(part, Part::CoinmPositions | Part::OptionPositions);
                let unit = if is_counted_in_contracts {
                    "contract"
                } else {
                    ""
                };
                (symbol.as_str(), currency.0.as_str(), unit)
            }
            Self::Limit { symbol, currency } => (symbol.as_str(), currency.0.as_str(), ""),
            Self::Coin { coin, .. } => (coin.as_str(), coin.as_str(), ""),
            Self::Total { unit, .. } => ("", unit.as_str(), ""),
            Self::Isolated { symbol, coin } => (symbol.as_str(), coin.as_str(), ""),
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

    fn position(part: Part, symbol: &str, slot: Slot) -> Holding {
        let (symbol, currency) = (symbol.to_string(), Label("USDT".into()));
        Holding::Position {
            part,
            symbol,
            slot,
            currency,
        }
    }

    #[test]
    fn every_holding_has_a_path_of_its_own() {
        let coin = |part| Holding::Coin {
            part,
            coin: "USDT".into(),
        };
        let total = Holding::Total {
            part: Part::UsdmCoins,
            unit: "USD".into(),
        };
        for (holding, item) in [
            (
                position(Part::UsdmPositions, "BTCUSDT", Slot::Net),
                "POS_BTCUSDT",
            ),
            (
                position(Part::CoinmPositions, "BTCUSD_PERP", Slot::Short),
                "POS_BTCUSD_PERP_S",
            ),
            (coin(Part::Spot), "CASH_SPOT_USDT"),
            (coin(Part::UsdmCoins), "CASH_USDM_USDT"),
            (coin(Part::CoinmCoins), "CASH_COINM_USDT"),
            (total, "CASH_TOTAL_USDM_USD"),
            (coin(Part::Cross), "CASH_CROSS_USDT"),
            (coin(Part::PmCoins), "CASH_PM_USDT"),
            (coin(Part::EarnFlexible), "CASH_EARNF_USDT"),
            (coin(Part::EarnLocked), "CASH_EARNL_USDT"),
            (coin(Part::Fund), "CASH_FUND_USDT"),
            (coin(Part::OptionCoins), "CASH_OPT_USDT"),
            (
                Holding::Isolated {
                    symbol: "BTCUSDT".into(),
                    coin: "BTC".into(),
                },
                "CASH_ISO_BTCUSDT_BTC",
            ),
        ] {
            assert_eq!(holding.item(), item);
        }
        let dotted = position(Part::UsdmPositions, "XRP-270101-0.65-C", Slot::Net);
        assert_eq!(dotted.item(), "POS_XRP-270101-0_65-C");
    }

    #[test]
    fn a_long_name_in_another_script_keeps_the_limit() {
        let symbol = "\u{5e01}\u{5b89}\u{4eba}\u{751f}\u{6765}USDT";
        let item = position(Part::UsdmPositions, symbol, Slot::Long).item();
        assert_eq!(item.len(), 32);
        assert!(item.starts_with("POS_U5E01U5B89"), "{item}");
        assert!(item.ends_with("_L"), "{item}");
    }

    #[test]
    fn the_currency_is_no_part_of_which_holding_it_is() {
        let mut other = position(Part::UsdmPositions, "A", Slot::Net);
        if let Holding::Position { currency, .. } = &mut other {
            *currency = Label::default();
        }
        assert_eq!(other, position(Part::UsdmPositions, "A", Slot::Net));
    }
}
