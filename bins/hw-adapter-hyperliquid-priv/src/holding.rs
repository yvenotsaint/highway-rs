//! What an account can hold, and the file that remembers what it has held.

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

use hw_crypto::sanitize_symbol;
use hw_types::keys as key;
use hw_types::{KeyId, Names};
use log::warn;

/// Decimal places of all values. The exchange sends at most 8 that matter.
pub(crate) const PLACES: u8 = 8;

/// Something with a path of its own. The names are those of the exchange.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holding {
    /// The position in a perpetual, such as `BTC` or `xyz:TSLA`.
    Position(String),
    /// The margin account of a perpetual market. The name is empty for the exchange's own one.
    Margin(String),
    /// The spot balance of a token.
    Spot(String),
}

impl Holding {
    /// The last part of the path.
    pub(crate) fn item(&self) -> String {
        match self {
            Self::Position(coin) => format!("POS_{}", sanitize_symbol(coin)),
            Self::Margin(market) if market.is_empty() => "CASH_PERP".to_owned(),
            Self::Margin(market) => format!("CASH_PERP_{}", sanitize_symbol(market)),
            Self::Spot(token) => format!("CASH_SPOT_{}", sanitize_symbol(token)),
        }
    }

    /// What the exchange calls it.
    pub(crate) fn names(&self) -> Names {
        match self {
            Self::Position(coin) => Names {
                code: coin.clone(),
                unit: coin.clone(),
                ..Names::default()
            },
            Self::Margin(market) => Names {
                code: market.clone(),
                ..Names::default()
            },
            Self::Spot(token) => Names {
                code: token.clone(),
                currency: token.clone(),
                ..Names::default()
            },
        }
    }

    /// The perpetual market that it belongs to. `None` for spot.
    pub(crate) fn market(&self) -> Option<&str> {
        match self {
            Self::Position(coin) => Some(coin.split_once(':').map_or("", |(market, _)| market)),
            Self::Margin(market) => Some(market),
            Self::Spot(_) => None,
        }
    }

    /// The values that it has besides the decimal places.
    pub(crate) fn keys(&self) -> &'static [KeyId] {
        match self {
            Self::Position(_) => &[
                key::KEY_POS_CURRENT,
                key::KEY_POS_AVG_PRICE,
                key::KEY_POS_VM,
                key::KEY_POS_LIQ_PRICE,
                key::KEY_POS_LEVERAGE,
                key::KEY_POS_IM,
            ],
            Self::Margin(_) => &[
                key::KEY_CASH_EQUITY,
                key::KEY_CASH_AVAIL,
                key::KEY_CASH_BLOCKED,
            ],
            Self::Spot(_) => &[
                key::KEY_CASH_CURRENT,
                key::KEY_CASH_AVAIL,
                key::KEY_CASH_BLOCKED,
            ],
        }
    }

    /// The keys that say how many decimal places the values have.
    pub(crate) fn places(&self) -> &'static [KeyId] {
        match self {
            Self::Position(_) => &[
                key::KEY_DECIMALS,
                key::KEY_QTY_DECIMALS,
                key::KEY_AMT_DECIMALS,
            ],
            Self::Margin(_) | Self::Spot(_) => &[key::KEY_AMT_DECIMALS],
        }
    }

    /// A line of the file. `None` for a name that would not come back as it was.
    fn line(&self) -> Option<String> {
        let (kind, name) = match self {
            Self::Position(name) => ("position", name),
            Self::Margin(name) => ("margin", name),
            Self::Spot(name) => ("spot", name),
        };
        (!name.contains(char::is_control)).then(|| format!("{kind} {name}\n"))
    }

    fn from_line(line: &str) -> Option<Self> {
        let (kind, name) = line.split_once(' ')?;
        let holding = match kind {
            "position" => Self::Position,
            "margin" => Self::Margin,
            "spot" => Self::Spot,
            _ => return None,
        };
        Some(holding(name.to_owned()))
    }
}

/// Everything that was ever published, also before a restart.
///
/// The exchange does not name what an account no longer has. `hw-core` restores old values from
/// its snapshot, so without this file a position that was closed while the program was down
/// would keep its old size there, marked stale, for ever.
pub(crate) struct Known {
    file: Option<File>,
}

impl Known {
    /// Remember nothing.
    pub(crate) fn nowhere() -> Self {
        Self { file: None }
    }

    /// Open the file, or make it. Returns what is in it too.
    ///
    /// # Errors
    ///
    /// When the file cannot be read or written.
    pub(crate) fn open(path: &Path) -> io::Result<(Self, BTreeSet<Holding>)> {
        let mut options = OpenOptions::new();
        options.read(true).append(true).create(true);
        let mut file = options.open(path)?;
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        let mut holdings = BTreeSet::new();
        for line in text.lines().filter(|line| !line.is_empty()) {
            match Holding::from_line(line) {
                Some(holding) => {
                    holdings.insert(holding);
                }
                None => warn!("[known] ignoring a line that is not understood"),
            }
        }
        // A line that was cut off by a crash must not swallow the next one.
        if !text.is_empty() && !text.ends_with('\n') {
            file.write_all(b"\n")?;
        }
        Ok((Self { file: Some(file) }, holdings))
    }

    /// Add a holding that is not in the file yet.
    pub(crate) fn add(&mut self, holding: &Holding) {
        let Some((file, line)) = self.file.as_mut().zip(holding.line()) else {
            return;
        };
        if let Err(problem) = file.write_all(line.as_bytes()) {
            // It is published all the same. Only a close during a later restart can be missed.
            warn!("[known] cannot write the file: {problem}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_holding_has_a_path_and_a_market() {
        for (holding, item, market) in [
            (Holding::Position("BTC".into()), "POS_BTC", Some("")),
            (
                Holding::Position("xyz:TSLA".into()),
                "POS_XYZ_TSLA",
                Some("xyz"),
            ),
            (Holding::Margin(String::new()), "CASH_PERP", Some("")),
            (Holding::Margin("xyz".into()), "CASH_PERP_XYZ", Some("xyz")),
            (Holding::Spot("USDC".into()), "CASH_SPOT_USDC", None),
        ] {
            assert_eq!(holding.item(), item);
            assert_eq!(holding.market(), market);
        }
    }

    #[test]
    fn the_file_gives_back_what_was_added() {
        let path = std::env::temp_dir().join(format!("hw-hl-known-{}", std::process::id()));
        let holdings = BTreeSet::from([
            Holding::Position("xyz:TSLA".into()),
            Holding::Margin(String::new()),
            Holding::Spot("A B".into()),
        ]);
        let (mut known, before) = Known::open(&path).unwrap();
        assert!(before.is_empty());
        holdings.iter().for_each(|holding| known.add(holding));
        known.add(&Holding::Spot("two\nlines".into()));
        // A crash in the middle of a line.
        known.file.unwrap().write_all(b"spot CU").unwrap();
        let (mut known, before) = Known::open(&path).unwrap();
        let mut expected = holdings;
        expected.insert(Holding::Spot("CU".into()));
        assert_eq!(before, expected);
        known.add(&Holding::Spot("NEXT".into()));
        let (_, before) = Known::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(before.contains(&Holding::Spot("NEXT".into())));
    }
}
