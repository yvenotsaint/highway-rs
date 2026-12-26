#![forbid(unsafe_code)]

//! The markets of the exchange.

use anyhow::{bail, Result};
use hw_crypto::Network;
use hw_types::{InstrumentClass, SourceId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Category {
    Spot,
    Linear,
    Inverse,
    Option,
}

impl Category {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "linear" | "usdt" | "perp" => Ok(Self::Linear),
            "inverse" => Ok(Self::Inverse),
            "option" | "options" => Ok(Self::Option),
            other => {
                bail!("unknown Bybit category `{other}` (use spot | linear | inverse | option)")
            }
        }
    }

    pub(crate) fn api_name(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
            Self::Inverse => "inverse",
            Self::Option => "option",
        }
    }

    pub(crate) fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Linear => "LINEAR",
            Self::Inverse => "INVERSE",
            Self::Option => "OPT",
        }
    }

    pub(crate) fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BybitSpot,
            Self::Linear => SourceId::BybitLinear,
            Self::Inverse => SourceId::BybitInverse,
            Self::Option => SourceId::BybitOpt,
        }
    }

    pub(crate) fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::Linear | Self::Inverse => InstrumentClass::Perpetual,
            Self::Option => InstrumentClass::Option,
        }
    }

    pub(crate) fn book_channel_depth(self) -> usize {
        match self {
            Self::Option => 25,
            Self::Spot | Self::Linear | Self::Inverse => 50,
        }
    }

    pub(crate) fn subscribe_batch_limit(self) -> usize {
        // Bybit v5 Spot strictly caps subscribe args at 10 per frame.
        match self {
            Self::Spot => 10,
            Self::Linear | Self::Inverse | Self::Option => 50,
        }
    }

    pub(crate) fn endpoints(self, net: Network) -> (String, &'static str) {
        let cat = self.api_name();
        match net {
            Network::Mainnet => (
                format!("wss://stream.bybit.com/v5/public/{cat}"),
                "https://api.bybit.com",
            ),
            Network::Testnet => (
                format!("wss://stream-testnet.bybit.com/v5/public/{cat}"),
                "https://api-testnet.bybit.com",
            ),
            // The demo has only private streams of its own. Its prices are the live ones.
            Network::Demo => (
                format!("wss://stream.bybit.com/v5/public/{cat}"),
                "https://api-demo.bybit.com",
            ),
        }
    }
}
