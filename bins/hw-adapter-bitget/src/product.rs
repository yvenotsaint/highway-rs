#![forbid(unsafe_code)]

//! The markets of the exchange.

use anyhow::{bail, Result};
use hw_types::{InstrumentClass, SourceId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Category {
    Spot,
    UsdtFutures,
    CoinFutures,
    UsdcFutures,
}

impl Category {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "SPOT" => Ok(Self::Spot),
            "USDT-FUTURES" | "USDTFUT" | "LINEAR" | "PERP" => Ok(Self::UsdtFutures),
            "COIN-FUTURES" | "COINFUT" | "INVERSE" => Ok(Self::CoinFutures),
            "USDC-FUTURES" | "USDCFUT" => Ok(Self::UsdcFutures),
            other => bail!("unknown BitGet category `{other}`"),
        }
    }

    pub(crate) fn api_name(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::UsdtFutures => "USDT-FUTURES",
            Self::CoinFutures => "COIN-FUTURES",
            Self::UsdcFutures => "USDC-FUTURES",
        }
    }

    /// BitGet UTA v3 public WS requires lowercase `instType` (`"spot"`, `"usdt-futures"`, ...).
    pub(crate) fn ws_inst_type(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::UsdtFutures => "usdt-futures",
            Self::CoinFutures => "coin-futures",
            Self::UsdcFutures => "usdc-futures",
        }
    }

    pub(crate) fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::UsdtFutures => "USDTFUT",
            Self::CoinFutures => "COINFUT",
            Self::UsdcFutures => "USDCFUT",
        }
    }

    pub(crate) fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BitgetSpot,
            Self::UsdtFutures | Self::CoinFutures | Self::UsdcFutures => SourceId::BitgetFut,
        }
    }

    pub(crate) fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::UsdtFutures | Self::CoinFutures | Self::UsdcFutures => InstrumentClass::Perpetual,
        }
    }
}
