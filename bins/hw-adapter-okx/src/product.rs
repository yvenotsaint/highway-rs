#![forbid(unsafe_code)]

//! The markets of the exchange.

use anyhow::{bail, Result};
use hw_types::{InstrumentClass, SourceId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InstType {
    Spot,
    Swap,
    Futures,
    Option,
}

impl InstType {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "SPOT" => Ok(Self::Spot),
            "SWAP" | "PERP" => Ok(Self::Swap),
            "FUTURES" | "FUT" => Ok(Self::Futures),
            "OPTION" | "OPT" => Ok(Self::Option),
            other => bail!("unknown OKX inst-type `{other}` (use SPOT | SWAP | FUTURES | OPTION)"),
        }
    }

    pub(crate) fn api_name(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Swap => "SWAP",
            Self::Futures => "FUTURES",
            Self::Option => "OPTION",
        }
    }

    pub(crate) fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Swap => "SWAP",
            Self::Futures => "FUT",
            Self::Option => "OPT",
        }
    }

    pub(crate) fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::OkxSpot,
            Self::Swap | Self::Futures | Self::Option => SourceId::OkxDeriv,
        }
    }

    pub(crate) fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::Swap => InstrumentClass::Perpetual,
            Self::Futures => InstrumentClass::Future,
            Self::Option => InstrumentClass::Option,
        }
    }
}
