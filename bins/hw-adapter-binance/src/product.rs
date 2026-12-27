//! The markets of Binance and where to reach them.

use std::time::Duration;

use anyhow::{bail, Result};
use hw_crypto::{Network, FAST_STATUS_INTERVAL, STATUS_INTERVAL};
use hw_types::{InstrumentClass, SourceId};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Endpoints {
    /// Where the order books come from, and everything else without a `market_ws_base`.
    pub(crate) ws_base: &'static str,
    /// Where trades and mark prices come from, if that is another address.
    pub(crate) market_ws_base: Option<&'static str>,
    pub(crate) rest_base: &'static str,
    pub(crate) info_path: &'static str,
    pub(crate) depth_path: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Product {
    Spot,
    Usdm,
    Coinm,
}

impl Product {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "um" | "linear" => Ok(Self::Usdm),
            "coinm" | "cm" | "inverse" => Ok(Self::Coinm),
            other => bail!("unknown Binance product `{other}` (use spot | usdm | coinm)"),
        }
    }

    pub(crate) fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Usdm => "USDM",
            Self::Coinm => "COINM",
        }
    }

    pub(crate) fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BinanceSpot,
            Self::Usdm => SourceId::BinanceUsdm,
            Self::Coinm => SourceId::BinanceCoinm,
        }
    }

    pub(crate) fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::Usdm | Self::Coinm => InstrumentClass::Perpetual,
        }
    }

    /// How many levels to ask for, if the exchange sends the best ones again after every change
    /// and `book_depth` needs no more. Otherwise it sends the changes of a book that must be
    /// loaded first. For spot it leaves out the time, so that is not used.
    pub(crate) fn whole_levels(self, book_depth: usize) -> Option<usize> {
        match self {
            Self::Spot => None,
            Self::Usdm | Self::Coinm => [5, 10, 20].into_iter().find(|n| *n >= book_depth),
        }
    }

    /// How often to ask for the list. The spot market tells of a halt nowhere else.
    pub(crate) fn status_interval(self) -> Duration {
        match self {
            Self::Spot => FAST_STATUS_INTERVAL,
            Self::Usdm | Self::Coinm => STATUS_INTERVAL,
        }
    }

    pub(crate) fn endpoints(self, net: Network) -> Endpoints {
        let (ws_base, rest_base) = match (self, net.is_sandbox()) {
            (Self::Spot, false) => (
                "wss://stream.binance.com:9443/stream",
                "https://api.binance.com",
            ),
            (Self::Spot, true) => (
                "wss://stream.testnet.binance.vision/stream",
                "https://testnet.binance.vision",
            ),
            (Self::Usdm, false) => (
                "wss://fstream.binance.com/public/stream",
                "https://fapi.binance.com",
            ),
            (Self::Usdm, true) => (
                "wss://fstream.binancefuture.com/public/stream",
                "https://testnet.binancefuture.com",
            ),
            (Self::Coinm, false) => (
                "wss://dstream.binance.com/stream",
                "https://dapi.binance.com",
            ),
            (Self::Coinm, true) => (
                "wss://dstream.binancefuture.com/stream",
                "https://testnet.binancefuture.com",
            ),
        };
        let (info_path, depth_path) = match self {
            Self::Spot => ("/api/v3/exchangeInfo", "/api/v3/depth"),
            Self::Usdm => ("/fapi/v1/exchangeInfo", "/fapi/v1/depth"),
            Self::Coinm => ("/dapi/v1/exchangeInfo", "/dapi/v1/depth"),
        };
        let market_ws_base = match (self, net.is_sandbox()) {
            (Self::Usdm, false) => Some("wss://fstream.binance.com/market/stream"),
            (Self::Usdm, true) => Some("wss://fstream.binancefuture.com/market/stream"),
            (Self::Spot | Self::Coinm, _) => None,
        };
        Endpoints {
            ws_base,
            market_ws_base,
            rest_base,
            info_path,
            depth_path,
        }
    }
}
