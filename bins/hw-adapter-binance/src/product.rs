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
    Option,
}

impl Product {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "um" | "linear" => Ok(Self::Usdm),
            "coinm" | "cm" | "inverse" => Ok(Self::Coinm),
            "option" | "options" | "opt" => Ok(Self::Option),
            other => bail!("unknown Binance product `{other}` (use spot | usdm | coinm | option)"),
        }
    }

    pub(crate) fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Usdm => "USDM",
            Self::Coinm => "COINM",
            Self::Option => "OPT",
        }
    }

    pub(crate) fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BinanceSpot,
            Self::Usdm => SourceId::BinanceUsdm,
            Self::Coinm => SourceId::BinanceCoinm,
            Self::Option => SourceId::BinanceOpt,
        }
    }

    /// `is_dated` if it ends on a date.
    pub(crate) fn class(self, is_dated: bool) -> InstrumentClass {
        match self {
            Self::Option => InstrumentClass::Option,
            _ if is_dated => InstrumentClass::Future,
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
            // To load whole books, the exchange allows only 20 requests in a minute.
            Self::Option => [5, 10].into_iter().find(|n| *n >= book_depth).or(Some(20)),
        }
    }

    /// The coin whose symbols share a connection for the mark prices. Those of options come by
    /// underlying and not by symbol: `BTC-270326-50000-C`.
    pub(crate) fn coin_of(self, symbol: &str) -> Option<&str> {
        let is_option = self == Self::Option;
        symbol.split('-').next().filter(|_| is_option)
    }

    /// How often to ask for the list. Spot and options tell of a halt nowhere else.
    pub(crate) fn status_interval(self) -> Duration {
        match self {
            Self::Spot | Self::Option => FAST_STATUS_INTERVAL,
            Self::Usdm | Self::Coinm => STATUS_INTERVAL,
        }
    }

    pub(crate) fn endpoints(self, net: Network) -> Endpoints {
        let is_test = net.is_sandbox();
        let ws_base = match (self, is_test) {
            (Self::Spot, false) => "wss://stream.binance.com:9443/stream",
            (Self::Spot, true) => "wss://stream.testnet.binance.vision/stream",
            (Self::Usdm | Self::Option, false) => "wss://fstream.binance.com/public/stream",
            (Self::Usdm | Self::Option, true) => "wss://fstream.binancefuture.com/public/stream",
            (Self::Coinm, false) => "wss://dstream.binance.com/stream",
            (Self::Coinm, true) => "wss://dstream.binancefuture.com/stream",
        };
        let market_ws_base = match (self, is_test) {
            (Self::Usdm | Self::Option, false) => Some("wss://fstream.binance.com/market/stream"),
            (Self::Usdm | Self::Option, true) => {
                Some("wss://fstream.binancefuture.com/market/stream")
            }
            (Self::Spot | Self::Coinm, _) => None,
        };
        let rest_base = match (self, is_test) {
            (Self::Spot, false) => "https://api.binance.com",
            (Self::Spot, true) => "https://testnet.binance.vision",
            (Self::Usdm, false) => "https://fapi.binance.com",
            (Self::Coinm, false) => "https://dapi.binance.com",
            (Self::Option, false) => "https://eapi.binance.com",
            (Self::Usdm | Self::Coinm | Self::Option, true) => "https://testnet.binancefuture.com",
        };
        let (info_path, depth_path) = match self {
            Self::Spot => ("/api/v3/exchangeInfo", "/api/v3/depth"),
            Self::Usdm => ("/fapi/v1/exchangeInfo", "/fapi/v1/depth"),
            Self::Coinm => ("/dapi/v1/exchangeInfo", "/dapi/v1/depth"),
            Self::Option => ("/eapi/v1/exchangeInfo", "/eapi/v1/depth"),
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
