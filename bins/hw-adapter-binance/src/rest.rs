//! What the adapter asks the exchange over HTTP.

use std::sync::Arc;
use std::time::Duration;

use ahash::RandomState;
use anyhow::{Context, Result};
use hashbrown::HashMap;
use hw_crypto::fields::expiry;
use hw_crypto::{
    build_rest_client, decimals_from_step, parse_fixed_decimal, BookLevelRaw, Listed, Statuses,
    TradingStatus, Watched,
};
use hw_types::keys::{KEY_OPTIONTYPE, KEY_STRIKE};
use hw_types::KeyId;
use log::warn;
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::Semaphore;

use crate::mapper::BinanceMapper;
use crate::product::{Endpoints, Product};

const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(30);

/// The list of all futures is large.
const LISTING_TIMEOUT: Duration = Duration::from_secs(60);

/// Symbols in one question to the spot market.
const SYMBOLS_PER_REQUEST: usize = 100;

/// Order books that are fetched at the same time.
const MAX_SNAPSHOTS: usize = 4;

/// How long each of them blocks its place. The exchange allows 120 of them a minute.
const SNAPSHOT_PAUSE: Duration = Duration::from_millis(2_500);

/// Levels per side of an order book from the exchange. With 1000 it counts 20 to 50 points of
/// the 2400 (futures) or 6000 (spot) for a minute.
pub(crate) const SNAPSHOT_LEVELS: usize = 1000;

/// A snapshot with so few levels costs 2 points instead of 20, so 960 in a minute cost as much
/// as 96 of the others.
const SMALL_SNAPSHOT_LEVELS: usize = 20;
const SMALL_SNAPSHOT_PAUSE: Duration = Duration::from_millis(250);

/// For options the exchange allows only 400 points in a minute, and 160 snapshots need 320.
const OPTION_SNAPSHOT_PAUSE: Duration = Duration::from_millis(1_500);

type Listing = HashMap<String, Steps, RandomState>;

pub(crate) struct Rest {
    client: reqwest::Client,
    product: Product,
    endpoints: Endpoints,
    snapshots: Arc<Semaphore>,
    /// How many levels a snapshot has.
    levels: usize,
    snapshot_pause: Duration,
}

pub(crate) struct DepthSnapshot {
    pub(crate) last_update_id: u64,
    pub(crate) bids: Vec<BookLevelRaw>,
    pub(crate) asks: Vec<BookLevelRaw>,
}

#[derive(Debug, Deserialize)]
struct RestDepthSnap {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

/// The smallest steps of price and quantity that the exchange lists for a symbol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Steps {
    tick: Option<String>,
    lot: Option<String>,
    /// It ends on a date, unlike a perpetual.
    is_dated: bool,
    expiry: Option<(KeyId, i64)>,
    /// Prices and quantities are sent with so many decimal places. Only options say so, and
    /// their mark prices are much finer than a step.
    min_decimals: (u8, u8),
    /// The type and the strike of an option.
    is_call: Option<bool>,
    strike: Option<String>,
    status: TradingStatus,
}

impl Rest {
    pub(crate) fn new(product: Product, endpoints: Endpoints) -> Result<Self> {
        Ok(Self {
            client: build_rest_client(10)?,
            product,
            endpoints,
            snapshots: Arc::new(Semaphore::new(MAX_SNAPSHOTS)),
            levels: SNAPSHOT_LEVELS,
            snapshot_pause: SNAPSHOT_PAUSE,
        })
    }

    /// Load only the best levels, for books that are sent whole.
    pub(crate) fn with_small_snapshots(mut self) -> Self {
        self.levels = SMALL_SNAPSHOT_LEVELS;
        self.snapshot_pause = match self.product {
            Product::Option => OPTION_SNAPSHOT_PAUSE,
            Product::Spot | Product::Usdm | Product::Coinm => SMALL_SNAPSHOT_PAUSE,
        };
        self
    }

    /// The steps of each symbol. Asks until the exchange answers, and leaves out symbols
    /// that it does not list.
    pub(crate) async fn listed_symbols(&self, symbols: &[String]) -> Vec<(String, Steps)> {
        let mut wait = FIRST_RETRY;
        let listing = loop {
            match self.listing(symbols).await {
                Ok(listing) => break listing,
                Err(e) => {
                    warn!("[binance] no list of symbols, asking again in {wait:?}: {e:#}");
                }
            }
            tokio::time::sleep(wait).await;
            wait = wait.saturating_mul(2).min(LAST_RETRY);
        };
        symbols
            .iter()
            .filter_map(|sym| match listing.get(sym) {
                Some(steps) if steps.usable() => Some((sym.clone(), steps.clone())),
                Some(_) => {
                    warn!("[binance] {sym} has no price or quantity step and is left out");
                    None
                }
                None => {
                    warn!("[binance] {sym} is not listed and left out");
                    None
                }
            })
            .collect()
    }

    /// The status of `symbols` and of others in the same list.
    pub(crate) async fn statuses(&self, symbols: &[String]) -> Result<Statuses> {
        let listing = self.listing(symbols).await?.into_iter();
        Ok(listing.map(|(name, steps)| (name, steps.status)).collect())
    }

    /// Every symbol that has steps.
    pub(crate) async fn all_listed(&self) -> Result<hw_crypto::Listing> {
        let listing = steps_of(self.exchange_info(None).await?.as_ref())?;
        let of = |(name, steps): (String, Steps)| Some((name, steps.listed()?));
        Ok(listing.into_iter().filter_map(of).collect())
    }

    async fn listing(&self, symbols: &[String]) -> Result<Listing> {
        // Every request has the same price, so there are never more than two. Futures have only
        // one list, with all symbols, and that of the whole spot market has 7 megabytes.
        if self.product == Product::Spot && symbols.len() <= SYMBOLS_PER_REQUEST {
            if let Some(info) = self.exchange_info(Some(symbols)).await? {
                return steps_of(Some(&info));
            }
            // One unknown symbol is enough to refuse all of them.
        }
        steps_of(self.exchange_info(None).await?.as_ref())
    }

    /// What the exchange lists, for all symbols or only `symbols`. `None` if it does not
    /// know one of these.
    async fn exchange_info(&self, symbols: Option<&[String]>) -> reqwest::Result<Option<Value>> {
        let url = format!("{}{}", self.endpoints.rest_base, self.endpoints.info_path);
        let mut request = self.client.get(&url).timeout(LISTING_TIMEOUT);
        // CANCEL-SAFE: after a timeout the unfinished answer is dropped, and asked for again.
        request = match symbols {
            Some(symbols) => request.query(&[("symbols", json!(symbols).to_string())]),
            // Without them the list has 7 megabytes instead of 18.
            None if self.product == Product::Spot => {
                request.query(&[("showPermissionSets", "false")])
            }
            None => request,
        };
        let answer = request.send().await?;
        if symbols.is_some() && answer.status() == StatusCode::BAD_REQUEST {
            return Ok(None);
        }
        answer.error_for_status()?.json().await.map(Some)
    }

    pub(crate) async fn depth_snapshot(&self, symbol: &str) -> reqwest::Result<DepthSnapshot> {
        let Endpoints {
            rest_base,
            depth_path,
            ..
        } = self.endpoints;
        let url = format!(
            "{rest_base}{depth_path}?symbol={symbol}&limit={}",
            self.levels
        );
        // It is never closed. Without a permit there would only be more requests at once.
        let permit = Arc::clone(&self.snapshots).acquire_owned().await;
        let pause = self.snapshot_pause;
        tokio::spawn(async move {
            tokio::time::sleep(pause).await;
            drop(permit);
        });
        let answer = self.client.get(&url).send().await?.error_for_status()?;
        let snapshot: RestDepthSnap = answer.json().await?;
        Ok(DepthSnapshot {
            last_update_id: snapshot.last_update_id,
            bids: levels(snapshot.bids),
            asks: levels(snapshot.asks),
        })
    }
}

impl Steps {
    fn usable(&self) -> bool {
        [&self.tick, &self.lot].into_iter().all(|step| {
            let (_, value) = scaled_step(step.as_deref(), 0);
            value.is_some_and(|value| value > 0)
        })
    }

    fn listed(&self) -> Option<Listed> {
        let (px, qty) = self.min_decimals;
        let (tick, lot) = (self.tick.as_deref()?, self.lot.as_deref()?);
        let mut listed = Listed::with_min_decimals(tick, lot, px, qty)?;
        listed.is_dated = self.is_dated;
        listed.refs.extend(self.expiry);
        let kind = self.is_call.map(|is_call| if is_call { 1 } else { 2 });
        listed.refs.extend(kind.map(|kind| (KEY_OPTIONTYPE, kind)));
        let strike = self.strike.as_deref();
        let strike = strike.and_then(|strike| parse_fixed_decimal(strike, listed.px_decimals));
        listed
            .refs
            .extend(strike.map(|strike| (KEY_STRIKE, strike)));
        Some(listed.with_status(self.status))
    }

    pub(crate) fn register(&self, sym: &str, mapper: &mut BinanceMapper) -> Watched {
        if let Some(listed) = self.listed().filter(|_| self.is_call.is_some()) {
            let local_id = mapper.register(sym, &listed);
            return listed.watched(sym, local_id);
        }
        let (px_decimals, tick) = scaled_step(self.tick.as_deref(), 2);
        let (qty_decimals, lot) = scaled_step(self.lot.as_deref(), 3);
        let local_id =
            mapper.register_symbol(sym, px_decimals, qty_decimals, tick, lot, self.is_dated);
        let mut values = vec![self.status.pair()];
        values.extend(self.expiry);
        mapper.pub_shm.emit_listed(local_id, &values);
        Watched {
            name: sym.to_owned(),
            local_id,
            status: self.status,
        }
    }
}

fn steps_of(info: Option<&Value>) -> Result<Listing> {
    info.filter(|info| rows(info).is_some())
        .map(listed_steps)
        .context("the answer has no list of symbols")
}

/// The symbols of the list. That of options has another name for them.
fn rows(info: &Value) -> Option<&Vec<Value>> {
    let rows = info.get("symbols").or_else(|| info.get("optionSymbols"))?;
    rows.as_array()
}

fn levels(rows: Vec<[String; 2]>) -> Vec<BookLevelRaw> {
    rows.into_iter()
        .map(|[px, qty]| BookLevelRaw::new(px, qty, 0))
        .collect()
}

/// The decimal places of a step, and the step at that scale.
fn scaled_step(step: Option<&str>, default_decimals: u8) -> (u8, Option<i64>) {
    let decimals = step.map_or(default_decimals, decimals_from_step);
    (
        decimals,
        step.and_then(|step| parse_fixed_decimal(step, decimals)),
    )
}

fn listed_steps(info: &Value) -> Listing {
    rows(info)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let symbol = item.get("symbol")?.as_str()?.to_ascii_uppercase();
            let is_dated = is_dated(item);
            // Futures in dollars and spot say `status`, futures in coins `contractStatus`.
            let status = item.get("status").or_else(|| item.get("contractStatus"));
            let status = status.and_then(Value::as_str).unwrap_or_default();
            let decimals = |name| {
                let places = item.get(name).and_then(Value::as_u64);
                places.and_then(|n| u8::try_from(n).ok()).unwrap_or(0)
            };
            let side = item.get("side").and_then(Value::as_str);
            let strike = item.get("strikePrice").and_then(Value::as_str);
            let ends = expiry(item, "deliveryDate").or_else(|| expiry(item, "expiryDate"));
            let steps = Steps {
                tick: filter_value(item, "PRICE_FILTER", "tickSize"),
                lot: filter_value(item, "LOT_SIZE", "stepSize"),
                is_dated,
                // A perpetual has a date far in the future, or that of its delisting.
                expiry: ends.filter(|_| is_dated),
                min_decimals: (decimals("priceScale"), decimals("quantityScale")),
                is_call: side.map(|side| side == "CALL"),
                strike: strike.map(str::to_owned),
                status: trading_status(status),
            };
            Some((symbol, steps))
        })
        .collect()
}

pub(crate) fn trading_status(name: &str) -> TradingStatus {
    match name {
        "TRADING" => TradingStatus::Trading,
        "PENDING_TRADING" => TradingStatus::PreOpen,
        "HALT"
        | "BREAK"
        | "END_OF_DAY"
        | "CANCEL_ONLY"
        | "TRADING_HALT"
        // Options on gold and silver have hours.
        | "CLOSED_MARKET"
        | "TRADING_CANCEL_ONLY" => TradingStatus::Halted,
        "PRE_DELIVERING" | "DELIVERING" | "DELIVERED" | "PRE_SETTLE" | "SETTLING" | "CLOSE" => {
            TradingStatus::Closed
        }
        _ => TradingStatus::Unknown,
    }
}

/// Spot has no contract type. Others are `PERPETUAL`, `TRADIFI_PERPETUAL`, `NEXT_QUARTER`, and
/// `PERPETUAL_DELIVERING` for a perpetual that is delisted.
fn is_dated(item: &Value) -> bool {
    let kind = item.get("contractType").and_then(Value::as_str);
    kind.is_some_and(|kind| !kind.is_empty() && !kind.contains("PERPETUAL"))
}

fn filter_value(item: &Value, filter_type: &str, name: &str) -> Option<String> {
    let filters = item.get("filters")?.as_array()?;
    let filter = filters
        .iter()
        .find(|filter| filter.get("filterType").and_then(Value::as_str) == Some(filter_type))?;
    Some(filter.get(name)?.as_str()?.to_owned())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn reads_the_steps_of_each_symbol() {
        let info = json!({"symbols": [
            {"symbol": "btcusdt", "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "MARKET_LOT_SIZE", "stepSize": "9"},
                {"filterType": "LOT_SIZE", "stepSize": "0.00100000"}
            ]},
            {"symbol": "NOFILTERS"},
            {"filters": []}
        ]});
        let listed = listed_steps(&info);
        assert_eq!(listed.len(), 2);
        let steps = &listed["BTCUSDT"];
        assert_eq!(scaled_step(steps.tick.as_deref(), 2), (1, Some(1)));
        assert_eq!(scaled_step(steps.lot.as_deref(), 3), (3, Some(1)));
        let steps = &listed["NOFILTERS"];
        assert_eq!(scaled_step(steps.tick.as_deref(), 2), (2, None));
        assert!(listed_steps(&json!([])).is_empty());
    }

    #[test]
    fn dated_futures_expire_and_all_have_a_status() {
        use hw_types::keys::KEY_LASTTRADEDATE;
        let info = json!({"symbols": [
            {"symbol": "A", "contractType": "NEXT_QUARTER", "deliveryDate": 1_806_048_000_000_u64, "contractStatus": "TRADING"},
            {"symbol": "B", "contractType": "PERPETUAL_DELIVERING", "deliveryDate": 1_806_048_000_000_u64, "status": "SETTLING"},
            {"symbol": "C", "status": "BREAK"}, {"symbol": "D", "status": "PENDING_TRADING"}, {"symbol": "E"}
        ]});
        let listed = listed_steps(&info);
        let read = |name| (listed[name].expiry, listed[name].status);
        let date = Some((KEY_LASTTRADEDATE, 20_270_326));
        assert_eq!(read("A"), (date, TradingStatus::Trading));
        assert_eq!(read("B"), (None, TradingStatus::Closed));
        assert!(listed["A"].is_dated && !listed["B"].is_dated);
        assert_eq!(read("C"), (None, TradingStatus::Halted));
        assert_eq!(read("D"), (None, TradingStatus::PreOpen));
        assert_eq!(read("E"), (None, TradingStatus::Unknown));
    }

    /// Shortened answer of the exchange.
    #[test]
    fn options_have_a_type_a_strike_and_finer_prices() {
        use hw_types::keys::{KEY_LASTTRADEDATE, KEY_LOTSIZE, KEY_MINSTEP, KEY_TRADINGSTATUS};
        let info = json!({"optionSymbols": [{
            "symbol": "ETH-270326-5500-P", "contractType": "CRYPTO_OPTIONS", "side": "PUT",
            "expiryDate": 1_806_048_000_000_u64, "strikePrice": "5500.0000",
            "priceScale": 4, "quantityScale": 2, "status": "CLOSED_MARKET", "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.2000"},
                {"filterType": "LOT_SIZE", "stepSize": "0.01"}
            ]
        }]});
        let listing = steps_of(Some(&info)).unwrap();
        let listed = listing["ETH-270326-5500-P"].listed().unwrap();
        assert_eq!((listed.px_decimals, listed.qty_decimals), (4, 2));
        let expected = [
            (KEY_MINSTEP, 2000),
            (KEY_LOTSIZE, 1),
            (KEY_LASTTRADEDATE, 20_270_326),
            (KEY_OPTIONTYPE, 2),
            (KEY_STRIKE, 55_000_000),
            (KEY_TRADINGSTATUS, 2),
        ];
        assert_eq!(listed.refs, expected);
    }

    #[tokio::test]
    async fn a_selection_gets_the_whole_list() {
        let (base, asked) = exchange(vec![(200, BTC)]).await;
        let listing = rest(Product::Spot, base).all_listed().await.unwrap();
        let status = TradingStatus::Unknown;
        let btc = Listed::new("0.01", "0.1").unwrap().with_status(status);
        assert_eq!(listing, [("BTC".to_owned(), btc)].into());
        let question = "GET /info?showPermissionSets=false HTTP/1.1";
        assert_eq!(*asked.lock().unwrap(), [question]);
    }

    /// An exchange that gives `answers`, one per request, and the first lines it was sent.
    pub(crate) async fn exchange(
        answers: Vec<(u16, &'static str)>,
    ) -> (&'static str, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&asked);
        tokio::spawn(async move {
            for (status, body) in answers {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                log.lock()
                    .unwrap()
                    .push(request.lines().next().unwrap().to_owned());
                let answer = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (base.leak(), asked)
    }

    pub(crate) fn rest(product: Product, rest_base: &'static str) -> Rest {
        let endpoints = Endpoints {
            ws_base: "",
            market_ws_base: None,
            rest_base,
            info_path: "/info",
            depth_path: "/depth",
        };
        Rest::new(product, endpoints).unwrap()
    }

    const BTC: &str = r#"{"symbols":[{"symbol":"BTC","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.1"}]},{"symbol":"NOSTEP"}]}"#;
    const UNKNOWN: (u16, &str) = (400, r#"{"code":-1121,"msg":"Invalid symbol."}"#);

    #[tokio::test]
    async fn spot_asks_for_its_symbols_and_with_an_unknown_one_for_all() {
        let (base, asked) = exchange(vec![UNKNOWN, (200, BTC)]).await;
        let listed = rest(Product::Spot, base)
            .listed_symbols(&["NOPE".into(), "BTC".into()])
            .await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].0, "BTC");
        assert_eq!(
            *asked.lock().unwrap(),
            [
                "GET /info?symbols=%5B%22NOPE%22%2C%22BTC%22%5D HTTP/1.1",
                "GET /info?showPermissionSets=false HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn futures_ask_again_until_there_is_a_list() {
        let (base, asked) = exchange(vec![(503, ""), (200, BTC)]).await;
        let listed = rest(Product::Usdm, base)
            .listed_symbols(&["BTC".into(), "NOSTEP".into(), "NOPE".into()])
            .await;
        assert_eq!(listed.len(), 1);
        assert_eq!(*asked.lock().unwrap(), ["GET /info HTTP/1.1"; 2]);
    }
}
