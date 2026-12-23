//! What the adapter asks the exchange over HTTP.

use ahash::RandomState;
use anyhow::Result;
use hashbrown::HashMap;
use hw_crypto::{build_rest_client, decimals_from_step, parse_fixed_decimal, BookLevelRaw};
use log::warn;
use serde::Deserialize;
use serde_json::Value;

use crate::mapper::BinanceMapper;
use crate::product::Endpoints;

/// Smallest steps of price and quantity for a symbol that is not listed.
const DEFAULT_TICK: &str = "0.01";
const DEFAULT_LOT: &str = "0.001";

pub(crate) struct Rest {
    client: reqwest::Client,
    endpoints: Endpoints,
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
struct Steps {
    tick: Option<String>,
    lot: Option<String>,
}

impl Rest {
    pub(crate) fn new(endpoints: Endpoints) -> Result<Self> {
        Ok(Self {
            client: build_rest_client(10)?,
            endpoints,
        })
    }

    /// Register every symbol, with the steps that the exchange lists for it.
    pub(crate) async fn register_symbols(&self, symbols: &[String], mapper: &mut BinanceMapper) {
        let listed = match self.exchange_info().await {
            Ok(info) => listed_steps(&info),
            Err(e) => {
                warn!("[binance] exchangeInfo failed: {e}");
                HashMap::default()
            }
        };
        for sym in symbols {
            let steps = listed.get(sym).cloned().unwrap_or_else(|| {
                warn!("[binance] {sym} is not listed; its decimal places are a guess");
                Steps {
                    tick: Some(DEFAULT_TICK.into()),
                    lot: Some(DEFAULT_LOT.into()),
                }
            });
            let (px_decimals, tick) = scaled_step(steps.tick.as_deref(), 2);
            let (qty_decimals, lot) = scaled_step(steps.lot.as_deref(), 3);
            mapper.register_symbol(sym, px_decimals, qty_decimals, tick, lot);
        }
    }

    async fn exchange_info(&self) -> reqwest::Result<Value> {
        let url = format!("{}{}", self.endpoints.rest_base, self.endpoints.info_path);
        let answer = self.client.get(&url).send().await?.error_for_status()?;
        answer.json().await
    }

    pub(crate) async fn depth_snapshot(&self, symbol: &str) -> reqwest::Result<DepthSnapshot> {
        let Endpoints {
            rest_base,
            depth_path,
            ..
        } = self.endpoints;
        let url = format!("{rest_base}{depth_path}?symbol={symbol}&limit=100");
        let answer = self.client.get(&url).send().await?.error_for_status()?;
        let snapshot: RestDepthSnap = answer.json().await?;
        Ok(DepthSnapshot {
            last_update_id: snapshot.last_update_id,
            bids: levels(snapshot.bids),
            asks: levels(snapshot.asks),
        })
    }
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

fn listed_steps(info: &Value) -> HashMap<String, Steps, RandomState> {
    let symbols = info.get("symbols").and_then(Value::as_array);
    symbols
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let symbol = item.get("symbol")?.as_str()?.to_ascii_uppercase();
            let steps = Steps {
                tick: filter_value(item, "PRICE_FILTER", "tickSize"),
                lot: filter_value(item, "LOT_SIZE", "stepSize"),
            };
            Some((symbol, steps))
        })
        .collect()
}

fn filter_value(item: &Value, filter_type: &str, name: &str) -> Option<String> {
    let filters = item.get("filters")?.as_array()?;
    let filter = filters
        .iter()
        .find(|filter| filter.get("filterType").and_then(Value::as_str) == Some(filter_type))?;
    Some(filter.get(name)?.as_str()?.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
}
