#![forbid(unsafe_code)]

//! What the exchange lists: decimal places, steps and the details of options.

use anyhow::{bail, Context, Result};
use hw_crypto::fields::expiry;
use hw_crypto::{get_json, Listed, Listing, Network, TradingStatus};
use serde_json::Value;

use crate::product::Category;

/// The instruments of `category`.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    category: Category,
) -> Result<Listing> {
    let rows = fetch_rows(client, rest_base, net, category).await?;
    Ok(rows.iter().filter_map(listed_row).collect())
}

/// Only the instruments whose prices come over the public websocket.
pub(crate) async fn fetch_streamed(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    category: Category,
) -> Result<Listing> {
    let rows = fetch_rows(client, rest_base, net, category).await?;
    let streamed = rows.iter().filter(|row| is_streamed(row));
    Ok(streamed.filter_map(listed_row).collect())
}

/// Thousands of shares are in the list of the spot market, and the websocket does not know them.
pub(crate) fn is_streamed(row: &Value) -> bool {
    row.get("isReality").and_then(Value::as_str) != Some("yes")
}

async fn fetch_rows(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    category: Category,
) -> Result<Vec<Value>> {
    let mut request = client
        .get(format!("{rest_base}/api/v3/market/instruments"))
        .query(&[("category", category.api_name())]);
    if net.is_sandbox() {
        request = request.header("paptrading", "1");
    }
    let mut answer = get_json(request)
        .await?
        .context("the question was refused")?;
    if answer.get("code").and_then(Value::as_str) != Some("00000") {
        bail!("{}", answer.get("msg").unwrap_or(&Value::Null));
    }
    match answer.get_mut("data").map(Value::take) {
        Some(Value::Array(rows)) => Ok(rows),
        _ => bail!("no data in the answer"),
    }
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let text = |field| row.get(field).and_then(Value::as_str);
    let places = |field| -> Option<u8> { text(field)?.parse().ok() };
    let (px, qty) = (places("pricePrecision")?, places("quantityPrecision")?);
    // Only futures have a step besides the number of decimal places.
    let step =
        |field, digits: u8| text(field).map_or_else(|| format!("1e-{digits}"), str::to_owned);
    let (tick, lot) = (step("priceMultiplier", px), step("quantityMultiplier", qty));
    let mut listed = Listed::with_min_decimals(&tick, &lot, px, qty)?;
    listed.is_dated = text("type").is_some_and(|kind| kind != "perpetual")
        && text("deliveryTime").is_some_and(|time| !time.is_empty());
    if listed.is_dated {
        listed.refs.extend(expiry(row, "deliveryTime"));
    }
    if let Some(status) = text("status") {
        listed = listed.with_status(trading_status(status));
    }
    Some((text("symbol")?.to_ascii_uppercase(), listed))
}

pub(crate) fn trading_status(name: &str) -> TradingStatus {
    match name {
        "online" => TradingStatus::Trading,
        "listed" => TradingStatus::PreOpen,
        // `offline` is also the name for maintenance. What is delisted leaves the list.
        "limit_open" | "limit_close" | "restrictedAPI" | "offline" => TradingStatus::Halted,
        _ => TradingStatus::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::keys::{KEY_LOTSIZE, KEY_MINSTEP};
    use serde_json::json;

    #[test]
    fn dated_futures_expire_and_all_have_a_status() {
        use hw_types::keys::{KEY_LASTTRADEDATE, KEY_TRADINGSTATUS};
        let read = |kind: &str, time: &str, status: &str| {
            let row = json!({"symbol": "X", "pricePrecision": "1", "quantityPrecision": "0",
                "type": kind, "deliveryTime": time, "status": status});
            listed_row(&row).unwrap().1.refs.split_off(2)
        };
        assert_eq!(
            read("delivery", "1806048000000", "online"),
            [(KEY_LASTTRADEDATE, 20_270_326), (KEY_TRADINGSTATUS, 17)]
        );
        for (status, code) in [
            ("listed", 21),
            ("limit_open", 2),
            ("offline", 2),
            ("new", 20),
        ] {
            assert_eq!(read("perpetual", "", status), [(KEY_TRADINGSTATUS, code)]);
        }
    }

    #[test]
    fn shares_are_not_streamed() {
        for (row, expected) in [
            (json!({"symbol": "RXUSDT", "isReality": "yes"}), false),
            (json!({"symbol": "BTCUSDT", "isReality": "no"}), true),
            (json!({"symbol": "BTCUSDT"}), true),
        ] {
            assert_eq!(is_streamed(&row), expected);
        }
    }

    #[test]
    fn futures_have_steps_and_spot_only_decimals() {
        let row = json!({"symbol": "BTCUSDT", "pricePrecision": "1", "quantityPrecision": "4", "priceMultiplier": "0.5", "quantityMultiplier": "0.0001"});
        let (name, future) = listed_row(&row).unwrap();
        assert_eq!(
            (name.as_str(), future.px_decimals, future.qty_decimals),
            ("BTCUSDT", 1, 4)
        );
        assert_eq!(future.refs, [(KEY_MINSTEP, 5), (KEY_LOTSIZE, 1)]);
        let row = json!({"symbol": "PEPEUSDT", "pricePrecision": "9", "quantityPrecision": "0"});
        let spot = listed_row(&row).unwrap().1;
        assert_eq!((spot.px_decimals, spot.qty_decimals), (9, 0));
        assert_eq!(spot.refs, [(KEY_MINSTEP, 1), (KEY_LOTSIZE, 1)]);
        assert_eq!(listed_row(&json!({"symbol": "X"})), None);
    }
}
