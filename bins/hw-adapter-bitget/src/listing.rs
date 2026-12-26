#![forbid(unsafe_code)]

//! What the exchange lists: decimal places, steps and the details of options.

use anyhow::{bail, Context, Result};
use hw_crypto::{get_json, Listed, Listing, Network};
use serde_json::Value;

use crate::product::Category;

/// The instruments of `category`.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    category: Category,
) -> Result<Listing> {
    let mut request = client
        .get(format!("{rest_base}/api/v3/market/instruments"))
        .query(&[("category", category.api_name())]);
    if net.is_sandbox() {
        request = request.header("paptrading", "1");
    }
    let answer = get_json(request)
        .await?
        .context("the question was refused")?;
    if answer.get("code").and_then(Value::as_str) != Some("00000") {
        bail!("{}", answer.get("msg").unwrap_or(&Value::Null));
    }
    let rows = answer.get("data").and_then(Value::as_array);
    Ok(rows
        .context("no data in the answer")?
        .iter()
        .filter_map(listed_row)
        .collect())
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
    Some((text("symbol")?.to_ascii_uppercase(), listed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::keys::{KEY_LOTSIZE, KEY_MINSTEP};
    use serde_json::json;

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
