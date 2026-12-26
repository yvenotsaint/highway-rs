#![forbid(unsafe_code)]

//! What the exchange lists: decimal places, steps and the details of options.

use std::collections::BTreeSet;

use anyhow::{Context, Result};
use hw_crypto::fields::expiry;
use hw_crypto::{get_json, parse_json_decimal, Listed, Listing, TradingStatus};
use hw_types::keys::{KEY_OPTIONTYPE, KEY_STRIKE};
use serde_json::Value;

use crate::mapper::{classify, number};

/// The parts of the exchange's list that have `instruments`. All of it takes 10 s.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    rest_base: &str,
    instruments: &[String],
) -> Result<Listing> {
    let parts: BTreeSet<(&str, Option<&str>)> = instruments.iter().map(|i| list_part(i)).collect();
    let mut listing = Listing::new();
    for (currency, kind) in parts {
        let mut request = client
            .get(format!("{rest_base}/public/get_instruments"))
            .query(&[("currency", currency), ("expired", "false")]);
        if let Some(kind) = kind {
            request = request.query(&[("kind", kind)]);
        }
        let Some(answer) = get_json(request).await? else {
            continue;
        };
        let rows = answer.get("result").and_then(Value::as_array);
        listing.extend(
            rows.context("no result in the answer")?
                .iter()
                .filter_map(listed_row),
        );
    }
    Ok(listing)
}

/// Currency and kind to ask for. Perpetuals and spot are few, options and dated futures are
/// asked for by the currency that they are paid in.
///
/// A pattern has its currency before the first `-`. If a `*` comes earlier, all is asked for.
fn list_part(name: &str) -> (&str, Option<&str>) {
    let is_open = name
        .split('-')
        .next()
        .is_some_and(|pair| pair.contains('*'));
    if is_open && classify(name).0 != "PERP" {
        return ("any", None);
    }
    match classify(name).0 {
        "PERP" => ("any", Some("future")),
        "SPOT" => ("any", Some("spot")),
        _ => {
            let pair = name.split_once('-').map_or(name, |(pair, _)| pair);
            (pair.split_once('_').map_or(pair, |(_, quote)| quote), None)
        }
    }
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let read = |field| row.get(field).and_then(number);
    // Mark prices are finer than the step.
    let (tick, lot) = (read("tick_size")?, read("min_trade_amount")?);
    let mut listed = Listed::with_min_decimals(&tick, &lot, 4, 2)?;
    if let Some(kind) = row.get("option_type").and_then(Value::as_str) {
        let code = if kind.eq_ignore_ascii_case("call") {
            1
        } else {
            2
        };
        listed.refs.push((KEY_OPTIONTYPE, code));
    }
    let strike = row.get("strike");
    if let Some(strike) = strike.and_then(|v| parse_json_decimal(v, listed.px_decimals)) {
        listed.refs.push((KEY_STRIKE, strike));
    }
    let name = row.get("instrument_name")?.as_str()?;
    // The others have a date far in the future.
    if matches!(classify(name).0, "FUT" | "OPT") {
        listed.refs.extend(expiry(row, "expiration_timestamp"));
    }
    if let Some(state) = row.get("state").and_then(Value::as_str) {
        listed = listed.with_status(trading_status(state));
    }
    Some((name.to_ascii_uppercase(), listed))
}

pub(crate) fn trading_status(state: &str) -> TradingStatus {
    match state {
        "open" => TradingStatus::Trading,
        // Also for the minutes of the daily settlement.
        "settlement" | "locked" | "halted" => TradingStatus::Halted,
        "delivered" | "inactive" | "archivized" => TradingStatus::Closed,
        _ => TradingStatus::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn asks_only_for_the_part_with_the_instrument() {
        for (name, part) in [
            ("BTC-PERPETUAL", ("any", Some("future"))),
            ("AVAX_USDC-PERPETUAL", ("any", Some("future"))),
            ("ETH_BTC", ("any", Some("spot"))),
            ("BTC-29JAN27-90000-C", ("BTC", None)),
            ("AVAX_USDC-27DEC26-5-P", ("USDC", None)),
            ("ETH-26MAR27", ("ETH", None)),
            ("BTC-*", ("BTC", None)),
            ("AVAX_USDC-*-C", ("USDC", None)),
            ("*-PERPETUAL", ("any", Some("future"))),
            ("BTC*", ("any", None)),
            ("SOL_*", ("any", None)),
        ] {
            assert_eq!(list_part(name), part, "{name}");
        }
    }

    #[test]
    fn dated_instruments_expire_and_all_have_a_status() {
        use hw_types::keys::{KEY_LASTTRADEDATE, KEY_TRADINGSTATUS};
        let read = |name: &str, at: u64, state: &str| {
            let row = json!({"instrument_name": name, "tick_size": 0.5, "min_trade_amount": 1.0,
                "expiration_timestamp": at, "state": state});
            listed_row(&row).unwrap().1.refs.split_off(2)
        };
        let expiry = (KEY_LASTTRADEDATE, 20_270_326);
        for name in ["BTC-26MAR27", "BTC-26MAR27-90000-C"] {
            let refs = read(name, 1_806_048_000_000, "open");
            assert_eq!(refs, [expiry, (KEY_TRADINGSTATUS, 17)]);
        }
        for (state, code) in [("settlement", 2), ("archivized", 18), ("new", 20)] {
            let refs = read("BTC-PERPETUAL", 32_503_708_800_000, state);
            assert_eq!(refs, [(KEY_TRADINGSTATUS, code)]);
        }
    }

    #[test]
    fn reads_the_listed_steps() {
        let row = json!({"instrument_name": "BTC-29JAN27-90000-C", "tick_size": 0.0001, "min_trade_amount": 0.1, "option_type": "call", "strike": 90000.0});
        let (name, option) = listed_row(&row).unwrap();
        assert_eq!(
            (name.as_str(), option.px_decimals, option.qty_decimals),
            ("BTC-29JAN27-90000-C", 4, 2)
        );
        assert!(option.refs.contains(&(KEY_OPTIONTYPE, 1)));
        assert!(option.refs.contains(&(KEY_STRIKE, 900_000_000)));
        let row = json!({"instrument_name": "1000MOG_USDC-PERPETUAL", "tick_size": 1e-8, "min_trade_amount": 1.0});
        assert_eq!(listed_row(&row).unwrap().1.px_decimals, 8);
    }
}
