#![forbid(unsafe_code)]

//! What the exchange lists: decimal places, steps and the details of options.

use std::collections::BTreeSet;

use anyhow::{bail, Context, Result};
use hw_crypto::fields::expiry;
use hw_crypto::{
    decimals_from_step, get_json, parse_fixed_decimal, Listed, Listing, TradingStatus,
};
use hw_types::keys::{KEY_OPTIONTYPE, KEY_STRIKE};
use serde_json::Value;

use crate::product::Category;

/// Contracts that are traded before their coin exists. The exchange leaves them out of the list
/// unless it is asked for them.
const PRE_LAUNCH: &str = "PreLaunch";

/// The instruments of `category`, for options only those on the coins in `symbols`.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    rest_base: &str,
    category: Category,
    symbols: &[String],
) -> Result<Listing> {
    let mut listing = Listing::new();
    for filter in filters(category, symbols) {
        let mut cursor = String::new();
        loop {
            // The exchange sends the cursor in the form that belongs into an address.
            let mut request = client
                .get(format!(
                    "{rest_base}/v5/market/instruments-info?cursor={cursor}"
                ))
                .query(&[("category", category.api_name()), ("limit", "1000")]);
            if let Some(filter) = filter {
                request = request.query(&[filter]);
            }
            let Some(answer) = get_json(request).await? else {
                break;
            };
            let next = add_page(&answer, &mut listing)?;
            if next.is_empty() || next == cursor {
                break;
            }
            cursor = next;
        }
    }
    Ok(listing)
}

/// The lists that make up a category, each by the parameter that asks for it.
fn filters(category: Category, symbols: &[String]) -> Vec<Option<(&'static str, &str)>> {
    match category {
        // Without a coin the exchange lists only the options on BTC.
        Category::Option => {
            let coins: BTreeSet<&str> =
                symbols.iter().filter_map(|s| s.split('-').next()).collect();
            let of = |coin| Some(("baseCoin", coin));
            coins.into_iter().map(of).collect()
        }
        // First those that wait, so that one which starts meanwhile is in the second list.
        Category::Linear | Category::Inverse => {
            vec![Some(("status", PRE_LAUNCH)), None]
        }
        Category::Spot => vec![None],
    }
}

/// Add the instruments of one page. Returns the cursor of the next one, empty after the last.
fn add_page(answer: &Value, listing: &mut Listing) -> Result<String> {
    if answer.get("retCode").and_then(Value::as_i64) != Some(0) {
        bail!("{}", answer.get("retMsg").unwrap_or(&Value::Null));
    }
    let rows = answer.pointer("/result/list").and_then(Value::as_array);
    listing.extend(
        rows.context("no list in the answer")?
            .iter()
            .filter_map(listed_row),
    );
    let next = answer
        .pointer("/result/nextPageCursor")
        .and_then(Value::as_str);
    Ok(next.unwrap_or_default().to_owned())
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let text = |path| row.pointer(path).and_then(Value::as_str);
    let symbol = text("/symbol")?.to_ascii_uppercase();
    let lot = text("/lotSizeFilter/qtyStep").or_else(|| text("/lotSizeFilter/basePrecision"))?;
    // Cheap options have a finer step than `tickSize`.
    let finer = row
        .pointer("/priceFilter/tickSizeStep")
        .and_then(Value::as_array);
    let finest = finer
        .into_iter()
        .flatten()
        .filter_map(|step| step.get("tickSize")?.as_str())
        .chain(text("/priceFilter/tickSize"))
        .max_by_key(|step| decimals_from_step(step))?;
    let mut listed = Listed::new(finest, lot)?;
    // `LinearFutures`, not `LinearPerpetual`
    listed.is_dated = text("/contractType").is_some_and(|kind| kind.ends_with("Futures"));
    if let Some(kind) = text("/optionsType") {
        let code = if kind.eq_ignore_ascii_case("Call") {
            1
        } else {
            2
        };
        listed.refs.push((KEY_OPTIONTYPE, code));
        // `BTC-26DEC26-100000-C`
        let strike = symbol.split('-').nth(2);
        if let Some(strike) = strike.and_then(|s| parse_fixed_decimal(s, listed.px_decimals)) {
            listed.refs.push((KEY_STRIKE, strike));
        }
    }
    // For a perpetual it would be the time of its delisting.
    if listed.is_dated || text("/optionsType").is_some() {
        listed.refs.extend(expiry(row, "deliveryTime"));
    }
    if let Some(status) = text("/status") {
        let phase = text("/preListingInfo/curAuctionPhase");
        listed = listed.with_status(trading_status(status, phase));
    }
    Some((symbol, listed))
}

/// `phase` is that of a contract before its launch. After an opening auction it is traded.
fn trading_status(name: &str, phase: Option<&str>) -> TradingStatus {
    match name {
        "Trading" => TradingStatus::Trading,
        PRE_LAUNCH if phase == Some("ContinuousTrading") => TradingStatus::Trading,
        PRE_LAUNCH | "PendingOpen" => TradingStatus::PreOpen,
        "Delivering" | "Closed" => TradingStatus::Closed,
        _ => TradingStatus::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_crypto::{build_rest_client, parse_names};
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// An exchange that gives `answers`, one per request, and the first lines it was sent.
    async fn exchange(answers: Vec<(u16, &'static str)>) -> (String, Arc<Mutex<Vec<String>>>) {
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
                let line = request.lines().next().unwrap().to_owned();
                log.lock().unwrap().push(line);
                let length = body.len();
                let answer = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (base, asked)
    }

    #[tokio::test]
    async fn options_are_listed_by_coin_and_page() {
        let first = r#"{"retCode":0,"result":{"list":[{"symbol":"ETH-26MAR27-2600-P-USDT","optionsType":"Put","priceFilter":{"tickSize":"0.1","tickSizeStep":[{"min":"0","max":"5","tickSize":"0.01"},{"min":"5","max":"","tickSize":"0.1"}]},"lotSizeFilter":{"qtyStep":"0.1"}}],"nextPageCursor":"0%2C1"}}"#;
        let last = r#"{"retCode":0,"result":{"list":[{"symbol":"ETH-26MAR27-2600-C-USDT","optionsType":"Call","priceFilter":{"tickSize":"0.1"},"lotSizeFilter":{"qtyStep":"0.1"}}],"nextPageCursor":""}}"#;
        let (base, asked) = exchange(vec![(200, first), (200, last)]).await;
        let client = build_rest_client(5).unwrap();
        let wanted = parse_names("ETH-26MAR27-2600-P-USDT,ETH-26MAR27-2600-C-USDT");
        let listing = fetch(&client, &base, Category::Option, &wanted)
            .await
            .unwrap();
        let put = &listing["ETH-26MAR27-2600-P-USDT"];
        assert_eq!((put.px_decimals, put.qty_decimals), (2, 1));
        assert!(put.refs.contains(&(KEY_OPTIONTYPE, 2)));
        assert!(put.refs.contains(&(KEY_STRIKE, 260_000)));
        let call = &listing["ETH-26MAR27-2600-C-USDT"];
        assert_eq!(call.px_decimals, 1);
        assert!(call.refs.contains(&(KEY_OPTIONTYPE, 1)));
        let line = |cursor| {
            format!("GET /v5/market/instruments-info?cursor={cursor}&category=option&limit=1000&baseCoin=ETH HTTP/1.1")
        };
        assert_eq!(*asked.lock().unwrap(), [line(""), line("0%2C1")]);
    }

    #[tokio::test]
    async fn contracts_before_their_launch_are_listed_too() {
        const EARLY: &str = r#"{"retCode":0,"result":{"list":[{"symbol":"NEWUSDT","contractType":"LinearPerpetual","status":"PreLaunch","preListingInfo":{"curAuctionPhase":"ContinuousTrading"},"priceFilter":{"tickSize":"0.1"},"lotSizeFilter":{"qtyStep":"1"}},{"symbol":"SOONUSDT","contractType":"LinearPerpetual","status":"PreLaunch","preListingInfo":{"curAuctionPhase":"CallAuction"},"priceFilter":{"tickSize":"0.1"},"lotSizeFilter":{"qtyStep":"1"}}]}}"#;
        const USUAL: &str = r#"{"retCode":0,"result":{"list":[{"symbol":"BTCUSDT","contractType":"LinearPerpetual","status":"Trading","priceFilter":{"tickSize":"0.1"},"lotSizeFilter":{"qtyStep":"1"}}]}}"#;
        let (base, asked) = exchange(vec![(200, EARLY), (200, USUAL)]).await;
        let client = build_rest_client(5).unwrap();
        let listing = fetch(&client, &base, Category::Linear, &[]).await.unwrap();
        let status = |name: &str| listing[name].status;
        assert_eq!(status("BTCUSDT"), TradingStatus::Trading);
        assert_eq!(status("NEWUSDT"), TradingStatus::Trading);
        assert_eq!(status("SOONUSDT"), TradingStatus::PreOpen);
        let asked = asked.lock().unwrap().clone();
        assert!(asked[0].contains("category=linear&limit=1000&status=PreLaunch"));
        assert!(!asked[1].contains("status="));

        // Without one of the two lists, its contracts would look as if they were gone.
        let (base, _) = exchange(vec![(200, EARLY), (200, r#"{"retCode":10016}"#)]).await;
        assert!(fetch(&client, &base, Category::Linear, &[]).await.is_err());
    }

    #[tokio::test]
    async fn an_error_is_no_list() {
        let (base, _) = exchange(vec![(
            200,
            r#"{"retCode":10006,"retMsg":"Too many visits!"}"#,
        )])
        .await;
        let client = build_rest_client(5).unwrap();
        let answer = fetch(&client, &base, Category::Linear, &[]).await;
        assert!(answer.unwrap_err().to_string().contains("Too many"));
    }

    #[test]
    fn spot_has_another_name_for_the_quantity_step() {
        let row = json!({"symbol": "PEPEUSDT", "priceFilter": {"tickSize": "0.000000001"}, "lotSizeFilter": {"basePrecision": "1"}});
        assert_eq!(
            listed_row(&row).unwrap().1,
            Listed::new("0.000000001", "1").unwrap()
        );
    }

    #[test]
    fn futures_and_options_expire_and_all_have_a_status() {
        use hw_types::keys::{KEY_LASTTRADEDATE, KEY_TRADINGSTATUS};
        let read = |kind: &str, field: &str, status: &str| {
            let mut row = json!({
                "symbol": "X-26MAR27-1-C", "status": status, "deliveryTime": "1806048000000",
                "priceFilter": {"tickSize": "0.1"}, "lotSizeFilter": {"qtyStep": "1"}
            });
            row[field] = kind.into();
            let refs = listed_row(&row).unwrap().1.refs;
            let value = |wanted| refs.iter().find(|(key, _)| *key == wanted).map(|(_, v)| *v);
            (value(KEY_LASTTRADEDATE), value(KEY_TRADINGSTATUS))
        };
        let date = Some(20_270_326);
        let kind = "contractType";
        assert_eq!(read("LinearFutures", kind, "Trading"), (date, Some(17)));
        assert_eq!(read("Call", "optionsType", "Delivering"), (date, Some(18)));
        assert_eq!(read("LinearPerpetual", kind, "PreLaunch"), (None, Some(21)));
        assert_eq!(read("LinearPerpetual", kind, "Other"), (None, Some(20)));
    }

    #[test]
    fn dated_futures_are_not_perpetual() {
        for (kind, expected) in [("LinearFutures", true), ("LinearPerpetual", false)] {
            let row = serde_json::json!({
                "symbol": "X", "contractType": kind,
                "priceFilter": {"tickSize": "0.1"}, "lotSizeFilter": {"qtyStep": "1"}
            });
            assert_eq!(listed_row(&row).unwrap().1.is_dated, expected);
        }
    }
}
