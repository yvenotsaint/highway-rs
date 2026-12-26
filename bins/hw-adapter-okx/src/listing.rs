#![forbid(unsafe_code)]

//! What the exchange lists: decimal places, steps and the details of options.

use std::collections::BTreeSet;

use anyhow::{bail, Context, Result};
use hw_crypto::fields::expiry;
use hw_crypto::{get_json, parse_fixed_decimal, Listed, Listing, Network, TradingStatus};
use hw_types::keys::{KEY_OPTIONTYPE, KEY_STRIKE};
use serde_json::Value;

use crate::product::InstType;

/// The instruments of `inst_type`, for options only those of the families in `symbols`.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    inst_type: InstType,
    symbols: &[String],
) -> Result<Listing> {
    // The exchange lists options only one family at a time.
    let families = match inst_type {
        InstType::Option => families(symbols).into_iter().map(Some).collect(),
        InstType::Spot | InstType::Swap | InstType::Futures => vec![None],
    };
    let mut listing = Listing::new();
    for family in families {
        let mut request = client
            .get(format!("{rest_base}/api/v5/public/instruments"))
            .query(&[("instType", inst_type.api_name())]);
        if let Some(family) = family {
            request = request.query(&[("instFamily", family)]);
        }
        if net.is_sandbox() {
            request = request.header("x-simulated-trading", "1");
        }
        let Some(answer) = get_json(request).await? else {
            continue;
        };
        if answer.get("code").and_then(Value::as_str) != Some("0") {
            bail!("{}", answer.get("msg").unwrap_or(&Value::Null));
        }
        let rows = answer.get("data").and_then(Value::as_array);
        listing.extend(
            rows.context("no data in the answer")?
                .iter()
                .filter_map(listed_row),
        );
    }
    Ok(listing)
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let text = |field| row.get(field).and_then(Value::as_str);
    let mut listed = Listed::new(text("tickSz")?, text("lotSz")?)?;
    // Both are empty unless it is an option.
    match text("optType") {
        Some("C") => listed.refs.push((KEY_OPTIONTYPE, 1)),
        Some("P") => listed.refs.push((KEY_OPTIONTYPE, 2)),
        _ => {}
    }
    if let Some(strike) = text("stk").and_then(|s| parse_fixed_decimal(s, listed.px_decimals)) {
        listed.refs.push((KEY_STRIKE, strike));
    }
    // For spot and swaps it would be the time of their delisting.
    if matches!(text("instType"), Some("FUTURES" | "OPTION")) {
        listed.refs.extend(expiry(row, "expTime"));
    }
    if let Some(state) = text("state") {
        listed = listed.with_status(trading_status(state));
    }
    Some((text("instId")?.to_ascii_uppercase(), listed))
}

pub(crate) fn trading_status(state: &str) -> TradingStatus {
    match state {
        "live" => TradingStatus::Trading,
        "preopen" => TradingStatus::PreOpen,
        "suspend" | "rebase" | "post_only" => TradingStatus::Halted,
        "expired" | "settling" => TradingStatus::Closed,
        _ => TradingStatus::Unknown,
    }
}

/// The index of an instrument: `BTC-USD` of `BTC-USD-SWAP` and of `BTC-USD_UM-270129`, whose
/// margin is in another currency.
pub(crate) fn index_of(name: &str) -> &str {
    let quote = name.find('-').map_or(0, |dash| dash.saturating_add(1));
    let end = name
        .char_indices()
        .find(|&(at, c)| at > quote && matches!(c, '-' | '_'));
    end.and_then(|(at, _)| name.get(..at)).unwrap_or(name)
}

/// `BTC-USD` of `BTC-USD-261225-50000-C`.
pub(crate) fn families(symbols: &[String]) -> BTreeSet<String> {
    symbols
        .iter()
        .filter_map(|symbol| {
            let mut parts = symbol.split('-');
            Some(format!("{}-{}", parts.next()?, parts.next()?))
        })
        .collect()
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
    async fn options_are_listed_by_family() {
        let option = r#"{"code":"0","data":[{"instId":"BTC-USD-261225-50000-C","tickSz":"0.0001","lotSz":"1","optType":"C","stk":"50000"}]}"#;
        let refused = r#"{"code":"51000","msg":"Parameter instFamily error"}"#;
        let (base, asked) = exchange(vec![(200, option), (400, refused)]).await;
        let client = build_rest_client(5).unwrap();
        let wanted = parse_names("BTC-USD-261225-50000-C,XYZ-USD-261225-1-P,BTC-USD-261225-1-P");
        let listing = fetch(&client, &base, Network::Mainnet, InstType::Option, &wanted)
            .await
            .unwrap();
        assert_eq!(listing.len(), 1);
        let option = &listing["BTC-USD-261225-50000-C"];
        assert_eq!((option.px_decimals, option.qty_decimals), (4, 0));
        assert!(option.refs.contains(&(KEY_OPTIONTYPE, 1)));
        assert!(option.refs.contains(&(KEY_STRIKE, 500_000_000)));
        let path = "GET /api/v5/public/instruments?instType=OPTION&instFamily";
        assert_eq!(
            *asked.lock().unwrap(),
            [
                format!("{path}=BTC-USD HTTP/1.1"),
                format!("{path}=XYZ-USD HTTP/1.1")
            ]
        );
    }

    #[tokio::test]
    async fn an_error_is_no_list() {
        let busy = r#"{"code":"50011","msg":"Too Many Requests","data":[]}"#;
        let (base, _) = exchange(vec![(200, busy)]).await;
        let client = build_rest_client(5).unwrap();
        let answer = fetch(&client, &base, Network::Mainnet, InstType::Swap, &[]).await;
        assert!(answer.unwrap_err().to_string().contains("Too Many"));
    }

    #[test]
    fn every_kind_of_name_has_its_index() {
        for (name, index) in [
            ("BTC-USDT", "BTC-USDT"),
            ("BTC-USDT-SWAP", "BTC-USDT"),
            ("BTC-USD-261225-50000-C", "BTC-USD"),
            ("BTC-USD_UM-270129", "BTC-USD"),
            ("BTC-USD_UM_XPERP-310404", "BTC-USD"),
            ("BTC", "BTC"),
        ] {
            assert_eq!(index_of(name), index, "{name}");
        }
    }

    #[test]
    fn futures_expire_and_have_a_status() {
        use hw_types::keys::{KEY_LASTTRADEDATE, KEY_TRADINGSTATUS};
        let read = |kind: &str, state: &str| {
            let row = json!({"instId": "X", "instType": kind, "tickSz": "0.1", "lotSz": "1",
                "expTime": "1806048000000", "state": state});
            listed_row(&row).unwrap().1.refs.split_off(2)
        };
        let expiry = (KEY_LASTTRADEDATE, 20_270_326);
        assert_eq!(read("FUTURES", "live"), [expiry, (KEY_TRADINGSTATUS, 17)]);
        assert_eq!(read("OPTION", "preopen"), [expiry, (KEY_TRADINGSTATUS, 21)]);
        for (state, code) in [
            ("suspend", 2),
            ("post_only", 2),
            ("expired", 18),
            ("new", 20),
        ] {
            assert_eq!(read("SPOT", state), [(KEY_TRADINGSTATUS, code)], "{state}");
        }
    }

    #[test]
    fn a_swap_is_no_put_option() {
        let row = json!({"instId": "BTC-USDT-SWAP", "tickSz": "0.1", "lotSz": "0.01", "optType": "", "stk": ""});
        let (name, swap) = listed_row(&row).unwrap();
        assert_eq!(name, "BTC-USDT-SWAP");
        assert_eq!(Some(swap), Listed::new("0.1", "0.01"));
    }
}
