//! The decimal places of each coin, as the exchange lists them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context, Result};
use log::warn;
use serde_json::{json, Value};

/// A price has at most this many decimal places, less those of the quantity.
const PERP_DECIMALS: u8 = 6;
const SPOT_DECIMALS: u8 = 8;

const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(30);

/// Which list a coin is on.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Market<'a> {
    Perp,
    Spot,
    /// Perpetuals of the builder with this name (HIP-3).
    Builder(&'a str),
}

impl<'a> Market<'a> {
    pub(crate) fn of(coin: &'a str) -> Self {
        if let Some((builder, _)) = coin.split_once(':') {
            Self::Builder(builder)
        } else if coin.contains('/') || coin.starts_with('@') {
            Self::Spot
        } else {
            Self::Perp
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Decimals {
    pub(crate) px: u8,
    pub(crate) qty: u8,
}

impl Decimals {
    fn new(total: u8, qty: u8) -> Self {
        Self {
            px: total.saturating_sub(qty).max(1),
            qty,
        }
    }
}

type Listing = BTreeMap<String, Decimals>;

/// The listed ones of `coins`. Asks again until the exchange answers: a guess would put
/// wrong prices on the bus.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    rest_base: &str,
    coins: &[String],
) -> Vec<(String, Decimals)> {
    let mut wait = FIRST_RETRY;
    let listing = loop {
        match fetch_once(client, rest_base, coins).await {
            Ok(listing) => break listing,
            Err(e) => warn!("[hl] no list of coins, asking again in {wait:?}: {e:#}"),
        }
        tokio::time::sleep(wait).await;
        wait = wait.saturating_mul(2).min(LAST_RETRY);
    };
    coins
        .iter()
        .filter_map(|coin| match listing.get(coin) {
            Some(decimals) => Some((coin.clone(), *decimals)),
            None => {
                warn!("[hl] {coin} is not listed and left out");
                None
            }
        })
        .collect()
}

async fn fetch_once(
    client: &reqwest::Client,
    rest_base: &str,
    coins: &[String],
) -> Result<Listing> {
    let ask = |body: Value| async move {
        let request = client.post(format!("{rest_base}/info")).json(&body);
        let answer = request.send().await?.error_for_status()?;
        anyhow::Ok(answer.json::<Value>().await?)
    };
    let markets: BTreeSet<Market<'_>> = coins.iter().map(|coin| Market::of(coin)).collect();
    // The exchange answers a question about an unknown builder like one it cannot handle now.
    let builders = if markets.iter().any(|m| matches!(m, Market::Builder(_))) {
        builder_names(&ask(json!({"type": "perpDexs"})).await?)?
    } else {
        BTreeSet::new()
    };

    let mut listing = Listing::new();
    for market in markets {
        listing.extend(match market {
            Market::Perp => perps(&ask(json!({"type": "meta"})).await?)?,
            Market::Spot => spot(&ask(json!({"type": "spotMeta"})).await?)?,
            Market::Builder(name) if builders.contains(name) => {
                perps(&ask(json!({"type": "meta", "dex": name})).await?)?
            }
            Market::Builder(_) => continue,
        });
    }
    Ok(listing)
}

fn builder_names(answer: &Value) -> Result<BTreeSet<String>> {
    let builders = answer.as_array().context("no list of builders")?;
    // The first entry is null and stands for the exchange itself.
    Ok(builders
        .iter()
        .filter_map(|builder| Some(builder.get("name")?.as_str()?.to_owned()))
        .collect())
}

fn perps(meta: &Value) -> Result<Listing> {
    Ok(array(meta, "universe")?
        .iter()
        .filter_map(|coin| {
            let name = coin.get("name")?.as_str()?.to_owned();
            Some((name, Decimals::new(PERP_DECIMALS, qty_decimals(coin)?)))
        })
        .collect())
}

fn spot(meta: &Value) -> Result<Listing> {
    // A pair names its tokens by their index, which is not always their place in the list.
    let tokens: BTreeMap<u64, u8> = array(meta, "tokens")?
        .iter()
        .filter_map(|token| Some((token.get("index")?.as_u64()?, qty_decimals(token)?)))
        .collect();
    Ok(array(meta, "universe")?
        .iter()
        .filter_map(|pair| {
            let name = pair.get("name")?.as_str()?.to_owned();
            let base = pair.get("tokens")?.get(0)?.as_u64()?;
            Some((name, Decimals::new(SPOT_DECIMALS, *tokens.get(&base)?)))
        })
        .collect())
}

fn array<'a>(object: &'a Value, name: &str) -> Result<&'a Vec<Value>> {
    object
        .get(name)
        .and_then(Value::as_array)
        .with_context(|| format!("no {name} in the answer"))
}

fn qty_decimals(item: &Value) -> Option<u8> {
    u8::try_from(item.get("szDecimals")?.as_u64()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[test]
    fn a_coin_name_tells_its_market() {
        for (coin, market) in [
            ("BTC", Market::Perp),
            ("PURR/USDC", Market::Spot),
            ("@107", Market::Spot),
            ("xyz:TSLA", Market::Builder("xyz")),
        ] {
            assert_eq!(Market::of(coin), market);
        }
    }

    #[test]
    fn reads_the_lists_of_the_exchange() {
        let meta = json!({"universe": [
            {"name": "BTC", "szDecimals": 5}, {"name": "kPEPE", "szDecimals": 0}, {"name": "X"}
        ]});
        let listing = perps(&meta).unwrap();
        assert_eq!(listing["BTC"], Decimals { px: 1, qty: 5 });
        assert_eq!(listing["kPEPE"], Decimals { px: 6, qty: 0 });
        assert_eq!(listing.len(), 2);

        let meta = json!({
            "universe": [{"name": "PURR/USDC", "tokens": [1, 0]}, {"name": "@5", "tokens": [9, 0]},
                {"name": "@6", "tokens": [7, 0]}],
            "tokens": [{"index": 0, "szDecimals": 8}, {"index": 9, "szDecimals": 2},
                {"index": 1, "szDecimals": 0}]
        });
        let listing = spot(&meta).unwrap();
        assert_eq!(listing["PURR/USDC"], Decimals { px: 8, qty: 0 });
        assert_eq!(listing["@5"], Decimals { px: 6, qty: 2 });
        assert_eq!(listing.len(), 2);

        let builders = builder_names(&json!([null, {"name": "xyz"}])).unwrap();
        assert_eq!(builders, BTreeSet::from(["xyz".to_owned()]));
        assert!(perps(&json!(null)).is_err());
        assert!(spot(&json!({"universe": []})).is_err());
    }

    /// An exchange that gives `answers` (status, body), one per connection. Returns its address.
    fn exchange(answers: Vec<(u16, Value)>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for (status, body) in answers {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"}") {
                    let mut byte = [0];
                    stream.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                let body = body.to_string();
                let head = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all((head + &body).as_bytes()).unwrap();
            }
        });
        address
    }

    #[tokio::test]
    async fn asks_again_and_leaves_out_what_is_not_listed() {
        let btc = json!({"universe": [{"name": "BTC", "szDecimals": 5}]});
        let address = exchange(vec![
            (429, json!(null)),
            (200, json!([null, {"name": "xyz"}])),
            (200, btc),
            (
                200,
                json!({"universe": [{"name": "xyz:TSLA", "szDecimals": 3}]}),
            ),
        ]);
        let coins = ["BTC", "xyz:TSLA", "nope:TSLA", "OLD"].map(str::to_owned);
        let client = reqwest::Client::new();
        let listed = fetch(&client, &address, &coins).await;
        assert_eq!(
            listed,
            [
                ("BTC".to_owned(), Decimals { px: 1, qty: 5 }),
                ("xyz:TSLA".to_owned(), Decimals { px: 3, qty: 3 }),
            ]
        );
    }
}
