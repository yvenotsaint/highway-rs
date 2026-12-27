//! The decimal places of each coin, as the exchange lists them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context, Result};
use hw_crypto::{
    matches_pattern, Listed, Listing, TradingStatus, FAST_STATUS_INTERVAL, STATUS_INTERVAL,
};
use serde_json::{json, Value};

/// A price has at most this many decimal places, less those of the quantity.
const PERP_DECIMALS: u8 = 6;
const SPOT_DECIMALS: u8 = 8;

/// The time between two questions if there are many. Each costs 20 of the 1200 points that the
/// exchange gives an address in a minute, so this is a fifth of them.
const PER_QUESTION: Duration = Duration::from_secs(5);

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

/// A coin whose price and quantity have at most `total` decimal places together.
fn coin(total: u8, qty: u8, status: TradingStatus) -> Listed {
    Listed {
        px_decimals: total.saturating_sub(qty).max(1),
        qty_decimals: qty,
        refs: vec![status.pair()],
        is_dated: false,
        status,
    }
}

/// Only what a term chooses on its own market: `*` does not mean the pairs of the spot market.
pub(crate) fn chosen(mut listing: Listing, terms: &[String]) -> Listing {
    listing.retain(|name, _| {
        let is_match =
            |term: &String| Market::of(term) == Market::of(name) && matches_pattern(term, name);
        terms.iter().any(is_match)
    });
    listing
}

/// How often to ask for the lists of the markets on which `coins` are. A coin that is delisted
/// is announced nowhere else.
pub(crate) fn interval(coins: &[String]) -> Duration {
    let markets: BTreeSet<Market<'_>> = coins.iter().map(|coin| Market::of(coin)).collect();
    let has_builders = markets.iter().any(|m| matches!(m, Market::Builder(_)));
    // The names of the builders are a list too.
    let questions = markets.len().saturating_add(usize::from(has_builders));
    let questions = u32::try_from(questions).unwrap_or(u32::MAX);
    let needed = PER_QUESTION.saturating_mul(questions);
    needed.clamp(FAST_STATUS_INTERVAL, STATUS_INTERVAL)
}

/// The lists of the markets on which `coins` are.
pub(crate) async fn fetch(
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
        .filter_map(|row| {
            let name = row.get("name")?.as_str()?.to_owned();
            // The only state that the exchange has.
            let status = match row.get("isDelisted").and_then(Value::as_bool) {
                Some(true) => TradingStatus::Closed,
                _ => TradingStatus::Trading,
            };
            Some((name, coin(PERP_DECIMALS, qty_decimals(row)?, status)))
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
            let status = TradingStatus::Trading;
            Some((name, coin(SPOT_DECIMALS, *tokens.get(&base)?, status)))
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

    /// What the list has for a coin that is traded.
    fn traded(px_decimals: u8, qty_decimals: u8) -> Listed {
        let status = TradingStatus::Trading;
        Listed {
            px_decimals,
            qty_decimals,
            refs: vec![status.pair()],
            is_dated: false,
            status,
        }
    }

    #[test]
    fn many_lists_are_asked_for_less_often() {
        let seconds = |coins: &str| {
            let coins: Vec<String> = coins.split(',').map(str::to_owned).collect();
            interval(&coins).as_secs()
        };
        assert_eq!(seconds("BTC,ETH"), 10);
        assert_eq!(seconds("BTC,@1"), 10);
        assert_eq!(seconds("*,@*,a:X,a:Y,b:*"), 25);
        assert_eq!(seconds("a:,b:,c:,d:,e:,f:,g:,h:,i:,j:,k:,l:,m:"), 60);
    }

    #[tokio::test]
    async fn a_delisted_coin_is_closed() {
        let coins = json!({"universe": [{"name": "BTC", "szDecimals": 5},
            {"name": "OLD", "szDecimals": 1, "isDelisted": true}]});
        let address = exchange(vec![(200, coins)]);
        let client = reqwest::Client::new();
        let listing = fetch(&client, &address, &["OLD".into()]).await;
        let statuses = hw_crypto::statuses(listing.unwrap());
        assert_eq!(statuses["BTC"], TradingStatus::Trading);
        assert_eq!(statuses["OLD"], TradingStatus::Closed);
    }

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
    fn a_pattern_chooses_on_its_own_market() {
        let names = ["BTC", "kPEPE", "@1", "PURR/USDC", "xyz:TSLA", "flx:TSLA"];
        let of = |name: &str| (name.to_owned(), traded(1, 1));
        let choose = |terms: &[&str]| {
            let terms: Vec<String> = terms.iter().map(|t| (*t).to_owned()).collect();
            let chosen = chosen(names.map(of).into(), &terms);
            chosen.into_keys().collect::<Vec<_>>()
        };
        assert_eq!(choose(&["*"]), ["BTC", "kPEPE"]);
        assert_eq!(choose(&["@*", "k*"]), ["@1", "kPEPE"]);
        assert_eq!(
            choose(&["xyz:*", "*/USDC", "BTC"]),
            ["BTC", "PURR/USDC", "xyz:TSLA"]
        );
    }

    #[test]
    fn reads_the_lists_of_the_exchange() {
        let meta = json!({"universe": [
            {"name": "BTC", "szDecimals": 5}, {"name": "kPEPE", "szDecimals": 0}, {"name": "X"}
        ]});
        let listing = perps(&meta).unwrap();
        assert_eq!(listing["BTC"], traded(1, 5));
        assert_eq!(listing["kPEPE"], traded(6, 0));
        assert_eq!(listing.len(), 2);

        let meta = json!({
            "universe": [{"name": "PURR/USDC", "tokens": [1, 0]}, {"name": "@5", "tokens": [9, 0]},
                {"name": "@6", "tokens": [7, 0]}],
            "tokens": [{"index": 0, "szDecimals": 8}, {"index": 9, "szDecimals": 2},
                {"index": 1, "szDecimals": 0}]
        });
        let listing = spot(&meta).unwrap();
        assert_eq!(listing["PURR/USDC"], traded(8, 0));
        assert_eq!(listing["@5"], traded(6, 2));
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
        let ask = || fetch(&client, &address, &coins);
        let listed = hw_crypto::listed("hl", &coins, ask).await;
        assert_eq!(
            listed,
            [
                ("BTC".to_owned(), traded(1, 5)),
                ("xyz:TSLA".to_owned(), traded(3, 3)),
            ]
        );
    }
}
