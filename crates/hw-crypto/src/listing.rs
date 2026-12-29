#![forbid(unsafe_code)]

//! What an exchange lists about its instruments: decimal places and fixed values.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use hw_types::keys::{KEY_LOTSIZE, KEY_MINSTEP};
use hw_types::KeyId;
use log::warn;
use reqwest::StatusCode;
use serde_json::Value;

use crate::status::{Statuses, TradingStatus, Watched};
use crate::{decimals_from_step, parse_fixed_decimal};

const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(30);

/// Some lists have several megabytes.
const LISTING_TIMEOUT: Duration = Duration::from_secs(60);

/// The instruments of an exchange by their upper-case names.
pub type Listing = BTreeMap<String, Listed>;

/// What the adapter must know of an instrument before it can publish it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub px_decimals: u8,
    pub qty_decimals: u8,
    /// Values that do not change, such as the steps, at the scale of their key.
    pub refs: Vec<(KeyId, i64)>,
    /// A future that ends on a date, on a market where most do not.
    pub is_dated: bool,
    /// Unknown if the exchange says nothing about it.
    pub status: TradingStatus,
}

impl Listed {
    /// From the smallest steps of price and quantity. `None` unless both are above zero.
    #[must_use]
    pub fn new(tick: &str, lot: &str) -> Option<Self> {
        Self::with_min_decimals(tick, lot, 0, 0)
    }

    /// Like [`Listed::new`], with at least so many decimal places.
    #[must_use]
    pub fn with_min_decimals(tick: &str, lot: &str, px: u8, qty: u8) -> Option<Self> {
        let px_decimals = decimals_from_step(tick).max(px);
        let qty_decimals = decimals_from_step(lot).max(qty);
        let step = |raw, decimals| parse_fixed_decimal(raw, decimals).filter(|step| *step > 0);
        let refs = vec![
            (KEY_MINSTEP, step(tick, px_decimals)?),
            (KEY_LOTSIZE, step(lot, qty_decimals)?),
        ];
        Some(Self {
            px_decimals,
            qty_decimals,
            refs,
            is_dated: false,
            status: TradingStatus::Unknown,
        })
    }

    /// The same with this status, which is one of the `refs`.
    #[must_use]
    pub fn with_status(mut self, status: TradingStatus) -> Self {
        self.status = status;
        self.refs.push(status.pair());
        self
    }

    /// To watch the status of this instrument, which is published as `local_id`.
    #[must_use]
    pub fn watched(&self, name: &str, local_id: u32) -> Watched {
        Watched {
            name: name.to_owned(),
            local_id,
            status: self.status,
        }
    }
}

/// Only the statuses, for [`crate::watch_statuses`].
#[must_use]
pub fn statuses(listing: Listing) -> Statuses {
    let of = |(name, listed): (String, Listed)| (name, listed.status);
    listing.into_iter().map(of).collect()
}

/// The list of the exchange. Calls `ask` again until it answers: a guess would put wrong prices
/// on the bus.
pub async fn first_listing<F, A>(venue: &str, ask: F) -> Listing
where
    F: Fn() -> A,
    A: Future<Output = Result<Listing>>,
{
    let mut wait = FIRST_RETRY;
    loop {
        match ask().await {
            Ok(listing) => return listing,
            Err(e) => warn!("[{venue}] no list of instruments, asking again in {wait:?}: {e:#}"),
        }
        tokio::time::sleep(wait).await;
        wait = wait.saturating_mul(2).min(LAST_RETRY);
    }
}

/// The listed ones of `wanted`, in their order, from the [`first_listing`].
pub async fn listed<F, A>(venue: &str, wanted: &[String], ask: F) -> Vec<(String, Listed)>
where
    F: Fn() -> A,
    A: Future<Output = Result<Listing>>,
{
    let mut listing = first_listing(venue, ask).await;
    let mut found = Vec::with_capacity(wanted.len());
    for name in wanted {
        match listing.remove(name) {
            Some(entry) => found.push((name.clone(), entry)),
            None => warn!("[{venue}] {name} is not listed with its steps and left out"),
        }
    }
    found
}

/// The answer to `request`. `None` if the exchange does not accept the question, for example
/// because it does not know a name in it.
///
/// # Errors
///
/// When there is no answer, or it is another error or no JSON.
pub async fn get_json(request: reqwest::RequestBuilder) -> reqwest::Result<Option<Value>> {
    let answer = request.timeout(LISTING_TIMEOUT).send().await?;
    // CANCEL-SAFE: after a timeout the unfinished answer is dropped, and asked for again.
    if answer.status() == StatusCode::BAD_REQUEST {
        // Without the query, which can contain a signature.
        let url = answer.url();
        let host = url.host_str().unwrap_or_default();
        warn!("the exchange refuses {host}{}", url.path());
        return Ok(None);
    }
    answer.error_for_status()?.json().await.map(Some)
}

/// `names` as the exchanges write them: comma-separated, upper case, each one once.
#[must_use]
pub fn parse_names(names: &str) -> Vec<String> {
    let mut parsed = Vec::new();
    for name in names.split(',') {
        let name = name.trim().to_ascii_uppercase();
        if !name.is_empty() && !parsed.contains(&name) {
            parsed.push(name);
        }
    }
    parsed
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::cell::Cell;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn steps_give_the_decimals() {
        let listed = Listed::new("0.0001", "1").unwrap();
        assert_eq!((listed.px_decimals, listed.qty_decimals), (4, 0));
        assert_eq!(listed.refs, [(KEY_MINSTEP, 1), (KEY_LOTSIZE, 1)]);
        let listed = Listed::with_min_decimals("0.5", "10", 4, 2).unwrap();
        assert_eq!((listed.px_decimals, listed.qty_decimals), (4, 2));
        assert_eq!(listed.refs, [(KEY_MINSTEP, 5_000), (KEY_LOTSIZE, 1_000)]);
        for (tick, lot) in [("", "1"), ("0", "1"), ("0.1", "0"), ("0.1", "x")] {
            assert_eq!(Listed::new(tick, lot), None, "{tick} {lot}");
        }
    }

    #[test]
    fn a_status_is_published_and_watched() {
        let listed = Listed::new("1", "1").unwrap();
        assert_eq!(listed.status, TradingStatus::Unknown);
        let listed = listed.with_status(TradingStatus::Halted);
        assert_eq!(listed.refs.last(), Some(&TradingStatus::Halted.pair()));
        assert_eq!(listed.watched("A", 7).status, TradingStatus::Halted);
        let all = statuses(Listing::from([("A".to_owned(), listed)]));
        assert_eq!(
            all,
            Statuses::from([("A".to_owned(), TradingStatus::Halted)])
        );
    }

    #[test]
    fn names_are_cleaned() {
        assert_eq!(parse_names(" btc, ETH,,BTC "), ["BTC", "ETH"]);
    }

    #[tokio::test]
    async fn asks_until_there_is_a_list_and_leaves_out_the_rest() {
        let asked = Cell::new(0);
        let wanted = parse_names("B,NOPE,A");
        let found = listed("test", &wanted, || async {
            asked.set(asked.get() + 1);
            anyhow::ensure!(asked.get() == 2, "not yet");
            let entry = Listed::new("0.1", "1").unwrap();
            Ok(["A", "B", "C"]
                .map(|n| (n.to_owned(), entry.clone()))
                .into())
        })
        .await;
        assert_eq!(asked.get(), 2);
        let names: Vec<&str> = found.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["B", "A"]);
    }

    #[tokio::test]
    async fn only_a_refused_question_has_no_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move {
            for (status, body) in [(400, "{}"), (503, "{}"), (200, "no json"), (200, "[1]")] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let length = body.len();
                let answer = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        let client = crate::build_rest_client(5).unwrap();
        assert_eq!(get_json(client.get(&url)).await.unwrap(), None);
        assert!(get_json(client.get(&url)).await.is_err());
        assert!(get_json(client.get(&url)).await.is_err());
        let answer = get_json(client.get(&url)).await.unwrap();
        assert_eq!(answer, Some(serde_json::json!([1])));
    }
}
