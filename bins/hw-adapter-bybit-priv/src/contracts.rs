//! The linear contracts of the exchange. Without them, nobody could know in which currencies an
//! account can have positions, because Bybit lists positions for one currency at a time.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use hw_crypto_priv::{price_places, Rest, PLACES};
use log::warn;
use serde_json::Value;
use tokio::time::Instant;

use crate::api::{contracts, later};
use crate::holding::Category;

/// The longest wait of a load for this.
const PATIENCE: Duration = Duration::from_secs(15);
const INTERVAL: Duration = Duration::from_secs(3_600);
const RETRY: Duration = Duration::from_secs(10);
/// They are asked for before the list has come.
const ALWAYS: [&str; 2] = ["USDT", "USDC"];
/// Bybit has two. Each one costs a request in every load.
const MAX_CURRENCIES: usize = 20;
const MAX_CONTRACTS: usize = 100_000;
/// Unknown symbols that have led to a question. Each one does so only once.
const MAX_SOUGHT: usize = 1_000;

#[derive(Debug, Default, PartialEq, Eq)]
struct List {
    currencies: BTreeSet<String>,
    contracts: BTreeMap<String, Contract>,
}

#[derive(Debug, PartialEq, Eq)]
struct Contract {
    settle: String,
    price_places: u8,
}

/// The lists of all sites that a login needs. What was in one stays here, because a position can
/// be there after its contract has left the list.
#[derive(Default)]
pub(crate) struct Contracts {
    known: Mutex<BTreeMap<&'static str, List>>,
    /// When each list may be asked for again.
    due: tokio::sync::Mutex<BTreeMap<&'static str, Due>>,
    sought: Mutex<Sought>,
}

#[derive(Clone, Copy)]
struct Due {
    usually: Instant,
    /// If somebody misses a contract.
    earliest: Instant,
}

/// Contracts that a list lacks.
#[derive(Default)]
struct Sought {
    symbols: BTreeSet<(&'static str, String)>,
    /// The sites whose lists are wanted soon.
    regions: BTreeSet<&'static str>,
}

impl Contracts {
    fn known(&self) -> MutexGuard<'_, BTreeMap<&'static str, List>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The currencies in which linear contracts are settled, and whether these are all.
    pub(crate) fn currencies(&self, region: &str) -> (BTreeSet<String>, bool) {
        let known = self.known();
        let list = known.get(region);
        let mut currencies = BTreeSet::from(ALWAYS.map(str::to_string));
        currencies.extend(list.iter().flat_map(|list| list.currencies.iter().cloned()));
        (currencies, list.is_some())
    }

    /// The decimal places for the prices of a contract.
    pub(crate) fn price_places(&self, region: &str, symbol: &str) -> u8 {
        let known = self.known();
        let contract = known.get(region).and_then(|l| l.contracts.get(symbol));
        contract.map_or(PLACES, |contract| contract.price_places)
    }

    /// The currency in which a linear contract is settled. Its symbol does not always have it.
    pub(crate) fn settle(&self, region: &str, symbol: &str) -> Option<String> {
        let known = self.known();
        let contract = known.get(region)?.contracts.get(symbol)?;
        Some(contract.settle.clone())
    }

    fn sought(&self) -> MutexGuard<'_, Sought> {
        self.sought.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The list lacks this contract, so ask for it sooner. Some contracts are never in it, and one
    /// question is enough for them.
    pub(crate) fn seek(&self, region: &'static str, symbol: &str) {
        let mut sought = self.sought();
        let has_room = sought.symbols.len() < MAX_SOUGHT;
        if has_room && sought.symbols.insert((region, symbol.to_string())) {
            sought.regions.insert(region);
        }
    }

    /// Ask for the list of `region` if that is due.
    pub(crate) async fn learn(&self, region: &'static str, public: &Rest) {
        let done = tokio::time::timeout(PATIENCE, self.ask(region, public)).await;
        // CANCEL-SAFE: a list is taken over at once or not at all.
        if done.is_err() {
            warn!("[bybit-priv] no list of contracts in time; asking again");
        }
    }

    async fn ask(&self, region: &'static str, public: &Rest) {
        // Another login may be asking for the same.
        let mut due = self.due.lock().await;
        let now = Instant::now();
        let is_sought = self.sought().regions.contains(region);
        let next = due.get(region).map(|wait| {
            if is_sought {
                wait.earliest
            } else {
                wait.usually
            }
        });
        if next.is_some_and(|next| next > now) {
            return;
        }
        let earliest = later(now, RETRY);
        let failed = Due {
            usually: earliest,
            earliest,
        };
        due.insert(region, failed);
        self.sought().regions.remove(region);
        match contracts(public, Category::Linear.name()).await {
            Ok(pages) => match read(&pages) {
                Some(list) => {
                    self.add(region, list);
                    let usually = later(now, INTERVAL);
                    due.insert(region, Due { usually, earliest });
                }
                None => warn!("[bybit-priv] the list of contracts is not understood"),
            },
            Err(problem) => warn!("[bybit-priv] no list of contracts: {problem}"),
        }
    }

    fn add(&self, region: &'static str, new: List) {
        let mut known = self.known();
        let list = known.entry(region).or_default();
        list.currencies.extend(new.currencies);
        for (symbol, contract) in new.contracts {
            if list.contracts.len() < MAX_CONTRACTS {
                // Clients rely on places that stay the same.
                list.contracts.entry(symbol).or_insert(contract);
            }
        }
    }
}

/// `None` if a row is not understood: it could have a currency that nobody knows of.
fn read(pages: &[Vec<Value>]) -> Option<List> {
    let mut list = List::default();
    for row in pages.iter().flatten() {
        let text = |name| row.get(name).and_then(Value::as_str);
        let currency = text("settleCoin").filter(|currency| is_currency(currency))?;
        list.currencies.insert(currency.to_string());
        let step = row.get("priceFilter").and_then(|filter| {
            let step = filter.get("tickSize")?.as_str()?;
            (!step.is_empty()).then_some(step)
        });
        let contract = Contract {
            settle: currency.to_string(),
            price_places: price_places(step?).max(PLACES),
        };
        list.contracts.insert(text("symbol")?.to_string(), contract);
    }
    let has_room = list.currencies.len() <= MAX_CURRENCIES && list.contracts.len() <= MAX_CONTRACTS;
    (has_room && !list.currencies.is_empty()).then_some(list)
}

/// It becomes a part of a query.
fn is_currency(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(symbol: &str, currency: &str, step: &str) -> Value {
        json!({"symbol": symbol, "settleCoin": currency, "priceFilter": {"tickSize": step}})
    }

    #[test]
    fn a_new_currency_is_found_and_never_forgotten() {
        let contracts = Contracts::default();
        let names = |texts: &[&str]| texts.iter().map(|text| (*text).to_string()).collect();
        let usual = names(&["USDC", "USDT"]);
        assert_eq!(contracts.currencies("global"), (usual, false));
        let pages = [
            vec![row("ACMEUSDT", "USDT", "0.1")],
            vec![row("ACMEUSDX", "USDX", "0.0000000001")],
        ];
        contracts.add("global", read(&pages).unwrap());
        let later = [vec![row("ACMEUSDT", "USDT", "0.1")]];
        contracts.add("global", read(&later).unwrap());
        let all = names(&["USDC", "USDT", "USDX"]);
        assert_eq!(contracts.currencies("global"), (all, true));
        assert_eq!(contracts.price_places("global", "ACMEUSDX"), 10);
        assert_eq!(contracts.price_places("global", "ACMEUSDT"), PLACES);
        let settle = |symbol| contracts.settle("global", symbol);
        assert_eq!(settle("ACMEUSDX").as_deref(), Some("USDX"));
        assert_eq!(settle("OTHERUSDT"), None);
        // Another site has contracts of its own.
        assert!(!contracts.currencies("kz").1);
    }

    #[test]
    fn a_list_with_an_odd_row_is_no_list() {
        for wrong in [
            json!({"symbol": "ACMEUSDT"}),
            json!({"settleCoin": "USDT", "priceFilter": {"tickSize": "0.1"}}),
            row("ACMEUSDT", "", "0.1"),
            row("ACMEUSDT", "A&B", "0.1"),
            row("ACMEUSDT", "USDT", ""),
        ] {
            assert_eq!(read(&[vec![wrong]]), None);
        }
        assert_eq!(read(&[vec![]]), None);
        let many = |count: usize| {
            let rows = (0..count).map(|n| row("X", &format!("C{n}"), "1"));
            read(&[rows.collect()])
        };
        assert!(many(MAX_CURRENCIES).is_some());
        assert_eq!(many(MAX_CURRENCIES + 1), None);
    }
}
