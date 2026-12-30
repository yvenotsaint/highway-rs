//! The contracts of the exchange, as far as positions need them. All logins share them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use hw_crypto_priv::{Rest, PLACES};
use log::warn;
use serde_json::Value;
use tokio::time::Instant;

use crate::api::{ApiError, Net, INSTRUMENTS};
use crate::holding::Category;

/// How old a list may get.
const OLD: Duration = Duration::from_secs(3600);
/// How soon a list may be asked for again, for a symbol that it lacks and after a failure.
const SOON: Duration = Duration::from_secs(60);
/// The longest wait of a load for the lists.
const PATIENCE: Duration = Duration::from_secs(15);
/// The exchange has about a thousand.
const MAX_INSTRUMENTS: usize = 100_000;
/// The most places of a price.
const MOST_PLACES: u8 = 18;

#[derive(Default)]
pub(crate) struct Instruments {
    /// The decimal places of the prices of each contract. A contract stays when it leaves the
    /// list, so that its places stay the same while the program runs.
    known: Mutex<BTreeMap<String, BTreeMap<Category, u8>>>,
    /// When each list may be asked for again, and when it is old.
    due: tokio::sync::Mutex<BTreeMap<Category, (Instant, Instant)>>,
}

impl Instruments {
    /// The places of a contract of this category.
    pub(crate) fn places(&self, category: Category, symbol: &str) -> Option<u8> {
        self.known().get(symbol)?.get(&category).copied()
    }

    /// The category of a symbol, for rows that do not say it. `None` if no list or more than one
    /// has it.
    pub(crate) fn category(&self, symbol: &str) -> Option<Category> {
        let known = self.known();
        let mut categories = known.get(symbol)?.keys();
        let first = categories.next().copied();
        first.filter(|_| categories.next().is_none())
    }

    fn known(&self) -> MutexGuard<'_, BTreeMap<String, BTreeMap<Category, u8>>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ask for the lists that are old, and for those that lack one of the `needed` symbols.
    pub(crate) async fn learn(
        &self,
        public: &Rest,
        net: Net,
        needed: &BTreeSet<(Category, String)>,
    ) {
        let done = tokio::time::timeout(PATIENCE, self.ask_due(public, net, needed)).await;
        // CANCEL-SAFE: a list is taken over at once or not at all.
        if done.is_err() {
            warn!("[bitget-priv] no list of contracts in time; asking again");
        }
    }

    async fn ask_due(&self, public: &Rest, net: Net, needed: &BTreeSet<(Category, String)>) {
        // Another login may be asking for the same.
        let mut due = self.due.lock().await;
        for category in Category::ALL {
            let now = Instant::now();
            let lacks = needed
                .iter()
                .any(|(of, symbol)| *of == category && self.places(*of, symbol).is_none());
            let wanted = due
                .get(&category)
                .is_none_or(|(soonest, old)| *old <= now || (lacks && *soonest <= now));
            if !wanted {
                continue;
            }
            // After a failure the next attempt is soon.
            due.insert(category, (later(now, SOON), later(now, SOON)));
            match ask(public, net, category).await {
                Ok(rows) => {
                    self.add(category, &rows);
                    due.insert(category, (later(now, SOON), later(now, OLD)));
                }
                Err(problem) => warn!("[bitget-priv] no list of contracts: {problem}"),
            }
        }
    }

    fn add(&self, category: Category, rows: &[Value]) {
        let mut known = self.known();
        for (symbol, places) in rows.iter().filter_map(read) {
            if known.len() >= MAX_INSTRUMENTS && !known.contains_key(&symbol) {
                warn!("[bitget-priv] too many contracts; new ones are not known");
                return;
            }
            let of_symbol = known.entry(symbol).or_default();
            of_symbol.entry(category).or_insert(places);
            if of_symbol.len() > 1 {
                warn!("[bitget-priv] a symbol is in two categories; its stream rows are not used");
            }
        }
    }
}

async fn ask(public: &Rest, net: Net, category: Category) -> Result<Vec<Value>, ApiError> {
    let query = format!("category={}", category.name());
    let data = crate::api::ask_public(public, net, &INSTRUMENTS, &query).await?;
    match data {
        Value::Array(rows) => Ok(rows),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            Err(ApiError::Unreadable {
                path: INSTRUMENTS.path,
                status: 200,
            })
        }
    }
}

/// The name of a contract and the places of its prices.
fn read(row: &Value) -> Option<(String, u8)> {
    let text = |name| row.get(name).and_then(Value::as_str);
    let symbol = text("symbol").filter(|symbol| !symbol.is_empty())?;
    let places: u8 = text("pricePrecision")?.parse().ok()?;
    let places = (places <= MOST_PLACES).then_some(places)?;
    Some((symbol.to_string(), places.max(PLACES)))
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_contract_keeps_its_places_and_two_of_one_name_have_no_category() {
        let all = Instruments::default();
        let row = |places: &str| json!({"symbol": "ACMEUSDT", "pricePrecision": places});
        all.add(
            Category::Usdt,
            &[row("10"), json!({"symbol": "B"}), row("1")],
        );
        assert_eq!(all.places(Category::Usdt, "ACMEUSDT"), Some(10));
        assert_eq!(all.category("ACMEUSDT"), Some(Category::Usdt));
        assert_eq!(all.category("B"), None);
        all.add(Category::Usdc, &[row("1")]);
        assert_eq!(all.places(Category::Usdc, "ACMEUSDT"), Some(8));
        assert_eq!(all.category("ACMEUSDT"), None);
    }
}
