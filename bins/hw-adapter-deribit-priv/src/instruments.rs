//! The public list of instruments: what kind each is, and in what its numbers are counted.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError, RwLock};
use std::time::Duration;

use hw_crypto_priv::{price_places, Call, Request, Rest, PLACES};
use serde::Deserialize;
use serde_json::value::RawValue;
use thiserror::Error;
use tokio::time::Instant;

/// The only request over HTTP. It needs no key.
pub(crate) const INSTRUMENTS: Call = Call {
    path: "/api/v2/public/get_instruments",
    weight: 1,
};
const QUERY: &str = "currency=any&expired=false";
/// The list is loaded again so often.
const REFRESH: Duration = Duration::from_secs(3_600);
/// Also after a failure or for a name that is not in the list: never more often than this.
const LEAST_GAP: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Contracts {
    Future,
    Option,
}

/// What an instrument is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Instrument {
    pub(crate) kind: Contracts,
    /// Settled in another currency than the base, so sizes are in the base coin.
    pub(crate) is_linear: bool,
    pub(crate) base: String,
    pub(crate) settlement: String,
    /// The decimal places of prices.
    pub(crate) price_places: u8,
    /// With 8 places.
    pub(crate) min_trade: i64,
}

#[derive(Debug, Error)]
pub(crate) enum ListError {
    #[error("the list of instruments cannot be asked for")]
    Request(#[from] hw_crypto_priv::RestError),
    #[error("the list of instruments is not understood, status {0}")]
    Unreadable(u16),
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    result: Option<Vec<&'a RawValue>>,
}

#[derive(Deserialize)]
struct Row<'a> {
    instrument_name: String,
    kind: String,
    instrument_type: Option<String>,
    base_currency: String,
    settlement_currency: Option<String>,
    #[serde(borrow)]
    tick_size: &'a RawValue,
    #[serde(borrow)]
    min_trade_amount: &'a RawValue,
}

#[derive(Debug, Default)]
struct Plan {
    asked: Option<Instant>,
    loaded: Option<Instant>,
    /// A name was not in the list.
    is_wanted: bool,
}

/// The list that all logins share.
#[derive(Default)]
pub(crate) struct Instruments {
    list: RwLock<BTreeMap<String, Instrument>>,
    plan: Mutex<Plan>,
    /// Held while the list is loaded, so that only one login asks.
    loading: tokio::sync::Mutex<()>,
}

impl Instruments {
    pub(crate) fn get(&self, name: &str) -> Option<Instrument> {
        let list = self.list.read().unwrap_or_else(PoisonError::into_inner);
        list.get(name).cloned()
    }

    /// A name was not in the list. It is loaded again, but not at once after the last time.
    pub(crate) fn want(&self) {
        self.plan().is_wanted = true;
    }

    pub(crate) fn is_due(&self) -> bool {
        let plan = self.plan();
        let is_recent = plan.asked.is_some_and(|at| at.elapsed() < LEAST_GAP);
        let is_old = plan.loaded.is_none_or(|at| at.elapsed() >= REFRESH);
        !is_recent && (is_old || plan.is_wanted)
    }

    pub(crate) fn is_loaded(&self) -> bool {
        self.plan().loaded.is_some()
    }

    /// Load the list if that is due.
    pub(crate) async fn refresh(&self, rest: &Rest) -> Result<(), ListError> {
        let _one = self.loading.lock().await;
        if !self.is_due() {
            return Ok(());
        }
        self.plan().asked = Some(Instant::now());
        let answer = rest.get(&INSTRUMENTS, || Ok(Request::new(QUERY))).await?;
        let rows = (answer.status == 200)
            .then(|| serde_json::from_slice::<Envelope<'_>>(&answer.body).ok())
            .flatten()
            .and_then(|envelope| envelope.result)
            .ok_or(ListError::Unreadable(answer.status))?;
        self.take(&rows);
        let mut plan = self.plan();
        plan.loaded = Some(Instant::now());
        plan.is_wanted = false;
        Ok(())
    }

    /// Rows of spot, of combinations and unreadable ones are left out: their positions are
    /// stale then. The places of a price stay as they were, as long as the program runs.
    fn take(&self, rows: &[&RawValue]) {
        let mut list = self.list.write().unwrap_or_else(PoisonError::into_inner);
        let mut new = BTreeMap::new();
        for row in rows {
            let Some((name, mut instrument)) = instrument(row) else {
                continue;
            };
            if let Some(known) = list.get(&name) {
                instrument.price_places = known.price_places;
            }
            new.insert(name, instrument);
        }
        // An expired one can still be a position for a moment.
        for (name, instrument) in new {
            list.insert(name, instrument);
        }
    }

    fn plan(&self) -> std::sync::MutexGuard<'_, Plan> {
        self.plan.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn instrument(row: &RawValue) -> Option<(String, Instrument)> {
    let row: Row<'_> = serde_json::from_str(row.get()).ok()?;
    let kind = match row.kind.as_str() {
        "future" => Contracts::Future,
        "option" => Contracts::Option,
        _ => return None,
    };
    // ASSUMED: `min_trade_amount` of a linear future is in the unit of `size_currency`.
    let is_linear = match row.instrument_type.as_deref()? {
        "linear" => true,
        "reversed" => false,
        _ => return None,
    };
    let settlement = row.settlement_currency.filter(|name| !name.is_empty())?;
    let min_trade = hw_crypto_priv::amount(row.min_trade_amount.get(), PLACES).ok()??;
    let found = Instrument {
        kind,
        is_linear,
        base: row.base_currency,
        settlement,
        price_places: price_places(row.tick_size.get()),
        min_trade,
    };
    Some((row.instrument_name, found))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Option<Instrument> {
        let raw: &RawValue = serde_json::from_str(text).unwrap();
        instrument(raw).map(|(_, instrument)| instrument)
    }

    #[test]
    fn numbers_keep_their_text() {
        let row = r#"{"instrument_name":"BTC_USDC-PERPETUAL","kind":"future",
            "instrument_type":"linear","base_currency":"BTC","settlement_currency":"USDC",
            "tick_size":1e-10,"min_trade_amount":1e-4,"new_field":{}}"#;
        let found = read(row).unwrap();
        assert_eq!((found.price_places, found.min_trade), (10, 10_000));
        assert!(found.is_linear);
        for (old, new) in [
            ("\"future\"", "\"future_combo\""),
            ("\"linear\"", "\"quanto\""),
            ("\"USDC\"", "\"\""),
        ] {
            assert_eq!(read(&row.replace(old, new)), None, "{new}");
        }
    }
}
