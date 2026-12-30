//! The instruments of the exchange, as far as positions need them. All logins share them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use hw_crypto_priv::{price_places, Rest};
use log::warn;
use serde_json::Value;
use tokio::time::Instant;

use crate::api::{ask_public, Ban, INSTRUMENTS};

/// The longest wait of a load for this. What is not known then is stale until the next one.
const PATIENCE: Duration = Duration::from_secs(15);
/// How soon a list may be asked for again, after an answer and after a failure.
const INTERVAL: Duration = Duration::from_secs(60);
const RETRY: Duration = Duration::from_secs(5);
/// OKX has some thousand.
const MAX_INSTRUMENTS: usize = 100_000;
const MAX_LISTS: usize = 1_000;

/// The lists that OKX has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum InstrumentType {
    Swap,
    Futures,
    Option,
    Margin,
}

impl InstrumentType {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        match text {
            "SWAP" => Some(Self::Swap),
            "FUTURES" => Some(Self::Futures),
            "OPTION" => Some(Self::Option),
            "MARGIN" => Some(Self::Margin),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Swap => "SWAP",
            Self::Futures => "FUTURES",
            Self::Option => "OPTION",
            Self::Margin => "MARGIN",
        }
    }
}

pub(crate) type InstrumentId = (InstrumentType, String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Instrument {
    /// The decimal places of its prices.
    pub(crate) places: u8,
    /// Both empty except for pairs.
    pub(crate) base: String,
    pub(crate) quote: String,
}

/// An instrument stays here when it leaves the list: an option does so when it expires, and the
/// position can still come. It also keeps its decimal places, which clients rely on.
#[derive(Default)]
pub(crate) struct Instruments {
    known: Mutex<BTreeMap<InstrumentId, Instrument>>,
    /// The queries that were sent, and when each may be sent again.
    asked: tokio::sync::Mutex<BTreeMap<String, Instant>>,
}

impl Instruments {
    pub(crate) fn get(&self, id: &InstrumentId) -> Option<Instrument> {
        self.known().get(id).cloned()
    }

    fn known(&self) -> MutexGuard<'_, BTreeMap<InstrumentId, Instrument>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ask for the lists that `needed` instruments are in, unless they are known.
    pub(crate) async fn learn(&self, public: &Rest, ban: &Ban, needed: &BTreeSet<InstrumentId>) {
        let queries = self.queries(needed);
        if queries.is_empty() {
            return;
        }
        let done = tokio::time::timeout(PATIENCE, self.ask(public, ban, queries)).await;
        // CANCEL-SAFE: a list is taken over at once or not at all.
        if done.is_err() {
            warn!("[okx-priv] no list of instruments in time; asking again");
        }
    }

    fn queries(&self, needed: &BTreeSet<InstrumentId>) -> BTreeSet<String> {
        let known = self.known();
        let missing = needed.iter().filter(|id| !known.contains_key(*id));
        missing.filter_map(|(kind, id)| query(*kind, id)).collect()
    }

    async fn ask(&self, public: &Rest, ban: &Ban, queries: BTreeSet<String>) {
        // Another login may be asking for the same.
        let mut asked = self.asked.lock().await;
        for query in queries {
            let now = Instant::now();
            let is_early = asked.get(&query).is_some_and(|due| *due > now);
            if is_early || (asked.len() >= MAX_LISTS && !asked.contains_key(&query)) {
                continue;
            }
            asked.insert(query.clone(), later(now, RETRY));
            match ask_public(public, ban, &INSTRUMENTS, &query).await {
                Ok(rows) => {
                    self.add(&rows);
                    asked.insert(query, later(now, INTERVAL));
                }
                Err(problem) => warn!("[okx-priv] no list of instruments: {problem}"),
            }
        }
    }

    fn add(&self, rows: &[Value]) {
        let mut known = self.known();
        for (id, instrument) in rows.iter().filter_map(read) {
            if known.len() >= MAX_INSTRUMENTS {
                warn!("[okx-priv] too many instruments; new ones are not known");
                return;
            }
            known.entry(id).or_insert(instrument);
        }
    }
}

fn read(row: &Value) -> Option<(InstrumentId, Instrument)> {
    let text = |name| row.get(name).and_then(Value::as_str);
    let kind = InstrumentType::parse(text("instType")?)?;
    let step = text("tickSz").filter(|step| !step.is_empty())?;
    let instrument = Instrument {
        places: price_places(step),
        base: text("baseCcy").unwrap_or_default().to_string(),
        quote: text("quoteCcy").unwrap_or_default().to_string(),
    };
    Some(((kind, text("instId")?.to_string()), instrument))
}

/// The list with an instrument. For options OKX wants the family, the first two parts of the
/// name. `None` if the name can have none.
fn query(kind: InstrumentType, id: &str) -> Option<String> {
    let name = kind.name();
    if kind != InstrumentType::Option {
        return Some(format!("instType={name}"));
    }
    let mut parts = id.split('-');
    let (base, quote) = (parts.next()?, parts.next()?);
    let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let has_family = !base.is_empty() && !quote.is_empty() && id.len() <= 64;
    (has_family && base.bytes().chain(quote.bytes()).all(is_plain))
        .then(|| format!("instType={name}&instFamily={base}-{quote}"))
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn options_are_listed_by_family() {
        let of = |id| query(InstrumentType::Option, id);
        let family = "instType=OPTION&instFamily=BTC-USD_UM";
        assert_eq!(of("BTC-USD_UM-270129-100000-C").as_deref(), Some(family));
        assert_eq!(of("BTC"), None);
        assert_eq!(of("B&C-USD-1"), None);
        let swaps = query(InstrumentType::Swap, "BTC-USDT-SWAP");
        assert_eq!(swaps.as_deref(), Some("instType=SWAP"));
    }

    #[test]
    fn an_instrument_keeps_its_places() {
        let all = Instruments::default();
        let row = |step| json!({"instType": "SWAP", "instId": "A-USDT-SWAP", "tickSz": step});
        all.add(&[row("0.000000000001"), json!({"instId": "B"}), row("0.1")]);
        let id = (InstrumentType::Swap, "A-USDT-SWAP".to_string());
        assert_eq!(all.get(&id).unwrap().places, 12);
        assert_eq!(all.known().len(), 1);
    }
}
