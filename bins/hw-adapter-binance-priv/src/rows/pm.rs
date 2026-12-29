//! Portfolio margin. Its rows are put into the form of the classic futures, so that the same
//! code reads both. A position has its values in one answer and its margins in another.

use std::collections::BTreeMap;

use hw_crypto_priv::{BadNumber, Slot, State};
use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_DEBT,
    KEY_CASH_EQUITY, KEY_POS_IM, KEY_POS_MM,
};
use serde_json::{json, Map, Value};

use super::futures::{side, Coinm, Usdm};
use super::{code, exact, field, list, need, open, Listed, Places, Unproven};
use crate::access::Modes;
use crate::holding::{Holding, Part};

/// The fields of a coin that are all zero if nothing of it is there.
const AMOUNTS: [&str; 5] = [
    "totalWalletBalance",
    "crossMarginFree",
    "crossMarginLocked",
    "crossMarginBorrowed",
    "crossMarginInterest",
];

/// The coins of `papi/balance` and the totals of `papi/account`.
pub(crate) fn coins(account: &Value, balance: &Value, places: Places<'_>) -> Listed {
    let Some(rows) = list(balance, None) else {
        let note = "portfolio margin: the balances are not a list";
        return Listed::unreadable(Part::PmCoins, note.to_string());
    };
    let mut listed = Listed::new(Part::PmCoins);
    // Nothing says which coins the answer lists, so it is never whole.
    listed.unproven = Unproven::All;
    listed.is_whole = false;
    for row in rows {
        let Some(name) = code(row, "asset") else {
            listed.gap("portfolio margin: a balance of an unknown coin");
            continue;
        };
        let holding = Holding::Coin {
            part: Part::PmCoins,
            coin: name.to_string(),
        };
        listed.push(holding, coin(row, places(name)));
    }
    total(&mut listed, account, places("USD"));
    listed
}

/// `totalWalletBalance` is one value of its own; its parts are not shown as further items.
fn coin(row: &Value, money: u8) -> State {
    let read = |name| need(row, name, money);
    if AMOUNTS.into_iter().all(|name| read(name) == Ok(0)) {
        return State::Closed;
    }
    let debt = read("crossMarginBorrowed").and_then(|borrowed| {
        let interest = read("crossMarginInterest")?;
        borrowed.checked_add(interest).ok_or(BadNumber)
    });
    let fields = vec![
        (KEY_CASH_CURRENT, field(row, "totalWalletBalance", money)),
        (KEY_CASH_AVAIL, field(row, "crossMarginFree", money)),
        (KEY_CASH_BLOCKED, field(row, "crossMarginLocked", money)),
        (KEY_CASH_DEBT, debt.map(Some)),
    ];
    open(money, fields)
}

fn total(listed: &mut Listed, account: &Value, money: u8) {
    let tags = [
        (KEY_CASH_EQUITY, "actualEquity"),
        (KEY_CASH_COLLATERAL, "accountEquity"),
        (KEY_CASH_AVAIL, "totalAvailableBalance"),
        (KEY_POS_IM, "accountInitialMargin"),
        (KEY_POS_MM, "accountMaintMargin"),
    ];
    let fields = tags.map(|(key, tag)| (key, field(account, tag, money)));
    let holding = Holding::Total {
        part: Part::PmCoins,
        unit: "USD".to_string(),
    };
    listed.push(holding, open(money, fields.into()));
}

/// The row of the same position in the margins.
type Key<'a> = (&'a str, Option<Slot>);

fn key(row: &Value, hedge: bool) -> Option<Key<'_>> {
    side(row, hedge).map(|found| (found.symbol, found.slot))
}

/// The rows of `margins` with a position, by symbol and side.
fn by_key(margins: Option<&Value>, hedge: bool) -> Option<BTreeMap<Key<'_>, &Value>> {
    let rows = list(margins?, Some("positions"))?;
    let entry = |row| Some((key(row, hedge)?, row));
    Some(rows.iter().filter_map(entry).collect())
}

/// Copy the field of `from` as `name`, or nothing if it lacks it.
fn copy(into: &mut Map<String, Value>, name: &str, from: &Value, field: &str) {
    match from.get(field) {
        Some(value) => into.insert(name.to_string(), value.clone()),
        None => into.remove(name),
    };
}

/// A position that only the margins list. It lacks everything else, so it is stale.
fn without_values(row: &Value) -> Value {
    let mut bare = Map::new();
    for name in ["symbol", "positionSide", "positionAmt"] {
        copy(&mut bare, name, row, name);
    }
    Value::Object(bare)
}

/// The rows of `risk`, with the margins of `margins` under the names of `tags`, and a row for
/// every open position that only `margins` has. With no `margins` the two are left empty.
fn merged(
    risk: &[Value],
    margins: Option<BTreeMap<Key<'_>, &Value>>,
    tags: [(&str, &str); 2],
    hedge: bool,
) -> Vec<Value> {
    let mut left = margins.clone().unwrap_or_default();
    let mut rows = Vec::new();
    for row in risk {
        let mut merged = row.as_object().cloned().unwrap_or_default();
        let found = key(row, hedge).and_then(|key| left.remove(&key));
        for (name, from) in tags {
            match (&margins, found) {
                (None, _) => {
                    merged.insert(name.to_string(), json!(""));
                }
                (Some(_), Some(margin)) => copy(&mut merged, name, margin, from),
                (Some(_), None) => {
                    merged.remove(name);
                }
            }
        }
        rows.push(Value::Object(merged));
    }
    let is_open = |row: &&&Value| exact(row, "positionAmt") != Ok(0);
    rows.extend(left.values().filter(is_open).map(|row| without_values(row)));
    rows
}

/// USD-M of portfolio margin: `um/positionRisk`, `um/account` and the public `exchangeInfo`.
pub(crate) struct Um<'a> {
    pub(crate) risk: &'a Value,
    /// `None` if this answer could not be read.
    pub(crate) margins: Option<&'a Value>,
    pub(crate) info: &'a Value,
    pub(crate) modes: Modes,
}

impl Um<'_> {
    pub(crate) fn read(&self, places: Places<'_>) -> Vec<Listed> {
        let lists = list(self.risk, None).zip(list(self.info, Some("symbols")));
        let Some((risk, contracts)) = lists else {
            let note = "portfolio margin: USD-M positions have not the known form";
            let parts = [Part::UsdmPositions, Part::UsdmLimits];
            let of = |part| Listed::unreadable(part, note.to_string());
            return parts.map(of).into();
        };
        let coins: BTreeMap<&str, &str> = contracts
            .iter()
            .filter_map(|row| Some((code(row, "symbol")?, code(row, "marginAsset")?)))
            .collect();
        let margins = by_key(self.margins, self.modes.hedge);
        let is_proven = margins.is_some();
        let tags = [
            ("positionInitialMargin", "initialMargin"),
            ("maintMargin", "maintMargin"),
        ];
        let mut rows = merged(risk, margins, tags, self.modes.hedge);
        for row in &mut rows {
            let coin = code(row, "symbol").and_then(|symbol| coins.get(symbol).copied());
            if let (Some(coin), Some(fields)) = (coin, row.as_object_mut()) {
                fields.insert("marginAsset".to_string(), json!(coin));
            }
        }
        // Each position row has the leverage and the limit of its symbol.
        let symbols = Value::Array(rows.clone());
        let rows = Value::Array(rows);
        let futures = Usdm {
            account: &Value::Null,
            positions: &rows,
            symbols: &symbols,
            modes: self.modes,
        };
        let (mut positions, mut limits) = futures.positions(places);
        positions.is_whole &= is_proven;
        limits.is_whole &= is_proven;
        vec![positions, limits]
    }
}

/// COIN-M of portfolio margin: `cm/positionRisk`, `cm/account` and the public `exchangeInfo`.
pub(crate) struct Cm<'a> {
    pub(crate) risk: &'a Value,
    pub(crate) margins: Option<&'a Value>,
    pub(crate) contracts: &'a Value,
    pub(crate) modes: Modes,
}

impl Cm<'_> {
    /// Never whole: nothing says what a missing row means here.
    pub(crate) fn read(&self, places: Places<'_>) -> Listed {
        let Some(risk) = list(self.risk, None) else {
            let note = "portfolio margin: COIN-M positions are not a list";
            return Listed::unreadable(Part::CoinmPositions, note.to_string());
        };
        let margins = by_key(self.margins, self.modes.hedge);
        let tags = [
            ("positionInitialMargin", "positionInitialMargin"),
            ("maintMargin", "maintMargin"),
        ];
        let mut rows = merged(risk, margins, tags, self.modes.hedge);
        for row in &mut rows {
            if let Some(fields) = row.as_object_mut() {
                // The classic account spells it in this way.
                if let Some(profit) = fields.get("unRealizedProfit").cloned() {
                    fields.insert("unrealizedProfit".to_string(), profit);
                }
            }
        }
        let account = json!({"assets": [], "positions": rows});
        let futures = Coinm {
            account: &account,
            risk: self.risk,
            contracts: self.contracts,
            modes: self.modes,
        };
        let listed = futures.read(places).pop();
        let mut listed = listed.unwrap_or_else(|| Listed::new(Part::CoinmPositions));
        listed.is_whole = false;
        listed
    }
}

#[cfg(test)]
mod tests;
