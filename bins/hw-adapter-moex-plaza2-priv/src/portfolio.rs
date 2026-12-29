//! The money and positions, and what is published of them.

use std::collections::{BTreeMap, BTreeSet};

use hw_accounts::{Account, AccountMap, CodeType, Scope, UnknownCodes};
use hw_cgate::{Decimal, Row, Scheme};
use hw_plaza2::columns::SchemeError;
use hw_plaza2::contracts::{ContractWrite, Contracts};
use hw_plaza2::engine::Model;
use hw_plaza2::publisher::{Publisher, Update};
use hw_plaza2::replica::{Replica, Write};
use hw_plaza2::scale;
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT,
    KEY_CASH_OPEN, KEY_DECIMALS, KEY_LIMIT_VALUE, KEY_POS_AVG_PRICE, KEY_POS_CURRENT, KEY_POS_OPEN,
    KEY_POS_VM, KEY_QTY_DECIMALS, KEY_STATUS,
};
use hw_types::{complete_load, InstrumentClass, InstrumentPath, KeyId, Names};
use log::warn;

use crate::tables::{
    bind_future_margin, bind_money, bind_option_margin, bind_position, Margin, MarginColumns,
    Money, MoneyColumns, Position, PositionColumns,
};

// The streams, in the order of `main`.
const CONTRACTS: usize = 0;
const MONEY: usize = 1;
const POSITIONS: usize = 2;
const MARGIN: usize = 3;

const MONEY_PLACES: u8 = 2;
/// Places of the average price of a position. It is finer than the prices of the contract.
const AVERAGE_PLACES: u8 = 5;

pub(crate) enum Change {
    Contract(ContractWrite),
    Money(Write<Money>),
    Position(Write<Position>),
    FutureMargin(Write<Margin>),
    OptionMargin(Write<Margin>),
}

/// Client code and contract.
type Holding = (String, i64);
/// The session, whether the table is that of the options, and the row. The greatest counts.
type MarginKey = (i64, bool, i64);

pub(crate) struct Portfolio {
    accounts: AccountMap,
    unknown: UnknownCodes,
    currency: String,
    /// The items of the money and of its limit: `CASH_<CURRENCY>` and `LIMIT_<CURRENCY>`.
    money_item: String,
    limit_item: String,
    contracts: Contracts,
    money: Replica<MoneyColumns>,
    positions: Replica<PositionColumns>,
    future_margins: Replica<MarginColumns>,
    option_margins: Replica<MarginColumns>,
    index: Index,
    published_money: BTreeMap<String, usize>,
    published_limits: BTreeMap<String, usize>,
    published_positions: BTreeMap<Holding, usize>,
    /// Contracts of positions that could not be published, to say it only once.
    unnamed: BTreeSet<i64>,
    /// Codes and holdings with several rows, to say it only once.
    doubled_money: BTreeSet<String>,
    doubled_positions: BTreeSet<Holding>,
    /// Codes with an amount that has too many places, to say it only once.
    too_fine: BTreeSet<String>,
    /// What should be published and is not: money without a contract, or a position.
    missing: BTreeSet<(String, Option<i64>)>,
    /// The codes of `missing` that the publisher knows of.
    unsure: BTreeSet<String>,
}

/// Where the rows of a client code or holding are, and which of them have changed.
#[derive(Default)]
struct Index {
    money: BTreeMap<String, BTreeSet<i64>>,
    positions: BTreeMap<Holding, BTreeSet<i64>>,
    margins: BTreeMap<Holding, BTreeSet<MarginKey>>,
    codes_of: BTreeMap<i64, BTreeSet<String>>,
    dirty_money: BTreeSet<String>,
    dirty_positions: BTreeSet<Holding>,
}

fn note<K: Ord + Clone, R: Ord>(
    index: &mut BTreeMap<K, BTreeSet<R>>,
    dirty: &mut BTreeSet<K>,
    key: K,
    id: R,
    is_new: bool,
) {
    dirty.insert(key.clone());
    if is_new {
        index.entry(key).or_default().insert(id);
    } else if let Some(rows) = index.get_mut(&key) {
        rows.remove(&id);
        if rows.is_empty() {
            index.remove(&key);
        }
    } else {
        // Nothing to remove.
    }
}

impl Index {
    fn money(&mut self, id: i64, record: &Money, is_new: bool) {
        let key = record.code.clone();
        note(&mut self.money, &mut self.dirty_money, key, id, is_new);
    }

    fn position(&mut self, id: i64, record: &Position, is_new: bool) {
        let key = (record.code.clone(), record.isin_id);
        let codes = self.codes_of.entry(record.isin_id).or_default();
        codes.insert(record.code.clone());
        let dirty = &mut self.dirty_positions;
        note(&mut self.positions, dirty, key, id, is_new);
    }

    fn margin(&mut self, is_option: bool, id: i64, record: &Margin, is_new: bool) {
        let key = (record.code.clone(), record.isin_id);
        let row = (record.session, is_option, id);
        let dirty = &mut self.dirty_positions;
        note(&mut self.margins, dirty, key, row, is_new);
    }
}

impl Portfolio {
    /// The currency must already be in the form of a path.
    pub(crate) fn new(accounts: AccountMap, unknown: UnknownCodes, currency: &str) -> Self {
        Self {
            accounts,
            unknown,
            currency: currency.to_owned(),
            money_item: format!("CASH_{currency}"),
            limit_item: format!("LIMIT_{currency}"),
            contracts: Contracts::default(),
            money: Replica::new("part", bind_money),
            positions: Replica::new("position", bind_position),
            future_margins: Replica::new("fut_vm", bind_future_margin),
            option_margins: Replica::new("opt_vm", bind_option_margin),
            index: Index::default(),
            published_money: BTreeMap::new(),
            published_limits: BTreeMap::new(),
            published_positions: BTreeMap::new(),
            unnamed: BTreeSet::new(),
            doubled_money: BTreeSet::new(),
            doubled_positions: BTreeSet::new(),
            too_fine: BTreeSet::new(),
            missing: BTreeSet::new(),
            unsure: BTreeSet::new(),
        }
    }

    /// The account of a client code. Without one, count the code and say so once.
    fn account(&mut self, code: &str) -> Option<&Account> {
        let account = self.accounts.find(CodeType::Client, code);
        if account.is_none() {
            if let Some(shown) = self.unknown.record(CodeType::Client, code) {
                let count = self.unknown.count();
                warn!(
                    "client code {shown} is not in the accounts file; nothing of it is \
                     published (unknown codes so far: {count})"
                );
            }
        }
        account
    }

    fn publish_money(&mut self, out: &mut Publisher, everything: bool) {
        let mut changed = std::mem::take(&mut self.index.dirty_money);
        if everything {
            changed.extend(self.index.money.keys().cloned());
            changed.extend(self.published_money.keys().cloned());
            let missing = self.missing.iter().filter(|(_, isin_id)| isin_id.is_none());
            changed.extend(missing.map(|(code, _)| code.clone()));
        }
        for code in changed {
            self.publish_money_of(out, code);
        }
    }

    fn publish_money_of(&mut self, out: &mut Publisher, code: String) {
        let item = self.money_item.clone();
        let Some(path) = self.account(&code).and_then(|a| a.path(&item).ok()) else {
            return;
        };
        let rows = self.index.money.get(&code);
        let is_double = rows.is_some_and(|rows| rows.len() > 1);
        let row = rows.and_then(BTreeSet::last);
        let money = row.and_then(|id| self.money.get(*id));
        let Some(money) = money.filter(|_| !is_double) else {
            // No row is not the same as no money.
            self.money_is_stale(out, &code);
            self.missing.insert((code.clone(), None));
            if !is_double {
                self.doubled_money.remove(&code);
            } else if self.doubled_money.insert(code) {
                warn!("{} has several rows and is stale", path.as_str());
            } else {
                // Already said.
            }
            return;
        };
        let money = money.clone();
        self.doubled_money.remove(&code);
        let Some(update) = money_update(&money) else {
            self.money_is_stale(out, &code);
            self.missing.insert((code.clone(), None));
            if self.too_fine.insert(code) {
                warn!(
                    "{} has an amount with more than {MONEY_PLACES} decimal places and is stale",
                    path.as_str()
                );
            }
            return;
        };
        self.too_fine.remove(&code);
        self.missing.remove(&(code.clone(), None));
        let instrument = out.instrument(path.as_str(), InstrumentClass::Unknown);
        out.set_names(instrument, &self.money_names());
        out.update(instrument, &update);
        self.publish_limit(out, &code, &money);
        self.published_money.insert(code, instrument);
    }

    /// The limit, or that there is none.
    fn publish_limit(&mut self, out: &mut Publisher, code: &str, money: &Money) {
        let Some(is_limited) = money.is_limited else {
            if let Some(instrument) = self.published_limits.remove(code) {
                out.stale(instrument);
            }
            return;
        };
        let item = self.limit_item.clone();
        let Some(path) = self.account(code).and_then(|a| a.path(&item).ok()) else {
            return;
        };
        let instrument = out.instrument(path.as_str(), InstrumentClass::Unknown);
        let limit = money.limit.filter(|_| is_limited);
        let update = Update {
            values: vec![
                (KEY_AMT_DECIMALS, Some(i64::from(MONEY_PLACES))),
                (KEY_STATUS, Some(i64::from(is_limited))),
                (
                    KEY_LIMIT_VALUE,
                    limit.and_then(|limit| scale::exact(limit, MONEY_PLACES)),
                ),
            ],
            ..Update::default()
        };
        out.set_names(instrument, &self.money_names());
        out.update(instrument, &update);
        self.published_limits.insert(code.to_owned(), instrument);
    }

    fn money_names(&self) -> Names {
        Names {
            currency: self.currency.clone(),
            ..Names::default()
        }
    }

    /// Of the contract, exactly as the exchange has them.
    fn contract_names(&self, isin_id: i64) -> Names {
        let contract = self.contracts.get(isin_id);
        Names {
            code: contract.map(|c| c.exact_code.clone()).unwrap_or_default(),
            name: contract.map(|c| c.name.clone()).unwrap_or_default(),
            currency: self.currency.clone(),
            unit: "contract".to_owned(),
        }
    }

    fn money_is_stale(&mut self, out: &mut Publisher, code: &str) {
        let money = self.published_money.remove(code);
        let limit = self.published_limits.remove(code);
        for instrument in money.into_iter().chain(limit) {
            out.stale(instrument);
        }
    }

    fn publish_positions(&mut self, out: &mut Publisher, everything: bool) {
        let mut changed = std::mem::take(&mut self.index.dirty_positions);
        for isin_id in self.contracts.take_changed() {
            let codes = self.index.codes_of.get(&isin_id).into_iter().flatten();
            changed.extend(codes.map(|code| (code.clone(), isin_id)));
        }
        if everything {
            changed.extend(self.index.positions.keys().cloned());
            changed.extend(self.published_positions.keys().cloned());
            let missing = self.missing.iter();
            changed.extend(missing.filter_map(|(code, isin_id)| Some((code.clone(), (*isin_id)?))));
        }
        for holding in changed {
            self.publish_position(out, holding);
        }
    }

    /// `None` if the stream is not in use.
    fn margin_value(&self, holding: &Holding) -> Option<(KeyId, Option<i64>)> {
        if !self.future_margins.is_bound() || !self.option_margins.is_bound() {
            return None;
        }
        let row = self.index.margins.get(holding).and_then(BTreeSet::last);
        let margin = row.and_then(|(_, is_option, id)| {
            let table = if *is_option {
                &self.option_margins
            } else {
                &self.future_margins
            };
            table.get(*id)?.at_clearing()
        });
        let margin = margin.and_then(|margin| scale::fixed(margin, MONEY_PLACES));
        Some((KEY_POS_VM, margin))
    }

    /// `None` if nothing may be published of it, or its contract has no code or not one of its
    /// own.
    fn position_path(&self, (code, isin_id): &Holding) -> Option<InstrumentPath> {
        let account = self.accounts.find(CodeType::Client, code)?;
        let contract = self.contracts.get(*isin_id)?;
        let is_named = account.scope() == Scope::Full && self.contracts.owns_path(contract);
        let item = is_named.then(|| format!("POS_{}", contract.code))?;
        account.path(&item).ok()
    }

    /// Whether several rows claim to be the holding, or its margin of the same session. Which of
    /// them is right cannot be known.
    fn is_double(&self, holding: &Holding) -> bool {
        let has_two = |rows: &BTreeSet<i64>| rows.len() > 1;
        let latest_twice = |rows: &BTreeSet<MarginKey>| {
            let mut latest = rows.iter().rev().map(|(session, _, _)| session);
            let session = latest.next();
            session.is_some() && session == latest.next()
        };
        self.index.positions.get(holding).is_some_and(has_two)
            || self.index.margins.get(holding).is_some_and(latest_twice)
    }

    fn missing_position(&mut self, holding: &Holding, is_missing: bool) {
        let key = (holding.0.clone(), Some(holding.1));
        if is_missing {
            self.missing.insert(key);
        } else {
            self.missing.remove(&key);
        }
    }

    /// Tell the publisher which accounts lack something.
    fn publish_missing(&mut self, out: &mut Publisher) {
        let now: BTreeSet<String> = self.missing.iter().map(|(code, _)| code.clone()).collect();
        for code in now.symmetric_difference(&self.unsure) {
            if let Some(account) = self.accounts.find(CodeType::Client, code) {
                let path = format!("PRIV.{}.{}", account.owner(), account.name());
                out.set_unsure(&path, now.contains(code));
            }
        }
        self.unsure = now;
    }

    /// Say once that a holding has several rows, and whether they are of different types.
    fn report_double(&mut self, holding: &Holding, path: &str) {
        if !self.doubled_positions.insert(holding.clone()) {
            return;
        }
        let rows = self.index.positions.get(holding).into_iter().flatten();
        let types: BTreeSet<Option<i64>> = rows
            .filter_map(|id| self.positions.get(*id))
            .map(|position| position.account_type)
            .collect();
        let hint = if types.len() > 1 {
            "; they differ in account_type"
        } else {
            ""
        };
        warn!("{path} has several rows and is stale{hint}");
    }

    fn publish_position(&mut self, out: &mut Publisher, holding: Holding) {
        let account = self.account(&holding.0);
        if account.is_none_or(|account| account.scope() != Scope::Full) {
            return;
        }
        let row = self.index.positions.get(&holding).and_then(BTreeSet::last);
        let position = row.and_then(|id| self.positions.get(*id)).cloned();
        let isin_id = &holding.1;
        // If the stream has stopped, no row does not mean that the position is closed.
        let path = self.position_path(&holding);
        let Some(path) = path.filter(|_| self.positions.is_bound()) else {
            let is_open = position.is_some_and(|open| open.current != 0);
            self.missing_position(&holding, is_open);
            if is_open && self.unnamed.insert(*isin_id) {
                warn!(
                    "a position in the contract {isin_id} is not published: it has no usable code"
                );
            }
            if let Some(instrument) = self.published_positions.remove(&holding) {
                out.stale(instrument);
            }
            return;
        };
        let known = self.published_positions.get(&holding).copied();
        let is_double = self.is_double(&holding);
        self.missing_position(&holding, is_double);
        if position.is_none() && known.is_none() {
            return;
        }
        if is_double {
            // Still remembered, so that it becomes 0 when all rows are gone.
            if let Some(instrument) = known {
                out.stale(instrument);
            }
            self.report_double(&holding, path.as_str());
            return;
        }
        self.doubled_positions.remove(&holding);
        let instrument = out.instrument(path.as_str(), InstrumentClass::Unknown);
        let mut update = position_update(position.as_ref());
        if let Some(margin) = self.margin_value(&holding) {
            let places = Some(i64::from(MONEY_PLACES));
            update.values.extend([margin, (KEY_AMT_DECIMALS, places)]);
        }
        out.set_names(instrument, &self.contract_names(*isin_id));
        out.update(instrument, &update);
        self.unnamed.remove(isin_id);
        self.published_positions.insert(holding, instrument);
        if let Some(before) = known.filter(|before| *before != instrument) {
            out.stale(before);
        }
    }
}

/// `None` if an amount cannot be given exactly.
fn money_update(money: &Money) -> Option<Update> {
    let all = [
        money.opening,
        money.limit,
        money.blocked,
        money.free,
        money.pledged,
    ];
    let mut known = all.into_iter().flatten();
    if known.any(|value| scale::exact(value, MONEY_PLACES).is_none()) {
        return None;
    }
    let amount = |value: Option<Decimal>| scale::exact(value?, MONEY_PLACES);
    let pledged = amount(money.pledged);
    // The exchange counts the pledges as part of the limit; here they have a key of their own.
    let own = |limit: i64| limit.checked_sub(pledged?);
    Some(Update {
        values: vec![
            (KEY_AMT_DECIMALS, Some(i64::from(MONEY_PLACES))),
            (KEY_CASH_OPEN, amount(money.opening)),
            (KEY_CASH_CURRENT, amount(money.limit).and_then(own)),
            (KEY_CASH_BLOCKED, amount(money.blocked)),
            (KEY_CASH_AVAIL, amount(money.free)),
            (KEY_CASH_COLLATERAL, pledged),
        ],
        ..Update::default()
    })
}

/// A position whose row is gone is closed.
fn position_update(position: Option<&Position>) -> Update {
    let average = position.and_then(|p| scale::fixed(p.average_price?, AVERAGE_PLACES));
    Update {
        values: vec![
            (KEY_DECIMALS, Some(i64::from(AVERAGE_PLACES))),
            (KEY_QTY_DECIMALS, Some(0)),
            (KEY_POS_CURRENT, Some(position.map_or(0, |p| p.current))),
            (KEY_POS_OPEN, Some(position.map_or(0, |p| p.opening))),
            (KEY_POS_AVG_PRICE, average),
        ],
        ..Update::default()
    }
}

impl Model for Portfolio {
    type Change = Change;

    fn bind(&mut self, stream: usize, scheme: &Scheme) -> Result<(), SchemeError> {
        match stream {
            CONTRACTS => self.contracts.bind(scheme),
            MONEY => self.money.bind(scheme),
            POSITIONS => self.positions.bind(scheme),
            MARGIN => {
                self.future_margins.bind(scheme)?;
                self.option_margins.bind(scheme)
            }
            _ => Ok(()),
        }
    }

    fn decode(&self, stream: usize, row: &Row<'_>) -> Option<Change> {
        match stream {
            CONTRACTS => self.contracts.decode(row).map(Change::Contract),
            MONEY => self.money.decode(row).map(Change::Money),
            POSITIONS => self.positions.decode(row).map(Change::Position),
            MARGIN => {
                let of_future = self.future_margins.decode(row).map(Change::FutureMargin);
                of_future.or_else(|| self.option_margins.decode(row).map(Change::OptionMargin))
            }
            _ => None,
        }
    }

    fn apply(&mut self, change: Change) {
        let index = &mut self.index;
        match change {
            Change::Contract(write) => self.contracts.apply(write),
            Change::Money(write) => {
                let on = |id, record: &_, is_new| index.money(id, record, is_new);
                self.money.write(write, on);
            }
            Change::Position(write) => {
                let on = |id, record: &_, is_new| index.position(id, record, is_new);
                self.positions.write(write, on);
            }
            Change::FutureMargin(write) => {
                let on = |id, record: &_, is_new| index.margin(false, id, record, is_new);
                self.future_margins.write(write, on);
            }
            Change::OptionMargin(write) => {
                let on = |id, record: &_, is_new| index.margin(true, id, record, is_new);
                self.option_margins.write(write, on);
            }
        }
    }

    fn clear(&mut self, stream: usize, table: usize, revision: i64) -> bool {
        let index = &mut self.index;
        // Without its row a position is closed or has no margin, while the money of an account
        // is only stale.
        let mut lost_rows = false;
        match stream {
            CONTRACTS => self.contracts.clear(table, revision),
            MONEY => {
                let on = |id, record: &_, is_new| index.money(id, record, is_new);
                self.money.clear(table, revision, on);
            }
            POSITIONS => {
                self.positions.clear(table, revision, |id, record, is_new| {
                    index.position(id, record, is_new);
                    lost_rows = true;
                });
            }
            MARGIN => {
                let tables = [
                    (false, &mut self.future_margins),
                    (true, &mut self.option_margins),
                ];
                for (is_option, margins) in tables {
                    margins.clear(table, revision, |id, record, is_new| {
                        index.margin(is_option, id, record, is_new);
                        lost_rows = true;
                    });
                }
            }
            _ => {}
        }
        lost_rows
    }

    fn reset(&mut self, stream: usize) {
        let index = &mut self.index;
        match stream {
            CONTRACTS => self.contracts.reset(),
            MONEY => self
                .money
                .reset(|id, record, is_new| index.money(id, record, is_new)),
            POSITIONS => self
                .positions
                .reset(|id, record, is_new| index.position(id, record, is_new)),
            MARGIN => {
                self.future_margins
                    .reset(|id, record, is_new| index.margin(false, id, record, is_new));
                self.option_margins
                    .reset(|id, record, is_new| index.margin(true, id, record, is_new));
            }
            _ => {}
        }
    }

    /// Never the money, because no row is not the same as no money. And not the positions if
    /// one that should be published is not: an open one without a name, or one with several
    /// rows.
    fn complete_load(&self) -> u64 {
        let is_published = |code: &str| {
            let account = self.accounts.find(CodeType::Client, code);
            account.is_some_and(|account| account.scope() == Scope::Full)
        };
        let is_missing = |(holding, rows): (&Holding, &BTreeSet<i64>)| {
            let position = rows.last().and_then(|id| self.positions.get(*id));
            let is_open = position.is_some_and(|position| position.current != 0);
            is_published(&holding.0)
                && (self.is_double(holding) || (is_open && self.position_path(holding).is_none()))
        };
        if self.positions.is_complete() && !self.index.positions.iter().any(is_missing) {
            complete_load::POSITIONS
        } else {
            0
        }
    }

    fn publish(&mut self, out: &mut Publisher, everything: bool) {
        self.publish_money(out, everything);
        self.publish_positions(out, everything);
        self.publish_missing(out);
        out.set_unknown_codes(self.unknown.count());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn money_with_too_many_places_is_not_rounded() {
        let decimal = |mantissa, scale| Some(Decimal { mantissa, scale });
        let mut money = Money {
            code: "test001".into(),
            opening: None,
            limit: decimal(12_500, 4),
            free: decimal(125, 2),
            blocked: decimal(0, 5),
            pledged: decimal(5, 2),
            is_limited: None,
        };
        let update = money_update(&money).unwrap();
        assert!(update.values.contains(&(KEY_CASH_CURRENT, Some(120))));
        money.blocked = decimal(1, 3);
        assert!(money_update(&money).is_none());
    }
}
