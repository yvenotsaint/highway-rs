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
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_OPEN,
    KEY_DECIMALS, KEY_POS_AVG_PRICE, KEY_POS_CURRENT, KEY_POS_OPEN, KEY_POS_VM,
};
use hw_types::{complete_load, InstrumentClass, InstrumentPath, KeyId};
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
    /// The item of the money: `CASH_<CURRENCY>`.
    money_item: String,
    contracts: Contracts,
    money: Replica<MoneyColumns>,
    positions: Replica<PositionColumns>,
    future_margins: Replica<MarginColumns>,
    option_margins: Replica<MarginColumns>,
    index: Index,
    published_money: BTreeMap<String, usize>,
    published_positions: BTreeMap<Holding, usize>,
    /// Contracts of positions that could not be published, to say it only once.
    unnamed: BTreeSet<i64>,
    /// Codes and holdings with several rows, to say it only once.
    doubled_money: BTreeSet<String>,
    doubled_positions: BTreeSet<Holding>,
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
            money_item: format!("CASH_{currency}"),
            contracts: Contracts::default(),
            money: Replica::new("part", bind_money),
            positions: Replica::new("position", bind_position),
            future_margins: Replica::new("fut_vm", bind_future_margin),
            option_margins: Replica::new("opt_vm", bind_option_margin),
            index: Index::default(),
            published_money: BTreeMap::new(),
            published_positions: BTreeMap::new(),
            unnamed: BTreeSet::new(),
            doubled_money: BTreeSet::new(),
            doubled_positions: BTreeSet::new(),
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
            if let Some(instrument) = self.published_money.remove(&code) {
                out.stale(instrument);
            }
            if !is_double {
                self.doubled_money.remove(&code);
            } else if self.doubled_money.insert(code) {
                warn!("{} has several rows and is stale", path.as_str());
            } else {
                // Already said.
            }
            return;
        };
        let instrument = out.instrument(path.as_str(), InstrumentClass::Unknown);
        out.update(instrument, &money_update(money));
        self.doubled_money.remove(&code);
        self.published_money.insert(code, instrument);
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
        let position = row.and_then(|id| self.positions.get(*id));
        let isin_id = &holding.1;
        // If the stream has stopped, no row does not mean that the position is closed.
        let path = self.position_path(&holding);
        let Some(path) = path.filter(|_| self.positions.is_bound()) else {
            let is_open = position.is_some_and(|position| position.current != 0);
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
        if position.is_none() && known.is_none() {
            return;
        }
        if self.is_double(&holding) {
            // Still remembered, so that it becomes 0 when all rows are gone.
            if let Some(instrument) = known {
                out.stale(instrument);
            }
            self.report_double(&holding, path.as_str());
            return;
        }
        self.doubled_positions.remove(&holding);
        let instrument = out.instrument(path.as_str(), InstrumentClass::Unknown);
        let mut update = position_update(position);
        update.values.extend(self.margin_value(&holding));
        out.update(instrument, &update);
        self.unnamed.remove(isin_id);
        self.published_positions.insert(holding, instrument);
        if let Some(before) = known.filter(|before| *before != instrument) {
            out.stale(before);
        }
    }
}

fn money_update(money: &Money) -> Update {
    let amount = |value: Option<Decimal>| scale::fixed(value?, MONEY_PLACES);
    let pledged = amount(money.pledged);
    // The exchange counts the pledges as part of the limit; here they have a key of their own.
    let own = |limit: i64| limit.checked_sub(pledged?);
    Update {
        values: vec![
            (KEY_CASH_OPEN, amount(money.opening)),
            (KEY_CASH_CURRENT, amount(money.limit).and_then(own)),
            (KEY_CASH_BLOCKED, amount(money.blocked)),
            (KEY_CASH_AVAIL, amount(money.free)),
            (KEY_CASH_COLLATERAL, pledged),
        ],
        ..Update::default()
    }
}

/// A position whose row is gone is closed.
fn position_update(position: Option<&Position>) -> Update {
    let average = position.and_then(|p| scale::fixed(p.average_price?, AVERAGE_PLACES));
    Update {
        values: vec![
            (KEY_DECIMALS, Some(i64::from(AVERAGE_PLACES))),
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
    }
}
