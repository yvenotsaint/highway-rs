//! The state of the market, and what is published of it.

use std::collections::{BTreeMap, BTreeSet};

use hw_cgate::{Decimal, Row, Scheme};
use hw_plaza2::columns::SchemeError;
use hw_plaza2::contracts::{Contract, ContractWrite, Contracts};
use hw_plaza2::engine::Model;
use hw_plaza2::publisher::{Levels, Publisher, Trade, Update};
use hw_plaza2::replica::{Replica, Write};
use hw_plaza2::scale;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_BIDDEPTHT, KEY_CLOSEPRICE, KEY_DECIMALS, KEY_HIGH, KEY_HIGHLIMIT,
    KEY_INITIALMARGIN, KEY_LAST, KEY_LASTTRADEDATE, KEY_LOTSIZE, KEY_LOW, KEY_LOWLIMIT,
    KEY_MARKETPRICE, KEY_MINSTEP, KEY_NUMBIDS, KEY_NUMOFFERS, KEY_NUMTRADES, KEY_OFFER,
    KEY_OFFERDEPTH, KEY_OFFERDEPTHT, KEY_OPEN, KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_PREVPRICE,
    KEY_PREVSETTLEPRICE, KEY_QTY, KEY_SETTLEPRICE_CLR, KEY_STATUS, KEY_STEPPRICE, KEY_STRIKE,
    KEY_SWAPRATE, KEY_THEORPRICE, KEY_TRADINGSTATUS, KEY_VALTODAY, KEY_VOLAT, KEY_VOLTODAY,
    KEY_WAPRICE,
};
use hw_types::{InstrumentClass, KeyId};

use crate::tables::{
    bind_common, bind_index, bind_level, bind_session_state, bind_theory, bind_trade, Common,
    CommonColumns, Deal, IndexColumns, IndexValue, Level, LevelColumns, SessionState,
    SessionStateColumns, Theory, TheoryColumns, TradeColumns,
};

/// Places of amounts of money and of rates.
const MONEY_PLACES: u8 = 2;
const RATE_PLACES: u8 = 4;
const INDEX_PLACES: u8 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Contracts,
    SessionState,
    Common,
    Book,
    Trades,
    Theory,
    Indices,
}

pub(crate) enum Change {
    Contract(ContractWrite),
    SessionState(Write<SessionState>),
    Common(Box<Write<Common>>),
    Level(Write<Level>),
    Trade(Write<Deal>),
    Theory(Write<Theory>),
    Index(Write<IndexValue>),
}

/// Rows of a contract, by a key whose greatest value is the current one.
type RowIndex<K> = BTreeMap<i64, BTreeSet<K>>;

pub(crate) struct Market {
    sources: Vec<Source>,
    contracts: Contracts,
    session_states: Replica<SessionStateColumns>,
    common: Replica<CommonColumns>,
    levels: Replica<LevelColumns>,
    trades: Trades,
    theory: Replica<TheoryColumns>,
    indices: Replica<IndexColumns>,
    index: Index,
    /// The instruments sent, by contract.
    published: BTreeMap<i64, usize>,
    published_indices: BTreeMap<String, usize>,
}

/// The trades to publish. They are events, so none is kept after that.
struct Trades {
    /// Only for the columns; it holds no rows.
    table: Replica<TradeColumns>,
    waiting: Vec<Deal>,
    /// The last one published, by contract.
    last: BTreeMap<i64, Deal>,
}

/// Where the rows of a contract or session are, and which contracts have changed.
#[derive(Default)]
struct Index {
    states: RowIndex<i64>,
    common: RowIndex<(i64, i64)>,
    levels: RowIndex<i64>,
    theory: RowIndex<(i64, i64)>,
    indices: BTreeMap<String, BTreeSet<i64>>,
    dirty: BTreeSet<i64>,
    dirty_sessions: BTreeSet<i64>,
    dirty_indices: BTreeSet<String>,
}

fn note<O: Ord, K: Ord>(index: &mut BTreeMap<O, BTreeSet<K>>, of: O, key: K, is_new: bool) {
    if is_new {
        index.entry(of).or_default().insert(key);
    } else if let Some(rows) = index.get_mut(&of) {
        rows.remove(&key);
        if rows.is_empty() {
            index.remove(&of);
        }
    } else {
        // Nothing to remove.
    }
}

impl Index {
    fn state(&mut self, id: i64, record: &SessionState, is_new: bool) {
        note(&mut self.states, record.session, id, is_new);
        self.dirty_sessions.insert(record.session);
    }

    fn common(&mut self, id: i64, record: &Common, is_new: bool) {
        let key = (record.session, id);
        note(&mut self.common, record.isin_id, key, is_new);
        self.dirty.insert(record.isin_id);
    }

    fn level(&mut self, id: i64, record: &Level, is_new: bool) {
        note(&mut self.levels, record.isin_id, id, is_new);
        self.dirty.insert(record.isin_id);
    }

    fn theory(&mut self, id: i64, record: &Theory, is_new: bool) {
        let key = (record.session, id);
        note(&mut self.theory, record.isin_id, key, is_new);
        self.dirty.insert(record.isin_id);
    }

    fn index(&mut self, id: i64, record: &IndexValue, is_new: bool) {
        note(&mut self.indices, record.name.clone(), id, is_new);
        self.dirty_indices.insert(record.name.clone());
    }
}

impl Market {
    /// `sources` says what each stream carries.
    pub(crate) fn new(sources: Vec<Source>) -> Self {
        Self {
            sources,
            contracts: Contracts::default(),
            session_states: Replica::new("session_state", bind_session_state),
            common: Replica::new("common", bind_common),
            levels: Replica::new("orders_aggr", bind_level),
            trades: Trades {
                table: Replica::new("deal", bind_trade),
                waiting: Vec::new(),
                last: BTreeMap::new(),
            },
            theory: Replica::new("volat", bind_theory),
            indices: Replica::new("rts_index", bind_index),
            index: Index::default(),
            published: BTreeMap::new(),
            published_indices: BTreeMap::new(),
        }
    }

    fn source(&self, stream: usize) -> Option<Source> {
        self.sources.get(stream).copied()
    }

    fn session_state(&self, session: i64) -> Option<i64> {
        let id = self.index.states.get(&session)?.last()?;
        self.session_states.get(*id).map(|record| record.state)
    }

    fn common(&self, isin_id: i64) -> Option<&Common> {
        let (_, id) = self.index.common.get(&isin_id)?.last()?;
        self.common.get(*id)
    }

    fn theory(&self, isin_id: i64) -> Option<&Theory> {
        let (_, id) = self.index.theory.get(&isin_id)?.last()?;
        self.theory.get(*id)
    }

    /// The levels of a contract now, and the time of the latest.
    fn levels(&self, contract: &Contract) -> (Levels, u64) {
        let mut found: BTreeMap<(u8, i64), (i64, i64)> = BTreeMap::new();
        let mut time_ns = 0;
        let ids = self.index.levels.get(&contract.isin_id);
        for id in ids.into_iter().flatten() {
            let Some((revision, level)) = self.levels.get_with_revision(*id) else {
                continue;
            };
            time_ns = time_ns.max(level.time_ns);
            let price = scale::fixed(level.price, contract.decimals);
            let Some(price) = price.filter(|_| level.volume > 0) else {
                continue;
            };
            let slot = found.entry((level.side, price)).or_insert((i64::MIN, 0));
            // Two slots with one price should not be. The one written last is right.
            if revision > slot.0 {
                *slot = (revision, level.volume);
            }
        }
        let levels = found.into_iter();
        let levels = levels.map(|(level, (_, volume))| (level, volume));
        (levels.collect(), time_ns)
    }

    fn update(&self, contract: &Contract) -> Update {
        let mut update = Update {
            values: self.reference_values(contract),
            ..Update::default()
        };
        // A table that is not bound is not in use, or its stream has stopped. Then the old
        // values stay as they are; the stop leaves the instruments marked stale.
        if self.session_states.is_bound() {
            let state = self.session_state(contract.session);
            update.values.push((KEY_TRADINGSTATUS, state));
        }
        if self.common.is_bound() {
            let nothing = Common::default();
            let common = self.common(contract.isin_id).unwrap_or(&nothing);
            update.ts_venue = common.time_ns;
            update.values.extend(statistics(common, contract.decimals));
            let last_trade = self.last_trade(common, contract);
            update.values.extend(last_trade);
            // `hw-core` takes the best prices from the book. Those of the statistics come at
            // another time and would replace them.
            if !self.sources.contains(&Source::Book) {
                update.values.extend(best_prices(common, contract.decimals));
            }
        }
        if self.levels.is_bound() {
            let (levels, time_ns) = self.levels(contract);
            update.ts_venue = update.ts_venue.max(time_ns);
            update.book = Some(levels);
        }
        update
    }

    /// From the statistics, or from the trades if those are ahead: they are another stream.
    fn last_trade(&self, common: &Common, contract: &Contract) -> [(KeyId, Option<i64>); 2] {
        let deal = self.trades.last.get(&contract.isin_id);
        let known = (common.session, common.trade_time_ns);
        let (price, quantity) = match deal.filter(|deal| (deal.session, deal.time_ns) > known) {
            Some(deal) => (Some(deal.price), Some(deal.quantity)),
            None => (common.prices.last, common.amounts.last),
        };
        let price = price.and_then(|price| scale::fixed(price, contract.decimals));
        [(KEY_LAST, price), (KEY_QTY, quantity)]
    }

    fn reference_values(&self, contract: &Contract) -> Vec<(KeyId, Option<i64>)> {
        let price = |value: Option<Decimal>| scale::fixed(value?, contract.decimals);
        let money = |value: Option<Decimal>| scale::fixed(value?, MONEY_PLACES);
        let steps = self.contracts.steps(contract);
        let mut values = vec![
            (KEY_DECIMALS, Some(i64::from(contract.decimals))),
            (KEY_PREVSETTLEPRICE, price(contract.open_settlement)),
            (KEY_SETTLEPRICE_CLR, price(contract.next_settlement)),
            (KEY_LASTTRADEDATE, contract.last_trade_date),
            (KEY_STATUS, contract.state),
            (KEY_MINSTEP, price(steps.min_step)),
            (KEY_STEPPRICE, money(steps.step_price)),
            (KEY_LOTSIZE, steps.lot),
        ];
        let Some(option) = contract.option else {
            values.extend([
                (KEY_INITIALMARGIN, money(contract.margin)),
                (KEY_HIGHLIMIT, price(contract.limit_up)),
                (KEY_LOWLIMIT, price(contract.limit_down)),
            ]);
            return values;
        };
        let kind = if option.is_put { b'P' } else { b'C' };
        values.extend([
            (KEY_OPTIONTYPE, Some(i64::from(kind))),
            (KEY_STRIKE, price(Some(option.strike))),
        ]);
        if self.theory.is_bound() {
            let nothing = Theory::default();
            let theory = self.theory(contract.isin_id).unwrap_or(&nothing);
            values.extend(theory_values(theory, contract.decimals));
        }
        values
    }

    /// The contracts to publish: those that changed, or all.
    fn take_changed(&mut self, everything: bool) -> BTreeSet<i64> {
        let mut changed = self.contracts.take_changed();
        changed.append(&mut self.index.dirty);
        let sessions = std::mem::take(&mut self.index.dirty_sessions);
        if everything {
            changed.extend(self.contracts.ids());
            changed.extend(self.published.keys());
        } else if !sessions.is_empty() {
            let of_session = |isin_id: &i64| {
                let contract = self.contracts.get(*isin_id);
                contract.is_some_and(|c| sessions.contains(&c.session))
            };
            changed.extend(self.contracts.ids().filter(of_session));
        } else {
            // Only single contracts have changed.
        }
        changed
    }

    /// The contract, if it is listed and has its path for itself.
    fn listed(&self, isin_id: i64) -> Option<&Contract> {
        let contract = self.contracts.get(isin_id);
        contract.filter(|contract| self.contracts.owns_path(contract))
    }
}

fn theory_values(theory: &Theory, decimals: u8) -> [(KeyId, Option<i64>); 4] {
    let price = |value: Option<Decimal>| scale::fixed(value?, decimals);
    let volatility = theory.volatility.and_then(|v| scale::fixed(v, RATE_PLACES));
    [
        (KEY_VOLAT, volatility),
        (KEY_THEORPRICE, price(theory.price)),
        (KEY_HIGHLIMIT, price(theory.limit_up)),
        (KEY_LOWLIMIT, price(theory.limit_down)),
    ]
}

fn index_update(index: &IndexValue) -> Update {
    let value = |value: Option<Decimal>| scale::fixed(value?, INDEX_PLACES);
    Update {
        values: vec![
            (KEY_DECIMALS, Some(i64::from(INDEX_PLACES))),
            (KEY_LAST, value(index.value)),
            (KEY_OPEN, value(index.open)),
            (KEY_HIGH, value(index.high)),
            (KEY_LOW, value(index.low)),
            (KEY_PREVPRICE, value(index.previous)),
        ],
        ..Update::default()
    }
}

fn statistics(common: &Common, decimals: u8) -> [(KeyId, Option<i64>); 15] {
    let price = |value: Option<Decimal>| scale::fixed(value?, decimals);
    let (prices, amounts) = (&common.prices, &common.amounts);
    [
        (KEY_OPEN, price(prices.open)),
        (KEY_HIGH, price(prices.high)),
        (KEY_LOW, price(prices.low)),
        (KEY_WAPRICE, price(prices.average)),
        (KEY_CLOSEPRICE, price(prices.close)),
        (KEY_MARKETPRICE, price(prices.market)),
        (KEY_VOLTODAY, amounts.volume),
        (KEY_NUMTRADES, amounts.trades),
        (KEY_OPENPOSITION, amounts.open_interest),
        (KEY_BIDDEPTHT, amounts.all_bids),
        (KEY_OFFERDEPTHT, amounts.all_offers),
        (KEY_NUMBIDS, amounts.bid_orders),
        (KEY_NUMOFFERS, amounts.offer_orders),
        (
            KEY_VALTODAY,
            prices.turnover.and_then(|v| scale::fixed(v, MONEY_PLACES)),
        ),
        (
            KEY_SWAPRATE,
            prices.swap_rate.and_then(|v| scale::fixed(v, RATE_PLACES)),
        ),
    ]
}

fn best_prices(common: &Common, decimals: u8) -> [(KeyId, Option<i64>); 4] {
    let price = |value: Option<Decimal>| scale::fixed(value?, decimals);
    [
        (KEY_BID, price(common.prices.bid)),
        (KEY_BIDDEPTH, common.amounts.bid),
        (KEY_OFFER, price(common.prices.offer)),
        (KEY_OFFERDEPTH, common.amounts.offer),
    ]
}

fn path(contract: &Contract) -> String {
    let board = if contract.class() == InstrumentClass::Option {
        "ROPT"
    } else {
        "RFUD"
    };
    format!("MOEX.{board}.{}", contract.code)
}

impl Model for Market {
    type Change = Change;

    fn bind(&mut self, stream: usize, scheme: &Scheme) -> Result<(), SchemeError> {
        match self.source(stream) {
            Some(Source::Contracts) => self.contracts.bind(scheme),
            Some(Source::SessionState) => self.session_states.bind(scheme),
            Some(Source::Common) => self.common.bind(scheme),
            Some(Source::Book) => self.levels.bind(scheme),
            Some(Source::Trades) => self.trades.table.bind(scheme),
            Some(Source::Theory) => self.theory.bind(scheme),
            Some(Source::Indices) => self.indices.bind(scheme),
            None => Ok(()),
        }
    }

    fn decode(&self, stream: usize, row: &Row<'_>) -> Option<Change> {
        match self.source(stream)? {
            Source::Contracts => self.contracts.decode(row).map(Change::Contract),
            Source::SessionState => self.session_states.decode(row).map(Change::SessionState),
            Source::Common => {
                let write = self.common.decode(row)?;
                Some(Change::Common(Box::new(write)))
            }
            Source::Book => self.levels.decode(row).map(Change::Level),
            Source::Trades => self.trades.table.decode(row).map(Change::Trade),
            Source::Theory => self.theory.decode(row).map(Change::Theory),
            Source::Indices => self.indices.decode(row).map(Change::Index),
        }
    }

    fn apply(&mut self, change: Change) {
        let index = &mut self.index;
        match change {
            Change::Contract(write) => self.contracts.apply(write),
            Change::SessionState(write) => {
                let on = |id, record: &_, is_new| index.state(id, record, is_new);
                self.session_states.write(write, on);
            }
            Change::Common(write) => {
                let on = |id, record: &_, is_new| index.common(id, record, is_new);
                self.common.write(*write, on);
            }
            Change::Level(write) => {
                let on = |id, record: &_, is_new| index.level(id, record, is_new);
                self.levels.write(write, on);
            }
            Change::Trade(write) => self.trades.add(write),
            Change::Theory(write) => {
                let on = |id, record: &_, is_new| index.theory(id, record, is_new);
                self.theory.write(write, on);
            }
            Change::Index(write) => {
                let on = |id, record: &_, is_new| index.index(id, record, is_new);
                self.indices.write(write, on);
            }
        }
    }

    fn clear(&mut self, stream: usize, table: usize, revision: i64) -> bool {
        let source = self.source(stream);
        let index = &mut self.index;
        match source {
            Some(Source::Contracts) => self.contracts.clear(table, revision),
            Some(Source::SessionState) => {
                let on = |id, record: &_, is_new| index.state(id, record, is_new);
                self.session_states.clear(table, revision, on);
            }
            Some(Source::Common) => {
                let on = |id, record: &_, is_new| index.common(id, record, is_new);
                self.common.clear(table, revision, on);
            }
            Some(Source::Book) => {
                let on = |id, record: &_, is_new| index.level(id, record, is_new);
                self.levels.clear(table, revision, on);
            }
            Some(Source::Theory) => {
                let on = |id, record: &_, is_new| index.theory(id, record, is_new);
                self.theory.clear(table, revision, on);
            }
            Some(Source::Indices) => {
                let on = |id, record: &_, is_new| index.index(id, record, is_new);
                self.indices.clear(table, revision, on);
            }
            Some(Source::Trades) | None => {}
        }
        // Without its rows a contract is stale, or its book and statistics are empty until
        // they come.
        false
    }

    fn reset(&mut self, stream: usize) {
        let source = self.source(stream);
        let index = &mut self.index;
        match source {
            Some(Source::Contracts) => self.contracts.reset(),
            Some(Source::SessionState) => {
                self.session_states
                    .reset(|id, record, is_new| index.state(id, record, is_new));
            }
            Some(Source::Common) => {
                self.common
                    .reset(|id, record, is_new| index.common(id, record, is_new));
            }
            Some(Source::Book) => {
                self.levels
                    .reset(|id, record, is_new| index.level(id, record, is_new));
            }
            Some(Source::Trades) => self.trades.waiting.clear(),
            Some(Source::Theory) => {
                self.theory
                    .reset(|id, record, is_new| index.theory(id, record, is_new));
            }
            Some(Source::Indices) => {
                self.indices
                    .reset(|id, record, is_new| index.index(id, record, is_new));
            }
            None => {}
        }
    }

    fn is_events(&self, stream: usize) -> bool {
        self.source(stream) == Some(Source::Trades)
    }

    fn publish(&mut self, out: &mut Publisher, everything: bool) {
        self.publish_contracts(out, everything);
        self.publish_trades(out);
        self.publish_indices(out, everything);
    }
}

impl Trades {
    fn add(&mut self, write: Write<Deal>) {
        let deal = write.into_record();
        self.waiting.extend(deal.filter(|deal| deal.in_market));
    }
}

impl Market {
    fn publish_trades(&mut self, out: &mut Publisher) {
        for deal in std::mem::take(&mut self.trades.waiting) {
            // Only what is published has been registered, and is not stale.
            let Some(instrument) = self.published.get(&deal.isin_id) else {
                continue;
            };
            let Some(decimals) = self.contracts.get(deal.isin_id).map(|c| c.decimals) else {
                continue;
            };
            let Some(price) = scale::fixed(deal.price, decimals) else {
                continue;
            };
            out.trade(
                *instrument,
                &Trade {
                    ts_venue: deal.time_ns,
                    price,
                    decimals,
                    quantity: deal.quantity,
                    id: deal.id,
                    aggressor: deal.aggressor,
                },
            );
            self.trades.last.insert(deal.isin_id, deal);
        }
    }

    fn publish_indices(&mut self, out: &mut Publisher, everything: bool) {
        let mut changed = std::mem::take(&mut self.index.dirty_indices);
        if everything {
            changed.extend(self.index.indices.keys().cloned());
            changed.extend(self.published_indices.keys().cloned());
        }
        for name in changed {
            let row = self.index.indices.get(&name).and_then(BTreeSet::last);
            let Some(index) = row.and_then(|id| self.indices.get(*id)) else {
                if let Some(instrument) = self.published_indices.remove(&name) {
                    out.stale(instrument);
                }
                continue;
            };
            let path = format!("MOEX.INDEX.{name}");
            let instrument = out.instrument(&path, InstrumentClass::Unknown);
            out.update(instrument, &index_update(index));
            self.published_indices.insert(name, instrument);
        }
    }

    fn publish_contracts(&mut self, out: &mut Publisher, everything: bool) {
        let changed = self.take_changed(everything);
        // First what is gone, because its path may now be that of another contract.
        for isin_id in &changed {
            if self.listed(*isin_id).is_none() {
                if let Some(instrument) = self.published.remove(isin_id) {
                    out.stale(instrument);
                }
            }
        }
        for isin_id in changed {
            let Some(contract) = self.listed(isin_id) else {
                continue;
            };
            let instrument = out.instrument(&path(contract), contract.class());
            out.update(instrument, &self.update(contract));
            let before = self.published.insert(isin_id, instrument);
            if let Some(before) = before.filter(|before| *before != instrument) {
                out.stale(before);
            }
        }
    }
}
