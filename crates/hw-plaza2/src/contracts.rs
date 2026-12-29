//! Futures, options and series of options from the instrument stream.

use std::collections::{BTreeMap, BTreeSet};

use hw_cgate::{Decimal, Row, Scheme};
use hw_types::InstrumentClass;
use log::warn;

use crate::columns::{Binder, DecimalColumn, IntColumn, SchemeError, TextColumn, TimeColumn};
use crate::replica::{Columns, Replica, Write};
use crate::scale;

/// The tables, in order of rising preference for the same session.
const STATIC_FUTURES: u8 = 0;
const FUTURES: u8 = 1;
const OPTIONS: u8 = 2;

/// What a trade of a contract is worth. The options of a series share it.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Steps {
    pub min_step: Option<Decimal>,
    pub step_price: Option<Decimal>,
    /// `None` also if it is not a whole number.
    pub lot: Option<i64>,
}

/// A future or an option, as the exchange describes it for one session.
#[derive(Debug, Clone, PartialEq)]
pub struct Contract {
    pub isin_id: i64,
    /// 0 if the row is not tied to a session.
    pub session: i64,
    /// The short code, in the form used in paths.
    pub code: String,
    /// The short code as the exchange writes it.
    pub exact_code: String,
    /// Its name for people. Empty if the exchange does not send one.
    pub name: String,
    /// Digits after the point of its prices.
    pub decimals: u8,
    /// Empty for an option, see [`Contracts::steps`].
    pub steps: Steps,
    pub margin: Option<Decimal>,
    pub limit_up: Option<Decimal>,
    pub limit_down: Option<Decimal>,
    /// The settlement price at the start of the trading day.
    pub open_settlement: Option<Decimal>,
    /// The price that the next clearing will use, once the exchange has fixed it for the day.
    /// Before that it is the price of the last clearing.
    pub next_settlement: Option<Decimal>,
    /// `YYYYMMDD`
    pub last_trade_date: Option<i64>,
    pub state: Option<i64>,
    pub option: Option<OptionTerms>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OptionTerms {
    pub series: i64,
    pub is_put: bool,
    pub strike: Decimal,
}

impl Contract {
    #[must_use]
    pub fn class(&self) -> InstrumentClass {
        if self.option.is_some() {
            InstrumentClass::Option
        } else {
            InstrumentClass::Future
        }
    }
}

/// The columns that all tables of contracts have, and those only some have.
pub struct ContractColumns {
    isin_id: IntColumn,
    code: TextColumn,
    name: Option<TextColumn>,
    decimals: IntColumn,
    last_trade_date: TimeColumn,
    /// Not in the schemes from 9.12 on.
    open_settlement: Option<DecimalColumn>,
    settlement: DecimalColumn,
    next_settlement: Option<DecimalColumn>,
    session: Option<SessionColumns>,
    steps: Option<StepColumns>,
    limits: Option<LimitColumns>,
    option: Option<OptionColumns>,
}

struct SessionColumns {
    session: IntColumn,
    state: IntColumn,
}

struct StepColumns {
    min_step: DecimalColumn,
    step_price: DecimalColumn,
    lot: LotColumn,
}

/// The size of a contract. Futures have it as a decimal from scheme 9.12 on, and will have
/// only that from 10.3 on.
enum LotColumn {
    Whole(IntColumn),
    Decimal(DecimalColumn),
}

impl StepColumns {
    fn bind(binder: &Binder<'_>) -> Result<Self, SchemeError> {
        Ok(Self {
            min_step: binder.decimal("min_step")?,
            step_price: binder.decimal("step_price")?,
            lot: match binder.decimal_if_present("xlot_volume")? {
                Some(column) => LotColumn::Decimal(column),
                None => LotColumn::Whole(binder.int("lot_volume")?),
            },
        })
    }

    fn get(&self, row: &Row<'_>) -> Steps {
        Steps {
            min_step: self.min_step.get(row),
            step_price: self.step_price.get(row),
            lot: match &self.lot {
                LotColumn::Whole(column) => column.get(row),
                LotColumn::Decimal(column) => column.get(row).and_then(scale::whole),
            },
        }
    }
}

struct LimitColumns {
    margin: DecimalColumn,
    up: DecimalColumn,
    down: DecimalColumn,
}

struct OptionColumns {
    series: IntColumn,
    put: IntColumn,
    strike: DecimalColumn,
}

fn bind_common(binder: &Binder<'_>) -> Result<ContractColumns, SchemeError> {
    Ok(ContractColumns {
        isin_id: binder.int("isin_id")?,
        code: binder.text("short_isin")?,
        name: binder.text_if_present("name")?,
        decimals: binder.int("roundto")?,
        last_trade_date: binder.time("last_trade_date")?,
        open_settlement: binder.decimal_if_present("settlement_price_open")?,
        settlement: binder.decimal("settlement_price")?,
        next_settlement: binder.decimal_if_present("settlement_price_clr")?,
        session: None,
        steps: None,
        limits: None,
        option: None,
    })
}

fn bind_session(binder: &Binder<'_>) -> Result<Option<SessionColumns>, SchemeError> {
    Ok(Some(SessionColumns {
        session: binder.int("sess_id")?,
        state: binder.int("state")?,
    }))
}

fn bind_static_future(binder: &Binder<'_>) -> Result<ContractColumns, SchemeError> {
    Ok(ContractColumns {
        steps: Some(StepColumns::bind(binder)?),
        ..bind_common(binder)?
    })
}

fn bind_future(binder: &Binder<'_>) -> Result<ContractColumns, SchemeError> {
    Ok(ContractColumns {
        session: bind_session(binder)?,
        limits: Some(LimitColumns {
            margin: binder.decimal("buy_deposit")?,
            up: binder.decimal("limit_up")?,
            down: binder.decimal("limit_down")?,
        }),
        ..bind_static_future(binder)?
    })
}

fn bind_option(binder: &Binder<'_>) -> Result<ContractColumns, SchemeError> {
    Ok(ContractColumns {
        session: bind_session(binder)?,
        option: Some(OptionColumns {
            series: binder.int("option_series_id")?,
            put: binder.int("put")?,
            strike: binder.decimal("strike")?,
        }),
        ..bind_common(binder)?
    })
}

impl Columns for ContractColumns {
    type Record = Contract;

    fn decode(&self, row: &Row<'_>) -> Option<Contract> {
        let exact_code = self.code.get(row)?.trim();
        let code = path_code(exact_code)?;
        let name = self.name.as_ref().and_then(|column| column.label(row));
        let option = match &self.option {
            Some(columns) => Some(OptionTerms {
                series: columns.series.get(row)?,
                is_put: columns.put.get(row)? != 0,
                strike: columns.strike.get(row)?,
            }),
            None => None,
        };
        let settlement = self.settlement.get(row);
        let open_settlement = match &self.open_settlement {
            Some(column) => column.get(row),
            // The only clearing is between two trading days, so the price of the last one is
            // that of the start of the day.
            None => settlement,
        };
        let session = self.session.as_ref();
        let limits = self.limits.as_ref();
        Some(Contract {
            isin_id: self.isin_id.get(row)?,
            session: session.map_or(Some(0), |columns| columns.session.get(row))?,
            code,
            exact_code: exact_code.to_owned(),
            name: name.unwrap_or_default(),
            decimals: u8::try_from(self.decimals.get(row)?).ok()?,
            steps: self
                .steps
                .as_ref()
                .map(|columns| columns.get(row))
                .unwrap_or_default(),
            margin: limits.and_then(|columns| columns.margin.get(row)),
            limit_up: limits.and_then(|columns| columns.up.get(row)),
            limit_down: limits.and_then(|columns| columns.down.get(row)),
            open_settlement,
            next_settlement: self
                .next_settlement
                .as_ref()
                .and_then(|column| column.get(row)),
            last_trade_date: self.last_trade_date.get(row).map(scale::date),
            state: session.and_then(|columns| columns.state.get(row)),
            option,
        })
    }
}

/// `sess_option_series`: what the options of a series have in common.
struct SeriesColumns {
    session: IntColumn,
    series: IntColumn,
    steps: StepColumns,
}

#[derive(Debug, Clone, PartialEq)]
struct Series {
    key: SeriesKey,
    steps: Steps,
}

/// Session and series.
type SeriesKey = (i64, i64);

fn bind_series(binder: &Binder<'_>) -> Result<SeriesColumns, SchemeError> {
    Ok(SeriesColumns {
        session: binder.int("sess_id")?,
        series: binder.int("series_id")?,
        steps: StepColumns::bind(binder)?,
    })
}

impl Columns for SeriesColumns {
    type Record = Series;

    fn decode(&self, row: &Row<'_>) -> Option<Series> {
        Some(Series {
            key: (self.session.get(row)?, self.series.get(row)?),
            steps: self.steps.get(row),
        })
    }
}

/// `text` in upper case, in the characters that a path can hold: `_` stands for any other
/// ASCII character, and `U` with the number for one beyond ASCII. So `X1.5` and `X15` stay
/// different. `None` if there is no letter or digit.
#[must_use]
pub fn path_code(text: &str) -> Option<String> {
    let mut code = String::new();
    for c in text.trim().chars() {
        match c {
            c if c.is_ascii_alphanumeric() || c == '-' => code.push(c.to_ascii_uppercase()),
            c if c.is_ascii() => code.push('_'),
            c => code.extend(format!("U{:04X}", u32::from(c)).chars()),
        }
    }
    let is_usable = code.contains(|c: char| c.is_ascii_alphanumeric());
    is_usable.then_some(code)
}

/// A row of one of the tables.
#[derive(Debug, Clone, PartialEq)]
pub struct ContractWrite(TableWrite);

#[derive(Debug, Clone, PartialEq)]
enum TableWrite {
    Contract(u8, Box<Write<Contract>>),
    Series(Write<Series>),
}

/// Which row describes a contract: the session, the table and the row number. The greatest is
/// the current one.
type RowKey = (i64, u8, i64);
/// Futures and options have separate paths, so they can share a code.
type Name = (bool, String);

/// All contracts, and which of them changed.
pub struct Contracts {
    static_futures: Replica<ContractColumns>,
    futures: Replica<ContractColumns>,
    options: Replica<ContractColumns>,
    series: Replica<SeriesColumns>,
    index: Index,
}

#[derive(Default)]
struct Index {
    rows: BTreeMap<i64, BTreeSet<RowKey>>,
    /// The contracts with the same path. The one of the latest session has it.
    by_name: BTreeMap<Name, BTreeSet<(i64, i64)>>,
    names: BTreeMap<i64, (Name, i64)>,
    series: BTreeMap<SeriesKey, BTreeSet<i64>>,
    options_of: BTreeMap<SeriesKey, BTreeSet<i64>>,
    /// Contracts whose rows changed since the last [`Contracts::take_changed`].
    dirty: BTreeSet<i64>,
    dirty_series: BTreeSet<SeriesKey>,
}

impl Index {
    fn row(&mut self, source: u8, id: i64, contract: &Contract, is_new: bool) {
        let key = (contract.session, source, id);
        let rows = self.rows.entry(contract.isin_id).or_default();
        if is_new {
            rows.insert(key);
        } else {
            rows.remove(&key);
            if rows.is_empty() {
                self.rows.remove(&contract.isin_id);
            }
        }
        if let Some(option) = contract.option {
            let of = (contract.session, option.series);
            let options = self.options_of.entry(of).or_default();
            if is_new {
                options.insert(contract.isin_id);
            } else {
                options.remove(&contract.isin_id);
                if options.is_empty() {
                    self.options_of.remove(&of);
                }
            }
        }
        self.dirty.insert(contract.isin_id);
    }

    fn series(&mut self, id: i64, series: &Series, is_new: bool) {
        let rows = self.series.entry(series.key).or_default();
        if is_new {
            rows.insert(id);
        } else {
            rows.remove(&id);
            if rows.is_empty() {
                self.series.remove(&series.key);
            }
        }
        self.dirty_series.insert(series.key);
    }

    /// Give `isin_id` the name `name`, or none. Returns the contracts that share a name with
    /// it, now or before.
    fn rename(&mut self, isin_id: i64, name: Option<(Name, i64)>) -> BTreeSet<i64> {
        let mut sharing = BTreeSet::new();
        if self.names.get(&isin_id) == name.as_ref() {
            return sharing;
        }
        if let Some((old, session)) = self.names.remove(&isin_id) {
            if let Some(owners) = self.by_name.get_mut(&old) {
                owners.remove(&(session, isin_id));
                sharing.extend(owners.iter().map(|(_, other)| *other));
                if owners.is_empty() {
                    self.by_name.remove(&old);
                }
            }
        }
        if let Some((new, session)) = name {
            let owners = self.by_name.entry(new.clone()).or_default();
            sharing.extend(owners.iter().map(|(_, other)| *other));
            // In different sessions the exchange has used a code again.
            let same = |(other, _): &&(i64, i64)| session != 0 && *other == session;
            if let Some((_, other)) = owners.iter().find(same) {
                warn!(
                    "only one of the contracts {isin_id} and {other} is published: both have \
                     the path code {}",
                    new.1
                );
            }
            owners.insert((session, isin_id));
            self.names.insert(isin_id, (new, session));
        }
        sharing
    }
}

impl Default for Contracts {
    fn default() -> Self {
        Self {
            static_futures: Replica::new("fut_instruments", bind_static_future),
            futures: Replica::new("fut_sess_contents", bind_future),
            options: Replica::new("opt_sess_contents", bind_option),
            series: Replica::new("sess_option_series", bind_series),
            index: Index::default(),
        }
    }
}

impl Contracts {
    /// # Errors
    ///
    /// If a table or column is missing or has another type.
    pub fn bind(&mut self, scheme: &Scheme) -> Result<(), SchemeError> {
        self.static_futures.bind(scheme)?;
        self.futures.bind(scheme)?;
        self.options.bind(scheme)?;
        self.series.bind(scheme)
    }

    /// `None` if the row is not of one of the tables.
    #[must_use]
    pub fn decode(&self, row: &Row<'_>) -> Option<ContractWrite> {
        let sources = [STATIC_FUTURES, FUTURES, OPTIONS];
        let tables = [&self.static_futures, &self.futures, &self.options];
        let mut contracts = sources.into_iter().zip(tables);
        let contract = contracts.find_map(|(source, table)| Some((source, table.decode(row)?)));
        let write = match contract {
            Some((source, write)) => TableWrite::Contract(source, Box::new(write)),
            None => TableWrite::Series(self.series.decode(row)?),
        };
        Some(ContractWrite(write))
    }

    pub fn apply(&mut self, ContractWrite(write): ContractWrite) {
        let index = &mut self.index;
        let (source, write) = match write {
            TableWrite::Contract(source, write) => (source, write),
            TableWrite::Series(write) => {
                self.series
                    .write(write, |id, series, is_new| index.series(id, series, is_new));
                return;
            }
        };
        let table = match source {
            STATIC_FUTURES => &mut self.static_futures,
            FUTURES => &mut self.futures,
            _ => &mut self.options,
        };
        table.write(*write, |id, contract, is_new| {
            index.row(source, id, contract, is_new);
        });
    }

    pub fn clear(&mut self, table_index: usize, revision: i64) {
        let index = &mut self.index;
        for (source, table) in [
            (STATIC_FUTURES, &mut self.static_futures),
            (FUTURES, &mut self.futures),
            (OPTIONS, &mut self.options),
        ] {
            table.clear(table_index, revision, |id, contract, is_new| {
                index.row(source, id, contract, is_new);
            });
        }
        self.series
            .clear(table_index, revision, |id, series, is_new| {
                index.series(id, series, is_new);
            });
    }

    pub fn reset(&mut self) {
        let index = &mut self.index;
        for (source, table) in [
            (STATIC_FUTURES, &mut self.static_futures),
            (FUTURES, &mut self.futures),
            (OPTIONS, &mut self.options),
        ] {
            table.reset(|id, contract, is_new| index.row(source, id, contract, is_new));
        }
        self.series
            .reset(|id, series, is_new| index.series(id, series, is_new));
    }

    /// The contract as of its latest session.
    #[must_use]
    pub fn get(&self, isin_id: i64) -> Option<&Contract> {
        let (_, source, id) = self.index.rows.get(&isin_id)?.last()?;
        match *source {
            STATIC_FUTURES => self.static_futures.get(*id),
            FUTURES => self.futures.get(*id),
            _ => self.options.get(*id),
        }
    }

    /// Tick, value of a tick and size of `contract`. Those of an option are those of its series.
    #[must_use]
    pub fn steps(&self, contract: &Contract) -> Steps {
        let Some(option) = contract.option else {
            return contract.steps;
        };
        let rows = self.index.series.get(&(contract.session, option.series));
        let row = rows.and_then(BTreeSet::last);
        let series = row.and_then(|id| self.series.get(*id));
        series.map(|series| series.steps).unwrap_or_default()
    }

    /// Whether the path of `contract` is its own. If the exchange has used a code again, only
    /// the contract of the latest session has the path.
    #[must_use]
    pub fn owns_path(&self, contract: &Contract) -> bool {
        let name = (contract.option.is_some(), contract.code.clone());
        let owners = self.index.by_name.get(&name);
        let owner = owners.and_then(BTreeSet::last);
        owner.is_none_or(|(_, isin_id)| *isin_id == contract.isin_id)
    }

    pub fn ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.index.rows.keys().copied()
    }

    /// The contracts to look at again since the last call: the changed ones, the options of
    /// changed series, and those that shared a path with a changed one.
    pub fn take_changed(&mut self) -> BTreeSet<i64> {
        let mut changed = std::mem::take(&mut self.index.dirty);
        let mut related = BTreeSet::new();
        for &isin_id in &changed {
            let current = self.get(isin_id);
            let name = current.map(|c| ((c.option.is_some(), c.code.clone()), c.session));
            related.extend(self.index.rename(isin_id, name));
        }
        for key in std::mem::take(&mut self.index.dirty_series) {
            related.extend(self.index.options_of.get(&key).into_iter().flatten());
        }
        changed.append(&mut related);
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::path_code;

    #[test]
    fn different_codes_stay_different_in_a_path() {
        let code = |text| path_code(text).unwrap_or_default();
        assert_eq!(code("AAH1 "), "AAH1");
        assert_eq!(code("aa-12.5bc1"), "AA-12_5BC1");
        assert_ne!(code("AA12.5BC1"), code("AA125BC1"));
        // Two letters of another alphabet.
        assert_eq!(code("\u{416}1"), "U04161");
        assert_ne!(code("\u{416}1"), code("\u{417}1"));
        assert_eq!(path_code(" . "), None);
    }
}
