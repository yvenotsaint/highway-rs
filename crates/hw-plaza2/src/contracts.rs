//! Futures and options from the instrument stream.

use std::collections::{BTreeMap, BTreeSet};

use hw_cgate::{Decimal, Row, Scheme};
use hw_types::InstrumentClass;

use crate::columns::{Binder, DecimalColumn, IntColumn, SchemeError, TextColumn, TimeColumn};
use crate::replica::{Columns, Replica, Write};
use crate::scale;

/// The tables, in order of rising preference for the same session.
const STATIC_FUTURES: u8 = 0;
const FUTURES: u8 = 1;
const OPTIONS: u8 = 2;

/// A future or an option, as the exchange describes it for one session.
#[derive(Debug, Clone, PartialEq)]
pub struct Contract {
    pub isin_id: i64,
    /// 0 if the row is not tied to a session.
    pub session: i64,
    /// The short code, in the form used in paths.
    pub code: String,
    /// Digits after the point of its prices.
    pub decimals: u8,
    pub min_step: Option<Decimal>,
    pub step_price: Option<Decimal>,
    pub lot: Option<i64>,
    pub margin: Option<Decimal>,
    pub limit_up: Option<Decimal>,
    pub limit_down: Option<Decimal>,
    /// The settlement price at the start of the trading day.
    pub open_settlement: Option<Decimal>,
    pub settlement: Option<Decimal>,
    /// `YYYYMMDD`
    pub last_trade_date: Option<i64>,
    pub state: Option<i64>,
    pub option: Option<OptionTerms>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OptionTerms {
    pub future_isin_id: i64,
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
    decimals: IntColumn,
    last_trade_date: TimeColumn,
    /// Not in the schemes from 9.12 on.
    open_settlement: Option<DecimalColumn>,
    settlement: DecimalColumn,
    session: Option<SessionColumns>,
    future: Option<FutureColumns>,
    limits: Option<LimitColumns>,
    option: Option<OptionColumns>,
}

struct SessionColumns {
    session: IntColumn,
    state: IntColumn,
}

struct FutureColumns {
    min_step: DecimalColumn,
    step_price: DecimalColumn,
    lot: IntColumn,
}

struct LimitColumns {
    margin: DecimalColumn,
    up: DecimalColumn,
    down: DecimalColumn,
}

struct OptionColumns {
    future_isin_id: IntColumn,
    put: IntColumn,
    strike: DecimalColumn,
}

fn bind_common(binder: &Binder<'_>) -> Result<ContractColumns, SchemeError> {
    Ok(ContractColumns {
        isin_id: binder.int("isin_id")?,
        code: binder.text("short_isin")?,
        decimals: binder.int("roundto")?,
        last_trade_date: binder.time("last_trade_date")?,
        open_settlement: binder.decimal_if_present("settlement_price_open")?,
        settlement: binder.decimal("settlement_price")?,
        session: None,
        future: None,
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
        future: Some(FutureColumns {
            min_step: binder.decimal("min_step")?,
            step_price: binder.decimal("step_price")?,
            lot: binder.int("lot_volume")?,
        }),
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
            future_isin_id: binder.int("fut_isin_id")?,
            put: binder.int("put")?,
            strike: binder.decimal("strike")?,
        }),
        ..bind_common(binder)?
    })
}

impl Columns for ContractColumns {
    type Record = Contract;

    fn decode(&self, row: &Row<'_>) -> Option<Contract> {
        let code = path_code(self.code.get(row)?)?;
        let option = match &self.option {
            Some(columns) => Some(OptionTerms {
                future_isin_id: columns.future_isin_id.get(row)?,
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
        let future = self.future.as_ref();
        let limits = self.limits.as_ref();
        Some(Contract {
            isin_id: self.isin_id.get(row)?,
            session: session.map_or(Some(0), |columns| columns.session.get(row))?,
            code,
            decimals: u8::try_from(self.decimals.get(row)?).ok()?,
            min_step: future.and_then(|columns| columns.min_step.get(row)),
            step_price: future.and_then(|columns| columns.step_price.get(row)),
            lot: future.and_then(|columns| columns.lot.get(row)),
            margin: limits.and_then(|columns| columns.margin.get(row)),
            limit_up: limits.and_then(|columns| columns.up.get(row)),
            limit_down: limits.and_then(|columns| columns.down.get(row)),
            open_settlement,
            settlement,
            last_trade_date: self.last_trade_date.get(row).map(scale::date),
            state: session.and_then(|columns| columns.state.get(row)),
            option,
        })
    }
}

/// `text` in upper case, without what a path cannot hold. `None` if nothing is left.
#[must_use]
pub fn path_code(text: &str) -> Option<String> {
    let allowed = |c: &char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-');
    let code: String = text.to_ascii_uppercase().chars().filter(allowed).collect();
    (!code.is_empty()).then_some(code)
}

/// A row of one of the contract tables.
#[derive(Debug, Clone, PartialEq)]
pub struct ContractWrite {
    source: u8,
    write: Write<Contract>,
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
    index: Index,
}

#[derive(Default)]
struct Index {
    rows: BTreeMap<i64, BTreeSet<RowKey>>,
    /// The contracts with the same path. The one of the latest session has it.
    by_name: BTreeMap<Name, BTreeSet<(i64, i64)>>,
    names: BTreeMap<i64, (Name, i64)>,
    options_of: BTreeMap<i64, BTreeSet<i64>>,
    /// Contracts whose rows changed since the last [`Contracts::take_changed`].
    dirty: BTreeSet<i64>,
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
            let options = self.options_of.entry(option.future_isin_id).or_default();
            // Other rows of the option can remain. A name too many here only costs a look.
            options.insert(contract.isin_id);
        }
        self.dirty.insert(contract.isin_id);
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
        self.options.bind(scheme)
    }

    /// `None` if the row is not of a contract table.
    #[must_use]
    pub fn decode(&self, row: &Row<'_>) -> Option<ContractWrite> {
        let sources = [STATIC_FUTURES, FUTURES, OPTIONS];
        let tables = [&self.static_futures, &self.futures, &self.options];
        sources.into_iter().zip(tables).find_map(|(source, table)| {
            let write = table.decode(row)?;
            Some(ContractWrite { source, write })
        })
    }

    pub fn apply(&mut self, ContractWrite { source, write }: ContractWrite) {
        let index = &mut self.index;
        let table = match source {
            STATIC_FUTURES => &mut self.static_futures,
            FUTURES => &mut self.futures,
            _ => &mut self.options,
        };
        table.write(write, |id, contract, is_new| {
            index.row(source, id, contract, is_new);
        });
    }

    fn tables(&mut self) -> ([(u8, &mut Replica<ContractColumns>); 3], &mut Index) {
        let tables = [
            (STATIC_FUTURES, &mut self.static_futures),
            (FUTURES, &mut self.futures),
            (OPTIONS, &mut self.options),
        ];
        (tables, &mut self.index)
    }

    pub fn clear(&mut self, table_index: usize, revision: i64) {
        let (tables, index) = self.tables();
        for (source, table) in tables {
            table.clear(table_index, revision, |id, contract, is_new| {
                index.row(source, id, contract, is_new);
            });
        }
    }

    pub fn reset(&mut self) {
        let (tables, index) = self.tables();
        for (source, table) in tables {
            table.reset(|id, contract, is_new| index.row(source, id, contract, is_new));
        }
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
    /// changed futures, and those that shared a path with a changed one.
    pub fn take_changed(&mut self) -> BTreeSet<i64> {
        let mut changed = std::mem::take(&mut self.index.dirty);
        let mut related = BTreeSet::new();
        for &isin_id in &changed {
            let current = self.get(isin_id);
            let name = current.map(|c| ((c.option.is_some(), c.code.clone()), c.session));
            related.extend(self.index.rename(isin_id, name));
            if let Some(options) = self.index.options_of.get(&isin_id) {
                related.extend(options);
            }
        }
        changed.append(&mut related);
        changed
    }
}
