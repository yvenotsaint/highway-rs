#![forbid(unsafe_code)]

//! From rows with cash or positions to values under `PRIV.*`.

use std::collections::BTreeMap;

use ahash::RandomState;
use anyhow::{bail, ensure, Context, Result};
use hashbrown::{HashMap, HashSet};
use hw_adapter_moex_asts::publisher::InstrumentRef;
use hw_adapter_moex_asts::record::{bad, number, text};
use hw_adapter_moex_asts::{Absent, Mapper, Publisher, Record, Request, Scale};
use hw_mtesrl::{BadValue, Value};
use hw_types::keys as key;
use hw_types::keys::KeyId;
use hw_types::{InstrumentClass, InstrumentPath};
use log::error;
use serde::Deserialize;

/// The `[private]` part of the configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HoldingsConfig {
    /// The second part of every path.
    entity: String,
    tables: Vec<TableConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableConfig {
    name: String,
    kind: Kind,
    /// Column with the account.
    account: String,
    /// Column with the currency or the security.
    item: String,
    settle: Settle,
    /// Opening parameters.
    #[serde(default)]
    params: BTreeMap<String, String>,
    /// Which column holds which value.
    values: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Cash,
    Position,
}

/// The last part of a path.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Settle {
    Column(String),
    /// The same for all rows of the table.
    Label(String),
}

/// How a kind of table is published.
struct Layout {
    prefix: &'static str,
    /// Names in the configuration and their keys.
    values: &'static [(&'static str, KeyId)],
    scale: Scale,
    oblig_buy: KeyId,
    oblig_sell: KeyId,
    net_oblig: KeyId,
}

const CASH: Layout = Layout {
    prefix: "CASH",
    values: &[
        ("open", key::KEY_CASH_OPEN),
        ("current", key::KEY_CASH_CURRENT),
        ("blocked", key::KEY_CASH_BLOCKED),
        ("available", key::KEY_CASH_AVAIL),
        ("collateral", key::KEY_CASH_COLLATERAL),
        ("oblig_buy", key::KEY_CASH_OBLIG_BUY),
        ("oblig_sell", key::KEY_CASH_OBLIG_SELL),
    ],
    scale: Scale::Digits(2),
    oblig_buy: key::KEY_CASH_OBLIG_BUY,
    oblig_sell: key::KEY_CASH_OBLIG_SELL,
    net_oblig: key::KEY_CASH_NET_OBLIG,
};

const POSITION: Layout = Layout {
    prefix: "POS",
    values: &[
        ("open", key::KEY_POS_OPEN),
        ("current", key::KEY_POS_CURRENT),
        ("planned", key::KEY_POS_PLANNED),
        ("blocked", key::KEY_POS_BLOCKED),
        ("oblig_buy", key::KEY_POS_OBLIG_BUY),
        ("oblig_sell", key::KEY_POS_OBLIG_SELL),
    ],
    scale: Scale::Digits(0),
    oblig_buy: key::KEY_POS_OBLIG_BUY,
    oblig_sell: key::KEY_POS_OBLIG_SELL,
    net_oblig: key::KEY_POS_NET_OBLIG,
};

impl Kind {
    fn layout(self) -> &'static Layout {
        match self {
            Self::Cash => &CASH,
            Self::Position => &POSITION,
        }
    }
}

struct Source {
    table: TableConfig,
    layout: &'static Layout,
    columns: Vec<(String, KeyId)>,
}

/// What a row is about.
struct Holding {
    instrument: InstrumentRef,
    /// A value could not be read. Only a whole row, or a new load, makes it good again.
    broken: bool,
}

/// What identifies a row: the number of its table and the key fields. A table without key
/// fields is identified by the path.
type RowId = (usize, Vec<u8>);

pub(crate) struct HoldingsMapper {
    entity: String,
    sources: Vec<Source>,
    requests: Vec<Request>,
    holdings: HashMap<RowId, Holding, RandomState>,
    /// Which row a path belongs to.
    owners: HashMap<String, RowId, RandomState>,
    reported: HashSet<String, RandomState>,
}

impl HoldingsMapper {
    pub(crate) fn new(config: &HoldingsConfig) -> Result<Self> {
        ensure!(!config.tables.is_empty(), "no [[private.tables]]");
        InstrumentPath::parse(&format!("PRIV.{}.A.A", config.entity)).context("entity")?;
        let sources = config
            .tables
            .iter()
            .map(|table| Source::new(table).with_context(|| format!("table {}", table.name)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            entity: config.entity.clone(),
            requests: sources.iter().map(Source::request).collect(),
            sources,
            holdings: HashMap::with_hasher(RandomState::new()),
            owners: HashMap::with_hasher(RandomState::new()),
            reported: HashSet::with_hasher(RandomState::new()),
        })
    }

    /// Log a problem once per load. The texts name no account.
    fn report(&mut self, problem: String) {
        if !self.reported.contains(&problem) {
            error!("[private] {problem}");
            self.reported.insert(problem);
        }
    }

    /// Returns which row it was, if it is published.
    fn on_row(
        &mut self,
        index: usize,
        row: &dyn Record,
        publisher: &mut Publisher,
    ) -> Result<Option<RowId>, BadValue> {
        let Some(id) = self.identify(index, row, publisher)? else {
            return Ok(None);
        };
        let Some((source, holding)) = self.sources.get(index).zip(self.holdings.get_mut(&id))
        else {
            return Ok(None);
        };
        if holding.broken && !row.is_complete() {
            return Ok(Some(id));
        }
        match source.read(row, holding.instrument, publisher) {
            Ok(pairs) => {
                holding.broken = false;
                publisher.set(holding.instrument, &pairs);
            }
            Err(problem) => {
                holding.broken = true;
                publisher.set_stale(holding.instrument);
                let table = &source.table.name;
                self.report(format!("{table}: {problem}; the holding is stale"));
            }
        }
        Ok(Some(id))
    }

    /// Find the holding of a row, or make it. A change may lack the columns of the path, and
    /// then the key fields tell which row it is.
    fn identify(
        &mut self,
        index: usize,
        row: &dyn Record,
        publisher: &mut Publisher,
    ) -> Result<Option<RowId>, BadValue> {
        let Some(source) = self.sources.get(index) else {
            return Ok(None);
        };
        let key = row.key().map(|key| (index, key));
        if let Some(id) = key.as_ref().filter(|id| self.holdings.contains_key(*id)) {
            return Ok(Some(id.clone()));
        }
        let path = source.path(&self.entity, row)?;
        let id = key.unwrap_or_else(|| (index, path.clone().into_bytes()));
        let owner = self
            .owners
            .entry(path.clone())
            .or_insert_with(|| id.clone());
        if *owner != id {
            let table = &source.table.name;
            self.report(format!(
                "{table}: two rows have the same path; only the first is published"
            ));
            return Ok(None);
        }
        if !self.holdings.contains_key(&id) {
            let Some(instrument) = publisher.instrument(&path, InstrumentClass::Unknown) else {
                return Err(bad(&source.table.item, "does not make a valid path"));
            };
            let broken = false;
            let holding = Holding { instrument, broken };
            self.holdings.insert(id.clone(), holding);
        }
        Ok(Some(id))
    }

    /// Delete the holdings of a table that are not among `present`.
    fn keep_only(&mut self, index: usize, present: &HashSet<RowId>, publisher: &mut Publisher) {
        self.holdings.retain(|id, holding| {
            let keep = id.0 != index || present.contains(id);
            if !keep {
                publisher.delete(holding.instrument);
            }
            keep
        });
        let holdings = &self.holdings;
        self.owners.retain(|_, id| holdings.contains_key(id));
    }
}

impl Mapper for HoldingsMapper {
    fn requests(&self) -> &[Request] {
        &self.requests
    }

    fn absent(&self) -> Absent {
        Absent::AreDeleted
    }

    fn begin_load(&mut self) {
        self.holdings.clear();
        self.owners.clear();
        self.reported.clear();
    }

    fn apply(
        &mut self,
        request: usize,
        rows: &[&dyn Record],
        replaces: bool,
        publisher: &mut Publisher,
    ) {
        let mut present = HashSet::new();
        let mut all_known = true;
        for row in rows.iter().filter(|row| !row.is_empty()) {
            match self.on_row(request, *row, publisher) {
                Ok(id) => present.extend(id),
                Err(problem) => {
                    all_known = false;
                    let table = self.requests.get(request).map(|r| r.table.clone());
                    self.report(format!("{}: {problem}", table.unwrap_or_default()));
                }
            }
        }
        // With an unknown row in between, a holding that seems to be gone may be that row.
        if replaces && !rows.is_empty() && all_known {
            self.keep_only(request, &present, publisher);
        }
    }
}

impl Source {
    fn new(table: &TableConfig) -> Result<Self> {
        let layout = table.kind.layout();
        ensure!(!table.values.is_empty(), "no values");
        let mut columns = Vec::new();
        for (name, column) in &table.values {
            let Some((_, key)) = layout.values.iter().find(|(known, _)| known == name) else {
                let names: Vec<&str> = layout.values.iter().map(|(known, _)| *known).collect();
                bail!("unknown value {name}; possible are {}", names.join(", "));
            };
            columns.push((column.clone(), *key));
        }
        Ok(Self {
            table: table.clone(),
            layout,
            columns,
        })
    }

    fn request(&self) -> Request {
        let mut columns = vec![self.table.account.clone(), self.table.item.clone()];
        if let Settle::Column(column) = &self.table.settle {
            columns.push(column.clone());
        }
        columns.extend(self.columns.iter().map(|(column, _)| column.clone()));
        Request {
            table: self.table.name.clone(),
            params: self.table.params.clone().into_iter().collect(),
            columns,
        }
    }

    fn path(&self, entity: &str, row: &dyn Record) -> Result<String, BadValue> {
        let account = segment(row, &self.table.account)?;
        let item = segment(row, &self.table.item)?;
        let settle = match &self.table.settle {
            Settle::Column(column) => segment(row, column)?,
            Settle::Label(label) => label.clone(),
        };
        let prefix = self.layout.prefix;
        let path = format!("PRIV.{entity}.{account}.{prefix}_{item}_{settle}");
        match InstrumentPath::parse(&path) {
            Ok(path) => Ok(path.as_str().to_string()),
            Err(_) => Err(bad(&self.table.account, "does not make a valid path")),
        }
    }

    /// The values of a row, and the net obligation if both sides are known.
    fn read(
        &self,
        row: &dyn Record,
        instrument: InstrumentRef,
        publisher: &Publisher,
    ) -> Result<Vec<(KeyId, Option<i64>)>, BadValue> {
        let mut pairs = Vec::new();
        for (column, key) in &self.columns {
            if let Some(value) = number(row, column, self.layout.scale, None)? {
                pairs.push((*key, value));
            }
        }
        let latest = |wanted: KeyId| match pairs.iter().find(|(key, _)| *key == wanted) {
            Some((_, value)) => *value,
            None => publisher.value(instrument, wanted),
        };
        let layout = self.layout;
        if let Some((buy, sell)) = latest(layout.oblig_buy).zip(latest(layout.oblig_sell)) {
            // A purchase brings securities and costs cash.
            let net = match self.table.kind {
                Kind::Cash => sell.checked_sub(buy),
                Kind::Position => buy.checked_sub(sell),
            };
            pairs.push((layout.net_oblig, net));
        }
        Ok(pairs)
    }
}

/// A column as a part of a path. Characters that a path cannot have become `_`.
fn segment(row: &dyn Record, column: &str) -> Result<String, BadValue> {
    let clean = |text: &str| {
        text.chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect()
    };
    match row.value(column)? {
        Some(Value::Number(number)) if number.scale == 0 => Ok(number.mantissa.to_string()),
        _ => text(row, column)?
            .map(clean)
            .ok_or_else(|| bad(column, "no value, but it is part of the path")),
    }
}
