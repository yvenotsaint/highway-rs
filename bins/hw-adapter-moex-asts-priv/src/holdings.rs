#![forbid(unsafe_code)]

//! From rows with cash or positions to values under `PRIV.*`.

use std::collections::{BTreeMap, BTreeSet};

use ahash::RandomState;
use anyhow::{bail, ensure, Context, Result};
use hashbrown::{HashMap, HashSet};
use hw_adapter_moex_asts::publisher::InstrumentRef;
use hw_adapter_moex_asts::record::{bad, number, text};
use hw_adapter_moex_asts::{Absent, Mapper, Publisher, Record, Request, Scale};
use hw_mtesrl::{BadValue, Value};
use hw_types::keys as key;
use hw_types::keys::KeyId;
use hw_types::{complete_load, InstrumentClass, InstrumentPath};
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
    /// Add the rows with the same path up. Without it they make the path stale.
    #[serde(default)]
    sum: bool,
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
    /// Several columns, joined by `_`.
    Columns(Vec<String>),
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

    fn complete_load(self) -> u64 {
        match self {
            Self::Cash => complete_load::CASH,
            Self::Position => complete_load::POSITIONS,
        }
    }
}

struct Source {
    table: TableConfig,
    layout: &'static Layout,
    columns: Vec<(String, KeyId)>,
}

/// What a row says.
struct Holding {
    path: String,
    values: BTreeMap<KeyId, Option<i64>>,
    /// A value could not be read. Only a whole row, or a new load, makes it good again.
    broken: bool,
}

/// What is published under one path.
struct Place {
    instrument: InstrumentRef,
    rows: BTreeSet<RowId>,
}

/// What identifies a row: the number of its table and the key fields. A table without key
/// fields is identified by the path.
type RowId = (usize, Vec<u8>);

pub(crate) struct HoldingsMapper {
    entity: String,
    sources: Vec<Source>,
    requests: Vec<Request>,
    holdings: HashMap<RowId, Holding, RandomState>,
    /// The rows of every path.
    places: HashMap<String, Place, RandomState>,
    reported: HashSet<String, RandomState>,
    /// Since the last load began.
    has_unknown_rows: bool,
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
            places: HashMap::with_hasher(RandomState::new()),
            reported: HashSet::with_hasher(RandomState::new()),
            has_unknown_rows: false,
        })
    }

    /// Log a problem once per load. The texts name no account.
    fn report(&mut self, problem: String) {
        if !self.reported.contains(&problem) {
            error!("[private] {problem}");
            self.reported.insert(problem);
        }
    }

    /// Remember what a row says. Returns which row it was.
    fn on_row(
        &mut self,
        index: usize,
        row: &dyn Record,
        publisher: &mut Publisher,
    ) -> Result<RowId, BadValue> {
        let id = self.identify(index, row, publisher)?;
        let Some((source, holding)) = self.sources.get(index).zip(self.holdings.get_mut(&id))
        else {
            return Ok(id);
        };
        if holding.broken && !row.is_complete() {
            return Ok(id);
        }
        match source.read(row) {
            Ok(values) => {
                holding.broken = false;
                holding.values.extend(values);
            }
            Err(problem) => {
                holding.broken = true;
                let table = &source.table.name;
                self.report(format!("{table}: {problem}; the holding is stale"));
            }
        }
        Ok(id)
    }

    /// Find the holding of a row, or make it. A change may lack the columns of the path, and
    /// then the key fields tell which row it is.
    fn identify(
        &mut self,
        index: usize,
        row: &dyn Record,
        publisher: &mut Publisher,
    ) -> Result<RowId, BadValue> {
        let key = row.key().map(|key| (index, key));
        if let Some(id) = key.as_ref().filter(|id| self.holdings.contains_key(*id)) {
            return Ok(id.clone());
        }
        let Some(source) = self.sources.get(index) else {
            return Err(bad("", "a row of an unknown table"));
        };
        let path = source.path(&self.entity, row)?;
        let id = key.unwrap_or_else(|| (index, path.clone().into_bytes()));
        if !self.places.contains_key(&path) {
            let Some(instrument) = publisher.instrument(&path, InstrumentClass::Unknown) else {
                return Err(bad(&source.table.item, "does not make a valid path"));
            };
            let rows = BTreeSet::new();
            self.places.insert(path.clone(), Place { instrument, rows });
        }
        if let Some(place) = self.places.get_mut(&path) {
            place.rows.insert(id.clone());
        }
        self.holdings.entry(id.clone()).or_insert_with(|| Holding {
            path,
            values: BTreeMap::new(),
            broken: false,
        });
        Ok(id)
    }

    /// Forget the holdings of a table that are not among `present`. Returns their paths.
    fn keep_only(&mut self, index: usize, present: &HashSet<RowId>) -> Vec<String> {
        let gone = self
            .holdings
            .extract_if(|id, _| id.0 == index && !present.contains(id));
        let mut paths = Vec::new();
        gone.for_each(|(id, holding)| {
            if let Some(place) = self.places.get_mut(&holding.path) {
                place.rows.remove(&id);
            }
            paths.push(holding.path);
        });
        paths
    }

    /// Publish what the rows of a path say together.
    fn publish(&mut self, path: &str, publisher: &mut Publisher) {
        let Some(place) = self.places.get(path) else {
            return;
        };
        let instrument = place.instrument;
        let Some((index, _)) = place.rows.first() else {
            publisher.delete(instrument);
            self.places.remove(path);
            return;
        };
        let sources = || place.rows.iter().filter_map(|id| self.sources.get(id.0));
        let table = self.sources.get(*index).map(|s| s.table.name.clone());
        let table = table.unwrap_or_default();
        if place.rows.len() > 1 && !sources().all(|source| source.table.sum) {
            publisher.set_stale(instrument);
            self.report(format!(
                "{table}: several rows have the same path, which is stale; name more columns \
                 in settle, or set sum = true"
            ));
            return;
        }
        let rows = || place.rows.iter().filter_map(|id| self.holdings.get(id));
        if rows().any(|holding| holding.broken) {
            publisher.set_stale(instrument);
            return;
        }
        let Some(mut values) = total(rows()) else {
            publisher.set_stale(instrument);
            self.report(format!("{table}: a sum does not fit; the holding is stale"));
            return;
        };
        if let Some(source) = sources().next() {
            source.add_net(&mut values);
            // A value that came only from a row that is gone must not stay.
            for (_, key) in source.layout.values {
                values.entry(*key).or_default();
            }
            values.entry(source.layout.net_oblig).or_default();
        }
        let pairs: Vec<(KeyId, Option<i64>)> = values.into_iter().collect();
        publisher.set(instrument, &pairs);
    }
}

impl Mapper for HoldingsMapper {
    fn requests(&self) -> &[Request] {
        &self.requests
    }

    fn absent(&self) -> Absent {
        // With an unknown row in between, a holding that seems to be gone may be that row.
        if self.has_unknown_rows {
            return Absent::StayStale;
        }
        let kinds = self.sources.iter().map(|source| source.table.kind);
        let complete = kinds.fold(0, |bits, kind| bits | kind.complete_load());
        Absent::AreDeleted { complete }
    }

    fn begin_load(&mut self) {
        self.holdings.clear();
        self.places.clear();
        self.reported.clear();
        self.has_unknown_rows = false;
    }

    fn apply(
        &mut self,
        request: usize,
        rows: &[&dyn Record],
        replaces: bool,
        publisher: &mut Publisher,
    ) {
        let mut present = HashSet::new();
        let mut changed = BTreeSet::new();
        let mut all_known = true;
        for row in rows.iter().filter(|row| !row.is_empty()) {
            match self.on_row(request, *row, publisher) {
                Ok(id) => {
                    changed.extend(self.holdings.get(&id).map(|holding| holding.path.clone()));
                    present.insert(id);
                }
                Err(problem) => {
                    all_known = false;
                    self.has_unknown_rows = true;
                    let table = self.requests.get(request).map(|r| r.table.clone());
                    self.report(format!("{}: {problem}", table.unwrap_or_default()));
                }
            }
        }
        // With an unknown row in between, a holding that seems to be gone may be that row.
        if replaces && !rows.is_empty() && all_known {
            changed.extend(self.keep_only(request, &present));
        }
        for path in &changed {
            self.publish(path, publisher);
        }
    }

    fn damaged(&self) -> Vec<usize> {
        let broken = self.holdings.iter().filter(|(_, holding)| holding.broken);
        let requests: BTreeSet<usize> = broken.map(|((request, _), _)| *request).collect();
        requests.into_iter().collect()
    }

    /// What is broken starts again from nothing, as at the first load. It stays stale until
    /// its row has come.
    fn begin_reload(&mut self, request: usize, _publisher: &mut Publisher) {
        let of_table = self.holdings.iter_mut().filter(|(id, _)| id.0 == request);
        of_table.for_each(|(_, holding)| {
            if holding.broken {
                holding.broken = false;
                holding.values.clear();
            }
        });
    }
}

impl Source {
    fn new(table: &TableConfig) -> Result<Self> {
        let layout = table.kind.layout();
        ensure!(!table.values.is_empty(), "no values");
        if let Settle::Columns(columns) = &table.settle {
            ensure!(!columns.is_empty(), "settle: no columns");
        }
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
        match &self.table.settle {
            Settle::Column(column) => columns.push(column.clone()),
            Settle::Columns(names) => columns.extend(names.iter().cloned()),
            Settle::Label(_) => {}
        }
        columns.extend(self.columns.iter().map(|(column, _)| column.clone()));
        Request {
            table: self.table.name.clone(),
            params: self.table.params.clone().into_iter().collect(),
            columns,
            in_parts: false,
        }
    }

    fn path(&self, entity: &str, row: &dyn Record) -> Result<String, BadValue> {
        let account = segment(row, &self.table.account)?;
        let item = segment(row, &self.table.item)?;
        let settle = match &self.table.settle {
            Settle::Column(column) => segment(row, column)?,
            Settle::Columns(columns) => {
                let parts: Result<Vec<String>, BadValue> =
                    columns.iter().map(|column| segment(row, column)).collect();
                parts?.join("_")
            }
            Settle::Label(label) => label.clone(),
        };
        let prefix = self.layout.prefix;
        let path = format!("PRIV.{entity}.{account}.{prefix}_{item}_{settle}");
        match InstrumentPath::parse(&path) {
            Ok(path) => Ok(path.as_str().to_string()),
            Err(_) => Err(bad(&self.table.account, "does not make a valid path")),
        }
    }

    /// The values that a row has.
    fn read(&self, row: &dyn Record) -> Result<Vec<(KeyId, Option<i64>)>, BadValue> {
        let mut pairs = Vec::new();
        for (column, key) in &self.columns {
            if let Some(value) = number(row, column, self.layout.scale, None)? {
                pairs.push((*key, value));
            }
        }
        Ok(pairs)
    }

    /// Add the net obligation if both sides are known.
    fn add_net(&self, values: &mut BTreeMap<KeyId, Option<i64>>) {
        let layout = self.layout;
        let side = |key| values.get(&key).copied().flatten();
        if let Some((buy, sell)) = side(layout.oblig_buy).zip(side(layout.oblig_sell)) {
            // A purchase brings securities and costs cash.
            let net = match self.table.kind {
                Kind::Cash => sell.checked_sub(buy),
                Kind::Position => buy.checked_sub(sell),
            };
            values.insert(layout.net_oblig, net);
        }
    }
}

/// The values of all rows together. `None` if a sum does not fit.
fn total<'a>(rows: impl Iterator<Item = &'a Holding>) -> Option<BTreeMap<KeyId, Option<i64>>> {
    let mut total: BTreeMap<KeyId, Option<i64>> = BTreeMap::new();
    for (key, value) in rows.flat_map(|row| &row.values) {
        let sum = total.entry(*key).or_default();
        *sum = match (*sum, *value) {
            (Some(sum), Some(value)) => Some(sum.checked_add(value)?),
            (sum, value) => sum.or(value),
        };
    }
    Some(total)
}

/// A column as a part of a path. Characters that a path cannot have become `_`. A plus becomes
/// `__`, because accounts can differ in nothing but a plus and a minus.
fn segment(row: &dyn Record, column: &str) -> Result<String, BadValue> {
    let clean = |text: &str| {
        let letters = text.chars().map(|c| match c {
            '+' => "__".to_string(),
            c if c.is_ascii_alphanumeric() => c.to_string(),
            _ => "_".to_string(),
        });
        letters.collect()
    };
    match row.value(column)? {
        Some(Value::Number(number)) if number.scale == 0 => Ok(number.mantissa.to_string()),
        _ => text(row, column)?
            .map(clean)
            .ok_or_else(|| bad(column, "no value, but it is part of the path")),
    }
}
