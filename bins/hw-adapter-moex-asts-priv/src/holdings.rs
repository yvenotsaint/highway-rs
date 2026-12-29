#![forbid(unsafe_code)]

//! From rows with cash or positions to values under `PRIV.*`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use ahash::RandomState;
use anyhow::{bail, ensure, Context, Result};
use hashbrown::{HashMap, HashSet};
use hw_accounts::{Account, AccountMap, CodeDisplay, CodeType, Scope, UnknownCodes};
use hw_adapter_moex_asts::publisher::InstrumentRef;
use hw_adapter_moex_asts::record::{bad, number, text};
use hw_adapter_moex_asts::{Absent, Mapper, Publisher, Record, Request, Scale};
use hw_mtesrl::{BadValue, Value};
use hw_types::keys as key;
use hw_types::keys::KeyId;
use hw_types::{complete_load, InstrumentClass};
use log::{error, info, warn};
use serde::de::{Error, IgnoredAny};
use serde::{Deserialize, Deserializer};

/// The `[private]` part of the configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HoldingsConfig {
    /// The file that says whose account each code of the exchange is.
    accounts: PathBuf,
    /// Write codes that are not in that file into the log as they are, not shortened.
    #[serde(default)]
    log_full_codes: bool,
    /// The setting of earlier versions, only to say what to do instead.
    #[serde(default, rename = "entity", deserialize_with = "refuse_entity")]
    _entity: (),
    tables: Vec<TableConfig>,
}

fn refuse_entity<'de, D: Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    IgnoredAny::deserialize(deserializer)?;
    Err(D::Error::custom(
        "`entity` is no longer used: remove it, and set `accounts` to a file that names the \
         owner of every account, see deploy/hw-adapter-moex-asts-priv.accounts.example.toml",
    ))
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

    fn code_type(self) -> CodeType {
        match self {
            Self::Cash => CodeType::Money,
            Self::Position => CodeType::Securities,
        }
    }

    fn may_publish(self, account: &Account) -> bool {
        match (self, account.scope()) {
            (Self::Cash, Scope::Full | Scope::Limits) | (Self::Position, Scope::Full) => true,
            (Self::Position, Scope::Limits) => false,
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
    /// The account of the exchange, as it writes it.
    code: String,
    values: BTreeMap<KeyId, Option<i64>>,
    /// A value could not be read. Only a whole row, or a new load, makes it good again.
    broken: bool,
}

/// What is published under one path.
struct Place {
    instrument: InstrumentRef,
    rows: BTreeSet<RowId>,
}

/// What identifies a row: the number of its table and the key fields. Without key fields it is
/// the path, and which of the rows with that path it is in a full load.
type RowId = (usize, Vec<u8>);

fn id_without_key(index: usize, path: &str, count_before: usize) -> RowId {
    // No path has a `#`.
    (index, format!("{path}#{count_before}").into_bytes())
}

/// How many rows without a key each path has had so far in a full load.
type PathCounts = HashMap<String, usize, RandomState>;

pub(crate) struct HoldingsMapper {
    accounts: AccountMap,
    unknown: UnknownCodes,
    /// Rows of which nothing may be published. A change of one may lack its account.
    hidden: HashSet<RowId, RandomState>,
    /// Paths that lost a row to another account and must be published again.
    left: Vec<String>,
    /// Requests whose rows have come since the last load began.
    loaded: BTreeSet<usize>,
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
        let accounts = AccountMap::load_money_and_securities(&config.accounts)?;
        info!(
            "[private] the accounts file has {} codes",
            accounts.code_count()
        );
        let display = if config.log_full_codes {
            CodeDisplay::Full
        } else {
            CodeDisplay::Shortened
        };
        let sources = config
            .tables
            .iter()
            .map(|table| Source::new(table).with_context(|| format!("table {}", table.name)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            accounts,
            unknown: UnknownCodes::new(display),
            hidden: HashSet::with_hasher(RandomState::new()),
            left: Vec::new(),
            loaded: BTreeSet::new(),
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

    /// Remember what a row says. Returns which row it was, or `None` if nothing of it may be
    /// published. `counts` is there in a full load.
    fn on_row(
        &mut self,
        index: usize,
        row: &dyn Record,
        counts: Option<&mut PathCounts>,
        publisher: &mut Publisher,
    ) -> Result<Option<RowId>, BadValue> {
        let is_change = counts.is_none();
        let Some(id) = self.identify(index, row, counts, publisher)? else {
            return Ok(None);
        };
        let is_ambiguous = is_change && row.key().is_none() && self.has_twin(index, &id);
        let Some((source, holding)) = self.sources.get(index).zip(self.holdings.get_mut(&id))
        else {
            return Ok(Some(id));
        };
        if is_ambiguous {
            // Only loading the table again tells which rows there are now.
            holding.broken = true;
            let table = &source.table.name;
            self.report(format!(
                "{table}: a change fits several rows, because the table has no key fields; the \
                 holding is stale"
            ));
            return Ok(Some(id));
        }
        if holding.broken && !row.is_complete() {
            return Ok(Some(id));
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
        Ok(Some(id))
    }

    /// Whether the last full load had more rows of a table without key fields with this path.
    fn has_twin(&self, index: usize, id: &RowId) -> bool {
        let holding = self.holdings.get(id);
        holding.is_some_and(|holding| {
            let second = id_without_key(index, &holding.path, 1);
            self.holdings.contains_key(&second)
        })
    }

    /// The account of a row and its path. `None` if nothing of it may be published.
    fn place_of(
        &mut self,
        index: usize,
        row: &dyn Record,
    ) -> Result<Option<(String, String)>, BadValue> {
        let Some(source) = self.sources.get(index) else {
            return Err(bad("", "a row of an unknown table"));
        };
        let kind = source.table.kind;
        let code = account_code(row, &source.table.account)?;
        let Some(account) = self.accounts.find(kind.code_type(), &code) else {
            if let Some(shown) = self.unknown.record(kind.code_type(), &code) {
                let (table, count) = (&source.table.name, self.unknown.count());
                warn!(
                    "[private] {table}: account {shown} is not in the accounts file; nothing of \
                     it is published (unknown codes so far: {count})"
                );
            }
            return Ok(None);
        };
        if !kind.may_publish(account) {
            return Ok(None);
        }
        let path = source.path(account, row)?;
        Ok(Some((code, path)))
    }

    /// The account of a row, if the row says it. A change may lack it.
    fn code_in(&self, index: usize, row: &dyn Record) -> Option<String> {
        let source = self.sources.get(index)?;
        account_code(row, &source.table.account).ok()
    }

    /// Whether a known row still belongs to its account. If the key fields do not include the
    /// account, a row can go over to another one, whose owner must not get the old values.
    fn is_same_account(&mut self, index: usize, id: &RowId, row: &dyn Record) -> bool {
        let new = self.code_in(index, row);
        let Some(holding) = self.holdings.get_mut(id) else {
            return false;
        };
        if new.is_none_or(|code| code == holding.code) {
            return true;
        }
        if !row.is_complete() {
            // The rest of the row is missing, so load the table again.
            holding.broken = true;
            return true;
        }
        if let Some(old) = self.holdings.remove(id) {
            if let Some(place) = self.places.get_mut(&old.path) {
                place.rows.remove(id);
            }
            self.left.push(old.path);
        }
        false
    }

    /// Find the holding of a row, or make it. A change may lack the columns of the path, and
    /// then the key fields tell which row it is.
    fn identify(
        &mut self,
        index: usize,
        row: &dyn Record,
        counts: Option<&mut PathCounts>,
        publisher: &mut Publisher,
    ) -> Result<Option<RowId>, BadValue> {
        let key = row.key().map(|key| (index, key));
        if let Some(id) = &key {
            if self.is_same_account(index, id, row) {
                return Ok(key);
            }
            if self.hidden.contains(id) && self.code_in(index, row).is_none() {
                return Ok(None);
            }
        }
        let Some((code, path)) = self.place_of(index, row)? else {
            self.hidden.extend(key);
            return Ok(None);
        };
        let id = key.unwrap_or_else(|| {
            let count = counts.map(|counts| {
                let count = counts.entry(path.clone()).or_default();
                std::mem::replace(count, count.saturating_add(1))
            });
            id_without_key(index, &path, count.unwrap_or(0))
        });
        if !self.places.contains_key(&path) {
            let Some(instrument) = publisher.instrument(&path, InstrumentClass::Unknown) else {
                return Err(bad("", "a row does not make a valid path"));
            };
            let rows = BTreeSet::new();
            self.places.insert(path.clone(), Place { instrument, rows });
        }
        if let Some(place) = self.places.get_mut(&path) {
            place.rows.insert(id.clone());
        }
        self.holdings.entry(id.clone()).or_insert_with(|| Holding {
            path,
            code,
            values: BTreeMap::new(),
            broken: false,
        });
        Ok(Some(id))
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
        self.hidden.clear();
        self.left.clear();
        self.loaded.clear();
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
        // Without key fields, two rows with one path are two rows only if both came at once.
        let is_first = self.loaded.insert(request);
        let mut counts = (is_first || replaces).then(PathCounts::default);
        for row in rows.iter().filter(|row| !row.is_empty()) {
            match self.on_row(request, *row, counts.as_mut(), publisher) {
                Ok(None) => {}
                Ok(Some(id)) => {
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
        changed.append(&mut self.left.drain(..).collect());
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

    fn path(&self, account: &Account, row: &dyn Record) -> Result<String, BadValue> {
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
        match account.path(&format!("{prefix}_{item}_{settle}")) {
            Ok(path) => Ok(path.as_str().to_string()),
            Err(_) => Err(bad(&self.table.item, "does not make a valid path")),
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

/// An account as the exchange writes it, without the blanks that fill the column up.
fn account_code(row: &dyn Record, column: &str) -> Result<String, BadValue> {
    match row.value(column)? {
        Some(Value::Number(number)) if number.scale == 0 => Ok(number.mantissa.to_string()),
        _ => text(row, column)?
            .map(str::to_string)
            .ok_or_else(|| bad(column, "no value, but it says whose row it is")),
    }
}

/// A column as a part of a path. Characters that a path cannot have become `_`, and a plus
/// becomes `__`.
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
