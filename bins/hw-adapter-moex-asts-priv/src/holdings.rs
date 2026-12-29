#![forbid(unsafe_code)]

//! From rows with cash or positions to values under `PRIV.*`.

use std::collections::{BTreeMap, BTreeSet};

use ahash::RandomState;
use anyhow::{ensure, Context, Result};
use hashbrown::{HashMap, HashSet};
use hw_accounts::{AccountMap, CodeDisplay, UnknownCodes};
use hw_adapter_moex_asts::publisher::InstrumentRef;
use hw_adapter_moex_asts::record::bad;
use hw_adapter_moex_asts::{Absent, Mapper, Publisher, Record, Request};
use hw_mtesrl::BadValue;
use hw_types::keys::{KeyId, KEY_DUE_DATE};
use hw_types::{InstrumentClass, Names};
use log::{error, info, warn};

use crate::due;
use crate::tables::{account_code, day, Due, HoldingsConfig, Source, TradeDate, Values};

/// What a row says.
struct Holding {
    path: String,
    /// The account of the exchange, as it writes it.
    code: String,
    /// The currency or security, exactly.
    item: String,
    /// For an amount that is due.
    due: Option<Due>,
    values: Values,
    /// A value could not be read. Only a whole row, or a new load, makes it good again.
    broken: bool,
}

/// What is published under one path.
struct Place {
    shown: Shown,
    rows: BTreeSet<RowId>,
}

enum Shown {
    One(InstrumentRef),
    /// The amounts of one account and currency that are due: an instrument for every tag and
    /// type. The path of the place is that of the first tag.
    Due(BTreeMap<String, InstrumentRef>),
}

/// The day that the exchange calls today.
struct Today {
    source: TradeDate,
    date: Option<i64>,
    is_broken: bool,
}

/// What identifies a row: the number of its table and the key fields. Without key fields it is
/// the path, and which of the rows with that path it is in a full load.
type RowId = (usize, Vec<u8>);

fn id_without_key(index: usize, path: &str, due: Option<&Due>, count_before: usize) -> RowId {
    // No path has a `#`.
    let day = due.map(|due| format!("{}#{}", due.date, due.kind));
    let day = day.unwrap_or_default();
    (index, format!("{path}#{day}#{count_before}").into_bytes())
}

/// How many rows without a key each path and day has had so far in a full load.
type PathCounts = HashMap<(String, Option<Due>), usize, RandomState>;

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
    /// Its request comes after those of the sources.
    today: Option<Today>,
    requests: Vec<Request>,
    holdings: HashMap<RowId, Holding, RandomState>,
    /// The rows of every path.
    places: HashMap<String, Place, RandomState>,
    reported: HashSet<String, RandomState>,
    /// Since the last load began. Also amounts that are due and could not be published, because
    /// nobody knows which tags they would have.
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
        check_sums(&sources)?;
        let today = config.trade_date.clone().map(|source| Today {
            source,
            date: None,
            is_broken: false,
        });
        let mut requests: Vec<Request> = sources.iter().map(Source::request).collect();
        requests.extend(today.iter().map(|today| Request {
            table: today.source.table.clone(),
            columns: vec![today.source.column.clone()],
            ..Request::default()
        }));
        Ok(Self {
            accounts,
            unknown: UnknownCodes::new(display),
            hidden: HashSet::with_hasher(RandomState::new()),
            left: Vec::new(),
            loaded: BTreeSet::new(),
            requests,
            sources,
            today,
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
        let has_date = |column: &String| !matches!(row.value(column), Ok(None));
        let is_dated = source.table.date.as_ref().is_some_and(has_date);
        let due = if is_dated {
            source.due(row)
        } else {
            Ok(holding.due.clone())
        };
        match due.and_then(|due| Ok((due, source.read(row)?))) {
            Ok((due, values)) => {
                holding.broken = false;
                holding.due = due;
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
            let second = id_without_key(index, &holding.path, holding.due.as_ref(), 1);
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
        let (due, item) = match self.sources.get(index) {
            Some(source) => (source.due(row)?, source.exact_item(row)?),
            None => (None, String::new()),
        };
        let id = key.unwrap_or_else(|| {
            let count = counts.map(|counts| {
                let count = counts.entry((path.clone(), due.clone())).or_default();
                std::mem::replace(count, count.saturating_add(1))
            });
            id_without_key(index, &path, due.as_ref(), count.unwrap_or(0))
        });
        if !self.places.contains_key(&path) {
            let shown = if due.is_some() {
                Shown::Due(BTreeMap::new())
            } else {
                let instrument = publisher.instrument(&path, InstrumentClass::Unknown);
                Shown::One(instrument.ok_or_else(|| bad("", "a row does not make a valid path"))?)
            };
            let rows = BTreeSet::new();
            self.places.insert(path.clone(), Place { shown, rows });
        }
        if let Some(place) = self.places.get_mut(&path) {
            place.rows.insert(id.clone());
        }
        self.holdings.entry(id.clone()).or_insert_with(|| Holding {
            path,
            code,
            item,
            due,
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
        let instrument = match &place.shown {
            Shown::One(instrument) => *instrument,
            Shown::Due(_) => return self.publish_due(path, publisher),
        };
        if place.rows.is_empty() {
            publisher.delete(instrument);
            self.places.remove(path);
            return;
        }
        publisher.set_names(instrument, &self.names_of(&place.rows));
        let rows: Vec<&RowId> = place.rows.iter().collect();
        match self.add_up(&rows) {
            Ok(values) => {
                let pairs: Vec<(KeyId, Option<i64>)> = values.into_iter().collect();
                publisher.set(instrument, &pairs);
            }
            Err(problem) => {
                publisher.set_stale(instrument);
                self.report_if_new(problem);
            }
        }
    }

    /// Publish the amounts of one account and currency by day: `T0` is today, `T1` the next day
    /// that has an amount, and so on.
    fn publish_due(&mut self, path: &str, publisher: &mut Publisher) {
        let Some(place) = self.places.get(path) else {
            return;
        };
        let Shown::Due(before) = &place.shown else {
            return;
        };
        let before = before.clone();
        if place.rows.is_empty() {
            before.values().for_each(|old| publisher.delete(*old));
            self.places.remove(path);
            return;
        }
        let names = self.names_of(&place.rows);
        let today = self.today.as_ref().map(|today| today.date);
        let is_broken = |id: &RowId| self.holdings.get(id).is_none_or(|row| row.broken);
        let has_broken_row = place.rows.iter().any(is_broken);
        // Without today's date, or with a row that may be of any day, no tag is certain.
        if today == Some(None) || has_broken_row {
            before.values().for_each(|old| publisher.set_stale(*old));
            // The date can still come in this load.
            self.has_unknown_rows |= has_broken_row;
            return;
        }
        let day_of = |id: &RowId| self.holdings.get(id)?.due.clone();
        let days: Vec<(Due, RowId)> = place
            .rows
            .iter()
            .filter_map(|id| Some((day_of(id)?, id.clone())))
            .collect();
        let plan = due::plan(path, today.flatten(), &days);
        if plan.has_past {
            self.report(
                "amounts that were due before the trading date are not published".to_string(),
            );
        }
        let source = days.first().and_then(|(_, id)| self.sources.get(id.0));
        let none = source.map(Source::zeros).unwrap_or_default();
        let shown = self.publish_tags(plan.tags, &none, publisher);
        for instrument in shown.values() {
            publisher.set_names(*instrument, &names);
        }
        let gone = before.iter().filter(|(old, _)| !shown.contains_key(*old));
        gone.for_each(|(_, old)| publisher.delete(*old));
        if let Some(changed) = self.places.get_mut(path) {
            changed.shown = Shown::Due(shown);
        }
    }

    fn publish_tags(
        &mut self,
        tags: Vec<due::Tag<'_, RowId>>,
        none: &Values,
        publisher: &mut Publisher,
    ) -> BTreeMap<String, InstrumentRef> {
        let mut shown = BTreeMap::new();
        for tag in tags {
            let Some(instrument) = publisher.instrument(&tag.path, InstrumentClass::Unknown) else {
                self.has_unknown_rows = true;
                self.report("a type makes the path of an amount too long".to_string());
                continue;
            };
            shown.insert(tag.path, instrument);
            let values = if tag.rows.is_empty() {
                Ok(none.clone())
            } else {
                self.add_up(&tag.rows)
            };
            match values {
                Ok(mut values) => {
                    values.insert(KEY_DUE_DATE, Some(tag.date));
                    let pairs: Vec<(KeyId, Option<i64>)> = values.into_iter().collect();
                    publisher.set(instrument, &pairs);
                }
                Err(problem) => {
                    publisher.set_stale(instrument);
                    self.report_if_new(problem);
                }
            }
        }
        shown
    }

    /// What the exchange calls the rows of a path. Different codes can lead to the same path,
    /// and then no name is right for all of them.
    fn names_of(&self, ids: &BTreeSet<RowId>) -> Names {
        let mut names = ids.iter().filter_map(|id| {
            let source = self.sources.get(id.0)?;
            Some(source.names(&self.holdings.get(id)?.item))
        });
        let first = names.next().unwrap_or_default();
        if names.all(|other| other == first) {
            first
        } else {
            Names::default()
        }
    }

    /// The values of rows that belong together, or why they have none. The text is empty if
    /// that was already said.
    fn add_up(&self, ids: &[&RowId]) -> Result<Values, String> {
        let sources = || ids.iter().filter_map(|id| self.sources.get(id.0));
        let table = sources().next().map(|source| source.table.name.clone());
        let table = table.unwrap_or_default();
        if ids.len() > 1 && !sources().all(|source| source.table.sum) {
            return Err(format!(
                "{table}: several rows have the same path, which is stale; name more columns \
                 in settle or type, or set sum = true"
            ));
        }
        let rows = || ids.iter().filter_map(|id| self.holdings.get(*id));
        if rows().any(|holding| holding.broken) {
            return Err(String::new());
        }
        let Some(mut values) = total(rows()) else {
            return Err(format!("{table}: a sum does not fit; the holding is stale"));
        };
        if let Some(source) = sources().next() {
            source.add_net(&mut values);
            source.drop_unset_limit(&mut values);
            source.complete(&mut values);
        }
        Ok(values)
    }

    fn report_if_new(&mut self, problem: String) {
        if !problem.is_empty() {
            self.report(problem);
        }
    }

    /// The exchange says which day it is. Returns whether it is another one than before.
    fn on_today(&mut self, rows: &[&dyn Record]) -> bool {
        let Some(today) = &mut self.today else {
            return false;
        };
        let before = today.date;
        let rows = rows.iter().filter(|row| !row.is_empty());
        for row in rows {
            match day(*row, &today.source.column) {
                Ok(None) => {}
                Ok(Some(date)) => {
                    today.date = Some(date);
                    today.is_broken = false;
                }
                Err(_) => {
                    today.date = None;
                    today.is_broken = true;
                }
            }
        }
        let (now, table) = (today.date, today.source.table.clone());
        if now.is_none() {
            self.report(format!(
                "{table}: no trading date; all amounts that are due are stale"
            ));
        }
        now != before
    }
}

/// Rows of several tables can be added up under one path, which has only one number of
/// decimal places.
fn check_sums(sources: &[Source]) -> Result<()> {
    for source in sources.iter().filter(|source| source.table.sum) {
        let same = sources.iter().filter(|other| other.table.sum);
        let mut same = same.filter(|other| other.table.kind == source.table.kind);
        ensure!(
            same.all(|other| other.decimals == source.decimals),
            "tables of one kind with sum = true must have the same decimals"
        );
    }
    Ok(())
}

impl HoldingsMapper {
    /// Whether something could not be published that may belong to any account.
    fn lacks_something(&self) -> bool {
        let today = self.today.as_ref();
        self.has_unknown_rows || today.is_some_and(|today| today.date.is_none())
    }
}

impl Mapper for HoldingsMapper {
    fn requests(&self) -> &[Request] {
        &self.requests
    }

    fn absent(&self) -> Absent {
        // With an unknown row in between, a holding that seems to be gone may be that row.
        if self.lacks_something() {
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
        if let Some(today) = &mut self.today {
            today.date = None;
            today.is_broken = false;
        }
    }

    fn apply(
        &mut self,
        request: usize,
        rows: &[&dyn Record],
        replaces: bool,
        publisher: &mut Publisher,
    ) {
        publisher.set_unknown_codes(self.unknown.count());
        if request == self.sources.len() {
            if self.on_today(rows) {
                let is_due = |place: &Place| matches!(place.shown, Shown::Due(_));
                let due = self.places.iter().filter(|(_, place)| is_due(place));
                let paths: BTreeSet<String> = due.map(|(path, _)| path.clone()).collect();
                paths.iter().for_each(|path| self.publish(path, publisher));
            }
            publisher.set_unsure(self.lacks_something());
            return;
        }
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
        publisher.set_unsure(self.lacks_something());
        publisher.set_unknown_codes(self.unknown.count());
    }

    fn damaged(&self) -> Vec<usize> {
        let broken = self.holdings.iter().filter(|(_, holding)| holding.broken);
        let mut requests: BTreeSet<usize> = broken.map(|((request, _), _)| *request).collect();
        if self.today.as_ref().is_some_and(|today| today.is_broken) {
            requests.insert(self.sources.len());
        }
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

/// The values of all rows together. `None` if a sum does not fit.
fn total<'a>(rows: impl Iterator<Item = &'a Holding>) -> Option<Values> {
    let mut total = Values::new();
    for (key, value) in rows.flat_map(|row| &row.values) {
        let sum = total.entry(*key).or_default();
        *sum = match (*sum, *value) {
            (Some(sum), Some(value)) => Some(sum.checked_add(value)?),
            (sum, value) => sum.or(value),
        };
    }
    Some(total)
}
