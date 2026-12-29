//! What an account holds, and what of it is published.
//!
//! An adapter gives every row that the exchange sends to [`Table::update`], and every whole
//! answer to [`Table::load`]. The table decides what is newer, what is gone, and what nobody
//! can know. **A holding is closed only by a message that says so, or by repeated whole loads
//! that lack it. In every other case of doubt it is stale and keeps its old values.**

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::Duration;

use hw_accounts::{Account, Scope};
use hw_publisher::{Absent, InstrumentRef, Publisher};
use hw_types::complete_load;
use hw_types::keys::{KEY_CASH_CURRENT, KEY_POS_CURRENT};
use hw_types::{InstrumentClass, KeyId, Names};
use log::{info, warn};
use tokio::time::Instant;

/// Holdings of one account, also closed ones. The largest exchange lists some thousand.
const MAX_HOLDINGS: usize = 20_000;
/// Different problems in the log.
const MAX_REPORTS: usize = 1_000;

/// All values of a holding, with its decimal places. `None` for a key that the exchange gives
/// no value for.
pub type Values = Vec<(KeyId, Option<i64>)>;

/// The kinds of holdings that `hw-core` closes separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    /// `POS_*`
    Position,
    /// `CASH_*`
    Cash,
    /// `LIMIT_*`
    Limit,
}

impl Kind {
    fn bit(self) -> u64 {
        match self {
            Self::Position => complete_load::POSITIONS,
            Self::Cash => complete_load::CASH,
            Self::Limit => complete_load::LIMITS,
        }
    }
}

/// Holdings that one answer of the exchange lists, such as those of one wallet.
pub trait Part: Copy + Ord + Debug {
    /// What it lists.
    fn kind(self) -> Kind;
    /// How many whole loads in a row must lack a holding before it is closed, and must show the
    /// same holdings before they count as all of them. 1 only if an answer is of one moment and
    /// never older than the messages before it.
    fn looks(self) -> u32;
    /// After so long without good news the holdings are stale.
    fn longest_silence(self) -> Duration;
}

/// Something with a path of its own.
pub trait Holding: Clone + Ord {
    /// The parts of an account at this exchange.
    type Part: Part;
    /// Where it is listed.
    fn part(&self) -> Self::Part;
    /// The last part of its path. `POS_`, `CASH_` or `LIMIT_` must fit the kind of the part.
    fn item(&self) -> String;
    /// What the exchange calls it.
    fn names(&self) -> Names;
}

/// What a row says about a holding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    /// It is there, also with a size of 0 while something else is left.
    Open(Values),
    /// It is there, but a value of it was not understood.
    Unclear,
    /// The exchange says that it is closed.
    Closed,
}

/// One row of the exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row<H> {
    /// Which holding.
    pub holding: H,
    /// Grows with every change of the holding: a sequence number, or the exchange's time of the
    /// change. `None` if it cannot be read; the holding is stale then.
    pub mark: Option<u64>,
    /// What it says.
    pub state: State,
}

/// An answer or a set of messages that lists a part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Load<H> {
    /// When it was asked for, or when its first message came. It says nothing about changes
    /// that came after that.
    pub asked: Instant,
    /// What it lists.
    pub rows: Vec<Row<H>>,
    /// Whether these are certainly all rows. A failed request is no load at all.
    pub is_whole: bool,
}

/// What a load has changed that no message had told before. An adapter that also gets messages
/// has lost some then. Without messages this is how every change arrives.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Corrections {
    /// Holdings that had another size.
    pub sizes: usize,
    /// Holdings that were gone.
    pub closed: usize,
    /// Holdings that were closed because loads lacked them, and that are there after all, without
    /// any change since.
    pub reopened: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClosedBy {
    Message,
    Absence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Body {
    /// `None` if the values are not understood.
    Open(Option<Values>),
    Closed(ClosedBy),
}

/// What is known of a holding. A closed one stays, so that a late row cannot bring it back.
struct Entry {
    mark: u64,
    /// When the exchange last told a change.
    told: Instant,
    /// Whole loads in a row that lack it.
    missed: u32,
    /// Nobody knows whether the values are still true.
    is_doubtful: bool,
    body: Body,
}

/// Where a row came from.
#[derive(Clone, Copy)]
enum Origin {
    Message,
    Load { asked: Instant },
}

impl Entry {
    /// Take a row that was `told` at that time. `None` if it is older than what is known.
    fn take(
        &mut self,
        mark: Option<u64>,
        told: Instant,
        body: Body,
        origin: Origin,
    ) -> Option<Corrections> {
        self.missed = 0;
        let mark = mark.unwrap_or(self.mark);
        if mark < self.mark {
            return None;
        }
        self.is_doubtful = false;
        let is_unclear = body == Body::Open(None);
        if !is_unclear && !self.can_take(mark, origin) {
            // It says the same, so what is known is still true.
            return Some(Corrections::default());
        }
        let corrections = self.corrections(mark, &body, origin);
        self.mark = mark;
        self.told = self.told.max(told);
        self.body = body;
        Some(corrections)
    }

    /// Whether a row with this mark says more than what is known.
    fn can_take(&self, mark: u64, origin: Origin) -> bool {
        if mark != self.mark {
            return mark > self.mark;
        }
        match (&self.body, origin) {
            (Body::Open(None) | Body::Closed(ClosedBy::Absence), _) => true,
            (Body::Closed(ClosedBy::Message), _) => false,
            (Body::Open(Some(_)), Origin::Message) => true,
            // Prices and profits change without a mark. An answer to an older question can
            // have older ones.
            (Body::Open(Some(_)), Origin::Load { asked }) => asked >= self.told,
        }
    }

    fn is_open(&self) -> bool {
        matches!(self.body, Body::Open(_))
    }

    fn size(&self) -> Option<i64> {
        let Body::Open(Some(values)) = &self.body else {
            return None;
        };
        size_in(values)
    }

    /// What a load says that no message has told.
    fn corrections(&self, mark: u64, body: &Body, origin: Origin) -> Corrections {
        let Origin::Load { .. } = origin else {
            return Corrections::default();
        };
        // With a newer mark it was opened again.
        let was_absent = mark == self.mark && self.body == Body::Closed(ClosedBy::Absence);
        let new_size = match body {
            Body::Open(Some(values)) => size_in(values),
            Body::Open(None) | Body::Closed(_) => None,
        };
        let sizes = self.size().zip(new_size);
        Corrections {
            sizes: usize::from(sizes.is_some_and(|(old, new)| old != new)),
            closed: 0,
            reopened: usize::from(was_absent && matches!(body, Body::Open(_))),
        }
    }
}

fn size_in(values: &Values) -> Option<i64> {
    let is_size = |key: KeyId| key == KEY_POS_CURRENT || key == KEY_CASH_CURRENT;
    values.iter().find(|(key, _)| is_size(*key))?.1
}

/// How far a part is loaded.
struct Progress<H> {
    heard: Instant,
    is_silent: bool,
    /// The holdings of the last whole load, and how many in a row had the same.
    listed: BTreeSet<H>,
    repeats: u32,
    /// Whether the last load was whole. `None` before the first.
    was_whole: Option<bool>,
    /// Whether everything that it lists is known.
    is_complete: bool,
}

impl<H> Progress<H> {
    fn new() -> Self {
        Self {
            heard: Instant::now(),
            is_silent: false,
            listed: BTreeSet::new(),
            repeats: 0,
            was_whole: None,
            is_complete: false,
        }
    }
}

/// One path, and the holdings that want it.
struct Place<H> {
    /// `None` before it was published.
    instrument: Option<InstrumentRef>,
    /// Whether `hw-core` was told that it is gone. Each time would send all values again.
    is_deleted: bool,
    holders: BTreeSet<H>,
}

/// The holdings of one login.
pub struct Table<H: Holding> {
    /// The name of the login, for the log.
    login: String,
    account: Account,
    out: Publisher,
    entries: BTreeMap<H, Entry>,
    places: BTreeMap<String, Place<H>>,
    parts: BTreeMap<H::Part, Progress<H>>,
    /// The kinds that `hw-core` was told to be complete, once the load has ended.
    announced: Option<u64>,
    /// Whether something had no room or no valid path.
    has_unplaced: bool,
    reported: BTreeSet<String>,
}

impl<H: Holding> Table<H> {
    /// For the account that [`Directory::claim`](crate::Directory::claim) gave. `parts` are
    /// those that the adapter loads. If the account may show no positions, their parts are
    /// left out, and rows of them ignored.
    #[must_use]
    pub fn new(login: &str, account: &Account, out: Publisher, parts: &[H::Part]) -> Self {
        let is_shown =
            |part: &&H::Part| account.scope() == Scope::Full || part.kind() != Kind::Position;
        let shown = parts.iter().filter(is_shown);
        Self {
            login: login.to_string(),
            account: account.clone(),
            out,
            entries: BTreeMap::new(),
            places: BTreeMap::new(),
            parts: shown.map(|part| (*part, Progress::new())).collect(),
            announced: None,
            has_unplaced: false,
            reported: BTreeSet::new(),
        }
    }

    /// Everything is loaded from the start: at the beginning, and after [`Table::lose`]. Until a
    /// row comes, all holdings are stale.
    pub fn begin(&mut self) {
        self.doubt_all();
        self.out.begin_load();
    }

    /// The exchange can no longer be reached, or the key is refused. All holdings are stale.
    pub fn lose(&mut self) {
        self.doubt_all();
        self.out.lost();
    }

    fn doubt_all(&mut self) {
        self.announced = None;
        self.parts
            .values_mut()
            .for_each(|part| *part = Progress::new());
        for entry in self.entries.values_mut() {
            entry.is_doubtful = true;
            entry.missed = 0;
        }
    }

    /// Take a row of a message.
    pub fn update(&mut self, row: Row<H>) {
        let holding = row.holding.clone();
        if self.take(row, Origin::Message).is_some() {
            self.publish(&holding.item());
        }
    }

    /// Take a load of `part`. It is good news for the part, whether it is whole or not.
    pub fn load(&mut self, part: H::Part, load: Load<H>) -> Corrections {
        let mut corrections = Corrections::default();
        if !self.parts.contains_key(&part) {
            return corrections;
        }
        let (rows, is_whole) = self.checked(part, load.rows, load.is_whole);
        let asked = load.asked;
        let mut listed = BTreeSet::new();
        for row in rows {
            let holding = row.holding.clone();
            if let Some(correction) = self.take(row, Origin::Load { asked }) {
                corrections.sizes = corrections.sizes.saturating_add(correction.sizes);
                corrections.reopened = corrections.reopened.saturating_add(correction.reopened);
            }
            listed.insert(holding);
        }
        corrections.closed = self.miss(part, &listed, is_whole, asked);
        self.note_progress(part, listed, is_whole);
        self.publish_part(part);
        self.settle();
        corrections
    }

    /// Good news without rows, such as a message that nothing has changed.
    pub fn hear(&mut self, part: H::Part) {
        if let Some(progress) = self.parts.get_mut(&part) {
            progress.heard = Instant::now();
            progress.is_silent = false;
        }
    }

    /// Make the holdings of `part` stale if there was no good news for too long. `stretch` is
    /// that of its [`Schedule`](crate::Schedule). Returns whether it has just become silent.
    pub fn check_silence(&mut self, part: H::Part, stretch: u32) -> bool {
        let limit = part.longest_silence().saturating_mul(stretch.max(1));
        let Some(progress) = self.parts.get_mut(&part) else {
            return false;
        };
        if progress.is_silent || progress.heard.elapsed() < limit {
            return false;
        }
        progress.is_silent = true;
        warn!("[{}] no news of {part:?}; it is stale", self.login);
        for (_, entry) in self.entries.iter_mut().filter(|(h, _)| h.part() == part) {
            entry.is_doubtful = true;
        }
        self.publish_part(part);
        true
    }

    /// The holdings of `part` that are not closed and not `listed`, for example by a stream.
    #[must_use]
    pub fn missing(&self, part: H::Part, listed: &BTreeSet<H>) -> BTreeSet<H> {
        let open = self.entries.iter().filter(|(_, entry)| entry.is_open());
        let of_part = open.map(|(h, _)| h).filter(|h| h.part() == part);
        of_part.filter(|h| !listed.contains(*h)).cloned().collect()
    }

    /// Nobody can say whether `holding` is still true, although there is news of its part. It is
    /// stale until a row of it comes.
    pub fn doubt(&mut self, holding: &H) {
        let entry = self.entries.get_mut(holding);
        let Some(entry) = entry.filter(|entry| entry.is_open() && !entry.is_doubtful) else {
            return;
        };
        entry.is_doubtful = true;
        self.publish(&holding.item());
    }

    /// Whether the last load of `part` lacked a holding, and only another one can tell whether it
    /// is closed.
    #[must_use]
    pub fn is_in_doubt(&self, part: H::Part) -> bool {
        let mut of_part = self.entries.iter().filter(|(h, _)| h.part() == part);
        of_part.any(|(_, entry)| entry.is_open() && entry.missed > 0)
    }

    /// Whether everything has been loaded, as far as the exchange's answers allow it.
    #[must_use]
    pub fn is_loaded(&self) -> bool {
        self.announced.is_some()
    }

    /// See [`Publisher::set_unknown_codes`].
    pub fn set_unknown_codes(&mut self, count: usize) {
        self.out.set_unknown_codes(count);
    }

    /// Send everything to `hw-core`. See [`Publisher::service`]: at least once per second. It
    /// can wait a moment for room.
    pub fn service(&mut self) -> bool {
        self.out.service()
    }

    /// See [`Publisher::ring_user`].
    #[must_use]
    pub fn ring_user(&self) -> Option<u32> {
        self.out.ring_user()
    }

    /// Log a problem once. The text must have no amount and nothing secret.
    pub fn report(&mut self, problem: String) {
        if self.reported.len() < MAX_REPORTS && !self.reported.contains(&problem) {
            warn!("[{}] {problem}", self.login);
            self.reported.insert(problem);
        }
    }

    /// The rows of a load, without contradictions, and whether they are all.
    fn checked(&mut self, part: H::Part, rows: Vec<Row<H>>, is_whole: bool) -> (Vec<Row<H>>, bool) {
        let mut by_holding: BTreeMap<H, Row<H>> = BTreeMap::new();
        let is_foreign = rows.iter().any(|row| row.holding.part() != part);
        let mut repeated = false;
        for mut row in rows.into_iter().filter(|row| row.holding.part() == part) {
            if by_holding.contains_key(&row.holding) {
                repeated = true;
                row.state = State::Unclear;
                row.mark = None;
            }
            by_holding.insert(row.holding.clone(), row);
        }
        if repeated {
            self.report(format!("{part:?}: a holding is listed twice; it is stale"));
        }
        if is_foreign {
            self.report(format!("{part:?}: a row of another part"));
        }
        (by_holding.into_values().collect(), is_whole && !is_foreign)
    }

    /// Remember a row if it says more than what is known. `None` if nothing has changed.
    fn take(&mut self, row: Row<H>, origin: Origin) -> Option<Corrections> {
        let Row {
            holding,
            mark,
            state,
        } = row;
        if !self.parts.contains_key(&holding.part()) || !self.has_place(&holding) {
            return None;
        }
        let body = match (state, mark) {
            (State::Unclear, _) | (_, None) => Body::Open(None),
            (State::Open(values), Some(_)) => Body::Open(Some(values)),
            (State::Closed, Some(_)) => Body::Closed(ClosedBy::Message),
        };
        let told = match origin {
            Origin::Message => Instant::now(),
            Origin::Load { asked } => asked,
        };
        let Some(entry) = self.entries.get_mut(&holding) else {
            let entry = Entry {
                mark: mark.unwrap_or(0),
                told,
                missed: 0,
                is_doubtful: false,
                body,
            };
            self.entries.insert(holding, entry);
            return Some(Corrections::default());
        };
        let is_contradiction = matches!(origin, Origin::Load { .. })
            && mark.is_some_and(|mark| mark < entry.mark)
            && told > entry.told;
        let corrections = entry.take(mark, told, body, origin);
        let item = holding.item();
        if is_contradiction {
            self.report(format!(
                "{item}: a load is older than the messages before it"
            ));
        }
        if corrections.is_some_and(|corrections| corrections.reopened > 0) {
            self.report(format!(
                "{item} was closed because loads lacked it, but is there"
            ));
        }
        corrections
    }

    /// Make room for a holding and its path.
    fn has_place(&mut self, holding: &H) -> bool {
        if self.entries.contains_key(holding) {
            return true;
        }
        if self.entries.len() >= MAX_HOLDINGS {
            self.report("there are too many holdings; some are missing".to_string());
            self.has_unplaced = true;
            return false;
        }
        let item = holding.item();
        let place = self.places.entry(item).or_insert_with(|| Place {
            instrument: None,
            is_deleted: false,
            holders: BTreeSet::new(),
        });
        place.holders.insert(holding.clone());
        true
    }

    /// Count the loads that lack a holding of `part`. Returns how many are closed now.
    fn miss(
        &mut self,
        part: H::Part,
        listed: &BTreeSet<H>,
        is_whole: bool,
        asked: Instant,
    ) -> usize {
        let mut closed: usize = 0;
        for (holding, entry) in &mut self.entries {
            let is_missing = holding.part() == part && !listed.contains(holding);
            if !is_missing || !entry.is_open() || entry.told > asked {
                continue;
            }
            if !is_whole {
                // One of the rows that were not understood could be this one.
                entry.is_doubtful = true;
                continue;
            }
            entry.missed = entry.missed.saturating_add(1);
            if entry.missed >= part.looks() {
                entry.body = Body::Closed(ClosedBy::Absence);
                closed = closed.saturating_add(1);
            }
        }
        closed
    }

    fn note_progress(&mut self, part: H::Part, listed: BTreeSet<H>, is_whole: bool) {
        self.hear(part);
        let of_part = self.entries.iter().filter(|(h, _)| h.part() == part);
        let mut open = of_part.filter(|(_, entry)| entry.is_open());
        let is_consistent = open.all(|(holding, _)| listed.contains(holding));
        let Some(progress) = self.parts.get_mut(&part) else {
            return;
        };
        progress.was_whole = Some(is_whole);
        if !is_whole {
            progress.repeats = 0;
            return;
        }
        progress.repeats = if progress.repeats > 0 && progress.listed == listed {
            progress.repeats.saturating_add(1)
        } else {
            1
        };
        progress.listed = listed;
        progress.is_complete |= is_consistent && progress.repeats >= part.looks();
    }

    /// End the first load as soon as every part is known as well as it can be. If a part becomes
    /// complete later, `hw-core` hears of it then.
    fn settle(&mut self) {
        let has_gap = self
            .parts
            .values()
            .any(|part| part.was_whole == Some(false));
        self.out.set_unsure(has_gap || self.has_unplaced);
        let is_settled = |part: &Progress<H>| part.is_complete || part.was_whole == Some(false);
        if self.announced.is_none() && !self.parts.values().all(is_settled) {
            return;
        }
        let complete = self.complete_kinds();
        if self.announced == Some(complete) {
            return;
        }
        if self.announced.is_none() {
            info!("[{}] loaded", self.login);
            // `end_load` deletes what was not mentioned since `begin_load`.
            let items: Vec<String> = self.places.keys().cloned().collect();
            items.iter().for_each(|item| self.publish(item));
        }
        self.announced = Some(complete);
        self.out.end_load(Absent::AreDeleted { complete });
    }

    /// The kinds of which every part is complete.
    fn complete_kinds(&self) -> u64 {
        // Without room for a holding, it would look as if it were gone.
        let is_whole = |progress: &Progress<H>| progress.is_complete && !self.has_unplaced;
        let (mut present, mut with_gap) = (0, 0);
        for (part, progress) in &self.parts {
            present |= part.kind().bit();
            if !is_whole(progress) {
                with_gap |= part.kind().bit();
            }
        }
        present & !with_gap
    }

    fn publish_part(&mut self, part: H::Part) {
        let of_part = self.entries.keys().filter(|h| h.part() == part);
        let items: BTreeSet<String> = of_part.map(Holding::item).collect();
        items.iter().for_each(|item| self.publish(item));
    }

    /// Publish what is known about a path.
    fn publish(&mut self, item: &str) {
        let Some(place) = self.places.get_mut(item) else {
            return;
        };
        let entries = &self.entries;
        let entry_of = |holding: &H| entries.get(holding).filter(|entry| entry.is_open());
        let mut open = place.holders.iter().filter_map(|h| Some((h, entry_of(h)?)));
        let (first, second) = (open.next(), open.next());
        let Some((holding, entry)) = first else {
            // One that was never published needs no end.
            if let Some(instrument) = place.instrument.filter(|_| !place.is_deleted) {
                place.is_deleted = true;
                self.out.delete(instrument);
            }
            return;
        };
        place.is_deleted = false;
        if place.instrument.is_none() {
            let path = self.account.path(item).ok();
            let class = InstrumentClass::Unknown;
            place.instrument = path.and_then(|path| self.out.instrument(path.as_str(), class));
        }
        let Some(instrument) = place.instrument else {
            self.has_unplaced = true;
            self.report(format!("{item} cannot be published"));
            return;
        };
        if second.is_some() {
            // Whose values it has now, nobody could tell.
            self.out.set_stale(instrument);
            self.report(format!("several holdings are {item}; it is stale"));
            return;
        }
        self.out.set_names(instrument, &holding.names());
        match &entry.body {
            Body::Open(Some(values)) if !entry.is_doubtful => self.out.set(instrument, values),
            Body::Open(_) | Body::Closed(_) => self.out.set_stale(instrument),
        }
    }
}

#[cfg(test)]
mod tests;
