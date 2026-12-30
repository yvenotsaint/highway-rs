//! What the stream has told, and when it has to be given up.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{Row, State};
use hw_types::keys::KEY_POS_CURRENT;
use tokio::time::Instant;

use crate::holding::{Holding, Part};

/// So many loads in a row must differ from the stream. One can be a moment ahead of it.
const WRONG_LOADS: u32 = 2;
/// So many loads in a row may show an older change than the stream has shown.
const OLDER_LOADS: u32 = 3;
/// More than any account holds.
const MOST_REMEMBERED: usize = 20_000;

/// One connection that is ready.
pub(crate) struct Follow {
    since: Instant,
    /// Loads in a row of each part that differ.
    wrong_loads: BTreeMap<Part, u32>,
    /// Sizes that a load had and no message had told.
    missed: usize,
    /// Openings and closings that the last load of each part has found, and no message since.
    unheard: BTreeMap<Part, BTreeSet<Holding>>,
}

impl Follow {
    pub(crate) fn new() -> Self {
        Self {
            since: Instant::now(),
            wrong_loads: BTreeMap::new(),
            missed: 0,
            unheard: BTreeMap::new(),
        }
    }

    /// A load of `part` has found these openings and closings. Their messages may still come, so
    /// returns how many of those of the load before have none.
    pub(crate) fn found(&mut self, part: Part, changed: BTreeSet<Holding>) -> usize {
        let before = self.unheard.insert(part, changed);
        before.map_or(0, |unheard| unheard.len())
    }

    /// A message about `holding` has come.
    pub(crate) fn heard(&mut self, holding: &Holding) {
        for unheard in self.unheard.values_mut() {
            unheard.remove(holding);
        }
    }

    pub(crate) fn since(&self) -> Instant {
        self.since
    }

    pub(crate) fn missed(&self) -> usize {
        self.missed
    }

    /// A load of `part` that was asked for at that time had `sizes` other ones. Returns whether
    /// the stream must have lost something.
    pub(crate) fn compare(&mut self, part: Part, asked: Instant, sizes: usize) -> bool {
        if asked < self.since {
            return false;
        }
        self.missed = self.missed.saturating_add(sizes);
        let wrong = self.wrong_loads.entry(part).or_default();
        *wrong = if sizes > 0 {
            wrong.saturating_add(1)
        } else {
            0
        };
        *wrong >= WRONG_LOADS
    }
}

/// What the table has been given of a holding.
#[derive(Clone, Copy)]
struct Known {
    mark: u64,
    status: Status,
    size: Option<i64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Open,
    /// Open, but a value was not understood.
    Unclear,
    /// A row has said so. The table takes nothing with the same mark after that.
    Ended,
    /// Loads lack it.
    Gone,
}

impl Status {
    fn is_there(self) -> bool {
        matches!(self, Self::Open | Self::Unclear)
    }
}

/// The marks that the table has, and what the messages have said since the loads.
///
/// **The loads decide.** The table keeps what has the newer mark, so a load that stays older than
/// a message would never count again. After a few of them it gets a newer mark.
#[derive(Default)]
pub(crate) struct Changes {
    seen: BTreeMap<Holding, Known>,
    /// When the last message that was used about a holding came.
    heard: BTreeMap<Holding, Instant>,
    /// Loads in a row that are behind.
    older: BTreeMap<Holding, u32>,
    /// Holdings whose loads have been taken although they are behind, until a message comes.
    adopted: BTreeSet<Holding>,
}

fn size_of(row: &Row<Holding>) -> Option<i64> {
    let State::Open(values) = &row.state else {
        return None;
    };
    values.iter().find(|(key, _)| *key == KEY_POS_CURRENT)?.1
}

fn status_of(row: &Row<Holding>) -> Status {
    match row.state {
        State::Open(_) => Status::Open,
        State::Unclear => Status::Unclear,
        State::Closed => Status::Ended,
    }
}

/// The rows of one message that may be used.
pub(crate) struct Sorted {
    pub(crate) rows: Vec<Row<Holding>>,
    /// Something is strange, so a load should come soon.
    pub(crate) is_doubtful: bool,
}

/// What the rows of a load say against what is known.
#[derive(Default)]
pub(crate) struct Judged {
    /// Holdings whose loads have now been behind so often that they are taken.
    pub(crate) contradicted: BTreeSet<Holding>,
    /// Holdings whose row the table will not take.
    pub(crate) behind: BTreeSet<Holding>,
    /// Open holdings that were not known.
    pub(crate) opened: BTreeSet<Holding>,
    /// Holdings that the rows report as closed.
    pub(crate) closed: BTreeSet<Holding>,
}

impl Changes {
    /// Two open rows of one holding cannot both be true, and an end that is not newer than the
    /// open position is the end of another one, as when a position turns around.
    pub(crate) fn sort(&self, rows: Vec<Row<Holding>>) -> Sorted {
        let mut is_doubtful = false;
        let mut open: BTreeMap<Holding, Row<Holding>> = BTreeMap::new();
        let mut ended = Vec::new();
        for mut row in rows {
            if row.state == State::Closed {
                ended.push(row);
                continue;
            }
            if open.contains_key(&row.holding) {
                row.state = State::Unclear;
                row.mark = None;
            }
            is_doubtful |= row.state == State::Unclear || self.has_other_size(&row);
            open.insert(row.holding.clone(), row);
        }
        let mut kept = Vec::new();
        for row in ended {
            let newest = open.get(&row.holding).and_then(|open| open.mark);
            let known = self.seen.get(&row.holding);
            let known = known.filter(|known| known.status.is_there());
            if row.mark <= newest.max(known.map(|known| known.mark)) {
                is_doubtful = true;
                continue;
            }
            kept.push(row);
        }
        kept.extend(open.into_values());
        Sorted {
            rows: kept,
            is_doubtful,
        }
    }

    /// Whether the size differs from the one of the same change.
    fn has_other_size(&self, row: &Row<Holding>) -> bool {
        let known = self.seen.get(&row.holding);
        known.is_some_and(|known| {
            let sizes = known.size.zip(size_of(row));
            Some(known.mark) == row.mark && sizes.is_some_and(|(old, new)| old != new)
        })
    }

    /// Whether the table takes this row of a message. Only then it counts as heard.
    pub(crate) fn accept(&mut self, row: &Row<Holding>) -> bool {
        let is_news = row.mark.is_some() && !self.is_repeat(row);
        if let Some(mark) = row.mark {
            let is_ignored = self.seen.get(&row.holding).is_some_and(|known| {
                let is_ended = known.status == Status::Ended && row.state != State::Closed;
                mark < known.mark || (mark == known.mark && is_ended)
            });
            if is_ignored {
                return false;
            }
            self.record(row, mark);
        } else {
            self.unclear(&row.holding);
        }
        // The stream repeats itself every few seconds. Only news start the count again.
        if is_news {
            self.older.remove(&row.holding);
            self.adopted.remove(&row.holding);
        }
        if self.heard.len() < MOST_REMEMBERED || self.heard.contains_key(&row.holding) {
            self.heard.insert(row.holding.clone(), Instant::now());
        }
        true
    }

    /// Whether a message says nothing that is not known. About a coin and about the totals none
    /// can be told from a repeat: their messages have the time of sending, not of a change.
    fn is_repeat(&self, row: &Row<Holding>) -> bool {
        if !matches!(row.holding, Holding::Contract { .. }) {
            return true;
        }
        self.seen.get(&row.holding).is_some_and(|known| {
            Some(known.mark) == row.mark
                && known.status == status_of(row)
                && known.size == size_of(row)
        })
    }

    fn record(&mut self, row: &Row<Holding>, mark: u64) {
        if self.seen.len() < MOST_REMEMBERED || self.seen.contains_key(&row.holding) {
            let known = Known {
                mark,
                status: status_of(row),
                size: size_of(row),
            };
            self.seen.insert(row.holding.clone(), known);
        }
    }

    /// Look at the rows of a load that was asked for at `asked`, before the table gets them.
    /// Those that have to count although they are behind get a newer mark.
    pub(crate) fn load(&mut self, rows: &mut [Row<Holding>], asked: Instant) -> Judged {
        let mut judged = Judged::default();
        for row in rows {
            let Some(mark) = row.mark else {
                continue;
            };
            let known = self.seen.get(&row.holding).copied();
            let mark = match known {
                Some(known) => self.judge(row, mark, known, asked, &mut judged),
                None => Some(mark),
            };
            let Some(mark) = mark else {
                judged.behind.insert(row.holding.clone());
                continue;
            };
            row.mark = Some(mark);
            let was_there = known.is_some_and(|known| known.status.is_there());
            let is_there = status_of(row).is_there();
            if is_there && !was_there {
                judged.opened.insert(row.holding.clone());
            }
            if was_there && !is_there {
                judged.closed.insert(row.holding.clone());
            }
            self.record(row, mark);
        }
        judged
    }

    /// The mark with which the table gets the row of a load, or `None` if it will not take it.
    fn judge(
        &mut self,
        row: &Row<Holding>,
        mark: u64,
        known: Known,
        asked: Instant,
        judged: &mut Judged,
    ) -> Option<u64> {
        let is_reopening = known.status == Status::Ended && row.state != State::Closed;
        let is_behind = mark < known.mark || (mark == known.mark && is_reopening);
        // A load says nothing about what a message has told after it was asked for.
        let is_heard = self.is_heard_since(&row.holding, asked);
        if !is_behind {
            self.older.remove(&row.holding);
            if mark > known.mark {
                self.adopted.remove(&row.holding);
            }
            return (!is_heard || mark > known.mark).then_some(mark);
        }
        if is_heard {
            return None;
        }
        let newer = u64::from(is_reopening);
        if self.adopted.contains(&row.holding) {
            return Some(known.mark.saturating_add(newer));
        }
        let count = self.older.entry(row.holding.clone()).or_default();
        *count = count.saturating_add(1);
        if *count < OLDER_LOADS {
            return None;
        }
        self.older.remove(&row.holding);
        self.adopted.insert(row.holding.clone());
        judged.contradicted.insert(row.holding.clone());
        Some(known.mark.saturating_add(1))
    }

    /// A row without a mark has made it unclear.
    pub(crate) fn unclear(&mut self, holding: &Holding) {
        if let Some(known) = self.seen.get_mut(holding) {
            if known.status.is_there() {
                known.status = Status::Unclear;
            }
        }
    }

    /// The mark that the table has of an open holding whose values are understood.
    pub(crate) fn open_mark(&self, holding: &Holding) -> Option<u64> {
        let known = self.seen.get(holding)?;
        (known.status == Status::Open).then_some(known.mark)
    }

    /// The loads have shown that it is closed.
    pub(crate) fn gone(&mut self, holding: &Holding) {
        if let Some(known) = self.seen.get_mut(holding) {
            known.status = Status::Gone;
        }
    }

    /// Everything is loaded anew. The table keeps its marks, and there is no message any more that
    /// a load could be behind.
    pub(crate) fn restart(&mut self) {
        self.heard.clear();
        self.older.clear();
        self.adopted = self.seen.keys().cloned().collect();
    }

    /// Whether a message about `holding` has been used after `asked`.
    pub(crate) fn is_heard_since(&self, holding: &Holding, asked: Instant) -> bool {
        self.heard.get(holding).is_some_and(|at| *at > asked)
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::{Margin, Slot};

    use super::*;
    use crate::holding::Category;

    fn row(mark: u64, size: Option<i64>) -> Row<Holding> {
        Row {
            holding: Holding::Contract {
                category: Category::Usdt,
                symbol: "ACMEUSDT".into(),
                slot: Slot::Net,
                margin: Margin::Cross,
            },
            mark: Some(mark),
            state: size.map_or(State::Closed, |size| {
                State::Open(vec![(KEY_POS_CURRENT, Some(size))])
            }),
        }
    }

    fn accept(changes: &mut Changes, rows: Vec<Row<Holding>>) -> Sorted {
        let sorted = changes.sort(rows);
        sorted.rows.iter().for_each(|row| {
            changes.accept(row);
        });
        sorted
    }

    #[tokio::test]
    async fn an_end_that_is_not_newer_than_the_open_position_is_not_used() {
        let mut changes = Changes::default();
        // A turn from long to short in one message, in both orders.
        for rows in [
            [row(5, None), row(5, Some(-1))],
            [row(5, Some(-1)), row(5, None)],
        ] {
            let sorted = accept(&mut changes, rows.into());
            assert_eq!(sorted.rows, [row(5, Some(-1))]);
            assert!(sorted.is_doubtful);
        }
        assert!(changes.sort(vec![row(4, None)]).rows.is_empty());
        assert_eq!(changes.sort(vec![row(6, None)]).rows, [row(6, None)]);
    }

    #[tokio::test]
    async fn two_open_rows_or_two_sizes_of_one_change_are_doubtful() {
        let mut changes = Changes::default();
        let sorted = accept(&mut changes, vec![row(5, Some(1)), row(5, Some(2))]);
        assert_eq!(sorted.rows.len(), 1);
        assert_eq!(sorted.rows[0].state, State::Unclear);
        assert!(!accept(&mut changes, vec![row(7, Some(1))]).is_doubtful);
        assert!(accept(&mut changes, vec![row(7, Some(2))]).is_doubtful);
    }

    /// The mark with which the table gets a row of a load.
    fn load(changes: &mut Changes, mark: u64, size: Option<i64>) -> Option<u64> {
        let mut rows = [row(mark, size)];
        let judged = changes.load(&mut rows, Instant::now());
        judged.behind.is_empty().then(|| rows[0].mark.unwrap())
    }

    #[tokio::test(start_paused = true)]
    async fn the_third_load_that_is_behind_is_taken_and_so_are_the_next() {
        let mut changes = Changes::default();
        for (message, size) in [(5, Some(1)), (10, None), (20, Some(2))] {
            assert!(changes.accept(&row(message, size)));
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            assert_eq!(load(&mut changes, 1, Some(3)), None);
            assert_eq!(load(&mut changes, 1, Some(3)), None);
            assert_eq!(load(&mut changes, 1, Some(3)), Some(message + 1));
            assert_eq!(load(&mut changes, 1, Some(9)), Some(message + 1));
            // The loads have closed it, and show it again.
            assert_eq!(load(&mut changes, 1, None), Some(message + 1));
            assert_eq!(load(&mut changes, 1, Some(9)), Some(message + 2));
            assert!(!changes.accept(&row(message, Some(4))));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_load_that_was_asked_for_before_a_message_does_not_count() {
        let mut changes = Changes::default();
        let early = Instant::now();
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(changes.accept(&row(5, Some(1))));
        for _ in 0..5 {
            let judged = changes.load(&mut [row(4, Some(1))], early);
            assert!(judged.contradicted.is_empty());
        }
        // After a restart of the loads there is nothing to be behind.
        changes.restart();
        assert_eq!(load(&mut changes, 4, Some(1)), Some(5));
    }

    /// A row with only a debt would make the values look understood again.
    #[tokio::test]
    async fn a_holding_that_is_not_understood_has_no_mark_to_add_to() {
        let mut changes = Changes::default();
        let mut unclear = row(5, Some(1));
        assert!(changes.accept(&unclear));
        assert_eq!(changes.open_mark(&unclear.holding), Some(5));
        unclear.state = State::Unclear;
        for mark in [Some(6), None] {
            assert!(changes.accept(&row(5, Some(1))) || mark.is_none());
            unclear.mark = mark;
            assert!(changes.accept(&unclear));
            assert_eq!(changes.open_mark(&unclear.holding), None, "{mark:?}");
            assert!(changes.accept(&row(6, Some(1))));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_repeat_does_not_start_the_count_again() {
        let mut changes = Changes::default();
        for expected in [None, None, Some(6)] {
            assert!(changes.accept(&row(5, Some(1))));
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
            assert_eq!(load(&mut changes, 1, Some(9)), expected);
        }
    }

    /// An opening or closing is lost only if its message has not come by the next load.
    #[tokio::test]
    async fn a_change_without_a_message_counts_at_the_next_load() {
        let mut follow = Follow::new();
        let holding = row(1, None).holding;
        let found = || BTreeSet::from([holding.clone()]);
        assert_eq!(follow.found(Part::Trading, found()), 0);
        follow.heard(&holding);
        assert_eq!(follow.found(Part::Trading, found()), 0);
        assert_eq!(follow.found(Part::Funding, BTreeSet::new()), 0);
        assert_eq!(follow.found(Part::Trading, BTreeSet::new()), 1);
        assert_eq!(follow.found(Part::Trading, BTreeSet::new()), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn two_different_loads_in_a_row_prove_a_loss() {
        let early = Instant::now();
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let mut follow = Follow::new();
        let (part, other) = (Part::Trading, Part::Positions(Category::Usdt));
        assert!(!follow.compare(part, early, 1));
        for (sizes, is_lost) in [(1, false), (0, false), (1, false), (2, true)] {
            assert!(!follow.compare(other, Instant::now(), 0));
            assert_eq!(follow.compare(part, Instant::now(), sizes), is_lost);
        }
        assert_eq!(follow.missed(), 4);
    }
}
