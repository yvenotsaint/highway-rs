//! What the stream has told, and when it has to be given up.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{Row, State, Values};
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
}

impl Follow {
    pub(crate) fn new() -> Self {
        Self {
            since: Instant::now(),
            wrong_loads: BTreeMap::new(),
            missed: 0,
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

/// The last change of each position, and what the messages have said since the loads.
#[derive(Default)]
pub(crate) struct Changes {
    /// The time of change and the size of each open position.
    open: BTreeMap<Holding, (u64, Option<i64>)>,
    /// When the last message about a holding came.
    heard: BTreeMap<Holding, Instant>,
    /// Loads in a row that have shown an older change.
    older: BTreeMap<Holding, u32>,
}

fn size_of(values: &Values) -> Option<i64> {
    values.iter().find(|(key, _)| *key == KEY_POS_CURRENT)?.1
}

/// The rows of one message that may be used.
pub(crate) struct Sorted {
    pub(crate) rows: Vec<Row<Holding>>,
    /// Something is strange, so a load should come soon.
    pub(crate) is_doubtful: bool,
}

impl Changes {
    /// Two open rows of one holding cannot both be true, and an end that is not newer than the
    /// open position is the end of another one, as when a position turns around.
    pub(crate) fn sort(&mut self, rows: Vec<Row<Holding>>) -> Sorted {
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
            is_doubtful |= row.state == State::Unclear;
            open.insert(row.holding.clone(), row);
        }
        let mut kept = Vec::new();
        for row in ended {
            let newest = open.get(&row.holding).and_then(|open| open.mark);
            let known = self.open.get(&row.holding).map(|(mark, _)| *mark);
            if row.mark <= newest.max(known) {
                is_doubtful = true;
                continue;
            }
            self.open.remove(&row.holding);
            kept.push(row);
        }
        for row in open.into_values() {
            is_doubtful |= self.note_open(&row);
            kept.push(row);
        }
        let now = Instant::now();
        for row in &kept {
            if self.heard.len() < MOST_REMEMBERED || self.heard.contains_key(&row.holding) {
                self.heard.insert(row.holding.clone(), now);
            }
        }
        Sorted {
            rows: kept,
            is_doubtful,
        }
    }

    /// Returns whether the size differs from the one of the same change.
    fn note_open(&mut self, row: &Row<Holding>) -> bool {
        let (Holding::Contract { .. }, Some(mark)) = (&row.holding, row.mark) else {
            return false;
        };
        let size = match &row.state {
            State::Open(values) => size_of(values),
            State::Unclear | State::Closed => None,
        };
        let known = self.open.get(&row.holding).copied();
        if known.is_some_and(|(newest, _)| newest > mark) {
            return false;
        }
        if self.open.len() < MOST_REMEMBERED || known.is_some() {
            self.open.insert(row.holding.clone(), (mark, size));
        }
        known.is_some_and(|(newest, old)| {
            newest == mark && old.zip(size).is_some_and(|(a, b)| a != b)
        })
    }

    /// Take the rows of a load. Returns the positions that the loads have shown as older than
    /// the messages so often that nobody can say which is right.
    pub(crate) fn load(&mut self, rows: &[Row<Holding>]) -> BTreeSet<Holding> {
        let mut contradicted = BTreeSet::new();
        for row in rows {
            let known = self.open.get(&row.holding).map(|(mark, _)| *mark);
            if known
                .zip(row.mark)
                .is_none_or(|(newest, mark)| mark >= newest)
            {
                self.older.remove(&row.holding);
                self.note_open(row);
                continue;
            }
            let count = self.older.entry(row.holding.clone()).or_default();
            *count = count.saturating_add(1);
            if *count == OLDER_LOADS {
                contradicted.insert(row.holding.clone());
            }
        }
        contradicted
    }

    /// Whether a message about `holding` has come after `asked`.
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

    #[test]
    fn an_end_that_is_not_newer_than_the_open_position_is_not_used() {
        let mut changes = Changes::default();
        // A turn from long to short in one message, in both orders.
        for rows in [
            [row(5, None), row(5, Some(-1))],
            [row(5, Some(-1)), row(5, None)],
        ] {
            let sorted = changes.sort(rows.into());
            assert_eq!(sorted.rows, [row(5, Some(-1))]);
            assert!(sorted.is_doubtful);
        }
        assert!(changes.sort(vec![row(4, None)]).rows.is_empty());
        assert_eq!(changes.sort(vec![row(6, None)]).rows, [row(6, None)]);
    }

    #[test]
    fn two_open_rows_or_two_sizes_of_one_change_are_doubtful() {
        let mut changes = Changes::default();
        let sorted = changes.sort(vec![row(5, Some(1)), row(5, Some(2))]);
        assert_eq!(sorted.rows.len(), 1);
        assert_eq!(sorted.rows[0].state, State::Unclear);
        assert!(!changes.sort(vec![row(7, Some(1))]).is_doubtful);
        assert!(changes.sort(vec![row(7, Some(2))]).is_doubtful);
    }

    #[test]
    fn three_older_loads_in_a_row_are_a_contradiction() {
        let mut changes = Changes::default();
        changes.sort(vec![row(5, Some(1))]);
        assert!(changes.load(&[row(4, Some(1))]).is_empty());
        assert!(changes.load(&[row(5, Some(1))]).is_empty());
        for expected in [0, 0, 1, 0] {
            assert_eq!(changes.load(&[row(4, Some(1))]).len(), expected);
        }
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
