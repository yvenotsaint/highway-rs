//! What a session remembers of the holdings beyond what the table does, and what it adds to a
//! load or takes from it for that reason.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{Row, State, Table};
use tokio::time::Instant;

use crate::holding::{Holding, Part};
use crate::rows::{options, spot, Listed};

/// So many loads in a row that contradict a message of the stream win over it.
const CONTRADICTIONS: u32 = 3;
/// So many whole answers without an option that has expired close it.
const LAPSES: u32 = 2;
/// Holdings that a stream has told of. Binance lists far fewer coins.
const MAX_TOLD: usize = 5_000;

/// What the stream has said last about a holding.
struct Told {
    at: Instant,
    mark: u64,
    state: State,
    /// Loads in a row since then that say otherwise.
    against: u32,
}

#[derive(Default)]
pub(super) struct Memory {
    told: BTreeMap<Holding, Told>,
    /// Expired options that the answers no longer list, and how many in a row.
    lapsed: BTreeMap<Holding, u32>,
    /// Whether the spot wallet has ever listed the coin that stands for its cash.
    has_seen_cash: bool,
}

impl Memory {
    /// The stream has sent these rows.
    pub(super) fn heard(&mut self, rows: &[Row<Holding>]) {
        self.has_seen_cash |= rows.iter().any(|row| spot::is_cash(&row.holding));
        let at = Instant::now();
        for row in rows {
            let Some(mark) = row.mark else {
                continue;
            };
            if self.told.len() >= MAX_TOLD && !self.told.contains_key(&row.holding) {
                continue;
            }
            let told = Told {
                at,
                mark,
                state: row.state.clone(),
                against: 0,
            };
            self.told.insert(row.holding.clone(), told);
        }
    }

    /// Make a load ready for the table, whose rows all have the mark `mark` unless they have
    /// their own. Returns whether it has won over the stream.
    pub(super) fn prepare(
        &mut self,
        table: &Table<Holding>,
        listed: &mut Listed,
        asked: Instant,
        mark: u64,
    ) -> bool {
        self.fill_cash(listed);
        keep_unproven(table, listed, mark);
        self.lapse(table, listed, mark);
        self.overrule(listed, asked)
    }

    /// The zero that stands for the cash of an empty account is only for one in which the coin
    /// was never seen. One that goes missing is stale like any other.
    fn fill_cash(&mut self, listed: &mut Listed) {
        if listed.part != Part::Spot {
            return;
        }
        let is_cash = |row: &Row<Holding>| spot::is_cash(&row.holding);
        if listed.is_cash_filled {
            listed
                .rows
                .retain(|row| !self.has_seen_cash || !is_cash(row));
        } else {
            self.has_seen_cash |= listed.rows.iter().any(is_cash);
        }
    }

    /// An option that has expired and that two answers lack is gone.
    fn lapse(&mut self, table: &Table<Holding>, listed: &mut Listed, mark: u64) {
        let Some(now_ms) = listed.lapses_at else {
            return;
        };
        let named: BTreeSet<Holding> = listed.rows.iter().map(|row| row.holding.clone()).collect();
        self.lapsed.retain(|holding, _| !named.contains(holding));
        for holding in table.missing(listed.part, &named) {
            if !options::has_expired(&holding, now_ms) {
                continue;
            }
            let lapses = self.lapsed.entry(holding.clone()).or_default();
            *lapses = lapses.saturating_add(1);
            if *lapses < LAPSES {
                continue;
            }
            self.lapsed.remove(&holding);
            listed.rows.push(Row {
                holding,
                mark: Some(mark),
                state: State::Closed,
            });
        }
    }

    /// A row may not stay stale or closed for ever because a message had a later time than
    /// every list: after enough contradictions the load is taken as newer.
    fn overrule(&mut self, listed: &mut Listed, asked: Instant) -> bool {
        let mut is_overruled = false;
        for row in &mut listed.rows {
            let Some(told) = self.told.get_mut(&row.holding) else {
                continue;
            };
            if row.mark >= Some(told.mark) {
                self.told.remove(&row.holding);
                continue;
            }
            if row.state == told.state {
                told.against = 0;
                continue;
            }
            if asked <= told.at {
                continue;
            }
            told.against = told.against.saturating_add(1);
            if told.against >= CONTRADICTIONS {
                row.mark = Some(told.mark.saturating_add(1));
                self.told.remove(&row.holding);
                is_overruled = true;
            }
        }
        is_overruled
    }
}

/// Keep what the answer lacks and proves nothing about, as holdings that nobody knows.
fn keep_unproven(table: &Table<Holding>, listed: &mut Listed, mark: u64) {
    let named: BTreeSet<Holding> = listed.rows.iter().map(|row| row.holding.clone()).collect();
    let missing = table.missing(listed.part, &named);
    let kept = missing
        .into_iter()
        .filter(|holding| listed.unproven.keeps(holding));
    for holding in kept {
        let item = hw_crypto_priv::Holding::item(&holding);
        listed.notes.push(format!(
            "{item} is missing, which proves nothing; it is stale"
        ));
        listed.rows.push(Row {
            holding,
            mark: Some(mark),
            state: State::Unclear,
        });
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::holding::Part;

    /// A message with a later time than every list: only the third list that contradicts it
    /// wins, not the first.
    #[test]
    fn a_message_is_overruled_after_three_contradictions() {
        let row = |mark, state| Row {
            holding: Holding::Coin {
                part: Part::Spot,
                coin: "BTC".to_string(),
            },
            mark: Some(mark),
            state,
        };
        let mut memory = Memory::default();
        memory.heard(&[row(9, State::Open(Vec::new()))]);
        let asked = Instant::now() + Duration::from_secs(1);
        let mut overruled = Vec::new();
        for _ in 0..3 {
            let mut listed = Listed::new(Part::Spot);
            listed.rows.push(row(1, State::Closed));
            overruled.push(memory.overrule(&mut listed, asked));
        }
        assert_eq!(overruled, [false, false, true]);
    }
}
