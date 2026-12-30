//! What the stream proves, and when it has to be given up.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use hw_crypto_priv::{Row, State};
use hw_types::keys::{KEY_CASH_AVAIL, KEY_CASH_EQUITY, KEY_POS_CURRENT};
use tokio::time::Instant;

use crate::holding::{Holding, Part};

/// So many snapshots in a row must lack a holding before it is asked for.
const LOOKS: u32 = 2;
/// So many loads in a row must differ from the stream. One can be a moment ahead of it.
const WRONG_LOADS: u32 = 2;

/// One connection that is ready.
pub(crate) struct Follow {
    since: Instant,
    parts: BTreeMap<Part, Followed>,
}

#[derive(Default)]
struct Followed {
    /// The last whole snapshot.
    snapshot: Option<Instant>,
    /// How many snapshots in a row lack each.
    missing: BTreeMap<Holding, u32>,
    wrong_loads: u32,
    /// Since when every load has shown something that the stream repeats.
    due_since: Option<Instant>,
}

impl Follow {
    pub(crate) fn new() -> Self {
        Self {
            since: Instant::now(),
            parts: BTreeMap::new(),
        }
    }

    pub(crate) fn since(&self) -> Instant {
        self.since
    }

    /// A snapshot has ended. `missing` are the open holdings that it lacks, or `None` if nobody
    /// can say. Returns whether a load must find out if one is gone. A load that still has it is
    /// normal: the stream leaves out some coins.
    pub(crate) fn snapshot(&mut self, part: Part, missing: Option<BTreeSet<Holding>>) -> bool {
        let followed = self.parts.entry(part).or_default();
        followed.snapshot = Some(Instant::now());
        let Some(missing) = missing else {
            return false;
        };
        let before = std::mem::take(&mut followed.missing);
        let mut must_ask = false;
        for holding in missing {
            let count = before
                .get(&holding)
                .map_or(1, |count| count.saturating_add(1));
            must_ask |= count == LOOKS;
            followed.missing.insert(holding, count);
        }
        must_ask
    }

    /// Whether the snapshots of `part` come regularly, so that loads are only a check.
    pub(crate) fn is_regular(&self, part: Part, longest_gap: Duration) -> bool {
        let snapshot = self.parts.get(&part).and_then(|followed| followed.snapshot);
        snapshot.is_some_and(|at| at.elapsed() <= longest_gap)
    }

    /// A load of `part` that was asked for at that time has shown whether the stream has
    /// something to repeat. Returns whether the stream should have done that long ago.
    ///
    /// OKX repeats only what an account has. Without anything, silence is normal, and nobody
    /// knows whether something has just closed until a load tells.
    pub(crate) fn is_overdue(
        &mut self,
        part: Part,
        asked: Instant,
        has_repeated: bool,
        longest_gap: Duration,
    ) -> bool {
        let followed = self.parts.entry(part).or_default();
        if !has_repeated {
            followed.due_since = None;
            return false;
        }
        let due_since = *followed.due_since.get_or_insert(asked);
        let last = followed.snapshot.map_or(due_since, |at| at.max(due_since));
        asked.saturating_duration_since(last.max(self.since)) > longest_gap
    }

    /// A load of `part` that was asked for at that time had other sizes, or not. Returns whether
    /// the stream must have lost something.
    pub(crate) fn compare(&mut self, part: Part, asked: Instant, is_different: bool) -> bool {
        let Some(followed) = self.parts.get_mut(&part) else {
            return false;
        };
        if followed.snapshot.is_none_or(|at| at > asked) {
            return false;
        }
        followed.wrong_loads = if is_different {
            followed.wrong_loads.saturating_add(1)
        } else {
            0
        };
        followed.wrong_loads >= WRONG_LOADS
    }
}

/// Whether the stream repeats this row every few seconds: a position with a size, and a coin
/// with equity or something available. Of a row that is not understood, nobody knows.
pub(crate) fn is_repeated(row: &Row<Holding>) -> bool {
    let State::Open(values) = &row.state else {
        return false;
    };
    let keys: &[_] = match row.holding {
        Holding::Contract { .. } | Holding::SpotMargin { .. } => &[KEY_POS_CURRENT],
        Holding::Trading(_) | Holding::CurrencyTotal(_) => &[KEY_CASH_EQUITY, KEY_CASH_AVAIL],
        // It comes with the coins. The funding account has no stream.
        Holding::Total | Holding::Funding(_) => &[],
    };
    let mut values = values.iter();
    values.any(|(key, value)| keys.contains(key) && value.is_some_and(|value| value != 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    const GAP: Duration = Duration::from_secs(20);
    const PART: Part = Part::Trading;

    fn coins(names: &[&str]) -> Option<BTreeSet<Holding>> {
        let coins = names.iter().map(|name| Holding::Trading((*name).into()));
        Some(coins.collect())
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_holding_is_asked_for_once() {
        let mut follow = Follow::new();
        assert!(!follow.snapshot(PART, coins(&["A"])));
        assert!(!follow.snapshot(PART, None));
        assert!(follow.snapshot(PART, coins(&["A", "B"])));
        assert!(follow.snapshot(PART, coins(&["A", "B"])));
        assert!(!follow.snapshot(PART, coins(&["A", "B"])));
        // It was there in between.
        assert!(!follow.snapshot(PART, coins(&["B"])));
        assert!(!follow.snapshot(PART, coins(&["A", "B"])));
        assert!(follow.snapshot(PART, coins(&["A", "B"])));
    }

    /// The answer to a load that is asked for now, for each wait before it.
    async fn overdue(follow: &mut Follow, has_repeated: bool, waits: &[u64]) -> Vec<bool> {
        let mut results = Vec::new();
        for wait in waits {
            tokio::time::advance(Duration::from_secs(*wait)).await;
            results.push(follow.is_overdue(PART, Instant::now(), has_repeated, GAP));
        }
        results
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_part_may_be_silent_for_ever() {
        let mut follow = Follow::new();
        assert_eq!(overdue(&mut follow, false, &[10, 60]).await, [false; 2]);
        follow.snapshot(PART, None);
        assert!(follow.is_regular(PART, GAP));
        assert_eq!(overdue(&mut follow, false, &[10, 60]).await, [false; 2]);
        assert!(!follow.is_regular(PART, GAP));
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_holding_makes_the_stream_due_from_then_on() {
        let mut follow = Follow::new();
        follow.snapshot(PART, None);
        overdue(&mut follow, false, &[600]).await;
        let expected = [false, false, false, true];
        let results = overdue(&mut follow, true, &[10, 10, 10, 1]).await;
        assert_eq!(results, expected);
        // News of it, and then nothing again.
        follow.snapshot(PART, None);
        let results = overdue(&mut follow, true, &[10, 10, 1]).await;
        assert_eq!(results, [false, false, true]);
        // The last one has closed.
        assert_eq!(overdue(&mut follow, false, &[1]).await, [false]);
        assert_eq!(overdue(&mut follow, true, &[1, 20]).await, [false; 2]);
    }

    #[test]
    fn only_what_has_an_amount_is_repeated() {
        let row = |holding, values| Row {
            holding,
            mark: Some(1),
            state: State::Open(values),
        };
        let coin = || Holding::Trading("A".into());
        let position = || Holding::SpotMargin {
            pair: "A-B".into(),
            currency: "A".into(),
            margin: hw_crypto_priv::Margin::Isolated,
        };
        for (row, expected) in [
            (row(coin(), vec![(KEY_CASH_EQUITY, Some(-1))]), true),
            (row(coin(), vec![(KEY_CASH_AVAIL, Some(1))]), true),
            (
                row(
                    coin(),
                    vec![(KEY_CASH_EQUITY, Some(0)), (KEY_CASH_AVAIL, None)],
                ),
                false,
            ),
            (row(Holding::Total, vec![(KEY_CASH_EQUITY, Some(1))]), false),
            (row(position(), vec![(KEY_POS_CURRENT, Some(-1))]), true),
            // Only its margin is left.
            (row(position(), vec![(KEY_POS_CURRENT, Some(0))]), false),
            (
                Row {
                    state: State::Unclear,
                    ..row(coin(), Vec::new())
                },
                false,
            ),
        ] {
            assert_eq!(is_repeated(&row), expected, "{row:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn two_different_loads_in_a_row_prove_a_loss() {
        let mut follow = Follow::new();
        let early = Instant::now();
        tokio::time::advance(GAP).await;
        assert!(!follow.compare(PART, early, true));
        follow.snapshot(PART, None);
        let asked = Instant::now();
        for (is_different, is_lost) in [(true, false), (false, false), (true, false), (true, true)]
        {
            assert!(!follow.compare(PART, early, true));
            assert_eq!(follow.compare(PART, asked, is_different), is_lost);
        }
    }
}
