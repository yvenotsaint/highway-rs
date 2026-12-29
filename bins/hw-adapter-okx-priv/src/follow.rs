//! What the stream proves, and when it has to be given up.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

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

    /// Whether snapshots of `part` should have come. It is not documented that an empty part has
    /// any, so the first one is expected only if it `has_holdings`.
    pub(crate) fn is_overdue(&self, part: Part, longest_gap: Duration, has_holdings: bool) -> bool {
        let had_one = self.parts.get(&part).is_some_and(|f| f.snapshot.is_some());
        (had_one || has_holdings)
            && self.since.elapsed() > longest_gap
            && !self.is_regular(part, longest_gap)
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

    #[tokio::test(start_paused = true)]
    async fn an_empty_part_needs_no_snapshots() {
        let mut follow = Follow::new();
        tokio::time::advance(GAP * 2).await;
        assert!(follow.is_overdue(PART, GAP, true));
        assert!(!follow.is_overdue(PART, GAP, false));
        follow.snapshot(PART, None);
        assert!(follow.is_regular(PART, GAP) && !follow.is_overdue(PART, GAP, true));
        tokio::time::advance(GAP * 2).await;
        assert!(!follow.is_regular(PART, GAP) && follow.is_overdue(PART, GAP, false));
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
