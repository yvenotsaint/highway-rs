//! Compares the stream with the loads. Neither of them alone can show that it is wrong.

use std::collections::BTreeMap;
use std::time::Duration;

use hw_crypto_priv::{Row, State};
use hw_types::keys::KEY_POS_CURRENT;
use tokio::time::Instant;

use crate::api::later;
use crate::holding::Holding;

/// So many loads in a row must be older than a message before they are believed. Bybit says that
/// an answer can be old now and then.
const OLD_LOADS: u32 = 3;
/// Our time of the exchange is not exact.
const CLOCK_ERROR_MS: u64 = 1_000;
/// As many as the table takes.
const MAX_HOLDINGS: usize = 20_000;

/// The last message about a holding.
struct Told {
    mark: u64,
    at: Instant,
    /// Loads in a row that were asked for later and are older all the same.
    old_loads: u32,
}

#[derive(Default)]
pub(crate) struct Follow {
    told: BTreeMap<Holding, Told>,
    /// The size of each position, from a message or a load.
    sizes: BTreeMap<Holding, i64>,
    /// Since when the stream is ready, in the time of the exchange. `None` without a stream.
    ready_ms: Option<u64>,
    /// New sizes that only a load has told, with their marks, and when a message is overdue.
    owed: BTreeMap<Holding, (u64, Instant)>,
}

impl Follow {
    /// A stream is ready. Without the time, or if it does not tell about positions, nothing can be
    /// proved against it.
    pub(crate) fn begin(&mut self, now_ms: Option<u64>) {
        self.ready_ms = now_ms;
        self.owed.clear();
    }

    pub(crate) fn end(&mut self) {
        self.begin(None);
    }

    /// The stream has told this.
    pub(crate) fn message(&mut self, row: &Row<Holding>) {
        let size = size_of(row);
        let is_known = size.is_some() && self.sizes.get(&row.holding).copied() == size;
        let is_told = |(mark, _): &(u64, Instant)| is_known || row.mark >= Some(*mark);
        if self.owed.get(&row.holding).is_some_and(is_told) {
            self.owed.remove(&row.holding);
        }
        let Some(mark) = row.mark else {
            return;
        };
        if self.told.get(&row.holding).is_some_and(|t| t.mark > mark) {
            return;
        }
        self.remember(row, size);
        if self.told.len() < MAX_HOLDINGS || self.told.contains_key(&row.holding) {
            let at = Instant::now();
            let told = Told {
                mark,
                at,
                old_loads: 0,
            };
            self.told.insert(row.holding.clone(), told);
        }
    }

    /// A load that was asked for at that time has these rows. The stream has `patience` to tell
    /// the same. If loads are older than a message again and again, the message was wrong, and
    /// their rows get a mark that counts.
    pub(crate) fn load(&mut self, asked: Instant, rows: &mut [Row<Holding>], patience: Duration) {
        for row in rows {
            let Some(mark) = row.mark else {
                continue;
            };
            let told = self.told.get_mut(&row.holding);
            let is_old = told.is_some_and(|told| told.is_newer(mark, asked));
            if is_old {
                row.mark = self.corrected(&row.holding).or(row.mark);
                continue;
            }
            self.owe(row, mark, patience);
        }
    }

    /// The mark for a load that has to be believed.
    fn corrected(&self, holding: &Holding) -> Option<u64> {
        let told = self.told.get(holding)?;
        let is_believed = told.old_loads >= OLD_LOADS;
        is_believed.then(|| told.mark.saturating_add(1))
    }

    /// The stream must tell of a position with a new size that has changed while it was ready.
    fn owe(&mut self, row: &Row<Holding>, mark: u64, patience: Duration) {
        let Some(size) = size_of(row) else {
            return;
        };
        let before = self.sizes.get(&row.holding).copied().unwrap_or(0);
        self.remember(row, Some(size));
        let told = self.told.get(&row.holding).map(|told| told.mark);
        let is_after_start = self
            .ready_ms
            .is_some_and(|ready| mark > ready.saturating_add(CLOCK_ERROR_MS));
        if before == size || told >= Some(mark) || !is_after_start {
            return;
        }
        let overdue = later(Instant::now(), patience);
        let owed = self.owed.entry(row.holding.clone());
        owed.or_insert((mark, overdue));
    }

    fn remember(&mut self, row: &Row<Holding>, size: Option<i64>) {
        let has_room = self.sizes.len() < MAX_HOLDINGS || self.sizes.contains_key(&row.holding);
        if let Some(size) = size.filter(|_| has_room) {
            self.sizes.insert(row.holding.clone(), size);
        }
    }

    /// Whether the stream has kept quiet about a change. Silence alone proves nothing.
    pub(crate) fn is_deaf(&self) -> bool {
        let now = Instant::now();
        self.owed.values().any(|(_, overdue)| *overdue <= now)
    }
}

impl Told {
    /// Whether a load with this mark is older than the message, although it was asked for later.
    fn is_newer(&mut self, mark: u64, asked: Instant) -> bool {
        if mark >= self.mark {
            self.old_loads = 0;
            return false;
        }
        if asked > self.at {
            self.old_loads = self.old_loads.saturating_add(1);
        }
        true
    }
}

/// Of a position. `None` for everything else, and if it is not understood.
fn size_of(row: &Row<Holding>) -> Option<i64> {
    match (&row.holding, &row.state) {
        (Holding::Contract { .. }, State::Closed) => Some(0),
        (Holding::Contract { .. }, State::Open(values)) => {
            let size = values.iter().find(|(key, _)| *key == KEY_POS_CURRENT);
            size.and_then(|(_, size)| *size)
        }
        (Holding::Contract { .. }, State::Unclear)
        | (Holding::Unified(_) | Holding::Funding(_) | Holding::Total, _) => None,
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::Slot;

    use super::*;
    use crate::holding::Category;

    const PATIENCE: Duration = Duration::from_secs(10);
    const READY: u64 = 1_000_000;
    const AFTER: u64 = READY + CLOCK_ERROR_MS + 1;

    fn row(size: i64, mark: u64) -> Row<Holding> {
        let state = if size == 0 {
            State::Closed
        } else {
            State::Open(vec![(KEY_POS_CURRENT, Some(size))])
        };
        Row {
            holding: Holding::Contract {
                category: Category::Linear,
                symbol: "ACMEUSDT".into(),
                settle: "USDT".into(),
                slot: Slot::Net,
            },
            mark: Some(mark),
            state,
        }
    }

    /// The mark with which the table gets the row of a load.
    fn load(follow: &mut Follow, size: i64, mark: u64) -> Option<u64> {
        let mut rows = [row(size, mark)];
        follow.load(Instant::now(), &mut rows, PATIENCE);
        rows[0].mark
    }

    async fn is_deaf_later(follow: &Follow) -> bool {
        assert!(!follow.is_deaf());
        tokio::time::advance(PATIENCE).await;
        follow.is_deaf()
    }

    #[tokio::test(start_paused = true)]
    async fn silence_and_old_changes_prove_nothing() {
        let mut follow = Follow::default();
        // Without a stream, loads tell everything.
        load(&mut follow, 5, 1);
        load(&mut follow, 6, AFTER);
        follow.begin(Some(READY));
        assert!(!is_deaf_later(&follow).await);
        // It changed before the stream was ready.
        load(&mut follow, 7, READY);
        // Only its prices or its leverage are new.
        load(&mut follow, 7, AFTER);
        assert!(!is_deaf_later(&follow).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_change_that_only_loads_tell_proves_a_deaf_stream() {
        let mut follow = Follow::default();
        follow.begin(Some(READY));
        // Also the first position.
        load(&mut follow, 5, AFTER);
        assert!(is_deaf_later(&follow).await);
        follow.end();
        assert!(!follow.is_deaf());
        follow.begin(Some(READY));
        load(&mut follow, 5, AFTER);
        assert!(!is_deaf_later(&follow).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_load_may_be_ahead_of_the_stream() {
        let mut follow = Follow::default();
        follow.begin(Some(READY));
        load(&mut follow, 5, AFTER);
        follow.message(&row(5, AFTER));
        assert!(!is_deaf_later(&follow).await);
        // Or behind it.
        follow.message(&row(6, AFTER + 2));
        load(&mut follow, 5, AFTER);
        load(&mut follow, 6, AFTER + 2);
        assert!(!is_deaf_later(&follow).await);
    }

    #[tokio::test(start_paused = true)]
    async fn loads_that_stay_older_than_a_message_are_believed_in_the_end() {
        let mut follow = Follow::default();
        follow.message(&row(5, 100));
        // Asked for before the message came, it can well be older.
        let mut early = [row(4, 90)];
        let asked = Instant::now();
        tokio::time::advance(Duration::from_secs(1)).await;
        follow.message(&row(5, 100));
        follow.load(asked, &mut early, PATIENCE);
        assert_eq!(early[0].mark, Some(90));
        tokio::time::advance(Duration::from_secs(1)).await;
        let marks = [90; 4].map(|mark| load(&mut follow, 4, mark));
        assert_eq!(marks, [Some(90), Some(90), Some(101), Some(101)]);
        // A newer one ends that.
        assert_eq!(load(&mut follow, 4, 100), Some(100));
        assert_eq!(load(&mut follow, 4, 90), Some(90));
    }
}
