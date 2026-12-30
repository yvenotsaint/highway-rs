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

/// Symbols whose messages could not be used.
const MAX_UNUSED: usize = 1_000;

/// The newest word about a holding.
struct Told {
    mark: u64,
    /// When a message came, or when a load was asked for.
    at: Instant,
    by_message: bool,
    size: Option<i64>,
    is_closed: bool,
    /// Loads in a row that were asked for later and contradict it.
    disputes: u32,
}

/// What a message is worth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Worth {
    New,
    /// It says what the last one has said.
    Repeated,
    /// So it does, but a load after that one has said something else.
    Disputed,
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
    /// When the last message came about a contract that nobody knew, in the time of the exchange.
    unused: BTreeMap<String, u64>,
}

impl Follow {
    /// A stream is ready. Without the time, or if it does not tell about positions, nothing can be
    /// proved against it.
    pub(crate) fn begin(&mut self, now_ms: Option<u64>) {
        self.ready_ms = now_ms;
        self.owed.clear();
        self.unused.clear();
    }

    pub(crate) fn end(&mut self) {
        self.begin(None);
    }

    /// The stream has told something about `symbol`, but nobody knows the contract.
    pub(crate) fn unknown(&mut self, symbol: String, created_ms: u64) {
        self.owed.retain(|holding, _| symbol_of(holding) != symbol);
        if self.unused.len() < MAX_UNUSED || self.unused.contains_key(&symbol) {
            self.unused.insert(symbol, created_ms);
        }
    }

    /// The stream has told this.
    pub(crate) fn message(&mut self, row: &Row<Holding>) -> Worth {
        let size = size_of(row);
        let is_known = size.is_some() && self.sizes.get(&row.holding).copied() == size;
        let is_told = |(mark, _): &(u64, Instant)| is_known || row.mark >= Some(*mark);
        if self.owed.get(&row.holding).is_some_and(is_told) {
            self.owed.remove(&row.holding);
        }
        let Some(mark) = row.mark else {
            return Worth::New;
        };
        if let Some(told) = self.told.get(&row.holding) {
            if told.by_message && told.mark == mark && told.size == size {
                return match told.disputes {
                    0 => Worth::Repeated,
                    _ => Worth::Disputed,
                };
            }
            if told.mark > mark {
                return Worth::New;
            }
        }
        self.remember(row, size);
        self.tell(row, Told::new(row, mark, Instant::now(), true));
        Worth::New
    }

    fn tell(&mut self, row: &Row<Holding>, told: Told) {
        if self.told.len() < MAX_HOLDINGS || self.told.contains_key(&row.holding) {
            self.told.insert(row.holding.clone(), told);
        }
    }

    /// A load that was asked for at that time has these rows. The stream has `patience` to tell
    /// the same. If loads contradict a newer word again and again, that one was wrong, and their
    /// rows get a mark that counts.
    pub(crate) fn load(&mut self, asked: Instant, rows: &mut [Row<Holding>], patience: Duration) {
        for row in rows {
            let Some(mark) = row.mark else {
                continue;
            };
            let told = self.told.get_mut(&row.holding);
            let is_old = told.is_some_and(|told| told.outweighs(row, mark, asked));
            if is_old {
                row.mark = self.corrected(&row.holding).or(row.mark);
                continue;
            }
            self.owe(row, mark, patience);
            if self.told.get(&row.holding).is_none_or(|t| t.mark < mark) {
                self.tell(row, Told::new(row, mark, asked, false));
            }
        }
    }

    /// The mark for a load that has to be believed.
    fn corrected(&self, holding: &Holding) -> Option<u64> {
        let told = self.told.get(holding)?;
        let is_believed = told.disputes >= OLD_LOADS;
        is_believed.then(|| told.mark.saturating_add(1))
    }

    /// The stream must tell of a position with a new size that has changed while it was ready.
    fn owe(&mut self, row: &Row<Holding>, mark: u64, patience: Duration) {
        let Some(size) = size_of(row) else {
            return;
        };
        let before = self.sizes.get(&row.holding).copied().unwrap_or(0);
        self.remember(row, Some(size));
        let told = self.told.get(&row.holding).filter(|told| told.by_message);
        let told = told.map(|told| told.mark);
        let told = told.max(self.unused.get(symbol_of(&row.holding)).copied());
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
    fn new(row: &Row<Holding>, mark: u64, at: Instant, by_message: bool) -> Self {
        Self {
            mark,
            at,
            by_message,
            size: size_of(row),
            is_closed: row.state == State::Closed,
            disputes: 0,
        }
    }

    /// Whether this row of a load does not count against it. The table never opens again what was
    /// closed with the same mark.
    fn outweighs(&mut self, row: &Row<Holding>, mark: u64, asked: Instant) -> bool {
        let is_closed = row.state == State::Closed;
        let is_same_time = mark == self.mark;
        let outweighs = mark < self.mark || (is_same_time && self.is_closed && !is_closed);
        let has_other_size = is_same_time && size_of(row).is_some_and(|s| Some(s) != self.size);
        if !outweighs && !has_other_size {
            self.disputes = 0;
        } else if asked > self.at {
            self.disputes = self.disputes.saturating_add(1);
        } else {
            // It was asked for before.
        }
        self.is_closed |= is_same_time && is_closed;
        outweighs
    }
}

/// Empty for everything that is no contract.
fn symbol_of(holding: &Holding) -> &str {
    match holding {
        Holding::Contract { symbol, .. } => symbol,
        Holding::Unified(_) | Holding::Funding(_) | Holding::Total => "",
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
        let mut follow = Follow::default();
        load(&mut follow, 6, 1);
        follow.begin(Some(READY));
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
        assert_eq!(load(&mut follow, 4, 101), Some(101));
        assert_eq!(load(&mut follow, 4, 90), Some(90));
    }

    async fn load_later(follow: &mut Follow, size: i64, mark: u64) -> Option<u64> {
        tokio::time::advance(Duration::from_secs(1)).await;
        load(follow, size, mark)
    }

    #[tokio::test(start_paused = true)]
    async fn a_repeated_message_has_no_new_weight() {
        let mut follow = Follow::default();
        assert_eq!(follow.message(&row(5, 100)), Worth::New);
        assert_eq!(follow.message(&row(5, 100)), Worth::Repeated);
        for expected in [90, 90, 101, 101] {
            assert_eq!(load_later(&mut follow, 4, 90).await, Some(expected));
            assert_eq!(follow.message(&row(5, 100)), Worth::Disputed);
        }
        // Another size at the same time is something new.
        assert_eq!(follow.message(&row(6, 100)), Worth::New);
        assert_eq!(load_later(&mut follow, 4, 90).await, Some(90));
    }

    #[tokio::test(start_paused = true)]
    async fn loads_open_again_what_a_message_has_closed() {
        for mark in [90, 100] {
            let mut follow = Follow::default();
            follow.message(&row(0, 100));
            for expected in [mark, mark, 101] {
                assert_eq!(load_later(&mut follow, 4, mark).await, Some(expected));
            }
        }
        // With the same time and another size, the table takes the load at once.
        let mut follow = Follow::default();
        follow.message(&row(5, 100));
        assert_eq!(load_later(&mut follow, 4, 100).await, Some(100));
        assert_eq!(follow.message(&row(5, 100)), Worth::Disputed);
    }

    /// The exchange can begin its times anew.
    #[tokio::test(start_paused = true)]
    async fn loads_also_win_against_an_earlier_load() {
        let mut follow = Follow::default();
        follow.begin(Some(READY));
        assert_eq!(load(&mut follow, 5, 100), Some(100));
        for expected in [90, 90, 101] {
            assert_eq!(load_later(&mut follow, 4, 90).await, Some(expected));
        }
        // A load is no message, so the stream still owes one.
        load(&mut follow, 7, AFTER);
        assert!(is_deaf_later(&follow).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_about_an_unknown_contract_owes_nothing() {
        let mut follow = Follow::default();
        follow.begin(Some(READY));
        follow.unknown("ACMEUSDT".into(), AFTER);
        load(&mut follow, 5, AFTER);
        assert!(!is_deaf_later(&follow).await);
        // The load was faster.
        load(&mut follow, 6, AFTER + 5);
        follow.unknown("ACMEUSDT".into(), AFTER + 5);
        assert!(!is_deaf_later(&follow).await);
        load(&mut follow, 7, AFTER + 9);
        assert!(is_deaf_later(&follow).await);
    }
}
