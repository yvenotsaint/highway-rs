//! One limit for the requests of all logins.

use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use thiserror::Error;
use tokio::time::Instant;

/// The first wait after a refusal. Each further one doubles it, up to the longest.
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(300);
/// After so long without a refusal the waits begin again with the first.
const CALM: Duration = Duration::from_secs(600);

/// A request costs more than may be spent in a whole window, so it can never be sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("a request with weight {weight} does not fit into a limit of {limit}")]
pub struct TooHeavy {
    weight: u32,
    limit: u32,
}

/// What all logins of an exchange may send together, because it counts requests by address.
///
/// The limit must be well below that of the exchange: other programs can use the same address,
/// and requests do not arrive at the same distance at which they were sent.
#[derive(Debug)]
pub struct Budget {
    limit: NonZeroU32,
    window: Duration,
    /// Held while waiting, so that the requests go out in the order in which they came.
    turn: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// What was sent during the last window. Never more entries than the limit, because
    /// each weighs at least 1.
    sent: VecDeque<(Instant, u32)>,
    spent: u32,
    pause: Option<Pause>,
}

#[derive(Debug, Clone, Copy)]
struct Pause {
    began: Instant,
    until: Instant,
    /// Without what the exchange itself demanded.
    wait: Duration,
}

impl Budget {
    /// At most `limit` in every period of the length `window`.
    #[must_use]
    pub fn new(limit: NonZeroU32, window: Duration) -> Self {
        Self {
            limit,
            window,
            turn: tokio::sync::Mutex::default(),
            state: Mutex::default(),
        }
    }

    /// Wait until a request with this weight may go out, and count it. 0 counts as 1.
    ///
    /// This can take long, up to days after a ban. It can be given up at any time.
    ///
    /// # Errors
    /// If the weight is above the whole limit.
    pub async fn take(&self, weight: u32) -> Result<(), TooHeavy> {
        let limit = self.limit.get();
        let weight = weight.max(1);
        if weight > limit {
            return Err(TooHeavy { weight, limit });
        }
        let _turn = self.turn.lock().await;
        loop {
            let ready_at = self.state().try_take(weight, limit, self.window);
            let Some(ready_at) = ready_at else {
                return Ok(());
            };
            // A pause can begin or grow in the meantime, so look again.
            tokio::time::sleep_until(ready_at).await;
        }
    }

    /// The exchange has refused a request that was `sent` then, because there were too many.
    /// Nothing goes out for at least `least`, and for longer after each further refusal.
    pub fn pause(&self, sent: Instant, least: Duration) {
        self.state().pause(sent, least);
    }

    /// How long nothing goes out any more, if there is a pause.
    #[must_use]
    pub fn paused_for(&self) -> Option<Duration> {
        let pause = self.state().pause?;
        let rest = pause.until.saturating_duration_since(Instant::now());
        (!rest.is_zero()).then_some(rest)
    }

    /// How much of the limit was used during the last window, in percent.
    #[must_use]
    pub fn used_percent(&self) -> u32 {
        let mut state = self.state();
        state.forget_old(self.window);
        let hundredfold = u64::from(state.spent).saturating_mul(100);
        let percent = hundredfold.checked_div(u64::from(self.limit.get()));
        percent.map_or(100, |percent| u32::try_from(percent).unwrap_or(100))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    /// Count a request, or say when to try again.
    fn try_take(&mut self, weight: u32, limit: u32, window: Duration) -> Option<Instant> {
        let now = Instant::now();
        if let Some(pause) = self.pause.filter(|pause| pause.until > now) {
            return Some(pause.until);
        }
        self.forget_old(window);
        let total = self.spent.saturating_add(weight);
        if let Some((oldest, _)) = self.sent.front().filter(|_| total > limit) {
            return Some(later(*oldest, window));
        }
        self.sent.push_back((now, weight));
        self.spent = total;
        None
    }

    fn forget_old(&mut self, window: Duration) {
        while let Some((_, weight)) = self.sent.front().filter(|old| old.0.elapsed() >= window) {
            self.spent = self.spent.saturating_sub(*weight);
            self.sent.pop_front();
        }
    }

    fn pause(&mut self, sent: Instant, least: Duration) {
        let now = Instant::now();
        let last = self
            .pause
            .filter(|last| now.saturating_duration_since(last.until) < CALM);
        let (began, wait) = match last {
            None => (now, FIRST_WAIT),
            // One of several that were on their way together. They count as one refusal.
            Some(last) if sent <= last.began => (last.began, last.wait),
            Some(last) => (now, last.wait.saturating_mul(2).min(LONGEST_WAIT)),
        };
        let until = later(now, wait.max(least));
        self.pause = Some(Pause {
            began,
            until: last.map_or(until, |last| last.until.max(until)),
            wait,
        });
    }
}

/// Far in the future if the sum is too large.
fn later(from: Instant, wait: Duration) -> Instant {
    const FAR: Duration = Duration::from_secs(30 * 86_400);
    from.checked_add(wait)
        .or_else(|| from.checked_add(FAR))
        .unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn budget(limit: u32) -> Budget {
        Budget::new(NonZeroU32::new(limit).unwrap(), 10 * SECOND)
    }

    #[tokio::test(start_paused = true)]
    async fn no_window_has_more_than_the_limit() {
        let budget = budget(10);
        let begin = Instant::now();
        let mut sent = Vec::new();
        for weight in [4, 4, 4, 1, 1, 10, 0] {
            tokio::time::advance(SECOND).await;
            budget.take(weight).await.unwrap();
            sent.push((begin.elapsed().as_secs(), weight));
        }
        // The third waits for the first to be 10 seconds old, and so on.
        assert_eq!(
            sent,
            [(1, 4), (2, 4), (11, 4), (12, 1), (13, 1), (23, 10), (33, 0)]
        );
        assert_eq!(budget.used_percent(), 10);
        let refused = budget.take(11).await;
        assert_eq!(
            refused,
            Err(TooHeavy {
                weight: 11,
                limit: 10
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_requests_keep_their_order_and_can_be_given_up() {
        let budget = Arc::new(budget(10));
        budget.take(10).await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for (name, weight) in [("heavy", 9), ("given up", 5), ("light", 1)] {
            let (budget, order) = (budget.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                budget.take(weight).await.unwrap();
                order.lock().unwrap().push(name);
            }));
            tokio::task::yield_now().await;
        }
        tasks.remove(1).abort();
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(*order.lock().unwrap(), ["heavy", "light"]);
        assert_eq!(budget.used_percent(), 100);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_stops_everyone_and_the_waits_grow() {
        let budget = budget(100);
        let begin = Instant::now();
        for wait in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
            budget.take(1).await.unwrap();
            let sent = Instant::now();
            tokio::time::advance(Duration::from_millis(10)).await;
            budget.pause(sent, Duration::ZERO);
            // Another one that was on its way changes nothing.
            budget.pause(sent, Duration::ZERO);
            assert_eq!(budget.paused_for(), Some(wait * SECOND));
        }
        budget.take(1).await.unwrap();
        assert!(begin.elapsed() >= 1_111 * SECOND);
        assert_eq!(budget.paused_for(), None);

        tokio::time::advance(CALM).await;
        budget.pause(Instant::now(), Duration::ZERO);
        assert_eq!(budget.paused_for(), Some(SECOND));
    }

    #[tokio::test(start_paused = true)]
    async fn what_the_exchange_demands_is_never_cut_short() {
        let budget = budget(100);
        let sent = Instant::now();
        tokio::time::advance(SECOND).await;
        let three_days = Duration::from_secs(3 * 86_400);
        budget.pause(sent, three_days);
        budget.pause(sent, SECOND);
        budget.pause(Instant::now(), SECOND);
        assert_eq!(budget.paused_for(), Some(three_days));
        budget.pause(sent, Duration::MAX);
        assert!(budget.paused_for() > Some(three_days));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pause_that_begins_during_a_wait_counts() {
        let budget = Arc::new(budget(1));
        budget.take(1).await.unwrap();
        let begin = Instant::now();
        let waiting = tokio::spawn({
            let budget = budget.clone();
            async move { budget.take(1).await }
        });
        tokio::time::sleep(SECOND).await;
        budget.pause(begin, 60 * SECOND);
        waiting.await.unwrap().unwrap();
        assert_eq!(begin.elapsed().as_secs(), 61);
    }
}
