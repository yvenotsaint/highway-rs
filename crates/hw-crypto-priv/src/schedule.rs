//! When to load a part of an account again.

use std::time::Duration;

use tokio::time::Instant;

/// Above this share of the limit, in percent, the regular loads slow down.
const BUSY: u32 = 70;
const VERY_BUSY: u32 = 85;
/// Repeated wrong keys can get an address banned.
const REFUSED_RETRY: Duration = Duration::from_secs(600);
const FIRST_RETRY: Duration = Duration::from_secs(1);

/// The regular loads of one part.
///
/// Call [`Schedule::begin`] when a load begins, and [`Schedule::succeeded`] or
/// [`Schedule::failed`] when it ends.
#[derive(Debug, Clone)]
pub struct Schedule {
    interval: Duration,
    gap: Duration,
    /// How many times the interval, because the limit is short.
    stretch: u32,
    last: Option<Instant>,
    due: Instant,
    /// Nothing is due before this, because the key was refused.
    held: Option<Instant>,
    /// The next wait after a failure.
    retry: Duration,
    is_running: bool,
}

impl Schedule {
    /// Now, and then again after every `interval`. [`Schedule::hurry`] can make it earlier, but
    /// two loads begin at least `gap` apart.
    #[must_use]
    pub fn new(interval: Duration, gap: Duration) -> Self {
        Self {
            interval,
            gap,
            stretch: 1,
            last: None,
            due: Instant::now(),
            held: None,
            retry: FIRST_RETRY,
            is_running: false,
        }
    }

    /// When the next load is due. `None` while one is running.
    #[must_use]
    pub fn due(&self) -> Option<Instant> {
        let due = self.held.map_or(self.due, |held| self.due.max(held));
        (!self.is_running).then_some(due)
    }

    /// A load begins.
    pub fn begin(&mut self) {
        self.is_running = true;
        let now = Instant::now();
        self.last = Some(now);
        self.due = later(now, self.interval.saturating_mul(self.stretch));
    }

    /// Load more or less often from now on, for example because a stream has begun or ended.
    pub fn set_interval(&mut self, interval: Duration) {
        self.interval = interval;
        if let Some(last) = self.last {
            let regular = later(last, interval.saturating_mul(self.stretch));
            self.due = self.due.min(regular);
        }
    }

    /// Something has happened that only a load can tell. While one is running, another one
    /// follows, because the answer can be older than that.
    pub fn hurry(&mut self) {
        let earliest = self
            .last
            .map_or_else(Instant::now, |last| later(last, self.gap));
        self.due = self.due.min(earliest);
    }

    /// Like [`Schedule::hurry`], but not before `wait` from now. For something that stays
    /// missing, with waits that the caller lets grow.
    pub fn hurry_after(&mut self, wait: Duration) {
        let apart = self
            .last
            .map_or_else(Instant::now, |last| later(last, self.gap));
        self.due = self.due.min(apart.max(later(Instant::now(), wait)));
    }

    /// The load has brought an answer. `used_percent` is that of the
    /// [`Budget`](crate::Budget).
    pub fn succeeded(&mut self, used_percent: u32) {
        self.is_running = false;
        self.held = None;
        self.retry = FIRST_RETRY;
        self.stretch = match used_percent {
            ..BUSY => 1,
            BUSY..VERY_BUSY => 2,
            VERY_BUSY.. => 4,
        };
    }

    /// No answer, or a refusal. The waits grow up to the regular interval.
    pub fn failed(&mut self) {
        self.is_running = false;
        self.due = later(Instant::now(), self.retry);
        self.retry = self.retry.saturating_mul(2).min(self.interval);
    }

    /// The load was given up without an answer. Its time stays as it was planned.
    pub fn cancelled(&mut self) {
        self.is_running = false;
    }

    /// The exchange does not accept the key or the signature. Asking again soon is of no use:
    /// for 10 minutes nothing is due, whatever else is called, except [`Schedule::succeeded`].
    pub fn refused(&mut self) {
        self.is_running = false;
        self.due = later(Instant::now(), REFUSED_RETRY);
        self.held = Some(self.due);
    }

    /// How much older than usual the data may get, because the loads are slower.
    #[must_use]
    pub fn stretch(&self) -> u32 {
        self.stretch
    }
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn seconds(count: u64) -> Duration {
        Duration::from_secs(count)
    }

    fn wait(schedule: &Schedule) -> Duration {
        let due = schedule.due().unwrap();
        due.saturating_duration_since(Instant::now())
    }

    #[tokio::test(start_paused = true)]
    async fn loads_are_regular_and_slow_down_when_the_limit_is_short() {
        let mut schedule = Schedule::new(seconds(10), seconds(2));
        assert_eq!(wait(&schedule), Duration::ZERO);
        for (used, expected) in [(0, 10), (69, 10), (70, 10), (85, 20), (10, 40), (10, 10)] {
            schedule.begin();
            assert_eq!(schedule.due(), None);
            schedule.succeeded(used);
            // What was used before counts for the next load.
            assert_eq!(wait(&schedule), seconds(expected), "{used}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn news_make_a_load_earlier_but_not_too_often() {
        let mut schedule = Schedule::new(seconds(60), seconds(2));
        schedule.begin();
        tokio::time::advance(Duration::from_millis(500)).await;
        // The answer that is on its way can be older than this.
        schedule.hurry();
        schedule.succeeded(0);
        assert_eq!(wait(&schedule), Duration::from_millis(1_500));
        tokio::time::advance(seconds(30)).await;
        schedule.begin();
        schedule.succeeded(0);
        tokio::time::advance(seconds(5)).await;
        schedule.hurry();
        assert_eq!(wait(&schedule), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn a_shorter_interval_counts_at_once() {
        let mut schedule = Schedule::new(seconds(60), seconds(2));
        schedule.begin();
        schedule.succeeded(0);
        assert_eq!(wait(&schedule), seconds(60));
        schedule.set_interval(seconds(10));
        assert_eq!(wait(&schedule), seconds(10));
        // The next one keeps its time.
        schedule.set_interval(seconds(60));
        assert_eq!(wait(&schedule), seconds(10));
        schedule.begin();
        schedule.succeeded(0);
        assert_eq!(wait(&schedule), seconds(60));
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_load_comes_at_its_usual_time() {
        let mut schedule = Schedule::new(seconds(10), seconds(2));
        schedule.begin();
        schedule.cancelled();
        assert_eq!(wait(&schedule), seconds(10));
    }

    #[tokio::test(start_paused = true)]
    async fn failures_are_repeated_ever_more_slowly() {
        let mut schedule = Schedule::new(seconds(5), seconds(1));
        for expected in [1, 2, 4, 5, 5] {
            schedule.begin();
            schedule.failed();
            assert_eq!(wait(&schedule), seconds(expected));
        }
        schedule.begin();
        schedule.succeeded(0);
        schedule.failed();
        assert_eq!(wait(&schedule), seconds(1));
        schedule.refused();
        assert_eq!(wait(&schedule), seconds(600));
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_shortens_the_wait_after_a_refusal() {
        let mut schedule = Schedule::new(seconds(60), seconds(2));
        schedule.begin();
        schedule.refused();
        // Messages keep coming, a stream begins, and another request brings no answer.
        for _ in 0..3 {
            tokio::time::advance(seconds(100)).await;
            schedule.hurry();
            schedule.set_interval(seconds(10));
        }
        assert_eq!(wait(&schedule), seconds(300));
        schedule.failed();
        assert_eq!(wait(&schedule), seconds(300));
        tokio::time::advance(seconds(300)).await;
        assert_eq!(wait(&schedule), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn success_ends_the_wait_after_a_refusal() {
        let mut schedule = Schedule::new(seconds(60), seconds(2));
        schedule.begin();
        schedule.refused();
        tokio::time::advance(seconds(5)).await;
        schedule.begin();
        schedule.succeeded(0);
        tokio::time::advance(seconds(2)).await;
        schedule.hurry();
        assert_eq!(wait(&schedule), Duration::ZERO);
    }
}
