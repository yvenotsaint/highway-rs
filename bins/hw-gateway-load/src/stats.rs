//! What the clients count, and what of it is an error.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::time::Instant;

use anyhow::{bail, Result};
use hw_proto::MsgType;

use crate::expect::{Counts, World};
use crate::mix::{Kind, SLOW_BYTES, SLOW_INTERVAL};
use crate::session::{Phase, Session};

/// Delays are counted in so many steps, for healthy clients of 50 microseconds and for slow ones
/// of a millisecond.
const STEPS: usize = 200_000;
const STEP_US: u32 = 50;
const SLOW_STEP_US: u32 = 1_000;

/// What can wait at the gateway for a slow client apart from its turn: in the program and in
/// the system.
const QUEUES: usize = 64 * 1024 + 64 * 1024;

/// Two times that are kept to tell when a record was made are this far apart, in nanoseconds.
const CLOCK_STEP: u64 = 1_000_000;

/// The numbers of some records and their times, both in order. Records are numbered over all
/// instruments.
#[derive(Default)]
pub(crate) struct Clock(Vec<(u64, u64)>);

impl Clock {
    /// Note that the record `seq` is of `time`.
    pub(crate) fn note(&mut self, seq: u64, time: u64) {
        let (last_seq, last) = self.0.last().copied().unwrap_or((0, 0));
        if seq > last_seq && time >= last.saturating_add(CLOCK_STEP) {
            self.0.push((seq, time));
        }
    }

    /// The time of the record `seq`, or a little before.
    pub(crate) fn time_of(&self, seq: u64) -> Option<u64> {
        let later = self.0.partition_point(|&(known, _)| known <= seq);
        let (_, time) = self.0.get(later.checked_sub(1)?)?;
        Some(*time)
    }
}

/// A client that gets less than this part of what it is owed is one that is not served, if it
/// is owed enough to tell.
const STARVED_PERCENT: u64 = 50;
const ENOUGH: u64 = 20;

/// When a test fails although nobody got anything wrong.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Percent of the values and books that healthy clients are owed together.
    pub(crate) served: u64,
    /// The same for trades, of which none may be left out.
    pub(crate) trades: u64,
    /// For 99 of 100 values and trades of healthy clients, in milliseconds.
    pub(crate) delay_ms: u64,
    /// For 99 of 100 values and books of slow clients, in milliseconds, if it is not to be what
    /// their own lines need. `None` for no limit.
    pub(crate) slow_delay_ms: Option<SlowLimit>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum SlowLimit {
    OwnLine,
    Millis(u64),
}

struct Delays {
    step_us: u32,
    counts: Vec<u64>,
    total: u64,
}

impl Delays {
    fn new(step_us: u32) -> Self {
        Self {
            step_us,
            counts: vec![0; STEPS],
            total: 0,
        }
    }

    fn step_ns(&self) -> NonZeroU64 {
        let step = u64::from(self.step_us).saturating_mul(1_000);
        NonZeroU64::new(step).unwrap_or(NonZeroU64::MIN)
    }

    fn add(&mut self, nanos: u64) {
        let step = usize::try_from(nanos / self.step_ns()).unwrap_or(usize::MAX);
        let step = step.min(STEPS.saturating_sub(1));
        if let Some(count) = self.counts.get_mut(step) {
            *count = count.saturating_add(1);
        }
        self.total = self.total.saturating_add(1);
    }

    fn merge(&mut self, other: &Self) {
        for (count, more) in self.counts.iter_mut().zip(&other.counts) {
            *count = count.saturating_add(*more);
        }
        self.total = self.total.saturating_add(other.total);
    }

    /// The delay in milliseconds that `per_mille` of all stay below.
    fn quantile(&self, per_mille: u64) -> Option<f64> {
        if self.total == 0 {
            return None;
        }
        let goal = self.total.saturating_mul(per_mille) / 1000;
        let mut seen = 0_u64;
        for (step, count) in (1_u32..).zip(&self.counts) {
            seen = seen.saturating_add(*count);
            if seen > goal || seen == self.total {
                return Some(f64::from(step) * f64::from(self.step_us) / 1000.0);
            }
        }
        Some(f64::INFINITY)
    }

    fn is_within(&self, limit_ms: u64) -> bool {
        let limit = u32::try_from(limit_ms).map_or(f64::INFINITY, f64::from);
        self.quantile(990).is_none_or(|most| most <= limit)
    }

    fn summary(&self) -> String {
        let [half, most, nearly_all] = [500, 990, 999].map(|q| {
            let quantile = self.quantile(q);
            quantile.map_or_else(|| "none".into(), |ms| format!("{ms:.2}"))
        });
        format!("{half}/{most}/{nearly_all}")
    }
}

/// Those of healthy clients, and those of slow ones, which are their own fault.
struct Late {
    healthy: Delays,
    slow: Delays,
}

impl Late {
    fn new() -> Self {
        Self {
            healthy: Delays::new(STEP_US),
            slow: Delays::new(SLOW_STEP_US),
        }
    }

    fn add(&mut self, nanos: u64, is_healthy: bool) {
        let delays = if is_healthy {
            &mut self.healthy
        } else {
            &mut self.slow
        };
        delays.add(nanos);
    }

    fn merge(&mut self, other: &Self) {
        self.healthy.merge(&other.healthy);
        self.slow.merge(&other.slow);
    }
}

pub(crate) struct Stats {
    /// What arrives before the measurement does not count, except errors.
    pub(crate) is_measuring: bool,
    /// The source has been stopped, maybe in the middle of a book.
    pub(crate) is_over: bool,
    /// Between two changes of an instrument.
    period_ns: u64,
    bytes: u64,
    frames: BTreeMap<&'static str, u64>,
    trade_delays: Late,
    value_delays: Late,
    book_delays: Late,
    gaps: u64,
    wrong_books: u64,
    leaks: usize,
    /// Connections at the end that are no longer open, by client and code.
    closed: BTreeMap<String, usize>,
    /// Clients that lost their connection without a reason or never got all answers.
    failed: usize,
    ready: usize,
    last_ready: Option<Instant>,
    /// Clients that connected again after a change of the rules.
    came_back: usize,
    /// `Session::age` of a slow client while it was slow.
    slow_age_ns: u64,
    /// The largest `Session::round` of a slow client, and its largest `Session::buffer`.
    slow_round: usize,
    slow_buffer: usize,
    /// Whether a slow client asks for private data.
    has_slow_private: bool,
    /// For public records, which the gateway numbers. A book has no time.
    pub(crate) clock: Clock,
    /// For private records, which have the numbers of the hub. Their changes have no time, so it
    /// is when a healthy client got them.
    pub(crate) hub_clock: Clock,
    /// What healthy clients got and what they are owed.
    got: Counts,
    owed: Counts,
    /// Healthy clients that got far too little.
    starved: usize,
    /// Instruments of which a client does not have the last state at the end, and one of them.
    outdated: usize,
    example: Option<String>,
}

impl Stats {
    /// For a source that changes each instrument this often in a second, or 0 for a source
    /// without pauses.
    pub(crate) fn new(rate: u64) -> Self {
        Self {
            is_measuring: false,
            is_over: false,
            period_ns: 1_000_000_000_u64.checked_div(rate).unwrap_or(0),
            bytes: 0,
            frames: BTreeMap::new(),
            trade_delays: Late::new(),
            value_delays: Late::new(),
            book_delays: Late::new(),
            gaps: 0,
            wrong_books: 0,
            leaks: 0,
            closed: BTreeMap::new(),
            failed: 0,
            ready: 0,
            last_ready: None,
            came_back: 0,
            slow_age_ns: 0,
            slow_round: 0,
            slow_buffer: 0,
            has_slow_private: false,
            clock: Clock::default(),
            hub_clock: Clock::default(),
            got: Counts::default(),
            owed: Counts::default(),
            starved: 0,
            outdated: 0,
            example: None,
        }
    }

    pub(crate) fn bytes(&mut self, count: usize) {
        if self.is_measuring {
            let count = u64::try_from(count).unwrap_or(u64::MAX);
            self.bytes = self.bytes.saturating_add(count);
        }
    }

    pub(crate) fn frame(&mut self, kind: MsgType) {
        let name = match kind {
            MsgType::KvBatch => "values",
            MsgType::BookSnap | MsgType::BookDelta => "books",
            MsgType::Trade => "trades",
            MsgType::Login
            | MsgType::LoginAck
            | MsgType::Subscribe
            | MsgType::Unsubscribe
            | MsgType::SubAck
            | MsgType::PathInfo
            | MsgType::NameInfo
            | MsgType::Status
            | MsgType::Heartbeat => "others",
        };
        if self.is_measuring {
            let count = self.frames.entry(name).or_default();
            *count = count.saturating_add(1);
        }
    }

    pub(crate) fn trade_delay(&mut self, nanos: u64, is_healthy: bool) {
        if self.is_measuring {
            self.trade_delays.add(nanos, is_healthy);
        }
    }

    /// Values of the time `updated` came at `now`, and those before them were of the time
    /// `before`. What counts is how long the first change in between has waited, not the last.
    pub(crate) fn value_delay(&mut self, now: u64, before: u64, updated: u64, is_healthy: bool) {
        if self.is_measuring {
            let waited = self.waited(now, before, updated);
            self.value_delays.add(waited, is_healthy);
        }
    }

    /// The same for a book.
    pub(crate) fn book_delay(&mut self, now: u64, before: u64, updated: u64, is_healthy: bool) {
        if self.is_measuring {
            let waited = self.waited(now, before, updated);
            self.book_delays.add(waited, is_healthy);
        }
    }

    fn waited(&self, now: u64, before: u64, updated: u64) -> u64 {
        let first = before.saturating_add(self.period_ns);
        // A source is not exact to the period. Only a whole one more means that some were left out.
        let is_next = updated < first.saturating_add(self.period_ns / 2);
        let since = if is_next { updated } else { first };
        now.saturating_sub(since)
    }

    pub(crate) fn slow_buffer(&mut self, bytes: usize) {
        self.slow_buffer = self.slow_buffer.max(bytes);
    }

    pub(crate) fn slow_age(&mut self, nanos: u64) {
        self.slow_age_ns = self.slow_age_ns.max(nanos);
    }

    pub(crate) fn gap(&mut self, is_gap: bool) {
        self.gaps = self.gaps.saturating_add(u64::from(is_gap));
    }

    pub(crate) fn wrong_book(&mut self, is_wrong: bool) {
        self.wrong_books = self
            .wrong_books
            .saturating_add(u64::from(is_wrong && !self.is_over));
    }

    pub(crate) fn leaks(&mut self, count: usize) {
        self.leaks = self.leaks.saturating_add(count);
    }

    pub(crate) fn count_session(&mut self, session: &Session, world: &World) {
        self.ready = self
            .ready
            .saturating_add(usize::from(session.ready_at.is_some()));
        if session.came_back {
            self.came_back = self.came_back.saturating_add(1);
        } else {
            self.last_ready = self.last_ready.max(session.ready_at);
        }
        if session.plan.kind == Kind::Slow {
            self.slow_round = self.slow_round.max(session.round());
            self.has_slow_private |= session.plan.is_private;
        }
        let is_served = session.ready_at.is_some() && !session.lacks_private();
        let was_let_down = session.plan.kind != Kind::Stuck && !is_served;
        if session.was_closed_for_nothing() || was_let_down {
            self.failed = self.failed.saturating_add(1);
        }
        if let Phase::Closed(code) = session.phase {
            let code = code.map_or_else(|| "none".into(), |code| code.to_string());
            let name = format!("{:?}:{code}", session.plan.kind);
            let count = self.closed.entry(name).or_default();
            *count = count.saturating_add(1);
        }
        if session.phase == Phase::Open {
            if session.is_healthy() {
                self.settle(session.got, world.owed(&session.plan));
            }
            self.compare_end(session, world);
        }
    }

    fn settle(&mut self, got: Counts, owed: Counts) {
        self.got = self.got.plus(got);
        self.owed = self.owed.plus(owed);
        let parts = got.percent_of(owed);
        let sizes = [owed.values, owed.books, owed.trades];
        let mut parts = parts.iter().zip(sizes);
        let is_starved = parts.any(|(&part, size)| size >= ENOUGH && part < STARVED_PERCENT);
        self.starved = self.starved.saturating_add(usize::from(is_starved));
    }

    /// Look for instruments of which the client missed the last change.
    fn compare_end(&mut self, session: &Session, world: &World) {
        if session.plan.kind == Kind::Stuck {
            return;
        }
        for (path, needs_book) in world.finals(&session.plan) {
            let end = world.end.0.get(path);
            if end.is_none_or(|end| session.has_last(path, end, needs_book)) {
                continue;
            }
            self.outdated = self.outdated.saturating_add(1);
            let example = || format!("{path} of a client of the kind {:?}", session.plan.kind);
            self.example.get_or_insert_with(example);
        }
    }

    pub(crate) fn merged(mut self, other: Self) -> Self {
        self.bytes = self.bytes.saturating_add(other.bytes);
        for (name, more) in other.frames {
            let count = self.frames.entry(name).or_default();
            *count = count.saturating_add(more);
        }
        self.trade_delays.merge(&other.trade_delays);
        self.value_delays.merge(&other.value_delays);
        self.book_delays.merge(&other.book_delays);
        self.gaps = self.gaps.saturating_add(other.gaps);
        self.wrong_books = self.wrong_books.saturating_add(other.wrong_books);
        self.leaks = self.leaks.saturating_add(other.leaks);
        for (name, more) in other.closed {
            let count = self.closed.entry(name).or_default();
            *count = count.saturating_add(more);
        }
        self.failed = self.failed.saturating_add(other.failed);
        self.ready = self.ready.saturating_add(other.ready);
        self.last_ready = self.last_ready.max(other.last_ready);
        self.came_back = self.came_back.saturating_add(other.came_back);
        self.slow_age_ns = self.slow_age_ns.max(other.slow_age_ns);
        self.slow_round = self.slow_round.max(other.slow_round);
        self.slow_buffer = self.slow_buffer.max(other.slow_buffer);
        self.has_slow_private |= other.has_slow_private;
        self.got = self.got.plus(other.got);
        self.owed = self.owed.plus(other.owed);
        self.starved = self.starved.saturating_add(other.starved);
        self.outdated = self.outdated.saturating_add(other.outdated);
        self.example = self.example.or(other.example);
        self
    }

    /// One line of `name=value`.
    pub(crate) fn summary(&self, seconds: u64, connecting: Instant) -> String {
        let each_second = |count: u64| count.checked_div(seconds).unwrap_or(0);
        let frames = |name| each_second(self.frames.get(name).copied().unwrap_or(0));
        let ready = self.last_ready;
        let ready = ready.map(|at| at.saturating_duration_since(connecting).as_millis());
        let closed: Vec<_> = self
            .closed
            .iter()
            .map(|(k, n)| format!("{k}x{n}"))
            .collect();
        let [values, books, trades] = self.got.percent_of(self.owed);
        format!(
            "ready={} all_ready_ms={} values/s={} books/s={} trades/s={} others/s={} KB/s={} trade_delay_ms={} value_delay_ms={} book_delay_ms={} slow_trade_delay_ms={} slow_value_delay_ms={} slow_book_delay_ms={} slow_oldest_ms={} slow_need_ms={} served={values}%/{books}%/{trades}% starved={} outdated={} came_back={} gaps={} wrong_books={} leaks={} failed={} closed=[{}]",
            self.ready,
            ready.unwrap_or(0),
            frames("values"),
            frames("books"),
            frames("trades"),
            frames("others"),
            each_second(self.bytes) / 1000,
            self.trade_delays.healthy.summary(),
            self.value_delays.healthy.summary(),
            self.book_delays.healthy.summary(),
            self.trade_delays.slow.summary(),
            self.value_delays.slow.summary(),
            self.book_delays.slow.summary(),
            self.slow_age_ns / 1_000_000,
            self.slow_need_ms(),
            self.starved,
            self.outdated,
            self.came_back,
            self.gaps,
            self.wrong_books,
            self.leaks,
            self.failed,
            closed.join(",")
        )
    }

    /// How late the values of a slow client are at most if the gateway does all it can. Half of
    /// the line may belong to private data, and half of the rest to trades, so all values and
    /// books need two or four times their size, and what is queued already goes first.
    fn slow_need_ms(&self) -> u64 {
        let queues = QUEUES.saturating_add(self.slow_buffer);
        let times = if self.has_slow_private { 4 } else { 2 };
        let bytes = self.slow_round.saturating_mul(times).saturating_add(queues);
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        let interval = u64::try_from(SLOW_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        let each = u64::try_from(SLOW_BYTES).unwrap_or(u64::MAX);
        bytes
            .saturating_mul(interval)
            .checked_div(each)
            .unwrap_or(u64::MAX)
    }

    /// Whether values or books of slow clients came later than allowed or stopped coming.
    fn let_slow_wait(&self, limit: Option<SlowLimit>) -> bool {
        let limit = match limit {
            None => return false,
            Some(SlowLimit::Millis(limit)) => limit,
            // A computer with much to do takes the bytes later than planned.
            Some(SlowLimit::OwnLine) => self.slow_need_ms().saturating_mul(3) / 2,
        };
        let late = [&self.value_delays.slow, &self.book_delays.slow];
        let is_late = late.iter().any(|delays| !delays.is_within(limit));
        is_late || self.slow_age_ns / 1_000_000 > limit
    }

    /// An error if the gateway did something wrong or did too little.
    pub(crate) fn verdict(&self, limits: Limits) -> Result<()> {
        let [values, books, trades] = self.got.percent_of(self.owed);
        let is_late = |late: &Late| !late.healthy.is_within(limits.delay_ms);
        let checks = [
            (self.leaks > 0, "a client got what its user may not see"),
            (self.wrong_books > 0, "a client got an incomplete book"),
            (
                self.failed > 0,
                "clients were closed without a reason or not served",
            ),
            (self.gaps > 0, "healthy clients lost trades"),
            (values < limits.served, "too few values"),
            (books < limits.served, "too few books"),
            (trades < limits.trades, "too few trades"),
            (self.starved > 0, "some healthy clients got far too little"),
            (
                self.outdated > 0,
                "the last change of an instrument did not arrive",
            ),
            (is_late(&self.trade_delays), "trades were too late"),
            (is_late(&self.value_delays), "values were too late"),
            (is_late(&self.book_delays), "books were too late"),
            (
                self.let_slow_wait(limits.slow_delay_ms),
                "slow clients waited longer than their lines need",
            ),
        ];
        let failed = checks.iter().filter(|(is_wrong, _)| *is_wrong);
        let failed: Vec<_> = failed.map(|&(_, what)| what).collect();
        if failed.is_empty() {
            return Ok(());
        }
        let example = self.example.as_deref();
        let example = example.map_or_else(String::new, |path| format!(" (such as {path})"));
        bail!("{}{example}", failed.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits {
        served: 80,
        trades: 95,
        delay_ms: 500,
        slow_delay_ms: Some(SlowLimit::OwnLine),
    };
    const MS: u64 = 1_000_000;
    const WHOLE: Counts = count(1_000, 1_000, 1_000);

    const fn count(values: u64, books: u64, trades: u64) -> Counts {
        Counts {
            values,
            books,
            trades,
        }
    }

    #[test]
    fn quantiles_are_the_upper_ends_of_the_steps() {
        let mut delays = Delays::new(STEP_US);
        assert_eq!(delays.summary(), "none/none/none");
        for millis in 0..100 {
            delays.add(millis * MS);
        }
        assert_eq!(delays.summary(), "50.05/99.05/99.05");
        assert!(delays.is_within(100) && !delays.is_within(99));
        delays.add(u64::MAX);
        assert_eq!(delays.quantile(1000), Some(10_000.0));
    }

    #[test]
    fn a_delay_counts_from_the_first_change_that_was_left_out() {
        // Changes every 50 ms.
        let delay = |before, updated, now| {
            let mut stats = Stats::new(20);
            stats.is_measuring = true;
            stats.value_delay(now * MS, before * MS, updated * MS, true);
            let quantile = stats.value_delays.healthy.quantile(500);
            format!("{:.2}", quantile.unwrap())
        };
        assert_eq!(delay(100, 150, 152), "2.05");
        assert_eq!(delay(100, 160, 162), "2.05", "the source was late");
        assert_eq!(delay(100, 1_150, 1_152), "1002.05");
        let mut stats = Stats::new(20);
        stats.is_measuring = true;
        // Values and books of 128 KiB on 80 KiB a second, half of it for trades, and the queues.
        stats.slow_round = 128 * 1024;
        stats.slow_buffer = 32 * 1024;
        assert_eq!(stats.slow_need_ms(), 5_200);
        stats.value_delay(7_000 * MS, 1, 6_990 * MS, false);
        assert!(stats.verdict(LIMITS).is_ok(), "its line needs that long");
        assert_eq!(stats.value_delays.slow.total, 1);
        // Then private data has half of the line, and trades a quarter.
        stats.has_slow_private = true;
        assert_eq!(stats.slow_need_ms(), 8_400);
    }

    #[test]
    fn everything_that_is_wrong_or_missing_is_an_error() {
        type Add = fn(&mut Stats);
        let all_is_well = || {
            let mut stats = Stats::new(20);
            stats.is_measuring = true;
            stats.settle(WHOLE, WHOLE);
            stats.trade_delay(499 * MS, true);
            stats
        };
        assert!(all_is_well().verdict(LIMITS).is_ok());
        let errors: [(&str, Add); 14] = [
            ("may not see", |s| s.leaks(1)),
            ("incomplete", |s| s.wrong_book(true)),
            ("closed", |s| s.failed = 1),
            ("lost trades", |s| s.gap(true)),
            ("few values", |s| s.settle(count(590, 1_000, 1_000), WHOLE)),
            ("few books", |s| s.settle(count(1_000, 590, 1_000), WHOLE)),
            ("few trades", |s| s.settle(count(1_000, 1_000, 890), WHOLE)),
            ("last change", |s| s.outdated = 1),
            ("trades were too late", |s| s.trade_delay(502 * MS, true)),
            ("values were too late", |s| {
                s.value_delay(502 * MS + 50 * MS, 1, 50 * MS, true);
            }),
            ("books were too late", |s| {
                s.book_delay(502 * MS + 50 * MS, 1, 50 * MS, true);
            }),
            ("slow clients waited", |s| {
                s.value_delay(9_000 * MS, 1, 8_990 * MS, false);
            }),
            ("slow clients waited", |s| {
                s.book_delay(9_000 * MS, 1, 8_990 * MS, false);
            }),
            ("slow clients waited", |s| s.slow_age(9_000 * MS)),
        ];
        for (expected, add) in errors {
            let mut stats = Stats::new(20);
            stats.is_measuring = true;
            add(&mut stats);
            let error = all_is_well().merged(stats).verdict(LIMITS).unwrap_err();
            assert!(error.to_string().contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn a_book_has_the_time_of_the_values_before_it() {
        let mut clock = Clock::default();
        for (seq, time) in [(10, 5 * MS), (12, 5 * MS + 1), (9, 7 * MS), (20, 7 * MS)] {
            clock.note(seq, time);
        }
        let times = [9, 10, 19, 20, 99].map(|seq| clock.time_of(seq));
        let (early, late) = (Some(5 * MS), Some(7 * MS));
        assert_eq!(times, [None, early, early, late, late]);
    }

    #[test]
    fn one_client_without_data_is_not_hidden_by_the_others() {
        let owed = |values| Counts {
            values,
            books: 0,
            trades: 0,
        };
        let mut stats = Stats::new(20);
        for _ in 0..100 {
            stats.settle(owed(100), owed(100));
        }
        stats.settle(owed(0), owed(ENOUGH - 1));
        assert!(stats.verdict(LIMITS).is_ok(), "too little to tell");
        stats.settle(owed(0), owed(100));
        let error = stats.verdict(LIMITS).unwrap_err().to_string();
        assert!(error.contains("far too little"), "{error}");
    }
}
