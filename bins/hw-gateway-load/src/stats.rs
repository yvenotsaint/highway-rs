//! What the clients count, and what of it is an error.

use std::collections::BTreeMap;
use std::time::Instant;

use anyhow::{ensure, Result};
use hw_proto::MsgType;

use crate::session::{Phase, Session};

/// Delays are counted in steps of 50 microseconds, up to 10 seconds.
const STEP_NS: u64 = 50_000;
const STEPS: usize = 200_000;

/// The code with which the gateway ends a connection after a change of the rules.
const ACCESS_CHANGED: u16 = 4014;

struct Delays {
    counts: Vec<u64>,
    total: u64,
}

impl Delays {
    fn new() -> Self {
        Self {
            counts: vec![0; STEPS],
            total: 0,
        }
    }

    fn add(&mut self, nanos: u64) {
        let step = usize::try_from(nanos / STEP_NS).unwrap_or(usize::MAX);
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
    fn quantile(&self, per_mille: u64) -> String {
        if self.total == 0 {
            return "none".into();
        }
        let goal = self.total.saturating_mul(per_mille) / 1000;
        let mut seen = 0_u64;
        for (step, count) in (1_u32..).zip(&self.counts) {
            seen = seen.saturating_add(*count);
            if seen > goal || seen == self.total {
                return format!("{:.2}", f64::from(step) * 0.05);
            }
        }
        "more".into()
    }

    fn summary(&self) -> String {
        let [half, most, nearly_all] = [500, 990, 999].map(|q| self.quantile(q));
        format!("{half}/{most}/{nearly_all}")
    }
}

pub(crate) struct Stats {
    /// What arrives before the measurement does not count, except errors.
    pub(crate) is_measuring: bool,
    bytes: u64,
    frames: BTreeMap<&'static str, u64>,
    trade_delays: Delays,
    value_delays: Delays,
    gaps: u64,
    wrong_books: u64,
    leaks: usize,
    /// Connections at the end that are no longer open, by client and code.
    closed: BTreeMap<String, usize>,
    /// Healthy clients that lost their connection or never got all answers.
    failed: usize,
    ready: usize,
    last_ready: Option<Instant>,
}

impl Stats {
    pub(crate) fn new() -> Self {
        Self {
            is_measuring: false,
            bytes: 0,
            frames: BTreeMap::new(),
            trade_delays: Delays::new(),
            value_delays: Delays::new(),
            gaps: 0,
            wrong_books: 0,
            leaks: 0,
            closed: BTreeMap::new(),
            failed: 0,
            ready: 0,
            last_ready: None,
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

    pub(crate) fn trade_delay(&mut self, nanos: u64) {
        if self.is_measuring {
            self.trade_delays.add(nanos);
        }
    }

    pub(crate) fn value_delay(&mut self, nanos: u64) {
        if self.is_measuring {
            self.value_delays.add(nanos);
        }
    }

    pub(crate) fn gap(&mut self, is_gap: bool) {
        self.gaps = self.gaps.saturating_add(u64::from(is_gap));
    }

    pub(crate) fn wrong_book(&mut self, is_wrong: bool) {
        self.wrong_books = self.wrong_books.saturating_add(u64::from(is_wrong));
    }

    pub(crate) fn leaks(&mut self, count: usize) {
        self.leaks = self.leaks.saturating_add(count);
    }

    pub(crate) fn count_session(&mut self, session: &Session) {
        self.ready = self
            .ready
            .saturating_add(usize::from(session.ready_at.is_some()));
        self.last_ready = self.last_ready.max(session.ready_at);
        // A real client connects again: the gateway asks for it when private data has begun
        // before the gateway knew of the right.
        let is_asked_back =
            session.plan.is_private && session.phase == Phase::Closed(Some(ACCESS_CHANGED));
        let is_served = session.phase == Phase::Open || is_asked_back;
        let has_failed = !is_served || session.ready_at.is_none() || session.lacks_private();
        if session.is_healthy() && has_failed {
            self.failed = self.failed.saturating_add(1);
        }
        if let Phase::Closed(code) = session.phase {
            let code = code.map_or_else(|| "none".into(), |code| code.to_string());
            let name = format!("{:?}:{code}", session.plan.kind);
            let count = self.closed.entry(name).or_default();
            *count = count.saturating_add(1);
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
        format!(
            "ready={} all_ready_ms={} values/s={} books/s={} trades/s={} others/s={} KB/s={} trade_delay_ms={} value_delay_ms={} gaps={} wrong_books={} leaks={} failed={} closed=[{}]",
            self.ready,
            ready.unwrap_or(0),
            frames("values"),
            frames("books"),
            frames("trades"),
            frames("others"),
            each_second(self.bytes) / 1000,
            self.trade_delays.summary(),
            self.value_delays.summary(),
            self.gaps,
            self.wrong_books,
            self.leaks,
            self.failed,
            closed.join(",")
        )
    }

    /// An error if the gateway did something that load never excuses.
    pub(crate) fn verdict(&self, needs_whole_books: bool) -> Result<()> {
        ensure!(self.leaks == 0, "a client got what its user may not see");
        ensure!(
            self.wrong_books == 0 || !needs_whole_books,
            "a client got an incomplete book"
        );
        ensure!(
            self.failed == 0,
            "healthy clients were closed or not served"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_are_the_upper_ends_of_the_steps() {
        let mut delays = Delays::new();
        assert_eq!(delays.summary(), "none/none/none");
        for millis in 0..100 {
            delays.add(millis * 1_000_000);
        }
        assert_eq!(delays.summary(), "50.05/99.05/99.05");
        delays.add(u64::MAX);
        assert_eq!(delays.quantile(990), "99.05");
        assert_eq!(delays.quantile(1000), "10000.00");
    }

    #[test]
    fn leaks_wrong_books_and_lost_clients_are_errors() {
        assert!(Stats::new().verdict(true).is_ok());
        let errors: [fn(&mut Stats); 3] =
            [|s| s.leaks(1), |s| s.wrong_book(true), |s| s.failed = 1];
        for add in errors {
            let mut stats = Stats::new();
            add(&mut stats);
            assert!(Stats::new().merged(stats).verdict(true).is_err());
        }
    }
}
