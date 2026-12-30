//! How often things happen, and what belongs to one connection.

use super::{
    json, later, BTreeMap, BTreeSet, Conn, Duration, Instant, Method, Part, Schedule, Value,
    VecDeque,
};

/// How often everything happens.
#[derive(Debug)]
pub(crate) struct Pace {
    /// `hw-core` wants a sign of life at least once per second.
    pub(crate) beat: Duration,
    /// The key. The client can change its rights at any time.
    pub(crate) check: Duration,
    /// Without a good check for so long, nobody knows what the key may do.
    pub(crate) longest_trust: Duration,
    pub(crate) positions: Duration,
    pub(crate) balances: Duration,
    /// Between two questions of one kind. Two answers that both lack a position close it.
    pub(crate) gap: Duration,
    /// For each answer.
    pub(crate) patience: Duration,
    /// Without any message for so long, the connection is dead.
    pub(crate) silence: Duration,
    /// Before the next connection: at random between these two, then twice as long each time.
    pub(crate) retry: [Duration; 2],
    pub(crate) longest_retry: Duration,
    /// After a refused key.
    pub(crate) refused: Duration,
    /// The time of the exchange.
    pub(crate) time: Duration,
    /// Between the starts of two logins.
    pub(crate) start: Duration,
    /// After a message about a position, a lock or a liquidation, the loads follow so soon.
    pub(crate) after_news: Duration,
    /// After so long without an accepted answer, one is accepted although messages are newer.
    pub(crate) accept_anyway: Duration,
    /// Between two questions for a currency that keeps failing: the first and the longest wait.
    pub(crate) proof_retry: [Duration; 2],
    /// So long after a wait for too many requests, the waits begin again with the first.
    pub(crate) calm: Duration,
}

pub(crate) const PACE: Pace = Pace {
    beat: Duration::from_millis(250),
    check: Duration::from_secs(60),
    longest_trust: Duration::from_secs(600),
    positions: Duration::from_secs(5),
    balances: Duration::from_secs(10),
    gap: Duration::from_secs(1),
    patience: Duration::from_secs(5),
    silence: Duration::from_secs(45),
    retry: [Duration::from_secs(1), Duration::from_secs(5)],
    longest_retry: Duration::from_secs(60),
    refused: Duration::from_secs(600),
    time: Duration::from_secs(300),
    start: Duration::from_millis(500),
    after_news: Duration::from_millis(500),
    accept_anyway: Duration::from_secs(60),
    proof_retry: [Duration::from_secs(10), Duration::from_secs(300)],
    calm: Duration::from_secs(600),
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Job {
    /// The answer to the server's question whether we are there.
    Test,
    Subscribe,
    Time,
    Check,
    Locks,
    Positions,
    Balances,
    /// A currency that the list of balances lacks.
    Proof(String),
}

impl Job {
    pub(super) fn method(&self) -> Method {
        match self {
            Self::Test => Method::Test,
            Self::Subscribe => Method::Subscribe,
            Self::Time => Method::GetTime,
            Self::Check => Method::ListApiKeys,
            Self::Locks => Method::GetUserLocks,
            Self::Positions => Method::GetPositions,
            Self::Balances => Method::GetAccountSummaries,
            Self::Proof(_) => Method::GetAccountSummary,
        }
    }

    /// The currency of a question about one; else empty.
    pub(super) fn currency(&self) -> &str {
        match self {
            Self::Proof(currency) => currency,
            Self::Test
            | Self::Subscribe
            | Self::Time
            | Self::Check
            | Self::Locks
            | Self::Positions
            | Self::Balances => "",
        }
    }

    pub(super) fn params(&self) -> Value {
        match self {
            Self::Positions => json!({"currency": "any"}),
            Self::Proof(currency) => json!({"currency": currency}),
            // Its parameters depend on the account.
            Self::Subscribe
            | Self::Test
            | Self::Time
            | Self::Check
            | Self::Locks
            | Self::Balances => json!({}),
        }
    }
}

pub(super) struct Pending {
    pub(super) job: Job,
    pub(super) asked: Instant,
    pub(super) deadline: Instant,
}

/// What belongs to one connection.
pub(super) struct Link {
    pub(super) conn: Conn,
    pub(super) uid: String,
    pub(super) pending: BTreeMap<u64, Pending>,
    pub(super) queue: VecDeque<Job>,
    pub(super) schedules: BTreeMap<Job, Schedule>,
    pub(super) failures: BTreeMap<Job, u32>,
    pub(super) heard: Instant,
    pub(super) checked: Instant,
    pub(super) renew: Instant,
    /// The parts that have had a good answer.
    pub(super) got: BTreeSet<Part>,
    pub(super) channels: Vec<&'static str>,
    /// A message has come before the first answers.
    pub(super) is_early: bool,
    /// Loads that are due because of a message.
    pub(super) soon: BTreeMap<Job, Instant>,
}

impl Link {
    /// Whether every part that is shown has had a good answer. Before that nothing of the
    /// stream is published.
    pub(super) fn is_loaded(&self) -> bool {
        let needs_positions = self.schedules.contains_key(&Job::Positions);
        self.got.contains(&Part::Balances)
            && (!needs_positions || self.got.contains(&Part::Positions))
    }

    pub(super) fn load_soon(&mut self, job: Job, wait: Duration) {
        let at = later(Instant::now(), wait);
        self.soon.entry(job).or_insert(at);
    }

    pub(super) fn load_both(&mut self, wait: Duration) {
        self.load_soon(Job::Positions, wait);
        self.load_soon(Job::Balances, wait);
    }

    /// Load again what a message has made doubtful, once everything has been loaded.
    pub(super) fn got(&mut self, part: Part) {
        self.got.insert(part);
        if self.is_early && self.is_loaded() {
            self.is_early = false;
            self.load_both(Duration::ZERO);
        }
    }
}
