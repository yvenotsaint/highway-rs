//! One login: connects, checks its key, asks again and again for its positions and balances,
//! and publishes them. Losing the connection makes the whole account stale at once, because
//! everything comes over it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_accounts::Scope;
use hw_crypto_priv::{Schedule, Table};
use hw_publisher::Publisher;
use log::{info, warn};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::api::{action, Action, Method, CALL_WEIGHT};
use crate::book::{Book, Stamp};
use crate::client::{end_of, lost, Answer, Conn, End, Incoming, Refusal};
use crate::holding::{Holding, Part};
use crate::login::{dial, Api, Ready};
use crate::rows::{positions, summaries, summary, Lookup};

/// Requests of the running connection are numbered from here, above those of a login.
const FIRST_NUMBER: u64 = 1_000;
/// This many failed calls of one kind in a row end the connection.
const FAILURES: u32 = 3;
/// A new connection is opened after this share of the token's life, in percent.
const RENEW_PERCENT: u32 = 80;
const TOO_MANY_WAITS: [u64; 5] = [5, 10, 20, 40, 60];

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
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Job {
    /// The answer to the server's question whether we are there.
    Test,
    Time,
    Check,
    Locks,
    Positions,
    Balances,
    /// A currency that the list of balances lacks.
    Proof(String),
}

impl Job {
    fn method(&self) -> Method {
        match self {
            Self::Test => Method::Test,
            Self::Time => Method::GetTime,
            Self::Check => Method::ListApiKeys,
            Self::Locks => Method::GetUserLocks,
            Self::Positions => Method::GetPositions,
            Self::Balances => Method::GetAccountSummaries,
            Self::Proof(_) => Method::GetAccountSummary,
        }
    }

    fn params(&self) -> Value {
        match self {
            Self::Positions => json!({"currency": "any"}),
            Self::Proof(currency) => json!({"currency": currency}),
            Self::Test | Self::Time | Self::Check | Self::Locks | Self::Balances => json!({}),
        }
    }
}

struct Pending {
    job: Job,
    asked: Instant,
    deadline: Instant,
}

/// What belongs to one connection.
struct Link {
    conn: Conn,
    uid: String,
    pending: BTreeMap<u64, Pending>,
    queue: VecDeque<Job>,
    schedules: BTreeMap<Job, Schedule>,
    failures: BTreeMap<Job, u32>,
    heard: Instant,
    checked: Instant,
    renew: Instant,
    /// The parts that have had a good answer.
    got: BTreeSet<Part>,
}

/// Where the values go. Without an account there is no path for them yet.
enum Output {
    Waiting(Option<Publisher>),
    Account(Table<Holding>),
}

pub(crate) struct Session {
    api: Arc<Api>,
    pace: &'static Pace,
    output: Output,
    book: Book,
    link: Option<Link>,
    dials: JoinSet<Result<Ready, End>>,
    /// Loads of the list of instruments.
    lists: JoinSet<()>,
    dial_at: Instant,
    retry: Option<Duration>,
    too_many: usize,
    was_unauthorized: bool,
    /// The number of the last request or message.
    number: u64,
    problem: Option<String>,
}

/// Waits for the next message, forever without a connection. It can be cancelled without a loss.
async fn next_message(link: &mut Option<Link>) -> Result<Incoming, End> {
    match link {
        Some(link) => link.conn.next().await,
        None => std::future::pending().await,
    }
}

impl Session {
    /// `number` is the place of the login in the settings.
    pub(crate) fn new(api: Api, out: Publisher, pace: &'static Pace, number: u32) -> Self {
        Self {
            api: Arc::new(api),
            output: Output::Waiting(Some(out)),
            book: Book::default(),
            link: None,
            dials: JoinSet::new(),
            lists: JoinSet::new(),
            dial_at: later(Instant::now(), pace.start.saturating_mul(number)),
            retry: None,
            too_many: 0,
            was_unauthorized: false,
            number: FIRST_NUMBER,
            problem: None,
            pace,
        }
    }

    /// Ends only with an error, which is a mistake in the program or its settings.
    pub(crate) async fn run(mut self) -> Result<()> {
        let mut beat = tokio::time::interval(self.pace.beat);
        beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let api = Arc::clone(&self.api);
        loop {
            let has_queue = self.link.as_ref().is_some_and(|l| !l.queue.is_empty());
            tokio::select! {
                // CANCEL-SAFE: `tick`, `join_next` and `next` lose nothing when another one
                // wins, and `take` counts only when it ends.
                _ = beat.tick() => self.tick(),
                Some(done) = self.dials.join_next() => self.dialed(done)?,
                Some(_) = self.lists.join_next() => self.hurry(&Job::Positions),
                message = next_message(&mut self.link) => self.receive(message).await,
                taken = api.shared.budget.take(CALL_WEIGHT), if has_queue => {
                    taken?;
                    self.send_next().await;
                }
            }
            // It may wait a moment for room in the ring.
            tokio::task::block_in_place(|| self.service())?;
        }
    }

    fn service(&mut self) -> Result<()> {
        let (is_sent, ring_user) = match &mut self.output {
            Output::Waiting(Some(out)) => (out.service(), out.ring_user()),
            Output::Waiting(None) => (true, None),
            Output::Account(table) => (table.service(), table.ring_user()),
        };
        if let Some(pid) = ring_user {
            let name = &self.api.name;
            bail!("login {name}: process {pid} already writes to its ring; each needs its own");
        }
        if !is_sent {
            log::debug!("[{}] the ring has no room or no hw-core", self.api.name);
        }
        Ok(())
    }

    fn tick(&mut self) {
        let now = Instant::now();
        let is_dialing = !self.dials.is_empty();
        let renew = self.link.as_ref().is_some_and(|link| link.renew <= now);
        if !is_dialing && self.dial_at <= now && (self.link.is_none() || renew) {
            let api = Arc::clone(&self.api);
            self.dials.spawn(dial(api, self.pace.patience));
        }
        if self.link.is_none() {
            return;
        }
        if let Err(end) = self.watch(now) {
            self.stop(end);
            return;
        }
        self.plan(now);
        self.check_age();
        self.load_list();
    }

    /// Notice what has not come for too long.
    fn watch(&mut self, now: Instant) -> Result<(), End> {
        let Some(link) = &mut self.link else {
            return Ok(());
        };
        if link.heard.elapsed() > self.pace.silence {
            return Err(lost("nothing has come for too long"));
        }
        if link.checked.elapsed() > self.pace.longest_trust {
            return Err(lost("the key could not be checked for too long"));
        }
        let late: Vec<u64> = link
            .pending
            .iter()
            .filter(|(_, pending)| pending.deadline <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in late {
            let pending = self.link.as_mut().and_then(|l| l.pending.remove(&id));
            if let Some(pending) = pending {
                self.failed(pending.job, "no answer in time")?;
            }
        }
        Ok(())
    }

    fn plan(&mut self, now: Instant) {
        let Some(link) = &mut self.link else {
            return;
        };
        for (job, schedule) in &mut link.schedules {
            if schedule.due().is_some_and(|due| due <= now) {
                schedule.begin();
                link.queue.push_back(job.clone());
            }
        }
    }

    fn check_age(&mut self) {
        let (Some(link), Output::Account(table)) = (&self.link, &mut self.output) else {
            return;
        };
        for (job, part) in [
            (Job::Positions, Part::Positions),
            (Job::Balances, Part::Balances),
        ] {
            if let Some(schedule) = link.schedules.get(&job) {
                table.check_silence(part, schedule.stretch());
            }
        }
    }

    fn load_list(&mut self) {
        if !self.lists.is_empty() || !self.api.shared.instruments.is_due() {
            return;
        }
        let api = Arc::clone(&self.api);
        self.lists.spawn(async move {
            let shared = &api.shared;
            if let Err(problem) = shared.instruments.refresh(&shared.lists).await {
                warn!("[{}] {problem}", api.name);
            }
        });
    }

    async fn send_next(&mut self) {
        let job = self.link.as_mut().and_then(|link| link.queue.pop_front());
        if let Some(job) = job {
            self.send(job).await;
        }
    }

    async fn send(&mut self, job: Job) {
        let Some(link) = &mut self.link else {
            return;
        };
        self.number = self.number.saturating_add(1);
        let (id, asked) = (self.number, Instant::now());
        let (method, params) = (job.method(), job.params());
        let pending = Pending {
            job,
            asked,
            deadline: later(asked, self.pace.patience),
        };
        link.pending.insert(id, pending);
        if let Err(end) = link.conn.send(id, method, params).await {
            self.stop(end);
        }
    }

    async fn receive(&mut self, message: Result<Incoming, End>) {
        let Some(link) = &mut self.link else {
            return;
        };
        link.heard = Instant::now();
        let outcome = match message {
            Ok(Incoming::Answer(answer)) => self.answer(answer),
            Ok(Incoming::TestRequest) => {
                // It goes out at once, without a wait for the limit: the server ends a
                // connection that is silent.
                self.send(Job::Test).await;
                Ok(())
            }
            Ok(Incoming::Notice { .. } | Incoming::Other) => Ok(()),
            Err(end) => Err(end),
        };
        if let Err(end) = outcome {
            self.stop(end);
        }
    }

    fn answer(&mut self, answer: Answer) -> Result<(), End> {
        let pending = self
            .link
            .as_mut()
            .and_then(|l| l.pending.remove(&answer.id));
        let Some(pending) = pending else {
            warn!(
                "[{}] an answer without a waiting request; ignored",
                self.api.name
            );
            return Ok(());
        };
        let (job, id) = (pending.job, answer.id);
        match answer.result {
            Ok(result) => self.take(job, &result, id, pending.asked),
            Err(error) => self.error(job, &error),
        }
    }

    fn error(&mut self, job: Job, error: &Refusal) -> Result<(), End> {
        let method = job.method();
        let reason = format!("{} failed with code {}", method.name(), error.code);
        // For one currency, only the connection matters; the coin stays stale.
        let is_fatal = !matches!(job, Job::Proof(_)) || action(error.code) != Action::OurFault;
        match end_of(method, error).filter(|_| is_fatal) {
            Some(end) => Err(end),
            None => self.failed(job, &reason),
        }
    }

    /// A call has brought no result.
    fn failed(&mut self, job: Job, reason: &str) -> Result<(), End> {
        warn!("[{}] {job:?}: {reason}", self.api.name);
        let Some(link) = &mut self.link else {
            return Ok(());
        };
        if let Some(schedule) = link.schedules.get_mut(&job) {
            schedule.failed();
        }
        let count = link.failures.entry(job.clone()).or_default();
        *count = count.saturating_add(1);
        let is_last = *count >= FAILURES;
        if let Output::Account(table) = &mut self.output {
            match &job {
                Job::Positions => self.book.positions_failed(table),
                Job::Proof(currency) => self.book.prove(table, currency, None, 0),
                Job::Test | Job::Time | Job::Check | Job::Locks | Job::Balances => {}
            }
        }
        match job {
            // The last measured time is still good.
            Job::Test | Job::Time | Job::Locks => Ok(()),
            _ if is_last => Err(End::Lost(format!(
                "{job:?} failed {FAILURES} times in a row"
            ))),
            _ => Ok(()),
        }
    }

    fn succeeded(&mut self, job: &Job) {
        let used = self.api.shared.budget.used_percent();
        let Some(link) = &mut self.link else {
            return;
        };
        link.failures.remove(job);
        if let Some(schedule) = link.schedules.get_mut(job) {
            schedule.succeeded(used);
        }
        let unknown = self.api.shared.directory.unknown_count();
        if let Output::Account(table) = &mut self.output {
            table.set_unknown_codes(unknown);
        }
    }

    /// A good answer.
    fn take(&mut self, job: Job, result: &RawValue, id: u64, asked: Instant) -> Result<(), End> {
        let stamp = Stamp {
            mark: id,
            asked,
            newest: self.number,
        };
        let is_understood = match &job {
            Job::Test => true,
            Job::Time => self.api.set_time(result, asked).is_ok(),
            Job::Check => return self.checked(&job, result),
            Job::Locks => self.locks(result),
            Job::Positions => self.take_positions(result, stamp)?,
            Job::Balances => self.take_balances(result, stamp),
            Job::Proof(currency) => self.take_proof(currency, result, id),
        };
        if is_understood {
            self.succeeded(&job);
            Ok(())
        } else {
            self.failed(job, "the answer is not understood")
        }
    }

    fn checked(&mut self, job: &Job, result: &RawValue) -> Result<(), End> {
        let checked = self.api.check_keys(result);
        checked.map_err(|problem| End::Refused(problem.to_string()))?;
        if let Some(link) = &mut self.link {
            link.checked = Instant::now();
        }
        self.succeeded(job);
        Ok(())
    }

    /// Locks are only told in the log.
    fn locks(&mut self, result: &RawValue) -> bool {
        #[derive(Deserialize)]
        struct Lock {
            currency: String,
            #[serde(alias = "enabled")]
            locked: bool,
        }
        let Ok(locks) = serde_json::from_str::<Vec<Lock>>(result.get()) else {
            return false;
        };
        let is_name = |name: &str| name.bytes().all(|byte| byte.is_ascii_alphanumeric());
        for lock in locks.iter().filter(|l| l.locked && is_name(&l.currency)) {
            info!(
                "[{}] {} is locked at the exchange",
                self.api.name, lock.currency
            );
        }
        true
    }

    fn take_positions(&mut self, result: &RawValue, at: Stamp) -> Result<bool, End> {
        let (Some(link), Output::Account(table)) = (&mut self.link, &mut self.output) else {
            return Ok(true);
        };
        let Ok(rows) = serde_json::from_str::<Vec<&RawValue>>(result.get()) else {
            return Ok(false);
        };
        let parsed = lookup(&self.api, |lookup| positions(&rows, &link.uid, lookup));
        let parsed = parsed.map_err(|_| lost("a position is about another account"))?;
        if parsed.has_unknown {
            self.api.shared.instruments.want();
        }
        let corrections = self.book.positions(table, parsed, at);
        link.got.insert(Part::Positions);
        let is_unsettled = !table.is_loaded() || table.is_in_doubt(Part::Positions);
        if is_unsettled {
            self.hurry(&Job::Positions);
        }
        if corrections.reopened > 0 {
            warn!(
                "[{}] positions came back after they were closed",
                self.api.name
            );
        }
        Ok(true)
    }

    fn take_balances(&mut self, result: &RawValue, at: Stamp) -> bool {
        #[derive(Deserialize)]
        struct Answer<'a> {
            #[serde(borrow)]
            summaries: Vec<&'a RawValue>,
        }
        let (Some(link), Output::Account(table)) = (&mut self.link, &mut self.output) else {
            return true;
        };
        let Ok(answer) = serde_json::from_str::<Answer<'_>>(result.get()) else {
            return false;
        };
        let parsed = lookup(&self.api, |lookup| summaries(&answer.summaries, lookup));
        let places = self.api.shared.settings.places("USDC");
        for currency in self.book.balances(table, parsed, at, places) {
            let job = Job::Proof(currency);
            let is_asked = link.pending.values().any(|p| p.job == job);
            if !is_asked && !link.queue.contains(&job) {
                link.queue.push_back(job);
            }
        }
        link.got.insert(Part::Balances);
        true
    }

    fn take_proof(&mut self, currency: &str, result: &RawValue, mark: u64) -> bool {
        let Output::Account(table) = &mut self.output else {
            return true;
        };
        let coin = lookup(&self.api, |lookup| summary(result, lookup));
        let is_understood = coin.is_some();
        self.book.prove(table, currency, coin, mark);
        is_understood
    }

    fn hurry(&mut self, job: &Job) {
        let schedule = self.link.as_mut().and_then(|l| l.schedules.get_mut(job));
        if let Some(schedule) = schedule {
            schedule.hurry();
        }
    }

    fn dialed(&mut self, done: Result<Result<Ready, End>, JoinError>) -> Result<()> {
        let Ok(done) = done else {
            bail!("a login has ended the program: {:?}", done.err());
        };
        match done {
            Ok(ready) => self.connected(ready),
            // The old connection goes on; try again later.
            Err(end) if self.link.is_some() => {
                self.dial_at = later(Instant::now(), self.pace.longest_retry);
                warn!("[{}] no new connection: {end}", self.api.name);
            }
            Err(end) => self.stop(end),
        }
        Ok(())
    }

    fn connected(&mut self, ready: Ready) {
        let name = &self.api.name;
        if let Output::Waiting(out) = &mut self.output {
            let Some(out) = out.take() else {
                return;
            };
            let account = &ready.account;
            info!("[{name}] reads {}.{}", account.owner(), account.name());
            let parts = [Part::Positions, Part::Balances];
            self.output = Output::Account(Table::new(name, account, out, &parts));
        }
        info!("[{name}] logged in with a key that can only read");
        // Over a renewed token the values stay as they are.
        if let (None, Output::Account(table)) = (&self.link, &mut self.output) {
            table.begin();
        }
        self.problem = None;
        self.retry = None;
        self.link = Some(self.link_of(ready));
    }

    fn link_of(&self, ready: Ready) -> Link {
        let now = Instant::now();
        let pace = self.pace;
        let done = |interval| {
            let mut schedule = Schedule::new(interval, pace.gap);
            schedule.begin();
            schedule.succeeded(0);
            schedule
        };
        let mut schedules = BTreeMap::from([
            (Job::Balances, Schedule::new(pace.balances, pace.gap)),
            (Job::Check, done(pace.check)),
            (Job::Time, done(pace.time)),
        ]);
        if ready.account.scope() == Scope::Full {
            schedules.insert(Job::Positions, Schedule::new(pace.positions, pace.gap));
        }
        let share = ready.lifetime.saturating_mul(RENEW_PERCENT) / 100;
        Link {
            conn: ready.conn,
            uid: ready.uid,
            pending: BTreeMap::new(),
            queue: VecDeque::from([Job::Locks]),
            schedules,
            failures: BTreeMap::new(),
            heard: now,
            checked: now,
            renew: later(now, share),
            got: BTreeSet::new(),
        }
    }

    /// The connection is gone or must not be used: everything is stale until a new one.
    fn stop(&mut self, end: End) {
        self.link = None;
        self.book.forget();
        let unknown = self.api.shared.directory.unknown_count();
        match &mut self.output {
            Output::Account(table) => {
                table.set_unknown_codes(unknown);
                table.lose();
            }
            Output::Waiting(Some(out)) => out.set_unknown_codes(unknown),
            Output::Waiting(None) => {}
        }
        let wait = self.wait_after(&end);
        self.dial_at = later(Instant::now(), wait);
        let text = end.to_string();
        if self.problem.as_ref() != Some(&text) {
            warn!(
                "[{}] {text}; everything is stale until a new connection",
                self.api.name
            );
            self.problem = Some(text);
        }
    }

    fn wait_after(&mut self, end: &End) -> Duration {
        let was_unauthorized = self.was_unauthorized;
        self.was_unauthorized = matches!(end, End::Unauthorized);
        match end {
            End::Lost(_) => self.backoff(),
            End::Unauthorized if !was_unauthorized => self.backoff(),
            End::Unauthorized | End::Refused(_) => self.pace.refused,
            End::Wait(wait, _) => *wait,
            End::TooMany(_) => {
                let seconds = TOO_MANY_WAITS.get(self.too_many).or(TOO_MANY_WAITS.last());
                let wait = Duration::from_secs(seconds.copied().unwrap_or(60));
                self.too_many = self.too_many.saturating_add(1);
                // It holds for the address, so for all logins.
                self.api.shared.budget.pause(Instant::now(), wait);
                wait
            }
        }
    }

    /// Between `retry[0]` and `retry[1]` at first, then twice as long each time.
    fn backoff(&mut self) -> Duration {
        let [least, most] = self.pace.retry;
        let wait = self
            .retry
            .unwrap_or_else(|| least.saturating_add(random(most.saturating_sub(least))));
        self.retry = Some(wait.saturating_mul(2).min(self.pace.longest_retry));
        wait
    }
}

/// Any time up to `longest`. Many logins lose their connections at the same moment.
fn random(longest: Duration) -> Duration {
    let share = u32::try_from(RandomState::new().hash_one(0_u8) % 1_000).unwrap_or(0);
    longest.saturating_mul(share) / 1_000
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

fn lookup<T>(api: &Api, work: impl FnOnce(&Lookup<'_>) -> T) -> T {
    work(&Lookup {
        instrument: &|name| api.shared.instruments.get(name),
        places: &|currency| api.shared.settings.places(currency),
    })
}
