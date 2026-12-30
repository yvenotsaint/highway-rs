//! One login: checks its key, loads its account again and again, and publishes it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_accounts::Scope;
use hw_crypto_priv::{
    ClaimError, Holding as _, Kind, Load, Part as _, Row, Schedule, State, Table,
};
use hw_publisher::Publisher;
use log::{info, warn};
use serde_json::Value;
use thiserror::Error;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::access::{check, Access, Refused};
use crate::api::{later, Api, ApiError, ACCOUNT, KEY};
use crate::follow::{Follow, Worth};
use crate::holding::{Holding, Part};
use crate::link::{Link, Retry};
use crate::load::{load, Loaded, Question, Turn};
use crate::rows::{changed_balances, changed_positions, no_dollars, Dollars};
use crate::stream::{Changes, End, News, Topic};

/// How often everything happens.
#[derive(Debug)]
pub(crate) struct Pace {
    /// `hw-core` wants a sign of life at least once per second.
    pub(crate) beat: Duration,
    /// The key and the modes of the account. The client can change both at any time.
    pub(crate) check: Duration,
    /// Without a good answer for so long, nobody knows what the key may do. Longer than Bybit
    /// blocks an address.
    pub(crate) longest_trust: Duration,
    /// Positions and the unified account, with and without a stream.
    pub(crate) trading: Duration,
    pub(crate) funding: Duration,
    /// Between two loads of one part. Two that both lack a holding close it, and Bybit does not say
    /// how old an answer can be.
    pub(crate) gap: Duration,
    /// All questions for single holdings in one load.
    pub(crate) proofs: Duration,
    /// Between the starts of two logins.
    pub(crate) start: Duration,
    /// So long after a load has shown a new size, the stream must have told it too.
    pub(crate) patience: Duration,
    pub(crate) stream_retry: Retry,
}

pub(crate) const PACE: Pace = Pace {
    beat: Duration::from_millis(500),
    check: Duration::from_secs(30),
    longest_trust: Duration::from_secs(900),
    trading: Duration::from_secs(10),
    funding: Duration::from_secs(60),
    gap: Duration::from_secs(5),
    proofs: Duration::from_secs(5),
    start: Duration::from_millis(250),
    patience: Duration::from_secs(10),
    stream_retry: Retry {
        first: Duration::from_secs(2),
        longest: Duration::from_secs(60),
        refused: Duration::from_secs(600),
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Job {
    Check,
    Load(Part),
}

/// What to ask.
#[derive(Debug, Clone)]
enum Task {
    Check,
    Load(Question),
}

const PARTS: [Part; 5] = [
    Part::Linear,
    Part::Inverse,
    Part::Options,
    Part::Unified,
    Part::Funding,
];

/// The parts that the stream tells about.
const STREAMED: [Part; 4] = [Part::Linear, Part::Inverse, Part::Options, Part::Unified];

struct Done {
    job: Job,
    result: Result<Found, ApiError>,
}

enum Found {
    /// The answers about the key and the account.
    Config(Value, Value),
    Part(Loaded),
}

/// Why nothing may be published any more.
#[derive(Debug, Error)]
enum Stop {
    #[error(transparent)]
    Refused(#[from] Refused),
    #[error(transparent)]
    Claim(#[from] ClaimError),
    #[error(transparent)]
    Key(ApiError),
}

/// Where the values go. Without an account there is no path for them yet.
enum Output {
    Waiting(Option<Publisher>),
    Account(Table<Holding>),
}

pub(crate) struct Session {
    pace: &'static Pace,
    output: Output,
    /// The last check. `None` while the key is not trusted.
    access: Option<Access>,
    checked: Instant,
    starts: Instant,
    schedules: BTreeMap<Job, Schedule>,
    jobs: JoinSet<Done>,
    link: Link,
    follow: Follow,
    dollars: Dollars,
    /// Who is asked for next, of the holdings that the lists lack.
    turns: BTreeMap<Part, Turn>,
    /// The parts without a good load for too long.
    silent: BTreeSet<Part>,
    /// What was last logged, so that it is not repeated.
    problems: BTreeMap<Job, String>,
    /// The last field, so that the ring is free when nobody has this any more.
    api: Arc<Api>,
}

impl Session {
    /// `number` is the place of the login in the settings.
    pub(crate) fn new(api: Api, out: Publisher, pace: &'static Pace, number: u32) -> Self {
        let now = Instant::now();
        Self {
            api: Arc::new(api),
            output: Output::Waiting(Some(out)),
            access: None,
            checked: now,
            starts: later(now, pace.start.saturating_mul(number)),
            schedules: BTreeMap::from([(Job::Check, Schedule::new(pace.check, pace.gap))]),
            jobs: JoinSet::new(),
            link: Link::new(&pace.stream_retry),
            follow: Follow::default(),
            dollars: Dollars::default(),
            turns: BTreeMap::new(),
            silent: BTreeSet::new(),
            problems: BTreeMap::new(),
            pace,
        }
    }

    /// Ends only with an error, which is a mistake in the program or its settings.
    pub(crate) async fn run(mut self) -> Result<()> {
        let mut beat = tokio::time::interval(self.pace.beat);
        beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                // CANCEL-SAFE: `tick`, `join_next` and `next` lose nothing when another one wins.
                _ = beat.tick() => {
                    self.watch_stream();
                    self.start_jobs();
                }
                Some(done) = self.jobs.join_next() => self.finish(done)?,
                news = self.link.next() => self.take(news)?,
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

    /// Begin what is due, and notice what has not come for too long.
    fn start_jobs(&mut self) {
        let now = Instant::now();
        if now < self.starts {
            return;
        }
        if self.access.is_some() && self.checked.elapsed() > self.pace.longest_trust {
            warn!(
                "[{}] the key could not be checked for too long",
                self.api.name
            );
            self.distrust();
        }
        for (job, schedule) in &mut self.schedules {
            if let (Job::Load(part), Output::Account(table)) = (*job, &mut self.output) {
                if table.check_silence(part, schedule.stretch()) {
                    self.silent.insert(part);
                }
            }
            if schedule.due().is_none_or(|due| due > now) {
                continue;
            }
            let task = match (*job, &self.access) {
                (Job::Check, _) => Task::Check,
                (Job::Load(part), Some(access)) => Task::Load(Question {
                    part,
                    access: access.clone(),
                    known: open_of(&self.output, part),
                    // A short disturbance is no reason to give a currency up.
                    may_lack: self.problems.contains_key(job),
                    proofs: self.pace.proofs,
                    turn: self.turns.get(&part).cloned().unwrap_or_default(),
                }),
                (Job::Load(_), None) => continue,
            };
            schedule.begin();
            self.jobs.spawn(run_job(Arc::clone(&self.api), *job, task));
        }
    }

    fn finish(&mut self, done: Result<Done, JoinError>) -> Result<()> {
        let Ok(Done { job, result }) = done else {
            bail!(
                "a request has ended the program: {done:?}",
                done = done.err()
            );
        };
        match result {
            Ok(Found::Config(key, account)) => match self.accept(&key, &account) {
                Ok(()) => self.succeeded(job),
                Err(stop) => self.stop(job, &stop),
            },
            Ok(Found::Part(loaded)) => {
                match &loaded.problem {
                    None => self.succeeded(job),
                    Some(problem) => self.half_succeeded(job, problem.to_string()),
                }
                self.load(job, loaded);
            }
            Err(problem @ ApiError::Key { .. }) => self.stop(job, &Stop::Key(problem)),
            Err(problem) => self.failed(job, problem.to_string()),
        }
        Ok(())
    }

    /// The exchange has told what the key may do and whose it is.
    fn accept(&mut self, key: &Value, info: &Value) -> Result<(), Stop> {
        let shared = Arc::clone(&self.api.shared);
        // Keys for the demo and the testnet cost nothing.
        let needs_address = !shared.is_sandbox() && !shared.settings.allows_unbound_key;
        let access = check(key, info, needs_address)?;
        let name = &self.api.name;
        let account = shared.directory.claim(name, &access.uid)?;
        let mut parts = PARTS.to_vec();
        parts.retain(|part| account.scope() == Scope::Full || part.kind() != Kind::Position);
        parts.retain(|part| shared.has_funding() || *part != Part::Funding);
        if let Output::Waiting(out) = &mut self.output {
            let Some(out) = out.take() else {
                return Ok(());
            };
            info!("[{name}] reads {}.{}", account.owner(), account.name());
            self.output = Output::Account(Table::new(name, account, out, &parts));
        }
        self.checked = Instant::now();
        let known = self.access.as_ref().map(|last| last.modes);
        if let Output::Account(table) = &mut self.output {
            report(table, &access);
        }
        if known == Some(access.modes) {
            self.access = Some(access);
            return Ok(());
        }
        if known.is_some() {
            warn!("[{name}] the mode of the account has changed; loading it again");
        }
        self.access = Some(access);
        self.begin(&parts);
        Ok(())
    }

    /// Load everything from the start.
    fn begin(&mut self, parts: &[Part]) {
        if let Output::Account(table) = &mut self.output {
            table.begin();
        }
        // Answers from before mean something else.
        self.stop_loads();
        self.silent.clear();
        self.turns.clear();
        for part in parts {
            let interval = match part {
                Part::Linear | Part::Inverse | Part::Options | Part::Unified => self.pace.trading,
                Part::Funding => self.pace.funding,
            };
            let schedule = Schedule::new(interval, self.pace.gap);
            self.schedules.insert(Job::Load(*part), schedule);
        }
    }

    fn load(&mut self, job: Job, mut loaded: Loaded) {
        let open = match job {
            Job::Load(part) => open_of(&self.output, part),
            Job::Check => return,
        };
        let is_isolated = self.is_isolated();
        self.complete(job, &mut loaded, &open);
        let (Job::Load(part), Output::Account(table)) = (job, &mut self.output) else {
            return;
        };
        self.turns.extend(loaded.turn.map(|turn| (part, turn)));
        for note in loaded.listed.notes {
            table.report(note);
        }
        let (mut rows, is_whole) = (loaded.listed.rows, loaded.listed.is_whole);
        let asked = loaded.asked;
        self.follow.load(asked, &mut rows, self.pace.patience);
        self.silent.remove(&part);
        table.load(
            part,
            Load {
                asked,
                rows,
                is_whole,
            },
        );
        let nothing = no_dollars_of(&self.api, loaded.asked_ms);
        let is_unified = part == Part::Unified;
        if is_unified && !open_in(table, part).contains(&nothing.holding) {
            // Enough answers have lacked them.
            self.dollars.forget();
            if is_isolated && is_whole {
                table.update(nothing);
            }
        }
        if !table.is_loaded() || table.is_in_doubt(part) {
            self.hurry(job);
        }
    }

    fn is_isolated(&self) -> bool {
        let access = self.access.as_ref();
        access.is_some_and(|access| access.modes.is_isolated())
    }

    /// Add what the exchange does not say, but what has to be said about the `open` holdings.
    fn complete(&mut self, job: Job, loaded: &mut Loaded, open: &BTreeSet<Holding>) {
        let is_isolated = self.is_isolated();
        let rows = &mut loaded.listed.rows;
        let mut unclear = std::mem::take(&mut loaded.doubtful);
        if !rows.iter().any(|row| row.holding == Holding::Total) {
            // An isolated account has none. That does not mean that it has no money.
            unclear.insert(Holding::Total);
        }
        // What was closed in the meantime stays closed.
        rows.extend(unclear.intersection(open).map(|holding| Row {
            holding: holding.clone(),
            mark: None,
            state: State::Unclear,
        }));
        if job != Job::Load(Part::Unified) {
            return;
        }
        let nothing = no_dollars_of(&self.api, loaded.asked_ms);
        let is_told = rows.iter().any(|row| row.holding == nothing.holding);
        let may_be_there = open.contains(&nothing.holding) && self.dollars.are_there();
        if is_isolated && loaded.listed.is_whole && !is_told && !may_be_there {
            rows.push(nothing);
        }
        let dollars = &mut self.dollars;
        self.api
            .lookup(|lookup| rows.iter().for_each(|row| dollars.note(row, lookup)));
    }

    fn hurry(&mut self, job: Job) {
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.hurry();
        }
    }

    /// Start the stream if that is due, and end it if it has not told of a change.
    fn watch_stream(&mut self) {
        if self.access.is_none() {
            return;
        }
        if self.follow.is_deaf() {
            let end = End::Lost("the stream has not told of a change");
            self.end_stream(end);
        }
        let mut topics = BTreeSet::from([Topic::Wallet]);
        if self.schedules.contains_key(&Job::Load(Part::Linear)) {
            topics.insert(Topic::Positions);
        }
        self.link.start(&self.api, topics);
    }

    fn take(&mut self, news: Option<News>) -> Result<()> {
        match news {
            Some(News::Ready(topics)) => {
                self.link.begin(&self.api.name);
                let tells_positions = topics.contains(&Topic::Positions);
                let now_ms = self.api.now_ms().filter(|_| tells_positions);
                self.follow.begin(now_ms);
                // It does not tell what is there already.
                for part in STREAMED {
                    self.hurry(Job::Load(part));
                }
            }
            Some(News::Changes(changes)) => self.change(&changes),
            Some(News::Ended(end)) => self.end_stream(end),
            None => bail!("the task of the stream has ended"),
        }
        Ok(())
    }

    fn change(&mut self, changes: &Changes) {
        let (Output::Account(table), Some(access)) = (&mut self.output, &self.access) else {
            return;
        };
        let is_isolated = access.modes.is_isolated();
        let (rows, created_ms) = (&changes.rows, changes.created_ms);
        let listed = self.api.lookup(|lookup| match changes.topic {
            Topic::Positions => changed_positions(rows, lookup),
            Topic::Wallet => changed_balances(rows, is_isolated, created_ms, lookup),
        });
        let is_clear = |row: &Row<Holding>| row.state != State::Unclear && row.mark.is_some();
        let is_understood = listed.is_whole && listed.rows.iter().all(is_clear);
        for note in listed.notes {
            table.report(note);
        }
        for symbol in listed.unknown {
            self.api.shared.contracts.seek(self.api.region, &symbol);
            self.follow.unknown(symbol, created_ms);
        }
        for row in listed.rows {
            let holding = row.holding.clone();
            let is_of_use = match self.follow.message(&row) {
                Worth::New => true,
                // It must not outweigh the loads that have come since.
                Worth::Repeated => {
                    let part = holding.part();
                    !table.is_in_doubt(part) && open_in(table, part).contains(&holding)
                }
                Worth::Disputed => false,
            };
            if !is_of_use {
                continue;
            }
            self.api.lookup(|lookup| self.dollars.note(&row, lookup));
            table.update(row);
            if self.silent.contains(&holding.part()) {
                // Without loads nobody would notice that it is old.
                table.doubt(&holding);
            }
        }
        match changes.topic {
            // Not all coins and totals need to be in it.
            Topic::Wallet => self.hurry(Job::Load(Part::Unified)),
            Topic::Positions if is_understood => {}
            Topic::Positions => {
                let parts = STREAMED.into_iter().filter(|part| *part != Part::Unified);
                parts.for_each(|part| self.hurry(Job::Load(part)));
            }
        }
    }

    /// What is published stays: the loads go on as before.
    fn end_stream(&mut self, end: End) {
        self.link.finish(&self.api.name, end);
        self.follow.end();
        // The key may have changed.
        self.hurry(Job::Check);
    }

    /// Some currencies are missing. The next load may lack them as well.
    fn half_succeeded(&mut self, job: Job, problem: String) {
        self.rest(job);
        self.log(job, problem);
    }

    fn rest(&mut self, job: Job) {
        let used = self.api.used_percent();
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.succeeded(used);
        }
    }

    fn succeeded(&mut self, job: Job) {
        self.rest(job);
        if self.problems.remove(&job).is_some() {
            info!("[{}] {job:?} works again", self.api.name);
        }
        let unknown = self.api.shared.directory.unknown_count();
        if let Output::Account(table) = &mut self.output {
            table.set_unknown_codes(unknown);
        }
    }

    /// What is published stays until it is too old.
    fn failed(&mut self, job: Job, problem: String) {
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.failed();
        }
        self.log(job, problem);
    }

    /// Nothing may be published until the key is good again.
    fn stop(&mut self, job: Job, problem: &Stop) {
        self.log(
            job,
            format!("stopped: {problem}; checking again in 10 minutes"),
        );
        self.distrust();
        if let Some(schedule) = self.schedules.get_mut(&Job::Check) {
            schedule.refused();
        }
        let unknown = self.api.shared.directory.unknown_count();
        if let Output::Waiting(Some(out)) = &mut self.output {
            out.set_unknown_codes(unknown);
        }
    }

    fn distrust(&mut self) {
        self.access = None;
        self.link.stop();
        self.follow.end();
        self.stop_loads();
        if let Output::Account(table) = &mut self.output {
            table.lose();
        }
    }

    /// Their answers are thrown away. A running check is as well, and comes again.
    fn stop_loads(&mut self) {
        self.jobs = JoinSet::new();
        self.schedules.retain(|job, _| *job == Job::Check);
        if let Some(check) = self.schedules.get_mut(&Job::Check) {
            check.cancelled();
        }
    }

    fn log(&mut self, job: Job, problem: String) {
        if self.problems.get(&job) != Some(&problem) {
            warn!("[{}] {problem}", self.api.name);
            self.problems.insert(job, problem);
        }
    }
}

/// The holdings of `part` that are not closed.
fn open_in(table: &Table<Holding>, part: Part) -> BTreeSet<Holding> {
    table.missing(part, &BTreeSet::new())
}

fn open_of(output: &Output, part: Part) -> BTreeSet<Holding> {
    match output {
        Output::Account(table) => open_in(table, part),
        Output::Waiting(_) => BTreeSet::new(),
    }
}

fn no_dollars_of(api: &Api, asked_ms: u64) -> Row<Holding> {
    api.lookup(|lookup| no_dollars(asked_ms, lookup))
}

fn report(table: &mut Table<Holding>, access: &Access) {
    if access.leads_trades {
        let note = "others copy the trades of the account, and those positions are not shown";
        table.report(note.to_string());
    }
    if access.ends_soon {
        table.report("the key ends in 14 days or less; make a new one".to_string());
    }
}

async fn run_job(api: Arc<Api>, job: Job, task: Task) -> Done {
    let result = match task {
        Task::Check => ask_config(&api).await,
        Task::Load(question) => load(&api, &question).await.map(Found::Part),
    };
    Done { job, result }
}

async fn ask_config(api: &Api) -> Result<Found, ApiError> {
    let key = api.ask(&KEY, "").await?.result;
    let account = api.ask(&ACCOUNT, "").await?.result;
    Ok(Found::Config(key, account))
}
