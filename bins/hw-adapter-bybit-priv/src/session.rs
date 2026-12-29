//! One login: checks its key, loads its account again and again, and publishes it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_accounts::Scope;
use hw_crypto_priv::{ClaimError, Kind, Load, Part as _, Row, Schedule, State, Table};
use hw_publisher::Publisher;
use log::{info, warn};
use serde_json::Value;
use thiserror::Error;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::access::{check, Access, Refused};
use crate::api::{later, Api, ApiError, ACCOUNT, FUNDING, KEY, UNIFIED};
use crate::holding::{Category, Holding, Part};
use crate::rows::{funding, positions, unified, Listed};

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
    /// Positions and the unified account.
    pub(crate) trading: Duration,
    pub(crate) funding: Duration,
    /// Between two loads of one part. Two that both lack a holding close it, and Bybit does not say
    /// how old an answer can be.
    pub(crate) gap: Duration,
    /// Between the starts of two logins.
    pub(crate) start: Duration,
}

pub(crate) const PACE: Pace = Pace {
    beat: Duration::from_millis(500),
    check: Duration::from_secs(30),
    longest_trust: Duration::from_secs(900),
    trading: Duration::from_secs(10),
    funding: Duration::from_secs(60),
    gap: Duration::from_secs(5),
    start: Duration::from_millis(250),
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
    Load(Part, Access),
}

const PARTS: [Part; 5] = [
    Part::Linear,
    Part::Inverse,
    Part::Options,
    Part::Unified,
    Part::Funding,
];

struct Done {
    job: Job,
    result: Result<Found, ApiError>,
}

enum Found {
    /// The answers about the key and the account.
    Config(Value, Value),
    /// What a part has, and when it was asked for.
    Rows(Instant, Listed),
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
    api: Arc<Api>,
    pace: &'static Pace,
    output: Output,
    /// The last check. `None` while the key is not trusted.
    access: Option<Access>,
    checked: Instant,
    starts: Instant,
    schedules: BTreeMap<Job, Schedule>,
    jobs: JoinSet<Done>,
    /// What was last logged, so that it is not repeated.
    problems: BTreeMap<Job, String>,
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
                // CANCEL-SAFE: `tick` and `join_next` lose nothing when the other one wins.
                _ = beat.tick() => self.start_jobs(),
                Some(done) = self.jobs.join_next() => self.finish(done)?,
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
                table.check_silence(part, schedule.stretch());
            }
            if schedule.due().is_none_or(|due| due > now) {
                continue;
            }
            let task = match (*job, &self.access) {
                (Job::Check, _) => Task::Check,
                (Job::Load(part), Some(access)) => Task::Load(part, access.clone()),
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
            Ok(Found::Rows(asked, listed)) => {
                self.succeeded(job);
                self.load(job, asked, listed);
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
        for part in parts {
            let interval = match part {
                Part::Linear | Part::Inverse | Part::Options | Part::Unified => self.pace.trading,
                Part::Funding => self.pace.funding,
            };
            let schedule = Schedule::new(interval, self.pace.gap);
            self.schedules.insert(Job::Load(*part), schedule);
        }
    }

    fn load(&mut self, job: Job, asked: Instant, listed: Listed) {
        let (Job::Load(part), Output::Account(table)) = (job, &mut self.output) else {
            return;
        };
        for note in listed.notes {
            table.report(note);
        }
        let (mut rows, is_whole) = (listed.rows, listed.is_whole);
        let is_total_known = || {
            let open = table.missing(part, &BTreeSet::new());
            open.contains(&Holding::Total)
        };
        if !rows.iter().any(|row| row.holding == Holding::Total) && is_total_known() {
            // An isolated account has none. That does not mean that it has no money.
            rows.push(Row {
                holding: Holding::Total,
                mark: None,
                state: State::Unclear,
            });
        }
        // Without messages, a load is how every change arrives.
        table.load(
            part,
            Load {
                asked,
                rows,
                is_whole,
            },
        );
        if !table.is_loaded() || table.is_in_doubt(part) {
            if let Some(schedule) = self.schedules.get_mut(&job) {
                schedule.hurry();
            }
        }
    }

    fn succeeded(&mut self, job: Job) {
        let used = self.api.used_percent();
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.succeeded(used);
        }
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
        Task::Load(part, access) => load(&api, part, &access).await,
    };
    Done { job, result }
}

async fn ask_config(api: &Api) -> Result<Found, ApiError> {
    let key = api.ask(&KEY, "").await?.result;
    let account = api.ask(&ACCOUNT, "").await?.result;
    Ok(Found::Config(key, account))
}

async fn load(api: &Api, part: Part, access: &Access) -> Result<Found, ApiError> {
    let is_isolated = access.modes.is_isolated();
    let (call, query) = match part {
        Part::Linear => return load_linear(api).await,
        Part::Inverse => return load_positions(api, Category::Inverse, &[""]).await,
        // Such an account cannot have any.
        Part::Options if is_isolated => {
            return Ok(Found::Rows(Instant::now(), Listed::empty()));
        }
        Part::Options => return load_positions(api, Category::Option, &[""]).await,
        Part::Unified => (&UNIFIED, "accountType=UNIFIED"),
        Part::Funding => (&FUNDING, "accountType=FUND"),
    };
    let started = Instant::now();
    let reply = match api.ask(call, query).await {
        Err(problem @ ApiError::Refused { .. }) => {
            let mut listed = Listed::empty();
            listed.lack(format!("{problem}; what it would tell is stale"));
            return Ok(Found::Rows(started, listed));
        }
        reply => reply?,
    };
    let (result, asked_ms) = (reply.result, reply.asked_ms);
    let listed = api.lookup(|lookup| match part {
        Part::Funding => funding(&result, &access.uid, asked_ms, lookup),
        Part::Linear | Part::Inverse | Part::Options | Part::Unified => {
            unified(&result, is_isolated, asked_ms, lookup)
        }
    });
    Ok(Found::Rows(reply.asked, listed))
}

/// Bybit lists linear positions for one currency at a time.
async fn load_linear(api: &Api) -> Result<Found, ApiError> {
    api.learn_contracts().await;
    let (currencies, are_all) = api.shared.contracts.currencies(api.region);
    let currencies: Vec<&str> = currencies.iter().map(String::as_str).collect();
    let mut found = load_positions(api, Category::Linear, &currencies).await?;
    if let (Found::Rows(_, listed), false) = (&mut found, are_all) {
        listed.lack("the list of contracts is missing; there can be positions in other currencies");
    }
    Ok(found)
}

/// `currencies` has one empty text if they do not matter. All rows together are one load, as old
/// as the first answer.
async fn load_positions(
    api: &Api,
    category: Category,
    currencies: &[&str],
) -> Result<Found, ApiError> {
    let mut asked = Instant::now();
    let mut listed = Listed::empty();
    for (number, currency) in currencies.iter().enumerate() {
        let mut query = "limit=200".to_string();
        if !currency.is_empty() {
            query = format!("settleCoin={currency}&{query}");
        }
        let list = match api.list(category.name(), &query).await {
            Err(problem @ ApiError::Refused { .. }) => {
                let name = category.name();
                listed.lack(format!("{name} {currency}: {problem}; these are stale"));
                continue;
            }
            list => list?,
        };
        if number == 0 {
            asked = list.asked;
        }
        for page in &list.pages {
            listed.add(api.lookup(|lookup| positions(category, currency, page, lookup)));
        }
    }
    Ok(Found::Rows(asked, listed))
}
