//! One login: checks its key, loads its account again and again, and publishes it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_accounts::Scope;
use hw_crypto_priv::{ClaimError, Load, Schedule, Table};
use hw_publisher::Publisher;
use log::{info, warn};
use serde_json::Value;
use thiserror::Error;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::access::{check, Modes, Refused};
use crate::api::{Api, ApiError, Reply, BALANCE, CONFIG, FUNDING, POSITIONS};
use crate::holding::{Holding, Part};
use crate::rows::{balance, funding, instruments_of, positions, Listed, Lookup};

/// How often everything happens.
#[derive(Debug)]
pub(crate) struct Pace {
    /// `hw-core` wants a sign of life at least once per second.
    pub(crate) beat: Duration,
    /// The key and the modes of the account. The client can change both at any time.
    pub(crate) check: Duration,
    /// Without a good answer for so long, nobody knows what the key may do.
    pub(crate) longest_trust: Duration,
    pub(crate) trading: Duration,
    pub(crate) funding: Duration,
    /// Between two loads of one part. Two that both lack a holding close it, and OKX does not say
    /// how old an answer can be.
    pub(crate) gap: Duration,
    /// Between the starts of two logins.
    pub(crate) start: Duration,
}

pub(crate) const PACE: Pace = Pace {
    beat: Duration::from_millis(500),
    check: Duration::from_secs(60),
    longest_trust: Duration::from_secs(600),
    trading: Duration::from_secs(10),
    funding: Duration::from_secs(30),
    gap: Duration::from_secs(5),
    start: Duration::from_millis(500),
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Job {
    Check,
    Load(Part),
}

const PARTS: [Part; 3] = [Part::Positions, Part::Trading, Part::Funding];

struct Done {
    job: Job,
    result: Result<Found, ApiError>,
}

enum Found {
    /// The answer of `account/config`.
    Config(Vec<Value>),
    /// `None` if the answer is not a whole account.
    Rows(Instant, Option<Listed>),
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
    /// Those of the last check. `None` while the key is not trusted.
    modes: Option<Modes>,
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
            modes: None,
            checked: now,
            starts: now
                .checked_add(pace.start.saturating_mul(number))
                .unwrap_or(now),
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
        if self.modes.is_some() && self.checked.elapsed() > self.pace.longest_trust {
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
            if schedule.due().is_some_and(|due| due <= now) {
                schedule.begin();
                self.jobs.spawn(run_job(Arc::clone(&self.api), *job));
            }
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
            Ok(Found::Config(data)) => match self.accept(&data) {
                Ok(()) => self.succeeded(job),
                Err(stop) => self.stop(job, &stop),
            },
            Ok(Found::Rows(asked, Some(listed))) => {
                self.succeeded(job);
                self.load(job, asked, listed);
            }
            Ok(Found::Rows(_, None)) => {
                self.failed(job, "the balance is not one whole account".to_string());
            }
            Err(problem @ ApiError::Key { .. }) => self.stop(job, &Stop::Key(problem)),
            Err(problem) => self.failed(job, problem.to_string()),
        }
        Ok(())
    }

    /// The exchange has told what the key may do and whose it is.
    fn accept(&mut self, data: &[Value]) -> Result<(), Stop> {
        let shared = Arc::clone(&self.api.shared);
        // Keys for the demo cost nothing.
        let needs_address = !shared.is_demo() && !shared.settings.allows_unbound_key;
        let access = check(data, needs_address)?;
        let name = &self.api.name;
        let account = shared.directory.claim(name, &access.uid)?;
        if let Output::Waiting(out) = &mut self.output {
            let Some(out) = out.take() else {
                return Ok(());
            };
            info!("[{name}] reads {}.{}", account.owner(), account.name());
            let mut parts = PARTS.to_vec();
            parts.retain(|part| *part != Part::Positions || account.scope() == Scope::Full);
            self.output = Output::Account(Table::new(name, account, out, &parts));
        }
        self.checked = Instant::now();
        if self.modes == Some(access.modes) {
            return Ok(());
        }
        if self.modes.is_some() {
            warn!("[{name}] the mode of the account has changed; loading it again");
        }
        self.modes = Some(access.modes);
        let Output::Account(table) = &mut self.output else {
            return Ok(());
        };
        if access.copies_trades {
            let note = "the account copies or leads trades, and those positions are not shown";
            table.report(note.to_string());
        }
        table.begin();
        // Answers from before mean something else.
        self.stop_loads();
        let pace = self.pace;
        for part in PARTS {
            if part == Part::Positions && account.scope() != Scope::Full {
                continue;
            }
            let interval = match part {
                Part::Positions | Part::Trading => pace.trading,
                Part::Funding => pace.funding,
            };
            let schedule = Schedule::new(interval, pace.gap);
            self.schedules.insert(Job::Load(part), schedule);
        }
        Ok(())
    }

    fn load(&mut self, job: Job, asked: Instant, listed: Listed) {
        let (Job::Load(part), Output::Account(table)) = (job, &mut self.output) else {
            return;
        };
        for note in listed.notes {
            table.report(note);
        }
        let (rows, is_whole) = (listed.rows, listed.is_whole);
        // Without messages, a load is how every change arrives.
        table.load(
            part,
            Load {
                asked,
                rows,
                is_whole,
            },
        );
        if !table.is_loaded() {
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
        self.modes = None;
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

async fn run_job(api: Arc<Api>, job: Job) -> Done {
    let result = find(&api, job).await;
    Done { job, result }
}

async fn find(api: &Api, job: Job) -> Result<Found, ApiError> {
    let part = match job {
        Job::Check => return Ok(Found::Config(api.ask(&CONFIG).await?.data)),
        Job::Load(part) => part,
    };
    let call = match part {
        Part::Positions => &POSITIONS,
        Part::Trading => &BALANCE,
        Part::Funding => &FUNDING,
    };
    let Reply {
        data,
        asked,
        asked_ms,
    } = api.ask(call).await?;
    let shared = &api.shared;
    if part == Part::Positions {
        let needed = instruments_of(&data);
        shared.instruments.learn(&api.public, &needed).await;
    }
    let lookup = Lookup {
        instrument: &|id| shared.instruments.get(id),
        places: &|coin| shared.settings.places(coin),
    };
    let listed = match part {
        Part::Positions => Some(positions(&data, &lookup)),
        Part::Trading => balance(&data, &lookup),
        Part::Funding => Some(funding(&data, asked_ms, &lookup)),
    };
    Ok(Found::Rows(asked, listed))
}
