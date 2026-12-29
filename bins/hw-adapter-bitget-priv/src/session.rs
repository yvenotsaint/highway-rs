//! One login: checks its key, loads everything of its account again and again, and publishes it.

use std::collections::{BTreeMap, BTreeSet};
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

use crate::access::{key_of, kind_of, Key, Kind, Level, Modes, Refused};
use crate::api::{Api, ApiError, Net, ASSETS, FUNDING, INFO, POSITIONS, SETTINGS};
use crate::holding::{Holding, Part};
use crate::proof::{prove, Absence, Proof, Question};
use crate::rows::{self, Listed, Source};

/// How often everything happens.
#[derive(Debug)]
pub(crate) struct Pace {
    /// `hw-core` wants a sign of life at least once per second.
    pub(crate) beat: Duration,
    /// The key and the modes of the account. The client can change both at any time.
    pub(crate) check: Duration,
    /// Without a good answer for so long, nobody knows what the key may do.
    pub(crate) longest_trust: Duration,
    /// Positions and the trading account.
    pub(crate) trading: Duration,
    pub(crate) funding: Duration,
    /// Between two loads of positions.
    pub(crate) gap: Duration,
    /// Between two loads of coins.
    pub(crate) cash_gap: Duration,
    /// Between the starts of two logins.
    pub(crate) start: Duration,
}

pub(crate) const PACE: Pace = Pace {
    beat: Duration::from_millis(500),
    check: Duration::from_secs(30),
    longest_trust: Duration::from_secs(600),
    trading: Duration::from_secs(10),
    funding: Duration::from_secs(60),
    gap: Duration::from_secs(2),
    cash_gap: Duration::from_secs(5),
    start: Duration::from_millis(500),
};

/// A list of so many positions may have been cut.
const MOST_POSITIONS: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Job {
    Check,
    Load(Part),
}

struct Done {
    job: Job,
    result: Result<Found, ApiError>,
}

enum Found {
    Checked(Result<(Key, Kind), Refused>),
    /// `None` if the answer does not have the shape of the list.
    Loaded {
        asked: Instant,
        listed: Option<(Listed, Proof)>,
    },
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
    /// The account and its modes, from the last check. `None` while the key is not trusted.
    access: Option<(String, Modes)>,
    checked: Instant,
    starts: Instant,
    schedules: BTreeMap<Job, Schedule>,
    jobs: JoinSet<Done>,
    /// When the last good load of each part was asked for.
    loaded: BTreeMap<Part, Instant>,
    absence: Absence,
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
            loaded: BTreeMap::new(),
            absence: Absence::default(),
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
        let needs_address =
            self.api.shared.net != Net::Demo && !self.api.shared.settings.allows_unbound_key;
        for (job, schedule) in &mut self.schedules {
            let mut question = Question::default();
            if let (Job::Load(part), Output::Account(table)) = (*job, &mut self.output) {
                table.check_silence(part, schedule.stretch());
                let open = table.missing(part, &BTreeSet::new());
                question = self.absence.question(open);
            }
            if schedule.due().is_some_and(|due| due <= now) {
                schedule.begin();
                let api = Arc::clone(&self.api);
                let level = self.access.as_ref().map(|(_, modes)| modes.level);
                match *job {
                    Job::Check => self.jobs.spawn(run_check(api, needs_address)),
                    Job::Load(part) => self.jobs.spawn(run_load(api, part, level, question)),
                };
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
            Ok(Found::Checked(checked)) => match checked
                .map_err(Stop::from)
                .and_then(|(key, kind)| self.accept(key, kind))
            {
                Ok(()) => self.succeeded(job),
                Err(stop) => self.stop(job, &stop),
            },
            Ok(Found::Loaded {
                asked,
                listed: Some((listed, proof)),
            }) => {
                self.succeeded(job);
                self.load(job, asked, listed, &proof);
            }
            Ok(Found::Loaded { listed: None, .. }) => {
                self.failed(
                    job,
                    "the answer does not have the expected shape".to_string(),
                );
            }
            Err(problem) => self.refused(job, problem),
        }
        Ok(())
    }

    fn refused(&mut self, job: Job, problem: ApiError) {
        match problem {
            ApiError::Key { .. } => self.stop(job, &Stop::Key(problem)),
            ApiError::Denied { .. } if job == Job::Check => self.stop(job, &Stop::Key(problem)),
            ApiError::Denied { .. } => {
                self.failed(job, problem.to_string());
                if let Some(schedule) = self.schedules.get_mut(&job) {
                    schedule.refused();
                }
            }
            ApiError::Moving { .. } => {
                self.log(job, problem.to_string());
                self.distrust();
            }
            ApiError::Rest(_)
            | ApiError::Clock(_)
            | ApiError::NoSymbol { .. }
            | ApiError::Time { .. }
            | ApiError::TooMany { .. }
            | ApiError::Failed { .. }
            | ApiError::Unreadable { .. } => self.failed(job, problem.to_string()),
        }
    }

    /// The exchange has told what the key may do and whose it is.
    fn accept(&mut self, key: Key, kind: Kind) -> Result<(), Stop> {
        let shared = Arc::clone(&self.api.shared);
        let name = &self.api.name;
        let account = shared.directory.claim(name, &key.uid)?;
        let Kind::Unified(modes) = kind else {
            self.log(
                Job::Check,
                "the account is being moved to another kind; everything is stale".to_string(),
            );
            self.distrust();
            return Ok(());
        };
        if let Output::Waiting(out) = &mut self.output {
            let Some(out) = out.take() else {
                return Ok(());
            };
            info!("[{name}] reads {}.{}", account.owner(), account.name());
            self.output = Output::Account(Table::new(name, account, out, &Part::ALL));
        }
        self.checked = Instant::now();
        let known = self.access.as_ref().map(|access| access.1);
        if known == Some(modes) {
            return Ok(());
        }
        if known.is_some() {
            warn!("[{name}] the mode of the account has changed; loading it again");
        }
        self.access = Some((key.uid, modes));
        let Output::Account(table) = &mut self.output else {
            return Ok(());
        };
        if key.is_trader {
            let note = "the account leads trades, and those positions may be missing";
            table.report(note.to_string());
        }
        table.begin();
        // Answers from before mean something else.
        self.stop_loads();
        self.plan_loads(account.scope());
        Ok(())
    }

    fn plan_loads(&mut self, scope: Scope) {
        let pace = self.pace;
        for part in Part::ALL {
            if part.is_positions() && scope != Scope::Full {
                continue;
            }
            let (interval, gap) = match part {
                Part::Positions(_) => (pace.trading, pace.gap),
                Part::Trading => (pace.trading, pace.cash_gap),
                Part::Funding => (pace.funding, pace.cash_gap),
            };
            self.schedules
                .insert(Job::Load(part), Schedule::new(interval, gap));
        }
    }

    fn load(&mut self, job: Job, asked: Instant, mut listed: Listed, proof: &Proof) {
        let (Job::Load(part), Output::Account(table)) = (job, &mut self.output) else {
            return;
        };
        for note in listed.notes {
            table.report(note);
        }
        self.absence.note_loans(&listed.loans);
        let found: BTreeSet<Holding> = listed.rows.iter().map(|row| row.holding.clone()).collect();
        let missing = table.missing(part, &found);
        let unclear = self
            .absence
            .judge(part, listed.is_whole, &listed.rows, missing, proof);
        let is_in_doubt = !unclear.is_empty();
        listed.rows.extend(unclear);
        self.loaded.insert(part, asked);
        table.load(
            part,
            Load {
                asked,
                rows: listed.rows,
                is_whole: listed.is_whole,
            },
        );
        if is_in_doubt {
            self.hurry(job);
        }
    }

    fn hurry(&mut self, job: Job) {
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.hurry();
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
        // A part that never loads must not keep the others from being complete for ever.
        let (Job::Load(part), Output::Account(table)) = (job, &mut self.output) else {
            return;
        };
        if !self.loaded.contains_key(&part) {
            let load = Load {
                asked: Instant::now(),
                rows: Vec::new(),
                is_whole: false,
            };
            table.load(part, load);
        }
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
        self.loaded.clear();
        self.absence.forget();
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

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

async fn run_check(api: Arc<Api>, needs_address: bool) -> Done {
    let result = check(&api, needs_address).await.map(Found::Checked);
    Done {
        job: Job::Check,
        result,
    }
}

/// The key first; the settings only of a key that may only read.
async fn check(api: &Api, needs_address: bool) -> Result<Result<(Key, Kind), Refused>, ApiError> {
    let info = api.ask(&INFO, "").await?.data;
    let key = match key_of(&info, needs_address) {
        Ok(key) => key,
        Err(refused) => return Ok(Err(refused)),
    };
    let settings = api.ask(&SETTINGS, "").await?.data;
    Ok(kind_of(&settings, &key.uid).map(|kind| (key, kind)))
}

async fn run_load(api: Arc<Api>, part: Part, level: Option<Level>, question: Question) -> Done {
    let result = load(&api, part, level, &question).await;
    Done {
        job: Job::Load(part),
        result,
    }
}

async fn load(
    api: &Api,
    part: Part,
    level: Option<Level>,
    question: &Question,
) -> Result<Found, ApiError> {
    let reply = match part {
        Part::Positions(category) => {
            let query = format!("category={}", category.name());
            api.ask(&POSITIONS, &query).await?
        }
        Part::Trading => api.ask(&ASSETS, "").await?,
        Part::Funding => api.ask(&FUNDING, "").await?,
    };
    let listed = match part {
        Part::Positions(category) => {
            let list = reply.data.get("list").and_then(Value::as_array);
            match list {
                Some(list) => {
                    let needed = rows::symbols_of(list)
                        .map(|symbol| (category, symbol.to_string()))
                        .collect();
                    api.learn(&needed).await;
                    if list.len() >= MOST_POSITIONS {
                        warn!(
                            "[{}] {} positions of {}; the list may be cut",
                            api.name,
                            list.len(),
                            category.name()
                        );
                    }
                    let source = Source::Load(category);
                    Some(api.lookup(|lookup| rows::positions(list, source, lookup)))
                }
                None => None,
            }
        }
        Part::Trading => level.and_then(|level| {
            api.lookup(|lookup| rows::account(&reply.data, level, reply.asked_ms, lookup))
        }),
        Part::Funding => reply
            .data
            .as_array()
            .map(|list| api.lookup(|lookup| rows::funding(list, reply.asked_ms, lookup))),
    };
    let asked = reply.asked;
    let listed = match listed {
        Some(mut listed) => {
            let proof = prove(api, part, question, &mut listed).await;
            Some((listed, proof))
        }
        None => None,
    };
    Ok(Found::Loaded { asked, listed })
}
