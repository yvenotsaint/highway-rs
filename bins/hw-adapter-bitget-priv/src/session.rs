//! One login: checks its key, loads everything of its account again and again, follows its
//! stream, and publishes it.
//!
//! The loads alone are enough, and they stay as often with a stream as without one.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_accounts::Scope;
use hw_crypto_priv::{ClaimError, Load, Part as _, Row, Schedule, State, Table};
use hw_publisher::Publisher;
use hw_types::keys::KEY_CASH_DEBT;
use log::{info, warn};
use serde_json::Value;
use thiserror::Error;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::access::{key_of, kind_of, Key, Kind, Level, Modes, Refused};
use crate::api::{Api, ApiError, Net, ASSETS, FUNDING, INFO, POSITIONS, SETTINGS};
use crate::follow::{Changes, Follow};
use crate::holding::{Category, Holding, Part};
use crate::proof::{prove, Absence, Proof, Question};
use crate::rows::{self, Listed, Source};
use crate::stream::{End, News, Stream, Topic, Watch};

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
    /// Of the stream.
    pub(crate) watch: Watch,
    /// Before something that the exchange has refused is asked for again.
    pub(crate) refused: Duration,
    /// Balances move between two loads, so they are not logged every time.
    pub(crate) balance_log: Duration,
    /// Before the stream is tried again: at first, at most, and if it is refused.
    pub(crate) stream_retry: [Duration; 3],
    /// The first so many logins have a stream, the others only loads. The exchange takes 100
    /// connections from one address, also those for public data.
    pub(crate) streams: u32,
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
    refused: Duration::from_secs(600),
    balance_log: Duration::from_secs(300),
    watch: Watch {
        ping: Duration::from_secs(30),
        silence: Duration::from_secs(45),
    },
    stream_retry: [
        Duration::from_secs(1),
        Duration::from_secs(60),
        Duration::from_secs(600),
    ],
    streams: 80,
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
    has_stream: bool,
    stream: Option<Stream>,
    /// `None` until the stream is ready.
    follow: Option<Follow>,
    changes: Changes,
    /// Jobs that the exchange has refused, and until when. Nothing hurries them.
    held: BTreeMap<Job, Instant>,
    /// Changes of balances without a message, and when they were last logged.
    balance_misses: usize,
    balances_logged: Option<Instant>,
    /// When to start the next one, and the wait after that.
    stream_due: Instant,
    stream_wait: Duration,
    stream_end: Option<End>,
    /// The key is checked anew before the stream begins again.
    stream_ended: Instant,
    /// What was last logged, so that it is not repeated.
    problems: BTreeMap<Job, String>,
}

impl Session {
    /// `number` is the place of the login in the settings.
    pub(crate) fn new(api: Api, out: Publisher, pace: &'static Pace, number: u32) -> Self {
        let now = Instant::now();
        let has_stream = number < pace.streams;
        if !has_stream {
            info!(
                "[{}] loads only: at most {} logins of a program have a stream",
                api.name, pace.streams
            );
        }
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
            has_stream,
            stream: None,
            follow: None,
            changes: Changes::default(),
            held: BTreeMap::new(),
            balance_misses: 0,
            balances_logged: None,
            stream_due: now,
            stream_wait: first_wait(pace),
            stream_end: None,
            stream_ended: now,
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
                    self.start_jobs();
                    self.start_stream();
                }
                Some(done) = self.jobs.join_next() => self.finish(done)?,
                news = next_news(&mut self.stream) => self.take(news)?,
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
            if self.held.get(job).is_some_and(|until| *until > now) {
                if let (Job::Load(part), Output::Account(table)) = (*job, &mut self.output) {
                    table.check_silence(part, schedule.stretch());
                }
                continue;
            }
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
                self.hold(job);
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

    fn hold(&mut self, job: Job) {
        self.held
            .insert(job, later(Instant::now(), self.pace.refused));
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
        let Job::Load(part) = job else {
            return;
        };
        let was_loaded = self.loaded.contains_key(&part);
        let was_fresh = is_recent(&self.loaded, &self.schedules, part);
        let Output::Account(table) = &mut self.output else {
            return;
        };
        for note in std::mem::take(&mut listed.notes) {
            table.report(note);
        }
        self.absence.note_loans(&listed.loans);
        let judged = self.changes.load(&mut listed.rows, asked);
        let found: BTreeSet<Holding> = listed.rows.iter().map(|row| row.holding.clone()).collect();
        let missing = table.missing(part, &found);
        let (unclear, gone) = judge_missing(
            &mut self.changes,
            &mut self.absence,
            (part, asked),
            &listed,
            missing,
            proof,
        );
        let is_in_doubt = !unclear.is_empty();
        // Only lists bring the debts, so they count also from a row that is behind.
        let debts = if listed.is_whole && was_fresh {
            debts_of(&listed.rows, &judged.behind, &self.changes)
        } else {
            Vec::new()
        };
        listed.rows.extend(unclear);
        self.loaded.insert(part, asked);
        let corrections = table.load(
            part,
            Load {
                asked,
                rows: listed.rows,
                is_whole: listed.is_whole,
            },
        );
        debts.into_iter().for_each(|row| table.update(row));
        if is_in_doubt {
            self.hurry(job);
        }
        // The first load of a part finds everything.
        let opened = judged.opened.into_iter().filter(|_| was_loaded);
        let difference = Difference {
            sizes: corrections.sizes,
            changed: opened.chain(judged.closed).chain(gone).collect(),
        };
        self.compare(part, asked, difference, judged.contradicted.len());
    }

    /// Whether the stream has lost something, or says something else than the loads. Only
    /// positions can show that: money moves all the time between two loads.
    fn compare(&mut self, part: Part, asked: Instant, found: Difference, contradicted: usize) {
        if part.is_positions() && contradicted > 0 {
            let reason = format!("{contradicted} positions are older in the loads than in it");
            self.end_stream(End::Lost(reason));
            return;
        }
        // The funding account has no stream.
        let Some(follow) = self.follow.as_mut().filter(|_| part != Part::Funding) else {
            return;
        };
        if asked < follow.since() {
            return;
        }
        if !part.is_positions() {
            let count = found.sizes.saturating_add(found.changed.len());
            self.note_balances(count.saturating_add(contradicted));
            return;
        }
        let unheard = follow.found(part, found.changed);
        let lost = found.sizes.saturating_add(unheard);
        let is_lost = follow.compare(part, asked, lost);
        if lost > 0 {
            info!(
                "[{}] {part:?} had no message for {} sizes and {unheard} openings or closings; \
                 {} in all since the stream began",
                self.api.name,
                found.sizes,
                follow.missed()
            );
        }
        if is_lost {
            let reason = format!("two loads of {part:?} differ from the stream");
            self.end_stream(End::Lost(reason));
        }
    }

    fn note_balances(&mut self, count: usize) {
        self.balance_misses = self.balance_misses.saturating_add(count);
        let wait = self.pace.balance_log;
        let is_due = self.balances_logged.is_none_or(|at| at.elapsed() >= wait);
        if count > 0 && is_due {
            info!(
                "[{}] {} balances have changed without a message so far",
                self.api.name, self.balance_misses
            );
            self.balances_logged = Some(Instant::now());
        }
    }

    fn start_stream(&mut self) {
        let is_due = self.has_stream && self.stream.is_none() && self.stream_due <= Instant::now();
        if !is_due || self.access.is_none() || self.checked < self.stream_ended {
            return;
        }
        let has_positions = self
            .schedules
            .contains_key(&Job::Load(Part::Positions(Category::Usdt)));
        let api = Arc::clone(&self.api);
        self.stream = Some(Stream::start(api, self.pace.watch, has_positions));
    }

    fn take(&mut self, news: Option<News>) -> Result<()> {
        match news {
            Some(News::Ready) => {
                info!("[{}] follows the stream", self.api.name);
                self.follow = Some(Follow::new());
                // What happened before the subscriptions came with no message.
                self.hurry_positions();
                self.hurry(Job::Load(Part::Trading));
            }
            Some(News::Data {
                topic: Topic::Position,
                rows,
                sent_ms: _,
            }) => self.take_positions(&rows),
            Some(News::Data {
                topic: Topic::Account,
                rows,
                sent_ms,
            }) => self.take_account(&rows, sent_ms),
            Some(News::Ended(end)) => self.end_stream(end),
            None => bail!("the task of the stream has ended"),
        }
        Ok(())
    }

    /// No message has certainly all positions, so none closes one that it does not name.
    fn take_positions(&mut self, rows: &[Value]) {
        let listed = self
            .api
            .lookup(|lookup| rows::positions(rows, Source::Stream, lookup));
        let is_whole = listed.is_whole;
        let is_doubtful = self.apply(listed);
        if !is_whole || is_doubtful {
            self.hurry_positions();
        }
    }

    fn take_account(&mut self, rows: &[Value], sent_ms: u64) {
        let level = self.access.as_ref().map(|(_, modes)| modes.level);
        let listed = match (rows, level) {
            ([account], Some(level)) => self
                .api
                .lookup(|lookup| rows::streamed_account(account, level, sent_ms, lookup)),
            _ => None,
        };
        let Some(mut listed) = listed else {
            self.end_stream(End::Lost("a message is not understood".to_string()));
            return;
        };
        // Only a list can say that nothing is owed.
        listed.loans.retain(|(_, owes)| *owes);
        self.absence.note_loans(&listed.loans);
        self.apply(listed);
        self.hurry(Job::Load(Part::Trading));
    }

    /// Publish the rows of a message. A part whose loads have failed for too long stays stale,
    /// but an end is taken at any time. Returns whether something is strange.
    fn apply(&mut self, listed: Listed) -> bool {
        let Output::Account(table) = &mut self.output else {
            return false;
        };
        for note in listed.notes {
            table.report(note);
        }
        if let Some(follow) = self.follow.as_mut() {
            listed
                .rows
                .iter()
                .for_each(|row| follow.heard(&row.holding));
        }
        let sorted = self.changes.sort(listed.rows);
        for row in sorted.rows {
            if is_fresh(&self.loaded, &self.schedules, &row) && self.changes.accept(&row) {
                table.update(row);
            }
        }
        sorted.is_doubtful
    }

    /// What is published stays: the loads go on, and make it stale if they fail as well.
    fn end_stream(&mut self, end: End) {
        self.stream = None;
        let lasted = self.follow.take().map(|follow| follow.since().elapsed());
        let [_, longest, refused] = self.pace.stream_retry;
        if lasted.is_some_and(|lasted| lasted >= longest) {
            self.stream_wait = first_wait(self.pace);
            self.stream_end = None;
        }
        let wait = match &end {
            End::Lost(_) => spread(self.stream_wait),
            End::Refused(_) => refused,
        };
        self.stream_ended = Instant::now();
        self.stream_due = later(self.stream_ended, wait);
        self.stream_wait = self.stream_wait.saturating_mul(2).min(longest);
        if self.stream_end.as_ref() != Some(&end) {
            let name = &self.api.name;
            warn!("[{name}] no stream: {end}; the loads go on");
            self.stream_end = Some(end);
        }
        // The key may have changed.
        self.hurry(Job::Check);
        self.hurry_positions();
        self.hurry(Job::Load(Part::Trading));
    }

    fn hurry_positions(&mut self) {
        for category in Category::ALL {
            self.hurry(Job::Load(Part::Positions(category)));
        }
    }

    fn hurry(&mut self, job: Job) {
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.hurry();
        }
    }

    fn succeeded(&mut self, job: Job) {
        self.held.remove(&job);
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
        self.hold(Job::Check);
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
        // Its messages also mean something else after a change of the mode.
        self.stream = None;
        self.follow = None;
        self.changes.restart();
        // A new start asks a refused request once more. Without that its part would never count
        // as loaded, and the load would not end.
        self.held.retain(|job, _| *job == Job::Check);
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

/// What a load shows that no message has told before it.
struct Difference {
    sizes: usize,
    /// Holdings that have opened or closed. Their messages may still come.
    changed: BTreeSet<Holding>,
}

/// Rows for the `missing` holdings that are not proven to be gone, and those that are.
fn judge_missing(
    changes: &mut Changes,
    absence: &mut Absence,
    (part, asked): (Part, Instant),
    listed: &Listed,
    mut missing: BTreeSet<Holding>,
    proof: &Proof,
) -> (Vec<Row<Holding>>, BTreeSet<Holding>) {
    // A load says nothing about what a message has told after it was asked for.
    missing.retain(|holding| !changes.is_heard_since(holding, asked));
    let unclear = absence.judge(part, listed.is_whole, &listed.rows, missing.clone(), proof);
    unclear.iter().for_each(|row| {
        missing.remove(&row.holding);
        changes.unclear(&row.holding);
    });
    if !listed.is_whole {
        missing.clear();
    }
    missing.iter().for_each(|holding| changes.gone(holding));
    (unclear, missing)
}

/// Whether the last good load of `part` is young enough.
fn is_recent(
    loaded: &BTreeMap<Part, Instant>,
    schedules: &BTreeMap<Job, Schedule>,
    part: Part,
) -> bool {
    let stretch = schedules.get(&Job::Load(part)).map_or(1, Schedule::stretch);
    let longest = part.longest_silence().saturating_mul(stretch);
    loaded.get(&part).is_some_and(|at| at.elapsed() <= longest)
}

/// Whether a row of a message may be published.
fn is_fresh(
    loaded: &BTreeMap<Part, Instant>,
    schedules: &BTreeMap<Job, Schedule>,
    row: &Row<Holding>,
) -> bool {
    let part = hw_crypto_priv::Holding::part(&row.holding);
    row.state == State::Closed || is_recent(loaded, schedules, part)
}

/// Rows with only the debt of each coin whose own row is not taken.
fn debts_of(
    rows: &[Row<Holding>],
    behind: &BTreeSet<Holding>,
    changes: &Changes,
) -> Vec<Row<Holding>> {
    let debt = |row: &Row<Holding>| {
        let State::Open(values) = &row.state else {
            return None;
        };
        let debt = values.iter().find(|(key, _)| *key == KEY_CASH_DEBT)?;
        Some(Row {
            holding: row.holding.clone(),
            mark: Some(changes.open_mark(&row.holding)?),
            state: State::Open(vec![*debt]),
        })
    };
    let of_behind = rows.iter().filter(|row| behind.contains(&row.holding));
    of_behind.filter_map(debt).collect()
}

/// Never ends without a stream. It can be cancelled without a loss.
async fn next_news(stream: &mut Option<Stream>) -> Option<News> {
    match stream {
        Some(stream) => stream.next().await,
        None => std::future::pending().await,
    }
}

fn first_wait(pace: &Pace) -> Duration {
    let [first, ..] = pace.stream_retry;
    first
}

/// Between half of `wait` and all of it. Many logins lose their streams at the same moment.
fn spread(wait: Duration) -> Duration {
    // Every one of these has other keys.
    let random = u32::try_from(RandomState::new().hash_one(0_u8) % 1_000).unwrap_or(0);
    let half = wait.checked_div(2).unwrap_or(wait);
    let part = half.saturating_mul(random).checked_div(1_000);
    half.saturating_add(part.unwrap_or_default())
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
