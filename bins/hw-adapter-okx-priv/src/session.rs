//! One login: checks its key, follows the stream of its account, loads everything again and again,
//! and publishes it.
//!
//! The loads alone are enough. The stream makes it faster, and while it runs they come less often.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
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

use crate::access::{check, Access, Refused};
use crate::api::{Api, ApiError, Reply, BALANCE, CONFIG, FUNDING, POSITIONS};
use crate::follow::{is_repeated, Follow};
use crate::holding::{Holding, Part};
use crate::rows::{balance, funding, instruments_of, positions, Listed, Source};
use crate::stream::{End, News, Rows, Stream};

/// How often everything happens.
#[derive(Debug)]
pub(crate) struct Pace {
    /// `hw-core` wants a sign of life at least once per second.
    pub(crate) beat: Duration,
    /// The key and the modes of the account. The client can change both at any time.
    pub(crate) check: Duration,
    /// Without a good answer for so long, nobody knows what the key may do.
    pub(crate) longest_trust: Duration,
    /// Positions and the trading account, without a stream.
    pub(crate) trading: Duration,
    /// The same while the stream sends its snapshots.
    pub(crate) followed: Duration,
    pub(crate) funding: Duration,
    /// Between two snapshots of the stream, while it has something to repeat. Usually there are
    /// 5 s.
    pub(crate) longest_gap: Duration,
    /// So long after the last load, what the stream does not list is stale.
    pub(crate) longest_unseen: Duration,
    /// Before the stream is tried again: at first, at most, and if OKX refuses it.
    pub(crate) stream_retry: [Duration; 3],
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
    followed: Duration::from_secs(60),
    funding: Duration::from_secs(30),
    longest_gap: Duration::from_secs(20),
    longest_unseen: Duration::from_secs(90),
    stream_retry: [
        Duration::from_secs(2),
        Duration::from_secs(60),
        Duration::from_secs(600),
    ],
    gap: Duration::from_secs(5),
    start: Duration::from_millis(500),
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Job {
    Check,
    Load(Part),
}

const PARTS: [Part; 3] = [Part::Positions, Part::Trading, Part::Funding];
/// Those that the stream has.
const STREAMED: [Part; 2] = [Part::Positions, Part::Trading];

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
    /// The last check. `None` while the key is not trusted.
    access: Option<Access>,
    checked: Instant,
    starts: Instant,
    schedules: BTreeMap<Job, Schedule>,
    jobs: JoinSet<Done>,
    stream: Option<Stream>,
    /// `None` until the stream is ready.
    follow: Option<Follow>,
    /// When to start the next one, and the wait after that.
    stream_due: Instant,
    stream_wait: Duration,
    stream_end: Option<End>,
    /// When the last good load of each part was asked for.
    loaded: BTreeMap<Part, Instant>,
    /// The parts whose call the key may not use.
    held: BTreeSet<Part>,
    /// How long the next load of each part waits that is not complete.
    waits: BTreeMap<Part, Duration>,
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
            stream: None,
            follow: None,
            stream_due: now,
            stream_wait: first_wait(pace),
            stream_end: None,
            loaded: BTreeMap::new(),
            held: BTreeSet::new(),
            waits: BTreeMap::new(),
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
            Err(problem) => self.refused(job, problem),
        }
        Ok(())
    }

    /// The account stops for a key that is not accepted, and if it may not even tell what it may
    /// do. A right that is missing for one other call holds only that part.
    fn refused(&mut self, job: Job, problem: ApiError) {
        match (job, problem) {
            (_, problem @ ApiError::Key { .. })
            | (Job::Check, problem @ ApiError::Denied { .. }) => {
                self.stop(job, &Stop::Key(problem));
            }
            (Job::Load(part), problem @ ApiError::Denied { .. }) => self.hold(part, &problem),
            (_, problem) => self.failed(job, problem.to_string()),
        }
    }

    /// The part is stale and not complete, and asked for again after 10 minutes.
    fn hold(&mut self, part: Part, problem: &ApiError) {
        let job = Job::Load(part);
        self.log(job, format!("{problem}; {part:?} is stale"));
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.refused();
        }
        self.held.insert(part);
        if let Output::Account(table) = &mut self.output {
            let load = Load {
                asked: Instant::now(),
                rows: Vec::new(),
                is_whole: false,
            };
            table.load(part, load);
        }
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
        let known = self.access.as_ref().map(|last| last.modes);
        if known == Some(access.modes) {
            return Ok(());
        }
        if known.is_some() {
            warn!("[{name}] the mode of the account has changed; loading it again");
        }
        let copies_trades = access.copies_trades;
        self.access = Some(access);
        let Output::Account(table) = &mut self.output else {
            return Ok(());
        };
        if copies_trades {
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
        let has_repeated = rows.iter().any(is_repeated);
        self.loaded.insert(part, asked);
        let corrections = table.load(
            part,
            Load {
                asked,
                rows,
                is_whole,
            },
        );
        let is_in_doubt = table.is_in_doubt(part);
        let is_complete = table.is_complete(part);
        if is_in_doubt {
            self.hurry(job);
        } else if is_complete {
            self.waits.remove(&part);
        } else {
            self.hurry_missing(part);
        }
        // A newer change can still be on its way in a message. Another size of a change that
        // was known already is what a message should have told.
        let is_different = corrections.same_change > 0;
        let Some(follow) = self.follow.as_mut().filter(|_| STREAMED.contains(&part)) else {
            return;
        };
        let longest = self.pace.longest_gap;
        let reason = if follow.compare(part, asked, is_different) {
            format!("two loads of {part:?} differ from the stream")
        } else if follow.is_overdue(part, asked, has_repeated, longest) {
            format!("the stream has no news of {part:?}")
        } else {
            return;
        };
        self.end_stream(End::Lost(reason));
    }

    /// Only what is not complete is loaded soon again, with waits that grow.
    fn hurry_missing(&mut self, part: Part) {
        let wait = self.waits.entry(part).or_insert(self.pace.gap);
        if let Some(schedule) = self.schedules.get_mut(&Job::Load(part)) {
            schedule.hurry_after(*wait);
        }
        *wait = wait.saturating_mul(2).min(self.pace.followed);
    }

    fn hurry(&mut self, job: Job) {
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.hurry();
        }
    }

    /// Start the stream if that is due, and load less often while its snapshots come.
    fn watch_stream(&mut self) {
        for part in STREAMED {
            let Some(schedule) = self.schedules.get_mut(&Job::Load(part)) else {
                continue;
            };
            let longest = self.pace.longest_gap;
            let follow = self.follow.as_ref();
            schedule.set_interval(
                if follow.is_some_and(|follow| follow.is_regular(part, longest)) {
                    self.pace.followed
                } else {
                    self.pace.trading
                },
            );
        }
        let Some(access) = &self.access else {
            return;
        };
        if self.stream.is_none() && self.stream_due <= Instant::now() {
            let has_positions = self.schedules.contains_key(&Job::Load(Part::Positions));
            let api = Arc::clone(&self.api);
            self.stream = Some(Stream::start(api, access.uid.clone(), has_positions));
        }
    }

    fn take(&mut self, news: Option<News>) -> Result<()> {
        match news {
            Some(News::Ready) => {
                info!("[{}] follows the stream", self.api.name);
                self.follow = Some(Follow::new());
            }
            Some(News::Rows(rows)) => self.take_rows(rows),
            Some(News::Ended(end)) => self.end_stream(end),
            None => bail!("the task of the stream has ended"),
        }
        Ok(())
    }

    fn take_rows(&mut self, message: Rows) {
        let Output::Account(table) = &mut self.output else {
            return;
        };
        let part = message.part;
        // What the loads cannot confirm is not used.
        if self.held.contains(&part) {
            return;
        }
        for note in message.notes {
            table.report(note);
        }
        let mut shows_ended = false;
        for row in message.rows {
            shows_ended |= table.repeats_ended(&row);
            table.update(row);
        }
        if shows_ended {
            let reason = format!("it still shows what the loads of {part:?} lack");
            self.end_stream(End::Lost(reason));
            return;
        }
        let Some(snapshot) = message.snapshot else {
            return;
        };
        table.hear(part);
        let missing = snapshot.listed.map(|listed| table.missing(part, &listed));
        let loaded = self.loaded.get(&part);
        let schedule = self.schedules.get(&Job::Load(part));
        let stretch = schedule.map_or(1, Schedule::stretch);
        let longest = self.pace.longest_unseen.saturating_mul(stretch);
        if loaded.is_none_or(|at| at.elapsed() > longest) {
            // Only a load can tell whether they are gone, and there is none.
            missing.iter().flatten().for_each(|h| table.doubt(h));
        }
        let follow = self.follow.as_mut();
        if follow.is_some_and(|follow| follow.snapshot(part, missing)) {
            self.hurry(Job::Load(part));
        }
    }

    /// What is published stays: the loads begin at once, and make it stale if they fail as well.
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
        self.stream_due = later(Instant::now(), wait);
        self.stream_wait = self.stream_wait.saturating_mul(2).min(longest);
        if self.stream_end.as_ref() != Some(&end) {
            let name = &self.api.name;
            warn!("[{name}] no stream: {end}; loading every few seconds until it is back");
            self.stream_end = Some(end);
        }
        // The key may have changed.
        self.hurry(Job::Check);
        for part in STREAMED {
            self.hurry(Job::Load(part));
        }
    }

    fn succeeded(&mut self, job: Job) {
        let used = self.api.used_percent();
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.succeeded(used);
        }
        if let Job::Load(part) = job {
            self.held.remove(&part);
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
        // Its messages also mean something else after a change of the mode.
        self.stream = None;
        self.follow = None;
        self.schedules.retain(|job, _| *job == Job::Check);
        self.held.clear();
        self.waits.clear();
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
    if part == Part::Positions {
        api.learn(&instruments_of(&data)).await;
    }
    let listed = api.lookup(|lookup| match part {
        Part::Positions => Some(positions(&data, lookup)),
        Part::Trading => balance(&data, Source::Load, lookup),
        Part::Funding => Some(funding(&data, asked_ms, lookup)),
    });
    Ok(Found::Rows(asked, listed))
}

#[cfg(test)]
mod tests;
