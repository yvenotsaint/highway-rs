//! One login: checks its key, loads its wallets again and again, and publishes them.
//!
//! The loads decide what is shown. The stream of the spot wallet only makes it faster, and while
//! it runs that wallet is loaded less often. A wallet whose loads fail for too long is stale.

mod follow;
mod jobs;
mod memory;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_crypto_priv::{ClaimError, Load, Part as _, Schedule, Table};
use hw_publisher::Publisher;
use log::{info, warn};
use thiserror::Error;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use self::follow::{event_bound, Feed, Follow};
pub(crate) use self::jobs::Wallet;
use self::jobs::{run_job, Checked, Done, Found, Job, Problem};
use self::memory::Memory;
use crate::access::{Modes, Refused};
use crate::api::listen::Product;
use crate::api::{Api, ApiError};
use crate::holding::{Holding, Part, PARTS};
use crate::rows::futures::outside_totals;
use crate::rows::overview;
use crate::rows::Listed;
use crate::stream::{End, News};

/// What a load of the spot wallet says against its stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Against {
    Nothing,
    /// Another balance.
    Other,
    /// Loads have won over a message.
    Overruled,
}

/// How often everything happens.
#[derive(Debug)]
pub(crate) struct Pace {
    /// `hw-core` wants a sign of life at least once per second.
    pub(crate) beat: Duration,
    /// The key and the kind of the account. The client can change both at any time.
    pub(crate) check: Duration,
    /// Without a good answer for so long, nobody knows what the key may do.
    pub(crate) longest_trust: Duration,
    /// The shortest time between the regular loads of a wallet. With many logins it is longer.
    pub(crate) load: Duration,
    /// Between two loads of one wallet. Two that both lack a position close it.
    pub(crate) gap: Duration,
    /// Between the starts of two logins.
    pub(crate) start: Duration,
    /// Between the loads of the spot wallet while its stream runs.
    pub(crate) followed: Duration,
    /// So long after a difference, its matching event has come.
    pub(crate) settle: Duration,
    /// Before the stream is tried again: at first, at most, and if Binance refuses it.
    pub(crate) stream_retry: [Duration; 3],
    /// A stream without a message, a ping or a pong for so long is dead.
    pub(crate) silence: Duration,
    /// Between two loads of the futures that events cause. Margin waits twice, options three
    /// times as long.
    pub(crate) event_gap: Duration,
    /// The key of a stream is renewed after so long.
    pub(crate) renew: Duration,
    /// The list of contracts is asked for again after so long.
    pub(crate) contracts: Duration,
}

pub(crate) const PACE: Pace = Pace {
    beat: Duration::from_millis(500),
    check: Duration::from_secs(300),
    longest_trust: Duration::from_secs(600),
    load: Duration::from_secs(30),
    gap: Duration::from_secs(3),
    start: Duration::from_millis(500),
    followed: Duration::from_secs(300),
    settle: Duration::from_millis(500),
    stream_retry: [
        Duration::from_secs(2),
        Duration::from_secs(60),
        Duration::from_secs(600),
    ],
    silence: Duration::from_secs(60),
    contracts: Duration::from_secs(3_600),
    event_gap: Duration::from_secs(5),
    // A listen key lives 60 minutes.
    renew: Duration::from_secs(1_500),
};

/// Money that is not read is taken back after so many overviews in a row that find none.
const EMPTY_LOOKS: u32 = 3;
/// So often a load whose pages do not fit is repeated soon.
const TORN_RETRIES: u32 = 3;

const OUTSIDE_TOTALS: &str =
    "USD-M: positions settled in other coins than USDT are not in the totals";

/// So many regular intervals without a whole answer make a wallet stale.
const LONGEST_AGE_INTERVALS: u32 = 3;

/// Whether the classic USD-M wallet has a position that its totals do not count.
fn is_outside_totals(wallet: Wallet, listed: &Listed) -> bool {
    wallet == Wallet::Usdm && listed.part == Part::UsdmPositions && outside_totals(listed)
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

/// How long the answers about one wallet are good.
struct Seen {
    until: Instant,
    is_stale: bool,
}

pub(crate) struct Session {
    api: Arc<Api>,
    pace: &'static Pace,
    /// How many logins share the limits.
    logins: u32,
    output: Output,
    /// The last check. `None` while the key is not trusted.
    checked: Option<Checked>,
    trusted: Instant,
    starts: Instant,
    schedules: BTreeMap<Job, Schedule>,
    jobs: JoinSet<Done>,
    seen: BTreeMap<Wallet, Seen>,
    /// The streams. The spot wallet has one of its own kind.
    follows: BTreeMap<Feed, Follow>,
    memory: Memory,
    /// The modes of the futures that the published rows were read with.
    modes: Option<Modes>,
    /// Loads of each wallet since it was begun, to know whether another one is wanted soon.
    loads: BTreeMap<Wallet, u32>,
    /// Loads of each wallet in a row whose pages did not fit together.
    torn: BTreeMap<Wallet, u32>,
    /// Jobs that Binance has refused: they are not to be hurried.
    refused: BTreeSet<Job>,
    /// Whether the overview has had its say since the account was begun.
    is_looked: bool,
    /// Above 0 while there is money that is not read: how many overviews in a row have to find
    /// nothing before it is taken back.
    unread_left: u32,
    /// Whether any overview has come since the program started.
    has_overview: bool,
    /// Numbers the loads, so that each is newer than the one before.
    marks: u64,
    /// What was last logged, so that it is not repeated.
    problems: BTreeMap<Job, String>,
}

impl Session {
    /// `number` is the place of the login in the settings.
    pub(crate) fn new(api: Api, out: Publisher, pace: &'static Pace, number: u32) -> Self {
        let now = Instant::now();
        let logins = u32::try_from(api.shared.settings.logins.len()).unwrap_or(u32::MAX);
        Self {
            api: Arc::new(api),
            logins,
            output: Output::Waiting(Some(out)),
            checked: None,
            trusted: now,
            starts: later(now, pace.start.saturating_mul(number)),
            schedules: BTreeMap::from([(Job::Check, Schedule::new(pace.check, pace.gap))]),
            jobs: JoinSet::new(),
            seen: BTreeMap::new(),
            follows: BTreeMap::new(),
            memory: Memory::default(),
            modes: None,
            loads: BTreeMap::new(),
            torn: BTreeMap::new(),
            refused: BTreeSet::new(),
            is_looked: false,
            unread_left: 0,
            has_overview: false,
            marks: 0,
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
                    self.watch_streams();
                    self.start_jobs();
                }
                Some(done) = self.jobs.join_next() => self.finish(done)?,
                (feed, news) = next_news(&mut self.follows) => self.take(feed, news)?,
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
        if self.checked.is_some() && self.trusted.elapsed() > self.pace.longest_trust {
            warn!(
                "[{}] the key could not be checked for too long",
                self.api.name
            );
            self.distrust();
        }
        self.watch_age();
        let may_post = self.api.may_post();
        for (job, schedule) in &mut self.schedules {
            // It waits for a check that succeeds.
            let is_held = *job == Job::Load(Wallet::Fund) && !may_post;
            if !is_held && schedule.due().is_some_and(|due| due <= now) {
                schedule.begin();
                self.jobs
                    .spawn(run_job(Arc::clone(&self.api), *job, self.pace.contracts));
            }
        }
    }

    /// Make the wallets stale whose loads have failed for too long.
    fn watch_age(&mut self) {
        let now = Instant::now();
        let is_old = |(_, seen): &(&Wallet, &Seen)| !seen.is_stale && now > seen.until;
        let old: Vec<Wallet> = self.seen.iter().filter(is_old).map(|(w, _)| *w).collect();
        for wallet in old {
            warn!("[{}] no news of {wallet:?}; it is stale", self.api.name);
            self.gap(wallet);
            if let Some(seen) = self.seen.get_mut(&wallet) {
                seen.is_stale = true;
            }
        }
    }

    /// Until when an answer of now about `wallet` is good. A stream makes loads rarer, never
    /// the age at which they are too old.
    fn good_until(&self, wallet: Wallet) -> Instant {
        let schedule = self.schedules.get(&Job::Load(wallet));
        let stretch = schedule.map_or(1, Schedule::stretch);
        let intervals = LONGEST_AGE_INTERVALS.saturating_mul(stretch);
        let regular = regular_interval(self.pace.load, wallet, self.logins);
        later(Instant::now(), regular.saturating_mul(intervals))
    }

    /// Nothing of this wallet is known any more. What it holds is stale.
    fn gap(&mut self, wallet: Wallet) {
        let Output::Account(table) = &mut self.output else {
            return;
        };
        for part in wallet.parts() {
            let load = Load {
                asked: Instant::now(),
                rows: Vec::new(),
                is_whole: false,
            };
            table.load(*part, load);
        }
    }

    /// The interval of the regular loads: the shortest step at which all logins together stay
    /// below 45 percent of the limit of Binance. Longer while a stream tells the changes, but
    /// still within the age limit.
    fn interval(&self, wallet: Wallet) -> Duration {
        let regular = regular_interval(self.pace.load, wallet, self.logins);
        if wallet == Wallet::Spot && self.is_ready(Feed::Spot) {
            let longest = regular.saturating_mul(2);
            regular.max(self.pace.followed.min(longest))
        } else {
            regular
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
            Ok(Found::Checked(checked)) => match self.accept(*checked) {
                Ok(()) => self.succeeded(job),
                Err(stop) => self.stop(job, &stop),
            },
            Ok(Found::Loaded {
                asked,
                uid,
                listed,
                modes,
            }) => match uid.map_or(Ok(()), |uid| self.claim(&uid)) {
                Ok(()) => {
                    self.succeeded(job);
                    if self.keeps_modes(modes) {
                        self.load(job, asked, listed);
                    }
                }
                Err(stop) => self.stop(job, &stop),
            },
            Ok(Found::Left { reason }) => self.left_out(job, reason),
            Ok(Found::Absent) => self.absent(job),
            Ok(Found::Overview { asked, names }) => {
                self.succeeded(job);
                self.look(asked, &names);
            }
            Err(Problem::Refused(refused)) => self.stop(job, &Stop::Refused(refused)),
            Err(Problem::Api(problem @ (ApiError::Key { .. } | ApiError::Signature { .. }))) => {
                self.stop(job, &Stop::Key(problem));
            }
            Err(Problem::Api(problem)) => {
                if job == Job::Load(Wallet::Overview) {
                    self.look_no_further();
                }
                self.failed(job, problem.to_string());
            }
        }
        Ok(())
    }

    /// Whether rows that were read with these modes can be published. A new mode gives the
    /// rows of all futures another meaning: they are stale until loaded with it.
    fn keeps_modes(&mut self, modes: Option<Modes>) -> bool {
        let Some(modes) = modes else {
            return true;
        };
        if self
            .modes
            .replace(modes)
            .is_none_or(|before| before == modes)
        {
            return true;
        }
        warn!(
            "[{}] a mode of the futures has changed; loading them again",
            self.api.name
        );
        let futures = [Wallet::Usdm, Wallet::Coinm, Wallet::PmUm, Wallet::PmCm];
        for wallet in futures {
            if self.schedules.contains_key(&Job::Load(wallet)) {
                self.gap(wallet);
                self.hurry(Job::Load(wallet));
            }
        }
        false
    }

    /// Whose account it is, which Binance says.
    fn claim(&self, uid: &str) -> Result<(), Stop> {
        self.api.shared.directory.claim(&self.api.name, uid)?;
        Ok(())
    }

    /// The exchange has told what the key may do, whose it is and what the account has.
    fn accept(&mut self, checked: Checked) -> Result<(), Stop> {
        let shared = Arc::clone(&self.api.shared);
        let name = &self.api.name;
        let account = shared.directory.claim(name, &checked.uid)?;
        if let Output::Waiting(out) = &mut self.output {
            let Some(out) = out.take() else {
                return Ok(());
            };
            info!("[{name}] reads {}.{}", account.owner(), account.name());
            self.output = Output::Account(Table::new(name, account, out, &PARTS));
        }
        self.trusted = Instant::now();
        self.api.allow_post(true);
        self.follows.values_mut().for_each(Follow::has_checked);
        let is_same = self.checked.as_ref().is_some_and(|last| {
            (&last.wallets, &last.unread) == (&checked.wallets, &checked.unread)
        });
        if let Output::Account(table) = &mut self.output {
            checked
                .notes
                .iter()
                .for_each(|note| table.report(note.clone()));
        }
        if is_same {
            return Ok(());
        }
        if self.checked.is_some() {
            warn!("[{name}] the kind of the account has changed; loading it again");
        }
        let (wallets, unread) = (checked.wallets.clone(), checked.unread.clone());
        self.checked = Some(checked);
        // Answers from before can mean something else.
        self.stop_loads();
        if let Output::Account(table) = &mut self.output {
            table.begin();
        }
        self.begin_wallets(&wallets, &unread);
        Ok(())
    }

    /// Schedule the loads of the wallets that the account has, and account for the others.
    fn begin_wallets(&mut self, wallets: &BTreeSet<Wallet>, unread: &BTreeSet<Wallet>) {
        let shared = &self.api.shared;
        let without_stream: BTreeSet<Product> = wallets
            .iter()
            .filter_map(|wallet| match feed_of(*wallet) {
                Some(Feed::Key(product)) => Some(product),
                Some(Feed::Spot) | None => None,
            })
            .filter(|product| !shared.key_streams.contains_key(product))
            .collect();
        if shared.is_demo() && !without_stream.is_empty() {
            let name = &self.api.name;
            info!("[{name}] no demo stream for {without_stream:?}; loads only");
        }
        // Portfolio margin has its positions in the parts of the futures.
        let loaded: BTreeSet<Part> = wallets.iter().flat_map(|w| w.parts()).copied().collect();
        for wallet in Wallet::ALL {
            if wallet == Wallet::Overview {
                // The first load waits for what the overview says. It has no age: a failing
                // one changes nothing.
                if wallets.contains(&wallet) {
                    let schedule = Schedule::new(self.interval(wallet), self.pace.gap);
                    self.schedules.insert(Job::Load(wallet), schedule);
                } else {
                    self.look_no_further();
                }
            } else if wallets.contains(&wallet) {
                let schedule = Schedule::new(self.interval(wallet), self.pace.gap);
                self.schedules.insert(Job::Load(wallet), schedule);
                let until = self.good_until(wallet);
                let seen = Seen {
                    until,
                    is_stale: false,
                };
                self.seen.insert(wallet, seen);
            } else if unread.contains(&wallet) {
                self.gap(wallet);
            } else {
                self.without(wallet, &loaded);
            }
        }
    }

    /// The account has no such wallet, so nothing is in it. Unless something was in it a moment
    /// ago: then nobody knows what has happened.
    fn without(&mut self, wallet: Wallet, loaded: &BTreeSet<Part>) {
        let Output::Account(table) = &mut self.output else {
            return;
        };
        for part in wallet.parts().iter().filter(|p| !loaded.contains(p)) {
            let is_whole = table.missing(*part, &BTreeSet::new()).is_empty();
            for _ in 0..part.looks() {
                let load = Load {
                    asked: Instant::now(),
                    rows: Vec::new(),
                    is_whole,
                };
                table.load(*part, load);
            }
        }
    }

    fn load(&mut self, job: Job, asked: Instant, listed: Vec<Listed>) {
        let Job::Load(wallet) = job else {
            return;
        };
        self.marks = self.marks.saturating_add(1);
        let is_single_asset = self.modes.is_some_and(|modes| !modes.multi_assets);
        let until = self.good_until(wallet);
        let Output::Account(table) = &mut self.output else {
            return;
        };
        let is_torn = listed.iter().any(|part| part.is_torn);
        let mut in_doubt = false;
        let mut is_different = false;
        let mut is_overruled = false;
        for mut part in listed {
            if is_single_asset && is_outside_totals(wallet, &part) {
                table.report(OUTSIDE_TOTALS.to_string());
            }
            let mark = part.mark.unwrap_or(self.marks);
            if part.mark.is_none() {
                part.rows.iter_mut().for_each(|row| row.mark = Some(mark));
            }
            is_overruled |= self.memory.prepare(table, &mut part, asked, mark);
            part.notes.into_iter().for_each(|note| table.report(note));
            let load = Load {
                asked,
                rows: part.rows,
                is_whole: part.is_whole,
            };
            let corrections = table.load(part.part, load);
            is_different |= corrections.sizes > 0;
            in_doubt |= table.is_in_doubt(part.part);
        }
        let is_repeated = self.heard_of(wallet, until, is_torn);
        if self.wants_another(wallet) || in_doubt || is_repeated {
            self.hurry(job);
        }
        if wallet == Wallet::Spot {
            let told = match (is_overruled, is_different) {
                (true, _) => Against::Overruled,
                (false, true) => Against::Other,
                (false, false) => Against::Nothing,
            };
            self.check_stream(asked, told);
        }
    }

    /// An answer whose pages do not fit is no news of the wallet. Whether to ask again soon.
    fn heard_of(&mut self, wallet: Wallet, until: Instant, is_torn: bool) -> bool {
        let torn = self.torn.entry(wallet).or_default();
        if is_torn {
            *torn = torn.saturating_add(1);
            return *torn <= TORN_RETRIES;
        }
        *torn = 0;
        let seen = Seen {
            until,
            is_stale: false,
        };
        self.seen.insert(wallet, seen);
        false
    }

    /// Whether what has just been loaded needs one more load soon: some parts are complete only
    /// after two.
    fn wants_another(&mut self, wallet: Wallet) -> bool {
        let loads = self.loads.entry(wallet).or_default();
        *loads = loads.saturating_add(1);
        let wanted = wallet.parts().iter().map(|part| part.looks()).max();
        *loads < wanted.unwrap_or(1)
    }

    fn check_stream(&mut self, asked: Instant, told: Against) {
        let is_different = told == Against::Other;
        let follow = self.follows.get_mut(&Feed::Spot);
        let is_lost = follow.is_some_and(|follow| follow.has_lost(asked, is_different));
        let reason = if told == Against::Overruled {
            "the loads contradict the stream"
        } else if is_lost {
            "a load shows another balance than the stream"
        } else {
            return;
        };
        if self.is_ready(Feed::Spot) {
            self.end_stream(Feed::Spot, End::Lost(reason.to_string()));
        }
    }

    /// The key may not read this wallet, or the account does not have it.
    fn left_out(&mut self, job: Job, reason: String) {
        let Job::Load(wallet) = job else {
            return;
        };
        if let Some(schedule) = self.schedules.get_mut(&job) {
            // Asking again soon is of no use.
            schedule.refused();
            self.refused.insert(job);
        }
        if let Output::Account(table) = &mut self.output {
            table.report(format!("{wallet:?} is left out: {reason}"));
        }
        // What the overview cannot tell changes nothing.
        if wallet == Wallet::Overview {
            self.look_no_further();
            return;
        }
        self.gap(wallet);
        if let Some(seen) = self.seen.get_mut(&wallet) {
            seen.is_stale = true;
        }
    }

    /// Binance does not have the call of this wallet. It is asked again rarely, and until it
    /// answers, nothing is in it, unless something was before.
    fn absent(&mut self, job: Job) {
        let Job::Load(wallet) = job else {
            return;
        };
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.refused();
            self.refused.insert(job);
        }
        self.without(wallet, &BTreeSet::new());
        self.seen.remove(&wallet);
        if let Output::Account(table) = &mut self.output {
            table.report(format!("Binance does not have the call of {wallet:?} yet"));
        }
    }

    /// Money in a wallet that is not read: nobody may take the cash for all of it.
    fn look(&mut self, asked: Instant, names: &[String]) {
        let is_loaded = |wallet: &Wallet| {
            let job = Job::Load(*wallet);
            self.schedules.contains_key(&job) && !self.refused.contains(&job)
        };
        let unread: Vec<&String> = names
            .iter()
            .filter(|name| !overview::is_read(name, is_loaded))
            .collect();
        self.has_overview = true;
        let had_unread = self.unread_left > 0;
        self.unread_left = if unread.is_empty() {
            self.unread_left.saturating_sub(1)
        } else {
            EMPTY_LOOKS
        };
        let is_unread = self.unread_left > 0;
        let Output::Account(table) = &mut self.output else {
            return;
        };
        for name in &unread {
            table.report(overview::line(name));
        }
        // What was complete cannot be taken back: the account has to be loaded anew.
        if is_unread && !had_unread && table.is_loaded() {
            self.begin_anew();
            return;
        }
        self.is_looked = true;
        let load = Load {
            asked,
            rows: Vec::new(),
            is_whole: !is_unread,
        };
        table.load(Part::Unread, load);
    }

    /// No overview has come, so what the last one has found stays. Without any, nobody knows
    /// whether there is money elsewhere.
    fn look_no_further(&mut self) {
        if self.is_looked {
            return;
        }
        self.is_looked = true;
        if self.unread_left > 0 || !self.has_overview {
            self.gap(Wallet::Overview);
        } else {
            self.without(Wallet::Overview, &BTreeSet::new());
        }
    }

    /// Load everything again, for what `hw-core` was told is complete.
    fn begin_anew(&mut self) {
        let Some(checked) = &self.checked else {
            return;
        };
        let (wallets, unread) = (checked.wallets.clone(), checked.unread.clone());
        self.stop_loads();
        if let Output::Account(table) = &mut self.output {
            table.begin();
        }
        self.begin_wallets(&wallets, &unread);
    }

    fn is_ready(&self, feed: Feed) -> bool {
        self.follows.get(&feed).is_some_and(Follow::is_ready)
    }

    /// Whether a wallet of this stream is loaded, and Binance has not refused it.
    fn is_wanted(&self, feed: Feed) -> bool {
        let is_loaded = |wallet: &Wallet| {
            let job = Job::Load(*wallet);
            self.schedules.contains_key(&job) && !self.refused.contains(&job)
        };
        let has_address = match feed {
            Feed::Spot => true,
            Feed::Key(product) => self.api.shared.key_streams.contains_key(&product),
        };
        has_address && wallets_of(feed).any(|wallet| is_loaded(&wallet))
    }

    /// Start the streams that are due, load for what they have told, and load the spot wallet as
    /// often as its stream makes right.
    fn watch_streams(&mut self) {
        let interval = self.interval(Wallet::Spot);
        if let Some(schedule) = self.schedules.get_mut(&Job::Load(Wallet::Spot)) {
            schedule.set_interval(interval);
        }
        let feeds: BTreeSet<Feed> = Wallet::ALL.into_iter().filter_map(feed_of).collect();
        for feed in feeds {
            let is_wanted = self.is_wanted(feed);
            if !is_wanted {
                if let Some(follow) = self.follows.get_mut(&feed) {
                    follow.stop();
                }
                continue;
            }
            let used = match feed {
                Feed::Spot => 0,
                Feed::Key(product) => self.api.shared.used_percent(product.venue().pool()),
            };
            let bound = event_bound(feed, self.pace.event_gap, used);
            let follow = self.follows.entry(feed);
            let follow = follow.or_insert_with(|| Follow::new(self.pace, feed));
            let is_triggered = follow.take_trigger(bound);
            // Without a check that succeeded, no listen key is asked for.
            if self.checked.is_some() {
                follow.start(&self.api);
            }
            if is_triggered {
                self.hurry_feed(feed);
            }
        }
    }

    fn hurry_feed(&mut self, feed: Feed) {
        for wallet in wallets_of(feed) {
            self.hurry(Job::Load(wallet));
        }
    }

    fn take(&mut self, feed: Feed, news: Option<News>) -> Result<()> {
        let Some(follow) = self.follows.get_mut(&feed) else {
            return Ok(());
        };
        match news {
            Some(News::Ready) => {
                info!("[{}] follows the {feed:?} stream", self.api.name);
                follow.ready();
                // What changed before the stream was there.
                self.hurry_feed(feed);
            }
            Some(News::Rows(listed)) => self.update(listed),
            Some(News::Changed) => follow.changed(),
            Some(News::Unknown(name)) => {
                if let Output::Account(table) = &mut self.output {
                    table.report(format!("the stream sends an unknown event: {name}"));
                }
            }
            Some(News::Ended(end)) => self.end_stream(feed, end),
            None => bail!("the task of the stream has ended"),
        }
        Ok(())
    }

    fn update(&mut self, listed: Listed) {
        let Output::Account(table) = &mut self.output else {
            return;
        };
        listed.notes.into_iter().for_each(|note| table.report(note));
        self.memory.heard(&listed.rows);
        listed.rows.into_iter().for_each(|row| table.update(row));
    }

    /// What is published stays. The loads begin at once, and come as often as without a stream.
    fn end_stream(&mut self, feed: Feed, end: End) {
        let Some(follow) = self.follows.get_mut(&feed) else {
            return;
        };
        let was_ready = follow.is_ready();
        if let Some(problem) = follow.end(end) {
            let name = &self.api.name;
            warn!("[{name}] no {feed:?} stream: {problem}; loading until it is back");
        }
        if feed == Feed::Spot {
            let until = self.good_until(Wallet::Spot);
            if let Some(seen) = self.seen.get_mut(&Wallet::Spot) {
                seen.until = seen.until.min(until);
            }
            // The key may have changed.
            self.hurry(Job::Check);
        }
        // A key that could not be made leaves the loads as they are.
        if was_ready || feed == Feed::Spot {
            self.hurry_feed(feed);
        }
    }

    fn hurry(&mut self, job: Job) {
        if self.refused.contains(&job) {
            return;
        }
        if let Some(schedule) = self.schedules.get_mut(&job) {
            schedule.hurry();
        }
    }

    fn succeeded(&mut self, job: Job) {
        self.refused.remove(&job);
        let used = match job {
            Job::Check => 0,
            Job::Load(wallet) => self.api.shared.used_percent(wallet.pool()),
        };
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
        if job == Job::Check {
            self.api.allow_post(false);
            // No listen key is made or renewed after a check that has failed.
            let keyed = self.follows.iter_mut().filter(|(f, _)| **f != Feed::Spot);
            keyed.for_each(|(_, follow)| follow.halt());
        }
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
            self.refused.insert(Job::Check);
        }
        let unknown = self.api.shared.directory.unknown_count();
        if let Output::Waiting(Some(out)) = &mut self.output {
            out.set_unknown_codes(unknown);
        }
    }

    fn distrust(&mut self) {
        self.api.allow_post(false);
        self.checked = None;
        self.stop_loads();
        if let Output::Account(table) = &mut self.output {
            table.lose();
        }
    }

    /// Their answers are thrown away. A running check is as well, and comes again.
    fn stop_loads(&mut self) {
        self.jobs = JoinSet::new();
        self.follows.values_mut().for_each(Follow::stop);
        self.seen.clear();
        self.loads.clear();
        self.is_looked = false;
        self.refused.retain(|job| *job == Job::Check);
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

/// The stream that tells of changes in this wallet.
fn feed_of(wallet: Wallet) -> Option<Feed> {
    let product = match wallet {
        Wallet::Spot => return Some(Feed::Spot),
        Wallet::Usdm => Product::Usdm,
        Wallet::Coinm => Product::Coinm,
        Wallet::Options => Product::Options,
        Wallet::Cross | Wallet::Isolated => Product::Margin,
        Wallet::Pm | Wallet::PmUm | Wallet::PmCm => Product::Portfolio,
        Wallet::EarnFlexible
        | Wallet::EarnLocked
        | Wallet::Fund
        | Wallet::P2p
        | Wallet::Overview => return None,
    };
    Some(Feed::Key(product))
}

fn wallets_of(feed: Feed) -> impl Iterator<Item = Wallet> {
    Wallet::ALL
        .into_iter()
        .filter(move |wallet| feed_of(*wallet) == Some(feed))
}

/// The next news of any stream. It can be cancelled without a loss.
async fn next_news(follows: &mut BTreeMap<Feed, Follow>) -> (Feed, Option<News>) {
    std::future::poll_fn(|context| {
        for (feed, follow) in follows.iter_mut() {
            if let Poll::Ready(news) = follow.poll_next(context) {
                return Poll::Ready((*feed, news));
            }
        }
        Poll::Pending
    })
    .await
}

/// The smallest of 1, 2, 4 and 10 times `shortest` at which `logins` stay below 45 percent of
/// the limit.
pub(crate) fn regular_interval(shortest: Duration, wallet: Wallet, logins: u32) -> Duration {
    let base = shortest.saturating_mul(wallet.slowness());
    let allowed = u128::from(wallet.pool().limit()).saturating_mul(45);
    let spent = u128::from(logins)
        .saturating_mul(u128::from(wallet.weight()))
        .saturating_mul(60_000)
        .saturating_mul(100);
    let fits = |interval: &Duration| {
        let room = allowed.saturating_mul(interval.as_millis());
        spent <= room
    };
    let steps = [1, 2, 4, 10].map(|factor| base.saturating_mul(factor));
    let longest = base.saturating_mul(10);
    steps.into_iter().find(fits).unwrap_or(longest)
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_logins_load_less_often() {
        let seconds =
            |wallet, logins| regular_interval(Duration::from_secs(30), wallet, logins).as_secs();
        assert_eq!(seconds(Wallet::Usdm, 1), 30);
        // 100 logins with 21 for the futures: 2100 in a minute at 60 s is above 45 percent of 2400.
        assert_eq!(seconds(Wallet::Usdm, 100), 120);
        assert_eq!(seconds(Wallet::Spot, 100), 60);
        assert_eq!(seconds(Wallet::Usdm, 10_000), 300);
    }
}
