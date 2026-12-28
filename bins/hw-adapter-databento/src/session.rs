#![forbid(unsafe_code)]

//! The connection to Databento: login, subscriptions, and what happens when it breaks.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::pin;
use std::time::Duration;

use databento::live::{SlowReaderBehavior, Subscription};
use databento::LiveClient;
use dbn::{ErrorCode, Schema, VersionUpgradePolicy};
use hw_crypto::{now_ns, Ended};
use log::{error, info, warn};
use time::OffsetDateTime;
use tokio::signal::unix::{signal, Signal, SignalKind};
use tokio::time::{Instant, Interval};

use crate::feed::{Feed, Note};
use crate::options::Order;

/// Signs of life to `hw-core`.
const TICK: Duration = Duration::from_millis(500);

/// Databento sends a sign of life after so many seconds without data.
const HEARTBEAT_S: i64 = 10;

/// The connection counts as lost after so long without a record. The client has such a limit
/// too, but it starts again with every call of `next_record`, so here with every tick.
const LONGEST_SILENCE: Duration = Duration::from_secs(15);

/// Waiting times between two logins. Databento asks for at least a second.
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// A session that lasted so long starts the waiting times again.
const GOOD_SESSION: Duration = Duration::from_secs(60);

/// A replay starts so long before the last record, because records of different instruments and
/// venues do not come in the order of their times.
const OVERLAP_NS: u64 = 10_000_000_000;

/// After a longer outage the past is not asked for.
const LONGEST_REPLAY_NS: u64 = 3_600_000_000_000;

/// How long to wait for the end of the past.
const LONGEST_PAST: Duration = Duration::from_secs(300);

/// A broken book needs a new session, but not more often than this.
const BOOK_RELOAD_GAP: Duration = Duration::from_secs(600);

/// Databento takes ten requests in a second.
const REQUEST_GAP: Duration = Duration::from_millis(110);

/// Symbols in one request.
const SYMBOLS_PER_REQUEST: usize = 500;

/// Why a session ended.
#[derive(Debug, PartialEq, Eq)]
enum Cut {
    Halt(Ended),
    /// Worth another try.
    Lost(String),
    /// Worth another try that asks for less of the past.
    PastRefused(String),
    /// The same request would be refused again.
    Refused(String),
}

/// How much of the past a session asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Past {
    /// What came during the outage, and the definitions.
    Outage,
    Definitions,
    Nothing,
}

/// SIGINT and SIGTERM.
struct Stop {
    interrupt: Signal,
    terminate: Signal,
}

impl Stop {
    fn new() -> io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn wait(&mut self) {
        tokio::select! {
            // CANCEL-SAFE: `recv` loses no signal, and the program ends after either.
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }
}

/// What a session still waits for before it is live.
struct Waiting {
    /// Schemas whose past has not come as a whole.
    schemas: usize,
    since: Instant,
    /// To ask for once the definitions are there.
    then: Vec<Subscription>,
    /// Everything since the last session comes.
    has_no_gap: bool,
}

pub(crate) struct Runner<'a> {
    feed: Feed,
    order: &'a Order,
    dataset: String,
    stop: Stop,
    ticks: Interval,
    past: Past,
    was_live: bool,
    waiting: Option<Waiting>,
    last_reload: Option<Instant>,
}

impl<'a> Runner<'a> {
    pub(crate) fn new(feed: Feed, dataset: &str, order: &'a Order) -> io::Result<Self> {
        Ok(Self {
            feed,
            order,
            dataset: dataset.to_owned(),
            stop: Stop::new()?,
            ticks: tokio::time::interval(TICK),
            past: Past::Definitions,
            was_live: false,
            waiting: None,
            last_reload: None,
        })
    }

    /// Publish until the user stops the program or `hw-core` restarts.
    pub(crate) async fn run(mut self) -> Ended {
        let mut wait = FIRST_WAIT;
        loop {
            let started = Instant::now();
            let cut = match self.session().await {
                Ok(never) => match never {},
                Err(cut) => cut,
            };
            self.feed.connection_lost();
            let next = match cut {
                Cut::Halt(ended) => return ended,
                Cut::Refused(text) => return self.give_up(&text).await,
                Cut::PastRefused(text) => {
                    warn!("[databento] {text}; next try with less of the past");
                    self.past = match self.past {
                        Past::Outage => Past::Definitions,
                        Past::Definitions | Past::Nothing => Past::Nothing,
                    };
                    FIRST_WAIT
                }
                Cut::Lost(text) => {
                    if self.waiting.is_none() && started.elapsed() >= GOOD_SESSION {
                        wait = FIRST_WAIT;
                    }
                    self.past = Past::Outage;
                    warn!("[databento] {text}; next login in {} s", wait.as_secs());
                    wait
                }
            };
            wait = next.saturating_mul(2).min(LONGEST_WAIT);
            if let Err(Cut::Halt(ended)) = self.during(pause(next)).await {
                return ended;
            }
        }
    }

    /// Stay alive without another login. If the program ended, a supervisor would start it again
    /// and again into the same refusal.
    async fn give_up(&mut self, text: &str) -> Ended {
        error!("[databento] {text}. There is no other try: correct it and restart the adapter");
        loop {
            tokio::select! {
                // CANCEL-SAFE: a tick may be lost, and the next one comes soon.
                () = self.stop.wait() => return Ended::Finished,
                _ = self.ticks.tick() => self.feed.publisher().heartbeat(),
            }
        }
    }

    /// One login, until it ends. It never ends well.
    async fn session(&mut self) -> Result<Infallible, Cut> {
        self.waiting = None;
        let mut client = self
            .during(connect(self.order, self.dataset.clone()))
            .await?;
        info!("[databento] logged in to {}", self.dataset);
        self.feed.begin_session();
        let (first, waiting) = self.subscriptions();
        self.waiting = Some(waiting);
        self.during(async {
            subscribe(&mut client, first).await?;
            client.start().await
        })
        .await?;
        if self.is_past_over() {
            self.go_live(&mut client).await?;
        }
        let end = self.stream(&mut client).await;
        if matches!(end, Err(Cut::Halt(_))) {
            drop(tokio::time::timeout(TICK, client.close()).await);
            // CANCEL-SAFE: the program ends anyway if the farewell does not arrive.
        }
        end
    }

    async fn stream(&mut self, client: &mut LiveClient) -> Result<Infallible, Cut> {
        let mut last_heard = Instant::now();
        loop {
            let note = tokio::select! {
                // CANCEL-SAFE: `wait` and `tick` lose nothing that matters, and `next_record`
                // is documented to keep what it has read.
                () = self.stop.wait() => return Err(Cut::Halt(Ended::Finished)),
                _ = self.ticks.tick() => {
                    self.beat()?;
                    if last_heard.elapsed() >= LONGEST_SILENCE {
                        return Err(Cut::Lost("Databento has gone silent".into()));
                    }
                    Note::Nothing
                }
                record = client.next_record() => match record {
                    Ok(Some(record)) => {
                        last_heard = Instant::now();
                        self.feed.on_record(record)
                    }
                    Ok(None) => return Err(Cut::Lost("Databento closed the connection".into())),
                    Err(error) => return Err(self.cut(&error)),
                },
            };
            self.on_note(note)?;
            if self.waiting.is_some() && self.is_past_over() {
                self.go_live(client).await?;
            }
        }
    }

    fn on_note(&mut self, note: Note) -> Result<(), Cut> {
        match note {
            Note::Nothing => {}
            Note::Heartbeat => self.end_past(usize::MAX),
            Note::ReplayCompleted => self.end_past(1),
            Note::Error(code, text) => return self.on_error(code, &text),
        }
        Ok(())
    }

    fn end_past(&mut self, schemas: usize) {
        if let Some(waiting) = &mut self.waiting {
            waiting.schemas = waiting.schemas.saturating_sub(schemas);
        }
    }

    fn is_past_over(&self) -> bool {
        let is_over = |w: &Waiting| w.schemas == 0 || w.since.elapsed() >= LONGEST_PAST;
        self.waiting.as_ref().is_none_or(is_over)
    }

    fn on_error(&mut self, code: ErrorCode, text: &str) -> Result<(), Cut> {
        let text = format!("Databento says: {}", self.order.key.hide_in(text));
        match code {
            ErrorCode::InvalidSubscription | ErrorCode::ReplayDataAgedOut
                if self.waiting.is_some() && self.past != Past::Nothing =>
            {
                return Err(Cut::PastRefused(text))
            }
            ErrorCode::AuthFailed
            | ErrorCode::ApiKeyDeactivated
            | ErrorCode::InvalidSubscription
            | ErrorCode::ReplayDataAgedOut => return Err(Cut::Refused(text)),
            ErrorCode::ConnectionLimitExceeded | ErrorCode::InternalError => {
                return Err(Cut::Lost(text))
            }
            ErrorCode::SkippedRecordsAfterSlowReading => {
                warn!("[databento] {text}");
                self.feed.quotes_skipped();
            }
            // Databento closes the connection if it is serious.
            ErrorCode::SymbolResolutionFailed | ErrorCode::Unset | _ => {
                warn!("[databento] {text}");
            }
        }
        Ok(())
    }

    /// What to ask for at the start of a session, and what then.
    fn subscriptions(&self) -> (Vec<Subscription>, Waiting) {
        let request = |schema, start: Option<OffsetDateTime>| {
            Subscription::builder()
                .symbols(self.order.symbols.clone())
                .schema(schema)
                .stype_in(self.order.stype)
                .use_snapshot(schema == Schema::Mbo)
                .maybe_start(start.filter(|_| schema != Schema::Mbo))
                .build()
        };
        let resume = (self.was_live && self.past == Past::Outage)
            .then(|| replay_start(self.feed.last_seen()?, now_ns()))
            .flatten();
        let schemas = self.feed.plan().schemas.iter();
        let market: Vec<_> = schemas.map(|schema| request(*schema, resume)).collect();
        let definitions = (self.past != Past::Nothing).then_some(OffsetDateTime::UNIX_EPOCH);
        let mut first = vec![request(Schema::Definition, definitions)];
        let mut then = Vec::new();
        // The first time nobody knows the instruments, so their definitions come alone.
        if self.past != Past::Nothing && !self.was_live {
            then = market;
        } else {
            first.extend(market);
        }
        let waiting = Waiting {
            schemas: first.iter().filter(|s| s.start.is_some()).count(),
            since: Instant::now(),
            then,
            has_no_gap: resume.is_some(),
        };
        if self.was_live && resume.is_none() {
            warn!("[databento] no replay of the outage; its trades are missing");
        }
        (first, waiting)
    }

    async fn go_live(&mut self, client: &mut LiveClient) -> Result<(), Cut> {
        let Some(waiting) = self.waiting.take() else {
            return Ok(());
        };
        if waiting.schemas > 0 {
            warn!("[databento] the end of the past did not come; going on without it");
        }
        if !waiting.then.is_empty() {
            self.during(subscribe(client, waiting.then)).await?;
        }
        self.was_live = true;
        let is_whole = waiting.schemas == 0;
        self.feed.go_live(
            waiting.has_no_gap && is_whole,
            is_whole && self.past != Past::Nothing,
        );
        Ok(())
    }

    /// Do some work of the connection, and keep `hw-core` informed meanwhile.
    async fn during<T>(
        &mut self,
        work: impl Future<Output = databento::Result<T>>,
    ) -> Result<T, Cut> {
        let mut work = pin!(work);
        loop {
            tokio::select! {
                // CANCEL-SAFE: `work` is pinned and goes on after a tick. If the program stops,
                // its connection ends too.
                () = self.stop.wait() => return Err(Cut::Halt(Ended::Finished)),
                _ = self.ticks.tick() => self.beat()?,
                done = &mut work => return done.map_err(|error| self.cut(&error)),
            }
        }
    }

    fn beat(&mut self) -> Result<(), Cut> {
        let publisher = self.feed.publisher();
        publisher.heartbeat();
        if publisher.must_start_over() {
            return Err(Cut::Halt(Ended::StartOver));
        }
        let may_reload = |last: Instant| last.elapsed() >= BOOK_RELOAD_GAP;
        if self.feed.wants_new_books() && self.last_reload.is_none_or(may_reload) {
            self.last_reload = Some(Instant::now());
            return Err(Cut::Lost("a book has lost records".into()));
        }
        Ok(())
    }

    fn cut(&self, error: &databento::Error) -> Cut {
        let text = self.order.key.hide_in(&error.to_string());
        let is_final = match error {
            // No answer at all: the connection broke during the login. And a limit of
            // connections ends when an older session does.
            databento::Error::Auth(answer) => {
                !answer.is_empty() && !answer.to_ascii_lowercase().contains("limit")
            }
            databento::Error::BadArgument { .. } => true,
            databento::Error::Io(_)
            | databento::Error::Internal(_)
            | databento::Error::Dbn(_)
            | databento::Error::HeartbeatTimeout(_)
            | databento::Error::ConnectTimeout(_)
            | databento::Error::AuthTimeout(_)
            | _ => false,
        };
        if is_final {
            Cut::Refused(text)
        } else {
            Cut::Lost(text)
        }
    }
}

/// Where to start a replay after the last record. `None` if that was too long ago.
fn replay_start(last_seen: u64, now: u64) -> Option<OffsetDateTime> {
    // A clock that is ahead must not ask for the future.
    let last = last_seen.min(now);
    let is_recent = now.saturating_sub(last) <= LONGEST_REPLAY_NS;
    is_recent
        .then(|| dbn::record::ts_to_dt(last.saturating_sub(OVERLAP_NS)))
        .flatten()
}

async fn pause(time: Duration) -> databento::Result<()> {
    tokio::time::sleep(time).await;
    Ok(())
}

async fn connect(order: &Order, dataset: String) -> databento::Result<LiveClient> {
    let mut builder = LiveClient::builder()
        .key(order.key.expose())?
        .dataset(dataset)
        .upgrade_policy(VersionUpgradePolicy::UpgradeToV3)
        .heartbeat_interval(time::Duration::seconds(HEARTBEAT_S))
        // Records that are late are worth nothing. Orders are never skipped.
        .slow_reader_behavior(SlowReaderBehavior::Skip);
    if let Some(gateway) = &order.gateway {
        builder = builder.addr(gateway.as_str()).await?;
    }
    builder.build().await
}

async fn subscribe(client: &mut LiveClient, all: Vec<Subscription>) -> databento::Result<()> {
    for subscription in all {
        let symbols = match &subscription.symbols {
            databento::Symbols::Symbols(symbols) => symbols.len(),
            databento::Symbols::All | databento::Symbols::Ids(_) => 1,
        };
        let requests = u32::try_from(symbols.div_ceil(SYMBOLS_PER_REQUEST)).unwrap_or(u32::MAX);
        client.subscribe(subscription).await?;
        tokio::time::sleep(REQUEST_GAP.saturating_mul(requests)).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replay_starts_before_the_last_record_and_never_in_the_future() {
        let second = 1_000_000_000;
        let start = |last: u64, now: u64| {
            replay_start(last * second, now * second).map(OffsetDateTime::unix_timestamp)
        };
        assert_eq!(start(100_000, 100_030), Some(99_990));
        assert_eq!(start(100_500, 100_030), Some(100_020));
        assert_eq!(start(100_000, 103_601), None);
    }
}
