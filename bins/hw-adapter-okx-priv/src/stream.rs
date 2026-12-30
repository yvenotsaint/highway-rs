//! The private stream of one login: one connection, from its start to its end.
//!
//! OKX sends every change, and everything again about every 5 seconds. Its messages have no
//! numbers, so nobody can see that one is missing. The regular loads find that out.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::ws::{run_managed_ws, ManagedWsConfig, PingStrategy, WsEvent};
use hw_crypto_priv::{Holding as _, Row, Secret};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc::{channel, unbounded_channel, Receiver, Sender, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::api::Api;
use crate::holding::{Holding, Part};
use crate::rows::{balance, instruments_of, positions, Listed, Source};

/// OKX sends the pages of a snapshot at once. An account has at most some thousand rows.
const MAX_WAITING: usize = 1_000;
const MAX_NEWS: usize = 64;
/// OKX closes a connection after 30 s without a message.
const PING_INTERVAL: Duration = Duration::from_secs(20);
const LONGEST_SILENCE: Duration = Duration::from_secs(45);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);
/// For the login and the subscriptions together.
const PATIENCE: Duration = Duration::from_secs(20);

/// What the connection has brought.
pub(crate) enum News {
    /// The login and all subscriptions are accepted.
    Ready,
    Rows(Rows),
    /// The last news.
    Ended(End),
}

/// The rows of one message.
pub(crate) struct Rows {
    pub(crate) part: Part,
    pub(crate) rows: Vec<Row<Holding>>,
    pub(crate) notes: Vec<String>,
    /// If this message has ended a snapshot.
    pub(crate) snapshot: Option<Snapshot>,
}

/// All pages of a snapshot have come.
pub(crate) struct Snapshot {
    /// What it lists, and what came in between. `None` if a row of it could be any holding.
    pub(crate) listed: Option<BTreeSet<Holding>>,
}

/// Why the connection is of no use any more. No text has anything that the exchange wrote, except
/// its code.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum End {
    #[error("{0}")]
    Lost(String),
    /// Trying again soon is of no use.
    #[error("OKX refuses the stream, code {0}")]
    Refused(String),
}

fn lost(reason: &str) -> End {
    End::Lost(reason.to_string())
}

/// A connection. It ends when this is dropped.
pub(crate) struct Stream {
    news: Receiver<News>,
    _tasks: JoinSet<()>,
}

impl Stream {
    /// `uid` is the account of the key. Without `has_positions` they are not asked for.
    pub(crate) fn start(api: Arc<Api>, uid: String, has_positions: bool) -> Self {
        let name = format!("okx-priv {}", api.name);
        let ping = PingStrategy::TextFrame("ping".to_string());
        let mut config = ManagedWsConfig::new(name, api.stream_url(), ping);
        config.ping_interval = PING_INTERVAL;
        config.read_idle_timeout = LONGEST_SILENCE;
        // Only for attempts that do not connect. After a connection, the session decides.
        config.initial_backoff = FIRST_RETRY;
        config.max_backoff = LAST_RETRY;
        config.pace = Some(api.shared.connects.clone());
        let (events_in, events) = channel(MAX_WAITING);
        let (commands, commands_out) = unbounded_channel();
        let (out, news) = channel(MAX_NEWS);
        let mut tasks = JoinSet::new();
        tasks.spawn(run_managed_ws(
            config,
            Arc::default(),
            events_in,
            commands_out,
        ));
        let mut channels = BTreeSet::from([Part::Trading]);
        if has_positions {
            channels.insert(Part::Positions);
        }
        let reader = Reader {
            api,
            uid,
            commands,
            snapshots: Snapshots::default(),
            missing: channels.clone(),
            channels,
        };
        tasks.spawn(reader.run(events, out));
        Self {
            news,
            _tasks: tasks,
        }
    }

    /// `None` only after the last news. It can be cancelled without a loss.
    pub(crate) async fn next(&mut self) -> Option<News> {
        self.news.recv().await
    }
}

/// Everything that OKX sends.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Message {
    event: Option<String>,
    code: Option<String>,
    arg: Option<Arg>,
    event_type: Option<String>,
    cur_page: Option<u32>,
    last_page: Option<bool>,
    data: Option<Vec<Value>>,
}

#[derive(Deserialize)]
struct Arg {
    channel: String,
    uid: Option<String>,
}

fn part_of(channel: &str) -> Option<Part> {
    match channel {
        "positions" => Some(Part::Positions),
        "account" => Some(Part::Trading),
        _ => None,
    }
}

struct Reader {
    api: Arc<Api>,
    uid: String,
    commands: UnboundedSender<String>,
    snapshots: Snapshots,
    channels: BTreeSet<Part>,
    /// The channels that are not accepted yet.
    missing: BTreeSet<Part>,
}

impl Reader {
    async fn run(mut self, mut events: Receiver<WsEvent>, out: Sender<News>) {
        let end = match self.read(&mut events, &out).await {
            Ok(()) => return,
            Err(end) => end,
        };
        // Without a session nobody has to know.
        drop(out.send(News::Ended(end)).await);
    }

    /// Ends without an error only if nobody listens any more.
    async fn read(
        &mut self,
        events: &mut Receiver<WsEvent>,
        out: &Sender<News>,
    ) -> Result<(), End> {
        let mut deadline: Option<Instant> = None;
        loop {
            let event = match deadline {
                None => events.recv().await,
                Some(at) => tokio::time::timeout_at(at, events.recv())
                    // CANCEL-SAFE: `recv` loses nothing, and the connection is given up then.
                    .await
                    .map_err(|_| lost("no answer to the login"))?,
            };
            let news = match event {
                Some(WsEvent::Connected) => {
                    deadline = Instant::now().checked_add(PATIENCE);
                    self.log_in().await?;
                    None
                }
                Some(WsEvent::Text(text)) => self.take(&text).await?,
                Some(WsEvent::Binary(_)) => return Err(lost("a message is not text")),
                // It is in the log already, and can contain a text of the exchange.
                Some(WsEvent::Disconnected(_)) => return Err(lost("the connection has ended")),
                None => return Err(lost("there is no connection")),
            };
            let Some(news) = news else {
                continue;
            };
            if matches!(news, News::Ready) {
                deadline = None;
            }
            if out.send(news).await.is_err() {
                return Ok(());
            }
        }
    }

    fn send(&self, command: &Value) -> Result<(), End> {
        let sent = self.commands.send(command.to_string());
        sent.map_err(|_| lost("there is no connection"))
    }

    async fn log_in(&self) -> Result<(), End> {
        let time = self.api.time().await;
        let time = time.map_err(|problem| End::Lost(problem.to_string()))?;
        let seconds = Duration::from_millis(time).as_secs().to_string();
        let credentials = self.api.credentials();
        let signature = credentials.signer().sign(&text_to_sign(&seconds));
        self.send(&json!({"op": "login", "args": [{
            "apiKey": credentials.key().expose(),
            "passphrase": credentials.passphrase().map_or("", Secret::expose),
            "timestamp": seconds,
            "sign": signature.to_base64(),
        }]}))
    }

    /// All kinds of positions, and everything again every 5 seconds, which is the default.
    fn subscribe(&self) -> Result<(), End> {
        let mut channels = vec![json!({"channel": "account"})];
        if self.channels.contains(&Part::Positions) {
            channels.push(json!({"channel": "positions", "instType": "ANY"}));
        }
        self.send(&json!({"id": "1", "op": "subscribe", "args": channels}))
    }

    async fn take(&mut self, text: &str) -> Result<Option<News>, End> {
        if text == "pong" {
            return Ok(None);
        }
        let message: Message =
            serde_json::from_str(text).map_err(|_| lost("a message is not understood"))?;
        match &message.event {
            Some(event) => self.answer(event, &message).await,
            None => self.rows(message).await.map(Some),
        }
    }

    /// Something about the connection itself.
    async fn answer(&mut self, event: &str, message: &Message) -> Result<Option<News>, End> {
        let code = message.code.as_deref().unwrap_or("0");
        match event {
            "login" if code == "0" => self.subscribe()?,
            "subscribe" => {
                let channel = message.arg.as_ref().map(|arg| arg.channel.as_str());
                let is_new = channel
                    .and_then(part_of)
                    .is_some_and(|part| self.missing.remove(&part));
                if is_new && self.missing.is_empty() {
                    return Ok(Some(News::Ready));
                }
            }
            "login" | "error" => return Err(self.refusal(code)),
            // The exchange closes the connection within a minute.
            "notice" if code == "64008" => return Err(lost("OKX is about to close it")),
            "channel-conn-count-error" => {
                return Err(lost("this account has too many connections"));
            }
            _ => {}
        }
        Ok(None)
    }

    fn refusal(&self, code: &str) -> End {
        let is_code = code.len() <= 8 && code.bytes().all(|byte| byte.is_ascii_digit());
        let code = if is_code { code } else { "unknown" };
        match code {
            "60004" | "60006" => {
                self.api.distrust_time();
                End::Lost(format!(
                    "OKX does not accept the time of the login, code {code}"
                ))
            }
            // The key, or a mistake in this program. The check of the key finds out which.
            "60005" | "60007" | "60008" | "60009" | "60012" | "60013" | "60018" | "60024"
            | "60032" | "64001" | "64002" => End::Refused(code.to_string()),
            _ => End::Lost(format!("OKX has reported code {code}")),
        }
    }

    async fn rows(&mut self, message: Message) -> Result<News, End> {
        let unreadable = || lost("a message is not understood");
        let arg = message.arg.ok_or_else(unreadable)?;
        let part = part_of(&arg.channel).filter(|part| self.channels.contains(part));
        let part = part.ok_or_else(unreadable)?;
        // OKX may hide a part of it with stars.
        let is_other = |uid: &String| !uid.contains('*') && *uid != self.uid;
        if arg.uid.as_ref().is_some_and(is_other) {
            return Err(lost("a message is about another account"));
        }
        let data = message.data.ok_or_else(unreadable)?;
        let page = match message.event_type.as_deref() {
            Some("snapshot") => Some(Page {
                number: message.cur_page.ok_or_else(unreadable)?,
                is_last: message.last_page.ok_or_else(unreadable)?,
            }),
            Some("event_update") => None,
            _ => return Err(unreadable()),
        };
        let listed = self.list(part, &data, page).await.ok_or_else(unreadable)?;
        let holdings = listed.rows.iter().map(|row| row.holding.clone());
        let snapshot = self
            .snapshots
            .take(part, page, holdings.collect(), listed.is_whole);
        Ok(News::Rows(Rows {
            part,
            rows: listed.rows,
            notes: listed.notes,
            snapshot,
        }))
    }

    async fn list(&self, part: Part, data: &[Value], page: Option<Page>) -> Option<Listed> {
        if part == Part::Positions {
            self.api.learn(&instruments_of(data)).await;
            return Some(self.api.lookup(|lookup| positions(data, lookup)));
        }
        if data.is_empty() {
            return Some(Listed::new());
        }
        // It is not documented whether all pages and changes have the totals.
        let source = if page.is_some_and(|page| page.number == 1) {
            Source::FirstPage
        } else {
            Source::Message
        };
        self.api.lookup(|lookup| balance(data, source, lookup))
    }
}

fn text_to_sign(seconds: &str) -> String {
    format!("{seconds}GET/users/self/verify")
}

#[derive(Debug, Clone, Copy)]
struct Page {
    number: u32,
    is_last: bool,
}

/// The snapshots whose pages are still coming.
#[derive(Default)]
struct Snapshots(std::collections::BTreeMap<Part, Pages>);

struct Pages {
    next: u32,
    is_whole: bool,
    listed: BTreeSet<Holding>,
}

impl Snapshots {
    /// Take a message, which is a change if it has no `page`. Returns the snapshot that it ends.
    /// One with a gap or a repeated page is thrown away.
    fn take(
        &mut self,
        part: Part,
        page: Option<Page>,
        holdings: Vec<Holding>,
        is_whole: bool,
    ) -> Option<Snapshot> {
        debug_assert!(holdings.iter().all(|holding| holding.part() == part));
        let Some(page) = page else {
            if let Some(pages) = self.0.get_mut(&part) {
                pages.listed.extend(holdings);
            }
            return None;
        };
        let begun = self.0.remove(&part);
        let mut pages = if page.number == 1 {
            Pages {
                next: 1,
                is_whole: true,
                listed: BTreeSet::new(),
            }
        } else {
            begun.filter(|pages| pages.next == page.number)?
        };
        pages.listed.extend(holdings);
        pages.is_whole &= is_whole;
        pages.next = pages.next.saturating_add(1);
        if page.is_last {
            let listed = pages.is_whole.then_some(pages.listed);
            return Some(Snapshot { listed });
        }
        self.0.insert(part, pages);
        None
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::Signer;

    use super::*;

    #[test]
    fn a_login_is_signed_like_in_the_specification() {
        let signer = Signer::hmac_sha256(&Secret::from("EXAMPLESECRET000".to_string()));
        let signature = signer.sign(&text_to_sign("1798545600")).to_base64();
        assert_eq!(signature, "bu71KaMBeHKkzfTMVoha4h+dgtEPDrjsvCiUVZF/bIU=");
    }

    #[test]
    fn only_a_snapshot_with_all_its_pages_counts() {
        let coin = |name: &str| Holding::Trading(name.to_string());
        let mut all = Snapshots::default();
        let mut take = |number, is_last, name| {
            let page = (number > 0).then_some(Page { number, is_last });
            let ended = all.take(Part::Trading, page, vec![coin(name)], name != "?");
            ended.map(|snapshot| snapshot.listed.map(|listed| listed.len()))
        };
        assert_eq!(take(1, true, "A"), Some(Some(1)));
        // A change in between belongs to it.
        assert_eq!(take(1, false, "A"), None);
        assert_eq!(take(0, false, "B"), None);
        assert_eq!(take(2, true, "C"), Some(Some(3)));
        // Page 2 is missing, or comes twice.
        assert_eq!(take(1, false, "A"), None);
        assert_eq!(take(3, true, "C"), None);
        assert_eq!(take(1, false, "A"), None);
        assert_eq!(take(2, false, "B"), None);
        assert_eq!(take(2, true, "B"), None);
        // A new one begins before the end of the last one.
        assert_eq!(take(1, false, "A"), None);
        assert_eq!(take(1, false, "A"), None);
        assert_eq!(take(2, true, "B"), Some(Some(2)));
        assert_eq!(take(2, true, "B"), None);
        assert_eq!(take(1, true, "?"), Some(None));
    }
}
