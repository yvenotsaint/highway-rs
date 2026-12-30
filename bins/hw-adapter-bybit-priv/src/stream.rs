//! The private stream of one login: one connection, from its start to its end.
//!
//! Bybit sends only changes, never everything, and says nothing if only prices move. So silence
//! is normal, and the regular loads stay the truth. The stream makes changes arrive sooner.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::ws::{run_managed_ws, ManagedWsConfig, PingStrategy, WsEvent};
use log::warn;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc::{channel, unbounded_channel, Receiver, Sender, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::api::Api;

const MAX_WAITING: usize = 1_000;
const MAX_NEWS: usize = 64;
const PING: &str = r#"{"req_id":"ping","op":"ping"}"#;
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// Each ping has an answer.
const LONGEST_SILENCE: Duration = Duration::from_secs(45);
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);
/// For the login and the subscriptions together.
const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Topic {
    Positions,
    Wallet,
}

impl Topic {
    /// As the exchange writes it.
    fn name(self) -> &'static str {
        match self {
            Self::Positions => "position",
            Self::Wallet => "wallet",
        }
    }

    fn of(name: &str) -> Option<Self> {
        let all = [Self::Positions, Self::Wallet];
        all.into_iter().find(|topic| topic.name() == name)
    }
}

/// What the connection has brought.
#[derive(Debug)]
pub(crate) enum News {
    /// The login is accepted, and the subscriptions to these. There is at least one.
    Ready(BTreeSet<Topic>),
    Changes(Changes),
    /// The last news.
    Ended(End),
}

/// One message with rows.
#[derive(Debug)]
pub(crate) struct Changes {
    pub(crate) topic: Topic,
    /// In the time of the exchange, in milliseconds since 1970.
    pub(crate) created_ms: u64,
    pub(crate) rows: Vec<Value>,
}

/// Why the connection is of no use any more. No text has anything that the exchange wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum End {
    #[error("{0}")]
    Lost(&'static str),
    /// Trying again soon is of no use.
    #[error("Bybit refuses the {0}")]
    Refused(&'static str),
}

/// A connection. It ends when this is dropped.
pub(crate) struct Stream {
    news: Receiver<News>,
    _tasks: JoinSet<()>,
}

impl Stream {
    pub(crate) fn start(api: Arc<Api>, url: String, topics: BTreeSet<Topic>) -> Self {
        let name = format!("bybit-priv {}", api.name);
        let ping = PingStrategy::TextFrame(PING.to_string());
        let mut config = ManagedWsConfig::new(name, &url, ping);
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
        let reader = Reader {
            api,
            commands,
            waiting: topics.clone(),
            topics,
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

/// Everything that Bybit sends.
#[derive(Deserialize)]
struct Message {
    op: Option<String>,
    success: Option<bool>,
    req_id: Option<String>,
    topic: Option<String>,
    #[serde(rename = "creationTime")]
    creation_time: Option<u64>,
    data: Option<Vec<Value>>,
}

const UNREADABLE: End = End::Lost("a message is not understood");
const NOT_CONNECTED: End = End::Lost("there is no connection");

struct Reader {
    api: Arc<Api>,
    commands: UnboundedSender<String>,
    /// Without those that Bybit has refused.
    topics: BTreeSet<Topic>,
    /// Those that are not answered yet.
    waiting: BTreeSet<Topic>,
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
                    .map_err(|_| End::Lost("no answer to the login"))?,
            };
            let news = match event {
                Some(WsEvent::Connected) => {
                    deadline = Instant::now().checked_add(PATIENCE);
                    self.log_in().await?;
                    None
                }
                Some(WsEvent::Text(text)) => self.take(&text).await?,
                Some(WsEvent::Binary(_)) => return Err(End::Lost("a message is not text")),
                // It is in the log already, and can contain a text of the exchange.
                Some(WsEvent::Disconnected(_)) => {
                    return Err(End::Lost("the connection has ended"));
                }
                None => return Err(NOT_CONNECTED),
            };
            let Some(news) = news else {
                continue;
            };
            if matches!(news, News::Ready(_)) {
                deadline = None;
            }
            if out.send(news).await.is_err() {
                return Ok(());
            }
        }
    }

    fn send(&self, command: &Value) -> Result<(), End> {
        let sent = self.commands.send(command.to_string());
        sent.map_err(|_| NOT_CONNECTED)
    }

    async fn log_in(&self) -> Result<(), End> {
        let login = self.api.stream_login().await;
        let login = login.map_err(|_| End::Lost("the time of the exchange is not known"))?;
        self.send(&json!({"req_id": "login", "op": "auth", "args": login}))
    }

    /// One request for each, so that a refusal of one leaves the other.
    fn subscribe(&self) -> Result<(), End> {
        self.topics.iter().try_for_each(|topic| {
            let name = topic.name();
            self.send(&json!({"req_id": name, "op": "subscribe", "args": [name]}))
        })
    }

    async fn take(&mut self, text: &str) -> Result<Option<News>, End> {
        let message: Message = serde_json::from_str(text).map_err(|_| UNREADABLE)?;
        match message.op.as_deref() {
            Some("auth") if message.success == Some(true) => self.subscribe().map(|()| None),
            Some("auth") => {
                self.api.distrust_time().await;
                Err(End::Refused("login"))
            }
            Some("subscribe") => self.subscribed(&message),
            // Such as the answer to a ping.
            Some(_) => Ok(None),
            None => self.changes(message).map(Some),
        }
    }

    fn subscribed(&mut self, answer: &Message) -> Result<Option<News>, End> {
        let topic = answer.req_id.as_deref().and_then(Topic::of);
        let topic = topic.ok_or(UNREADABLE)?;
        if !self.waiting.remove(&topic) {
            return Ok(None);
        }
        if answer.success != Some(true) {
            self.topics.remove(&topic);
            let name = &self.api.name;
            warn!("[{name}] Bybit refuses the stream of {topic:?}; only the loads show them");
        }
        match (self.waiting.is_empty(), self.topics.is_empty()) {
            (true, true) => Err(End::Refused("subscriptions")),
            (true, false) => Ok(Some(News::Ready(self.topics.clone()))),
            (false, _) => Ok(None),
        }
    }

    fn changes(&self, message: Message) -> Result<News, End> {
        let topic = message.topic.as_deref().and_then(Topic::of);
        let topic = topic.filter(|topic| self.topics.contains(topic));
        Ok(News::Changes(Changes {
            topic: topic.ok_or(UNREADABLE)?,
            created_ms: message.creation_time.ok_or(UNREADABLE)?,
            rows: message.data.ok_or(UNREADABLE)?,
        }))
    }
}
