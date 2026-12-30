//! The private stream of one login: one connection, from its start to its end.
//!
//! It only makes the loads faster. The exchange says that its messages can be lost, promises no
//! message at any time, and sends no message that has certainly everything. So a silent stream is
//! no fault: the connection is judged by its answers to `ping`, and by the loads.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::ws::{run_managed_ws, ManagedWsConfig, PingStrategy, WsEvent};
use hw_crypto_priv::Secret;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc::{channel, unbounded_channel, Receiver, Sender, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::api::Api;

const MAX_WAITING: usize = 1_000;
const MAX_NEWS: usize = 64;
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);
/// For the login and the subscriptions together.
const PATIENCE: Duration = Duration::from_secs(20);
/// After the exchange has said that there were too many requests.
const PAUSE: Duration = Duration::from_secs(30);

/// What is subscribed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Topic {
    Position,
    Account,
}

impl Topic {
    fn name(self) -> &'static str {
        match self {
            Self::Position => "position",
            Self::Account => "account",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        match name {
            "position" => Some(Self::Position),
            "account" => Some(Self::Account),
            _ => None,
        }
    }
}

/// What the connection has brought.
pub(crate) enum News {
    /// The login and all subscriptions are accepted.
    Ready,
    Data {
        topic: Topic,
        rows: Vec<Value>,
        /// The time of the message at the exchange.
        sent_ms: u64,
    },
    /// The last news.
    Ended(End),
}

/// Why the connection is of no use any more. No text has anything that the exchange wrote, except
/// its code.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum End {
    #[error("{0}")]
    Lost(String),
    /// Trying again soon is of no use.
    #[error("Bitget refuses the stream, code {0}")]
    Refused(String),
}

fn lost(reason: &str) -> End {
    End::Lost(reason.to_string())
}

/// How the connection is watched.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Watch {
    /// How often `ping` is sent.
    pub(crate) ping: Duration,
    /// Without anything, also no `pong`, for so long, the connection is given up.
    pub(crate) silence: Duration,
}

/// A connection. It ends when this is dropped.
pub(crate) struct Stream {
    news: Receiver<News>,
    _tasks: JoinSet<()>,
}

impl Stream {
    /// Without `has_positions` they are not asked for.
    pub(crate) fn start(api: Arc<Api>, watch: Watch, has_positions: bool) -> Self {
        let name = format!("bitget-priv {}", api.name);
        let ping = PingStrategy::TextFrame("ping".to_string());
        let mut config = ManagedWsConfig::new(name, api.stream_url(), ping);
        config.ping_interval = watch.ping;
        config.read_idle_timeout = watch.silence;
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
        let mut topics = BTreeSet::from([Topic::Account]);
        if has_positions {
            topics.insert(Topic::Position);
        }
        let reader = Reader {
            api,
            commands,
            missing: topics.clone(),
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

/// Everything that Bitget sends, except `pong`.
#[derive(Deserialize)]
struct Message {
    event: Option<String>,
    code: Option<Value>,
    arg: Option<Arg>,
    action: Option<String>,
    ts: Option<Value>,
    data: Option<Vec<Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Arg {
    inst_type: Option<String>,
    topic: String,
}

/// A number, sent as one or as a text.
fn whole(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

struct Reader {
    api: Arc<Api>,
    commands: UnboundedSender<String>,
    topics: BTreeSet<Topic>,
    /// The topics that are not accepted yet.
    missing: BTreeSet<Topic>,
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

    /// The time is in milliseconds, as the exchange's text says. A refused login is not tried
    /// again with seconds.
    async fn log_in(&self) -> Result<(), End> {
        let time = self.api.time().await;
        let time = time.map_err(|problem| End::Lost(problem.to_string()))?;
        let time = time.to_string();
        let credentials = self.api.credentials();
        let signature = credentials.signer().sign(&text_to_sign(&time));
        self.send(&json!({"op": "login", "args": [{
            "apiKey": credentials.key().expose(),
            "passphrase": credentials.passphrase().map_or("", Secret::expose),
            "timestamp": time,
            "sign": signature.to_base64(),
        }]}))
    }

    fn subscribe(&self) -> Result<(), End> {
        let args: Vec<Value> = self
            .topics
            .iter()
            .map(|topic| json!({"instType": "UTA", "topic": topic.name()}))
            .collect();
        self.send(&json!({"op": "subscribe", "args": args}))
    }

    async fn take(&mut self, text: &str) -> Result<Option<News>, End> {
        if text == "pong" {
            return Ok(None);
        }
        let message: Message =
            serde_json::from_str(text).map_err(|_| lost("a message is not understood"))?;
        match &message.event {
            Some(event) => self.answer(event, &message).await,
            None => self.data(message).map(Some),
        }
    }

    /// Something about the connection itself.
    async fn answer(&mut self, event: &str, message: &Message) -> Result<Option<News>, End> {
        let code = message.code.as_ref().map_or(Some(0), whole);
        match (event, code) {
            ("login", Some(0)) => self.subscribe()?,
            ("subscribe", _) => {
                let topic = message.arg.as_ref();
                let is_new = topic
                    .and_then(|arg| Topic::parse(&arg.topic))
                    .is_some_and(|topic| self.missing.remove(&topic));
                if is_new && self.missing.is_empty() {
                    return Ok(Some(News::Ready));
                }
            }
            ("login" | "error", code) => return Err(self.refusal(code).await),
            _ => {}
        }
        Ok(None)
    }

    async fn refusal(&self, code: Option<u64>) -> End {
        // Only a number gets into the log.
        let shown = code.map_or_else(|| "unknown".to_string(), |code| code.to_string());
        match code {
            Some(30_013 | 30_014 | 40_005 | 40_008) => {
                self.api.distrust_time().await;
                End::Lost(format!(
                    "Bitget does not accept the time of the login, code {shown}"
                ))
            }
            Some(429 | 30_006) => {
                self.api.pause(PAUSE);
                End::Lost(format!("too many requests, code {shown}"))
            }
            Some(30_033) => lost("Bitget is about to close the connection"),
            // Once it was accepted, an error is no refusal of the key.
            _ if self.missing.is_empty() => End::Lost(format!("Bitget has reported code {shown}")),
            _ => End::Refused(shown),
        }
    }

    fn data(&self, message: Message) -> Result<News, End> {
        let unreadable = || lost("a message is not understood");
        let arg = message.arg.ok_or_else(unreadable)?;
        let topic = Topic::parse(&arg.topic).filter(|topic| self.topics.contains(topic));
        let topic = topic.ok_or_else(unreadable)?;
        if arg.inst_type.as_deref() != Some("UTA") {
            return Err(unreadable());
        }
        // Neither of the two says that it has everything.
        if !matches!(message.action.as_deref(), Some("snapshot" | "update")) {
            return Err(unreadable());
        }
        let sent_ms = message.ts.as_ref().and_then(whole).ok_or_else(unreadable)?;
        let rows = message.data.ok_or_else(unreadable)?;
        Ok(News::Data {
            topic,
            rows,
            sent_ms,
        })
    }
}

fn text_to_sign(milliseconds: &str) -> String {
    format!("{milliseconds}GET/user/verify")
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::Signer;

    use super::*;

    #[test]
    fn a_login_is_signed_like_in_the_specification() {
        let secret = Secret::from("INVENTEDsecret0000000000000000000001".to_string());
        let signature = Signer::hmac_sha256(&secret).sign(&text_to_sign("1798550000000"));
        assert_eq!(
            signature.to_base64(),
            "BIkiwsVMGczTZ8sH5sq5CSpS3v54IYiQLqDELdUV4Nw="
        );
    }
}
