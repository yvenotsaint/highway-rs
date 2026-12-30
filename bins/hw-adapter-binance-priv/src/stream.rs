//! The stream of the spot wallet of one login: one connection to the websocket API, from its
//! start to its end.
//!
//! It sends the new balances of the coins that have changed, and nothing while nothing changes.
//! Whether the connection works is told by its pings and pongs.

use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hw_crypto::ws::{run_managed_ws, ManagedWsConfig, PingStrategy, WsEvent};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::Value;
use tokio::sync::mpsc::{channel, unbounded_channel, Receiver, Sender, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::Instant;

mod keys;

use crate::api::Api;
use crate::rows::{spot, Listed};

/// Events that wait for the reader, and news that wait for the session.
const MAX_WAITING: usize = 1_000;
const MAX_NEWS: usize = 64;
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);
/// For the answer to the subscription.
const PATIENCE: Duration = Duration::from_secs(20);
/// Letters of the name of an unknown event in the log.
const LONGEST_NAME: usize = 40;

/// What the connection has brought.
pub(crate) enum News {
    /// The subscription is accepted.
    Ready,
    /// New balances.
    Rows(Listed),
    /// Something has changed that only a load can tell.
    Changed,
    /// An event that this program does not know, by its name only.
    Unknown(String),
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
    #[error("Binance refuses the stream, code {0}")]
    Refused(i64),
}

fn lost(reason: &str) -> End {
    End::Lost(reason.to_string())
}

/// What all connections of this program have in common.
fn config(api: &Api, name: String, url: String, silence: Duration) -> ManagedWsConfig {
    let mut config = ManagedWsConfig::new(name, url, PingStrategy::ControlPing);
    config.ping_interval = silence.checked_div(3).unwrap_or(silence);
    config.read_idle_timeout = silence;
    // Only for attempts that do not connect. After a connection, the session decides.
    config.initial_backoff = FIRST_RETRY;
    config.max_backoff = LAST_RETRY;
    config.pace = Some(api.shared.connects.clone());
    config
}

/// A connection. It ends when this is dropped.
pub(crate) struct Stream {
    news: Receiver<News>,
    _tasks: JoinSet<()>,
}

impl Stream {
    /// It pings three times in `silence`, after which the connection is dead.
    pub(crate) fn start(api: Arc<Api>, silence: Duration) -> Self {
        let name = format!("binance-priv {}", api.name);
        let url = api.shared.stream_url.clone();
        let config = config(&api, name, url, silence);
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
            with_filter: true,
            deadline: None,
        };
        tasks.spawn(reader.run(events, out));
        Self {
            news,
            _tasks: tasks,
        }
    }

    /// `None` only after the last news.
    pub(crate) fn poll_next(&mut self, context: &mut Context<'_>) -> Poll<Option<News>> {
        self.news.poll_recv(context)
    }
}

/// Everything that Binance sends: answers, and events.
#[derive(Deserialize)]
struct Message {
    status: Option<u16>,
    error: Option<Problem>,
    event: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct Problem {
    code: i64,
}

/// The only field that is read before it is known that the event is wanted.
#[derive(Deserialize)]
struct Named {
    e: String,
}

struct Reader {
    api: Arc<Api>,
    commands: UnboundedSender<String>,
    with_filter: bool,
    /// Until when the subscription must be answered.
    deadline: Option<Instant>,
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
        loop {
            let event = match self.deadline {
                None => events.recv().await,
                Some(at) => tokio::time::timeout_at(at, events.recv())
                    // CANCEL-SAFE: `recv` loses nothing, and the connection is given up then.
                    .await
                    .map_err(|_| lost("no answer to the subscription"))?,
            };
            let news = match event {
                Some(WsEvent::Connected) => {
                    self.subscribe().await?;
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
            if out.send(news).await.is_err() {
                return Ok(());
            }
        }
    }

    async fn subscribe(&mut self) -> Result<(), End> {
        let request = self.api.subscription(self.with_filter).await;
        let request = request.map_err(|problem| End::Lost(problem.to_string()))?;
        self.deadline = Instant::now().checked_add(PATIENCE);
        let sent = self.commands.send(request);
        sent.map_err(|_| lost("there is no connection"))
    }

    async fn take(&mut self, text: &str) -> Result<Option<News>, End> {
        let unreadable = || lost("a message is not understood");
        let message: Message = serde_json::from_str(text).map_err(|_| unreadable())?;
        if let Some(event) = &message.event {
            return self.event(event.get());
        }
        let code = message.error.map_or(0, |problem| problem.code);
        match (message.status, code) {
            (Some(200), _) => {
                self.deadline = None;
                Ok(Some(News::Ready))
            }
            (_, -2014 | -2015 | -2017 | -1022) | (Some(401), _) => Err(End::Refused(code)),
            (_, -1021) => {
                self.api.shared.distrust_time().await;
                Err(lost("Binance does not accept the time of the subscription"))
            }
            // The filter is new; without it, orders are dropped on arrival.
            (Some(400), _) if self.with_filter => {
                self.with_filter = false;
                self.subscribe().await?;
                Ok(None)
            }
            (Some(_), _) => Err(End::Lost(format!("Binance has reported code {code}"))),
            (None, _) => Err(unreadable()),
        }
    }

    /// Decided by the name of the event. Those of orders are dropped unread.
    fn event(&self, event: &str) -> Result<Option<News>, End> {
        let unreadable = || lost("an event is not understood");
        let Named { e: name } = serde_json::from_str(event).map_err(|_| unreadable())?;
        Ok(match name.as_str() {
            "outboundAccountPosition" => {
                let body: Value = serde_json::from_str(event).map_err(|_| unreadable())?;
                let places = |coin: &str| self.api.shared.settings.places(coin);
                let listed = spot::event(&body, &places).ok_or_else(unreadable)?;
                Some(News::Rows(listed))
            }
            // Differences: never a balance.
            "balanceUpdate" | "externalLockUpdate" => Some(News::Changed),
            "executionReport" | "listStatus" => None,
            "eventStreamTerminated" => return Err(lost("Binance has ended the subscription")),
            "serverShutdown" => return Err(lost("Binance is about to stop the server")),
            _ => Some(News::Unknown(plain_name(&name))),
        })
    }
}

/// A name of an event that is safe in a log.
fn plain_name(name: &str) -> String {
    let is_plain = name.len() <= LONGEST_NAME && name.bytes().all(|b| b.is_ascii_alphabetic());
    if is_plain {
        name.to_string()
    } else {
        "with a name that is not shown".to_string()
    }
}
