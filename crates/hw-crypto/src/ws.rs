#![forbid(unsafe_code)]

//! Managed WebSocket runner with exponential backoff, configurable heartbeat,
//! RFC6455 ping replies, and strict read-idle watchdog.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use log::{info, warn};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::Mutex;
use tokio::time::{Instant, Interval, MissedTickBehavior};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

#[derive(Debug, Clone)]
pub enum PingStrategy {
    /// RFC6455 control Ping frame (e.g. Binance).
    ControlPing,
    /// Literal text frame (e.g. OKX & BitGet `"ping"`).
    TextFrame(String),
    /// Disabled (e.g. Deribit uses JSON-RPC `public/set_heartbeat` + `public/test`).
    Disabled,
}

/// Keeps the attempts to connect apart, for an exchange that takes only a few of them in a second.
/// All clones share the same clock.
#[derive(Debug, Clone)]
pub struct ConnectPace {
    gap: Duration,
    next: Arc<Mutex<Instant>>,
}

impl ConnectPace {
    /// One attempt in every `gap`.
    #[must_use]
    pub fn new(gap: Duration) -> Self {
        let next = Arc::new(Mutex::new(Instant::now()));
        Self { gap, next }
    }

    /// Wait for the turn of this attempt.
    async fn turn(&self) {
        let mut next = self.next.lock().await;
        let at = (*next).max(Instant::now());
        *next = at.checked_add(self.gap).unwrap_or(at);
        drop(next);
        tokio::time::sleep_until(at).await;
    }
}

#[derive(Debug, Clone)]
pub struct ManagedWsConfig {
    pub name: String,
    pub url: String,
    pub ping_strategy: PingStrategy,
    pub ping_interval: Duration,
    pub read_idle_timeout: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub extra_headers: Vec<(String, String)>,
    /// Shared by all connections with this configuration.
    pub pace: Option<ConnectPace>,
}

impl ManagedWsConfig {
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        ping_strategy: PingStrategy,
    ) -> Self {
        Self {
            name: name.into(),
            url: url.into(),
            ping_strategy,
            ping_interval: Duration::from_secs(20),
            read_idle_timeout: Duration::from_secs(50),
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(30),
            extra_headers: Vec::new(),
            pace: None,
        }
    }
}

#[derive(Debug)]
pub enum WsEvent {
    Connected,
    Text(String),
    Binary(Vec<u8>),
    Disconnected(String),
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const IDLE_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Why a session ended.
enum Ended {
    /// The adapter wants no more sessions.
    Stopped,
    /// The connection is gone, with the reason for the log.
    Lost(String),
}

/// What to do after a frame.
enum Next {
    Continue,
    Reply(Message),
    End(Ended),
}

/// Run a persistent reconnecting WebSocket session.
///
/// - Emits `WsEvent::Connected` on every successful connect/reconnect so the caller can
///   send subscriptions/auth on `outbound_tx`.
/// - Automatically replies to RFC6455 `Message::Ping`.
/// - Forces reconnect when `read_idle_timeout` elapses with zero inbound frames.
pub async fn run_managed_ws(
    cfg: ManagedWsConfig,
    shutdown: Arc<AtomicBool>,
    event_tx: UnboundedSender<WsEvent>,
    mut outbound_rx: UnboundedReceiver<String>,
) {
    let mut backoff = cfg.initial_backoff;
    let mut attempt: u64 = 0;

    while !is_set(&shutdown) {
        attempt = attempt.saturating_add(1);
        if let Some(pace) = &cfg.pace {
            pace.turn().await;
        }
        match connect(&cfg, attempt).await {
            Ok(Some(socket)) => {
                backoff = cfg.initial_backoff;
                let session = run_session(&cfg, socket, &shutdown, &event_tx, &mut outbound_rx);
                let Ended::Lost(reason) = session.await else {
                    return;
                };
                warn!("[{}] disconnected: {}", cfg.name, reason);
                if event_tx.send(WsEvent::Disconnected(reason)).is_err() {
                    return;
                }
            }
            Ok(None) => {}
            Err(e) => {
                warn!("[{}] invalid WS URL {}: {e}", cfg.name, cfg.url);
                return;
            }
        }

        if is_set(&shutdown) {
            return;
        }
        // Deterministic jitter (0..250 ms) based on attempt counter.
        let jitter = Duration::from_millis(attempt.wrapping_mul(73) % 250);
        tokio::time::sleep(backoff.saturating_add(jitter)).await;
        backoff = backoff.saturating_mul(2).min(cfg.max_backoff);
    }
}

fn is_set(shutdown: &AtomicBool) -> bool {
    // ORDERING: a plain stop flag; no other data is published through it.
    shutdown.load(Ordering::Relaxed)
}

/// Connect once. `Ok(None)` if that failed and may work later.
async fn connect(cfg: &ManagedWsConfig, attempt: u64) -> Result<Option<Socket>, Error> {
    let mut request = cfg.url.as_str().into_client_request()?;
    for (name, value) in &cfg.extra_headers {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            request.headers_mut().insert(name, value);
        }
    }
    match tokio::time::timeout(CONNECT_TIMEOUT, connect_async(request)).await {
        // CANCEL-SAFE: after a timeout the unfinished connection is dropped and never used.
        Ok(Ok((socket, _))) => {
            info!(
                "[{}] connected to {} (attempt={})",
                cfg.name, cfg.url, attempt
            );
            return Ok(Some(socket));
        }
        Ok(Err(e)) => warn!("[{}] connect failed (attempt={attempt}): {e}", cfg.name),
        Err(_) => warn!("[{}] connect timed out (attempt={attempt})", cfg.name),
    }
    Ok(None)
}

/// Pass messages in both directions until the connection or the adapter ends.
async fn run_session(
    cfg: &ManagedWsConfig,
    socket: Socket,
    shutdown: &AtomicBool,
    event_tx: &UnboundedSender<WsEvent>,
    outbound_rx: &mut UnboundedReceiver<String>,
) -> Ended {
    let (mut sink, mut stream) = socket.split();

    // Drain any stale outbound messages from the previous session.
    while outbound_rx.try_recv().is_ok() {}
    if event_tx.send(WsEvent::Connected).is_err() {
        return Ended::Stopped;
    }

    let mut ping_ticker = ticker(cfg.ping_interval);
    ping_ticker.tick().await; // consume immediate first tick
    let mut idle_check = ticker(IDLE_CHECK_INTERVAL);
    let mut last_inbound = Instant::now();

    loop {
        if is_set(shutdown) {
            // The session is over, whether or not the peer hears of it.
            drop(sink.send(Message::Close(None)).await);
            return Ended::Stopped;
        }
        let (what, message) = tokio::select! {
            // CANCEL-SAFE: `recv`, `next` and `tick` lose nothing when another branch wins.
            biased;
            text = outbound_rx.recv() => match text {
                Some(text) => ("outbound", Message::Text(text)),
                None => return Ended::Stopped,
            },
            frame = stream.next() => match on_frame(frame, event_tx) {
                Next::Continue => {
                    last_inbound = Instant::now();
                    continue;
                }
                Next::Reply(message) => {
                    last_inbound = Instant::now();
                    ("pong", message)
                }
                Next::End(ended) => return ended,
            },
            _ = ping_ticker.tick() => match ping(&cfg.ping_strategy) {
                Some(message) => ("ping", message),
                None => continue,
            },
            _ = idle_check.tick() => {
                if last_inbound.elapsed() >= cfg.read_idle_timeout {
                    let limit = cfg.read_idle_timeout;
                    return Ended::Lost(format!("read idle timeout ({limit:?})"));
                }
                continue;
            }
        };
        if let Err(e) = sink.send(message).await {
            return Ended::Lost(format!("{what} send error: {e}"));
        }
    }
}

/// An interval that does not catch up on missed ticks.
fn ticker(period: Duration) -> Interval {
    // An interval of zero would panic.
    let mut ticker = tokio::time::interval(period.max(Duration::from_millis(1)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

fn ping(strategy: &PingStrategy) -> Option<Message> {
    match strategy {
        PingStrategy::ControlPing => Some(Message::Ping(Vec::new())),
        PingStrategy::TextFrame(text) => Some(Message::Text(text.clone())),
        PingStrategy::Disabled => None,
    }
}

fn on_frame(frame: Option<Result<Message, Error>>, event_tx: &UnboundedSender<WsEvent>) -> Next {
    let event = match frame {
        Some(Ok(Message::Text(text))) => WsEvent::Text(text),
        Some(Ok(Message::Binary(bytes))) => WsEvent::Binary(bytes),
        Some(Ok(Message::Ping(payload))) => return Next::Reply(Message::Pong(payload)),
        Some(Ok(Message::Pong(_) | Message::Frame(_))) => return Next::Continue,
        Some(Ok(Message::Close(frame))) => return lost(format!("peer closed: {frame:?}")),
        Some(Err(e)) => return lost(format!("ws read error: {e}")),
        None => return lost("ws stream EOF".to_string()),
    };
    match event_tx.send(event) {
        Ok(()) => Next::Continue,
        Err(_) => Next::End(Ended::Stopped),
    }
}

fn lost(reason: String) -> Next {
    Next::End(Ended::Lost(reason))
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::net::TcpListener;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio_tungstenite::accept_async;

    const LIMIT: Duration = Duration::from_secs(20);

    #[tokio::test]
    async fn messages_pings_and_a_reconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let text = PingStrategy::TextFrame("ping".into());
        let mut cfg = ManagedWsConfig::new("test", url, text);
        // Zero must not panic.
        cfg.ping_interval = Duration::ZERO;
        cfg.initial_backoff = Duration::from_millis(1);
        cfg.extra_headers = vec![("bad name".into(), "x".into()), ("x-ok".into(), "1".into())];
        let (event_tx, mut events) = unbounded_channel();
        let (out_tx, out_rx) = unbounded_channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let client = tokio::spawn(run_managed_ws(cfg, Arc::clone(&shutdown), event_tx, out_rx));

        for round in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut server = accept_async(stream).await.unwrap();
            assert!(matches!(events.recv().await, Some(WsEvent::Connected)));
            out_tx.send("subscribe".to_string()).unwrap();
            server.send(Message::Ping(vec![1, 2])).await.unwrap();
            server.send(Message::Text("hello".into())).await.unwrap();
            server.send(Message::Binary(vec![3])).await.unwrap();
            let (mut subscribed, mut ponged, mut pinged) = (false, false, false);
            while !(subscribed && ponged && pinged) {
                match server.next().await.unwrap().unwrap() {
                    Message::Text(text) if text == "subscribe" => subscribed = true,
                    Message::Text(text) if text == "ping" => pinged = true,
                    Message::Pong(payload) if payload == [1, 2] => ponged = true,
                    other => panic!("unexpected {other:?}"),
                }
            }
            assert!(matches!(events.recv().await, Some(WsEvent::Text(t)) if t == "hello"));
            assert!(matches!(events.recv().await, Some(WsEvent::Binary(b)) if b == [3]));
            if round == 0 {
                server.close(None).await.unwrap();
                assert!(matches!(
                    events.recv().await,
                    Some(WsEvent::Disconnected(_))
                ));
            } else {
                // ORDERING: a plain stop flag.
                shutdown.store(true, Ordering::Relaxed);
                // CANCEL-SAFE: a timeout fails the test.
                tokio::time::timeout(LIMIT, client).await.unwrap().unwrap();
                return;
            }
        }
    }

    #[tokio::test]
    async fn it_ends_with_the_adapter_or_a_bad_address() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        for (url, connects) in [(url.as_str(), true), ("not a url", false)] {
            let cfg = ManagedWsConfig::new("test", url, PingStrategy::Disabled);
            let (event_tx, mut events) = unbounded_channel();
            let (out_tx, out_rx) = unbounded_channel();
            let client = tokio::spawn(run_managed_ws(cfg, Arc::default(), event_tx, out_rx));
            if connects {
                let (stream, _) = listener.accept().await.unwrap();
                let _server = accept_async(stream).await.unwrap();
                assert!(matches!(events.recv().await, Some(WsEvent::Connected)));
                drop(out_tx);
            }
            // CANCEL-SAFE: a timeout fails the test.
            tokio::time::timeout(LIMIT, client).await.unwrap().unwrap();
            assert!(events.recv().await.is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn attempts_of_all_connections_are_kept_apart() {
        let pace = ConnectPace::new(Duration::from_millis(400));
        let start = Instant::now();
        let turn = |pace: ConnectPace| async move {
            pace.turn().await;
            start.elapsed().as_millis()
        };
        let (a, b, c) = tokio::join!(turn(pace.clone()), turn(pace.clone()), turn(pace.clone()));
        assert_eq!([a, b, c], [0, 400, 800]);
        // A pause does not allow several at once later.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let (a, b) = tokio::join!(turn(pace.clone()), turn(pace));
        assert_eq!(b - a, 400);
    }
}
