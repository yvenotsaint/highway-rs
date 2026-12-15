#![forbid(unsafe_code)]

//! Managed WebSocket runner with exponential backoff, configurable heartbeat,
//! RFC6455 ping replies, and strict read-idle watchdog.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use log::{info, warn};
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderName;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;

#[derive(Debug, Clone)]
pub enum PingStrategy {
    /// RFC6455 control Ping frame (e.g. Binance).
    ControlPing,
    /// Literal text frame (e.g. OKX & BitGet `"ping"`).
    TextFrame(String),
    /// Disabled (e.g. Deribit uses JSON-RPC `public/set_heartbeat` + `public/test`).
    Disabled,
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
}

impl ManagedWsConfig {
    pub fn new(name: impl Into<String>, url: impl Into<String>, ping_strategy: PingStrategy) -> Self {
        Self {
            name: name.into(),
            url: url.into(),
            ping_strategy,
            ping_interval: Duration::from_secs(20),
            read_idle_timeout: Duration::from_secs(50),
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(30),
            extra_headers: Vec::new(),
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

/// Run a persistent reconnecting WebSocket session.
///
/// - Emits `WsEvent::Connected` on every successful connect/reconnect so the caller can
///   send subscriptions/auth on `outbound_tx`.
/// - Automatically replies to RFC6455 `Message::Ping`.
/// - Forces reconnect when `read_idle_timeout` elapses with zero inbound frames.
pub async fn run_managed_ws(
    cfg: ManagedWsConfig,
    shutdown: Arc<AtomicBool>,
    event_tx: mpsc::UnboundedSender<WsEvent>,
    mut outbound_rx: mpsc::UnboundedReceiver<String>,
) {
    let mut backoff = cfg.initial_backoff;
    let mut attempt: u64 = 0;

    while !shutdown.load(Ordering::Relaxed) {
        attempt += 1;
        let mut req = match cfg.url.as_str().into_client_request() {
            Ok(r) => r,
            Err(e) => {
                warn!("[{}] invalid WS URL {}: {e}", cfg.name, cfg.url);
                break;
            }
        };
        for (k, v) in &cfg.extra_headers {
            if let (Ok(hk), Ok(hv)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                req.headers_mut().insert(hk, hv);
            }
        }

        match tokio::time::timeout(
            Duration::from_secs(15),
            tokio_tungstenite::connect_async(req),
        )
        .await
        {
            Ok(Ok((ws_stream, _))) => {
                info!("[{}] connected to {} (attempt={})", cfg.name, cfg.url, attempt);
                backoff = cfg.initial_backoff;
                let (mut sink, mut stream) = ws_stream.split();

                // Drain any stale outbound messages from the previous session.
                while outbound_rx.try_recv().is_ok() {}

                if event_tx.send(WsEvent::Connected).is_err() {
                    break;
                }

                let mut ping_ticker = tokio::time::interval(cfg.ping_interval);
                ping_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
                ping_ticker.tick().await; // consume immediate first tick

                let mut idle_check = tokio::time::interval(Duration::from_secs(5));
                idle_check.set_missed_tick_behavior(MissedTickBehavior::Delay);
                let mut last_inbound = Instant::now();

                let disconnect_reason: String = loop {
                    if shutdown.load(Ordering::Relaxed) {
                        let _ = sink.send(Message::Close(None)).await;
                        return;
                    }
                    tokio::select! {
                        biased;
                        out = outbound_rx.recv() => {
                            match out {
                                Some(txt) => {
                                    if let Err(e) = sink.send(Message::Text(txt)).await {
                                        break format!("outbound send error: {e}");
                                    }
                                }
                                None => return,
                            }
                        }
                        msg = stream.next() => {
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    last_inbound = Instant::now();
                                    if event_tx.send(WsEvent::Text(txt.to_string())).is_err() {
                                        return;
                                    }
                                }
                                Some(Ok(Message::Binary(bin))) => {
                                    last_inbound = Instant::now();
                                    if event_tx.send(WsEvent::Binary(bin.to_vec())).is_err() {
                                        return;
                                    }
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    last_inbound = Instant::now();
                                    if let Err(e) = sink.send(Message::Pong(payload)).await {
                                        break format!("pong send error: {e}");
                                    }
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_inbound = Instant::now();
                                }
                                Some(Ok(Message::Close(frame))) => {
                                    break format!("peer closed: {frame:?}");
                                }
                                Some(Ok(Message::Frame(_))) => {
                                    last_inbound = Instant::now();
                                }
                                Some(Err(e)) => {
                                    break format!("ws read error: {e}");
                                }
                                None => {
                                    break "ws stream EOF".to_string();
                                }
                            }
                        }
                        _ = ping_ticker.tick() => {
                            let ping_res = match &cfg.ping_strategy {
                                PingStrategy::ControlPing => sink.send(Message::Ping(Vec::new())).await,
                                PingStrategy::TextFrame(s) => sink.send(Message::Text(s.clone())).await,
                                PingStrategy::Disabled => Ok(()),
                            };
                            if let Err(e) = ping_res {
                                break format!("ping send error: {e}");
                            }
                        }
                        _ = idle_check.tick() => {
                            if last_inbound.elapsed() >= cfg.read_idle_timeout {
                                break format!("read idle timeout ({:?})", cfg.read_idle_timeout);
                            }
                        }
                    }
                };

                warn!("[{}] disconnected: {}", cfg.name, disconnect_reason);
                if event_tx.send(WsEvent::Disconnected(disconnect_reason)).is_err() {
                    break;
                }
            }
            Ok(Err(e)) => {
                warn!("[{}] connect failed (attempt={}): {e}", cfg.name, attempt);
            }
            Err(_) => {
                warn!("[{}] connect timed out (attempt={})", cfg.name, attempt);
            }
        }

        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        // Deterministic jitter (0..250 ms) based on attempt counter.
        let jitter_ms = attempt.wrapping_mul(73) % 250;
        tokio::time::sleep(backoff + Duration::from_millis(jitter_ms)).await;
        backoff = (backoff * 2).min(cfg.max_backoff);
    }
}
