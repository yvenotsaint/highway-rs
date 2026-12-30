//! No log line has the listen key of a stream address. A test of its own, because it records the
//! whole log of the process.

use std::future::ready;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use hw_crypto::{run_managed_ws_from, ManagedWsConfig, PingStrategy, WsEvent};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc::unbounded_channel;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

const KEY: &str = "INVENTEDlistenKEY0123456789abcdefghijklmnopqrstuvwxyzABCDEF";
const LIMIT: Duration = Duration::from_secs(20);

#[derive(Default)]
struct Lines(Mutex<Vec<(log::Level, String, String)>>);

impl log::Log for Lines {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &log::Record<'_>) {
        let line = (
            record.level(),
            record.target().to_string(),
            record.args().to_string(),
        );
        self.0.lock().unwrap().push(line);
    }
    fn flush(&self) {}
}

static LINES: Lines = Lines(Mutex::new(Vec::new()));

/// A connection that is refused, one with an invalid address, one that the server answers with
/// an error, one that it closes with the key as its reason, and one that it cuts.
#[tokio::test]
async fn no_log_line_and_no_reason_has_the_listen_key() {
    log::set_logger(&LINES).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("ws://{}", listener.local_addr().unwrap());
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nobody = format!("ws://{}", closed.local_addr().unwrap());
    drop(closed);
    let mut addresses = vec![
        format!("{base}/ws?listenKey={KEY}&events=ACCOUNT_UPDATE"),
        format!("{base}/private/ws/{KEY}"),
        format!("{base}/ws/{KEY}"),
        format!("{base}/ws/{KEY} "),
        format!("{nobody}/ws/{KEY}"),
    ];
    let mut cfg = ManagedWsConfig::new("account", base, PingStrategy::Disabled);
    cfg.initial_backoff = Duration::from_millis(1);
    let address = move |_: &str| ready(addresses.pop());
    let (event_tx, mut events) = unbounded_channel();
    let (_out_tx, out_rx) = unbounded_channel();
    let client = run_managed_ws_from(cfg, address, Arc::default(), event_tx, out_rx);
    let client = tokio::spawn(client);
    let server = async {
        // An HTTP error whose body repeats the key.
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        let answer = format!(
            "HTTP/1.1 401 {KEY}\r\ncontent-length: {}\r\n\r\n{KEY}",
            KEY.len()
        );
        stream.write_all(answer.as_bytes()).await.unwrap();
        drop(stream);
        // A close frame whose reason repeats it.
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let reason = format!("unknown listen key {KEY}");
        let frame = CloseFrame {
            code: CloseCode::Policy,
            reason: reason.into(),
        };
        socket.send(Message::Close(Some(frame))).await.unwrap();
        while socket.next().await.is_some() {}
        // A connection that is cut after a message with the key.
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        socket.send(Message::Text(KEY.into())).await.unwrap();
        drop(socket);
    };
    tokio::time::timeout(LIMIT, server).await.unwrap();
    // CANCEL-SAFE: a timeout fails the test.
    let mut reasons = Vec::new();
    while reasons.len() < 2 {
        let event = tokio::time::timeout(LIMIT, events.recv()).await.unwrap();
        // CANCEL-SAFE: a timeout fails the test.
        if let Some(WsEvent::Disconnected(reason)) = event {
            reasons.push(reason);
        }
    }
    client.abort();

    assert!(reasons[0].contains("unknown listen key ***"), "{reasons:?}");
    assert!(!reasons.iter().any(|reason| reason.contains(KEY)));
    let lines = LINES.0.lock().unwrap();
    let warnings = lines.iter().filter(|line| line.0 == log::Level::Warn);
    assert!(warnings.count() >= 5, "{lines:?}");
    for (level, target, text) in lines.iter() {
        // Below `Info` the websocket library writes the request and whole messages, so that
        // `init_stderr_logger` does not let it through.
        let is_library_detail = *level > log::Level::Info && target.starts_with("tungstenite");
        assert!(
            is_library_detail || !text.contains(KEY),
            "{level} {target}: {text}"
        );
    }
}
