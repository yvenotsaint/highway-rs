//! One websocket with JSON-RPC: requests with an id, answers, notifications and the heartbeat.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use hw_crypto_priv::Budget;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{Error as SocketError, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

use crate::api::{action, Action, Method, CALL_WEIGHT};

/// For the connection, and for every message that is sent.
const SEND_PATIENCE: Duration = Duration::from_secs(10);
const TOO_MANY_CONNECTIONS: u16 = 429;
/// Before another connection, if the exchange has too many of them.
const CONNECTIONS_WAIT: Duration = Duration::from_secs(60);

/// Why a connection is of no use any more. No text has anything that the exchange wrote, except
/// its code.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum End {
    #[error("{0}")]
    Lost(String),
    /// Trying again soon is of no use.
    #[error("{0}")]
    Refused(String),
    /// Wait so long before the next connection.
    #[error("{1}")]
    Wait(Duration, String),
    #[error("too many requests, code {0}")]
    TooMany(i64),
    /// 13009: one new login, and if that fails as well, the key counts as refused.
    #[error("Deribit does not accept the login, code 13009")]
    Unauthorized,
}

pub(crate) fn lost(reason: &str) -> End {
    End::Lost(reason.to_string())
}

/// The end that an error code means for the whole connection. `None` if it is only a failed call.
pub(crate) fn end_of(method: Method, error: &Refusal) -> Option<End> {
    let code = error.code;
    let text = || format!("{} failed with code {code}", method.name());
    Some(match action(code) {
        Action::Count => return None,
        Action::Reconnect | Action::Rights => End::Lost(text()),
        Action::Refused if code == 14071 => {
            End::Refused("the key has expired, code 14071".to_string())
        }
        Action::Refused => End::Refused(text()),
        Action::Unauthorized => End::Unauthorized,
        Action::Maintenance => End::Wait(Duration::from_secs(30), text()),
        Action::MethodOff | Action::Locked => End::Wait(Duration::from_secs(300), text()),
        Action::TooMany => End::TooMany(code),
        Action::OurFault => End::Refused(format!("{}: {}", text(), error.detail)),
    })
}

/// An `error` object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: i64,
    /// The names of the parameter and the reason, if they are plain words.
    pub(crate) detail: String,
}

/// An answer to a request.
#[derive(Debug)]
pub(crate) struct Answer {
    pub(crate) id: u64,
    pub(crate) result: Result<Box<RawValue>, Refusal>,
    /// The exchange says in every answer which of its networks it is.
    pub(crate) testnet: Option<bool>,
}

#[derive(Debug)]
pub(crate) enum Incoming {
    Answer(Answer),
    /// The server wants to hear from us.
    TestRequest,
    /// A notification of a channel.
    Notice {
        channel: String,
        data: Box<RawValue>,
    },
    /// Nothing that matters.
    Other,
}

#[derive(Deserialize)]
struct Frame {
    id: Option<u64>,
    method: Option<String>,
    params: Option<Box<RawValue>>,
    result: Option<Box<RawValue>>,
    error: Option<Box<RawValue>>,
    testnet: Option<bool>,
}

#[derive(Deserialize)]
struct Params {
    #[serde(rename = "type")]
    kind: Option<String>,
    channel: Option<String>,
    data: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    data: Option<ErrorData>,
}

#[derive(Deserialize)]
struct ErrorData {
    param: Option<String>,
    reason: Option<String>,
}

/// A connection.
pub(crate) struct Conn {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Conn {
    pub(crate) async fn open(url: &str) -> Result<Self, End> {
        let attempt = tokio::time::timeout(
            // CANCEL-SAFE: an unfinished connection is dropped and never used.
            SEND_PATIENCE,
            connect_async(url),
        )
        .await;
        match attempt {
            Ok(Ok((socket, _))) => Ok(Self { socket }),
            Ok(Err(SocketError::Http(answer))) if answer.status() == TOO_MANY_CONNECTIONS => {
                let text = "too many connections from this address".to_string();
                Err(End::Wait(CONNECTIONS_WAIT, text))
            }
            Ok(Err(_)) => Err(lost("cannot connect")),
            Err(_) => Err(lost("cannot connect in time")),
        }
    }

    pub(crate) async fn send(&mut self, id: u64, method: Method, params: Value) -> Result<(), End> {
        let request = json!({
            "jsonrpc": "2.0", "id": id, "method": method.name(), "params": params,
        });
        let message = Message::Text(request.to_string());
        let sent = tokio::time::timeout(
            // CANCEL-SAFE: after a timeout the connection is given up, with what was half sent.
            SEND_PATIENCE,
            self.socket.send(message),
        )
        .await;
        sent.ok()
            .and_then(Result::ok)
            .ok_or_else(|| lost("cannot send"))
    }

    /// The next message. It can be cancelled without a loss.
    pub(crate) async fn next(&mut self) -> Result<Incoming, End> {
        match self.socket.next().await {
            Some(Ok(Message::Text(text))) => parse(&text),
            // Pings are answered by the library.
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {
                Ok(Incoming::Other)
            }
            Some(Ok(Message::Binary(_))) => Err(lost("a message is not text")),
            Some(Ok(Message::Close(frame))) => {
                // 4000 means that the server has missed our messages.
                let code = frame.map_or(0, |frame| u16::from(frame.code));
                Err(End::Lost(format!(
                    "the exchange has closed the connection, code {code}"
                )))
            }
            Some(Err(_)) | None => Err(lost("the connection has ended")),
        }
    }

    /// One request and its answer, while nothing else is going on. It answers the heartbeat and
    /// drops everything else. Also returns when the request was sent.
    pub(crate) async fn call(
        &mut self,
        budget: &Budget,
        id: u64,
        method: Method,
        params: Value,
        patience: Duration,
    ) -> Result<(Answer, Instant), End> {
        let too_heavy = |_| lost("a request does not fit into the limit");
        budget.take(CALL_WEIGHT).await.map_err(too_heavy)?;
        let sent = Instant::now();
        self.send(id, method, params).await?;
        let deadline = sent.checked_add(patience).unwrap_or(sent);
        loop {
            // CANCEL-SAFE: `next` loses nothing, and the connection is given up after a timeout.
            let incoming = tokio::time::timeout_at(deadline, self.next()).await;
            let no_answer = |_| End::Lost(format!("no answer to {}", method.name()));
            match incoming.map_err(no_answer)?? {
                Incoming::Answer(answer) if answer.id == id => return Ok((answer, sent)),
                Incoming::TestRequest => {
                    let id = id.saturating_add(TEST_ID_OFFSET);
                    self.send(id, Method::Test, json!({})).await?;
                }
                Incoming::Answer(_) | Incoming::Notice { .. } | Incoming::Other => {}
            }
        }
    }
}

/// Keeps the ids of heartbeat answers during a login apart from the others.
const TEST_ID_OFFSET: u64 = 500;

fn parse(text: &str) -> Result<Incoming, End> {
    let unreadable = || lost("a message is not understood");
    let frame: Frame = serde_json::from_str(text).map_err(|_| unreadable())?;
    let params = |raw: Option<Box<RawValue>>| {
        let raw = raw.ok_or_else(unreadable)?;
        serde_json::from_str::<Params>(raw.get()).map_err(|_| unreadable())
    };
    match frame.method.as_deref() {
        Some("heartbeat") => {
            let is_test = params(frame.params)?.kind.as_deref() == Some("test_request");
            Ok(if is_test {
                Incoming::TestRequest
            } else {
                Incoming::Other
            })
        }
        Some("subscription") => {
            let params = params(frame.params)?;
            let notice = params.channel.zip(params.data);
            let (channel, data) = notice.ok_or_else(unreadable)?;
            Ok(Incoming::Notice { channel, data })
        }
        Some(_) => Ok(Incoming::Other),
        None => {
            let id = frame.id.ok_or_else(unreadable)?;
            let result = match (frame.error, frame.result) {
                (Some(error), _) => Err(refusal(&error).ok_or_else(unreadable)?),
                (None, Some(result)) => Ok(result),
                (None, None) => return Err(unreadable()),
            };
            Ok(Incoming::Answer(Answer {
                id,
                result,
                testnet: frame.testnet,
            }))
        }
    }
}

fn refusal(error: &RawValue) -> Option<Refusal> {
    let error: RpcError = serde_json::from_str(error.get()).ok()?;
    // Only names, which cannot be a number of an account or an amount.
    let is_word = |text: &String| {
        let allowed = |byte: u8| byte.is_ascii_alphabetic() || byte == b'_' || byte == b' ';
        text.len() <= 40 && text.bytes().all(allowed)
    };
    let detail = error.data.map(|data| {
        let param = data.param.filter(is_word).unwrap_or_default();
        let reason = data.reason.filter(is_word).unwrap_or_default();
        format!("param {param:?}, reason {reason:?}")
    });
    Some(Refusal {
        code: error.code,
        detail: detail.unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::test_support::{FakeExchange, Reply};
    use hw_crypto_priv::Host;

    use super::*;

    #[tokio::test]
    async fn too_many_connections_of_the_address_ask_for_a_wait() {
        let refuse = |_: &_| Reply {
            status: 429,
            body: String::new(),
        };
        let server = FakeExchange::start(refuse).await.unwrap();
        let Host::Loopback(address) = server.host() else {
            panic!("not on this computer");
        };
        let refused = Conn::open(&format!("ws://{address}/ws/api/v2")).await;
        assert!(matches!(refused, Err(End::Wait(wait, _)) if wait == CONNECTIONS_WAIT));
    }

    #[test]
    fn messages_are_told_apart() {
        let read = |text| parse(text).unwrap();
        let answer = read(r#"{"jsonrpc":"2.0","id":7,"result":1e-07,"testnet":false}"#);
        let Incoming::Answer(answer) = answer else {
            panic!("{answer:?}");
        };
        assert_eq!((answer.id, answer.testnet), (7, Some(false)));
        assert_eq!(answer.result.unwrap().get(), "1e-07");
        assert!(matches!(
            read(r#"{"method":"heartbeat","params":{"type":"test_request"}}"#),
            Incoming::TestRequest
        ));
        assert!(matches!(
            read(r#"{"method":"heartbeat","params":{"type":"heartbeat"}}"#),
            Incoming::Other
        ));
        for bad in ["{", "{}", r#"{"id":1}"#, r#"{"method":"subscription"}"#] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_error_shows_only_its_code_and_names() {
        let text = r#"{"id":1,"error":{"code":-32602,"message":"HIDDEN",
            "data":{"param":"currency","reason":"HIDDEN 700001"}}}"#;
        let Ok(Incoming::Answer(answer)) = parse(text) else {
            panic!();
        };
        let error = answer.result.unwrap_err();
        let end = end_of(Method::GetPositions, &error).unwrap().to_string();
        assert!(end.contains("code -32602") && end.contains("currency"));
        assert!(!end.contains("HIDDEN") && !end.contains("700001"));
    }
}
