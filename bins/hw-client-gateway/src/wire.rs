//! The websocket protocol (RFC 6455): the handshake, frames of clients, and output.

use std::collections::VecDeque;
use std::io::{self, Cursor, Write};
use std::time::Instant;

use thiserror::Error;
use tungstenite::handshake::derive_accept_key;
use tungstenite::protocol::frame::coding::{Control, Data, OpCode};
use tungstenite::protocol::frame::FrameHeader;

/// Where websockets are served.
pub(crate) const PATH: &str = "/v2/stream";

/// The messages are frames of `hw-proto`, one or more in each binary message.
pub(crate) const PROTOCOL: &str = "highway.v1";

pub(crate) const MAX_HEAD_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;

/// Largest message of a client, over all its parts.
pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024;

const MAX_CONTROL_BYTES: usize = 125;

/// Why a connection is closed. The numbers from 4000 on are our own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseReason {
    /// The client closed it.
    Normal,
    ShuttingDown,
    Protocol,
    NotBinary,
    TooBig,
    HubRestarted,
    HubUnavailable,
    LoginRefused,
    LoginExpected,
    Silent,
    TooSlow,
    TooManyInstruments,
    TooManyRequests,
    /// A pattern, or a token.
    TooLong,
    /// Of one user, for private data.
    TooManyConnections,
    /// Of all users, for private data.
    PrivateFull,
    TooManyFailures,
    /// The access file changed, and output with what may be hidden now was still waiting.
    AccessChanged,
}

impl CloseReason {
    fn code(self) -> u16 {
        match self {
            Self::Normal => 1000,
            Self::ShuttingDown => 1001,
            Self::Protocol => 1002,
            Self::NotBinary => 1003,
            Self::TooBig | Self::TooLong => 1009,
            Self::LoginRefused => 4001,
            Self::LoginExpected => 4002,
            Self::Silent => 4007,
            Self::TooSlow => 4008,
            Self::TooManyInstruments => 4009,
            Self::TooManyRequests => 4010,
            Self::TooManyConnections => 4011,
            // Not 1012 and 1013, which Safari shows to the page as 1005, without a reason.
            Self::HubRestarted => 4012,
            Self::HubUnavailable | Self::PrivateFull => 4013,
            Self::AccessChanged => 4014,
            Self::TooManyFailures => 4015,
        }
    }

    pub(crate) fn text(self) -> &'static str {
        match self {
            Self::Normal => "closed",
            Self::ShuttingDown => "shutting down",
            Self::Protocol => "malformed message",
            Self::NotBinary => "only binary messages are understood",
            Self::TooBig => "message too big",
            Self::HubRestarted => "data source restarted, connect again",
            Self::HubUnavailable => "data source not available, try again later",
            Self::LoginRefused => "login refused",
            Self::LoginExpected => "one login expected, and first",
            Self::Silent => "no answer to pings",
            Self::TooSlow => "output not read in time",
            Self::TooManyInstruments => "too many instruments",
            Self::TooManyRequests => "too many requests",
            Self::TooLong => "pattern or token too long",
            Self::TooManyConnections => "too many connections of this user for private data",
            Self::PrivateFull => "no connection left for private data, try again later",
            Self::TooManyFailures => "too many failed logins, try again later",
            Self::AccessChanged => "access has changed, connect again",
        }
    }
}

/// Bytes of a refused `Origin` that are shown.
const MAX_SHOWN_ORIGIN: usize = 200;

/// Why a handshake was refused.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum Refusal {
    #[error("400 Bad Request")]
    Malformed,
    /// With what the client sent, cut to `MAX_SHOWN_ORIGIN` and safe to log.
    #[error("403 Forbidden")]
    Origin(String),
    #[error("404 Not Found")]
    Path,
    #[error("426 Upgrade Required")]
    NotWebsocket,
    #[error("431 Request Header Fields Too Large")]
    TooLarge,
    #[error("503 Service Unavailable")]
    Full,
}

impl Refusal {
    pub(crate) fn response(&self) -> String {
        let more = match self {
            Self::NotWebsocket => "Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n",
            Self::Malformed | Self::Origin(_) | Self::Path | Self::TooLarge | Self::Full => "",
        };
        format!("HTTP/1.1 {self}\r\n{more}Content-Length: 0\r\nConnection: close\r\n\r\n")
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Handshake {
    /// Length of the request.
    pub(crate) used: usize,
    /// What accepts it.
    pub(crate) response: String,
    /// The token of an `Authorization` header.
    pub(crate) token: Option<String>,
}

/// Read a request for a websocket. `None` if more bytes are needed.
///
/// Browsers name the page that asks in `Origin`; it must be one of `origins`. Other programs
/// name none.
pub(crate) fn handshake(bytes: &[u8], origins: &[String]) -> Result<Option<Handshake>, Refusal> {
    let mut space = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut request = httparse::Request::new(&mut space);
    let used = match request.parse(bytes) {
        Ok(httparse::Status::Complete(used)) if used <= MAX_HEAD_BYTES => used,
        Ok(httparse::Status::Partial) if bytes.len() < MAX_HEAD_BYTES => return Ok(None),
        Ok(_) | Err(httparse::Error::TooManyHeaders) => return Err(Refusal::TooLarge),
        Err(_) => return Err(Refusal::Malformed),
    };
    if request.path != Some(PATH) {
        return Err(Refusal::Path);
    }
    let headers: &[httparse::Header<'_>] = request.headers;
    let is_upgrade = request.method == Some("GET")
        && lists(headers, "Upgrade", "websocket")
        && lists(headers, "Connection", "upgrade")
        && value(headers, "Sec-WebSocket-Version") == Some("13");
    if !is_upgrade {
        return Err(Refusal::NotWebsocket);
    }
    if let Some(header) = find(headers, "Origin") {
        let is_allowed = |origin: &String| origin.as_bytes() == header.value;
        if !origins.iter().any(is_allowed) {
            let shown = header.value.iter().take(MAX_SHOWN_ORIGIN);
            let shown: Vec<u8> = shown.copied().collect();
            return Err(Refusal::Origin(shown.escape_ascii().to_string()));
        }
    }
    let key = value(headers, "Sec-WebSocket-Key").ok_or(Refusal::Malformed)?;
    if !lists(headers, "Sec-WebSocket-Protocol", PROTOCOL) {
        return Err(Refusal::Malformed);
    }
    let accept = derive_accept_key(key.as_bytes());
    let token = value(headers, "Authorization").and_then(|v| v.strip_prefix("Bearer "));
    Ok(Some(Handshake {
        used,
        response: format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: {PROTOCOL}\r\n\r\n"
        ),
        token: token.map(|token| token.trim().to_string()),
    }))
}

fn find<'a, 'b>(
    headers: &'a [httparse::Header<'b>],
    name: &str,
) -> Option<&'a httparse::Header<'b>> {
    headers.iter().find(|h| h.name.eq_ignore_ascii_case(name))
}

fn value<'b>(headers: &[httparse::Header<'b>], name: &str) -> Option<&'b str> {
    std::str::from_utf8(find(headers, name)?.value).ok()
}

/// Whether `item` is in the comma-separated list of a header, which may come several times.
fn lists(headers: &[httparse::Header<'_>], name: &str, item: &str) -> bool {
    let same = headers.iter().filter(|h| h.name.eq_ignore_ascii_case(name));
    let mut items = same
        .filter_map(|h| std::str::from_utf8(h.value).ok())
        .flat_map(|list| list.split(','));
    items.any(|i| i.trim().eq_ignore_ascii_case(item))
}

/// What a client sent.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Input {
    Message(Vec<u8>),
    Ping(Vec<u8>),
    Pong,
    Close,
}

/// Puts the parts of messages together.
#[derive(Default)]
pub(crate) struct Decoder {
    /// The parts so far of a message, at most `MAX_MESSAGE_BYTES`.
    parts: Option<Vec<u8>>,
}

impl Decoder {
    /// Take the next message out of `bytes`. `None` if more bytes are needed.
    pub(crate) fn next(&mut self, bytes: &mut Vec<u8>) -> Result<Option<Input>, CloseReason> {
        while let Some((header, payload)) = take_frame(bytes)? {
            let done = match header.opcode {
                OpCode::Control(control) => Some(control_input(control, payload)?),
                OpCode::Data(data) => self.data(data, header.is_final, payload)?,
            };
            if done.is_some() {
                return Ok(done);
            }
        }
        Ok(None)
    }

    fn data(
        &mut self,
        data: Data,
        is_final: bool,
        payload: Vec<u8>,
    ) -> Result<Option<Input>, CloseReason> {
        let message = match (data, self.parts.take()) {
            (Data::Binary, None) => payload,
            (Data::Continue, Some(mut parts)) => {
                parts.extend_from_slice(&payload);
                parts
            }
            (Data::Text, _) => return Err(CloseReason::NotBinary),
            (Data::Binary, Some(_)) | (Data::Continue, None) | (Data::Reserved(_), _) => {
                return Err(CloseReason::Protocol)
            }
        };
        if message.len() > MAX_MESSAGE_BYTES {
            return Err(CloseReason::TooBig);
        }
        if is_final {
            return Ok(Some(Input::Message(message)));
        }
        self.parts = Some(message);
        Ok(None)
    }
}

fn control_input(control: Control, payload: Vec<u8>) -> Result<Input, CloseReason> {
    match control {
        Control::Ping => Ok(Input::Ping(payload)),
        Control::Pong => Ok(Input::Pong),
        Control::Close => Ok(Input::Close),
        Control::Reserved(_) => Err(CloseReason::Protocol),
    }
}

/// Take one frame out of `bytes` and remove its mask.
fn take_frame(bytes: &mut Vec<u8>) -> Result<Option<(FrameHeader, Vec<u8>)>, CloseReason> {
    let mut cursor = Cursor::new(bytes.as_slice());
    let parsed = FrameHeader::parse(&mut cursor).map_err(|_| CloseReason::Protocol)?;
    let Some((header, length)) = parsed else {
        return Ok(None);
    };
    // Clients must mask, and no extension that would use a reserved bit was agreed on.
    let Some(mask) = header.mask else {
        return Err(CloseReason::Protocol);
    };
    if header.rsv1 || header.rsv2 || header.rsv3 {
        return Err(CloseReason::Protocol);
    }
    let length = usize::try_from(length).unwrap_or(usize::MAX);
    if length > MAX_MESSAGE_BYTES {
        return Err(CloseReason::TooBig);
    }
    let is_control = matches!(header.opcode, OpCode::Control(_));
    if is_control && (!header.is_final || length > MAX_CONTROL_BYTES) {
        return Err(CloseReason::Protocol);
    }
    let start = usize::try_from(cursor.position()).unwrap_or(usize::MAX);
    let end = start.saturating_add(length);
    let Some(masked) = bytes.get(start..end) else {
        return Ok(None);
    };
    let payload = masked.iter().zip(mask.iter().cycle());
    let payload = payload.map(|(byte, key)| byte ^ key).collect();
    bytes.drain(..end);
    Ok(Some((header, payload)))
}

/// Output of one connection.
#[derive(Default)]
pub(crate) struct Output {
    /// Frames of `hw-proto` for the next message.
    pub(crate) batch: Vec<u8>,
    /// Finished websocket frames.
    ready: Vec<u8>,
    /// How much of `ready` is written.
    head: usize,
    /// Where each websocket frame in `ready` ends, in order.
    // INVARIANT: `ready` starts where a frame starts.
    ends: VecDeque<usize>,
}

impl Output {
    /// Bytes that wait to be written.
    pub(crate) fn pending(&self) -> usize {
        let ready = self.ready.len().saturating_sub(self.head);
        ready.saturating_add(self.batch.len())
    }

    /// Queue text of the handshake.
    pub(crate) fn text(&mut self, text: &str) {
        self.ready.extend_from_slice(text.as_bytes());
        self.ends.push_back(self.ready.len());
    }

    /// Finish the message in `batch`, if there is one.
    pub(crate) fn seal(&mut self) {
        if !self.batch.is_empty() {
            let batch = std::mem::take(&mut self.batch);
            self.frame(OpCode::Data(Data::Binary), &batch);
            self.batch = batch;
            self.batch.clear();
        }
    }

    pub(crate) fn ping(&mut self) {
        self.frame(OpCode::Control(Control::Ping), &[]);
    }

    pub(crate) fn pong(&mut self, payload: &[u8]) {
        self.frame(OpCode::Control(Control::Pong), payload);
    }

    /// Finish what is queued and say goodbye.
    pub(crate) fn close(&mut self, reason: CloseReason) {
        self.seal();
        let payload = [&reason.code().to_be_bytes(), reason.text().as_bytes()].concat();
        self.frame(OpCode::Control(Control::Close), &payload);
    }

    fn frame(&mut self, opcode: OpCode, payload: &[u8]) {
        let header = FrameHeader {
            opcode,
            ..FrameHeader::default()
        };
        // A `usize` always fits.
        let length = u64::try_from(payload.len()).unwrap_or(u64::MAX);
        let written = header.format(length, &mut self.ready);
        debug_assert!(written.is_ok(), "writing to a `Vec` cannot fail");
        self.ready.extend_from_slice(payload);
        self.ends.push_back(self.ready.len());
    }

    /// Forget all that is not written yet. Returns whether what is written ends with a whole
    /// frame, so that another can follow. If not, the connection can only be dropped.
    pub(crate) fn drop_unsent(&mut self) -> bool {
        let head = self.head;
        let is_whole = head == 0 || self.ends.binary_search(&head).is_ok();
        self.batch.clear();
        self.ready.truncate(head);
        self.ends.retain(|&end| end <= head);
        is_whole
    }

    /// Write until everything is out or `stream` takes no more. Returns how much it took.
    pub(crate) fn write_to(&mut self, stream: &mut impl Write) -> io::Result<usize> {
        let before = self.head;
        while let Some(rest) = self.ready.get(self.head..).filter(|r| !r.is_empty()) {
            match stream.write(rest) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(count) => self.head = self.head.saturating_add(count),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        let taken = self.head.saturating_sub(before);
        self.release_written();
        Ok(taken)
    }

    /// Remove written frames, only whole ones, once all is written or they are large.
    fn release_written(&mut self) {
        let count = self.ends.partition_point(|&end| end <= self.head);
        let last = count.checked_sub(1).and_then(|at| self.ends.get(at));
        let whole = last.copied().unwrap_or(0);
        if self.head != self.ready.len() && whole <= 64 * 1024 {
            return;
        }
        self.ready.drain(..whole);
        self.head = self.head.saturating_sub(whole);
        self.ends.drain(..count);
        for end in &mut self.ends {
            *end = end.saturating_sub(whole);
        }
    }

    /// Give back memory that a burst needed.
    pub(crate) fn shrink(&mut self) {
        const KEEP: usize = 16 * 1024;
        self.batch.shrink_to(KEEP);
        self.ready.shrink_to(KEEP);
        self.ends.shrink_to(KEEP / 16);
    }
}

/// Lets a client make `BURST` requests at once and `EACH_SECOND` over time.
pub(crate) struct RequestLimit {
    left: f64,
    since: Instant,
}

impl RequestLimit {
    const BURST: f64 = 500.0;
    const EACH_SECOND: f64 = 50.0;

    pub(crate) fn new(now: Instant) -> Self {
        Self {
            left: Self::BURST,
            since: now,
        }
    }

    /// Take `cost` requests. `false` if there are not that many left.
    pub(crate) fn take(&mut self, cost: u32, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.since).as_secs_f64();
        self.since = now;
        self.left = (self.left + elapsed * Self::EACH_SECOND).min(Self::BURST) - f64::from(cost);
        self.left >= 0.0
    }
}
