//! One simulated client: connects, logs in, subscribes and looks at what arrives.

use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream as StdStream;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Result};
use hw_proto::{decode_server_msg, encode_login, peek_frame, ProtoError, ServerMsg};
use hw_types::keys::KEY_UPDATETIME;
use hw_types::{flags, InstrumentId, SourceStatus};
use mio::net::TcpStream;
use mio::{Interest, Registry, Token};

use crate::expect::Counts;
use crate::mix::{Kind, Plan};
use crate::stats::Stats;
use crate::truth::Last;
use crate::users::{self, Rules};

const HELLO: &[u8] = b"GET /v2/stream HTTP/1.1\r\nHost: load\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: highway.v1\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";

/// The code with which the gateway ends a connection after a change of the rules.
const ACCESS_CHANGED: u16 = 4014;

const HEAD_END: &[u8] = b"\r\n\r\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protocol {
    Tcp,
    Websocket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Waiting for the answer to the handshake.
    Upgrade,
    /// Waiting for the answer to the login.
    Login,
    Open,
    /// With the code that the gateway gave, if it gave one.
    Closed(Option<u16>),
}

/// An instrument that the client was told of.
struct Known {
    path: String,
    last: Last,
    /// The time of its last values.
    updated: u64,
}

impl Known {
    fn is_private(&self) -> bool {
        self.path.starts_with("PRIV")
    }
}

pub(crate) struct Session {
    addr: String,
    stream: TcpStream,
    protocol: Protocol,
    pub(crate) plan: Plan,
    token: String,
    pub(crate) phase: Phase,
    /// Bytes from the socket, and with websockets the frames of `hw-proto` taken out of them.
    raw: Vec<u8>,
    frames: Vec<u8>,
    acks: usize,
    /// When all requests were answered.
    pub(crate) ready_at: Option<Instant>,
    known: HashMap<InstrumentId, Known>,
    /// What came while it was measured, apart from private data.
    pub(crate) got: Counts,
    /// Whether it had to connect again.
    pub(crate) came_back: bool,
    /// Whether even a slow client reads all it can.
    pub(crate) hurries: bool,
    /// Whether a value of private data has come.
    has_private: bool,
}

impl Session {
    pub(crate) fn connect(
        addr: &str,
        protocol: Protocol,
        token: String,
        plan: Plan,
    ) -> Result<Self> {
        let (stream, phase) = dial(addr, protocol, &token)?;
        Ok(Self {
            addr: addr.into(),
            stream,
            protocol,
            plan,
            token,
            phase,
            raw: Vec::new(),
            frames: Vec::new(),
            acks: 0,
            ready_at: None,
            known: HashMap::new(),
            got: Counts::default(),
            came_back: false,
            hurries: false,
            has_private: false,
        })
    }

    pub(crate) fn register(&mut self, registry: &Registry, token: Token) -> io::Result<()> {
        registry.register(&mut self.stream, token, Interest::READABLE)
    }

    /// Connect again if the gateway asked for it, as real clients do. Once: a second time is
    /// an error.
    pub(crate) fn come_back(&mut self, registry: &Registry, token: Token) -> Result<()> {
        if self.came_back || self.phase != Phase::Closed(Some(ACCESS_CHANGED)) {
            return Ok(());
        }
        self.came_back = true;
        (self.stream, self.phase) = dial(&self.addr, self.protocol, &self.token)?;
        self.raw.clear();
        self.frames.clear();
        self.known.clear();
        (self.acks, self.ready_at, self.has_private) = (0, None, false);
        Ok(self.register(registry, token)?)
    }

    /// The time of the oldest values, apart from private data.
    pub(crate) fn oldest(&self) -> Option<u64> {
        let public = self.known.values().filter(|known| !known.is_private());
        public.map(|known| known.updated).min()
    }

    /// Whether it reads only now and then once it has subscribed.
    pub(crate) fn is_slow(&self) -> bool {
        self.plan.kind == Kind::Slow && self.phase == Phase::Open
    }

    /// Read what is there, at most about `limit` bytes.
    pub(crate) fn read(
        &mut self,
        limit: usize,
        chunk: &mut [u8],
        rules: Option<Rules>,
        stats: &mut Stats,
    ) -> Result<()> {
        let mut left = limit;
        while left > 0 {
            let is_open = self.phase == Phase::Open;
            let waits = match self.plan.kind {
                Kind::Stuck => is_open,
                Kind::Slow => is_open && limit == usize::MAX && !self.hurries,
                Kind::Screen | Kind::Trader | Kind::Program | Kind::Idle => false,
            };
            if waits || matches!(self.phase, Phase::Closed(_)) {
                return Ok(());
            }
            let wanted = left.min(chunk.len());
            let Some(space) = chunk.get_mut(..wanted) else {
                return Ok(());
            };
            match self.stream.read(space) {
                Ok(0) => self.phase = Phase::Closed(None),
                Ok(count) => {
                    left = left.saturating_sub(count);
                    stats.bytes(count);
                    let read = chunk.get(..count).unwrap_or_default();
                    self.take(read, rules, stats)?;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => self.phase = Phase::Closed(None),
            }
        }
        Ok(())
    }

    fn take(&mut self, read: &[u8], rules: Option<Rules>, stats: &mut Stats) -> Result<()> {
        match self.protocol {
            Protocol::Tcp => self.frames.extend_from_slice(read),
            Protocol::Websocket => {
                self.raw.extend_from_slice(read);
                self.unwrap_messages()?;
            }
        }
        let frames = std::mem::take(&mut self.frames);
        let mut rest = frames.as_slice();
        loop {
            let (used, kind, frame_flags, _) = match peek_frame(rest) {
                Err(ProtoError::Incomplete) => break,
                frame => frame?,
            };
            let (_, msg) = decode_server_msg(rest)?;
            stats.frame(kind);
            self.count(&msg, stats.is_measuring);
            self.message(&msg, frame_flags, rules, stats)?;
            rest = rest.get(used..).unwrap_or_default();
        }
        let done = frames.len().saturating_sub(rest.len());
        self.frames = frames;
        self.frames.drain(..done);
        Ok(())
    }

    /// Take the whole websocket messages out of `raw`.
    fn unwrap_messages(&mut self) -> Result<()> {
        if self.phase == Phase::Upgrade {
            let end = self.raw.windows(HEAD_END.len()).position(|w| w == HEAD_END);
            let Some(end) = end else {
                return Ok(());
            };
            if !self.raw.starts_with(b"HTTP/1.1 101 ") {
                self.phase = Phase::Closed(None);
                return Ok(());
            }
            self.raw.drain(..end.saturating_add(HEAD_END.len()));
            self.phase = Phase::Login;
            let mut login = Vec::new();
            encode_login(&mut login, &self.token, "hw-gateway-load");
            self.send(BINARY, &login)?;
        }
        let mut used = 0_usize;
        while let Some((opcode, payload, end)) = message(self.raw.get(used..).unwrap_or_default())?
        {
            match opcode {
                BINARY => self.frames.extend_from_slice(payload),
                PING => {
                    let payload = payload.to_vec();
                    self.send(PONG, &payload)?;
                }
                CLOSE => {
                    let code = payload.first_chunk().map(|code| u16::from_be_bytes(*code));
                    self.phase = Phase::Closed(code);
                }
                other => bail!("the gateway sent a frame of the kind {other}"),
            }
            used = used.saturating_add(end);
        }
        self.raw.drain(..used);
        Ok(())
    }

    /// Send a message. It is small, so it always fits into the empty buffer of the socket.
    fn send(&mut self, opcode: u8, payload: &[u8]) -> Result<()> {
        let bytes = match self.protocol {
            Protocol::Tcp => payload.to_vec(),
            Protocol::Websocket => masked(opcode, payload)?,
        };
        match self.stream.write(&bytes) {
            Ok(count) => ensure!(count == bytes.len(), "a request did not fit"),
            // The next read finds that the connection is gone.
            Err(e) if e.kind() != ErrorKind::WouldBlock => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    fn message(
        &mut self,
        msg: &ServerMsg,
        frame_flags: u8,
        rules: Option<Rules>,
        stats: &mut Stats,
    ) -> Result<()> {
        match msg {
            ServerMsg::LoginAck { ok, .. } => {
                if *ok && self.phase == Phase::Login {
                    self.phase = Phase::Open;
                    let requests = self.plan.requests.clone();
                    self.send(BINARY, &requests)?;
                    self.answered(0);
                }
            }
            ServerMsg::SubAck { .. } => self.answered(1),
            ServerMsg::PathInfo { inst, path } => {
                stats.leaks(usize::from(!self.may_see(path, rules)));
                self.named(*inst, path);
            }
            ServerMsg::KvBatch { inst, pairs, .. } => {
                let is_live = frame_flags & flags::STALE == 0;
                if is_live {
                    self.look_for_leak(*inst, rules, stats);
                }
                self.values(*inst, pairs, is_live, stats);
            }
            ServerMsg::BookSnap {
                inst, bids, asks, ..
            } => {
                self.look_for_leak(*inst, rules, stats);
                let is_crossed = match (bids.first(), asks.first()) {
                    (Some(bid), Some(ask)) => bid.0 >= ask.0,
                    _ => true,
                };
                // Every simulated book has as many bids as offers.
                stats.wrong_book(is_crossed || bids.len() != asks.len());
                if let Some(known) = self.known.get_mut(inst) {
                    known.last.book(bids, asks);
                }
            }
            ServerMsg::Trade { inst, ts_venue, .. } => {
                self.look_for_leak(*inst, rules, stats);
                let delay = now_ns().saturating_sub(*ts_venue);
                stats.trade_delay(delay, self.is_healthy());
            }
            ServerMsg::Status { status, .. } => {
                stats.gap(*status == SourceStatus::Gap && self.is_healthy());
            }
            ServerMsg::BookDelta { inst, .. } => self.look_for_leak(*inst, rules, stats),
            ServerMsg::NameInfo { .. } | ServerMsg::Heartbeat { .. } => {}
        }
        Ok(())
    }

    /// Whether late or missing data is the fault of the gateway and not of this client.
    pub(crate) fn is_healthy(&self) -> bool {
        !matches!(self.plan.kind, Kind::Slow | Kind::Stuck)
    }

    fn named(&mut self, inst: InstrumentId, path: &str) {
        let known = self.known.entry(inst).or_insert_with(|| Known {
            path: path.into(),
            last: Last::default(),
            updated: 0,
        });
        if known.path != path {
            known.path = path.into();
        }
    }

    fn count(&mut self, msg: &ServerMsg, is_measuring: bool) {
        let (inst, one) = match msg {
            ServerMsg::KvBatch { inst, .. } => (inst, Counts::VALUES),
            ServerMsg::BookSnap { inst, .. } | ServerMsg::BookDelta { inst, .. } => {
                (inst, Counts::BOOK)
            }
            ServerMsg::Trade { inst, .. } => (inst, Counts::TRADE),
            ServerMsg::LoginAck { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::PathInfo { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::Status { .. }
            | ServerMsg::Heartbeat { .. } => return,
        };
        if is_measuring && self.known.get(inst).is_some_and(|k| !k.is_private()) {
            self.got = self.got.plus(one);
        }
    }

    /// Note new values, and how late they are.
    fn values(
        &mut self,
        inst: InstrumentId,
        pairs: &[(u16, i64)],
        is_live: bool,
        stats: &mut Stats,
    ) {
        let is_healthy = self.is_healthy();
        let Some(known) = self.known.get_mut(&inst) else {
            return;
        };
        known.last.values(pairs);
        if !is_live {
            return;
        }
        self.has_private = self.has_private || known.is_private();
        let updated = pairs.iter().find(|(key, _)| *key == KEY_UPDATETIME);
        let Some(updated) = updated.and_then(|(_, time)| u64::try_from(*time).ok()) else {
            return;
        };
        let before = std::mem::replace(&mut known.updated, updated);
        // The first values can be old, and a change of the status alone has no time.
        if before != 0 && updated > before {
            stats.value_delay(now_ns(), before, updated, is_healthy);
        }
    }

    /// Whether the last that came of `path` is `end`.
    pub(crate) fn has_last(&self, path: &str, end: &Last, needs_book: bool) -> bool {
        // The hub itself sends books in parts, which nobody puts together here.
        let needs_book = needs_book && self.protocol == Protocol::Websocket;
        let mut known = self.known.values().filter(|known| known.path == path);
        known.any(|k| k.last.same_values(end) && (!needs_book || k.last.same_book(end)))
    }

    /// Whether it asked for private data and never got any.
    pub(crate) fn lacks_private(&self) -> bool {
        self.plan.is_private && !self.has_private
    }

    fn answered(&mut self, more: usize) {
        self.acks = self.acks.saturating_add(more);
        if self.acks >= self.plan.asks.len() && self.ready_at.is_none() {
            self.ready_at = Some(Instant::now());
        }
    }

    /// While rules change, nothing is wrong.
    fn may_see(&self, path: &str, rules: Option<Rules>) -> bool {
        match (self.plan.user, rules) {
            (Some(user), Some(rules)) => users::may_see(user, rules, path),
            (None, _) | (_, None) => true,
        }
    }

    fn look_for_leak(&self, inst: InstrumentId, rules: Option<Rules>, stats: &mut Stats) {
        // What a slow client reads can be from before a change of the rules.
        if self.plan.user.is_none() || !self.is_healthy() {
            return;
        }
        let known = self.known.get(&inst);
        let is_wrong = known.is_none_or(|known| !self.may_see(&known.path, rules));
        stats.leaks(usize::from(is_wrong));
    }
}

/// Connect and send the first words.
fn dial(addr: &str, protocol: Protocol, token: &str) -> Result<(TcpStream, Phase)> {
    let mut stream = StdStream::connect(addr)?;
    stream.set_nodelay(true)?;
    let mut hello = Vec::new();
    let phase = match protocol {
        Protocol::Tcp => {
            encode_login(&mut hello, token, "hw-gateway-load");
            Phase::Login
        }
        Protocol::Websocket => {
            hello.extend_from_slice(HELLO);
            Phase::Upgrade
        }
    };
    stream.write_all(&hello)?;
    stream.set_nonblocking(true)?;
    Ok((TcpStream::from_std(stream), phase))
}

pub(crate) fn now_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| u64::try_from(now.as_nanos()).unwrap_or(u64::MAX))
}

const BINARY: u8 = 2;
const CLOSE: u8 = 8;
const PING: u8 = 9;
const PONG: u8 = 10;
const IS_FINAL: u8 = 0x80;
const IS_MASKED: u8 = 0x80;

/// The first websocket frame of the gateway in `bytes`: its kind, its payload and where it
/// ends. The gateway sends every message in one frame.
fn message(bytes: &[u8]) -> Result<Option<(u8, &[u8], usize)>> {
    let Some((&[first, second], rest)) = bytes.split_first_chunk() else {
        return Ok(None);
    };
    ensure!(
        first & IS_FINAL != 0 && second & IS_MASKED == 0,
        "the gateway sent a frame that is not understood"
    );
    let long = |size: usize| Some((rest.get(..size)?, size));
    let (length, size) = match second {
        126 | 127 => {
            let Some((digits, size)) = long(if second == 126 { 2 } else { 8 }) else {
                return Ok(None);
            };
            let number = digits
                .iter()
                .fold(0_u64, |all, &digit| (all << 8) | u64::from(digit));
            (usize::try_from(number)?, size)
        }
        short => (usize::from(short), 0),
    };
    let end = size.saturating_add(length);
    let payload = rest.get(size..end);
    Ok(payload.map(|payload| (first & 0x0F, payload, end.saturating_add(2))))
}

/// A frame of a client, with a mask of zeros.
fn masked(opcode: u8, payload: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = vec![IS_FINAL | opcode];
    match u8::try_from(payload.len()) {
        Ok(length) if length < 126 => bytes.push(IS_MASKED | length),
        _ => {
            bytes.push(IS_MASKED | 126);
            bytes.extend_from_slice(&u16::try_from(payload.len())?.to_be_bytes());
        }
    }
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_of_every_length_are_read_once_they_are_whole() {
        for length in [0_usize, 5, 125, 126, 65_535, 65_536] {
            let payload = vec![7_u8; length];
            let mut bytes = vec![IS_FINAL | BINARY];
            match length {
                0..=125 => bytes.push(u8::try_from(length).unwrap()),
                126..=65_535 => {
                    bytes.push(126);
                    bytes.extend(u16::try_from(length).unwrap().to_be_bytes());
                }
                _ => {
                    bytes.push(127);
                    bytes.extend(u64::try_from(length).unwrap().to_be_bytes());
                }
            }
            bytes.extend(&payload);
            let whole = bytes.len();
            assert!(message(&bytes[..whole - 1]).unwrap().is_none(), "{length}");
            bytes.push(1);
            let (opcode, found, end) = message(&bytes).unwrap().unwrap();
            assert_eq!((opcode, found, end), (BINARY, payload.as_slice(), whole));
        }
        assert!(message(&[BINARY, 0]).is_err());
    }

    #[test]
    fn requests_are_masked_with_zeros() {
        assert_eq!(masked(PONG, b"a").unwrap(), [0x8A, 0x81, 0, 0, 0, 0, b'a']);
        assert_eq!(masked(BINARY, &[0; 300]).unwrap()[..4], [0x82, 0xFE, 1, 44]);
    }
}
