//! One simulated client: connects, logs in, subscribes and looks at what arrives.

use std::collections::HashMap;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream as StdStream};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context, Result};
use hw_proto::{decode_server_msg, encode_login, peek_frame, ProtoError, ServerMsg};
use hw_types::keys::{KEY_TIME, KEY_UPDATETIME};
use hw_types::{flags, InstrumentId, SourceStatus};
use mio::net::TcpStream;
use mio::{Interest, Registry, Token};
use socket2::{Domain, SockRef, Socket, Type};

use crate::expect::Counts;
use crate::mix::{Kind, Plan};
use crate::stats::Stats;
use crate::truth::{Last, Level};
use crate::users::{self, Rules};

const HELLO: &[u8] = b"GET /v2/stream HTTP/1.1\r\nHost: load\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: highway.v1\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";

/// The code with which the gateway ends a connection after a change of the rules.
const ACCESS_CHANGED: u16 = 4014;

/// The code for a client that takes nothing for a while.
const TOO_SLOW: u16 = 4008;

/// What the system keeps for a slow client. By default it is so much that the client would read
/// old data for seconds, whatever the gateway does. A slow line keeps next to nothing.
pub(crate) const SLOW_BUFFER: usize = 32 * 1024;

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
    /// When the client was told of it.
    named: u64,
    /// The bytes of the last values and of the last book.
    sizes: [usize; 2],
    /// The time of the last book.
    book_updated: u64,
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
    connected_at: Instant,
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
        let (stream, phase) = dial(addr, protocol, &token, plan.kind)?;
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
            connected_at: Instant::now(),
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
    pub(crate) fn come_back(
        &mut self,
        registry: &Registry,
        token: Token,
        rules: Option<Rules>,
    ) -> Result<()> {
        if self.came_back || !is_sent_back(self.phase, rules, !self.raw.is_empty()) {
            return Ok(());
        }
        self.came_back = true;
        (self.stream, self.phase) = dial(&self.addr, self.protocol, &self.token, self.plan.kind)?;
        self.raw.clear();
        self.frames.clear();
        self.known.clear();
        self.connected_at = Instant::now();
        (self.acks, self.ready_at, self.has_private) = (0, None, false);
        Ok(self.register(registry, token)?)
    }

    /// How old the oldest values or book of a client are that asks for everything, apart from
    /// what it may no longer see, in nanoseconds. Private data has no books, and the hub itself
    /// sends them in parts, which nobody puts together here.
    pub(crate) fn age(&self, now: u64, rules: Option<Rules>) -> u64 {
        let shown = self.known.values().filter(|k| self.may_see(&k.path, rules));
        let times = shown.map(|known| {
            let has_book = self.protocol == Protocol::Websocket && !known.is_private();
            let updated = if !has_book {
                known.updated
            } else {
                known.updated.min(known.book_updated)
            };
            updated.max(known.named)
        });
        let oldest = times.min().unwrap_or(now);
        // It may not even know what there is, or have no answer to what it asked for.
        let has_nothing = self.known.is_empty() || self.lacks_private();
        let waited = has_nothing.then(|| self.connected_at.elapsed().as_nanos());
        let waited = u64::try_from(waited.unwrap_or(0)).unwrap_or(u64::MAX);
        waited.max(now.saturating_sub(oldest))
    }

    /// The size of the buffer in which the system keeps what the client has not read.
    pub(crate) fn buffer(&self) -> usize {
        let size = SockRef::from(&self.stream).recv_buffer_size();
        size.unwrap_or(SLOW_BUFFER)
    }

    /// The bytes of all values and books of the client together.
    pub(crate) fn round(&self) -> usize {
        let sizes = self.known.values().flat_map(|known| known.sizes);
        sizes.fold(0, usize::saturating_add)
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
            self.note_size(&msg, used);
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
            ServerMsg::KvBatch {
                inst, seq, pairs, ..
            } => {
                let is_live = frame_flags & flags::STALE == 0;
                if is_live {
                    self.look_for_leak(*inst, rules, stats);
                }
                self.values(*inst, *seq, pairs, is_live, stats);
            }
            ServerMsg::BookSnap {
                inst,
                seq,
                bids,
                asks,
                ..
            } => {
                self.look_for_leak(*inst, rules, stats);
                let is_crossed = match (bids.first(), asks.first()) {
                    (Some(bid), Some(ask)) => bid.0 >= ask.0,
                    _ => true,
                };
                // Every simulated book has as many bids as offers.
                stats.wrong_book(is_crossed || bids.len() != asks.len());
                self.book(*inst, *seq, (bids, asks), stats);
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

    /// Whether the connection ended although this client gave no reason for it.
    pub(crate) fn was_closed_for_nothing(&self) -> bool {
        let is_stuck = self.plan.kind == Kind::Stuck;
        matches!(self.phase, Phase::Closed(code) if !(is_stuck && code == Some(TOO_SLOW)))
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
            named: now_ns(),
            sizes: [0, 0],
            book_updated: 0,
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
        seq: u64,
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
        let is_private = known.is_private();
        self.has_private = self.has_private || is_private;
        let own_time = updated(pairs);
        let time = if is_private {
            // A change has no time of its own, but one with a trade has that of the trade.
            if let Some(time) = own_time.or_else(|| time_in(pairs, KEY_TIME)) {
                stats.hub_clock.note(seq, time);
            }
            stats.hub_clock.time_of(seq)
        } else {
            if let Some(time) = own_time {
                stats.clock.note(seq, time);
            }
            own_time
        };
        let Some(updated) = time else {
            return;
        };
        let before = std::mem::replace(&mut known.updated, updated);
        // The first values can be old, and a change of the status alone has no time.
        if before != 0 && updated > before {
            stats.value_delay(now_ns(), before, updated, is_healthy);
        }
    }

    /// Note a new book, and how late it is.
    fn book(
        &mut self,
        inst: InstrumentId,
        seq: u64,
        (bids, asks): (&[Level], &[Level]),
        stats: &mut Stats,
    ) {
        let is_healthy = self.is_healthy();
        let Some(known) = self.known.get_mut(&inst) else {
            return;
        };
        known.last.book(bids, asks);
        let Some(updated) = stats.clock.time_of(seq) else {
            return;
        };
        let before = std::mem::replace(&mut known.book_updated, updated);
        if before != 0 && updated > before {
            stats.book_delay(now_ns(), before, updated, is_healthy);
        }
    }

    fn note_size(&mut self, msg: &ServerMsg, bytes: usize) {
        let (inst, is_book) = match msg {
            ServerMsg::KvBatch { inst, .. } => (inst, false),
            ServerMsg::BookSnap { inst, .. } => (inst, true),
            ServerMsg::BookDelta { .. }
            | ServerMsg::Trade { .. }
            | ServerMsg::LoginAck { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::PathInfo { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::Status { .. }
            | ServerMsg::Heartbeat { .. } => return,
        };
        if let Some(known) = self.known.get_mut(inst) {
            let [values, book] = &mut known.sizes;
            *(if is_book { book } else { values }) = bytes;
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

/// Whether the gateway ended a connection because the rules changed. It says so, unless it was
/// in the middle of a message, whose rest may hold what is hidden now.
fn is_sent_back(phase: Phase, rules: Option<Rules>, is_in_message: bool) -> bool {
    match phase {
        Phase::Closed(Some(code)) => code == ACCESS_CHANGED,
        Phase::Closed(None) => is_in_message && rules != Some(Rules::First),
        Phase::Upgrade | Phase::Login | Phase::Open => false,
    }
}

/// The time of values.
fn updated(pairs: &[(u16, i64)]) -> Option<u64> {
    time_in(pairs, KEY_UPDATETIME)
}

fn time_in(pairs: &[(u16, i64)], key: u16) -> Option<u64> {
    let found = pairs.iter().find(|(of, _)| *of == key);
    found.and_then(|(_, time)| u64::try_from(*time).ok())
}

/// Connect and send the first words.
fn dial(addr: &str, protocol: Protocol, token: &str, kind: Kind) -> Result<(TcpStream, Phase)> {
    let mut stream = if kind == Kind::Slow {
        let addr: SocketAddr = addr.parse().context("an address with a port")?;
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None)?;
        // Only before connecting it also limits what the other side may send.
        socket.set_recv_buffer_size(SLOW_BUFFER)?;
        socket.connect(&addr.into())?;
        socket.into()
    } else {
        StdStream::connect(addr)?
    };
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
    fn private_records_do_not_tell_the_time_of_public_books() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let size = crate::Size {
            instruments: 1,
            users: 1,
            private: 1,
        };
        let plan = Plan::new(1, crate::mix::Mix::Live, size, Some(0));
        let mut session = Session::connect(&addr, Protocol::Tcp, String::new(), plan).unwrap();
        let mut stats = Stats::new(20);
        session.named(1, "SIM.B0.S00000");
        session.named(2, "PRIV.L0.ACC.POS_0");
        let at = |millis: i64| [(KEY_UPDATETIME, millis * 1_000_000)];
        session.values(1, 10, &at(1), true, &mut stats);
        // The hub is far ahead with its numbers.
        session.values(2, 900, &at(2), true, &mut stats);
        session.values(1, 11, &at(3), true, &mut stats);
        assert_eq!(stats.clock.time_of(11), Some(3_000_000));
    }

    /// A fault in an earlier version: such changes counted as if nothing had come.
    #[test]
    fn a_private_change_without_a_time_is_as_old_as_the_trade_before_it() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let size = crate::Size {
            instruments: 1,
            users: 1,
            private: 1,
        };
        let session = |number| {
            let plan = Plan::new(number, crate::mix::Mix::Normal, size, Some(0));
            let protocol = Protocol::Websocket;
            let mut session = Session::connect(&addr, protocol, String::new(), plan).unwrap();
            session.named(2, "PRIV.L0.ACC.POS_0");
            session
        };
        let (mut slow, mut healthy) = (session(0), session(1));
        assert!(!slow.is_healthy() && healthy.is_healthy());
        let mut stats = Stats::new(20);
        let at = |time| [(KEY_TIME, time)];
        let change = [(hw_types::keys::KEY_LAST, 5)];
        healthy.values(2, 900, &at(5_000_000), true, &mut stats);
        healthy.values(2, 910, &change, true, &mut stats);
        assert_eq!(healthy.known[&2].updated, 5_000_000);
        healthy.values(2, 920, &at(9_000_000), true, &mut stats);
        slow.values(2, 919, &change, true, &mut stats);
        assert_eq!(slow.known[&2].updated, 5_000_000);
        slow.values(2, 921, &change, true, &mut stats);
        assert_eq!(slow.known[&2].updated, 9_000_000);
    }

    #[test]
    fn missing_books_and_private_data_make_a_client_old() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let size = crate::Size {
            instruments: 1,
            users: 1,
            private: 1,
        };
        let plan = Plan::new(0, crate::mix::Mix::Normal, size, Some(0));
        assert_eq!((plan.kind, plan.is_private), (Kind::Slow, true));
        let protocol = Protocol::Websocket;
        let mut session = Session::connect(&addr, protocol, String::new(), plan).unwrap();
        session.named(1, "SIM.B0.S00000");
        session.named(2, "PRIV.L0.ACC.POS_0");
        let now = now_ns() + 60_000_000_000;
        let mut set = |inst, updated, book_updated| {
            let known = session.known.get_mut(&inst).unwrap();
            (known.updated, known.book_updated) = (updated, book_updated);
            session.age(now, None) / 1_000_000_000
        };
        set(1, now, now);
        assert_eq!(set(2, now, 0), 0);
        assert_eq!(set(1, now, 0), 60, "no book since it was named");
        set(1, now, now);
        assert_eq!(set(2, 0, 0), 60, "no private value since it was named");
        // Not even a name.
        session.known.remove(&2);
        assert_eq!(session.age(now, None) / 1_000_000_000, 0);
        let long_ago = Instant::now().checked_sub(std::time::Duration::from_secs(9));
        session.connected_at = long_ago.unwrap();
        assert_eq!(session.age(now, None) / 1_000_000_000, 9);
        session.has_private = true;
        assert_eq!(session.age(now, None), 0);
        session.known.clear();
        assert_eq!(
            session.age(now, None) / 1_000_000_000,
            9,
            "it knows nothing"
        );
    }

    #[test]
    fn only_a_change_of_the_rules_excuses_a_closed_connection() {
        let (first, second) = (Some(Rules::First), Some(Rules::Second));
        let told = Phase::Closed(Some(ACCESS_CHANGED));
        assert!(is_sent_back(told, second, false));
        // While the rules change, and later, because a slow client learns of it late.
        for rules in [None, second] {
            assert!(is_sent_back(Phase::Closed(None), rules, true));
            assert!(!is_sent_back(Phase::Closed(None), rules, false));
            assert!(!is_sent_back(Phase::Closed(Some(TOO_SLOW)), rules, true));
            assert!(!is_sent_back(Phase::Open, rules, true));
        }
        assert!(!is_sent_back(Phase::Closed(None), first, true));
    }

    #[test]
    fn requests_are_masked_with_zeros() {
        assert_eq!(masked(PONG, b"a").unwrap(), [0x8A, 0x81, 0, 0, 0, 0, b'a']);
        assert_eq!(masked(BINARY, &[0; 300]).unwrap()[..4], [0x82, 0xFE, 1, 44]);
    }
}
