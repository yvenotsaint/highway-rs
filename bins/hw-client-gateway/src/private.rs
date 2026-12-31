//! Private data: each client that asks for it gets a connection of its own to the hub, with its
//! own token.
//!
//! The hub decides what the token may see. The frames are passed on as they are and never touch
//! the store, so that data of one client cannot reach another one. With an access file its rules
//! hold too: both have to allow a path. Whatever goes wrong here ends the client's connection,
//! so what a client has is never silently out of date.

use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_access::View;
use hw_proto::{
    decode_hub_info, decode_server_msg, encode_heartbeat, encode_login, encode_sub_ack,
    encode_unsubscribe, peek_frame, ProtoError, ServerMsg,
};
use hw_types::{InstrumentId, SourceStatus};
use mio::net::TcpStream;
use mio::{Interest, Registry, Token};
use socket2::SockRef;
use thiserror::Error;

use crate::quota::PrivatePlace;
use crate::store::is_protected;
use crate::subs::{SubsError, MAX_INSTRUMENTS, MAX_REQUESTS};
use crate::wire::{CloseReason, Output};

/// Bytes that one read takes at least and at most.
const MIN_READ: usize = 2 * 1024;
const MAX_READ: usize = 16 * 1024;
/// Reads in one pass, so that one client cannot hold up the others.
const MAX_READS: usize = 8;

/// What the system keeps of a connection to the hub that is not read. It would keep megabytes, and
/// a slow client would get ever older data.
const HUB_BUFFER: usize = 16 * 1024;

/// After this long without a message, the hub is asked for a sign of life.
const QUIET: Duration = Duration::from_secs(1);

/// After this long without a message, the connection counts as dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(5);

/// Marks the events of a connection to the hub. The rest is the number of its client.
const MARK: usize = 1 << (usize::BITS - 1);

/// The client whose connection to the hub has this number, if it is one.
pub(crate) fn client_of(token: usize) -> Option<usize> {
    (token & MARK != 0).then_some(token & !MARK)
}

/// Where the hub is, and which of its runs the store belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HubRun {
    pub(crate) address: SocketAddr,
    pub(crate) id: u64,
}

#[derive(Debug, Error)]
pub(crate) enum PrivateError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("cannot understand the hub: {0}")]
    Proto(#[from] ProtoError),
    #[error("the hub closed the connection; it may be full, see `max_sessions`")]
    Closed,
    #[error("no message for {} seconds", SILENCE_LIMIT.as_secs())]
    Silent,
    #[error("the hub does not accept the token")]
    Refused,
    #[error("the hub is not connected")]
    NoHub,
    #[error("the hub was restarted")]
    OtherRun,
    #[error("too many private instruments")]
    TooManyInstruments,
}

impl PrivateError {
    /// What the client hears.
    pub(crate) fn reason(&self) -> CloseReason {
        match self {
            // Also if the hub refuses the token: it may not have read a new access file yet,
            // and if the token is gone for good, the next login says so.
            Self::Io(_)
            | Self::Proto(_)
            | Self::Closed
            | Self::Silent
            | Self::Refused
            | Self::NoHub => CloseReason::HubUnavailable,
            Self::OtherRun => CloseReason::HubRestarted,
            Self::TooManyInstruments => CloseReason::TooManyInstruments,
        }
    }
}

type Paths = HashMap<InstrumentId, String, RandomState>;

/// An answer of the hub to a `Subscribe`. It counts what the token may see at the hub, which can
/// be more than what the client may see here. So it waits until the hub has named as many
/// instruments, which it does right behind the answer, and then has the number of those shown.
struct Answer {
    id: u32,
    seq: u64,
    /// Those that the hub has still to name.
    left: u32,
    shown: u32,
    /// The frames for the client that came meanwhile.
    frames: Vec<u8>,
}

/// What new rules mean for the private instruments of a client.
#[derive(Default)]
pub(crate) struct NewRules {
    /// Those it may no longer see.
    pub(crate) hidden: Vec<InstrumentId>,
    /// Whether it may see one whose frames were dropped until now.
    pub(crate) has_missed: bool,
}

/// The connection to the hub of one client.
pub(crate) struct Private {
    /// `None` until the server has connected it.
    stream: Option<TcpStream>,
    /// Counts the connection, as long as it lasts.
    place: Option<PrivatePlace>,
    run: Option<u64>,
    /// Requests that wait to be sent. The limits for clients keep it small.
    to_hub: Vec<u8>,
    /// At most one incomplete frame between two reads, whose size the protocol limits.
    input: Vec<u8>,
    /// The hub has accepted the token.
    is_open: bool,
    readable: bool,
    // INVARIANT: `shown` and `hidden` have only what the hub named and what is private, and
    // nothing is in both.
    /// What the client may see. At most `MAX_INSTRUMENTS`.
    shown: Paths,
    /// What the hub allows and the access file here does not. Beyond `MAX_INSTRUMENTS` only
    /// `has_more_hidden` tells of it.
    hidden: Paths,
    has_more_hidden: bool,
    /// The answer that waits, if one does.
    answer: Option<Answer>,
    /// The ids of the subscriptions and the length of their patterns. At most `MAX_REQUESTS`.
    requests: Vec<(u32, usize)>,
    /// The last sequence number of the hub.
    pub(crate) seq: u64,
    last_message: Instant,
    last_ping: Instant,
}

impl Private {
    pub(crate) fn new(token: &str, now: Instant) -> Self {
        let mut to_hub = Vec::new();
        encode_login(&mut to_hub, token, "hw-client-gateway client");
        Self {
            stream: None,
            place: None,
            run: None,
            to_hub,
            input: Vec::new(),
            is_open: false,
            readable: false,
            shown: HashMap::with_hasher(RandomState::new()),
            hidden: HashMap::with_hasher(RandomState::new()),
            has_more_hidden: false,
            answer: None,
            requests: Vec::new(),
            seq: 0,
            last_message: now,
            last_ping: now,
        }
    }

    /// Begin to connect, without waiting for it.
    pub(crate) fn connect(
        &mut self,
        hub: Option<HubRun>,
        place: PrivatePlace,
        registry: &Registry,
        client: usize,
    ) -> Result<(), PrivateError> {
        let hub = hub.ok_or(PrivateError::NoHub)?;
        let mut stream = TcpStream::connect(hub.address)?;
        SockRef::from(&stream).set_recv_buffer_size(HUB_BUFFER)?;
        let interest = Interest::READABLE | Interest::WRITABLE;
        registry.register(&mut stream, Token(client | MARK), interest)?;
        self.stream = Some(stream);
        self.place = Some(place);
        self.run = Some(hub.id);
        Ok(())
    }

    /// Something happened at the connection.
    pub(crate) fn wake(&mut self) {
        self.readable = true;
    }

    /// Ask the hub for more. `encode` writes the `Subscribe` with this id.
    pub(crate) fn subscribe(
        &mut self,
        id: u32,
        pattern_bytes: usize,
        encode: impl FnOnce(&mut Vec<u8>),
    ) -> Result<(), SubsError> {
        if self.requests.len() >= MAX_REQUESTS {
            return Err(SubsError::TooManyRequests);
        }
        self.requests.push((id, pattern_bytes));
        encode(&mut self.to_hub);
        Ok(())
    }

    /// The length of all patterns.
    pub(crate) fn pattern_bytes(&self) -> usize {
        let lengths = self.requests.iter().map(|(_, length)| *length);
        lengths.fold(0, usize::saturating_add)
    }

    pub(crate) fn unsubscribe(&mut self, id: u32) {
        let before = self.requests.len();
        self.requests.retain(|(request, _)| *request != id);
        if self.requests.len() < before {
            encode_unsubscribe(&mut self.to_hub, id);
        }
    }

    /// Compare what the hub has named with `view`, the new rules of the client.
    pub(crate) fn apply(&mut self, view: &View) -> NewRules {
        let has_missed = self.has_more_hidden
            // It was counted by the old rules.
            || self.answer.is_some()
            || self.hidden.values().any(|path| view.shows(path));
        let lost = self.shown.extract_if(|_, path| !view.shows(path));
        let lost: Vec<_> = lost.collect();
        let mut hidden: Vec<_> = lost.iter().map(|(inst, _)| *inst).collect();
        hidden.sort_unstable();
        self.hidden.extend(lost);
        NewRules { hidden, has_missed }
    }

    /// Send the requests and pass on what the hub sent. Once `room` bytes wait in `output`, the
    /// hub is not read, which then keeps only the latest values. `view` has the rules of the
    /// client, if there is an access file.
    pub(crate) fn serve(
        &mut self,
        output: &mut Output,
        room: usize,
        view: Option<&View>,
        now: Instant,
    ) -> Result<(), PrivateError> {
        self.send()?;
        let mut chunk = [0_u8; MAX_READ];
        for _ in 0..MAX_READS {
            let Some(stream) = self.stream.as_mut().filter(|_| self.readable) else {
                break;
            };
            let left = room.saturating_sub(output.pending());
            if left == 0 {
                // The silence is that of this side.
                self.last_message = now;
                return Ok(());
            }
            // Whole chunks would take more than the turn allows, and very small ones many calls.
            let most = left.clamp(MIN_READ, chunk.len());
            let part = chunk.get_mut(..most).unwrap_or_default();
            match stream.read(part) {
                Ok(0) => return Err(PrivateError::Closed),
                Ok(count) => {
                    self.last_message = now;
                    let read = chunk.get(..count).unwrap_or(&chunk);
                    self.input.extend_from_slice(read);
                    self.pass_on(output, view)?;
                }
                Err(e) if is_not_ready(&e) => self.readable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        self.check_life(now)
    }

    #[cfg(test)]
    pub(crate) fn set_buffer(&self, bytes: usize) {
        let stream = self.stream.as_ref().unwrap();
        let socket = socket2::SockRef::from(stream);
        socket.set_recv_buffer_size(bytes).unwrap();
    }

    /// Bytes that wait to be read, up to the length of `chunk`.
    #[cfg(test)]
    pub(crate) fn waiting(&self, chunk: &mut [u8]) -> usize {
        let stream = self.stream.as_ref().unwrap();
        stream.peek(chunk).unwrap_or(0)
    }

    fn check_life(&mut self, now: Instant) -> Result<(), PrivateError> {
        let since = |then: Instant| now.saturating_duration_since(then);
        if since(self.last_message) >= SILENCE_LIMIT {
            return Err(PrivateError::Silent);
        }
        if self.is_open && since(self.last_message) >= QUIET && since(self.last_ping) >= QUIET {
            self.last_ping = now;
            encode_heartbeat(&mut self.to_hub, 0);
        }
        Ok(())
    }

    fn send(&mut self) -> Result<(), PrivateError> {
        let Some(stream) = &mut self.stream else {
            return Ok(());
        };
        while !self.to_hub.is_empty() {
            match stream.write(&self.to_hub) {
                Ok(0) => return Err(PrivateError::Closed),
                Ok(count) => {
                    self.to_hub.drain(..count);
                }
                // Tried again in every tick.
                Err(e) if is_not_ready(&e) => return Ok(()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Pass on the whole frames in `input`.
    fn pass_on(&mut self, output: &mut Output, view: Option<&View>) -> Result<(), PrivateError> {
        let input = std::mem::take(&mut self.input);
        let mut rest = input.as_slice();
        loop {
            let (used, _, _, payload) = match peek_frame(rest) {
                Err(ProtoError::Incomplete) => break,
                frame => frame?,
            };
            let (_, msg) = decode_server_msg(rest)?;
            let (frame, more) = rest.split_at_checked(used).unwrap_or((rest, &[]));
            let is_for_client = self.is_for_client(&msg, payload, view)?;
            let waiting = self.answer.as_mut().map(|answer| &mut answer.frames);
            if is_for_client {
                waiting
                    .unwrap_or(&mut output.batch)
                    .extend_from_slice(frame);
            }
            self.count(&msg, is_for_client);
            self.give_answer(output);
            rest = more;
        }
        let done = input.len().saturating_sub(rest.len());
        self.input = input;
        self.input.drain(..done);
        Ok(())
    }

    /// Whether the client gets this frame. Only frames of instruments that the hub has named
    /// with a private path, and that the client may see, do.
    fn is_for_client(
        &mut self,
        msg: &ServerMsg,
        payload: &[u8],
        view: Option<&View>,
    ) -> Result<bool, PrivateError> {
        if !self.is_open && !matches!(msg, ServerMsg::LoginAck { .. }) {
            return Ok(false);
        }
        match msg {
            ServerMsg::LoginAck { ok, .. } => {
                // Without rules here, only the hub's list of tokens stands between a client and
                // all private data: an open hub accepts every token.
                let is_checked = |known| *ok && (view.is_some() || known);
                let hub = decode_hub_info(payload).filter(|hub| is_checked(hub.known_token));
                let hub = hub.ok_or(PrivateError::Refused)?;
                // The numbers of instruments would not fit those of the public data.
                if Some(hub.run_id) != self.run {
                    return Err(PrivateError::OtherRun);
                }
                self.is_open = true;
                Ok(false)
            }
            ServerMsg::PathInfo { inst, path } => self.name(*inst, path, view),
            ServerMsg::KvBatch { inst, seq, .. }
            | ServerMsg::BookSnap { inst, seq, .. }
            | ServerMsg::BookDelta { inst, seq, .. }
            | ServerMsg::Trade { inst, seq, .. } => {
                self.seq = self.seq.max(*seq);
                Ok(self.is_shown(*inst))
            }
            // The others about a whole source come with the public data.
            ServerMsg::Status {
                inst: 0, status, ..
            } => Ok(*status == SourceStatus::Gap),
            ServerMsg::Status { inst, .. } | ServerMsg::NameInfo { inst, .. } => {
                Ok(self.is_shown(*inst))
            }
            // The client gets one of its own.
            ServerMsg::SubAck { .. } | ServerMsg::Heartbeat { .. } => Ok(false),
        }
    }

    /// Follow what the hub names behind its answer.
    fn count(&mut self, msg: &ServerMsg, is_for_client: bool) {
        if let (
            true,
            &ServerMsg::SubAck {
                req_id,
                resolved_count,
                snapshot_seq,
            },
        ) = (self.is_open, msg)
        {
            self.answer = Some(Answer {
                id: req_id,
                seq: snapshot_seq,
                left: resolved_count,
                shown: 0,
                frames: Vec::new(),
            });
        } else if let (ServerMsg::PathInfo { .. }, Some(answer)) = (msg, &mut self.answer) {
            answer.left = answer.left.saturating_sub(1);
            answer.shown = answer.shown.saturating_add(u32::from(is_for_client));
        } else {
            // It does not change the count.
        }
    }

    /// Give the client the answer, once it is complete, and what waits behind it.
    fn give_answer(&mut self, output: &mut Output) {
        if let Some(answer) = self.answer.take_if(|answer| answer.left == 0) {
            encode_sub_ack(&mut output.batch, answer.id, answer.shown, answer.seq);
            output.batch.extend_from_slice(&answer.frames);
        }
    }

    fn is_shown(&self, inst: InstrumentId) -> bool {
        self.shown.contains_key(&inst)
    }

    fn name(
        &mut self,
        inst: InstrumentId,
        path: &str,
        view: Option<&View>,
    ) -> Result<bool, PrivateError> {
        if !is_protected(path) {
            return Ok(false);
        }
        let is_shown = view.is_none_or(|view| view.shows(path));
        let paths = if is_shown {
            &mut self.shown
        } else {
            &mut self.hidden
        };
        if paths.len() < MAX_INSTRUMENTS || paths.contains_key(&inst) {
            paths.insert(inst, path.to_string());
        } else if is_shown {
            return Err(PrivateError::TooManyInstruments);
        } else {
            self.has_more_hidden = true;
        }
        Ok(is_shown)
    }
}

/// Nothing to read or no room to write now, or still connecting.
fn is_not_ready(error: &io::Error) -> bool {
    let kind = error.kind();
    kind == io::ErrorKind::WouldBlock || kind == io::ErrorKind::NotConnected
}
