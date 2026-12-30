//! One websocket client: its state, its requests and its output.

use std::io::{self, Read};
use std::net::{IpAddr, Shutdown};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_access::{Identity, TokenHash};
use hw_proto::{
    decode_client_msg, encode_heartbeat, encode_kv_batch, encode_login_ack, encode_path_info,
    encode_status, encode_sub_ack, encode_subscribe_classes, encode_trade, ClientMsg,
};
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::{flags, InstrumentId, SourceId, SourceStatus, TradePayload};
use log::warn;
use mio::net::TcpStream;
use mio::Registry;

use crate::frames::Frames;
use crate::private::{HubRun, NewRules, Private, PrivateError};
use crate::quota::{Owner, PrivatePlace};
use crate::server::Settings;
use crate::store::{is_protected, Store};
use crate::subs::{
    Request, Sent, SubsError, Subscriptions, Wanted, MAX_PATTERNS_BYTES, MAX_PATTERN_BYTES,
};
use crate::wire::{
    handshake, CloseReason, Decoder, Input, Output, Refusal, RequestLimit, MAX_HEAD_BYTES,
};

/// From connecting to the end of the handshake, and from there to an accepted login.
const PHASE_TIMEOUT: Duration = Duration::from_secs(5);

/// A client that is told to go has this long to take its last output.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

const PING_INTERVAL: Duration = Duration::from_secs(20);
const SILENCE_LIMIT: Duration = Duration::from_secs(60);

/// A client that takes none of its waiting output for this long is closed.
const STUCK_LIMIT: Duration = Duration::from_secs(10);

/// While more output than this waits, values and books are held back; only the latest are sent
/// later.
pub(crate) const SOFT_LIMIT: usize = 256 * 1024;

/// While more output than this waits, trades are lost and requests are left unread.
pub(crate) const HARD_LIMIT: usize = 1024 * 1024;

/// Reads in one pass, so that a fast sender cannot hold up the others. In tests less than the
/// system takes from a sender at once, so that nothing announces the rest.
const MAX_READS: usize = if cfg!(test) { 2 } else { 8 };

/// Bytes of a token, which is kept while the client is connected.
const MAX_TOKEN_BYTES: usize = 4 * 1024;

/// A wildcard is compared with every instrument there is.
const WILDCARD_COST: u32 = 50;
const UNSUBSCRIBE_COST: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Handshake,
    /// Nobody has logged in yet.
    Login,
    /// The hub is being asked about the token.
    Checking,
    Open,
    Closing,
}

/// What the server has to do for a client.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Check this token.
    Check(String),
    /// These instruments are new for the client.
    Index(Vec<InstrumentId>),
    /// The client wants these no longer.
    Unindex(Vec<InstrumentId>),
    /// Connect the client to the hub for its private data.
    Connect,
}

/// What a request can use.
pub(crate) struct Context<'a> {
    pub(crate) store: &'a Store,
    pub(crate) settings: &'a Settings,
    pub(crate) now: Instant,
}

/// A `Subscribe` as the client sent it.
struct Ask<'a> {
    id: u32,
    throttle_ms: u32,
    keys: u128,
    classes: u8,
    pattern: &'a str,
}

/// Where the output of clients comes from.
pub(crate) struct Source<'a> {
    pub(crate) store: &'a Store,
    pub(crate) frames: &'a mut Frames,
}

/// Who a client is under the access file. The token itself is not kept.
pub(crate) struct Login {
    pub(crate) identity: Identity,
    pub(crate) token: TokenHash,
}

pub(crate) struct Client {
    pub(crate) stream: TcpStream,
    pub(crate) peer: IpAddr,
    id: u32,
    phase: Phase,
    /// Set with an access file, once the login is accepted. Without it everything is shown.
    pub(crate) login: Option<Login>,
    /// The token, only if it is still needed at the hub: for private data, or to check it
    /// again. Never logged.
    token: Option<String>,
    /// The connection to the hub for private data, once the client has asked for some.
    private: Option<Private>,
    /// When the hub is asked about the token again, if it decides about logins.
    pub(crate) next_check: Option<Instant>,
    /// The connection is to be dropped: nothing can follow what is written.
    is_cut: bool,
    /// When the current phase started.
    since: Instant,
    /// Input may be waiting that no event will announce again.
    pub(crate) readable: bool,
    /// At most one message and one read, whose sizes are limited.
    input: Vec<u8>,
    decoder: Decoder,
    pub(crate) output: Output,
    pub(crate) subs: Subscriptions,
    /// Instruments with trades that found no room. The client is told when there is some.
    lost: HashMap<InstrumentId, u16, RandomState>,
    /// The bytes of values and books that come before the next trade. Without it, trades that
    /// alone are too many would leave no room for anything else, for ever.
    before_trades: usize,
    /// Trades of any instrument may be missing, and there was no room to say so.
    untold_gap: bool,
    /// The last status that found no room, by instrument and source, with its place among them.
    untold: HashMap<(InstrumentId, u16), (u64, SourceStatus), RandomState>,
    untold_count: u64,
    limit: RequestLimit,
    last_input: Instant,
    last_ping: Instant,
    last_progress: Instant,
    /// Why the gateway closes the connection.
    closed_for: Option<CloseReason>,
    /// All output is written, and the client knows that no more comes.
    is_shut: bool,
}

impl Client {
    pub(crate) fn new(id: u32, stream: TcpStream, peer: IpAddr, now: Instant) -> Self {
        Self {
            stream,
            peer,
            id,
            phase: Phase::Handshake,
            login: None,
            token: None,
            private: None,
            next_check: None,
            is_cut: false,
            since: now,
            readable: true,
            input: Vec::new(),
            decoder: Decoder::default(),
            output: Output::default(),
            subs: Subscriptions::default(),
            lost: HashMap::with_hasher(RandomState::new()),
            before_trades: 0,
            untold_gap: false,
            untold: HashMap::with_hasher(RandomState::new()),
            untold_count: 0,
            limit: RequestLimit::new(now),
            last_input: now,
            last_ping: now,
            last_progress: now,
            closed_for: None,
            is_shut: false,
        }
    }

    /// Why the gateway closed the connection, if the client did not do so.
    pub(crate) fn closed_for(&self) -> Option<CloseReason> {
        self.closed_for
            .filter(|&reason| reason != CloseReason::Normal)
    }

    pub(crate) fn is_open(&self) -> bool {
        self.phase == Phase::Open
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.phase == Phase::Closing
    }

    /// The name in the access file, if the client has one.
    pub(crate) fn user(&self) -> Option<&str> {
        self.login.as_ref()?.identity.user.as_deref()
    }

    /// Keep the token for later questions to the hub.
    pub(crate) fn keep_token(&mut self, token: String) {
        self.token = Some(token);
    }

    /// The token, if it is due to be checked again.
    pub(crate) fn token_to_check(&self, now: Instant) -> Option<&str> {
        let is_due = self.is_open() && self.next_check.is_some_and(|at| at <= now);
        self.token.as_deref().filter(|_| is_due)
    }

    pub(crate) fn has_private(&self) -> bool {
        self.private.is_some()
    }

    /// Whom a connection for private data counts for.
    pub(crate) fn owner(&self) -> Owner {
        match (&self.login, &self.token) {
            (Some(login), _) => match &login.identity.user {
                Some(user) => Owner::User(Arc::clone(user)),
                None => Owner::Token(login.token.clone()),
            },
            (None, token) => Owner::Token(TokenHash::of(token.as_deref().unwrap_or_default())),
        }
    }

    /// Whether the client may learn of `path`.
    fn shows(&self, path: &str) -> bool {
        let login = self.login.as_ref();
        login.is_none_or(|login| login.identity.view.shows(path))
    }

    /// Write what is queued now. `false` if some of it stays.
    pub(crate) fn flush_all(&mut self) -> bool {
        self.output.seal();
        // A failed write leaves output waiting, and the next flush reports the error.
        self.output.write_to(&mut self.stream).is_ok() && self.output.pending() == 0
    }

    /// End the connection without sending what waits.
    pub(crate) fn cut(&mut self, reason: CloseReason, now: Instant) {
        if self.output.drop_unsent() {
            self.output.close(reason);
        } else {
            self.is_cut = true;
        }
        self.closed_for = Some(reason);
        self.enter(Phase::Closing, now);
    }

    /// End the connection of a client that may not have its data any more. It hears why, if
    /// nothing else waits for it.
    pub(crate) fn expel(&mut self, reason: CloseReason, now: Instant) {
        if self.flush_all() {
            self.close(reason, now);
        } else {
            self.cut(reason, now);
        }
    }

    /// Stop serving the instruments that the client may no longer see. Returns them.
    pub(crate) fn hide_instruments(&mut self) -> Vec<(InstrumentId, Wanted)> {
        let Some(login) = &self.login else {
            return Vec::new();
        };
        let view = &login.identity.view;
        let hidden = self.subs.hide(|path| view.shows(path));
        self.forget_unwanted();
        hidden
    }

    /// Apply the new rules to the private instruments. What the client may no longer see does
    /// not reach it from now on.
    pub(crate) fn apply_to_private(&mut self) -> NewRules {
        let (Some(private), Some(login)) = (&mut self.private, &self.login) else {
            return NewRules::default();
        };
        private.apply(&login.identity.view)
    }

    /// The last word about private instruments that the client loses.
    pub(crate) fn tell_private_hidden(&mut self, instruments: &[InstrumentId]) {
        let seq = self.private.as_ref().map_or(0, |private| private.seq);
        for &inst in instruments {
            self.tell_hidden(inst, true, seq);
        }
    }

    /// The last word about an instrument that the client loses: without it, its last values
    /// would look live.
    pub(crate) fn tell_hidden(&mut self, inst: InstrumentId, wants_status: bool, seq: u64) {
        let stale = SourceStatus::Stale;
        if wants_status {
            let value = [(KEY_SRC_STATUS, i64::from(stale.as_u8()))];
            encode_kv_batch(&mut self.output.batch, inst, seq, flags::STALE, &value);
        }
        let source = SourceId::System.as_u16();
        encode_status(&mut self.output.batch, source, inst, stale);
    }

    fn enter(&mut self, phase: Phase, now: Instant) {
        self.phase = phase;
        self.since = now;
        if phase == Phase::Closing {
            self.private = None;
            self.token = None;
            self.next_check = None;
        }
    }

    /// Say why and end the connection once that is sent. Before the handshake there is no way
    /// to say it.
    pub(crate) fn close(&mut self, reason: CloseReason, now: Instant) {
        match self.phase {
            Phase::Closing => return,
            Phase::Handshake => {}
            Phase::Login | Phase::Checking | Phase::Open => self.output.close(reason),
        }
        self.closed_for = Some(reason);
        self.enter(Phase::Closing, now);
    }

    /// Read and handle what the client sent. An error means the connection is gone.
    ///
    /// Input is left in the socket while the client does not take its output.
    pub(crate) fn serve(&mut self, cx: &Context<'_>, actions: &mut Vec<Action>) -> io::Result<()> {
        let mut chunk = [0_u8; 16 * 1024];
        for _ in 0..MAX_READS {
            if !self.readable || self.output.pending() >= HARD_LIMIT {
                return Ok(());
            }
            match self.stream.read(&mut chunk) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                // What a client still sends after a close is dropped.
                Ok(_) if self.is_closing() => {}
                Ok(count) => {
                    self.last_input = cx.now;
                    let read = chunk.get(..count).unwrap_or(&chunk);
                    self.input.extend_from_slice(read);
                    self.handle_input(cx, actions);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.readable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn handle_input(&mut self, cx: &Context<'_>, actions: &mut Vec<Action>) {
        if self.phase == Phase::Handshake {
            self.shake_hands(cx, actions);
        }
        while !matches!(self.phase, Phase::Handshake | Phase::Closing) {
            let input = match self.decoder.next(&mut self.input) {
                Ok(Some(input)) => input,
                Ok(None) => return,
                Err(reason) => return self.close(reason, cx.now),
            };
            let handled = match input {
                Input::Message(message) => self.handle_message(&message, cx, actions),
                Input::Ping(payload) => self.charge(1, cx.now).map(|()| self.output.pong(&payload)),
                Input::Pong => Ok(()),
                Input::Close => Err(CloseReason::Normal),
            };
            if let Err(reason) = handled {
                return self.close(reason, cx.now);
            }
        }
    }

    fn shake_hands(&mut self, cx: &Context<'_>, actions: &mut Vec<Action>) {
        match handshake(&self.input, &cx.settings.origins) {
            Ok(None) => debug_assert!(self.input.len() < MAX_HEAD_BYTES, "refused as too large"),
            Ok(Some(done)) => {
                self.input.drain(..done.used);
                self.output.text(&done.response);
                self.enter(Phase::Login, cx.now);
                if let Some(token) = done.token {
                    if let Err(reason) = self.check(token, cx.now, actions) {
                        self.close(reason, cx.now);
                    }
                }
            }
            Err(refusal) => {
                // Browsers do not tell a page why, so this is the only hint.
                if let Refusal::Origin(origin) = &refusal {
                    let peer = self.peer;
                    warn!("refused a page of {origin} from {peer}: not in --allow-origin");
                }
                self.output.text(&refusal.response());
                self.enter(Phase::Closing, cx.now);
            }
        }
    }

    fn check(
        &mut self,
        token: String,
        now: Instant,
        actions: &mut Vec<Action>,
    ) -> Result<(), CloseReason> {
        if token.len() > MAX_TOKEN_BYTES {
            return Err(CloseReason::TooLong);
        }
        self.enter(Phase::Checking, now);
        actions.push(Action::Check(token));
        Ok(())
    }

    fn charge(&mut self, cost: u32, now: Instant) -> Result<(), CloseReason> {
        let is_within = self.limit.take(cost, now);
        is_within.then_some(()).ok_or(CloseReason::TooManyRequests)
    }

    /// Handle the frames of `hw-proto` in a message, which must be complete.
    fn handle_message(
        &mut self,
        mut message: &[u8],
        cx: &Context<'_>,
        actions: &mut Vec<Action>,
    ) -> Result<(), CloseReason> {
        while !message.is_empty() {
            let (used, frame) = decode_client_msg(message).map_err(|_| CloseReason::Protocol)?;
            message = message.get(used..).unwrap_or_default();
            self.charge(1, cx.now)?;
            match (frame, self.phase) {
                (ClientMsg::Login { token, .. }, Phase::Login) => {
                    self.check(token, cx.now, actions)?;
                }
                (ClientMsg::Heartbeat { ts_ns }, Phase::Open) => {
                    encode_heartbeat(&mut self.output.batch, ts_ns);
                }
                (
                    ClientMsg::Subscribe {
                        req_id,
                        throttle_ms,
                        key_mask,
                        class_mask,
                        pattern,
                    },
                    Phase::Open,
                ) => {
                    let ask = Ask {
                        id: req_id,
                        throttle_ms,
                        keys: key_mask,
                        classes: class_mask,
                        pattern: &pattern,
                    };
                    self.subscribe(&ask, cx, actions)?;
                }
                (ClientMsg::Unsubscribe { req_id }, Phase::Open) => {
                    self.charge(UNSUBSCRIBE_COST, cx.now)?;
                    actions.push(self.unsubscribe(req_id));
                }
                (
                    ClientMsg::Login { .. }
                    | ClientMsg::Heartbeat { .. }
                    | ClientMsg::Subscribe { .. }
                    | ClientMsg::Unsubscribe { .. },
                    Phase::Handshake
                    | Phase::Login
                    | Phase::Checking
                    | Phase::Open
                    | Phase::Closing,
                ) => return Err(CloseReason::LoginExpected),
            }
        }
        Ok(())
    }

    fn subscribe(
        &mut self,
        ask: &Ask<'_>,
        cx: &Context<'_>,
        actions: &mut Vec<Action>,
    ) -> Result<(), CloseReason> {
        self.check_length(ask.pattern)?;
        let every = cx.settings.interval(ask.throttle_ms, self.user());
        let request = Request::new(ask.id, every, ask.keys, ask.classes, ask.pattern);
        if request.is_wildcard() {
            self.charge(WILDCARD_COST, cx.now)?;
        }
        if cx.settings.private && self.may_ask_hub(&request) {
            self.ask_hub(ask, cx.now, actions)?;
            return Ok(());
        }
        let seq = cx.store.ring.latest_seq();
        let mut found = cx.store.resolve(&request.pattern);
        // Before anything counts them, so that a hidden path is like one that does not exist.
        found.retain(|(_, path)| self.shows(path));
        let new = self.subs.add(request, &found, cx.now)?;
        // Always fits: instrument ids are `u32`.
        let count = u32::try_from(found.len()).unwrap_or(u32::MAX);
        encode_sub_ack(&mut self.output.batch, ask.id, count, seq);
        for (inst, path) in &found {
            encode_path_info(&mut self.output.batch, *inst, path);
        }
        actions.push(Action::Index(new));
        Ok(())
    }

    /// Limit what is kept of the patterns, here and for private data also at the hub.
    fn check_length(&self, pattern: &str) -> Result<(), CloseReason> {
        if pattern.len() > MAX_PATTERN_BYTES {
            return Err(CloseReason::TooLong);
        }
        let private = self.private.as_ref().map_or(0, Private::pattern_bytes);
        let known = self.subs.pattern_bytes().saturating_add(private);
        if known.saturating_add(pattern.len()) > MAX_PATTERNS_BYTES {
            return Err(CloseReason::TooManyRequests);
        }
        Ok(())
    }

    fn unsubscribe(&mut self, id: u32) -> Action {
        if let Some(private) = &mut self.private {
            private.unsubscribe(id);
        }
        let ended = self.subs.remove(id);
        self.forget_unwanted();
        Action::Unindex(ended)
    }

    /// Drop the notices about instruments that the client no longer gets.
    fn forget_unwanted(&mut self) {
        let is_wanted = |inst| self.subs.get(inst).is_some();
        self.lost.retain(|&inst, _| is_wanted(inst));
        self.untold
            .retain(|&(inst, _), _| inst == 0 || is_wanted(inst));
    }

    /// Whether a request goes to the hub: only for private paths, and not for somebody without
    /// a name. If not, it is answered from the store, which has no private path.
    fn may_ask_hub(&self, request: &Request) -> bool {
        let is_known = self.login.is_none() || self.user().is_some();
        is_known && self.token.is_some() && is_protected(&request.pattern)
    }

    /// Pass a request on to the hub, over a connection that is made if there is none.
    fn ask_hub(
        &mut self,
        ask: &Ask<'_>,
        now: Instant,
        actions: &mut Vec<Action>,
    ) -> Result<(), SubsError> {
        let token = self.token.as_deref().unwrap_or_default();
        let private = self.private.get_or_insert_with(|| {
            actions.push(Action::Connect);
            Private::new(token, now)
        });
        let &Ask {
            id,
            throttle_ms,
            keys,
            classes,
            pattern,
        } = ask;
        private.subscribe(id, pattern.len(), |out| {
            encode_subscribe_classes(out, id, throttle_ms, keys, classes, pattern);
        })
    }

    /// `token` is the number of this client.
    pub(crate) fn connect_private(
        &mut self,
        hub: Option<HubRun>,
        place: PrivatePlace,
        registry: &Registry,
        token: usize,
    ) -> Result<(), PrivateError> {
        let Some(private) = &mut self.private else {
            return Ok(());
        };
        private.connect(hub, place, registry, token)
    }

    /// Something happened at the connection to the hub.
    pub(crate) fn wake_private(&mut self) {
        if let Some(private) = &mut self.private {
            private.wake();
        }
    }

    /// Exchange private data with the hub, if the client has asked for some.
    pub(crate) fn serve_private(&mut self, now: Instant) -> Result<(), PrivateError> {
        let Some(private) = &mut self.private else {
            return Ok(());
        };
        let login = self.login.as_ref();
        let view = login.map(|login| &*login.identity.view);
        private.serve(&mut self.output, view, now)
    }

    /// The hub has answered about the token.
    pub(crate) fn login(&mut self, outcome: Result<(), CloseReason>, now: Instant) {
        if self.is_open() && outcome == Err(CloseReason::LoginRefused) {
            // It was checked again.
            return self.expel(CloseReason::LoginRefused, now);
        }
        if self.phase != Phase::Checking {
            return;
        }
        let ping_ms = u32::try_from(PING_INTERVAL.as_millis()).unwrap_or(u32::MAX);
        encode_login_ack(&mut self.output.batch, self.id, ping_ms, outcome.is_ok());
        match outcome {
            Ok(()) => self.enter(Phase::Open, now),
            Err(reason) => self.close(reason, now),
        }
    }

    /// A new instrument. Returns whether this client gets it.
    pub(crate) fn registered(&mut self, inst: InstrumentId, path: &Arc<str>, now: Instant) -> bool {
        // Most clients do not ask for it, and that is quicker to see.
        if self.subs.wanted_for(path).is_none() || !self.shows(path) {
            return false;
        }
        match self.subs.registered(inst, path, now) {
            Ok(true) => {
                encode_path_info(&mut self.output.batch, inst, path);
                true
            }
            Ok(false) => false,
            Err(e) => {
                self.close(e.into(), now);
                false
            }
        }
    }

    pub(crate) fn status(&mut self, source: u16, inst: InstrumentId, status: SourceStatus) {
        let has_room = self.output.pending() < HARD_LIMIT;
        let is_gap = status == SourceStatus::Gap;
        if has_room && (is_gap || self.untold.is_empty()) {
            encode_status(&mut self.output.batch, source, inst, status);
        } else if is_gap {
            self.untold_gap = true;
        } else {
            // Not before those that wait already. Clients without values have only these.
            self.untold_count = self.untold_count.saturating_add(1);
            let newest = (self.untold_count, status);
            self.untold.insert((inst, source), newest);
        }
    }

    /// Tell what found no room before, in the order in which it happened. There must be room.
    fn tell_untold(&mut self) {
        let untold = self.untold.drain();
        let mut untold: Vec<_> = untold
            .map(|(of, (place, status))| (place, of, status))
            .collect();
        untold.sort_unstable_by_key(|&(place, _, _)| place);
        for (_, (inst, source), status) in untold {
            encode_status(&mut self.output.batch, source, inst, status);
        }
    }

    /// Tell of a gap that found no room before. There must be room now.
    fn tell_gap(&mut self) {
        if std::mem::take(&mut self.untold_gap) {
            let source = SourceId::System.as_u16();
            encode_status(&mut self.output.batch, source, 0, SourceStatus::Gap);
        }
    }

    /// Tell the client that it may have missed trades of any instrument.
    pub(crate) fn missed_records(&mut self) {
        if self.subs.wants_trades() {
            self.status(SourceId::System.as_u16(), 0, SourceStatus::Gap);
        }
    }

    /// Send a trade. Returns whether there was room.
    pub(crate) fn trade(&mut self, inst: InstrumentId, source: u16, frame: &[u8]) -> bool {
        let is_full = self.output.pending() >= HARD_LIMIT;
        if is_full {
            self.before_trades = SOFT_LIMIT;
        }
        let has_room = !is_full && self.before_trades == 0;
        if has_room {
            self.tell_gap();
            if let Some(lost_from) = self.lost.remove(&inst) {
                encode_loss(&mut self.output.batch, lost_from, inst);
            }
            self.output.batch.extend_from_slice(frame);
        } else {
            self.lost.insert(inst, source);
        }
        has_room
    }

    /// Queue the changes that are due and the notices about lost trades, if there is room.
    pub(crate) fn queue_due(&mut self, source: &mut Source<'_>, now: Instant) {
        if self.output.pending() < SOFT_LIMIT {
            self.tell_gap();
            self.tell_untold();
        }
        let output = &mut self.output;
        // Not while more are being lost, or each of them would be told.
        let can_tell = self.before_trades == 0;
        self.lost.retain(|&inst, &mut lost_from| {
            let has_room = can_tell && output.pending() < SOFT_LIMIT;
            if has_room {
                encode_loss(&mut output.batch, lost_from, inst);
            }
            !has_room
        });
        let before = output.pending();
        self.subs.send_due(now, |inst, wanted, changes| {
            if output.pending() >= SOFT_LIMIT {
                return Sent::NoRoom;
            }
            let (batch, store) = (&mut output.batch, source.store);
            source.frames.values(batch, store, inst, changes.keys);
            if !changes.book || source.frames.book(batch, store, inst, wanted.depth, now) {
                Sent::All
            } else {
                Sent::NotBook
            }
        });
        let sent = self.output.pending().saturating_sub(before);
        self.before_trades = if self.subs.is_waiting() {
            self.before_trades.saturating_sub(sent)
        } else {
            0
        };
    }

    /// Write what is queued. An error means that the connection is gone or has been given up.
    pub(crate) fn flush(&mut self, now: Instant) -> io::Result<usize> {
        self.output.seal();
        let taken = self.output.write_to(&mut self.stream)?;
        let is_empty = self.output.pending() == 0;
        if taken > 0 || is_empty {
            self.last_progress = now;
        }
        if self.is_cut {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        let in_phase = now.saturating_duration_since(self.since);
        match self.phase {
            Phase::Closing if in_phase >= CLOSE_TIMEOUT => {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            // Then wait for the client to close, or it might lose the last output.
            Phase::Closing if is_empty && !self.is_shut => {
                self.stream.shutdown(Shutdown::Write)?;
                self.is_shut = true;
            }
            Phase::Handshake if in_phase >= PHASE_TIMEOUT => {
                return Err(io::ErrorKind::TimedOut.into());
            }
            Phase::Login | Phase::Checking if in_phase >= PHASE_TIMEOUT => {
                self.close(CloseReason::LoginExpected, now);
            }
            Phase::Open => self.check_life(now),
            Phase::Closing | Phase::Handshake | Phase::Login | Phase::Checking => {}
        }
        Ok(taken)
    }

    #[cfg(test)]
    pub(crate) fn took_output(&mut self, now: Instant) {
        self.last_progress = now;
    }

    fn check_life(&mut self, now: Instant) {
        if self.output.pending() >= HARD_LIMIT {
            // Its input is not read, so nothing can be said about it.
            self.last_input = now;
        }
        let since = |then: Instant| now.saturating_duration_since(then);
        if since(self.last_progress) >= STUCK_LIMIT {
            return self.close(CloseReason::TooSlow, now);
        }
        if since(self.last_input) >= SILENCE_LIMIT {
            return self.close(CloseReason::Silent, now);
        }
        if since(self.last_ping) >= PING_INTERVAL {
            self.last_ping = now;
            self.output.ping();
            if self.output.pending() < SOFT_LIMIT {
                self.output.shrink();
            }
        }
    }
}

impl From<SubsError> for CloseReason {
    fn from(error: SubsError) -> Self {
        match error {
            SubsError::TooManyInstruments => Self::TooManyInstruments,
            SubsError::TooManyRequests => Self::TooManyRequests,
        }
    }
}

fn encode_loss(batch: &mut Vec<u8>, source: u16, inst: InstrumentId) {
    for status in [SourceStatus::SlowConsumer, SourceStatus::Gap] {
        encode_status(batch, source, inst, status);
    }
}

pub(crate) fn trade_frame(
    inst: InstrumentId,
    seq: u64,
    ts_venue: u64,
    trade: &TradePayload,
) -> Vec<u8> {
    let mut frame = Vec::with_capacity(64);
    encode_trade(
        &mut frame,
        inst,
        seq,
        ts_venue,
        trade.trade_id,
        trade.price,
        trade.qty,
        trade.aggressor_side,
        trade.decimals,
    );
    frame
}
