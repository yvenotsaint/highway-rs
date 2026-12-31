//! The loop of a client thread: reads the requests of its clients and sends them changes.
//!
//! It works in ticks, so that each client gets at most one write in a tick, however many records
//! came. It reads the store and the ring of the feed and never makes the feed wait.

use std::collections::VecDeque;
use std::io;
use std::net::IpAddr;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_access::TokenHash;
use hw_ring::{BroadcastReader, ReadOutcome};
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_DECIMALS, KEY_LAST, KEY_OFFER, KEY_OFFERDEPTH, KEY_QTY,
    KEY_QTY_DECIMALS, KEY_SEQ, KEY_SRC_STATUS, KEY_TIME, KEY_UPDATETIME,
};
use hw_types::{BusSlot, InstrumentId, KeyId, RecordKind, SourceId, SourceStatus};
use log::{debug, info, warn};
use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Registry, Token};
use socket2::SockRef;

use crate::accept::Newcomer;
use crate::access::{self, Access};
use crate::auth::{count_failure, Ask, Check, Verdict};
use crate::client::{trade_frame, Action, Client, Context, Login, Source};
use crate::feed::is_set;
use crate::frames::Frames;
use crate::private;
use crate::shared::Shared;
use crate::store::Store;
use crate::subs::Intervals;
use crate::wire::CloseReason;

/// Changes, trades and requests wait for this long at most.
const TICK: Duration = Duration::from_millis(5);

const MAX_EVENTS: usize = 1024;

/// Records handled in one pass, so that a burst does not hold up the clients.
const MAX_RECORDS: usize = 16 * 1024;

/// The system keeps about this many bytes of a client that its line has not taken. It would keep
/// megabytes, and newer values would have to wait behind them.
const MAX_UNSENT: u32 = 64 * 1024;

/// At the end, clients have this long to take their last output.
const FAREWELL: Duration = Duration::from_secs(1);

const fn bit(key: KeyId) -> u128 {
    if key < 128 {
        1 << key
    } else {
        0
    }
}

const STATUS_KEY: u128 = bit(KEY_SRC_STATUS);
/// Keys that every change of values sets.
const HEADER_KEYS: u128 = bit(KEY_SEQ) | bit(KEY_UPDATETIME) | STATUS_KEY;
const DECIMALS_KEYS: u128 = bit(KEY_DECIMALS) | bit(KEY_QTY_DECIMALS);
const BOOK_KEYS: u128 =
    bit(KEY_BID) | bit(KEY_BIDDEPTH) | bit(KEY_OFFER) | bit(KEY_OFFERDEPTH) | DECIMALS_KEYS;
const TRADE_KEYS: u128 = bit(KEY_LAST) | bit(KEY_QTY) | bit(KEY_TIME) | DECIMALS_KEYS;

pub(crate) struct Settings {
    pub(crate) max_clients: usize,
    pub(crate) max_per_address: usize,
    /// Web pages whose scripts may connect.
    pub(crate) origins: Vec<String>,
    /// Let everybody in without asking the hub.
    pub(crate) allow_anonymous: bool,
    /// Pass on private data, for each client through the hub and with its own token.
    pub(crate) private: bool,
    /// Connections to the hub for private data, for all clients together and for one user.
    pub(crate) max_private: usize,
    pub(crate) max_private_per_user: usize,
    /// Failed logins of an address in a minute. 0 means no limit.
    pub(crate) max_failed_logins: u32,
    /// How often the hub is asked again about the token of a client.
    pub(crate) recheck: Duration,
    /// Client threads.
    pub(crate) threads: usize,
    pub(crate) intervals: Intervals,
    /// Users that may have `intervals.fast`. `*` stands for everybody.
    pub(crate) fast_for: Vec<String>,
}

impl Settings {
    /// The interval for `user` that asks for `throttle_ms`.
    pub(crate) fn interval(&self, throttle_ms: u32, user: Option<&str>) -> Duration {
        let mut fast = self.fast_for.iter();
        let is_fast = fast.any(|name| name == "*" || Some(name.as_str()) == user);
        self.intervals.grant(throttle_ms, is_fast)
    }
}

/// How a client thread is connected with the others.
pub(crate) struct Lines {
    pub(crate) newcomers: Receiver<Newcomer>,
    /// The way to `auth`, where its answers go, and where they arrive.
    pub(crate) ask: Ask,
    pub(crate) answer: SyncSender<(usize, Verdict)>,
    pub(crate) verdicts: Receiver<(usize, Verdict)>,
}

pub(crate) type Clients = HashMap<usize, Client, RandomState>;

/// The clients of each instrument.
pub(crate) type Index = HashMap<InstrumentId, Vec<usize>, RandomState>;

pub(crate) struct Server<'a> {
    settings: &'a Settings,
    shared: &'a Shared,
    /// Which of the client threads this is.
    thread: usize,
    lines: Lines,
    /// The rules of the access file. Without it, the hub is asked about tokens.
    access: Option<Access>,
    store: Arc<Store>,
    reader: BroadcastReader,
    frames: Frames,
    /// What the records of this tick have changed: keys, and whether the book.
    changed: HashMap<InstrumentId, (u128, bool), RandomState>,
    clients: Clients,
    // INVARIANT: agrees with the subscriptions of the clients.
    index: Index,
    next_token: usize,
    /// Whose tokens the hub is still to be asked about again, in turn.
    rechecks: VecDeque<usize>,
}

impl<'a> Server<'a> {
    pub(crate) fn new(
        settings: &'a Settings,
        shared: &'a Shared,
        lines: Lines,
        thread: usize,
    ) -> Self {
        let store = shared.store();
        let reader = store.ring.reader();
        Self {
            settings,
            shared,
            thread,
            lines,
            access: None,
            store,
            reader,
            frames: Frames::default(),
            changed: HashMap::with_hasher(RandomState::new()),
            clients: HashMap::with_hasher(RandomState::new()),
            index: HashMap::with_hasher(RandomState::new()),
            // The numbers of clients differ also between threads.
            next_token: thread,
            rechecks: VecDeque::new(),
        }
    }

    /// Decide logins by the rules of the access file, and follow its changes.
    pub(crate) fn with_access(mut self, access: Option<Access>) -> Self {
        self.access = access;
        self
    }

    /// Serve clients until `stop` is set.
    pub(crate) fn run(mut self, stop: &AtomicBool) -> io::Result<()> {
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(MAX_EVENTS);
        while !is_set(stop) {
            self.tick(&mut poll, &mut events)?;
        }
        let ending = Instant::now();
        self.close_all(CloseReason::ShuttingDown, ending);
        while !self.clients.is_empty() && ending.elapsed() < FAREWELL {
            self.tick(&mut poll, &mut events)?;
        }
        Ok(())
    }

    /// Do what there is to do, then sleep until the next tick.
    pub(crate) fn tick(&mut self, poll: &mut Poll, events: &mut Events) -> io::Result<()> {
        let now = Instant::now();
        self.gather_events(poll, events)?;
        // Before anything else is handled, and while the store is that of the subscriptions.
        self.apply_access(now);
        self.follow_hub(now);
        while let Ok(newcomer) = self.lines.newcomers.try_recv() {
            self.add_client(newcomer, poll.registry(), now);
        }
        self.serve_clients(poll.registry(), now);
        self.serve_private(now);
        self.take_verdicts(now);
        self.check_again(now);
        self.drain_ring(now);
        self.mark_changes();
        self.flush_clients(now);
        let tick = TICK.min(self.settings.intervals.fast);
        thread::sleep(tick.saturating_sub(now.elapsed()));
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn only_client(&mut self) -> &mut Client {
        self.clients.values_mut().next().unwrap()
    }

    fn gather_events(&mut self, poll: &mut Poll, events: &mut Events) -> io::Result<()> {
        loop {
            match poll.poll(events, Some(Duration::ZERO)) {
                // A signal: look at the stop flag again.
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(()),
                polled => polled?,
            }
            let mut count = 0_usize;
            for event in &*events {
                count = count.saturating_add(1);
                let token = event.token().0;
                let of_hub = private::client_of(token);
                let Some(client) = self.clients.get_mut(&of_hub.unwrap_or(token)) else {
                    continue;
                };
                if of_hub.is_some() {
                    client.wake_private();
                } else {
                    client.readable |= event.is_readable();
                }
            }
            if count < MAX_EVENTS {
                return Ok(());
            }
        }
    }

    fn apply_access(&mut self, now: Instant) {
        let Some(policy) = self.access.as_mut().and_then(Access::take_newest) else {
            return;
        };
        let seq = self.reader.next_seq().saturating_sub(1);
        let change = access::Change::new(policy, &self.store, seq, now);
        change.apply(&mut self.clients, &mut self.index);
    }

    /// After a restart of the hub, the numbers of instruments mean something else.
    fn follow_hub(&mut self, now: Instant) {
        let store = self.shared.store();
        if Arc::ptr_eq(&store, &self.store) {
            return;
        }
        self.close_all(CloseReason::HubRestarted, now);
        self.index.clear();
        self.reader = store.ring.reader();
        self.frames.clear();
        self.changed.clear();
        self.store = store;
    }

    fn close_all(&mut self, reason: CloseReason, now: Instant) {
        for client in self.clients.values_mut() {
            client.close(reason, now);
        }
    }

    fn add_client(&mut self, newcomer: Newcomer, registry: &Registry, now: Instant) {
        let Newcomer {
            mut stream,
            address,
        } = newcomer;
        let token = self.next_token;
        self.next_token = token.wrapping_add(self.settings.threads);
        let interest = Interest::READABLE | Interest::WRITABLE;
        if let Err(e) = limit_unsent(&stream) {
            // It is served all the same, only later if its line is slow.
            debug!("cannot limit what the system keeps for a client: {e}");
        }
        let polled = stream
            .set_nodelay(true)
            .and_then(|()| registry.register(&mut stream, Token(token), interest));
        if let Err(e) = polled {
            warn!("cannot serve a client: {e}");
            self.shared.places.release(address, self.thread);
            return;
        }
        // Only for the logs of the client, so the low bits do.
        let id = u32::try_from(token & 0xFFFF_FFFF).unwrap_or(u32::MAX);
        self.clients
            .insert(token, Client::new(id, stream, address, now));
    }

    fn serve_clients(&mut self, registry: &Registry, now: Instant) {
        let cx = Context {
            store: &self.store,
            settings: self.settings,
            now,
        };
        let (mut gone, mut todo) = (Vec::new(), Vec::new());
        let mut actions = Vec::new();
        for (&token, client) in &mut self.clients {
            if client.readable && client.serve(&cx, &mut actions).is_err() {
                gone.push(token);
            }
            todo.extend(actions.drain(..).map(|action| (token, action)));
        }
        for (token, action) in todo {
            self.act(token, action, registry, now);
        }
        for token in gone {
            self.remove(token);
        }
    }

    fn serve_private(&mut self, now: Instant) {
        for (token, client) in &mut self.clients {
            if let Err(e) = client.serve_private(now) {
                self.shared.counters.private_failures.add(1);
                warn!("private data of client {token}: {e}");
                client.close(e.reason(), now);
            }
        }
    }

    fn connect_private(&mut self, token: usize, registry: &Registry, now: Instant) {
        let Some(client) = self.clients.get_mut(&token) else {
            return;
        };
        self.shared.counters.private_sessions.add(1);
        let user = client.user().unwrap_or("known to hw-core");
        let place = match self
            .shared
            .private_places
            .take(client.owner(), self.settings)
        {
            Ok(place) => place,
            Err(reason) => {
                self.shared.counters.private_failures.add(1);
                warn!("client {token} of user={user}: {}", reason.text());
                return client.close(reason, now);
            }
        };
        info!("audit private data client={token} user={user}");
        if let Err(e) = client.connect_private(self.shared.hub(), place, registry, token) {
            self.shared.counters.private_failures.add(1);
            warn!("private data of client {token}: {e}");
            client.close(e.reason(), now);
        }
    }

    /// Decide a login by the access file, at once.
    fn admit(&mut self, token: usize, secret: String, now: Instant) {
        let (Some(access), Some(client)) = (&self.access, self.clients.get_mut(&token)) else {
            return;
        };
        let hash = TokenHash::of(&secret);
        let identity = access.policy.login(&hash);
        client.login = identity.map(|identity| Login {
            identity,
            token: hash,
        });
        // A wrong token is a guess also where it only makes its client anonymous.
        let is_guess = client.login.as_ref().is_none_or(|login| {
            let is_anonymous = login.identity.user.is_none();
            is_anonymous && !secret.trim().is_empty()
        });
        if is_guess {
            let failed = &self.shared.failed_logins;
            count_failure(failed, client.peer, self.settings.max_failed_logins, now);
        }
        if client.login.is_none() {
            return client.login(Err(CloseReason::LoginRefused), now);
        }
        if self.settings.private {
            client.keep_token(secret);
        }
        self.login(token, Ok(()), now);
    }

    /// Decide a login, or have the hub asked about it.
    fn check(&mut self, token: usize, secret: String, now: Instant) {
        let Some(client) = self.clients.get_mut(&token) else {
            return;
        };
        let (failed, limit) = (&self.shared.failed_logins, self.settings.max_failed_logins);
        // Who sends no token guesses nothing, if the access file has `[anonymous]`.
        let is_anonymous = secret.trim().is_empty()
            && self
                .access
                .as_ref()
                .is_some_and(|access| access.policy.login(&TokenHash::of("")).is_some());
        if !is_anonymous && failed.is_blocked(client.peer, limit, now) {
            return client.login(Err(CloseReason::TooManyFailures), now);
        }
        if self.access.is_some() {
            return self.admit(token, secret, now);
        }
        client.keep_token(secret.clone());
        let check = question(&self.lines, token, client.peer, secret, now);
        if self.lines.ask.logins.try_send(check).is_err() {
            client.login(Err(CloseReason::HubUnavailable), now);
        }
    }

    /// Without an access file only the hub knows when a token is no longer good.
    fn check_again(&mut self, now: Instant) {
        // A new round only after the last one, so that everybody gets a turn if the hub is slow.
        if self.rechecks.is_empty() {
            let is_due = |client: &Client| client.token_to_check(now).is_some();
            let due = self.clients.iter().filter(|(_, client)| is_due(client));
            self.rechecks.extend(due.map(|(&token, _)| token));
        }
        while let Some(&token) = self.rechecks.front() {
            if let Some(client) = self.clients.get_mut(&token) {
                if let Some(secret) = client.token_to_check(now).map(str::to_owned) {
                    let check = question(&self.lines, token, client.peer, secret, now);
                    if self.lines.ask.again.try_send(check).is_err() {
                        // No room. The next tick goes on here.
                        return;
                    }
                    client.next_check = now.checked_add(self.settings.recheck);
                }
            }
            self.rechecks.pop_front();
        }
    }

    fn act(&mut self, token: usize, action: Action, registry: &Registry, now: Instant) {
        match action {
            Action::Check(_) if self.settings.allow_anonymous => self.login(token, Ok(()), now),
            Action::Check(secret) => self.check(token, secret, now),
            Action::Index(instruments) => {
                for inst in instruments {
                    self.index.entry(inst).or_default().push(token);
                }
            }
            Action::Unindex(instruments) => unindex(&mut self.index, token, &instruments),
            Action::Connect => self.connect_private(token, registry, now),
        }
    }

    fn login(&mut self, token: usize, outcome: Result<(), CloseReason>, now: Instant) {
        let Some(client) = self.clients.get_mut(&token) else {
            return;
        };
        let was_open = client.is_open();
        client.login(outcome, now);
        if client.is_open() && !was_open && !self.shared.is_connected() {
            // The others heard of it when it happened.
            client.status(SourceId::System.as_u16(), 0, SourceStatus::Stale);
        }
    }

    fn take_verdicts(&mut self, now: Instant) {
        while let Ok((token, verdict)) = self.lines.verdicts.try_recv() {
            let Some(client) = self.clients.get_mut(&token) else {
                continue;
            };
            let outcome = match verdict {
                Verdict::Known => Ok(()),
                Verdict::Unknown => Err(CloseReason::LoginRefused),
                Verdict::Unavailable => Err(CloseReason::HubUnavailable),
                Verdict::Blocked => Err(CloseReason::TooManyFailures),
            };
            if !client.is_open() {
                let first = first_recheck(self.settings.recheck, token);
                client.next_check = now.checked_add(first);
            }
            self.login(token, outcome, now);
        }
    }

    fn drain_ring(&mut self, now: Instant) {
        for _ in 0..MAX_RECORDS {
            match self.reader.try_read() {
                ReadOutcome::Empty => return,
                ReadOutcome::Record(slot) => self.record(&slot, now),
                ReadOutcome::Overrun { .. } => self.overrun(now),
            }
        }
    }

    fn record(&mut self, slot: &BusSlot, now: Instant) {
        let (kind, inst) = (slot.kind(), slot.hdr.inst);
        match kind {
            RecordKind::KvUpdate => {
                let Some(kv) = slot.as_kv_update() else {
                    return;
                };
                let keys = kv.key_ids.iter().take(usize::from(kv.count));
                let keys = keys.fold(HEADER_KEYS, |all, &key| all | bit(key));
                self.changed(inst, keys, false);
            }
            RecordKind::BookDelta => self.changed(inst, BOOK_KEYS | HEADER_KEYS, true),
            RecordKind::Trade => {
                self.trade(slot);
                self.changed(inst, TRADE_KEYS | HEADER_KEYS, false);
            }
            RecordKind::Status => self.status(slot),
            RecordKind::PathReg => self.registered(inst, now),
            RecordKind::NameInfo | RecordKind::Empty => {}
        }
    }

    fn changed(&mut self, inst: InstrumentId, keys: u128, book: bool) {
        if self.index.contains_key(&inst) {
            let (all, is_book) = self.changed.entry(inst).or_default();
            *all |= keys;
            *is_book |= book;
        }
        self.frames.forget(inst, book);
    }

    /// Tell the clients once what changed, however many records did it.
    fn mark_changes(&mut self) {
        for (inst, (keys, book)) in self.changed.drain() {
            for token in self.index.get(&inst).into_iter().flatten() {
                if let Some(client) = self.clients.get_mut(token) {
                    client.subs.mark(inst, keys, book);
                }
            }
        }
    }

    fn trade(&mut self, slot: &BusSlot) {
        let (hdr, Some(trade)) = (&slot.hdr, slot.as_trade()) else {
            return;
        };
        let Some(tokens) = self.index.get(&hdr.inst) else {
            return;
        };
        let frame = trade_frame(hdr.inst, hdr.seq, hdr.ts_venue, &trade);
        for token in tokens {
            let client = self.clients.get_mut(token).filter(|c| c.is_open());
            let wants_it = |c: &&mut Client| c.subs.get(hdr.inst).is_some_and(|w| w.wants_trades());
            if let Some(client) = client.filter(wants_it) {
                if !client.trade(hdr.inst, hdr.source, &frame) {
                    self.shared.counters.lost_trades.add(1);
                }
            }
        }
    }

    fn status(&mut self, slot: &BusSlot) {
        let Some(payload) = slot.as_status() else {
            return;
        };
        let (source, inst) = (slot.hdr.source, slot.hdr.inst);
        let status = SourceStatus::from_u8(payload.status);
        if inst == 0 {
            // The feed changes the status of every instrument with a single record.
            self.frames.clear();
            // With a view, a client hears only of the hub itself: another source may feed
            // nothing but what is hidden. Its own instruments turn stale by their values.
            let is_hub = source == SourceId::System.as_u16();
            let hears = |c: &&mut Client| c.is_open() && (is_hub || c.login.is_none());
            for client in self.clients.values_mut().filter(hears) {
                client.status(source, 0, status);
                client.subs.mark_all(STATUS_KEY, false);
            }
            return;
        }
        for token in self.index.get(&inst).into_iter().flatten() {
            if let Some(client) = self.clients.get_mut(token).filter(|c| c.is_open()) {
                client.status(source, inst, status);
            }
        }
        self.changed(inst, STATUS_KEY, false);
    }

    fn registered(&mut self, inst: InstrumentId, now: Instant) {
        let Some(path) = self.store.path(inst) else {
            return;
        };
        for (&token, client) in &mut self.clients {
            if client.is_open() && client.registered(inst, &path, now) {
                self.index.entry(inst).or_default().push(token);
            }
        }
    }

    /// This thread was too slow, and records are gone. Values and books come from the store.
    fn overrun(&mut self, now: Instant) {
        warn!("fell behind the feed; sending all values again");
        self.shared.counters.overruns.add(1);
        self.frames.clear();
        for client in self.clients.values_mut().filter(|c| c.is_open()) {
            client.missed_records();
            client.subs.mark_all(u128::MAX, true);
        }
        // Names may have been among the lost records.
        for (inst, _) in self.store.resolve("*") {
            self.registered(inst, now);
        }
    }

    fn flush_clients(&mut self, now: Instant) {
        let mut gone = Vec::new();
        let mut bytes = 0_usize;
        let mut source = Source {
            store: &self.store,
            frames: &mut self.frames,
        };
        for (&token, client) in &mut self.clients {
            if client.is_open() {
                client.queue_due(&mut source, now);
            }
            match client.flush(now) {
                Ok(count) => bytes = bytes.saturating_add(count),
                Err(_) => gone.push(token),
            }
        }
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.shared.counters.client_bytes.add(bytes);
        for token in gone {
            self.remove(token);
        }
    }

    /// Forget a client. Its connection ends with it.
    fn remove(&mut self, token: usize) {
        let Some(client) = self.clients.remove(&token) else {
            return;
        };
        if let Some(reason) = client.closed_for() {
            self.shared.counters.closed_by_gateway.add(1);
            info!("closed client {token}: {}", reason.text());
        }
        let instruments: Vec<_> = client.subs.instruments().collect();
        unindex(&mut self.index, token, &instruments);
        self.shared.places.release(client.peer, self.thread);
    }
}

fn question(lines: &Lines, client: usize, address: IpAddr, token: String, now: Instant) -> Check {
    Check {
        client,
        address,
        token,
        since: now,
        answer: lines.answer.clone(),
    }
}

/// Between a half and one and a half of `usual`, so that clients that came together, as after a
/// restart, are not all checked at once.
fn first_recheck(usual: Duration, client: usize) -> Duration {
    const PARTS: usize = 64;
    let part = u32::try_from(client.checked_rem(PARTS).unwrap_or(0)).unwrap_or(0);
    let extra = usual
        .checked_div(64)
        .unwrap_or_default()
        .saturating_mul(part);
    usual
        .checked_div(2)
        .unwrap_or_default()
        .saturating_add(extra)
}

pub(crate) fn unindex(index: &mut Index, token: usize, instruments: &[InstrumentId]) {
    for inst in instruments {
        if let Some(tokens) = index.get_mut(inst) {
            tokens.retain(|t| *t != token);
            if tokens.is_empty() {
                index.remove(inst);
            }
        }
    }
}

/// What is on its way over a long line does not count, so the line can still be used in full.
#[cfg(target_os = "linux")]
fn limit_unsent(stream: &TcpStream) -> io::Result<()> {
    SockRef::from(stream).set_tcp_notsent_lowat(MAX_UNSENT)
}

/// Other systems are for development. There, what is on its way counts too.
#[cfg(not(target_os = "linux"))]
fn limit_unsent(stream: &TcpStream) -> io::Result<()> {
    let size = usize::try_from(MAX_UNSENT).unwrap_or(usize::MAX);
    SockRef::from(stream).set_send_buffer_size(size)
}
