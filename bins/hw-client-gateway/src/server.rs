//! The event loop for all clients: accepts them, reads their requests and sends them changes.
//!
//! One thread does all of it. It reads the store and the ring of the feed and never makes the
//! feed wait.

use std::io::{self, Write};
use std::net::{IpAddr, SocketAddr, TcpListener as StdListener};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::Arc;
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
use log::{info, warn};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Registry, Token};

use crate::access::{self, Access};
use crate::auth::{Check, Verdict};
use crate::books::Books;
use crate::client::{trade_frame, Action, Client, Context, Login};
use crate::feed::is_set;
use crate::shared::Shared;
use crate::store::Store;
use crate::wire::{CloseReason, Refusal};

const LISTENER: Token = Token(0);

/// Longest wait for events, so changes of the store are looked at at least this often.
const TICK: Duration = Duration::from_millis(5);

/// Records handled in one pass, so that a burst does not hold up the clients.
const MAX_RECORDS: usize = 16 * 1024;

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
}

/// The questions to `auth` and its answers.
pub(crate) struct Checks {
    pub(crate) ask: SyncSender<Check>,
    pub(crate) verdicts: Receiver<(usize, Verdict)>,
}

pub(crate) type Clients = HashMap<usize, Client, RandomState>;

/// The clients of each instrument.
pub(crate) type Index = HashMap<InstrumentId, Vec<usize>, RandomState>;

pub(crate) struct Server<'a> {
    settings: &'a Settings,
    shared: &'a Shared,
    checks: Checks,
    /// The rules of the access file. Without it, the hub is asked about tokens.
    access: Option<Access>,
    store: Arc<Store>,
    reader: BroadcastReader,
    books: Books,
    clients: Clients,
    // INVARIANT: agrees with the subscriptions of the clients.
    index: Index,
    per_address: HashMap<IpAddr, usize, RandomState>,
    next_token: usize,
}

impl<'a> Server<'a> {
    pub(crate) fn new(settings: &'a Settings, shared: &'a Shared, checks: Checks) -> Self {
        let store = shared.store();
        let reader = store.ring.reader();
        Self {
            settings,
            shared,
            checks,
            access: None,
            books: books_of(&store, &reader),
            store,
            reader,
            clients: HashMap::with_hasher(RandomState::new()),
            index: HashMap::with_hasher(RandomState::new()),
            per_address: HashMap::with_hasher(RandomState::new()),
            next_token: 1,
        }
    }

    /// Decide logins by the rules of the access file, and follow its changes.
    pub(crate) fn with_access(mut self, access: Option<Access>) -> Self {
        self.access = access;
        self
    }

    /// Serve clients until `stop` is set.
    pub(crate) fn run(mut self, listener: StdListener, stop: &AtomicBool) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        let mut listener = TcpListener::from_std(listener);
        let mut poll = Poll::new()?;
        poll.registry()
            .register(&mut listener, LISTENER, Interest::READABLE)?;
        let mut events = Events::with_capacity(1024);
        while !is_set(stop) {
            self.pass(&mut poll, &mut events, Some(&listener))?;
        }
        drop(listener);
        let ending = Instant::now();
        self.close_all(CloseReason::ShuttingDown, ending);
        while !self.clients.is_empty() && ending.elapsed() < FAREWELL {
            self.pass(&mut poll, &mut events, None)?;
        }
        Ok(())
    }

    fn pass(
        &mut self,
        poll: &mut Poll,
        events: &mut Events,
        listener: Option<&TcpListener>,
    ) -> io::Result<()> {
        match poll.poll(events, Some(TICK)) {
            // A signal: look at the stop flag again.
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(()),
            polled => polled?,
        }
        let now = Instant::now();
        // Before anything else is handled, and while the store is that of the subscriptions.
        self.apply_access(now);
        self.follow_hub(now);
        for event in &*events {
            if let Some(client) = self.clients.get_mut(&event.token().0) {
                client.readable |= event.is_readable();
            }
            if let Some(listener) = listener.filter(|_| event.token() == LISTENER) {
                self.accept(listener, poll.registry(), now);
            }
        }
        self.serve_clients(now);
        self.take_verdicts(now);
        self.drain_ring(now);
        self.flush_clients(now);
        self.shared.counters.clients.set(self.clients.len());
        Ok(())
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
        self.books = books_of(&store, &self.reader);
        self.store = store;
    }

    fn close_all(&mut self, reason: CloseReason, now: Instant) {
        for client in self.clients.values_mut() {
            client.close(reason, now);
        }
    }

    fn accept(&mut self, listener: &TcpListener, registry: &Registry, now: Instant) {
        loop {
            match listener.accept() {
                Ok((stream, peer)) => self.add_client(stream, peer, registry, now),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return,
                Err(e) => {
                    warn!("cannot accept a client: {e}");
                    return;
                }
            }
        }
    }

    fn add_client(
        &mut self,
        mut stream: TcpStream,
        peer: SocketAddr,
        registry: &Registry,
        now: Instant,
    ) {
        let counters = &self.shared.counters;
        let address = peer.ip();
        let from_address = self.per_address.get(&address).copied().unwrap_or(0);
        if self.clients.len() >= self.settings.max_clients
            || from_address >= self.settings.max_per_address
        {
            counters.refused.add(1);
            // As far as possible without waiting: the connection ends in any case.
            if let Err(e) = stream.write(Refusal::Full.response().as_bytes()) {
                warn!("no room for a client, and it cannot be told: {e}");
            }
            return;
        }
        let token = self.next_token;
        self.next_token = token.wrapping_add(1).max(1);
        let interest = Interest::READABLE | Interest::WRITABLE;
        let polled = stream
            .set_nodelay(true)
            .and_then(|()| registry.register(&mut stream, Token(token), interest));
        if let Err(e) = polled {
            warn!("cannot serve a client: {e}");
            return;
        }
        counters.accepted.add(1);
        self.per_address
            .insert(address, from_address.saturating_add(1));
        // Only for the logs of the client, so the low bits do.
        let id = u32::try_from(token & 0xFFFF_FFFF).unwrap_or(u32::MAX);
        self.clients
            .insert(token, Client::new(id, stream, address, now));
    }

    fn serve_clients(&mut self, now: Instant) {
        let cx = Context {
            store: &self.store,
            origins: &self.settings.origins,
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
            self.act(token, action, now);
        }
        for token in gone {
            self.remove(token);
        }
    }

    /// Decide a login by the access file, at once.
    fn admit(&mut self, token: usize, secret: &str, now: Instant) {
        let (Some(access), Some(client)) = (&self.access, self.clients.get_mut(&token)) else {
            return;
        };
        let hash = TokenHash::of(secret);
        let identity = access.policy.login(&hash);
        client.login = identity.map(|identity| Login {
            identity,
            token: hash,
        });
        let refused = CloseReason::LoginRefused;
        client.login(client.login.as_ref().map(|_| ()).ok_or(refused), now);
    }

    fn act(&mut self, token: usize, action: Action, now: Instant) {
        match action {
            Action::Check(secret) if self.access.is_some() => self.admit(token, &secret, now),
            Action::Check(_) if self.settings.allow_anonymous => self.login(token, Ok(()), now),
            Action::Check(secret) => {
                let check = Check {
                    client: token,
                    token: secret,
                };
                if self.checks.ask.try_send(check).is_err() {
                    self.login(token, Err(CloseReason::HubUnavailable), now);
                }
            }
            Action::Index(instruments) => {
                for inst in instruments {
                    self.index.entry(inst).or_default().push(token);
                }
            }
            Action::Unindex(instruments) => unindex(&mut self.index, token, &instruments),
        }
    }

    fn login(&mut self, token: usize, outcome: Result<(), CloseReason>, now: Instant) {
        if let Some(client) = self.clients.get_mut(&token) {
            client.login(outcome, now);
        }
    }

    fn take_verdicts(&mut self, now: Instant) {
        while let Ok((token, verdict)) = self.checks.verdicts.try_recv() {
            let outcome = match verdict {
                Verdict::Known => Ok(()),
                Verdict::Unknown => Err(CloseReason::LoginRefused),
                Verdict::Unavailable => Err(CloseReason::HubUnavailable),
            };
            self.login(token, outcome, now);
        }
    }

    fn drain_ring(&mut self, now: Instant) {
        for _ in 0..MAX_RECORDS {
            match self.reader.try_read() {
                ReadOutcome::Empty => return,
                ReadOutcome::Record(slot) => self.record(&slot, now),
                ReadOutcome::Overrun { latest_seq, .. } => self.overrun(latest_seq, now),
            }
        }
    }

    fn record(&mut self, slot: &BusSlot, now: Instant) {
        let (kind, inst) = (slot.kind(), slot.hdr.inst);
        self.books.see(&slot.hdr, kind == RecordKind::BookDelta);
        match kind {
            RecordKind::KvUpdate => {
                let Some(kv) = slot.as_kv_update() else {
                    return;
                };
                let keys = kv.key_ids.iter().take(usize::from(kv.count));
                let keys = keys.fold(HEADER_KEYS, |all, &key| all | bit(key));
                self.changed(inst, keys, false, now);
            }
            RecordKind::BookDelta => self.changed(inst, BOOK_KEYS | HEADER_KEYS, true, now),
            RecordKind::Trade => {
                self.trade(slot);
                self.changed(inst, TRADE_KEYS | HEADER_KEYS, false, now);
            }
            RecordKind::Status => self.status(slot, now),
            RecordKind::PathReg => self.registered(inst, now),
            RecordKind::NameInfo | RecordKind::Empty => {}
        }
    }

    fn changed(&mut self, inst: InstrumentId, keys: u128, book: bool, now: Instant) {
        for token in self.index.get(&inst).into_iter().flatten() {
            if let Some(client) = self.clients.get_mut(token) {
                client.subs.mark(inst, keys, book, now);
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

    fn status(&mut self, slot: &BusSlot, now: Instant) {
        let Some(payload) = slot.as_status() else {
            return;
        };
        let (source, inst) = (slot.hdr.source, slot.hdr.inst);
        let status = SourceStatus::from_u8(payload.status);
        if inst == 0 {
            // With a view, a client hears only of the hub itself: another source may feed
            // nothing but what is hidden. Its own instruments turn stale by their values.
            let is_hub = source == SourceId::System.as_u16();
            let hears = |c: &&mut Client| c.is_open() && (is_hub || c.login.is_none());
            for client in self.clients.values_mut().filter(hears) {
                client.status(source, 0, status);
                client.subs.mark_all(STATUS_KEY, false, now);
            }
            return;
        }
        for token in self.index.get(&inst).into_iter().flatten() {
            if let Some(client) = self.clients.get_mut(token).filter(|c| c.is_open()) {
                client.status(source, inst, status);
                client.subs.mark(inst, STATUS_KEY, false, now);
            }
        }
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
    fn overrun(&mut self, latest_seq: u64, now: Instant) {
        warn!("fell behind the feed; sending all values again");
        self.shared.counters.overruns.add(1);
        self.books.skip_to(latest_seq);
        for client in self.clients.values_mut().filter(|c| c.is_open()) {
            client.missed_records();
            client.subs.mark_all(u128::MAX, true, now);
        }
        // Names may have been among the lost records.
        for (inst, _) in self.store.resolve("*") {
            self.registered(inst, now);
        }
    }

    fn flush_clients(&mut self, now: Instant) {
        let mut gone = Vec::new();
        let mut bytes = 0_usize;
        for (&token, client) in &mut self.clients {
            if client.is_open() {
                client.queue_due(&self.store, &self.books, now);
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
        if let Some(count) = self.per_address.get_mut(&client.peer) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.per_address.remove(&client.peer);
            }
        }
    }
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

fn books_of(store: &Store, reader: &BroadcastReader) -> Books {
    let seen = reader.next_seq().saturating_sub(1);
    Books::new(store.lvc.capacity(), seen)
}
