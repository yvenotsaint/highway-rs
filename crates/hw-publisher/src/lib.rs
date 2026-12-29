#![forbid(unsafe_code)]

//! Sends values and books to `hw-core`, and only what changed.
//!
//! The publisher keeps the latest state of every instrument. A mapper changes that state, and
//! [`Publisher::service`] sends what `hw-core` does not have yet. So a full ring delays values
//! but never loses the latest one, and after a restart of `hw-core` everything is sent again
//! without a new session at the exchange.
//!
//! All records carry the id of the ring as their source. `hw-core` uses that id to mark the
//! instruments of a silent adapter as stale.

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_ring::{RingError, ShmSpscProducer};
use hw_types::account::{
    account_of, account_record, account_status, feed_record, AccountUpdate, Shown,
};
use hw_types::keys::{
    KeyId, KEY_COUNT, KEY_LAST, KEY_LOADED_AT, KEY_QTY, KEY_STATUS, KEY_TIME, KEY_UPDATE_NO,
};
use hw_types::{
    book_action, flags, BookLevelOp, BusSlot, InstrumentClass, InstrumentPath, Names, NamesPayload,
    SourceId, SourceStatus, MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT, MAX_SLOTS,
};
use log::{info, warn};

/// `hw-core` marks an adapter as stale after 3 s without a heartbeat. After a longer pause
/// than this one everything is sent again, because only new records take that mark away.
const HEARTBEAT_GAP: Duration = Duration::from_secs(2);
/// How long one call may wait for room in the ring.
const FULL_RING_LIMIT: Duration = Duration::from_millis(100);
const FULL_RING_POLL: Duration = Duration::from_micros(200);
/// Trades of one instrument that may wait for room. Beyond that the oldest ones are lost.
const MAX_WAITING_TRADES: usize = 10_000;
/// The keys that a trade sets in `hw-core`.
const TRADE_KEYS: [KeyId; 3] = [KEY_LAST, KEY_QTY, KEY_TIME];
/// `StatusPayload::scope`.
const WHOLE_SOURCE: u8 = 0;
const ONE_INSTRUMENT: u8 = 1;

/// One price level, in units of the instrument's decimals and in lots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    pub price: i64,
    pub quantity: i64,
}

/// One trade, with the units of [`Level`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trade {
    pub number: u64,
    pub price: i64,
    pub quantity: i64,
    pub decimals: u8,
    /// Who made the trade happen: 1 the buyer, 2 the seller, 0 if it is not known.
    pub aggressor: u8,
    /// Nanoseconds since 1970.
    pub time_ns: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Book {
    /// Best first.
    bids: Vec<Level>,
    asks: Vec<Level>,
}

/// What becomes of instruments that a full load no longer has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absent {
    StayStale,
    /// They are gone: their values become 0 and carry the `DELETED` flag. `hw-core` does the
    /// same with holdings from earlier runs of the adapter, if their kind is in `complete`,
    /// which has the bits of [`hw_types::complete_load`].
    AreDeleted {
        complete: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Live,
    Stale,
    Deleted,
}

/// What an instrument has to do with the records about accounts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Nothing.
    Plain,
    /// It belongs to this one of `Publisher::accounts`.
    Holding(usize),
    /// It is the record of this one of `Publisher::accounts`.
    Account(usize),
    /// It is the record of the adapter itself.
    Feed,
}

impl Role {
    /// Whether the publisher itself makes the values.
    fn is_record(self) -> bool {
        matches!(self, Self::Account(_) | Self::Feed)
    }
}

/// An account and its record.
struct AccountEntry {
    record: usize,
    update: AccountUpdate,
}

struct Instrument {
    role: Role,
    /// What `hw-core` has of it, as counted in its account.
    shown: Option<Shown>,
    /// Position in `Publisher::instruments`, plus 1: ids start at 1.
    id: u32,
    path: InstrumentPath,
    class: InstrumentClass,
    price_decimals: u8,
    values: Box<[i64; MAX_SLOTS]>,
    /// Keys that have a value now.
    known: u128,
    /// Keys that `hw-core` was ever sent. It cannot forget a key, so one that has lost its
    /// value is sent as 0.
    ever: u128,
    unsent: u128,
    /// `None` for an instrument that never had a book.
    book: Option<Book>,
    book_unsent: bool,
    /// Trades that wait for room, oldest first.
    trades: VecDeque<Trade>,
    registered: bool,
    /// What the exchange calls it.
    names: Names,
    names_unsent: bool,
    state: State,
    stale_unsent: bool,
    /// Whether the current full load has brought it, in whatever condition.
    loaded: bool,
    queued: bool,
}

fn key_bit(key: KeyId) -> u128 {
    1u128.checked_shl(u32::from(key)).unwrap_or(0)
}

impl Instrument {
    fn value(&self, key: KeyId) -> Option<i64> {
        let value = self.values.get(usize::from(key))?;
        (self.known & key_bit(key) != 0).then_some(*value)
    }

    fn set(&mut self, key: KeyId, value: Option<i64>) {
        if self.value(key) == value {
            return;
        }
        let bit = key_bit(key);
        match (value, self.values.get_mut(usize::from(key))) {
            (Some(value), Some(slot)) => {
                *slot = value;
                self.known |= bit;
                self.unsent |= bit;
            }
            _ => {
                self.known &= !bit;
                self.unsent |= bit & self.ever;
            }
        }
    }

    fn is_unsent(&self) -> bool {
        self.unsent != 0 || !self.registered
    }

    /// What `hw-core` has once everything is sent.
    fn to_show(&self) -> Option<Shown> {
        match self.state {
            State::Live => (self.ever != 0).then_some(Shown::Live),
            State::Stale => Some(Shown::Stale),
            State::Deleted => None,
        }
    }

    /// `hw-core` may lack anything, so send all of it again.
    fn resend(&mut self) {
        self.unsent |= self.known | self.ever;
        self.names_unsent |= !self.names.is_empty();
        self.book_unsent |= self.book.is_some();
        self.stale_unsent |= self.state == State::Stale;
    }

    fn set_state(&mut self, state: State) {
        if self.state != state {
            self.state = state;
            self.resend();
        }
    }

    /// The connection is gone. What was deleted stays so.
    fn suspend(&mut self) {
        if self.state == State::Live {
            self.set_state(State::Stale);
        }
    }

    fn forget_values(&mut self) {
        self.known = 0;
        self.unsent |= self.ever;
        if let Some(book) = &mut self.book {
            *book = Book::default();
            self.book_unsent = true;
        }
    }

    /// Send what `hw-core` lacks. Returns whether all of it found room.
    fn send(&mut self, link: &mut Link) -> bool {
        self.register(link)
            && self.send_names(link)
            && self.send_trades(link)
            && match self.state {
                State::Stale => self.send_stale(link),
                State::Live | State::Deleted => {
                    self.send_values(link) && (!self.book_unsent || self.send_book(link))
                }
            }
    }

    fn register(&mut self, link: &mut Link) -> bool {
        if !self.registered {
            let source = SourceId::Unknown;
            let path = self.path.as_str();
            let slot = BusSlot::path_reg(source, self.id, path, self.class, now_ns());
            // The path was checked, so there always is a slot.
            self.registered = slot.is_some_and(|slot| link.push(slot));
        }
        self.registered
    }

    fn send_names(&mut self, link: &mut Link) -> bool {
        if self.names_unsent {
            let slot = BusSlot::name_info(SourceId::Unknown, self.id, &self.names, now_ns());
            // `set_names` lets only names through that fit.
            self.names_unsent = !slot.is_some_and(|slot| link.push(slot));
        }
        !self.names_unsent
    }

    /// `hw-core` takes the last price from a trade. The exchange's own last price may be a
    /// newer one, or leave this trade out, so it is sent again behind the trades. In the same
    /// way a trade would take away the mark of a stale instrument.
    fn send_trades(&mut self, link: &mut Link) -> bool {
        while let Some(trade) = self.trades.front() {
            let slot = BusSlot::trade(
                SourceId::Unknown,
                self.id,
                trade.time_ns,
                now_ns(),
                trade.price,
                trade.quantity,
                trade.number,
                trade.aggressor,
                trade.decimals,
            );
            if !link.push(slot) {
                return false;
            }
            self.trades.pop_front();
            let keys = TRADE_KEYS.iter().fold(0, |bits, key| bits | key_bit(*key));
            self.unsent |= self.known & keys;
            self.stale_unsent |= self.state == State::Stale;
        }
        true
    }

    fn send_stale(&mut self, link: &mut Link) -> bool {
        if self.stale_unsent {
            self.stale_unsent = !link.push_status(SourceStatus::Stale, self.id, ONE_INSTRUMENT);
        }
        !self.stale_unsent
    }

    fn send_values(&mut self, link: &mut Link) -> bool {
        let pairs: Vec<(KeyId, i64)> = (0..)
            .zip(self.values.iter())
            .filter(|(key, _)| self.unsent & key_bit(*key) != 0)
            .map(|(key, value)| {
                (
                    key,
                    if self.known & key_bit(key) == 0 {
                        0
                    } else {
                        *value
                    },
                )
            })
            .collect();
        let deleted = if self.state == State::Deleted {
            flags::DELETED
        } else {
            0
        };
        let now = now_ns();
        let mut chunks = pairs.chunks(MAX_KV_PAIRS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            let flags = deleted | last_flag(chunks.peek().is_none());
            let source = SourceId::Unknown;
            let slot = BusSlot::kv_update(source, self.id, self.class, now, now, flags, chunk);
            if !link.push(slot) {
                return false;
            }
            let sent = chunk.iter().fold(0, |bits, (key, _)| bits | key_bit(*key));
            self.unsent &= !sent;
            self.ever |= sent;
        }
        true
    }

    /// Send the whole book: a clear, then the levels, best first on both sides. If the ring
    /// fills up in between, all of it is sent again.
    fn send_book(&mut self, link: &mut Link) -> bool {
        let Some(book) = &self.book else {
            return true;
        };
        let now = now_ns();
        let ops = book.operations();
        let mut chunks = ops.chunks(MAX_BOOK_OPS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            let slot = BusSlot::book_delta(
                SourceId::Unknown,
                self.id,
                now,
                now,
                last_flag(chunks.peek().is_none()),
                self.price_decimals,
                0,
                chunk,
            );
            if !link.push(slot) {
                return false;
            }
        }
        self.book_unsent = false;
        true
    }
}

impl Book {
    fn operations(&self) -> Vec<BookLevelOp> {
        let clear = BookLevelOp {
            action: book_action::CLEAR_BOOK,
            ..BookLevelOp::default()
        };
        let mut ops = vec![clear];
        let depth = self.bids.len().max(self.asks.len());
        for index in 0..depth {
            for (side, levels) in [(0, &self.bids), (1, &self.asks)] {
                ops.extend(levels.get(index).map(|level| BookLevelOp {
                    price: level.price,
                    qty: level.quantity,
                    side,
                    action: book_action::NEW,
                    level: u8::try_from(index).unwrap_or(u8::MAX),
                    ..BookLevelOp::default()
                }));
            }
        }
        ops
    }
}

fn last_flag(is_last: bool) -> u8 {
    if is_last {
        flags::LAST_IN_TXN
    } else {
        0
    }
}

/// The ring, once it is open.
struct Link {
    ring: ShmSpscProducer,
    source_id: u16,
    epoch: u64,
    last_heartbeat: Instant,
    /// Until when the current call may wait for room.
    wait_until: Instant,
}

impl Link {
    fn push(&mut self, mut slot: BusSlot) -> bool {
        slot.hdr.source = self.source_id;
        while !self.ring.push(slot) {
            if Instant::now() >= self.wait_until {
                return false;
            }
            std::thread::sleep(FULL_RING_POLL);
        }
        true
    }

    fn push_status(&mut self, status: SourceStatus, id: u32, scope: u8) -> bool {
        let source = SourceId::Unknown;
        self.push(BusSlot::status(
            source,
            id,
            status,
            scope,
            self.epoch,
            now_ns(),
        ))
    }
}

/// The state of the feed as a whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Feed {
    Down,
    Loading,
    Up,
}

pub struct Publisher {
    path: PathBuf,
    source_id: u16,
    link: Option<Link>,
    /// The process that has the ring instead of this one.
    ring_user: Option<u32>,
    instruments: Vec<Instrument>,
    by_path: HashMap<String, usize, RandomState>,
    /// Positions of the instruments that have something to send.
    queue: VecDeque<usize>,
    feed: Feed,
    /// Marks to send before and after the queue.
    before: Option<SourceStatus>,
    after: Option<SourceStatus>,
    /// The kinds of holdings that the last full load has brought without a gap.
    complete: u64,
    /// Whether the last flush found the ring full, to log it only once.
    full: bool,
    /// The same for lost trades.
    trades_lost: bool,
    accounts: Vec<AccountEntry>,
    by_account: HashMap<String, usize, RandomState>,
    /// Accounts whose record must be sent after their holdings.
    open: BTreeSet<usize>,
    /// The adapter's own record, if it has one, and the codes that its accounts file lacks.
    feed_record: Option<usize>,
    unknown_codes: i64,
    /// Something is missing, and nobody knows in which account.
    is_unsure: bool,
    /// Nanoseconds since 1970.
    loaded_at: Option<i64>,
}

/// An instrument of a [`Publisher`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstrumentRef(usize);

impl Publisher {
    /// `source_id` must be the one that the configuration of `hw-core` gives this ring.
    #[must_use]
    pub fn new(path: PathBuf, source_id: u16) -> Self {
        Self {
            path,
            source_id,
            link: None,
            ring_user: None,
            instruments: Vec::new(),
            by_path: HashMap::with_hasher(RandomState::new()),
            queue: VecDeque::new(),
            feed: Feed::Down,
            before: None,
            after: None,
            complete: 0,
            full: false,
            trades_lost: false,
            accounts: Vec::new(),
            by_account: HashMap::with_hasher(RandomState::new()),
            open: BTreeSet::new(),
            feed_record: None,
            unknown_codes: 0,
            is_unsure: false,
            loaded_at: None,
        }
    }

    /// The instrument with this path, new or known. `None` if the path is not valid.
    pub fn instrument(&mut self, path: &str, class: InstrumentClass) -> Option<InstrumentRef> {
        if let Some(index) = self.by_path.get(path) {
            return Some(InstrumentRef(*index));
        }
        let parsed = InstrumentPath::parse(path).ok()?;
        let role = match account_of(path) {
            Some(account) => Role::Holding(self.account(account)?),
            None => Role::Plain,
        };
        self.add(parsed, class, role).map(InstrumentRef)
    }

    /// The number of an account, new or known.
    fn account(&mut self, account: &str) -> Option<usize> {
        if let Some(index) = self.by_account.get(account) {
            return Some(*index);
        }
        let path = InstrumentPath::parse(&account_record(account)).ok()?;
        let index = self.accounts.len();
        let record = self.add(path, InstrumentClass::Unknown, Role::Account(index))?;
        let update = AccountUpdate::default();
        self.accounts.push(AccountEntry { record, update });
        self.by_account.insert(account.to_string(), index);
        Some(index)
    }

    fn add(&mut self, path: InstrumentPath, class: InstrumentClass, role: Role) -> Option<usize> {
        let index = self.instruments.len();
        self.by_path.insert(path.as_str().to_string(), index);
        self.instruments.push(Instrument {
            role,
            shown: None,
            id: u32::try_from(index).ok()?.checked_add(1)?,
            path,
            class,
            price_decimals: 0,
            values: Box::new([0; MAX_SLOTS]),
            known: 0,
            ever: 0,
            unsent: 0,
            book: None,
            book_unsent: false,
            trades: VecDeque::new(),
            registered: false,
            names: Names::default(),
            names_unsent: false,
            state: State::Stale,
            stale_unsent: false,
            loaded: false,
            queued: false,
        });
        Some(index)
    }

    /// Say whether something is missing that could belong to any account. All of them are
    /// incomplete then.
    pub fn set_unsure(&mut self, is_unsure: bool) {
        if self.is_unsure != is_unsure {
            self.is_unsure = is_unsure;
            let records: Vec<usize> = self.accounts.iter().map(|entry| entry.record).collect();
            for record in records {
                self.change(InstrumentRef(record), |_| ());
            }
        }
    }

    /// Say how many codes of the exchange the accounts file lacks. Makes the adapter's own
    /// record `PRIV.OPS.SOURCE_<ID>.FEED`.
    pub fn set_unknown_codes(&mut self, count: usize) {
        self.unknown_codes = i64::try_from(count).unwrap_or(i64::MAX);
        if self.feed_record.is_none() {
            let path = InstrumentPath::parse(&feed_record(self.source_id)).ok();
            self.feed_record =
                path.and_then(|path| self.add(path, InstrumentClass::Unknown, Role::Feed));
        }
    }

    fn change(
        &mut self,
        InstrumentRef(index): InstrumentRef,
        change: impl FnOnce(&mut Instrument),
    ) {
        if let Some(instrument) = self.instruments.get_mut(index) {
            change(instrument);
            if !instrument.queued {
                instrument.queued = true;
                self.queue.push_back(index);
            }
        }
    }

    fn change_all(&mut self, change: impl Fn(&mut Instrument)) {
        for index in 0..self.instruments.len() {
            self.change(InstrumentRef(index), &change);
        }
    }

    /// Say what the exchange itself calls the instrument. Its values stay as they are.
    pub fn set_names(&mut self, instrument: InstrumentRef, names: &Names) {
        let known = self.instruments.get(instrument.0);
        if known.is_none_or(|known| known.names == *names) {
            return;
        }
        if NamesPayload::new(names).is_none() {
            warn!("[ring] the names of an instrument are too long and are not sent");
            return;
        }
        self.change(instrument, |instrument| {
            instrument.names.clone_from(names);
            instrument.names_unsent = true;
        });
    }

    /// Set values that belong together. `None` for a key that has no value any more. The
    /// instrument is up to date afterwards.
    pub fn set(&mut self, instrument: InstrumentRef, pairs: &[(KeyId, Option<i64>)]) {
        self.change(instrument, |instrument| {
            instrument.loaded = true;
            instrument.set_state(State::Live);
            for (key, value) in pairs {
                instrument.set(*key, *value);
            }
        });
    }

    /// Remember values without calling the instrument up to date: while it is stale they wait
    /// for the next [`Self::set`].
    pub fn keep(&mut self, instrument: InstrumentRef, pairs: &[(KeyId, Option<i64>)]) {
        self.change(instrument, |instrument| {
            for (key, value) in pairs {
                instrument.set(*key, *value);
            }
        });
    }

    /// Forget all values, but not the book. For an instrument whose values are loaded again.
    pub fn forget(&mut self, instrument: InstrumentRef) {
        self.change(instrument, |instrument| {
            instrument.known = 0;
            instrument.unsent |= instrument.ever;
        });
    }

    /// Send a trade. Every trade is sent, unlike older values.
    pub fn trade(&mut self, instrument: InstrumentRef, trade: Trade) {
        let mut full = false;
        self.change(instrument, |instrument| {
            full = instrument.trades.len() >= MAX_WAITING_TRADES;
            if full {
                instrument.trades.pop_front();
            }
            instrument.trades.push_back(trade);
        });
        if full && !self.trades_lost {
            warn!("[ring] hw-core does not read it; the oldest waiting trades are lost");
            self.trades_lost = true;
        }
    }

    /// Replace a whole book. The levels may come in any order.
    pub fn set_book(
        &mut self,
        instrument: InstrumentRef,
        decimals: u8,
        mut bids: Vec<Level>,
        mut asks: Vec<Level>,
    ) {
        bids.sort_unstable_by_key(|level| std::cmp::Reverse(level.price));
        asks.sort_unstable_by_key(|level| level.price);
        let book = Some(Book { bids, asks });
        self.change(instrument, |instrument| {
            instrument.price_decimals = decimals;
            if instrument.book != book {
                instrument.book = book;
                instrument.book_unsent = true;
            }
        });
    }

    /// The values of the instrument can no longer be trusted.
    pub fn set_stale(&mut self, instrument: InstrumentRef) {
        self.change(instrument, |instrument| {
            instrument.loaded = true;
            instrument.set_state(State::Stale);
        });
    }

    /// The instrument is gone.
    pub fn delete(&mut self, instrument: InstrumentRef) {
        self.change(instrument, |instrument| {
            instrument.forget_values();
            instrument.set_state(State::Deleted);
        });
    }

    /// A full load begins. Whatever it does not bring is no longer true.
    pub fn begin_load(&mut self) {
        self.feed = Feed::Loading;
        self.before = Some(SourceStatus::ResyncBegin);
        self.after = None;
        self.change_all(|instrument| {
            instrument.loaded = false;
            instrument.suspend();
            if !instrument.role.is_record() {
                instrument.forget_values();
            }
        });
    }

    pub fn end_load(&mut self, absent: Absent) {
        self.feed = Feed::Up;
        self.loaded_at = i64::try_from(now_ns()).ok();
        self.after = Some(SourceStatus::ResyncEnd);
        self.complete = 0;
        if let Absent::AreDeleted { complete } = absent {
            self.complete = complete;
            self.change_all(|instrument| {
                if !instrument.loaded && !instrument.role.is_record() {
                    instrument.set_state(State::Deleted);
                }
            });
        }
    }

    /// Whether a full load has begun and not ended.
    #[must_use]
    pub fn is_loading(&self) -> bool {
        self.feed == Feed::Loading
    }

    /// The connection is gone: everything is stale until the next load.
    pub fn lost(&mut self) {
        if self.feed != Feed::Down {
            self.feed = Feed::Down;
            self.before = None;
            self.after = Some(SourceStatus::Stale);
            self.change_all(Instrument::suspend);
            self.open.clear();
            for entry in &mut self.accounts {
                entry.update.interrupt();
            }
        }
    }

    /// Send the heartbeat and everything that `hw-core` does not have yet, and attach to a
    /// new ring if `hw-core` has restarted. Call it at least once per second. Returns whether
    /// `hw-core` now has everything.
    pub fn service(&mut self) -> bool {
        if self
            .link
            .as_ref()
            .is_none_or(|link| link.ring.ring_replaced())
        {
            self.attach();
        }
        let Some(mut link) = self.link.take() else {
            return false;
        };
        let now = Instant::now();
        link.ring.heartbeat(now_ns());
        if now.saturating_duration_since(link.last_heartbeat) > HEARTBEAT_GAP {
            self.change_all(Instrument::resend);
        }
        link.last_heartbeat = now;
        link.wait_until = now.checked_add(FULL_RING_LIMIT).unwrap_or(now);
        let done = self.flush(&mut link);
        self.link = Some(link);
        done
    }

    /// The process that writes to the ring already, so that this one must not. 0 if its number
    /// is not known. Two adapters with the same ring are a mistake in their settings, so better
    /// end the program than wait.
    #[must_use]
    pub fn ring_user(&self) -> Option<u32> {
        self.ring_user
    }

    /// Whether the ring of `hw-core` is open.
    #[must_use]
    pub fn is_attached(&self) -> bool {
        self.link.is_some()
    }

    fn attach(&mut self) {
        let opened = ShmSpscProducer::open(&self.path);
        self.ring_user = if let Err(RingError::InUse { pid }) = &opened {
            Some(*pid)
        } else {
            None
        };
        let Ok(ring) = opened else {
            return;
        };
        let now = Instant::now();
        let epoch = ring.register_adapter(now_ns());
        let is_first = self.link.is_none();
        self.link = Some(Link {
            ring,
            source_id: self.source_id,
            epoch,
            last_heartbeat: now,
            wait_until: now,
        });
        if is_first {
            info!("[ring] attached to {}", self.path.display());
        } else {
            info!("[ring] hw-core restarted; sending everything again");
        }
        self.change_all(|instrument| {
            instrument.registered = false;
            instrument.shown = None;
            instrument.resend();
        });
        self.open.clear();
        for entry in &mut self.accounts {
            entry.update.forget();
        }
        (self.before, self.after) = match self.feed {
            // The first record tells `hw-core` of the new run. It must come before all
            // registrations, or they count as those of the run before.
            Feed::Down => (
                Some(SourceStatus::Stale),
                (!self.instruments.is_empty()).then_some(SourceStatus::Stale),
            ),
            Feed::Loading => (Some(SourceStatus::ResyncBegin), None),
            Feed::Up => (
                Some(SourceStatus::ResyncBegin),
                Some(SourceStatus::ResyncEnd),
            ),
        };
    }

    fn flush(&mut self, link: &mut Link) -> bool {
        if !send_mark(&mut self.before, 0, link) {
            return false;
        }
        while let Some(index) = self.queue.front().copied() {
            if !self.send_queued(index, link) {
                if !self.full {
                    warn!("[ring] full; {} instruments wait", self.queue.len());
                    self.full = true;
                }
                return false;
            }
            self.queue.pop_front();
        }
        self.full = false;
        self.trades_lost = false;
        // Last, because `hw-core` closes left over holdings at the mark.
        send_mark(&mut self.after, self.complete, link) && self.send_records(link)
    }

    /// Send an instrument of the queue, after the record that its account is changing.
    fn send_queued(&mut self, index: usize, link: &mut Link) -> bool {
        let Some(role) = self.instruments.get(index).map(|i| i.role) else {
            return true;
        };
        let is_up = self.feed != Feed::Down;
        if let (Role::Holding(account) | Role::Account(account), true) = (role, is_up) {
            if !self.begin_update(account, link) {
                return false;
            }
        }
        let Some(instrument) = self.instruments.get_mut(index) else {
            return true;
        };
        // Records that are not stale are sent by `begin_update` and `send_records`.
        let is_sent = (role.is_record() && is_up) || instrument.send(link);
        if !is_sent {
            return false;
        }
        instrument.queued = false;
        if let Role::Holding(account) = role {
            let after = instrument.to_show();
            let before = std::mem::replace(&mut instrument.shown, after);
            if let Some(entry) = self.accounts.get_mut(account) {
                entry.update.recount(before, after);
            }
        }
        true
    }

    fn begin_update(&mut self, account: usize, link: &mut Link) -> bool {
        let Some(entry) = self.accounts.get_mut(account) else {
            return true;
        };
        let Some(record) = self.instruments.get_mut(entry.record) else {
            return true;
        };
        if let Some(number) = entry.update.begin() {
            self.open.insert(account);
            record.set_state(State::Live);
            record.set(KEY_UPDATE_NO, Some(number));
            if self.feed == Feed::Loading {
                record.set(KEY_STATUS, Some(account_status::LOADING));
            }
        }
        !record.is_unsent() || record.send(link)
    }

    /// Send the records of the accounts that have changed, and that of the adapter.
    fn send_records(&mut self, link: &mut Link) -> bool {
        if self.feed != Feed::Up {
            return true;
        }
        while let Some(account) = self.open.first().copied() {
            if !self.end_update(account, link) {
                return false;
            }
            self.open.remove(&account);
        }
        let is_unsure = self.is_unsure || self.accounts.iter().any(|e| e.update.has_stale());
        let feed = self.feed_record;
        let Some(record) = feed.and_then(|index| self.instruments.get_mut(index)) else {
            return true;
        };
        record.set_state(State::Live);
        record.set(KEY_COUNT, Some(self.unknown_codes));
        record.set(KEY_STATUS, Some(status_of(is_unsure)));
        record.set(KEY_LOADED_AT, self.loaded_at);
        !record.is_unsent() || record.send(link)
    }

    fn end_update(&mut self, account: usize, link: &mut Link) -> bool {
        let Some(entry) = self.accounts.get_mut(account) else {
            return true;
        };
        let Some(record) = self.instruments.get_mut(entry.record) else {
            return true;
        };
        if let Some(number) = entry.update.end() {
            let is_unsure = self.is_unsure || entry.update.has_stale();
            record.set(KEY_UPDATE_NO, Some(number));
            record.set(KEY_COUNT, Some(entry.update.live()));
            record.set(KEY_STATUS, Some(status_of(is_unsure)));
            record.set(KEY_LOADED_AT, self.loaded_at);
        }
        !record.is_unsent() || record.send(link)
    }
}

fn status_of(is_unsure: bool) -> i64 {
    if is_unsure {
        account_status::INCOMPLETE
    } else {
        account_status::COMPLETE
    }
}

/// Send a waiting mark. Returns whether none waits any more.
fn send_mark(mark: &mut Option<SourceStatus>, complete: u64, link: &mut Link) -> bool {
    if let Some(status) = *mark {
        let is_sent = if status == SourceStatus::ResyncEnd {
            let (source, epoch) = (SourceId::Unknown, link.epoch);
            link.push(BusSlot::load_end(source, complete, epoch, now_ns()))
        } else {
            link.push_status(status, 0, WHOLE_SOURCE)
        };
        if !is_sent {
            return false;
        }
        *mark = None;
    }
    true
}

fn now_ns() -> u64 {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    since_epoch.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX))
}
