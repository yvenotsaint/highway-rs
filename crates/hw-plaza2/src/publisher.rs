//! Output to `hw-core`: only what has changed, and everything again when it is needed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hw_ring::{RingError, ShmSpscProducer};
use hw_types::account::{
    account_of, account_record, account_status, feed_record, AccountUpdate, Shown,
};
use hw_types::keys::{
    KEY_COUNT, KEY_DECIMALS, KEY_LAST, KEY_LOADED_AT, KEY_QTY, KEY_STATUS, KEY_UPDATE_NO,
};
use hw_types::{
    book_action, flags, BookLevelOp, BusSlot, InstrumentClass, KeyId, Names, SourceId,
    SourceStatus, MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT,
};
use log::{info, warn};

/// `hw-core` marks a source stale after 3 seconds without a heartbeat.
const HEARTBEAT: Duration = Duration::from_millis(500);
/// How long a record waits while the ring is full.
const FULL_RING_WAIT: Duration = Duration::from_millis(100);
const FULL_RING_POLL: Duration = Duration::from_micros(50);

/// Nanoseconds since the Unix epoch.
#[must_use]
pub fn now_ns() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |time| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX))
}

/// One price level: `(side, price)` with side 0 for bids and 1 for asks, and its quantity.
pub type Levels = BTreeMap<(u8, i64), i64>;

/// Everything known about an instrument now.
#[derive(Debug, Default)]
pub struct Update {
    /// Time of the exchange in nanoseconds, or 0.
    pub ts_venue: u64,
    /// `None` for a value that is not known. If `hw-core` can have an old one, 0 is sent.
    pub values: Vec<(KeyId, Option<i64>)>,
    /// `None` if nothing is known about the book.
    pub book: Option<Levels>,
}

/// One trade, as it happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trade {
    /// Time of the exchange in nanoseconds.
    pub ts_venue: u64,
    pub price: i64,
    pub decimals: u8,
    pub quantity: i64,
    pub id: u64,
    /// 0 is unknown, 1 bought, 2 sold: what the side did that came last.
    pub aggressor: u8,
}

/// An account and its record.
struct AccountEntry {
    record: usize,
    update: AccountUpdate,
    /// Something of it could not be published.
    is_unsure: bool,
}

struct Instrument {
    /// The one of `Publisher::accounts` that it is a holding of.
    account: Option<usize>,
    /// What `hw-core` has of it, as counted in its account.
    shown: Option<Shown>,
    path: String,
    class: InstrumentClass,
    registered: bool,
    /// What the exchange calls it, and whether `hw-core` has that.
    names: Names,
    has_names: bool,
    /// The values sent. `None` for one that must be sent again: `hw-core` still has some value.
    sent: BTreeMap<KeyId, Option<i64>>,
    /// Whether an earlier adapter process can have sent values that this one does not know.
    has_old_values: bool,
    /// The levels sent, and with how many decimals. `None` if no book was sent.
    book: Option<(u8, Levels)>,
    /// Whether `hw-core` can have a book, sent earlier or by an earlier adapter process. Only
    /// then an empty book is worth a record, because `hw-core` has room for a limited number
    /// of books.
    has_book: bool,
    /// Whether `hw-core` shows it as stale, or has never got anything for it.
    is_stale: bool,
}

/// Whether [`Publisher::tick`] found that `hw-core` lacks what was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tick {
    Fine,
    SendAll,
}

/// Writes the records of one adapter into its ring.
///
/// All records carry the ring's source id, for futures and options alike: when an adapter goes
/// silent, `hw-core` marks only the instruments of that id as stale.
pub struct Publisher {
    path: PathBuf,
    ring: ShmSpscProducer,
    epoch: u64,
    source_id: u16,
    instruments: Vec<Instrument>,
    ids: BTreeMap<String, usize>,
    last_heartbeat: Instant,
    /// A record was lost, so nothing more is sent before everything is sent again.
    lost: bool,
    /// Every instrument stays marked as stale, because a part of the data is missing.
    incomplete: bool,
    /// Whether another process has written to this ring before.
    ring_is_used: bool,
    accounts: Vec<AccountEntry>,
    by_account: BTreeMap<String, usize>,
    /// Accounts whose record must be sent after their holdings.
    open: BTreeSet<usize>,
    /// The adapter's own record, if it has one, and the codes that its accounts file lacks.
    feed_record: Option<usize>,
    unknown_codes: i64,
    /// Everything is being sent.
    is_loading: bool,
    /// Nanoseconds since 1970.
    loaded_at: Option<i64>,
}

impl Publisher {
    /// Attach to the ring that `hw-core` made at `path`.
    ///
    /// # Errors
    ///
    /// If there is no usable ring.
    pub fn open(path: &Path, source_id: u16) -> Result<Self, RingError> {
        let ring = ShmSpscProducer::open(path)?;
        let epoch = ring.register_adapter(now_ns());
        Ok(Self {
            path: path.into(),
            ring,
            epoch,
            source_id,
            instruments: Vec::new(),
            ids: BTreeMap::new(),
            last_heartbeat: Instant::now(),
            lost: false,
            incomplete: false,
            ring_is_used: epoch > 1,
            accounts: Vec::new(),
            by_account: BTreeMap::new(),
            open: BTreeSet::new(),
            feed_record: None,
            unknown_codes: 0,
            is_loading: false,
            loaded_at: None,
        })
    }

    pub fn set_incomplete(&mut self, incomplete: bool) {
        self.incomplete = incomplete;
    }

    /// Send a heartbeat when it is due, and notice a restart of `hw-core`.
    pub fn tick(&mut self) -> Tick {
        if self.last_heartbeat.elapsed() < HEARTBEAT {
            return Tick::Fine;
        }
        self.heartbeat();
        if self.ring.ring_replaced() {
            match ShmSpscProducer::open(&self.path) {
                Ok(ring) => self.ring = ring,
                // Tried again with the next heartbeat.
                Err(error) => {
                    warn!("cannot open the new ring of hw-core: {error}");
                    return Tick::Fine;
                }
            }
            self.epoch = self.ring.register_adapter(now_ns());
            for instrument in &mut self.instruments {
                instrument.has_book = false;
            }
            self.ring_is_used = false;
            info!("hw-core has restarted; sending everything again");
        } else if self.lost {
            info!("records were lost; sending everything again");
        } else {
            return Tick::Fine;
        }
        self.lost = false;
        for instrument in &mut self.instruments {
            instrument.registered = false;
            instrument.is_stale = false;
            instrument.shown = None;
            instrument.forget();
        }
        self.open.clear();
        for entry in &mut self.accounts {
            entry.update.forget();
        }
        Tick::SendAll
    }

    fn heartbeat(&mut self) {
        self.ring.heartbeat(now_ns());
        self.last_heartbeat = Instant::now();
    }

    /// Wait up to [`FULL_RING_WAIT`] for room. After a loss, drop everything until
    /// [`Publisher::tick`] asks for all of it again.
    fn push(&mut self, mut slot: BusSlot) {
        if self.lost {
            return;
        }
        slot.hdr.source = self.source_id;
        if self.incomplete {
            slot.hdr.flags |= flags::STALE;
        }
        if self.ring.push(slot) {
            return;
        }
        let start = Instant::now();
        while start.elapsed() < FULL_RING_WAIT {
            std::thread::sleep(FULL_RING_POLL);
            if self.last_heartbeat.elapsed() >= HEARTBEAT {
                self.heartbeat();
            }
            if self.ring.push(slot) {
                return;
            }
        }
        warn!("the ring to hw-core stays full; records are lost");
        self.lost = true;
    }

    /// Say what state the source as a whole is in.
    pub fn status(&mut self, status: SourceStatus) {
        // `push` sets the source.
        let slot = BusSlot::status(SourceId::Unknown, 0, status, 0, self.epoch, now_ns());
        self.push(slot);
    }

    /// Everything is sent. `complete` has the bits of [`hw_types::complete_load`].
    pub fn load_end(&mut self, complete: u64) {
        let slot = BusSlot::load_end(SourceId::Unknown, complete, self.epoch, now_ns());
        self.push(slot);
    }

    fn instrument_stale(&mut self, local_id: u32) {
        let status = SourceStatus::Stale;
        let slot = BusSlot::status(SourceId::Unknown, local_id, status, 1, self.epoch, now_ns());
        self.push(slot);
    }

    /// Mark the source and every instrument stale. The next update of an instrument sends all
    /// its values, which ends the mark.
    pub fn all_stale(&mut self) {
        self.status(SourceStatus::Stale);
        for index in 0..self.instruments.len() {
            self.mark_stale(index);
        }
        self.is_loading = false;
        self.open.clear();
        for entry in &mut self.accounts {
            entry.update.interrupt();
        }
    }

    /// The number of the instrument `path`, for the other functions.
    pub fn instrument(&mut self, path: &str, class: InstrumentClass) -> usize {
        if let Some(index) = self.ids.get(path) {
            return *index;
        }
        let account = account_of(path).map(|account| self.account(account));
        let index = self.instruments.len();
        self.instruments.push(Instrument {
            account,
            shown: None,
            path: path.into(),
            class,
            registered: false,
            names: Names::default(),
            has_names: true,
            sent: BTreeMap::new(),
            has_old_values: self.ring_is_used,
            book: None,
            has_book: self.ring_is_used,
            is_stale: true,
        });
        self.ids.insert(path.into(), index);
        index
    }

    /// The number of an account, new or known.
    fn account(&mut self, account: &str) -> usize {
        if let Some(index) = self.by_account.get(account) {
            return *index;
        }
        let record = self.instrument(&account_record(account), InstrumentClass::Unknown);
        let index = self.accounts.len();
        self.accounts.push(AccountEntry {
            record,
            update: AccountUpdate::default(),
            is_unsure: false,
        });
        self.by_account.insert(account.into(), index);
        index
    }

    /// Say whether something of the account `PRIV.<OWNER>.<ACCOUNT>` could not be published.
    pub fn set_unsure(&mut self, account: &str, is_unsure: bool) {
        let index = self.account(account);
        if let Some(entry) = self.accounts.get_mut(index) {
            if entry.is_unsure != is_unsure {
                entry.is_unsure = is_unsure;
                self.begin_update(index);
            }
        }
    }

    /// Say how many codes of the exchange the accounts file lacks. Makes the adapter's own
    /// record `PRIV.OPS.SOURCE_<ID>.FEED`.
    pub fn set_unknown_codes(&mut self, count: usize) {
        self.unknown_codes = i64::try_from(count).unwrap_or(i64::MAX);
        if self.feed_record.is_none() {
            let path = feed_record(self.source_id);
            self.feed_record = Some(self.instrument(&path, InstrumentClass::Unknown));
        }
    }

    /// Everything is sent from now until [`Publisher::end_updates`].
    pub fn begin_load(&mut self) {
        self.is_loading = true;
        for index in 0..self.accounts.len() {
            self.begin_update(index);
        }
    }

    /// Say that the holdings of the account are changing, unless that was said already.
    fn begin_update(&mut self, account: usize) {
        let Some(entry) = self.accounts.get_mut(account) else {
            return;
        };
        let (record, number) = (entry.record, entry.update.begin());
        if number.is_some() {
            self.open.insert(account);
            let status = self.is_loading.then_some(account_status::LOADING);
            let mut values = vec![(KEY_UPDATE_NO, number)];
            values.extend(status.map(|status| (KEY_STATUS, Some(status))));
            self.send_record(record, values);
        }
    }

    fn send_record(&mut self, record: usize, values: Vec<(KeyId, Option<i64>)>) {
        let update = Update {
            values,
            ..Update::default()
        };
        self.update(record, &update);
    }

    /// Everything that has changed is sent: send the records of the accounts, and that of the
    /// adapter.
    pub fn end_updates(&mut self) {
        if std::mem::take(&mut self.is_loading) {
            self.loaded_at = i64::try_from(now_ns()).ok();
        }
        let status_of = |is_unsure: bool| {
            if is_unsure {
                account_status::INCOMPLETE
            } else {
                account_status::COMPLETE
            }
        };
        let loaded_at = (KEY_LOADED_AT, self.loaded_at);
        for account in std::mem::take(&mut self.open) {
            let Some(entry) = self.accounts.get_mut(account) else {
                continue;
            };
            let status = status_of(self.incomplete || entry.is_unsure);
            let values = vec![
                (KEY_UPDATE_NO, entry.update.end()),
                (KEY_COUNT, Some(entry.update.live())),
                (KEY_STATUS, Some(status)),
                loaded_at,
            ];
            let record = entry.record;
            self.send_record(record, values);
        }
        if let Some(record) = self.feed_record {
            let is_unsure = self.incomplete || self.accounts.iter().any(|entry| entry.is_unsure);
            let values = vec![
                (KEY_COUNT, Some(self.unknown_codes)),
                (KEY_STATUS, Some(status_of(is_unsure))),
                loaded_at,
            ];
            self.send_record(record, values);
        }
    }

    /// Before a record of a holding.
    fn before_change(&mut self, index: usize) {
        let account = self.instruments.get(index).and_then(|i| i.account);
        if let Some(account) = account {
            self.begin_update(account);
        }
    }

    /// Count a holding by what `hw-core` has of it now.
    fn recount(&mut self, index: usize) {
        let Some(instrument) = self.instruments.get_mut(index) else {
            return;
        };
        let after = Some(if instrument.is_stale {
            Shown::Stale
        } else {
            Shown::Live
        });
        let before = std::mem::replace(&mut instrument.shown, after);
        let account = instrument.account;
        if let Some(entry) = account.and_then(|account| self.accounts.get_mut(account)) {
            entry.update.recount(before, after);
        }
    }

    /// Say what the exchange itself calls the instrument. Sent with its next record.
    pub fn set_names(&mut self, index: usize, names: &Names) {
        if let Some(instrument) = self.instruments.get_mut(index) {
            if instrument.names != *names {
                instrument.names.clone_from(names);
                instrument.has_names = false;
            }
        }
    }

    /// Mark one instrument stale, for example because the exchange no longer lists it.
    pub fn stale(&mut self, index: usize) {
        if self.instruments.get(index).is_some_and(|i| !i.is_stale) {
            self.before_change(index);
            self.mark_stale(index);
        }
    }

    fn mark_stale(&mut self, index: usize) {
        let Some(instrument) = self.instruments.get_mut(index) else {
            return;
        };
        if instrument.is_stale {
            return;
        }
        instrument.is_stale = true;
        instrument.forget();
        let registration = instrument.register(index);
        registration.into_iter().for_each(|slot| self.push(slot));
        self.instrument_stale(local_id(index));
        self.recount(index);
    }

    /// Send what differs from what was sent before.
    pub fn update(&mut self, index: usize, update: &Update) {
        let Some(instrument) = self.instruments.get_mut(index) else {
            return;
        };
        let decimals = update.decimals();
        let class = instrument.class;
        let values = instrument.changed_values(update);
        let ops = instrument.changed_levels(update, decimals);
        let is_new_name = !instrument.has_names;
        if values.is_empty() && ops.is_empty() && !is_new_name {
            return;
        }
        instrument.is_stale = false;
        self.before_change(index);
        let registration = self.instruments.get_mut(index).map(|i| i.register(index));
        let registration = registration.into_iter().flatten();
        registration.for_each(|slot| self.push(slot));
        self.send_values(index, class, update.ts_venue, &values);
        self.send_levels(index, update.ts_venue, decimals, &ops);
        self.recount(index);
    }

    /// Send a trade. Ignored if the instrument is stale or has never been sent.
    pub fn trade(&mut self, index: usize, trade: &Trade) {
        let Some(instrument) = self.instruments.get_mut(index) else {
            return;
        };
        if instrument.is_stale || !instrument.registered {
            return;
        }
        // `hw-core` takes both from the trade.
        instrument.sent.insert(KEY_LAST, Some(trade.price));
        instrument.sent.insert(KEY_QTY, Some(trade.quantity));
        self.push(BusSlot::trade(
            SourceId::Unknown,
            local_id(index),
            trade.ts_venue,
            now_ns(),
            trade.price,
            trade.quantity,
            trade.id,
            trade.aggressor,
            trade.decimals,
        ));
    }

    fn send_values(
        &mut self,
        index: usize,
        class: InstrumentClass,
        ts_venue: u64,
        values: &[(KeyId, i64)],
    ) {
        let ts_recv = now_ns();
        let mut chunks = values.chunks(MAX_KV_PAIRS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            self.push(BusSlot::kv_update(
                SourceId::Unknown,
                local_id(index),
                class,
                ts_venue,
                ts_recv,
                last_flag(chunks.peek().is_none()),
                chunk,
            ));
        }
    }

    fn send_levels(&mut self, index: usize, ts_venue: u64, decimals: u8, ops: &[BookLevelOp]) {
        let ts_recv = now_ns();
        let mut chunks = ops.chunks(MAX_BOOK_OPS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            self.push(BusSlot::book_delta(
                SourceId::Unknown,
                local_id(index),
                ts_venue,
                ts_recv,
                last_flag(chunks.peek().is_none()),
                decimals,
                0,
                chunk,
            ));
        }
    }
}

impl Update {
    fn decimals(&self) -> u8 {
        let known = self.values.iter().find(|(key, _)| *key == KEY_DECIMALS);
        let places = known.and_then(|(_, value)| *value);
        places
            .and_then(|places| u8::try_from(places).ok())
            .unwrap_or(0)
    }
}

impl Instrument {
    /// The registration and the names to send first, if `hw-core` does not have them.
    fn register(&mut self, index: usize) -> Vec<BusSlot> {
        let mut slots = Vec::new();
        if !self.registered {
            self.registered = true;
            self.has_names = self.names.is_empty();
            slots.extend(self.registration(index));
        }
        if !self.has_names {
            self.has_names = true;
            let id = local_id(index);
            let slot = BusSlot::name_info(SourceId::Unknown, id, &self.names, now_ns());
            if slot.is_none() {
                warn!("the names of {} are too long", self.path);
            }
            slots.extend(slot);
        }
        slots
    }

    fn registration(&self, index: usize) -> Option<BusSlot> {
        let id = local_id(index);
        let slot = BusSlot::path_reg(SourceId::Unknown, id, &self.path, self.class, now_ns());
        if slot.is_none() {
            warn!("the path {:?} is empty or too long", self.path);
        }
        slot
    }

    /// Send everything again with the next update. The keys stay, because a value that is gone
    /// by then must become 0.
    fn forget(&mut self) {
        for value in self.sent.values_mut() {
            *value = None;
        }
        self.book = None;
    }

    fn changed_values(&mut self, update: &Update) -> Vec<(KeyId, i64)> {
        let mut changed = Vec::new();
        for &(key, value) in &update.values {
            let is_old = self.has_old_values || self.sent.contains_key(&key);
            let Some(value) = value.or(is_old.then_some(0)) else {
                continue;
            };
            if self.sent.insert(key, Some(value)) != Some(Some(value)) {
                changed.push((key, value));
            }
        }
        changed
    }

    fn changed_levels(&mut self, update: &Update, decimals: u8) -> Vec<BookLevelOp> {
        let Some(levels) = &update.book else {
            return Vec::new();
        };
        let old = self.book.take().filter(|(places, _)| *places == decimals);
        let mut ops = Vec::new();
        if self.has_book && old.is_none() {
            ops.push(op(book_action::CLEAR_BOOK, (0, 0), 0));
            self.has_book = false;
        }
        let old = old.map(|(_, sent)| sent).unwrap_or_default();
        let gone = old.keys().filter(|level| !levels.contains_key(level));
        ops.extend(gone.map(|level| op(book_action::DELETE, *level, 0)));
        for (level, quantity) in levels {
            match old.get(level) {
                Some(before) if before == quantity => {}
                Some(_) => ops.push(op(book_action::CHANGE, *level, *quantity)),
                None => ops.push(op(book_action::NEW, *level, *quantity)),
            }
        }
        self.has_book |= !levels.is_empty();
        self.book = Some((decimals, levels.clone()));
        ops
    }
}

fn op(action: u8, (side, price): (u8, i64), qty: i64) -> BookLevelOp {
    BookLevelOp {
        price,
        qty,
        num_orders: 0,
        side,
        action,
        // Levels are found by their price.
        level: 0xFF,
        _pad: 0,
    }
}

/// `hw-core` wants ids from 1.
fn local_id(index: usize) -> u32 {
    u32::try_from(index).unwrap_or(u32::MAX).saturating_add(1)
}

fn last_flag(is_last: bool) -> u8 {
    if is_last {
        flags::LAST_IN_TXN
    } else {
        0
    }
}
