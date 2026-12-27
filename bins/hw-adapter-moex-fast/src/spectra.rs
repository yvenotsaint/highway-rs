//! The SPECTRA derivatives market (FAST 9.0) to `hw-core`:
//! - `FUT-INFO` and `OPT-INFO` definitions become `MOEX.RFUD.<SYMBOL>` and `MOEX.ROPT.<SYMBOL>`.
//! - `FO-BOOK-5/20/50` become books. The full order log (`ORDERS-LOG`) is not supported.
//! - `FO-TRADES` trades are sent one by one and never merged.
//! - `SecurityStatus`, `SecurityMassStatus` and `SecurityDefinitionUpdateReport` change the
//!   trading status, the limits, the margin and the theoretical values of a definition.
//! - Statistics become values of the instrument, and index values become `MOEX.IDX.<SYMBOL>`.
//!   Their snapshots come in a loop, and trades in them are not repeated.

mod definition;

use std::collections::BTreeMap;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_fast::DecodedFastMsg;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_DECIMALS, KEY_HIGH, KEY_LAST, KEY_LOW, KEY_OPEN, KEY_OPENPOSITION, KEY_SETTLEPRICE,
};
use hw_types::{book_action, BookLevelOp, InstrumentClass, KeyId, SourceId, SourceStatus};

use self::definition::Definition;
use crate::book::{BookUpdate, PriceLevel, Side, CLEAR};
use crate::clock::now_ns;
use crate::fields::{number, order_count, scaled, spectra_clock, trade_time, venue_time};
use crate::freshness::{Freshness, NumberingStart};
use crate::hub::{aggressor, Decimals, HubRing, RingFull, Trade};
use crate::ladder::{Ladder, LadderEntry};
use crate::mapper::Content;
use crate::published::{is_outdated, Published, Scaling, UpdateKind};
use crate::recovery::{EmptyBook, Image, ImageHead, Origin, Recovery, Signal, Step};
use crate::stat::Stat;

/// Decimals of every index value.
const INDEX_DECIMALS: u8 = 2;
/// Messages of the order log and its snapshots. Their entries are single orders, not price
/// levels.
const ORDER_TEMPLATES: [&str; 2] = ["OrdersLogMessage", "BookMessage"];

/// Entries with statistics and index values.
const STATISTICS: [&str; 6] = ["3", "4", "6", "7", "8", "C"];

/// Statistics of one trading session. MOEX never sends that they are 0 again: the client has to
/// set them to 0 when a new session starts (specification 9.12, section 4.4).
const SESSION_STATISTICS: [KeyId; 5] = [
    KEY_OPEN,
    KEY_SETTLEPRICE,
    KEY_HIGH,
    KEY_LOW,
    KEY_OPENPOSITION,
];

struct Security {
    published: Published,
    /// `ExchangeTradingSessionID` of the statistics.
    session: Option<u32>,
    statistics: Freshness,
    /// The levels that `hw-core` has.
    shown: [Vec<PriceLevel>; 2],
}

impl Security {
    /// Take the session that a definition or a statistics entry belongs to. Returns whether it
    /// is a new one, which has no statistics yet. A definition can still have the last one.
    fn enter_session(&mut self, session: Option<u32>, ring: &mut HubRing, ts_venue: u64) -> bool {
        let last = self.session;
        self.session = last.max(session);
        let is_new = last.is_some() && self.session > last;
        if is_new {
            self.published
                .clear_values(ring, ts_venue, &SESSION_STATISTICS);
        }
        is_new
    }

    /// Remember the best levels of `book` as shown. Returns the levels that were shown before.
    fn show(&mut self, book: Option<&Ladder>, depth: usize) -> [Vec<PriceLevel>; 2] {
        let decimals = self.published.decimals().price;
        let new = Side::BOTH.map(|side| {
            let levels = book.map(|book| book.side(side)).unwrap_or_default();
            let shown = levels.iter().take(depth).filter_map(|level| {
                Some(PriceLevel {
                    price: scaled(level.px, decimals)?,
                    qty: level.qty,
                    num_orders: level.orders,
                })
            });
            shown.collect()
        });
        std::mem::replace(&mut self.shown, new)
    }

    /// The operations that turn the levels `shown_before` into those that are shown now. Levels go
    /// first, so that `hw-core` never has more than the depth of the book.
    fn changes_since(&self, shown_before: &[Vec<PriceLevel>; 2]) -> Vec<BookLevelOp> {
        let mut ops = Vec::new();
        for (side, (old, new)) in Side::BOTH
            .into_iter()
            .zip(shown_before.iter().zip(&self.shown))
        {
            let is_gone = |o: &&PriceLevel| new.iter().all(|n| n.price != o.price);
            ops.extend(old.iter().filter(is_gone).map(|l| l.delete_op(side)));
            let changed = new.iter().filter(|n| !old.contains(n));
            ops.extend(changed.map(|l| l.op(side, book_action::CHANGE)));
        }
        ops
    }
}

struct Index {
    published: Published,
    values: Freshness,
}

/// The head of a market data message. Its fields hold for entries without their own.
struct Head<'a> {
    kind: UpdateKind,
    origin: Origin,
    symbol: Option<&'a str>,
    security_id: Option<u64>,
    rpt_seq: u32,
    ts_venue: u64,
}

/// By `SecurityID`.
type Statistics = BTreeMap<u64, Vec<Stat>>;

/// What a market data message changes, to send one update for each instrument.
#[derive(Default)]
struct Batch {
    /// Books that changed, with the `RptSeq` of each change.
    books: Vec<(u64, u32)>,
    stats: Statistics,
}

/// The books that a change over several messages has reached so far. They are consistent only after
/// the last of these messages, so nothing of them is sent before.
#[derive(Default)]
struct Series {
    is_open: bool,
    /// With the `RptSeq` of each change.
    books: Vec<(u64, u32)>,
}

/// Turns the messages of the derivatives market into records for `hw-core`.
pub(crate) struct SpectraFastMapper {
    ring: HubRing,
    /// By `SecurityID`.
    securities: HashMap<u64, Security, RandomState>,
    /// Values of status messages for instruments without a definition, with their times.
    undefined: HashMap<u64, BTreeMap<KeyId, (Stat, u64)>, RandomState>,
    /// By symbol.
    indices: HashMap<String, Index, RandomState>,
    /// Price levels per side of the channel and of `hw-core`.
    book_depth: usize,
    /// By `SecurityID`, also before the definition with the price decimals arrives.
    books: HashMap<u64, Ladder, RandomState>,
    /// Price levels per side of the channel, once its entries have said it.
    channel_depth: Option<usize>,
    /// If the book channel has a snapshot channel.
    recovery: Option<Recovery<u64, LadderEntry, LadderEntry>>,
    series: Series,
    numbering: NumberingStart,
}

impl SpectraFastMapper {
    pub(crate) fn new(ring: ShmSpscProducer) -> Self {
        Self {
            ring: HubRing::new(ring, SourceId::FastSpectraFut),
            securities: HashMap::default(),
            undefined: HashMap::default(),
            indices: HashMap::default(),
            book_depth: hw_lvc::DEFAULT_BOOK_DEPTH,
            books: HashMap::default(),
            channel_depth: None,
            recovery: None,
            series: Series::default(),
            numbering: NumberingStart::default(),
        }
    }

    /// Levels per side that the feed carries, 1 to 50.
    pub(crate) fn with_book_depth(mut self, depth: usize) -> Self {
        self.book_depth = depth;
        self
    }

    fn depth(&self) -> usize {
        self.channel_depth.unwrap_or(self.book_depth)
    }

    /// `MarketDepth` of an entry.
    fn learn_depth(&mut self, depth: Option<u64>) {
        let depth = depth.and_then(|d| usize::try_from(d).ok());
        self.channel_depth = depth.or(self.channel_depth);
    }

    pub(crate) fn ring(&self) -> &HubRing {
        &self.ring
    }

    pub(crate) fn ring_mut(&mut self) -> &mut HubRing {
        &mut self.ring
    }

    /// Register every instrument again and send all current values and complete books.
    pub(crate) fn resend(&mut self) -> Result<(), RingFull> {
        let securities = self.securities.values().map(|s| &s.published);
        let indices = self.indices.values().map(|i| &i.published);
        self.ring.resend_all(securities.chain(indices))
    }

    /// The book channel has a snapshot channel. Books are not published before they are correct.
    pub(crate) fn enable_recovery(&mut self) {
        self.recovery = Some(Recovery::spectra());
        self.ring.push_status(SourceStatus::ResyncBegin);
    }

    pub(crate) fn recovers_books(&self) -> bool {
        self.recovery.is_some()
    }

    /// `J` and a snapshot without entries can also mean that there are no trades. A recovered
    /// book is emptied only by its own channels.
    fn can_empty_books(&self, origin: Origin) -> bool {
        match origin {
            Origin::Increments(_) | Origin::Snapshot => true,
            Origin::Direct => !self.recovers_books(),
            Origin::Replay(_) => false,
        }
    }

    /// Whether books wait for the snapshot channel.
    pub(crate) fn needs_snapshot(&self) -> bool {
        self.recovery.as_ref().is_some_and(|r| !r.synced())
    }

    pub(crate) fn on_signal(&mut self, signal: Signal) {
        let Some(recovery) = &mut self.recovery else {
            return;
        };
        let empty_books = recovery.on_signal(signal);
        match signal {
            Signal::NewSession => {
                self.series = Series::default();
                self.clear_books();
            }
            Signal::Loss(_) => self.end_series(now_ns()),
            Signal::Packet(_) | Signal::CycleStart | Signal::CycleBroken | Signal::CycleEnd => {}
        }
        for EmptyBook { key, queue } in empty_books {
            let image = Image {
                head: ImageHead::none(key),
                items: Vec::new(),
                queue,
            };
            self.install(image, now_ns());
        }
        self.announce();
    }

    /// Tell the clients when all books are correct, and when they are no longer.
    fn announce(&mut self) {
        // The books of an open series are sent when it ends.
        if self.recovers_books() && !self.series.is_open {
            self.ring.announce(self.needs_snapshot());
        }
    }

    pub(crate) fn changes_statistics(msg: &DecodedFastMsg) -> bool {
        let is_statistic = |e: &DecodedFastMsg| {
            let entry_type = e.get_str("MDEntryType");
            entry_type.is_some_and(|entry_type| STATISTICS.contains(&entry_type))
        };
        let entries = msg.get_sequence("MDEntries").unwrap_or_default();
        msg.get_str("MessageType") == Some("X") && entries.iter().any(is_statistic)
    }

    /// `RptSeq` starts again with a message from `sent_ns`. The values stay, because each of them
    /// says which session it belongs to.
    pub(crate) fn restart_statistics(&mut self, sent_ns: u64) {
        self.numbering.restarted(sent_ns);
        for security in self.securities.values_mut() {
            security.statistics = Freshness::default();
        }
        for index in self.indices.values_mut() {
            index.values = Freshness::default();
        }
    }

    /// Empty all books, because the exchange starts a new session.
    pub(crate) fn clear_books(&mut self) {
        self.books.clear();
        let has_book = |s: &Security| s.published.has_book();
        let shown = self.securities.iter().filter(|(_, s)| has_book(s));
        let mut shown: Vec<u64> = shown.map(|(id, _)| *id).collect();
        shown.sort_unstable();
        for security_id in shown {
            self.send_whole_book(security_id, now_ns(), 0);
        }
    }

    /// Replace a book by an image and the increments after it.
    fn install(&mut self, image: Image<u64, LadderEntry, LadderEntry>, ts_venue: u64) {
        let Image {
            head,
            items: mut levels,
            queue,
        } = image;
        let mut book = Ladder::default();
        // In this order, every level is the next one of its side.
        levels.sort_by_key(|entry| entry.level);
        let rpt_seq = queue.last().map_or(head.rpt_seq, |q| q.rpt_seq);
        let depth = self.depth();
        let applied = levels
            .into_iter()
            .chain(queue.into_iter().map(|q| q.entry))
            .try_for_each(|entry| book.apply(&entry, depth));
        self.books.insert(head.key, book);
        if applied.is_ok() && self.series.is_open {
            // The queue can have a part of the series.
            self.series.books.push((head.key, rpt_seq));
        } else if applied.is_ok() {
            self.send_whole_book(head.key, ts_venue, rpt_seq);
        } else if let Some(recovery) = &mut self.recovery {
            recovery.distrust(&head.key);
        } else {
            // Images come only with a recovery.
        }
    }

    /// Send a complete book, waiting for room in the ring.
    fn send_whole_book(&mut self, security_id: u64, ts_venue: u64, rpt_seq: u32) {
        let Some(security) = self.securities.get_mut(&security_id) else {
            return;
        };
        security.show(self.books.get(&security_id), self.book_depth);
        let mut ops = vec![CLEAR];
        ops.extend(security.changes_since(&<[Vec<PriceLevel>; 2]>::default()));
        let update = BookUpdate {
            ts_venue,
            rpt_seq,
            ops: &ops,
        };
        security
            .published
            .send_book(&mut self.ring, self.book_depth, &update);
    }

    /// Send what changed in a book.
    fn send_book_changes(&mut self, security_id: u64, ts_venue: u64, rpt_seq: u32) {
        let Some(security) = self.securities.get_mut(&security_id) else {
            return;
        };
        let old = security.show(self.books.get(&security_id), self.book_depth);
        let update = BookUpdate {
            ts_venue,
            rpt_seq,
            ops: &security.changes_since(&old),
        };
        security.published.send_book_changes(
            &mut self.ring,
            self.book_depth,
            UpdateKind::Change,
            &update,
        );
    }

    /// Handle a decoded message.
    pub(crate) fn on_message(&mut self, msg: &DecodedFastMsg, origin: Origin) -> Content {
        let msg_type = msg.get_str("MessageType").unwrap_or_default();
        let ts_venue = venue_time(msg);
        if origin == Origin::Snapshot {
            if msg_type == "W" && msg.template_name != "BookMessage" {
                self.on_image(msg, ts_venue);
            }
            return Content {
                books: true,
                ..Content::default()
            };
        }
        match msg_type {
            "d" => {
                let cycle_ns = match origin {
                    Origin::Replay(cycle_ns) => cycle_ns,
                    Origin::Direct | Origin::Increments(_) | Origin::Snapshot => None,
                };
                self.on_definition(msg, ts_venue, cycle_ns);
            }
            // The status of a group of instruments is an `f` too, but it has no `SecurityID`. MOEX
            // sends the status of each instrument as well.
            "f" | "BP" => self.on_status(msg, ts_venue),
            "CO" => {
                for status in msg.get_sequence("SecMassStatGrp").unwrap_or_default() {
                    self.on_status(status, ts_venue);
                }
            }
            "W" => return self.on_market_data(msg, ts_venue, UpdateKind::Snapshot, origin),
            "X" => return self.on_market_data(msg, ts_venue, UpdateKind::Change, origin),
            _ => {}
        }
        Content::default()
    }

    /// Values that have changed since the definition.
    fn on_status(&mut self, msg: &DecodedFastMsg, ts_venue: u64) {
        let Some(id) = security_id(msg) else {
            return;
        };
        let values = definition::changing_values(msg);
        if let Some(security) = self.securities.get_mut(&id) {
            let values: Vec<_> = values.collect();
            let ring = &mut self.ring;
            security.published.send_status(ring, ts_venue, &values);
        } else {
            let held = self.undefined.entry(id).or_default();
            held.extend(values.map(|value| (value.key, (value, ts_venue))));
        }
    }

    /// Publish what came before the definition, unless the definition is newer.
    fn release_status(&mut self, id: u64, cycle_ns: Option<u64>) {
        let (Some(security), Some(held)) =
            (self.securities.get_mut(&id), self.undefined.remove(&id))
        else {
            return;
        };
        let published = &mut security.published;
        for (value, ts_venue) in held.into_values() {
            if !is_outdated(ts_venue, cycle_ns) {
                published.send_status(&mut self.ring, ts_venue, &[value]);
            }
        }
    }

    fn on_definition(&mut self, msg: &DecodedFastMsg, ts_venue: u64, cycle_ns: Option<u64>) {
        let Some(definition) = Definition::parse(msg) else {
            return;
        };
        let id = definition.security_id;
        let decimals = definition.decimals.map(Decimals::of_price);
        let is_new = !self.securities.contains_key(&id);
        if is_new && !self.register(definition, ts_venue) {
            return;
        }
        let scaling = self.rescale(id, decimals, ts_venue);
        if scaling == Scaling::Outdated {
            return;
        }
        self.release_status(id, cycle_ns);
        if let Some(security) = self.securities.get_mut(&id) {
            let session = number(msg, "ExchangeTradingSessionID");
            security.enter_session(session, &mut self.ring, ts_venue);
            let stats = definition::values(msg, security.published.decimals());
            let ring = &mut self.ring;
            security
                .published
                .send_definition(ring, ts_venue, cycle_ns, stats);
        }
        let is_in_series = self.series.books.iter().any(|(book, _)| *book == id);
        if scaling == Scaling::New || (is_new && !is_in_series) {
            // The book of a new instrument can have started before.
            self.send_whole_book(id, ts_venue, 0);
        }
    }

    /// Take the scale of a definition from `ts_venue`.
    fn rescale(&mut self, id: u64, decimals: Option<Decimals>, ts_venue: u64) -> Scaling {
        let (Some(security), Some(decimals)) = (self.securities.get_mut(&id), decimals) else {
            return Scaling::Same;
        };
        let ring = &mut self.ring;
        security.published.rescale(ring, decimals, ts_venue)
    }

    /// Returns `false` if the instrument cannot be registered.
    fn register(&mut self, definition: Definition, ts_venue: u64) -> bool {
        let Definition {
            security_id,
            path,
            class,
            decimals,
        } = definition;
        let decimals = Decimals::of_price(decimals.unwrap_or(0));
        let ring = &mut self.ring;
        let Some(published) = Published::register(ring, &path, class, decimals, ts_venue) else {
            return false;
        };
        let security = Security {
            published,
            session: None,
            statistics: Freshness::default(),
            shown: Default::default(),
        };
        self.securities.insert(security_id, security);
        true
    }

    /// A message of the snapshot channel.
    fn on_image(&mut self, msg: &DecodedFastMsg, ts_venue: u64) {
        let (Some(security_id), Some(entries)) = (security_id(msg), msg.get_sequence("MDEntries"))
        else {
            return;
        };
        self.learn_depth(entries.iter().find_map(|e| e.get_uint("MarketDepth")));
        let Some(recovery) = &mut self.recovery else {
            return;
        };
        let head = ImageHead {
            key: security_id,
            last_seq: number(msg, "LastMsgSeqNumProcessed").unwrap_or(0),
            rpt_seq: number(msg, "RptSeq").unwrap_or(0),
        };
        // Without this field the message is the whole image.
        let (first, last) = match number(msg, "LastFragment") {
            None => (Some(true), true),
            Some(flag) => (None, flag != 0),
        };
        let levels = || entries.iter().filter_map(book_entry).collect();
        if let Some(image) = recovery.fragment(head, first, last, levels) {
            self.install(image, ts_venue);
            self.announce();
        }
    }

    /// Books, trades, statistics and index values.
    fn on_market_data(
        &mut self,
        msg: &DecodedFastMsg,
        ts_venue: u64,
        kind: UpdateKind,
        origin: Origin,
    ) -> Content {
        if ORDER_TEMPLATES.contains(&msg.template_name.as_str()) {
            return Content::default();
        }
        let Some(entries) = msg.get_sequence("MDEntries") else {
            return Content::default();
        };
        let head = Head {
            kind,
            origin,
            symbol: msg.get_str("Symbol"),
            security_id: security_id(msg),
            rpt_seq: number(msg, "RptSeq").unwrap_or(0),
            ts_venue,
        };
        // Statistics and trades have snapshots too, which say nothing about the book.
        let has = |types: &[&str]| {
            let mut entry_types = entries.iter().filter_map(|e| e.get_str("MDEntryType"));
            entry_types.any(|entry_type| types.contains(&entry_type))
        };
        let is_empty_book = entries.is_empty() || has(&["J"]);
        let has_book = has(&["0", "1"]) || (is_empty_book && self.can_empty_books(origin));
        let replaced = head
            .security_id
            .filter(|_| kind == UpdateKind::Snapshot && has_book);
        if let Some(id) = replaced {
            self.books.entry(id).or_default().clear();
        }
        let mut batch = Batch::default();
        for entry in entries {
            self.on_entry(entry, &head, &mut batch);
        }
        match kind {
            UpdateKind::Change => {
                // Other channels have series of their own.
                if has_book {
                    self.series.is_open = number(msg, "LastFragment") == Some(0);
                }
                self.extend_series(batch.books, ts_venue);
            }
            UpdateKind::Snapshot => {
                if let Some(id) = replaced {
                    self.send_whole_book(id, ts_venue, head.rpt_seq);
                }
            }
        }
        self.send_statistics(batch.stats, ts_venue, kind);
        self.announce();
        Content {
            books: has_book,
            restart: false,
        }
    }

    fn send_statistics(&mut self, stats: Statistics, ts_venue: u64, kind: UpdateKind) {
        let ring = &mut self.ring;
        for (id, values) in stats {
            if let Some(security) = self.securities.get_mut(&id) {
                let published = &mut security.published;
                published.send_changed_values(ring, ts_venue, kind, &values);
            }
        }
    }

    /// Take the books that a message has changed, and send them unless more is to come.
    fn extend_series(&mut self, changed: Vec<(u64, u32)>, ts_venue: u64) {
        self.series.books.extend(changed);
        if !self.series.is_open {
            self.end_series(ts_venue);
        }
    }

    /// Send the last state of each book of a series that is over, or whose other messages are lost.
    /// A book that waits for an image is not sent.
    pub(crate) fn end_series(&mut self, ts_venue: u64) {
        let changed = std::mem::take(&mut self.series).books;
        let mut sent: Vec<u64> = Vec::new();
        for (id, rpt_seq) in changed.into_iter().rev() {
            let is_correct = self.recovery.as_ref().is_none_or(|r| r.is_live(&id));
            if is_correct && !sent.contains(&id) {
                self.send_book_changes(id, ts_venue, rpt_seq);
                sent.push(id);
            }
        }
    }

    fn on_entry(&mut self, entry: &DecodedFastMsg, head: &Head<'_>, batch: &mut Batch) {
        let entry_type = entry.get_str("MDEntryType").unwrap_or_default();
        if entry_type == "3" {
            self.on_index_value(entry, head);
            return;
        }
        let id = entry.get_uint("SecurityID").or(head.security_id);
        let id = id.filter(|&id| id > 0);
        let rpt_seq = number(entry, "RptSeq").unwrap_or(head.rpt_seq);
        if entry_type == "J" {
            if self.can_empty_books(head.origin) {
                let emptied = self.on_empty_book(id, head.origin, rpt_seq);
                batch
                    .books
                    .extend(emptied.into_iter().map(|book| (book, rpt_seq)));
            }
            return;
        }
        let Some(id) = id else {
            return;
        };
        if let Some(level) = book_entry(entry) {
            self.learn_depth(entry.get_uint("MarketDepth"));
            if self.on_book_entry(id, level, head.origin, rpt_seq) {
                batch.books.push((id, rpt_seq));
            }
        } else if let Some(security) = self.securities.get_mut(&id) {
            if entry_type == "2" {
                // A snapshot repeats the trades of the day again and again.
                let new = trade(entry, head.ts_venue).filter(|_| head.kind == UpdateKind::Change);
                if let Some(trade) = new {
                    security.published.send_trade(&mut self.ring, trade);
                }
            } else if let Some(stat) = statistic(entry, entry_type) {
                let session = number(entry, "ExchangeTradingSessionID");
                if security.enter_session(session, &mut self.ring, head.ts_venue) {
                    batch.stats.remove(&id);
                }
                let is_over = session.is_some() && session < security.session;
                let is_old = !self.numbering.covers(head.origin)
                    || !security.statistics.take(head.kind, rpt_seq);
                if !is_over && !is_old {
                    batch.stats.entry(id).or_default().push(stat);
                }
            } else {
                // Nothing that is published.
            }
        } else {
            // Without its definition, the prices of the instrument have no scale.
        }
    }

    /// Every new index value is sent, also an unchanged one.
    fn on_index_value(&mut self, entry: &DecodedFastMsg, head: &Head<'_>) {
        let (Some(symbol), Some(price)) = (
            entry.get_str("Symbol").or(head.symbol),
            entry.get_decimal("MDEntryPx"),
        ) else {
            return;
        };
        let symbol = symbol.trim().to_ascii_uppercase();
        if !self.indices.contains_key(&symbol) {
            let path = format!("MOEX.IDX.{symbol}");
            let class = InstrumentClass::Unknown;
            let decimals = Decimals::of_price(INDEX_DECIMALS);
            let index = Published::register(&mut self.ring, &path, class, decimals, 0);
            self.indices.extend(index.map(|published| {
                let values = Freshness::default();
                (symbol.clone(), Index { published, values })
            }));
        }
        let Some(index) = self.indices.get_mut(&symbol) else {
            return;
        };
        let rpt_seq = number(entry, "RptSeq").unwrap_or(head.rpt_seq);
        if !self.numbering.covers(head.origin) || !index.values.take(head.kind, rpt_seq) {
            return;
        }
        let stats = [
            Stat::whole(KEY_DECIMALS, INDEX_DECIMALS.into()),
            Stat::price(KEY_LAST, price),
        ];
        let (ring, ts_venue) = (&mut self.ring, head.ts_venue);
        match head.kind {
            UpdateKind::Change => index.published.send_values(ring, ts_venue, &stats),
            UpdateKind::Snapshot => {
                let published = &mut index.published;
                published.send_changed_values(ring, ts_venue, head.kind, &stats);
            }
        }
    }

    /// `J`: one book is empty now, or all of them. Returns which ones.
    fn on_empty_book(&mut self, id: Option<u64>, origin: Origin, rpt_seq: u32) -> Vec<u64> {
        let Some(id) = id else {
            if let Some(recovery) = &mut self.recovery {
                recovery.emptied_where(true, |_| true);
            }
            self.books.values_mut().for_each(Ladder::clear);
            return self.books.keys().copied().collect();
        };
        if let (Origin::Increments(seq), Some(recovery)) = (origin, &mut self.recovery) {
            if !recovery.emptied(&id, seq, rpt_seq) {
                return Vec::new();
            }
        }
        self.books.entry(id).or_default().clear();
        vec![id]
    }

    /// A bid or an offer. Returns whether the book changed.
    fn on_book_entry(&mut self, id: u64, entry: LadderEntry, origin: Origin, rpt_seq: u32) -> bool {
        let depth = self.depth();
        let (Origin::Increments(seq), Some(recovery)) = (origin, &mut self.recovery) else {
            let book = self.books.entry(id).or_default();
            // Nothing can repair this book, so keep as much of it as possible.
            return book.apply(&entry, depth).is_ok() || book.apply_by_price(&entry, depth).is_ok();
        };
        let Step::Apply(entry) = recovery.increment(&id, seq, rpt_seq, entry) else {
            return false;
        };
        let book = self.books.entry(id).or_default();
        let fits = book.apply(&entry, depth).is_ok();
        if !fits {
            recovery.distrust(&id);
        }
        fits
    }
}

fn security_id(msg: &DecodedFastMsg) -> Option<u64> {
    msg.get_uint("SecurityID").filter(|&id| id > 0)
}

/// A bid or an offer in an increment or in an image.
fn book_entry(e: &DecodedFastMsg) -> Option<LadderEntry> {
    let action = e.get_uint("MDUpdateAction");
    let level = e.get_uint("MDPriceLevel");
    Some(LadderEntry {
        action: action.map_or(Some(book_action::NEW), |a| u8::try_from(a).ok())?,
        side: Side::of_entry(e.get_str("MDEntryType")?)?,
        level: level.and_then(|l| usize::try_from(l).ok()),
        px: e.get_decimal("MDEntryPx"),
        qty: e.get_int("MDEntrySize").unwrap_or(0),
        orders: order_count(e),
    })
}

/// `TrdType` of a trade in the order book. The others were agreed outside of it (22, 2001, 2002),
/// or are no trades at all but bookings, such as the exercise of an option (45).
const MARKET_TRADE: i64 = 0;

/// A new trade in the order book. `None` for any other kind, whose price is not one of the market.
fn trade(e: &DecodedFastMsg, sent_ns: u64) -> Option<Trade> {
    let action = e.get_uint("MDUpdateAction");
    let is_new = action.is_none_or(|action| action == u64::from(book_action::NEW));
    let is_market = e.get_int("TrdType").unwrap_or(MARKET_TRADE) == MARKET_TRADE;
    if !is_new || !is_market {
        return None;
    }
    Some(Trade {
        px: e.get_decimal("MDEntryPx")?,
        qty: (e.get_int("MDEntrySize").unwrap_or(0), 0),
        id: e.get_uint("MDEntryID").unwrap_or(0),
        aggressor: aggressor(e.get_str("OrderSide").or_else(|| e.get_str("Side"))),
        ts_venue: trade_time(e, sent_ns, spectra_clock),
    })
}

fn statistic(e: &DecodedFastMsg, entry_type: &str) -> Option<Stat> {
    let key = match entry_type {
        "4" => KEY_OPEN,
        "6" => KEY_SETTLEPRICE,
        "7" => KEY_HIGH,
        "8" => KEY_LOW,
        "C" => return Some(Stat::whole(KEY_OPENPOSITION, e.get_int("MDEntrySize")?)),
        _ => return None,
    };
    Some(Stat::price(key, e.get_decimal("MDEntryPx")?))
}
