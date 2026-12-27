//! ASTS markets (equities, bonds and currency) to `hw-core`:
//! - `IDF` definitions, `ISF` status and `MSR` statistics become values of `MOEX.<BOARD>.<SYMBOL>`.
//! - The `OLR`/`OLS` order log becomes a book, added up per price here. Aggregated books
//!   (`OBR`/`OBS`) are still understood, but MOEX removed those feeds (User Guide, version 4.5).
//! - `TLR` trades are sent one by one and never merged.
//!
//! Field names are those of the FAST templates (`FIX50SP2-2025-Oct.xml`), values those of the
//! Market Data Multicast User Guide 5.1.1.
//!
//! The definition of an instrument has its price precision. What arrives before it is held back,
//! because prices with a guessed precision would be cut off. An instrument whose definition has no
//! precision is not published until one with it arrives. If a later definition has another
//! precision, everything is sent again in the new scale.

mod connection;
mod definition;
mod event;
mod held;
mod order_log;

use std::collections::BTreeMap;

use ahash::RandomState;
use hashbrown::{HashMap, HashSet};
use hw_fast::DecodedFastMsg;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_DECIMALS, KEY_LOTDIVIDER, KEY_LOTSIZE, KEY_MINSTEP, KEY_QTY_DECIMALS, KEY_TRADINGSTATUS,
};
use hw_types::{book_action, BookLevelOp, InstrumentClass, SourceId, SourceStatus};

use self::connection::Connection;
use self::definition::{Definition, Listing};
use self::event::{Context, Event, Feed, OrderEvent, SESSION_STATISTICS};
use self::held::{Held, ImageOrder};
use self::order_log::{Incomplete, OrderLog};
use crate::book::{BookUpdate, Side, CLEAR};
use crate::clock::now_ns;
use crate::fields::{number, text, venue_time, whole};
use crate::freshness::{Freshness, NumberingStart};
use crate::hub::{Decimals, HubRing, RingFull};
use crate::mapper::Content;
use crate::published::{is_outdated, Published, Scaling, UpdateKind};
use crate::recovery::{EmptyBook, Image, ImageHead, Origin, Queued, Recovery, Signal, Step};
use crate::stat::Stat;

/// What the entries of a book message are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AstsBookMode {
    /// Aggregated price levels (`OBR`/`OBS`), which MOEX does not send any more. Messages that
    /// are recognised as order log are still handled as such.
    Obr,
    /// Single orders (`OLR`/`OLS`), added up per price level here.
    Olr,
}

impl AstsBookMode {
    /// Anything but `olr` is `obr`.
    pub(crate) fn parse(raw: &str) -> Self {
        if raw.trim().eq_ignore_ascii_case("olr") {
            Self::Olr
        } else {
            Self::Obr
        }
    }
}

/// An instrument whose definition has arrived.
struct Instrument {
    published: Published,
    orders: OrderLog,
    statistics: Freshness,
}

impl Instrument {
    /// Take the scale of a definition from `ts_venue`. If it is a new one, everything that was
    /// published before is sent again in it. Returns `false` if the definition is outdated.
    fn rescale(
        &mut self,
        ring: &mut HubRing,
        depth: usize,
        decimals: Decimals,
        ts_venue: u64,
    ) -> bool {
        let old = self.published.decimals();
        match self.published.rescale(ring, decimals, ts_venue) {
            Scaling::Same => return true,
            Scaling::Outdated => return false,
            Scaling::New => {}
        }
        let mut ops = vec![CLEAR];
        if self.orders.is_empty() {
            // Of an aggregated feed, only the published levels are known.
            ops = self.published.rescaled_levels(old);
            self.orders.rescale(decimals);
        } else {
            self.orders.rescale(decimals);
            ops.extend(self.orders.best_levels(depth));
        }
        let update = BookUpdate {
            ts_venue,
            rpt_seq: 0,
            ops: &ops,
        };
        self.published.send_book(ring, depth, &update);
        true
    }
}

/// The fields of a market data message that hold for entries without their own.
struct Defaults<'a> {
    symbol: Option<&'a str>,
    board: Option<&'a str>,
    rpt_seq: u32,
}

/// What a market data message changes, to send one update for each instrument.
#[derive(Default)]
struct Batch {
    /// With the last `RptSeq`.
    books: BTreeMap<String, (u32, Vec<BookLevelOp>)>,
    stats: BTreeMap<String, Vec<Stat>>,
}

impl Batch {
    fn add_book(&mut self, path: String, rpt_seq: u32, ops: Vec<BookLevelOp>) {
        if !ops.is_empty() {
            let (last, all) = self.books.entry(path).or_default();
            *last = rpt_seq;
            all.extend(ops);
        }
    }
}

/// Turns the messages of the equities or the currency market into records for `hw-core`.
pub(crate) struct AstsFastMapper {
    book_mode: AstsBookMode,
    ring: HubRing,
    /// By path.
    defined: HashMap<String, Instrument, RandomState>,
    /// What arrived for instruments without a definition, by path.
    undefined: HashMap<String, Held, RandomState>,
    book_depth: usize,
    /// If the order log has a snapshot channel. By path.
    recovery: Option<Recovery<String, OrderEvent, ImageOrder>>,
    connection: Connection,
    numbering: NumberingStart,
}

impl AstsFastMapper {
    pub(crate) fn new(source: SourceId, book_mode: AstsBookMode, ring: ShmSpscProducer) -> Self {
        Self {
            book_mode,
            ring: HubRing::new(ring, source),
            defined: HashMap::default(),
            undefined: HashMap::default(),
            book_depth: hw_lvc::DEFAULT_BOOK_DEPTH,
            recovery: None,
            connection: Connection::default(),
            numbering: NumberingStart::default(),
        }
    }

    /// Levels per side that the feed carries, 1 to 50. The order log has no limit: there it is
    /// the depth of `hw-core`.
    pub(crate) fn with_book_depth(mut self, depth: usize) -> Self {
        self.book_depth = depth;
        self
    }

    pub(crate) fn ring(&self) -> &HubRing {
        &self.ring
    }

    pub(crate) fn ring_mut(&mut self) -> &mut HubRing {
        &mut self.ring
    }

    /// Register every instrument again and send all current values and complete books.
    pub(crate) fn resend(&mut self) -> Result<(), RingFull> {
        let instruments = self.defined.values().map(|inst| &inst.published);
        self.ring.resend_all(instruments)
    }

    /// The order log has a snapshot channel. Its books are not published before they are correct.
    pub(crate) fn enable_recovery(&mut self) {
        self.recovery = Some(Recovery::asts());
        self.ring.push_status(SourceStatus::ResyncBegin);
    }

    pub(crate) fn recovers_books(&self) -> bool {
        self.recovery.is_some()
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
        if signal == Signal::NewSession {
            self.clear_books();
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
        if self.recovers_books() {
            self.ring.announce(self.needs_snapshot());
        }
    }

    /// The content of this book is wrong. Without a snapshot channel nothing can repair it.
    fn distrust(&mut self, path: &String) {
        if let Some(recovery) = &mut self.recovery {
            recovery.distrust(path);
        }
    }

    /// Empty all books, because the exchange starts a new session.
    pub(crate) fn clear_books(&mut self) {
        for held in self.undefined.values_mut() {
            held.orders.clear();
        }
        for inst in self.defined.values_mut() {
            inst.orders.clear();
            let update = BookUpdate {
                ts_venue: now_ns(),
                rpt_seq: 0,
                ops: &[CLEAR],
            };
            inst.published
                .send_book(&mut self.ring, self.book_depth, &update);
        }
    }

    pub(crate) fn changes_statistics(msg: &DecodedFastMsg) -> bool {
        let is_change = msg.get_str("MessageType") == Some("X");
        is_change && Feed::of_template(&msg.template_name) == Feed::Statistics
    }

    /// Set the statistics of the last trading day to 0, because a new one starts with a message
    /// from `sent_ns`.
    pub(crate) fn restart_statistics(&mut self, sent_ns: u64) {
        self.numbering.restarted(sent_ns);
        for held in self.undefined.values_mut() {
            held.stats.clear();
            held.freshness = Freshness::default();
        }
        for inst in self.defined.values_mut() {
            inst.statistics = Freshness::default();
            let published = &mut inst.published;
            published.clear_values(&mut self.ring, now_ns(), &SESSION_STATISTICS);
        }
    }

    /// Replace a book by an image and the increments after it.
    fn install(&mut self, image: Image<String, ImageOrder, OrderEvent>, ts_venue: u64) {
        let Image { head, items, queue } = image;
        let rpt_seq = queue.last().map_or(head.rpt_seq, |q| q.rpt_seq);
        let path = head.key;
        let replayed = if let Some(inst) = self.defined.get_mut(&path) {
            inst.orders.clear();
            load(&mut inst.orders, items);
            let replayed = replay(queue, |OrderEvent { id, change }| {
                inst.orders.apply_silently(&id, &change)
            });
            if replayed.is_ok() {
                // Only the result is sent.
                let mut ops = vec![CLEAR];
                ops.extend(inst.orders.best_levels(self.book_depth));
                let update = BookUpdate {
                    ts_venue,
                    rpt_seq,
                    ops: &ops,
                };
                inst.published
                    .send_book(&mut self.ring, self.book_depth, &update);
            }
            replayed
        } else if self.ring.refused(&path) {
            Ok(())
        } else {
            let held = self.undefined.entry(path.clone()).or_default();
            held.orders = items.into_iter().collect();
            held.rpt_seq = rpt_seq;
            replay(queue, |order| held.hold_order(order, rpt_seq))
        };
        if replayed.is_err() {
            self.distrust(&path);
        }
    }

    /// Handle a decoded message.
    pub(crate) fn on_message(&mut self, msg: &DecodedFastMsg, origin: Origin) -> Content {
        let msg_type = msg.get_str("MessageType").unwrap_or_default();
        let ts_venue = venue_time(msg);
        if msg_type == "h" {
            return self.on_connection_status(msg, ts_venue);
        }
        if msg_type == "W" {
            self.on_image_status(msg, ts_venue);
        }
        if origin == Origin::Snapshot {
            if msg_type == "W" {
                self.on_image(msg, ts_venue);
            }
            return Content {
                books: true,
                ..Content::default()
            };
        }
        if matches!(msg_type, "f" | "X") {
            self.connection.on_data(ts_venue);
            self.ring.set_disconnected(self.connection.is_lost());
        }
        match msg_type {
            "d" => {
                let cycle_ns = match origin {
                    Origin::Replay(cycle_ns) => cycle_ns,
                    Origin::Direct | Origin::Increments(_) | Origin::Snapshot => None,
                };
                self.on_definition(msg, ts_venue, cycle_ns);
            }
            "f" => self.on_status(msg, ts_venue),
            "W" => return self.on_market_data(msg, ts_venue, UpdateKind::Snapshot, origin),
            "X" => return self.on_market_data(msg, ts_venue, UpdateKind::Change, origin),
            _ => {}
        }
        Content::default()
    }

    /// `TradingSessionStatus`, which every channel sends when the connection of the feed to the
    /// trading system changes.
    fn on_connection_status(&mut self, msg: &DecodedFastMsg, ts_venue: u64) -> Content {
        let Some(status) = msg.get_int("TradSesStatus") else {
            return Content::default();
        };
        let restart = self.connection.on_status(status, ts_venue);
        self.ring.set_disconnected(self.connection.is_lost());
        Content {
            restart,
            ..Content::default()
        }
    }

    /// Every image says too whether the feed is connected to the trading system.
    fn on_image_status(&mut self, msg: &DecodedFastMsg, ts_venue: u64) {
        if let Some(status) = msg.get_int("TradSesStatus") {
            self.connection.on_image(status, ts_venue);
            self.ring.set_disconnected(self.connection.is_lost());
        }
    }

    /// `ISF`: the trading status of an instrument.
    fn on_status(&mut self, msg: &DecodedFastMsg, ts_venue: u64) {
        let (Some(symbol), Some(board), Some(status)) = (
            text(msg, "Symbol"),
            text(msg, "TradingSessionID"),
            msg.get_int("SecurityTradingStatus"),
        ) else {
            return;
        };
        let path = canonical_path(board, symbol);
        if let Some(inst) = self.defined.get_mut(&path) {
            let stats = [Stat::whole(KEY_TRADINGSTATUS, status)];
            inst.published.send_status(&mut self.ring, ts_venue, &stats);
        } else if !self.ring.refused(&path) {
            self.undefined.entry(path).or_default().status = Some((status, ts_venue));
        } else {
            // The instrument is not published at all.
        }
    }

    /// `IDF`: a definition, which covers every board that the instrument is listed on.
    fn on_definition(&mut self, msg: &DecodedFastMsg, ts_venue: u64, cycle_ns: Option<u64>) {
        let Some(definition) = Definition::parse(msg, self.ring.source()) else {
            return;
        };
        for listing in &definition.listings {
            let path = canonical_path(listing.board, definition.symbol);
            let decimals = definition.decimals.map(|price| Decimals {
                price,
                qty: listing.size_decimals(),
            });
            if self.define(&path, decimals, definition.class, ts_venue) {
                self.release_status(&path, cycle_ns);
                self.send_definition(&path, &definition, listing, ts_venue, cycle_ns);
                self.release_held(&path, ts_venue);
            }
        }
    }

    /// Register an instrument, or take over its new scale. Returns `false` if the instrument
    /// cannot be registered or the definition is outdated. It must then be ignored.
    ///
    /// Without `decimals`, a new instrument stays undefined and its data is held on, and a known
    /// one keeps its scale.
    fn define(
        &mut self,
        path: &str,
        decimals: Option<Decimals>,
        class: InstrumentClass,
        ts_venue: u64,
    ) -> bool {
        if let Some(inst) = self.defined.get_mut(path) {
            let (ring, depth) = (&mut self.ring, self.book_depth);
            return decimals.is_none_or(|new| inst.rescale(ring, depth, new, ts_venue));
        }
        let Some(decimals) = decimals else {
            self.report_no_precision(path);
            return false;
        };
        let ring = &mut self.ring;
        let Some(published) = Published::register(ring, path, class, decimals, ts_venue) else {
            self.undefined.remove(path);
            return false;
        };
        let instrument = Instrument {
            published,
            orders: OrderLog::new(decimals),
            statistics: Freshness::default(),
        };
        self.defined.insert(path.to_string(), instrument);
        true
    }

    /// Write one line for each instrument.
    fn report_no_precision(&mut self, path: &str) {
        if self.ring.refused(path) {
            return;
        }
        let held = self.undefined.entry(path.to_string()).or_default();
        if !std::mem::replace(&mut held.reported, true) {
            eprintln!(
                "[hw-adapter-moex-fast] the definition of {path} has no price precision; the \
                 instrument is not published until one with it arrives"
            );
        }
    }

    /// Publish a trading status that arrived before the definition, unless the definition is newer.
    fn release_status(&mut self, path: &str, cycle_ns: Option<u64>) {
        let (Some(inst), Some(held)) = (self.defined.get_mut(path), self.undefined.get_mut(path))
        else {
            return;
        };
        let held_status = held.status.take();
        if let Some((status, ts)) = held_status.filter(|&(_, ts)| !is_outdated(ts, cycle_ns)) {
            let stats = [Stat::whole(KEY_TRADINGSTATUS, status)];
            inst.published.send_status(&mut self.ring, ts, &stats);
        }
    }

    fn send_definition(
        &mut self,
        path: &str,
        definition: &Definition<'_>,
        listing: &Listing<'_>,
        ts_venue: u64,
        cycle_ns: Option<u64>,
    ) {
        let Some(inst) = self.defined.get_mut(path) else {
            return;
        };
        let decimals = inst.published.decimals();
        let step = definition.price_step;
        let whole = |key| move |value| Stat::whole(key, value);
        let fractions = Some(i64::from(decimals.qty)).filter(|places| *places > 0);
        let mut stats = vec![Stat::whole(KEY_DECIMALS, decimals.price.into())];
        stats.extend(fractions.map(whole(KEY_QTY_DECIMALS)));
        stats.extend(step.map(|step| Stat::price(KEY_MINSTEP, step)));
        stats.extend(listing.lot_size.map(whole(KEY_LOTSIZE)));
        stats.extend(listing.lot_divider.map(whole(KEY_LOTDIVIDER)));
        stats.extend(listing.status.map(whole(KEY_TRADINGSTATUS)));
        inst.published
            .send_definition(&mut self.ring, ts_venue, cycle_ns, stats);
    }

    /// Publish what had arrived before the definition.
    fn release_held(&mut self, path: &str, ts_venue: u64) {
        let Some(inst) = self.defined.get_mut(path) else {
            return;
        };
        let Some(held) = self.undefined.remove(path) else {
            return;
        };
        let (ring, depth) = (&mut self.ring, self.book_depth);
        load(&mut inst.orders, held.orders);
        let update = BookUpdate {
            ts_venue,
            rpt_seq: held.rpt_seq,
            ops: &inst.orders.best_levels(depth),
        };
        inst.published
            .send_book_changes(ring, depth, UpdateKind::Change, &update);
        for trade in held.trades {
            inst.published.send_trade(ring, trade);
        }
        inst.statistics = held.freshness;
        let stats: Vec<_> = held.stats.into_values().collect();
        inst.published
            .send_changed_values(ring, ts_venue, UpdateKind::Change, &stats);
    }

    /// A message of the snapshot channel.
    fn on_image(&mut self, msg: &DecodedFastMsg, ts_venue: u64) {
        let (Some(symbol), Some(board), Some(entries), Some(recovery)) = (
            text(msg, "Symbol"),
            text(msg, "TradingSessionID"),
            msg.get_sequence("GroupMDEntries"),
            &mut self.recovery,
        ) else {
            return;
        };
        let head = ImageHead {
            key: canonical_path(board, symbol),
            last_seq: number(msg, "LastMsgSeqNumProcessed").unwrap_or(0),
            rpt_seq: number(msg, "RptSeq").unwrap_or(0),
        };
        let first = Some(number(msg, "RouteFirst") != Some(0));
        let last = number(msg, "LastFragment") != Some(0);
        let image = recovery.fragment(head, first, last, || {
            entries.iter().filter_map(image_order).collect()
        });
        if let Some(image) = image {
            self.install(image, ts_venue);
            self.announce();
        }
    }

    /// Books, trades and statistics.
    fn on_market_data(
        &mut self,
        msg: &DecodedFastMsg,
        ts_venue: u64,
        kind: UpdateKind,
        origin: Origin,
    ) -> Content {
        // All ASTS templates call it `GroupMDEntries`.
        let Some(entries) = msg
            .get_sequence("GroupMDEntries")
            .or_else(|| msg.get_sequence("MDEntries"))
        else {
            return Content::default();
        };
        let ctx = Context {
            ts_venue,
            kind,
            feed: Feed::of_template(&msg.template_name),
            book_mode: self.book_mode_of(&msg.template_name),
            has_indices: self.ring.source() == SourceId::FastAstsFond,
        };
        if ctx.feed == Feed::Statistics && !self.numbering.covers(origin) {
            return Content::default();
        }
        let defaults = Defaults {
            symbol: text(msg, "Symbol"),
            board: text(msg, "TradingSessionID"),
            rpt_seq: number(msg, "RptSeq").unwrap_or(0),
        };
        let is_book =
            |e: &DecodedFastMsg| matches!(e.get_str("MDEntryType"), Some("0" | "1" | "J"));
        let has_book =
            ctx.feed == Feed::Books && (entries.is_empty() || entries.iter().any(is_book));
        // Only the first message of a snapshot replaces the book.
        let is_first = msg.get_uint("RouteFirst") != Some(0);
        let mut batch = Batch::default();
        if kind == UpdateKind::Snapshot && has_book && is_first {
            self.start_snapshot(&defaults, &mut batch);
        }
        for entry in entries {
            self.on_entry(entry, &defaults, &ctx, origin, &mut batch);
        }
        self.send_batch(batch, &ctx);
        self.announce();
        Content {
            books: has_book,
            restart: false,
        }
    }

    fn book_mode_of(&self, template: &str) -> AstsBookMode {
        if template.starts_with("X-OLR") || template.starts_with("W-OLS") {
            AstsBookMode::Olr
        } else {
            self.book_mode
        }
    }

    /// A snapshot of a book begins, which does not come from a recovery.
    fn start_snapshot(&mut self, defaults: &Defaults<'_>, batch: &mut Batch) {
        let (Some(symbol), Some(board)) = (defaults.symbol, defaults.board) else {
            return;
        };
        let path = canonical_path(board, symbol);
        if let Some(held) = self.undefined.get_mut(&path) {
            held.orders.clear();
        }
        if let Some(inst) = self.defined.get_mut(&path) {
            inst.orders.clear();
            batch.add_book(path, defaults.rpt_seq, vec![CLEAR]);
        }
    }

    fn on_entry(
        &mut self,
        entry: &DecodedFastMsg,
        defaults: &Defaults<'_>,
        ctx: &Context,
        origin: Origin,
        batch: &mut Batch,
    ) {
        let symbol = text(entry, "Symbol").or(defaults.symbol);
        let board = text(entry, "TradingSessionID").or(defaults.board);
        let rpt_seq = whole(entry, "RptSeq")
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(defaults.rpt_seq);
        // In the other feeds `J` means that there are no trades or no statistics.
        let is_empty_book = ctx.kind == UpdateKind::Change
            && ctx.feed == Feed::Books
            && entry.get_str("MDEntryType") == Some("J");
        if is_empty_book {
            self.on_empty_book(symbol, board, origin, rpt_seq, batch);
            return;
        }
        // A symbol is an instrument only together with its board.
        let (Some(symbol), Some(board)) = (symbol, board) else {
            return;
        };
        let Some(event) = Event::parse(entry, ctx) else {
            return;
        };
        let path = canonical_path(board, symbol);
        let event = match (event, origin, &mut self.recovery) {
            (Event::Order(order), Origin::Increments(seq), Some(recovery)) => {
                match recovery.increment(&path, seq, rpt_seq, order) {
                    Step::Apply(order) => Event::Order(order),
                    Step::Nothing => return,
                }
            }
            (event, ..) => event,
        };
        if self.on_event(&path, event, (ctx.kind, rpt_seq), batch) == Err(Incomplete) {
            self.distrust(&path);
        }
    }

    fn on_event(
        &mut self,
        path: &str,
        event: Event,
        (kind, rpt_seq): (UpdateKind, u32),
        batch: &mut Batch,
    ) -> Result<(), Incomplete> {
        let Some(inst) = self.defined.get_mut(path) else {
            if self.ring.refused(path) {
                return Ok(());
            }
            let held = self.undefined.entry(path.to_string()).or_default();
            return held.hold(event, kind, rpt_seq);
        };
        let decimals = inst.published.decimals();
        match event {
            Event::Order(OrderEvent { id, change }) => {
                let ops = inst.orders.apply(&id, &change, self.book_depth)?;
                batch.add_book(path.to_string(), rpt_seq, ops);
            }
            Event::Level(level) => {
                batch.add_book(path.to_string(), rpt_seq, vec![level.op(decimals)]);
            }
            Event::Trade(trade) => inst.published.send_trade(&mut self.ring, trade),
            Event::Stats(stats) => {
                if inst.statistics.take(kind, rpt_seq) {
                    let all = batch.stats.entry(path.to_string()).or_default();
                    all.extend(stats);
                }
            }
        }
        Ok(())
    }

    /// `J`: a book is empty now, or all books of a board or of the market.
    fn on_empty_book(
        &mut self,
        symbol: Option<&str>,
        board: Option<&str>,
        origin: Origin,
        rpt_seq: u32,
        batch: &mut Batch,
    ) {
        let is_meant = |path: &str| match (symbol, board) {
            (Some(symbol), Some(board)) => path == canonical_path(board, symbol),
            (Some(symbol), None) => path.ends_with(&format!(".{}", upper(symbol))),
            (None, Some(board)) => path.starts_with(&canonical_path(board, "")),
            (None, None) => true,
        };
        if let (Origin::Increments(seq), Some(recovery)) = (origin, &mut self.recovery) {
            if let (Some(symbol), Some(board)) = (symbol, board) {
                if !recovery.emptied(&canonical_path(board, symbol), seq, rpt_seq) {
                    return;
                }
            } else {
                let all = symbol.is_none() && board.is_none();
                recovery.emptied_where(all, |path| is_meant(path));
            }
        }
        for (_, held) in self.undefined.iter_mut().filter(|(path, _)| is_meant(path)) {
            held.orders.clear();
        }
        for (path, inst) in self.defined.iter_mut().filter(|(path, _)| is_meant(path)) {
            inst.orders.clear();
            // The first orders of a book can be in this same message.
            if inst.published.has_book() || batch.books.contains_key(path) {
                batch.add_book(path.clone(), rpt_seq, vec![CLEAR]);
            }
        }
    }

    fn send_batch(&mut self, batch: Batch, ctx: &Context) {
        let (ring, depth) = (&mut self.ring, self.book_depth);
        for (path, (rpt_seq, ops)) in batch.books {
            if let Some(inst) = self.defined.get_mut(&path) {
                let update = BookUpdate {
                    ts_venue: ctx.ts_venue,
                    rpt_seq,
                    ops: &ops,
                };
                inst.published
                    .send_book_changes(ring, depth, ctx.kind, &update);
            }
        }
        for (path, stats) in batch.stats {
            if let Some(inst) = self.defined.get_mut(&path) {
                inst.published
                    .send_changed_values(ring, ctx.ts_venue, ctx.kind, &stats);
            }
        }
    }
}

fn upper(name: &str) -> String {
    name.trim().to_ascii_uppercase()
}

fn canonical_path(board: &str, symbol: &str) -> String {
    format!("MOEX.{}.{}", upper(board), upper(symbol))
}

/// An order in an image.
fn image_order(e: &DecodedFastMsg) -> Option<ImageOrder> {
    let side = Side::of_entry(e.get_str("MDEntryType")?)?;
    let OrderEvent { id, change } = OrderEvent::parse(e, side)?;
    if change.action != book_action::NEW {
        return None;
    }
    Some((id, change.result(None).ok()??))
}

/// Add orders whose price and size are known.
fn load(log: &mut OrderLog, orders: impl IntoIterator<Item = ImageOrder>) {
    for (id, order) in orders {
        log.insert(&id, order);
    }
}

/// Apply the increments after an image. An order whose price is missing does no harm if a later
/// increment has the price or deletes the order.
fn replay(
    queue: Vec<Queued<OrderEvent>>,
    mut apply: impl FnMut(OrderEvent) -> Result<(), Incomplete>,
) -> Result<(), Incomplete> {
    let mut incomplete: HashSet<String, RandomState> = HashSet::default();
    for Queued { entry, .. } in queue {
        let id = entry.id.clone();
        if apply(entry).is_ok() {
            incomplete.remove(&id);
        } else {
            incomplete.insert(id);
        }
    }
    if incomplete.is_empty() {
        Ok(())
    } else {
        Err(Incomplete)
    }
}
