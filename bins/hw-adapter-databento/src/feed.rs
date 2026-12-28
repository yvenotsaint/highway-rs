#![forbid(unsafe_code)]

//! From the records of Databento to records for `hw-core`.

use std::collections::BTreeMap;

use ahash::RandomState;
use dbn::prelude::*;
use dbn::{
    Action, BidAskPair, Cmbp1Msg, ConsolidatedBidAskPair, ErrorCode, InstrumentDefMsg, MboMsg,
    Mbp10Msg, Mbp1Msg, OhlcvMsg, RType, RecordRef, RecordRefEnum, Schema, SecurityUpdateAction,
    Side, StatMsg, StatusMsg, SymbolMappingMsg, SystemCode, UNDEF_TIMESTAMP,
};
use hashbrown::{HashMap, HashSet};
use hw_crypto::{matches_pattern, now_ns, CryptoShmPublisher};
use hw_types::keys::{KEY_LAST, KEY_OPENPOSITION, KEY_QTY, KEY_TIME};
use hw_types::{InstrumentClass, KeyId, SourceStatus};
use log::{info, warn};

use crate::book::{changes, Level, Levels, OrderBook, Step};
use crate::facts::{self, Fact};
use crate::market::{board, hashed, Market, VenueId};
use crate::plan::Plan;
use crate::price::{exact, size, time};

/// Exchanges write the end of the last trading day in different ways, some as its first moment.
const AFTER_EXPIRY_NS: u64 = 24 * 3600 * 1_000_000_000;

/// Names in one line of the log.
const MAX_NAMES: usize = 10;

/// Which of the instruments that Databento sends are published.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Choice {
    /// A `*` stands for any characters. All instruments if there are none.
    pub(crate) patterns: Vec<String>,
    pub(crate) max: usize,
    /// Levels on each side of a book.
    pub(crate) depth: usize,
}

/// What a record says about the session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Note {
    Nothing,
    /// Nothing else is waiting to be sent.
    Heartbeat,
    /// The past of one schema has come as a whole.
    ReplayCompleted,
    Error(ErrorCode, String),
}

/// An instrument as Databento defines it.
struct Listing {
    raw: String,
    board: &'static str,
    class: InstrumentClass,
    symbol: String,
    decimals: u8,
    refs: Vec<(KeyId, i64)>,
    expires: Option<u64>,
    /// Listed while the session runs, so its book starts empty.
    is_new: bool,
    /// The numbers under which its venues are published.
    paths: Vec<(VenueId, u32)>,
}

/// What was published under one number.
struct Track {
    decimals: u8,
    path: String,
    /// The book that `hw-core` has.
    shown: Levels,
    /// Best prices have come.
    is_quoted: bool,
    /// They have come in this session.
    is_current: bool,
    /// Databento says that they may be wrong.
    is_doubtful: bool,
    /// No best prices ever come, so anything makes the instrument live.
    needs_no_quote: bool,
    /// Prices that did not fit have been reported.
    has_warned: bool,
    /// Time of the last trade, and how many had it.
    last_trade: (u64, u32),
    /// In a replay: the trades up to here were published before.
    repeated: Option<(u64, u32)>,
}

impl Track {
    /// Whether the replay sends a trade again.
    fn is_repeat(&mut self, ts: u64) -> bool {
        let Some((until, left)) = &mut self.repeated else {
            return false;
        };
        if ts != *until {
            return ts < *until;
        }
        let is_repeat = *left > 0;
        *left = left.saturating_sub(1);
        is_repeat
    }

    fn remember_trade(&mut self, ts: u64) {
        let (last, count) = &mut self.last_trade;
        if ts > *last {
            (*last, *count) = (ts, 1);
        } else if ts == *last {
            *count = count.saturating_add(1);
        } else {
            // Out of order. The replay sends it before the last one.
        }
    }
}

/// The fields of a trade in any schema.
struct Trade {
    ts: u64,
    price: i64,
    size: u32,
    side: Option<Side>,
    sequence: u32,
}

pub(crate) struct Feed {
    publisher: CryptoShmPublisher,
    market: Market,
    plan: Plan,
    choice: Choice,
    next_listing: u32,
    listings: BTreeMap<u32, Listing>,
    by_symbol: HashMap<String, u32, RandomState>,
    /// Second and third part of the paths, so that no two instruments share one.
    taken: HashSet<(&'static str, String), RandomState>,
    /// The names of Databento's numbers, which are different in the next session.
    names: BTreeMap<u32, String>,
    /// The listings of Databento's numbers.
    by_id: HashMap<u32, u32, RandomState>,
    left_out: HashSet<u32, RandomState>,
    tracks: BTreeMap<u32, Track>,
    books: HashMap<(u32, u16), OrderBook, RandomState>,
    /// What comes is from now. Before, the past comes.
    is_live: bool,
    is_file: bool,
    wants_new_books: bool,
    /// All definitions have come, so an unknown instrument has really just been listed.
    knows_all: bool,
    last_seen: u64,
}

impl Feed {
    pub(crate) fn new(
        publisher: CryptoShmPublisher,
        market: Market,
        plan: Plan,
        choice: Choice,
    ) -> Self {
        Self {
            publisher,
            market,
            plan,
            choice,
            next_listing: 1,
            listings: BTreeMap::new(),
            by_symbol: HashMap::with_hasher(RandomState::new()),
            taken: HashSet::with_hasher(RandomState::new()),
            names: BTreeMap::new(),
            by_id: HashMap::with_hasher(RandomState::new()),
            left_out: HashSet::with_hasher(RandomState::new()),
            tracks: BTreeMap::new(),
            books: HashMap::with_hasher(RandomState::new()),
            is_live: false,
            is_file: false,
            wants_new_books: false,
            knows_all: false,
            last_seen: 0,
        }
    }

    pub(crate) fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.publisher
    }

    pub(crate) fn plan(&self) -> &Plan {
        &self.plan
    }

    /// The records come from a file with this `plan`. The instruments of files before stay.
    pub(crate) fn begin_file(&mut self, plan: Plan) {
        self.is_file = true;
        self.is_live = true;
        self.plan = plan;
        self.books.clear();
        self.publisher.offline();
    }

    /// The time of the newest record, for the start of a replay. `None` if nothing has come.
    pub(crate) fn last_seen(&self) -> Option<u64> {
        (self.last_seen > 0).then_some(self.last_seen)
    }

    /// Whether a book is broken and only a new session loads it again.
    pub(crate) fn wants_new_books(&self) -> bool {
        self.wants_new_books
    }

    /// Databento gives the instruments new numbers. What comes until [`Feed::go_live`] is past.
    pub(crate) fn begin_session(&mut self) {
        self.is_live = false;
        self.wants_new_books = false;
        self.knows_all = false;
        self.names.clear();
        self.by_id.clear();
        self.left_out.clear();
        self.books.clear();
        for listing in self.listings.values_mut() {
            // This session has a snapshot for it.
            listing.is_new = false;
        }
        for track in self.tracks.values_mut() {
            track.is_current = false;
            track.repeated = Some(track.last_trade);
        }
        self.drop_expired();
        self.publisher.emit_status(SourceStatus::ResyncBegin);
    }

    /// The past is over. `has_no_gap` says that everything since the last session has come, and
    /// `knows_all` that all definitions have.
    pub(crate) fn go_live(&mut self, has_no_gap: bool, knows_all: bool) {
        self.is_live = true;
        self.knows_all = knows_all;
        self.publisher.connected();
        let keeps_quotes = has_no_gap && self.plan.book != Some(Schema::Mbo);
        for (local_id, track) in &mut self.tracks {
            track.repeated = None;
            let is_known = keeps_quotes && track.is_quoted && !track.is_doubtful;
            if track.needs_no_quote || track.is_current || is_known {
                self.publisher.emit_book_ops(*local_id, 0, 0, &[]);
            }
        }
        // Only numbers with a listing can still get a book.
        let Self { books, by_id, .. } = self;
        books.retain(|(id, _), _| by_id.contains_key(id));
        self.publisher.emit_status(SourceStatus::ResyncEnd);
        self.publisher.emit_status(SourceStatus::Online);
        self.report();
    }

    pub(crate) fn connection_lost(&mut self) {
        self.is_live = false;
        self.publisher.connection_lost(true);
    }

    fn report(&self) {
        let (count, left_out) = (self.listings.len(), self.left_out.len());
        info!("[databento] {count} instruments; {left_out} left out by --max-instruments");
        let is_missing = |raw: &&String| !self.by_symbol.contains_key(*raw) && self.takes(raw);
        let missing: Vec<_> = self.names.values().filter(is_missing).collect();
        if left_out == 0 && !missing.is_empty() {
            let names: Vec<_> = missing.iter().take(MAX_NAMES).collect();
            let without = missing.len();
            warn!("[databento] no definition for {without} instruments, such as {names:?}");
        }
    }

    pub(crate) fn on_record(&mut self, record: RecordRef<'_>) -> Note {
        let Ok(record) = record.as_enum() else {
            // A kind of record that is newer than this program.
            return Note::Nothing;
        };
        self.see(record);
        match record {
            RecordRefEnum::Mbo(msg) => self.on_order(msg),
            RecordRefEnum::Mbp10(msg) => self.on_depth(msg),
            RecordRefEnum::Mbp1(msg) => self.on_best(msg),
            RecordRefEnum::Cmbp1(msg) => self.on_best_of_all(msg),
            RecordRefEnum::Trade(msg) => {
                self.on_trade(Schema::Trades, Ok(Action::Trade), &msg.hd, &msg.trade());
            }
            RecordRefEnum::Bbo(msg) => {
                self.on_levels(&msg.hd, msg.flags, msg.sequence, &msg.levels);
                self.on_last(&msg.hd, msg.price, msg.size);
            }
            RecordRefEnum::Cbbo(msg) => {
                self.on_levels(&msg.hd, msg.flags, 0, &msg.levels);
                self.on_last(&msg.hd, msg.price, msg.size);
            }
            RecordRefEnum::InstrumentDef(msg) => self.on_definition(msg),
            RecordRefEnum::SymbolMapping(msg) => self.on_mapping(msg),
            RecordRefEnum::Stat(msg) => self.on_statistic(msg),
            RecordRefEnum::Status(msg) => self.on_status(msg),
            RecordRefEnum::Ohlcv(msg) => self.on_bar(msg),
            RecordRefEnum::Imbalance(_) => {}
            RecordRefEnum::Error(msg) => {
                let code = msg.code().unwrap_or(ErrorCode::Unset);
                return Note::Error(code, msg.err().unwrap_or_default().to_owned());
            }
            RecordRefEnum::System(msg) => return system_note(msg),
        }
        Note::Nothing
    }

    fn on_depth(&mut self, msg: &Mbp10Msg) {
        self.on_levels(&msg.hd, msg.flags, msg.sequence, &msg.levels);
        self.on_trade(Schema::Mbp10, msg.action(), &msg.hd, &msg.trade());
    }

    /// A record of `mbp-1` or `tbbo`, which look the same. The plan has only one of them.
    fn on_best(&mut self, msg: &Mbp1Msg) {
        let schema = if self.plan.has(Schema::Tbbo) {
            Schema::Tbbo
        } else {
            Schema::Mbp1
        };
        if self.plan.book == Some(schema) {
            self.on_levels(&msg.hd, msg.flags, msg.sequence, &msg.levels);
        }
        self.on_trade(schema, msg.action(), &msg.hd, &msg.trade());
    }

    fn on_best_of_all(&mut self, msg: &Cmbp1Msg) {
        let schema = match msg.hd.rtype() {
            Ok(RType::Tcbbo) => Schema::Tcbbo,
            _ => Schema::Cmbp1,
        };
        if self.plan.book == Some(schema) {
            self.on_levels(&msg.hd, msg.flags, 0, &msg.levels);
        }
        let trade = Trade {
            ts: msg.hd.ts_event,
            price: msg.price,
            size: msg.size,
            side: msg.side().ok(),
            sequence: 0,
        };
        self.on_trade(schema, msg.action(), &msg.hd, &trade);
    }

    /// Remember how far the data has come. Orders of a snapshot and definitions are older, and
    /// bars have the time at which they start.
    fn see(&mut self, record: RecordRefEnum<'_>) {
        let ts = match record {
            RecordRefEnum::Mbo(_)
            | RecordRefEnum::InstrumentDef(_)
            | RecordRefEnum::SymbolMapping(_)
            | RecordRefEnum::Ohlcv(_)
            | RecordRefEnum::Error(_) => return,
            RecordRefEnum::Trade(msg) => msg.hd.ts_event,
            RecordRefEnum::Mbp1(msg) => msg.hd.ts_event,
            RecordRefEnum::Mbp10(msg) => msg.hd.ts_event,
            RecordRefEnum::Status(msg) => msg.hd.ts_event,
            RecordRefEnum::Imbalance(msg) => msg.hd.ts_event,
            RecordRefEnum::Stat(msg) => msg.hd.ts_event,
            RecordRefEnum::System(msg) => msg.hd.ts_event,
            RecordRefEnum::Cmbp1(msg) => msg.hd.ts_event,
            RecordRefEnum::Bbo(msg) => msg.ts_recv,
            RecordRefEnum::Cbbo(msg) => msg.ts_recv,
        };
        if ts != UNDEF_TIMESTAMP {
            self.last_seen = self.last_seen.max(ts);
        }
    }

    // Instruments

    fn takes(&self, raw: &str) -> bool {
        let patterns = &self.choice.patterns;
        patterns.is_empty() || patterns.iter().any(|p| matches_pattern(p, raw))
    }

    fn on_mapping(&mut self, msg: &SymbolMappingMsg) {
        let id = msg.hd.instrument_id;
        let raw = msg.stype_out_symbol().unwrap_or_default().trim();
        if raw.is_empty() || raw == id.to_string() {
            return;
        }
        self.name(id, raw);
    }

    /// Databento uses the number `id` for the instrument `raw` from now on.
    fn name(&mut self, id: u32, raw: &str) {
        let before = self.names.insert(id, raw.to_owned());
        if before.is_some_and(|before| before != raw) {
            self.by_id.remove(&id);
            self.left_out.remove(&id);
            self.books.retain(|(of, _), _| *of != id);
        }
    }

    fn listing_of(&mut self, id: u32) -> Option<u32> {
        if let Some(listing) = self.by_id.get(&id) {
            return Some(*listing);
        }
        let listing = *self.by_symbol.get(self.names.get(&id)?)?;
        self.by_id.insert(id, listing);
        Some(listing)
    }

    fn on_definition(&mut self, def: &InstrumentDefMsg) {
        let raw = def.raw_symbol().unwrap_or_default().trim();
        if raw.is_empty() || !self.takes(raw) {
            return;
        }
        let known = self.by_symbol.get(raw).copied();
        let is_deleted = matches!(
            def.security_update_action(),
            Ok(SecurityUpdateAction::Delete)
        );
        let expires = Some(def.expiration).filter(|ts| *ts > 0 && *ts != UNDEF_TIMESTAMP);
        let now = if self.is_file { def.ts_recv } else { now_ns() };
        if is_deleted || is_over(expires, now) {
            if let Some(listing) = known {
                self.retire(listing);
            }
            return;
        }
        let id = def.hd.instrument_id;
        // In a replay the number may be an older one, which now belongs to something else.
        if self.is_file {
            self.name(id, raw);
        } else {
            self.names.entry(id).or_insert_with(|| raw.to_owned());
        }
        if let Some(listing) = known {
            self.update(listing, def, expires);
        } else if self.listings.len() < self.choice.max {
            self.list(raw, def, expires);
        } else {
            self.left_out.insert(id);
        }
    }

    fn update(&mut self, listing: u32, def: &InstrumentDefMsg, expires: Option<u64>) {
        let Some(listing) = self.listings.get_mut(&listing) else {
            return;
        };
        // The decimal places stay: values that were sent before would change their meaning.
        let refs = facts::refs(def, listing.decimals);
        for (_, local_id) in &listing.paths {
            self.publisher.emit_listed(*local_id, &refs);
        }
        listing.refs = refs;
        listing.expires = expires;
    }

    fn list(&mut self, raw: &str, def: &InstrumentDefMsg, expires: Option<u64>) {
        let decimals = facts::decimals(def, self.market.is_stocks());
        let (board, class) = board(facts::class(def));
        let mut symbol = self.market.symbol(raw);
        if !self.taken.insert((board, symbol.clone())) {
            let other = std::mem::replace(&mut symbol, hashed(raw));
            warn!("[databento] {raw:?} becomes {symbol}, because {other} is another instrument");
            self.taken.insert((board, symbol.clone()));
        }
        let is_new = self.is_live
            && self.knows_all
            && !self.is_file
            && !self.left_out.contains(&def.hd.instrument_id);
        let listing = Listing {
            raw: raw.to_owned(),
            board,
            class,
            symbol,
            decimals,
            refs: facts::refs(def, decimals),
            expires,
            is_new,
            paths: Vec::new(),
        };
        let number = self.next_listing;
        self.next_listing = number.saturating_add(1);
        self.listings.insert(number, listing);
        self.by_symbol.insert(raw.to_owned(), number);
        self.open_path(number, self.market.venue(def.hd.publisher_id));
    }

    /// Start to publish the instrument of one venue. Returns its number.
    fn open_path(&mut self, listing: u32, venue: VenueId) -> Option<u32> {
        let listing = self.listings.get_mut(&listing)?;
        let path = self.market.path(listing.board, venue, &listing.symbol);
        let local_id = self.publisher.register_instrument(
            &path,
            self.market.source,
            listing.class,
            listing.decimals,
            0,
            &listing.refs,
        );
        listing.paths.push((venue, local_id));
        let needs_no_quote = self.plan.book.is_none() || !Market::has_quotes(venue);
        if needs_no_quote && self.is_live {
            self.publisher.emit_book_ops(local_id, 0, 0, &[]);
        }
        let track = Track {
            decimals: listing.decimals,
            path,
            shown: Levels::default(),
            is_quoted: false,
            is_current: false,
            is_doubtful: false,
            needs_no_quote,
            has_warned: false,
            last_trade: (0, 0),
            repeated: None,
        };
        self.tracks.insert(local_id, track);
        Some(local_id)
    }

    /// The instrument is over: say so and forget it.
    fn retire(&mut self, number: u32) {
        let Some(listing) = self.listings.remove(&number) else {
            return;
        };
        for (_, local_id) in &listing.paths {
            self.publisher.retire(*local_id);
            self.tracks.remove(local_id);
        }
        self.by_symbol.remove(&listing.raw);
        self.taken.remove(&(listing.board, listing.symbol));
        self.by_id.retain(|_, of| *of != number);
    }

    fn drop_expired(&mut self) {
        let now = now_ns();
        let is_over = |(_, listing): &(&u32, &Listing)| is_over(listing.expires, now);
        let over: Vec<u32> = self
            .listings
            .iter()
            .filter(is_over)
            .map(|(n, _)| *n)
            .collect();
        for listing in over {
            self.retire(listing);
        }
    }

    /// The number under which the instrument of a record is published.
    fn local_id(&mut self, id: u32, publisher: u16) -> Option<u32> {
        let listing = self.listing_of(id)?;
        let venue = self.market.venue(publisher);
        let mut paths = self.listings.get(&listing)?.paths.iter();
        match paths.find(|(of, _)| *of == venue) {
            Some((_, local_id)) => Some(*local_id),
            None => self.open_path(listing, venue),
        }
    }

    // Books

    fn on_order(&mut self, msg: &MboMsg) {
        let (id, publisher) = (msg.hd.instrument_id, msg.hd.publisher_id);
        self.on_trade(Schema::Mbo, msg.action(), &msg.hd, &msg.trade());
        let listing = self.listing_of(id);
        if listing.is_none() && self.is_live {
            return;
        }
        let is_new = listing
            .and_then(|listing| self.listings.get(&listing))
            .is_some_and(|listing| listing.is_new);
        let book = self.books.entry((id, publisher)).or_insert_with(|| {
            if is_new {
                OrderBook::of_new_instrument()
            } else {
                OrderBook::default()
            }
        });
        match book.apply(msg) {
            Step::Wait => {}
            Step::Whole => {
                let levels = book.levels(self.choice.depth);
                if let Some(local_id) = self.local_id(id, publisher) {
                    self.show(local_id, time(msg.hd.ts_event), msg.sequence, levels);
                }
            }
            Step::Broken => {
                self.wants_new_books = !self.is_file;
                if let Some(local_id) = self.local_id(id, publisher) {
                    self.doubt(local_id);
                }
            }
        }
    }

    /// A record with whole price levels.
    fn on_levels<L: PriceLevel>(
        &mut self,
        hd: &dbn::RecordHeader,
        flags: dbn::FlagSet,
        sequence: u32,
        levels: &[L],
    ) {
        let Some(local_id) = self.local_id(hd.instrument_id, hd.publisher_id) else {
            return;
        };
        if flags.is_maybe_bad_book() {
            self.doubt(local_id);
            return;
        }
        let has_counts = self.market.has_order_counts();
        let side = |level: fn(&L) -> (i64, u32, u32)| {
            levels
                .iter()
                .take(self.choice.depth)
                .filter_map(|row| {
                    let (price, quantity, orders) = level(row);
                    let quantity = size(quantity).filter(|quantity| *quantity > 0)?;
                    let orders = if has_counts { orders } else { 0 };
                    Some((crate::price::defined(price)?, quantity, orders))
                })
                .collect()
        };
        let book = [side(L::bid), side(L::ask)];
        self.show(local_id, time(hd.ts_event), sequence, book);
    }

    /// Publish what is new in the book, whose prices are those of Databento. If one of them does
    /// not fit, the whole book is in doubt: without that level the next one would look best.
    fn show(&mut self, local_id: u32, ts: u64, sequence: u32, book: Levels) {
        let Some(track) = self.tracks.get_mut(&local_id) else {
            return;
        };
        let [bids, asks] = book.map(|side| {
            let fitting = side.into_iter().map(|level| track.fit_level(level));
            fitting.collect::<Option<Vec<_>>>()
        });
        let (Some(bids), Some(asks)) = (bids, asks) else {
            self.doubt(local_id);
            return;
        };
        let fitted = [bids, asks];
        let ops = changes(&track.shown, &fitted);
        track.shown = fitted;
        track.is_quoted = true;
        track.is_current = true;
        track.is_doubtful = false;
        self.publisher.emit_book_ops(local_id, ts, sequence, &ops);
    }

    /// The best prices may be wrong. The instrument is stale until better ones come.
    fn doubt(&mut self, local_id: u32) {
        let Some(track) = self.tracks.get_mut(&local_id) else {
            return;
        };
        track.is_current = false;
        if std::mem::replace(&mut track.is_doubtful, true) || !self.is_live {
            return;
        }
        self.publisher.connection_lost_for(&[local_id], true);
        self.publisher.connected_for(&[local_id]);
    }

    /// Databento has skipped best prices, because this program was too slow.
    pub(crate) fn quotes_skipped(&mut self) {
        if self.plan.book == Some(Schema::Mbo) {
            return;
        }
        let quoted = self.tracks.iter().filter(|(_, track)| track.is_quoted);
        let quoted: Vec<u32> = quoted.map(|(local_id, _)| *local_id).collect();
        for local_id in quoted {
            self.doubt(local_id);
        }
    }

    // Trades

    fn on_trade(
        &mut self,
        schema: Schema,
        action: dbn::Result<Action>,
        hd: &dbn::RecordHeader,
        trade: &Trade,
    ) {
        if self.plan.trades != Some(schema) || !matches!(action, Ok(Action::Trade)) {
            return;
        }
        let Some(local_id) = self.local_id(hd.instrument_id, hd.publisher_id) else {
            return;
        };
        let Some(track) = self.tracks.get_mut(&local_id) else {
            return;
        };
        let ts = time(trade.ts);
        if ts > 0 {
            if track.is_repeat(ts) {
                return;
            }
            track.remember_trade(ts);
        }
        let (Some(price), Some(quantity)) = (track.fit(trade.price), size(trade.size)) else {
            return;
        };
        let aggressor = match trade.side {
            Some(Side::Bid) => 1,
            Some(Side::Ask) => 2,
            Some(Side::None) | None => 0,
        };
        let number = u64::from(trade.sequence);
        self.publisher
            .emit_trade(local_id, ts, price, quantity, number, aggressor);
        self.publish_last(local_id, ts, price, quantity);
    }

    fn publish_last(&mut self, local_id: u32, ts: u64, price: i64, quantity: i64) {
        let mut pairs = vec![(KEY_LAST, price), (KEY_QTY, quantity)];
        if ts > 0 {
            pairs.push((KEY_TIME, ts.cast_signed()));
        }
        self.publisher.emit_kv_diffed(local_id, ts, &pairs);
    }

    /// The last trade in a record that comes at fixed times. It is no new trade.
    fn on_last(&mut self, hd: &dbn::RecordHeader, price: i64, quantity: u32) {
        if self.plan.trades.is_some() {
            return;
        }
        let Some(local_id) = self.local_id(hd.instrument_id, hd.publisher_id) else {
            return;
        };
        let track = self.tracks.get_mut(&local_id);
        let price = track.and_then(|track| track.fit(price));
        if let (Some(price), Some(quantity)) = (price, size(quantity)) {
            self.publish_last(local_id, time(hd.ts_event), price, quantity);
        }
    }

    // Statistics and status

    fn on_statistic(&mut self, msg: &StatMsg) {
        let Some(fact) = facts::statistic(msg, self.market.is_cme()) else {
            return;
        };
        let venue = self.market.venue(msg.hd.publisher_id);
        // The prices of one venue are not those of the whole market. The open interest is the
        // same everywhere.
        let is_of_all = matches!(fact, Fact::Number(KEY_OPENPOSITION, _));
        if venue.is_some() || is_of_all || self.market.is_whole(msg.hd.publisher_id) {
            self.publish_facts(&msg.hd, &[fact]);
        }
    }

    fn on_bar(&mut self, msg: &OhlcvMsg) {
        if msg.hd.rtype().is_ok_and(|kind| kind == RType::Ohlcv1D) {
            self.publish_facts(&msg.hd, &facts::daily_bar(msg));
        }
    }

    fn publish_facts(&mut self, hd: &dbn::RecordHeader, facts: &[Fact]) {
        let Some(local_id) = self.local_id(hd.instrument_id, hd.publisher_id) else {
            return;
        };
        let Some(track) = self.tracks.get_mut(&local_id) else {
            return;
        };
        let pairs: Vec<_> = facts
            .iter()
            .filter_map(|fact| match *fact {
                // `hw-core` cannot forget a value, so it becomes 0.
                Fact::Price(key, None) => Some((key, 0)),
                Fact::Price(key, Some(price)) => Some((key, track.fit(price)?)),
                Fact::Number(key, value) => Some((key, value)),
            })
            .collect();
        self.publisher
            .emit_kv_diffed(local_id, time(hd.ts_event), &pairs);
    }

    fn on_status(&mut self, msg: &StatusMsg) {
        let Some(status) = facts::trading_status(msg) else {
            return;
        };
        if let Some(local_id) = self.local_id(msg.hd.instrument_id, msg.hd.publisher_id) {
            let ts = time(msg.hd.ts_event);
            self.publisher
                .emit_kv_diffed(local_id, ts, &[status.pair()]);
        }
    }
}

impl Track {
    /// The price with the decimal places of the instrument. A price that needs more is not
    /// published.
    fn fit(&mut self, price: i64) -> Option<i64> {
        let fitting = exact(price, self.decimals);
        let is_too_fine = fitting.is_none() && crate::price::defined(price).is_some();
        if is_too_fine && !std::mem::replace(&mut self.has_warned, true) {
            let (path, decimals) = (&self.path, self.decimals);
            warn!("[databento] {path}: the price {price}e-9 needs more than {decimals} decimal places; such prices are left out");
        }
        fitting
    }

    fn fit_level(&mut self, (price, quantity, orders): Level) -> Option<Level> {
        Some((self.fit(price)?, quantity, orders))
    }
}

fn is_over(expires: Option<u64>, now: u64) -> bool {
    expires.is_some_and(|ts| ts.saturating_add(AFTER_EXPIRY_NS) < now)
}

fn system_note(msg: &dbn::SystemMsg) -> Note {
    match msg.code() {
        Ok(SystemCode::Heartbeat) => Note::Heartbeat,
        Ok(SystemCode::ReplayCompleted) => Note::ReplayCompleted,
        Ok(SystemCode::SlowReaderWarning) => {
            warn!("[databento] {}", msg.msg().unwrap_or("too slow"));
            Note::Nothing
        }
        // Answers and marks that change nothing here, also those newer than this program.
        Ok(_) | Err(_) => Note::Nothing,
    }
}

/// The best bid and ask of a record, or those of one level: price, size and number of orders.
trait PriceLevel {
    fn bid(&self) -> (i64, u32, u32);
    fn ask(&self) -> (i64, u32, u32);
}

impl PriceLevel for BidAskPair {
    fn bid(&self) -> (i64, u32, u32) {
        (self.bid_px, self.bid_sz, self.bid_ct)
    }
    fn ask(&self) -> (i64, u32, u32) {
        (self.ask_px, self.ask_sz, self.ask_ct)
    }
}

impl PriceLevel for ConsolidatedBidAskPair {
    fn bid(&self) -> (i64, u32, u32) {
        (self.bid_px, self.bid_sz, 0)
    }
    fn ask(&self) -> (i64, u32, u32) {
        (self.ask_px, self.ask_sz, 0)
    }
}

/// The trade in a record of a schema with prices.
trait TradeFields: Record {
    fn trade(&self) -> Trade;
}

macro_rules! trade_fields {
    ($($record:ty),*) => {$(
        impl TradeFields for $record {
            fn trade(&self) -> Trade {
                Trade {
                    ts: self.hd.ts_event,
                    price: self.price,
                    size: self.size,
                    side: self.side().ok(),
                    sequence: self.sequence,
                }
            }
        }
    )*};
}

trade_fields!(dbn::TradeMsg, Mbp1Msg, Mbp10Msg, MboMsg);

#[cfg(test)]
#[path = "feed_tests.rs"]
mod tests;
