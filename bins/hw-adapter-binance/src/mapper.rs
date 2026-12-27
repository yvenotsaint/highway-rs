//! Turns the messages of the exchange into records for `hw-core`.

use std::collections::VecDeque;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::fields::statistic;
use hw_crypto::{
    now_ns, parse_fixed_decimal, sanitize_symbol, BookLevelRaw, CryptoShmPublisher, Listed,
    LocalOrderBook, TradingStatus,
};
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID, KEY_BIDDEPTH, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA,
    KEY_HIGH24H, KEY_INDEX_PRICE, KEY_LOTSIZE, KEY_LOW24H, KEY_MARK_IV, KEY_MARK_PRICE,
    KEY_MINSTEP, KEY_NEXT_FUNDING_TS, KEY_OFFER, KEY_OFFERDEPTH, KEY_OPEN24H, KEY_THETA,
    KEY_VAL24H, KEY_VEGA, KEY_VOL24H,
};
use hw_types::{KeyId, SourceStatus};
use log::{info, warn};
use serde_json::Value;

use crate::product::Product;
use crate::rest::{trading_status, SNAPSHOT_LEVELS};

const RATE_SCALE: u8 = 8;
const AMOUNT_SCALE: u8 = 2;
const NS_PER_MS: u64 = 1_000_000;

/// Changes kept per symbol until its snapshot arrives: those of about 12 seconds.
const MAX_BUFFERED: usize = 128;

/// One change of an order book.
#[derive(Debug, Clone)]
struct DepthUpdate {
    first_id: u64,
    /// `final_id` of the change before. Only futures have it.
    prev_id: Option<u64>,
    final_id: u64,
    ts_ns: u64,
    bids: Vec<BookLevelRaw>,
    asks: Vec<BookLevelRaw>,
}

impl DepthUpdate {
    /// Whether nothing is missing between a book at `last_id` and this newer change.
    /// `after_snapshot` if no change has been applied since the snapshot, which can be
    /// taken in the middle of this change.
    fn follows(&self, last_id: u64, after_snapshot: bool) -> bool {
        match self.prev_id {
            Some(prev_id) if after_snapshot => prev_id <= last_id,
            Some(prev_id) => prev_id == last_id,
            None => self.first_id <= last_id.saturating_add(1),
        }
    }
}

struct SymState {
    local_id: u32,
    book: LocalOrderBook,
    buffer: VecDeque<DepthUpdate>,
    /// No change has been applied since the snapshot.
    after_snapshot: bool,
    /// The lowest bid and highest ask of the snapshot.
    loaded: (i64, i64),
}

impl SymState {
    fn reset(&mut self) {
        self.book.reset();
        self.buffer.clear();
    }

    /// Whether the best `depth` levels are in the part of the book that was loaded. Beyond it
    /// only the levels are known that have changed since.
    fn has_all_levels(&self, depth: usize) -> bool {
        let (lowest, highest) = self.loaded;
        // With more, a book would be loaded again and again.
        let (bid, ask) = self.book.nth_prices(depth.min(SNAPSHOT_LEVELS / 2));
        (lowest == i64::MIN || bid.is_some_and(|px| px >= lowest))
            && (highest == i64::MAX || ask.is_some_and(|px| px <= highest))
    }

    /// Take over a message with the whole book. Returns whether it is the first one.
    fn replace(&mut self, update: &DepthUpdate, pub_shm: &mut CryptoShmPublisher) -> bool {
        let is_first = !self.book.synced;
        // A snapshot can be newer than a message that was on its way.
        if is_first || update.final_id > self.book.last_seq {
            let ops = self
                .book
                .replace(update.final_id, &update.bids, &update.asks);
            pub_shm.emit_book_ops(self.local_id, update.ts_ns, low_word(update.final_id), &ops);
        }
        is_first
    }

    fn apply(&mut self, update: &DepthUpdate, pub_shm: &mut CryptoShmPublisher) {
        self.after_snapshot = false;
        let ops = self
            .book
            .apply_deltas(update.final_id, &update.bids, &update.asks);
        pub_shm.emit_book_ops(self.local_id, update.ts_ns, low_word(update.final_id), &ops);
    }
}

/// The whole book is loaded.
const ANY_PRICE: (i64, i64) = (i64::MIN, i64::MAX);

/// The lowest bid and highest ask that a snapshot with so many levels has. A side with fewer
/// levels than asked for is whole.
fn loaded_prices(book: &LocalOrderBook, bids: usize, asks: usize) -> (i64, i64) {
    let (bid, ask) = book.worst_prices();
    let part = |levels: usize, px: Option<i64>| px.filter(|_| levels >= SNAPSHOT_LEVELS);
    (
        part(bids, bid).unwrap_or(i64::MIN),
        part(asks, ask).unwrap_or(i64::MAX),
    )
}

pub(crate) struct BinanceMapper {
    product: Product,
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, SymState, RandomState>,
    /// Contracts that the exchange has named and that are not published.
    unknown: Vec<(String, TradingStatus)>,
    /// Every message about a book has all its levels, see [`Product::whole_levels`].
    pub(crate) has_whole_books: bool,
    /// Symbols whose first book has come over the websocket.
    received: Vec<String>,
}

impl BinanceMapper {
    pub(crate) fn new(product: Product, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            product,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
            unknown: Vec::new(),
            has_whole_books: false,
            received: Vec::new(),
        }
    }

    pub(crate) fn register_symbol(
        &mut self,
        symbol: &str,
        px_decimals: u8,
        qty_decimals: u8,
        min_step: Option<i64>,
        lot_size: Option<i64>,
        is_dated: bool,
    ) -> u32 {
        let sym_upper = symbol.trim().to_ascii_uppercase();
        if let Some(st) = self.by_sym.get(&sym_upper) {
            return st.local_id;
        }
        let path = format!(
            "BINANCE.{}.{}",
            self.product.board(),
            sanitize_symbol(&sym_upper)
        );
        let mut refs: Vec<(KeyId, i64)> = Vec::new();
        if let Some(ms) = min_step {
            refs.push((KEY_MINSTEP, ms));
        }
        if let Some(ls) = lot_size {
            refs.push((KEY_LOTSIZE, ls));
        }
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.product.source_id(),
            self.product.class(is_dated),
            px_decimals,
            qty_decimals,
            &refs,
        );
        self.by_sym.insert(
            sym_upper,
            SymState {
                local_id,
                book: LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth),
                buffer: VecDeque::new(),
                after_snapshot: false,
                loaded: ANY_PRICE,
            },
        );
        local_id
    }

    /// Like [`BinanceMapper::register_symbol`], with everything that the list says.
    pub(crate) fn register(&mut self, symbol: &str, listed: &Listed) -> u32 {
        let (px, qty) = (listed.px_decimals, listed.qty_decimals);
        let local_id = self.register_symbol(symbol, px, qty, None, None, listed.is_dated);
        self.pub_shm.emit_listed(local_id, &listed.refs);
        local_id
    }

    pub(crate) fn forget(&mut self, symbol: &str) {
        self.by_sym.remove(symbol);
    }

    pub(crate) fn take_unknown(&mut self) -> Vec<(String, TradingStatus)> {
        std::mem::take(&mut self.unknown)
    }

    /// The symbols whose books need not be loaded any more.
    pub(crate) fn take_received(&mut self) -> Vec<String> {
        std::mem::take(&mut self.received)
    }

    /// Forget the books of `symbols`. Returns the ids of these instruments.
    pub(crate) fn reset_books(&mut self, symbols: &[String]) -> Vec<u32> {
        let mut local_ids = Vec::with_capacity(symbols.len());
        for sym in symbols {
            if let Some(st) = self.by_sym.get_mut(sym) {
                st.reset();
                local_ids.push(st.local_id);
            }
        }
        local_ids
    }

    pub(crate) fn local_ids(&self, symbols: &[String]) -> Vec<u32> {
        let ids = symbols.iter().filter_map(|sym| self.by_sym.get(sym));
        ids.map(|st| st.local_id).collect()
    }

    /// Publish a REST depth snapshot and the buffered changes after it. Returns `false` if
    /// changes are missing between them, and then waits for a newer snapshot.
    pub(crate) fn on_rest_snapshot(
        &mut self,
        symbol: &str,
        last_update_id: u64,
        bids: &[BookLevelRaw],
        asks: &[BookLevelRaw],
    ) -> bool {
        let sym_upper = symbol.to_ascii_uppercase();
        let Some(st) = self.by_sym.get_mut(&sym_upper) else {
            return true;
        };
        st.buffer.retain(|update| update.final_id > last_update_id);
        if let Some(update) = st.buffer.front() {
            if !update.follows(last_update_id, true) {
                warn!(
                    "[binance] {sym_upper} snapshot bridge gap (snap={last_update_id}, first_u={})",
                    update.first_id
                );
                return false;
            }
        }
        let snap_ops = st.book.apply_snapshot(last_update_id, bids, asks);
        st.loaded = loaded_prices(&st.book, bids.len(), asks.len());
        self.pub_shm
            .emit_book_ops(st.local_id, now_ns(), low_word(last_update_id), &snap_ops);
        st.after_snapshot = true;

        while let Some(update) = st.buffer.pop_front() {
            if update.final_id <= st.book.last_seq {
                continue;
            }
            if !update.follows(st.book.last_seq, st.after_snapshot) {
                warn!("[binance] {sym_upper} gap in the buffered changes");
                st.book.reset();
                st.buffer.push_front(update);
                return false;
            }
            st.apply(&update, &mut self.pub_shm);
        }
        true
    }

    /// Handle one combined-stream or raw WS JSON frame. Returns `Some(symbol)` if a depth gap
    /// requires a fresh REST snapshot.
    pub(crate) fn on_ws_text(&mut self, raw: &str) -> Option<String> {
        let message: Value = serde_json::from_str(raw).ok()?;
        if let Some(error) = message.get("error") {
            warn!("[binance] a request was refused: {error}");
            return None;
        }
        let data = message.get("data").unwrap_or(&message);
        if let Some(rows) = data.as_array() {
            // Every second, all options of an underlying.
            for row in rows {
                self.handle_option_mark(row);
            }
            return None;
        }
        let event_type = text(data, "e")?;
        let sym = text(data, "s")?.to_ascii_uppercase();

        match event_type {
            "depthUpdate" => self.handle_depth_update(&sym, data),
            "aggTrade" | "trade" => {
                self.handle_trade(&sym, data)?;
                None
            }
            "markPriceUpdate" => {
                self.handle_mark_price(&sym, data)?;
                None
            }
            "24hrTicker" => {
                self.handle_statistics(&sym, data)?;
                None
            }
            "contractInfo" | "optionSymbol" => {
                self.handle_status(&sym, data)?;
                None
            }
            _ => None,
        }
    }

    fn handle_depth_update(&mut self, sym: &str, data: &Value) -> Option<String> {
        let update = DepthUpdate {
            first_id: integer(data, "U")?,
            prev_id: match self.product {
                Product::Usdm | Product::Coinm => integer(data, "pu"),
                // Its books are whole, so nothing can be missing between two messages.
                Product::Spot | Product::Option => None,
            },
            final_id: integer(data, "u")?,
            ts_ns: ms_to_ns(integer(data, "E").unwrap_or(0)),
            bids: parse_levels(data.get("b")),
            asks: parse_levels(data.get("a")),
        };

        let st = self.by_sym.get_mut(sym)?;
        if self.has_whole_books {
            if st.replace(&update, &mut self.pub_shm) {
                self.received.push(sym.to_owned());
            }
            return None;
        }
        if !st.book.synced {
            if st.buffer.len() >= MAX_BUFFERED {
                // The snapshot is still to come, so it has the oldest change already.
                st.buffer.pop_front();
            }
            st.buffer.push_back(update);
            return None;
        }

        let last_id = st.book.last_seq;
        if update.final_id <= last_id {
            return None;
        }
        if !update.follows(last_id, st.after_snapshot) {
            warn!(
                "[binance] {sym} L2 sequence gap (last={last_id}, U={}, u={}, pu={:?}) -> resync",
                update.first_id, update.final_id, update.prev_id
            );
            st.reset();
            st.buffer.push_back(update);
            self.pub_shm.emit_status(SourceStatus::ResyncBegin);
            return Some(sym.to_string());
        }
        st.apply(&update, &mut self.pub_shm);
        if st.has_all_levels(self.book_depth) {
            return None;
        }
        info!("[binance] {sym} the price has left the loaded part of the book; loading it again");
        st.reset();
        self.pub_shm.emit_status(SourceStatus::ResyncBegin);
        Some(sym.to_string())
    }

    fn handle_trade(&mut self, sym: &str, data: &Value) -> Option<()> {
        let st = self.by_sym.get(sym)?;
        let px = decimal(data, "p", st.book.px_decimals)?;
        let qty = decimal(data, "q", st.book.qty_decimals)?;
        let trade_id = data.get("a").or_else(|| data.get("t"));
        let ts_ms = data.get("T").or_else(|| data.get("E"));
        let is_buyer_maker = data.get("m").and_then(Value::as_bool).unwrap_or(false);
        self.pub_shm.emit_trade(
            st.local_id,
            ms_to_ns(ts_ms.and_then(Value::as_u64).unwrap_or(0)),
            px,
            qty,
            trade_id.and_then(Value::as_u64).unwrap_or(0),
            if is_buyer_maker { 2 } else { 1 },
        );
        Some(())
    }

    /// The statistics of the last 24 hours.
    fn handle_statistics(&mut self, sym: &str, data: &Value) -> Option<()> {
        let st = self.by_sym.get(sym)?;
        let (px, qty) = (st.book.px_decimals, st.book.qty_decimals);
        let fields = [
            ("o", KEY_OPEN24H, px),
            ("h", KEY_HIGH24H, px),
            ("l", KEY_LOW24H, px),
            ("v", KEY_VOL24H, qty),
        ];
        // For futures in coins `v` is in contracts, as their trades, and `q` in the coin.
        let has_amount = self.product != Product::Coinm;
        let amount = has_amount.then_some(("q", KEY_VAL24H, AMOUNT_SCALE));
        let pairs: Vec<(KeyId, i64)> = fields
            .into_iter()
            .chain(amount)
            .filter_map(|(name, key, scale)| Some((key, statistic(data, name, scale)?)))
            .collect();
        let ts_ns = ms_to_ns(integer(data, "E").unwrap_or(0));
        self.pub_shm.emit_kv_diffed(st.local_id, ts_ns, &pairs);
        Some(())
    }

    /// The exchange sends this for every contract that is listed, settled or changed.
    fn handle_status(&mut self, sym: &str, data: &Value) -> Option<()> {
        let status = trading_status(text(data, "cs")?);
        let Some(SymState { local_id, .. }) = self.by_sym.get(sym) else {
            self.unknown.push((sym.to_owned(), status));
            return None;
        };
        let ts_ns = ms_to_ns(integer(data, "E").unwrap_or(0));
        self.pub_shm
            .emit_kv_diffed(*local_id, ts_ns, &[status.pair()]);
        Some(())
    }

    /// The mark price, the greeks and the volatilities of an option.
    fn handle_option_mark(&mut self, row: &Value) -> Option<()> {
        let st = self.by_sym.get(text(row, "s")?)?;
        let (px, qty) = (st.book.px_decimals, st.book.qty_decimals);
        let marks = [
            ("mp", KEY_MARK_PRICE, px),
            ("i", KEY_INDEX_PRICE, px),
            ("d", KEY_DELTA, RATE_SCALE),
            ("g", KEY_GAMMA, RATE_SCALE),
            ("v", KEY_VEGA, RATE_SCALE),
            ("t", KEY_THETA, RATE_SCALE),
        ];
        // -1 without a bid or an offer. `hw-core` cannot forget a value, so it becomes 0.
        let volatilities = [("vo", KEY_MARK_IV), ("b", KEY_BID_IV), ("a", KEY_ASK_IV)];
        let volatilities = volatilities
            .into_iter()
            .filter_map(|(name, key)| Some((key, decimal(row, name, RATE_SCALE)?.max(0))));
        // The order book has them sooner, once it is there.
        let best = [
            ("bo", KEY_BID, px),
            ("bq", KEY_BIDDEPTH, qty),
            ("ao", KEY_OFFER, px),
            ("aq", KEY_OFFERDEPTH, qty),
        ];
        let best = best.into_iter().filter(|_| !st.book.synced);
        let read = |(name, key, scale)| Some((key, decimal(row, name, scale)?));
        let mut pairs: Vec<(KeyId, i64)> = marks.into_iter().filter_map(read).collect();
        pairs.extend(volatilities);
        pairs.extend(best.filter_map(read));
        let ts_ns = ms_to_ns(integer(row, "E").unwrap_or(0));
        self.pub_shm.emit_kv_diffed(st.local_id, ts_ns, &pairs);
        Some(())
    }

    fn handle_mark_price(&mut self, sym: &str, data: &Value) -> Option<()> {
        let st = self.by_sym.get(sym)?;
        let px_decimals = st.book.px_decimals;
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(4);
        for (name, key, scale) in [
            ("p", KEY_MARK_PRICE, px_decimals),
            ("i", KEY_INDEX_PRICE, px_decimals),
            ("r", KEY_FUNDING_RATE, RATE_SCALE),
        ] {
            pairs.extend(decimal(data, name, scale).map(|value| (key, value)));
        }
        if let Some(ms) = integer(data, "T") {
            let ns = i64::try_from(ms_to_ns(ms)).unwrap_or(i64::MAX);
            pairs.push((KEY_NEXT_FUNDING_TS, ns));
        }
        let ts_ns = ms_to_ns(integer(data, "E").unwrap_or(0));
        self.pub_shm.emit_kv_diffed(st.local_id, ts_ns, &pairs);
        Some(())
    }
}

fn text<'a>(object: &'a Value, name: &str) -> Option<&'a str> {
    object.get(name)?.as_str()
}

fn integer(object: &Value, name: &str) -> Option<u64> {
    object.get(name)?.as_u64()
}

/// A number that the exchange sends as text.
fn decimal(object: &Value, name: &str, scale: u8) -> Option<i64> {
    parse_fixed_decimal(text(object, name)?, scale)
}

fn ms_to_ns(ms: u64) -> u64 {
    ms.saturating_mul(NS_PER_MS)
}

/// The lowest 32 bits. The sequence number of a record starts over after them.
fn low_word(id: u64) -> u32 {
    let [a, b, c, d, ..] = id.to_le_bytes();
    u32::from_le_bytes([a, b, c, d])
}

fn parse_levels(val: Option<&Value>) -> Vec<BookLevelRaw> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|row| {
            let pair = row.as_array()?;
            let px = pair.first()?.as_str()?;
            let sz = pair.get(1)?.as_str()?;
            Some(BookLevelRaw::new(px, sz, 0))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::{RecordKind, SourceId};
    use serde_json::json;

    /// Shortened messages of the exchange.
    #[test]
    fn options_have_marks_books_trades_and_statistics() {
        const SYM: &str = "BTC-261228-52000-C";
        let shm = CryptoShmPublisher::in_memory(SourceId::BinanceOpt);
        let mut mapper = BinanceMapper::new(Product::Option, 20, shm);
        mapper.has_whole_books = true;
        mapper.register_symbol(SYM, 3, 2, None, None, true);
        mapper.pub_shm.take_mem_slots();
        let mut sent = |data: Value| {
            assert_eq!(mapper.on_ws_text(&json!({"data": data}).to_string()), None);
            mapper.pub_shm.take_mem_slots()
        };
        let pairs = |slots: &[hw_types::BusSlot]| {
            let values = slots.iter().filter_map(|slot| slot.as_kv_update());
            let mut all = Vec::new();
            for kv in values {
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                all.extend(pairs.take(usize::from(kv.count)));
            }
            all
        };
        let mark = json!([
            {"s": "BTC-261228-1-C", "mp": "1"},
            {"s": SYM, "mp": "25.818", "E": 1, "e": "markPrice", "i": "50086.6526087",
             "bo": "20.000", "ao": "25.000", "bq": "4.45", "aq": "28.23", "b": "0.59396625",
             "a": "0.62088668", "vo": "0.625", "d": "0.05347302", "t": "-123.10871113",
             "g": "0.00009709", "v": "2.00683047"}
        ]);
        let marks = [
            (KEY_MARK_PRICE, 25_818),
            (KEY_INDEX_PRICE, 50_086_653),
            (KEY_DELTA, 5_347_302),
            (KEY_GAMMA, 9_709),
            (KEY_VEGA, 200_683_047),
            (KEY_THETA, -12_310_871_113),
            (KEY_MARK_IV, 62_500_000),
            (KEY_BID_IV, 59_396_625),
            (KEY_ASK_IV, 62_088_668),
            (KEY_BID, 20_000),
            (KEY_BIDDEPTH, 445),
            (KEY_OFFER, 25_000),
            (KEY_OFFERDEPTH, 2_823),
        ];
        assert_eq!(pairs(&sent(mark)), marks);

        let book = json!({"e": "depthUpdate", "E": 2, "s": SYM, "U": 7, "u": 9, "pu": 3,
            "b": [["15.000", "1.00"]], "a": [["30.000", "2.00"]]});
        assert_eq!(sent(book)[0].kind(), RecordKind::BookDelta);
        // An older best price does not overwrite that of the book.
        let mark = json!([{"s": SYM, "mp": "25.900", "bo": "20.000", "b": "-1.0"}]);
        let changed = [(KEY_MARK_PRICE, 25_900), (KEY_BID_IV, 0)];
        assert_eq!(pairs(&sent(mark)), changed);

        let trade = json!({"e": "trade", "E": 3, "T": 3, "s": SYM, "t": 99, "p": "190.000",
            "q": "0.60", "X": "MARKET", "S": "SELL", "m": true});
        let slots = sent(trade);
        let trade = slots[0].as_trade().unwrap();
        assert_eq!((trade.price, trade.qty, trade.trade_id), (190_000, 60, 99));
        assert_eq!(trade.aggressor_side, 2);

        let ticker = json!({"e": "24hrTicker", "E": 4, "s": SYM, "o": "515.000",
            "h": "635.000", "l": "160.000", "v": "17.15", "q": "6041.250"});
        let statistics = [
            (KEY_OPEN24H, 515_000),
            (KEY_HIGH24H, 635_000),
            (KEY_LOW24H, 160_000),
            (KEY_VOL24H, 1_715),
            (KEY_VAL24H, 604_125),
        ];
        assert_eq!(pairs(&sent(ticker)), statistics);

        let new = json!({"e": "optionSymbol", "E": 5, "s": "BTC-261229-1-C", "cs": "TRADING"});
        assert!(sent(new).is_empty());
        let unknown = [("BTC-261229-1-C".to_owned(), TradingStatus::Trading)];
        assert_eq!(mapper.take_unknown(), unknown);
    }

    #[test]
    fn binance_usdm_depth_sync_gap_resync_trade_and_mark() {
        let mut mapper = BinanceMapper::new(
            Product::Usdm,
            20,
            CryptoShmPublisher::in_memory(SourceId::BinanceUsdm),
        );
        mapper.register_symbol("BTCUSDT", 2, 3, Some(1), Some(1), false);

        // 1. Buffer a delta before REST snapshot arrives.
        let delta1 = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000001000,"s":"BTCUSDT","U":100,"u":105,"pu":99,"b":[["95000.10","2.500"]],"a":[["95000.50","1.250"]]}}"#;
        assert!(mapper.on_ws_text(delta1).is_none());

        // 2. REST snapshot with lastUpdateId=102 bridges delta1 (100 <= 102 <= 105).
        mapper.on_rest_snapshot(
            "BTCUSDT",
            102,
            &[BookLevelRaw::new("95000.00", "1.000", 0)],
            &[BookLevelRaw::new("95001.00", "3.000", 0)],
        );
        let st = mapper.by_sym.get("BTCUSDT").unwrap();
        assert!(st.book.synced);
        assert_eq!(st.book.last_seq, 105);
        assert_eq!(st.book.best_bid(), Some((9_500_010, 2_500)));
        assert_eq!(st.book.best_ask(), Some((9_500_050, 1_250)));

        // 3. Gap (pu=999 != 105) triggers resync.
        let gap_msg = r#"{"data":{"e":"depthUpdate","E":1700000002000,"s":"BTCUSDT","U":1000,"u":1001,"pu":999,"b":[],"a":[]}}"#;
        assert_eq!(mapper.on_ws_text(gap_msg).as_deref(), Some("BTCUSDT"));

        // 4. Trade + MarkPrice emit reliable Trade & KV updates.
        let trade = r#"{"data":{"e":"aggTrade","E":1700000003000,"s":"BTCUSDT","a":424242,"p":"95000.50","q":"0.125","T":1700000003000,"m":false}}"#;
        mapper.on_ws_text(trade);
        let mark = r#"{"data":{"e":"markPriceUpdate","E":1700000003000,"s":"BTCUSDT","p":"95000.25","i":"94999.80","r":"0.00010000","T":1700006400000}}"#;
        mapper.on_ws_text(mark);

        let slots = mapper.pub_shm.take_mem_slots();
        let trades: Vec<_> = slots.iter().filter_map(|s| s.as_trade()).collect();
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].trade_id, 424242);
        assert_eq!(trades[0].price, 9_500_050);
        assert_eq!(trades[0].qty, 125);
        assert_eq!(trades[0].qty_decimals, 3);
        assert_eq!(trades[0].aggressor_side, 1);

        assert!(slots.iter().any(|s| s.kind() == RecordKind::BookDelta));
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_FUNDING_RATE && kv.values[i] == 10_000)
            })
        }));
    }

    fn mapper(product: Product) -> BinanceMapper {
        let mut mapper = BinanceMapper::new(
            product,
            20,
            CryptoShmPublisher::in_memory(product.source_id()),
        );
        mapper.register_symbol("BTCUSDT", 2, 3, None, None, false);
        mapper.pub_shm.take_mem_slots();
        mapper
    }

    /// Shortened messages of the exchange.
    #[test]
    fn statistics_and_changes_of_the_status() {
        let expected = [
            (KEY_OPEN24H, 4_900),
            (KEY_HIGH24H, 5_050),
            (KEY_LOW24H, 4_800),
            (KEY_VOL24H, 2_500),
            (KEY_VAL24H, 12_346),
        ];
        for (product, count) in [(Product::Spot, 5), (Product::Usdm, 5), (Product::Coinm, 4)] {
            let mut mapper = mapper(product);
            let mut sent = |raw: &str| {
                mapper.pub_shm.take_mem_slots();
                assert_eq!(mapper.on_ws_text(raw), None);
                let kv = mapper.pub_shm.take_mem_slots()[0].as_kv_update().unwrap();
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                pairs.take(usize::from(kv.count)).collect::<Vec<_>>()
            };
            let ticker = r#"{"stream":"btcusdt@ticker","data":{"e":"24hrTicker","E":1,"s":"BTCUSDT","c":"7","o":"49","h":"50.5","l":"48","v":"2.5","q":"123.456"}}"#;
            assert_eq!(sent(ticker), expected[..count]);
            let info = r#"{"stream":"!contractInfo","data":{"e":"contractInfo","E":2,"s":"BTCUSDT","ct":"PERPETUAL","dt":4133404800000,"cs":"SETTLING"}}"#;
            assert_eq!(sent(info), [(hw_types::keys::KEY_TRADINGSTATUS, 18)]);
        }
    }

    #[test]
    fn unusable_messages_send_nothing() {
        let mut mapper = mapper(Product::Usdm);
        for raw in [
            "",
            "{",
            "[]",
            r#"{"result":null,"id":1}"#,
            r#"{"e":"depthUpdate","s":"BTCUSDT","U":1}"#,
            r#"{"e":"depthUpdate","s":"NOPE","U":1,"u":2}"#,
            r#"{"e":"aggTrade","s":"BTCUSDT","p":"x","q":"1"}"#,
            r#"{"e":"aggTrade","s":"BTCUSDT","p":"1"}"#,
            r#"{"e":"markPriceUpdate","s":"BTCUSDT","p":1}"#,
            r#"{"e":"other","s":"BTCUSDT"}"#,
        ] {
            assert_eq!(mapper.on_ws_text(raw), None, "{raw}");
            assert!(mapper.pub_shm.take_mem_slots().is_empty(), "{raw}");
        }
    }

    #[test]
    fn a_snapshot_older_than_the_buffer_leaves_the_book_unsynced() {
        for product in [Product::Spot, Product::Usdm] {
            let mut mapper = mapper(product);
            let delta =
                r#"{"e":"depthUpdate","s":"BTCUSDT","U":12,"u":15,"pu":11,"b":[["5","1"]]}"#;
            mapper.on_ws_text(delta);
            mapper.on_rest_snapshot("btcusdt", 10, &[], &[]);
            assert!(!mapper.by_sym["BTCUSDT"].book.synced);
            // The next id after the snapshot is no gap.
            mapper.on_ws_text(delta);
            mapper.on_rest_snapshot("btcusdt", 11, &[], &[]);
            let book = &mapper.by_sym["BTCUSDT"].book;
            assert_eq!((book.last_seq, book.best_bid()), (15, Some((500, 1_000))));
        }
    }

    #[test]
    fn extreme_numbers_do_not_wrap() {
        assert_eq!(ms_to_ns(u64::MAX), u64::MAX);
        assert_eq!(low_word(0x1_0000_0002), 2);
        let mut mapper = mapper(Product::Usdm);
        let mark = r#"{"e":"markPriceUpdate","s":"BTCUSDT","T":18446744073709551615}"#;
        mapper.on_ws_text(mark);
        let slots = mapper.pub_shm.take_mem_slots();
        assert_eq!(slots[0].as_kv_update().unwrap().values[0], i64::MAX);
    }

    /// A change that sets the bid of `price`.
    fn change(first: u64, last: u64, prev: u64, price: u64) -> String {
        format!(
            r#"{{"e":"depthUpdate","s":"BTCUSDT","U":{first},"u":{last},"pu":{prev},"b":[["{price}","1"]]}}"#
        )
    }

    fn book(mapper: &BinanceMapper) -> (bool, u64) {
        let book = &mapper.by_sym["BTCUSDT"].book;
        (book.synced, book.last_seq)
    }

    #[test]
    fn a_futures_snapshot_can_lie_within_the_next_change() {
        for product in [Product::Usdm, Product::Coinm] {
            let mut mapper = mapper(product);
            assert!(mapper.on_rest_snapshot("BTCUSDT", 102, &[], &[]));
            assert_eq!(mapper.on_ws_text(&change(90, 95, 89, 1)), None);
            assert_eq!(mapper.on_ws_text(&change(100, 105, 98, 2)), None);
            assert_eq!(book(&mapper), (true, 105));
            // Later changes have to connect.
            assert_eq!(mapper.on_ws_text(&change(110, 115, 105, 3)), None);
            let missed = mapper.on_ws_text(&change(118, 120, 114, 4));
            assert_eq!(missed.as_deref(), Some("BTCUSDT"));
            assert_eq!(book(&mapper), (false, 0));
        }
    }

    #[test]
    fn a_futures_snapshot_can_end_at_the_previous_change() {
        let mut mapper = mapper(Product::Usdm);
        mapper.on_ws_text(&change(150, 160, 102, 1));
        assert!(mapper.on_rest_snapshot("BTCUSDT", 102, &[], &[]));
        assert_eq!(book(&mapper), (true, 160));
    }

    #[test]
    fn the_change_after_a_gap_is_kept_for_the_next_snapshot() {
        let mut mapper = mapper(Product::Usdm);
        assert!(mapper.on_rest_snapshot("BTCUSDT", 10, &[], &[]));
        assert!(mapper.on_ws_text(&change(20, 25, 15, 1)).is_some());
        assert_eq!(mapper.on_ws_text(&change(26, 30, 25, 2)), None);
        mapper.pub_shm.take_mem_slots();

        // Too old: nothing is published, and a newer snapshot still finds the changes.
        assert!(!mapper.on_rest_snapshot("BTCUSDT", 12, &[], &[]));
        assert!(mapper.pub_shm.take_mem_slots().is_empty());
        assert!(mapper.on_rest_snapshot("BTCUSDT", 16, &[], &[]));
        assert_eq!(book(&mapper), (true, 30));
    }

    #[test]
    fn a_gap_in_the_buffered_changes_needs_a_newer_snapshot() {
        let mut mapper = mapper(Product::Usdm);
        mapper.on_ws_text(&change(11, 15, 10, 1));
        mapper.on_ws_text(&change(21, 25, 20, 2));
        assert!(!mapper.on_rest_snapshot("BTCUSDT", 12, &[], &[]));
        assert_eq!(book(&mapper), (false, 0));
        assert!(mapper.on_rest_snapshot("BTCUSDT", 22, &[], &[]));
        assert_eq!(book(&mapper), (true, 25));
    }

    /// A fault in an earlier version: when the price moved away from the 100 levels that were
    /// loaded, levels were missing between the known ones.
    #[test]
    fn a_book_is_loaded_again_before_levels_are_missing() {
        let side = |from: i64, step: i64, levels: i64| -> Vec<BookLevelRaw> {
            let price = |n| format!("{}", from + n * step);
            (0..levels)
                .map(|n| BookLevelRaw::new(price(n), "1", 0))
                .collect()
        };
        let levels = i64::try_from(SNAPSHOT_LEVELS).unwrap();
        // Bids 5000 to 4001. `kept` of them stay.
        let remove = |mapper: &mut BinanceMapper, kept: i64| {
            let gone: Vec<_> = (4_001 + kept..=5_000)
                .map(|px| format!(r#"["{px}","0"]"#))
                .collect();
            let change = format!(
                r#"{{"e":"depthUpdate","s":"BTCUSDT","U":11,"u":12,"pu":10,"b":[{}]}}"#,
                gone.join(",")
            );
            mapper.on_ws_text(&change)
        };
        for (bids, kept, expected) in [
            (levels, 20, None),
            (levels, 19, Some("BTCUSDT")),
            // Fewer levels than asked for are all there are.
            (levels - 1, 19, None),
        ] {
            let mut mapper = mapper(Product::Usdm);
            let bids = side(5_000, -1, bids);
            assert!(mapper.on_rest_snapshot("BTCUSDT", 10, &bids, &side(5_001, 1, 3)));
            assert_eq!(remove(&mut mapper, kept).as_deref(), expected, "{kept}");
            assert_eq!(mapper.by_sym["BTCUSDT"].book.synced, expected.is_none());
        }
        // A depth that the exchange does not send is no reason to load the book for ever.
        let mut mapper = mapper(Product::Usdm);
        mapper.book_depth = 5_000;
        let bids = side(5_000, -1, levels);
        assert!(mapper.on_rest_snapshot("BTCUSDT", 10, &bids, &side(5_001, 1, 3)));
        assert_eq!(remove(&mut mapper, 500), None);
    }
}
