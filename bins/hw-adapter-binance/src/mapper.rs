//! Turns the messages of the exchange into records for `hw-core`.

use std::collections::VecDeque;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::{
    now_ns, parse_fixed_decimal, sanitize_symbol, BookLevelRaw, CryptoShmPublisher, LocalOrderBook,
};
use hw_types::keys::{
    KEY_FUNDING_RATE, KEY_INDEX_PRICE, KEY_LOTSIZE, KEY_MARK_PRICE, KEY_MINSTEP,
    KEY_NEXT_FUNDING_TS,
};
use hw_types::{KeyId, SourceStatus};
use log::warn;
use serde_json::Value;

use crate::product::Product;

const RATE_SCALE: u8 = 8;
const NS_PER_MS: u64 = 1_000_000;

/// Changes kept per symbol until its snapshot arrives.
const MAX_BUFFERED: usize = 2048;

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
}

impl SymState {
    fn reset(&mut self) {
        self.book.reset();
        self.buffer.clear();
    }

    fn apply(&mut self, update: &DepthUpdate, pub_shm: &mut CryptoShmPublisher) {
        self.after_snapshot = false;
        let ops = self
            .book
            .apply_deltas(update.final_id, &update.bids, &update.asks);
        pub_shm.emit_book_ops(self.local_id, update.ts_ns, low_word(update.final_id), &ops);
    }
}

pub(crate) struct BinanceMapper {
    product: Product,
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, SymState, RandomState>,
}

impl BinanceMapper {
    pub(crate) fn new(product: Product, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            product,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub(crate) fn register_symbol(
        &mut self,
        symbol: &str,
        px_decimals: u8,
        qty_decimals: u8,
        min_step: Option<i64>,
        lot_size: Option<i64>,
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
            self.product.class(),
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
            },
        );
        local_id
    }

    pub(crate) fn reset_all_books(&mut self) {
        for st in self.by_sym.values_mut() {
            st.reset();
        }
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
        let data = message.get("data").unwrap_or(&message);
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
            _ => None,
        }
    }

    fn handle_depth_update(&mut self, sym: &str, data: &Value) -> Option<String> {
        let update = DepthUpdate {
            first_id: integer(data, "U")?,
            prev_id: match self.product {
                Product::Usdm | Product::Coinm => integer(data, "pu"),
                Product::Spot => None,
            },
            final_id: integer(data, "u")?,
            ts_ns: ms_to_ns(integer(data, "E").unwrap_or(0)),
            bids: parse_levels(data.get("b")),
            asks: parse_levels(data.get("a")),
        };

        let st = self.by_sym.get_mut(sym)?;
        if !st.book.synced {
            if st.buffer.len() < MAX_BUFFERED {
                st.buffer.push_back(update);
            }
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
        None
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

    #[test]
    fn binance_usdm_depth_sync_gap_resync_trade_and_mark() {
        let mut mapper = BinanceMapper::new(
            Product::Usdm,
            20,
            CryptoShmPublisher::in_memory(SourceId::BinanceUsdm),
        );
        mapper.register_symbol("BTCUSDT", 2, 3, Some(1), Some(1));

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
        mapper.register_symbol("BTCUSDT", 2, 3, None, None);
        mapper.pub_shm.take_mem_slots();
        mapper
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
}
