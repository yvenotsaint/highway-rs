#![forbid(unsafe_code)]

//! From the messages of the exchange to records for `hw-core`.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::fields::{
    aggressor, decimal, levels, low_word, statistic, text, time_ns, time_value,
};
use hw_crypto::{normalize_trade_id, sanitize_symbol, CryptoShmPublisher, Listed, LocalOrderBook};
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID, KEY_BIDDEPTH, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA,
    KEY_HIGH24H, KEY_INDEX_PRICE, KEY_LAST, KEY_LOW24H, KEY_MARK_IV, KEY_MARK_PRICE,
    KEY_NEXT_FUNDING_TS, KEY_OFFER, KEY_OFFERDEPTH, KEY_OPEN24H, KEY_OPENPOSITION, KEY_THETA,
    KEY_UNDERLYING_PX, KEY_VAL24H, KEY_VEGA, KEY_VOL24H,
};
use hw_types::{InstrumentClass, KeyId};
use log::warn;
use serde_json::Value;

use crate::product::Category;

const RATE_SCALE: u8 = 8;
const AMOUNT_SCALE: u8 = 2;

struct Instrument {
    local_id: u32,
    book: LocalOrderBook,
}

/// Turns the messages of the exchange into records for `hw-core`.
pub(crate) struct BybitMapper {
    category: Category,
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, Instrument, RandomState>,
}

impl BybitMapper {
    pub(crate) fn new(category: Category, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            category,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
        }
    }

    /// Returns the number under which it is published.
    pub(crate) fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        let key = name.trim().to_ascii_uppercase();
        if let Some(known) = self.by_sym.get(&key) {
            return known.local_id;
        }
        let path = format!("BYBIT.{}.{}", self.category.board(), sanitize_symbol(&key));
        let (px_decimals, qty_decimals) = (listed.px_decimals, listed.qty_decimals);
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.category.source_id(),
            if listed.is_dated {
                InstrumentClass::Future
            } else {
                self.category.class()
            },
            px_decimals,
            qty_decimals,
            &listed.refs,
        );
        let book = LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth);
        self.by_sym.insert(key, Instrument { local_id, book });
        local_id
    }

    pub(crate) fn forget(&mut self, name: &str) {
        self.by_sym.remove(name);
    }

    /// Returns the numbers of the instruments.
    pub(crate) fn reset_books_of(&mut self, names: &[String]) -> Vec<u32> {
        let mut local_ids = Vec::with_capacity(names.len());
        for name in names {
            if let Some(Instrument { local_id, book }) = self.by_sym.get_mut(name) {
                book.reset();
                local_ids.push(*local_id);
            }
        }
        local_ids
    }

    pub(crate) fn reset_books(&mut self) {
        for instrument in self.by_sym.values_mut() {
            instrument.book.reset();
        }
    }

    /// Publish a message, but only the trades of `traded` if that is given. Returns the `req_id`
    /// of a request that was refused.
    pub(crate) fn on_ws_text(&mut self, raw: &str, traded: Option<&[String]>) -> Option<String> {
        let message: Value = serde_json::from_str(raw).ok()?;
        if let Some(op) = text(&message, "op") {
            if message.get("success").and_then(Value::as_bool) == Some(false) {
                let reason = text(&message, "ret_msg").unwrap_or("");
                warn!("[bybit] op={op} failed: {reason}");
                return text(&message, "req_id").map(str::to_owned);
            }
            return None;
        }
        let (topic, data) = (text(&message, "topic")?, message.get("data")?);
        let ts_ns = time_ns(&message, "ts");
        // A message that lacks something is skipped.
        let _handled = match topic.split('.').next() {
            Some("orderbook") => {
                self.handle_book(text(&message, "type").unwrap_or(""), ts_ns, data)
            }
            Some("publicTrade") => self.handle_trades(data, traded),
            Some("tickers") => self.handle_ticker(ts_ns, data),
            _ => None,
        };
        None
    }

    fn handle_book(&mut self, kind: &str, ts_ns: u64, data: &Value) -> Option<()> {
        let key = text(data, "s")?.to_ascii_uppercase();
        let Instrument { local_id, book } = self.by_sym.get_mut(&key)?;
        let update = data.get("u").and_then(Value::as_u64).unwrap_or(0);
        let seq = data.get("seq").and_then(Value::as_u64).unwrap_or(update);
        let (bids, asks) = (levels(data, "b"), levels(data, "a"));
        // After a restart of the exchange's service, update 1 is a whole book.
        let ops = if kind == "snapshot" || update == 1 {
            book.apply_snapshot(seq, &bids, &asks)
        } else {
            let old = seq > 0 && seq < book.last_seq;
            if kind != "delta" || !book.synced || old {
                return None;
            }
            book.apply_deltas(seq, &bids, &asks)
        };
        self.pub_shm
            .emit_book_ops(*local_id, ts_ns, low_word(seq), &ops);
        Some(())
    }

    fn handle_trades(&mut self, data: &Value, traded: Option<&[String]>) -> Option<()> {
        for row in data.as_array()? {
            self.handle_trade(row, traded);
        }
        Some(())
    }

    fn handle_trade(&mut self, row: &Value, traded: Option<&[String]>) -> Option<()> {
        let key = text(row, "s")?.to_ascii_uppercase();
        if traded.is_some_and(|names| !names.contains(&key)) {
            return None;
        }
        let Instrument { local_id, book } = self.by_sym.get(&key)?;
        let px = decimal(row, "p", book.px_decimals)?;
        let qty = decimal(row, "v", book.qty_decimals)?;
        let trade_id = text(row, "i").map_or(0, normalize_trade_id);
        let side = aggressor(row, "S");
        self.pub_shm
            .emit_trade(*local_id, time_ns(row, "T"), px, qty, trade_id, side);
        Some(())
    }

    fn handle_ticker(&mut self, ts_ns: u64, data: &Value) -> Option<()> {
        let key = text(data, "symbol")?.to_ascii_uppercase();
        let Instrument { local_id, book } = self.by_sym.get(&key)?;
        let (px, qty) = (book.px_decimals, book.qty_decimals);
        let fields = [
            ("bid1Price", KEY_BID, px),
            ("bid1Size", KEY_BIDDEPTH, qty),
            ("ask1Price", KEY_OFFER, px),
            ("ask1Size", KEY_OFFERDEPTH, qty),
            ("lastPrice", KEY_LAST, px),
            ("markPrice", KEY_MARK_PRICE, px),
            ("indexPrice", KEY_INDEX_PRICE, px),
            ("underlyingPrice", KEY_UNDERLYING_PX, px),
            ("openInterest", KEY_OPENPOSITION, qty),
            ("fundingRate", KEY_FUNDING_RATE, RATE_SCALE),
        ];
        // Only options have these. Their best prices have other names than those of the rest.
        let of_options = [
            ("bidPrice", KEY_BID, px),
            ("bidSize", KEY_BIDDEPTH, qty),
            ("askPrice", KEY_OFFER, px),
            ("askSize", KEY_OFFERDEPTH, qty),
            ("delta", KEY_DELTA, RATE_SCALE),
            ("gamma", KEY_GAMMA, RATE_SCALE),
            ("vega", KEY_VEGA, RATE_SCALE),
            ("theta", KEY_THETA, RATE_SCALE),
            ("markPriceIv", KEY_MARK_IV, RATE_SCALE),
            ("bidIv", KEY_BID_IV, RATE_SCALE),
            ("askIv", KEY_ASK_IV, RATE_SCALE),
        ];
        let read = |(name, key_id, scale)| Some((key_id, decimal(data, name, scale)?));
        let mut pairs: Vec<(KeyId, i64)> = fields.into_iter().filter_map(read).collect();
        pairs.extend(time_value(data, "nextFundingTime").map(|at| (KEY_NEXT_FUNDING_TS, at)));
        pairs.extend(of_options.into_iter().filter_map(read));
        pairs.extend(statistics(self.category, data, px, qty));
        self.pub_shm.emit_kv_diffed(*local_id, ts_ns, &pairs);
        Some(())
    }
}

/// The statistics of the last 24 hours. An update has only those that changed.
fn statistics(category: Category, data: &Value, px: u8, qty: u8) -> Vec<(KeyId, i64)> {
    let amount = match category {
        Category::Spot | Category::Linear => Some("turnover24h"),
        // The size of an inverse contract is in dollars, and `turnover24h` in the coin.
        Category::Inverse => Some("volume24h"),
        // For options it is the value of the coins, not what was paid.
        Category::Option => None,
    };
    let fields = [
        ("prevPrice24h", KEY_OPEN24H, px),
        ("highPrice24h", KEY_HIGH24H, px),
        ("lowPrice24h", KEY_LOW24H, px),
        ("volume24h", KEY_VOL24H, qty),
    ];
    let amount = amount.map(|name| (name, KEY_VAL24H, AMOUNT_SCALE));
    let all = fields.into_iter().chain(amount);
    all.filter_map(|(name, key, scale)| Some((key, statistic(data, name, scale)?)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::SourceId;

    fn register(mapper: &mut BybitMapper, name: &str, px_decimals: u8, qty_decimals: u8) -> u32 {
        let refs = Vec::new();
        mapper.register(
            name,
            &Listed {
                px_decimals,
                qty_decimals,
                refs,
                is_dated: false,
                status: hw_crypto::TradingStatus::Unknown,
            },
        )
    }

    #[test]
    fn bybit_snapshot_delta_delete_and_option_greeks() {
        let mut mapper = BybitMapper::new(
            Category::Linear,
            20,
            CryptoShmPublisher::in_memory(SourceId::BybitLinear),
        );
        register(&mut mapper, "BTCUSDT", 1, 3);

        // Snapshot
        let snap = r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1700000001000,"data":{"s":"BTCUSDT","b":[["95000.0","1.500"],["94999.5","2.000"]],"a":[["95000.5","1.000"]],"u":10,"seq":100}}"#;
        mapper.on_ws_text(snap, None);

        // Delta deletes top bid (size=0) and updates ask
        let delta = r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1700000001100,"data":{"s":"BTCUSDT","b":[["95000.0","0"]],"a":[["95000.5","2.250"]],"u":11,"seq":101}}"#;
        mapper.on_ws_text(delta, None);

        let st = mapper.by_sym.get("BTCUSDT").unwrap();
        assert_eq!(st.book.best_bid(), Some((950_000 - 5, 2_000))); // 94999.5 survived!
        assert_eq!(st.book.best_ask(), Some((950_005, 2_250)));

        // Trade with UUID trade_id
        let tr = r#"{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1700000002000,"data":[{"T":1700000002000,"s":"BTCUSDT","S":"Sell","v":"0.250","p":"94999.5","i":"uuid-trade-1"}]}"#;
        mapper.on_ws_text(tr, None);

        // Ticker with funding & mark/index
        let tk = r#"{"topic":"tickers.BTCUSDT","type":"delta","ts":1700000003000,"data":{"symbol":"BTCUSDT","markPrice":"95000.2","indexPrice":"94999.9","fundingRate":"0.0001","openInterest":"1234.500"}}"#;
        mapper.on_ws_text(tk, None);

        let slots = mapper.pub_shm.take_mem_slots();
        let trades: Vec<_> = slots.iter().filter_map(|s| s.as_trade()).collect();
        assert_eq!(trades.len(), 1);
        assert_ne!(trades[0].trade_id, 0);
        assert_eq!(trades[0].aggressor_side, 2);
        assert_eq!(trades[0].qty, 250);
    }

    /// Shortened messages of the exchange.
    #[test]
    fn statistics_are_in_the_units_of_trades_and_prices() {
        let prices = r#""highPrice24h":"50.5","lowPrice24h":"48","prevPrice24h":"49""#;
        for (category, volumes, volume, amount) in [
            (
                Category::Linear,
                r#""volume24h":"2.5","turnover24h":"123.456""#,
                25,
                Some(12_346),
            ),
            (
                Category::Inverse,
                r#""volume24h":"120","turnover24h":"2.4""#,
                1_200,
                Some(12_000),
            ),
            (
                Category::Option,
                r#""volume24h":"0.1","turnover24h":"4980""#,
                1,
                None,
            ),
        ] {
            let shm = CryptoShmPublisher::in_memory(category.source_id());
            let mut mapper = BybitMapper::new(category, 20, shm);
            register(&mut mapper, "X", 1, 1);
            mapper.pub_shm.take_mem_slots();
            let message = format!(
                r#"{{"topic":"tickers.X","ts":1,"data":{{"symbol":"X",{prices},{volumes}}}}}"#
            );
            mapper.on_ws_text(&message, None);
            let kv = mapper.pub_shm.take_mem_slots()[0].as_kv_update().unwrap();
            let sent: Vec<_> = kv.key_ids.into_iter().zip(kv.values).collect();
            let mut expected = vec![
                (KEY_OPEN24H, 490),
                (KEY_HIGH24H, 505),
                (KEY_LOW24H, 480),
                (KEY_VOL24H, volume),
            ];
            expected.extend(amount.map(|amount| (KEY_VAL24H, amount)));
            assert_eq!(sent[..usize::from(kv.count)], expected, "{category:?}");
        }
    }

    /// They are called `bid1Price` and so on for everything else.
    #[test]
    fn options_have_their_best_prices() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BybitOpt);
        let mut mapper = BybitMapper::new(Category::Option, 20, shm);
        register(&mut mapper, "X", 1, 2);
        mapper.pub_shm.take_mem_slots();
        mapper.on_ws_text(r#"{"topic":"tickers.X","ts":1,"data":{"symbol":"X","bidPrice":"185","bidSize":"8.38","askPrice":"200.5","askSize":"13.51"}}"#, None);
        let slots = mapper.pub_shm.take_mem_slots();
        let values = slots[0].as_kv_update().unwrap();
        let keys = [KEY_BID, KEY_BIDDEPTH, KEY_OFFER, KEY_OFFERDEPTH];
        assert_eq!(values.key_ids[..4], keys);
        assert_eq!(values.values[..4], [1850, 838, 2005, 1351]);
    }

    #[test]
    fn options_have_their_volatility() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BybitOpt);
        let mut mapper = BybitMapper::new(Category::Option, 20, shm);
        register(&mut mapper, "X", 2, 1);
        mapper.pub_shm.take_mem_slots();
        mapper.on_ws_text(r#"{"topic":"tickers.X","ts":1,"data":{"symbol":"X","markPriceIv":"0.6512","bidIv":"0.64","askIv":"0.66"}}"#, None);
        let slots = mapper.pub_shm.take_mem_slots();
        let values = slots[0].as_kv_update().unwrap();
        assert_eq!(values.key_ids[..3], [KEY_MARK_IV, KEY_BID_IV, KEY_ASK_IV]);
        assert_eq!(values.values[..3], [65_120_000, 64_000_000, 66_000_000]);
    }
}
