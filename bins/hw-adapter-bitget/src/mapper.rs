#![forbid(unsafe_code)]

//! From the messages of the exchange to records for `hw-core`.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::fields::{
    aggressor, checksum, decimal, levels, low_word, statistic, text, time_ns, time_value, unsigned,
};
use hw_crypto::{
    normalize_trade_id, now_ns, sanitize_symbol, BookLevelRaw, CryptoShmPublisher, Listed,
    LocalOrderBook, TradingStatus,
};
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_FUNDING_RATE, KEY_HIGH24H, KEY_INDEX_PRICE, KEY_LAST, KEY_LOW24H,
    KEY_MARK_PRICE, KEY_NEXT_FUNDING_TS, KEY_OFFER, KEY_OFFERDEPTH, KEY_OPEN24H, KEY_OPENPOSITION,
    KEY_VAL24H, KEY_VOL24H,
};
use hw_types::{InstrumentClass, KeyId};
use log::warn;
use serde_json::Value;

use crate::listing::{is_streamed, trading_status};
use crate::product::Category;

const RATE_SCALE: u8 = 8;
const AMOUNT_SCALE: u8 = 2;

struct Instrument {
    local_id: u32,
    book: LocalOrderBook,
}

/// Turns the messages of the exchange into records for `hw-core`.
pub(crate) struct BitgetMapper {
    category: Category,
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, Instrument, RandomState>,
    /// Instruments that the exchange has named and that are not published.
    unknown: Vec<(String, TradingStatus)>,
}

impl BitgetMapper {
    pub(crate) fn new(category: Category, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            category,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
            unknown: Vec::new(),
        }
    }

    /// Returns the number under which it is published.
    pub(crate) fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        let key = name.trim().to_ascii_uppercase();
        if let Some(known) = self.by_sym.get(&key) {
            return known.local_id;
        }
        let path = format!("BITGET.{}.{}", self.category.board(), sanitize_symbol(&key));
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

    pub(crate) fn take_unknown(&mut self) -> Vec<(String, TradingStatus)> {
        std::mem::take(&mut self.unknown)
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

    /// Publish a message. Returns the instrument whose book must be loaded again.
    pub(crate) fn on_ws_text(&mut self, raw: &str) -> Option<String> {
        // Also ends here for "pong".
        let message: Value = serde_json::from_str(raw).ok()?;
        if let Some(event) = text(&message, "event") {
            if event == "error" {
                warn!(
                    "[bitget] ws error code={} msg={}",
                    text(&message, "code").unwrap_or(""),
                    text(&message, "msg").unwrap_or("")
                );
            }
            return None;
        }
        let arg = message.get("arg")?;
        let topic = first(arg, &["topic", "channel"])?;
        let data = message.get("data")?.as_array()?;
        if topic == "instruments" {
            for item in data {
                self.handle_status(arg, item);
            }
            return None;
        }
        let key = first(arg, &["symbol", "instId"])?.to_ascii_uppercase();
        match topic {
            "books50" | "books15" | "books5" | "books1" | "books" => {
                let action = text(&message, "action").unwrap_or("snapshot");
                return self.handle_books(key, action, data);
            }
            "publicTrade" | "trade" => {
                for item in data {
                    self.handle_trade(&key, item);
                }
            }
            "ticker" => {
                let sent_ns = time_ns(&message, "ts");
                for item in data {
                    self.handle_ticker(&key, sent_ns, item);
                }
            }
            _ => {}
        }
        None
    }

    fn handle_books(&mut self, key: String, action: &str, data: &[Value]) -> Option<String> {
        let Instrument { local_id, book } = self.by_sym.get_mut(&key)?;
        let snapshot = action == "snapshot";
        if !snapshot && action != "update" {
            return None;
        }
        for item in data {
            let seq = unsigned(item, "seq").unwrap_or_else(|| book.last_seq.wrapping_add(1));
            let (bids, asks) = (book_side(item, "b", "bids"), book_side(item, "a", "asks"));
            let ops = if snapshot {
                book.apply_snapshot(seq, &bids, &asks)
            } else {
                if !book.synced {
                    continue;
                }
                let previous = unsigned(item, "pseq").filter(|number| *number != 0);
                if previous.is_some_and(|previous| previous != book.last_seq) {
                    let last = book.last_seq;
                    warn!("[bitget] {key}: {previous:?} -> {seq} does not follow {last}; resync");
                    book.reset();
                    self.pub_shm.begin_resync(*local_id);
                    return Some(key);
                }
                book.apply_deltas(seq, &bids, &asks)
            };
            if checksum(item).is_some_and(|sum| !book.verify_okx_bitget_crc32(sum)) {
                warn!("[bitget] {key}: wrong checksum after {action} {seq}; resync");
                book.reset();
                self.pub_shm.begin_resync(*local_id);
                return Some(key);
            }
            self.pub_shm
                .emit_book_ops(*local_id, time_ns(item, "ts"), low_word(seq), &ops);
            if snapshot {
                self.pub_shm.book_loaded(*local_id);
            }
        }
        None
    }

    fn handle_trade(&mut self, key: &str, item: &Value) -> Option<()> {
        let Instrument { local_id, book } = self.by_sym.get(key)?;
        let px = first_decimal(item, &["P", "p", "price"], book.px_decimals)?;
        let qty = first_decimal(item, &["V", "v", "size"], book.qty_decimals)?;
        let trade_id = first(item, &["i", "tradeId"]).map_or(0, normalize_trade_id);
        let side = aggressor(item, if item.get("S").is_some() { "S" } else { "side" });
        let ts_ns = time_ns(item, if item.get("T").is_some() { "T" } else { "ts" });
        self.pub_shm
            .emit_trade(*local_id, ts_ns, px, qty, trade_id, side);
        Some(())
    }

    /// The exchange subscribes to all instruments of a market at once, so `item` names its own.
    fn handle_status(&mut self, arg: &Value, item: &Value) -> Option<()> {
        let symbol = text(item, "symbol").or_else(|| text(arg, "symbol"))?;
        let key = symbol.to_ascii_uppercase();
        let status = trading_status(text(item, "status")?);
        let Some(Instrument { local_id, .. }) = self.by_sym.get(&key) else {
            if is_streamed(item) {
                self.unknown.push((key, status));
            }
            return None;
        };
        let local_id = *local_id;
        self.pub_shm
            .emit_kv_diffed(local_id, now_ns(), &[status.pair()]);
        Some(())
    }

    fn handle_ticker(&mut self, key: &str, sent_ns: u64, item: &Value) -> Option<()> {
        let Instrument { local_id, book } = self.by_sym.get(key)?;
        let (px, qty) = (book.px_decimals, book.qty_decimals);
        let fields: [(&[&str], KeyId, u8); 9] = [
            (&["bid1Price", "bidPr"], KEY_BID, px),
            (&["bid1Size", "bidSz"], KEY_BIDDEPTH, qty),
            (&["ask1Price", "askPr"], KEY_OFFER, px),
            (&["ask1Size", "askSz"], KEY_OFFERDEPTH, qty),
            (&["lastPrice", "lastPr"], KEY_LAST, px),
            (&["markPrice"], KEY_MARK_PRICE, px),
            (&["indexPrice"], KEY_INDEX_PRICE, px),
            (&["openInterest", "holdingAmount"], KEY_OPENPOSITION, qty),
            (&["fundingRate"], KEY_FUNDING_RATE, RATE_SCALE),
        ];
        let mut pairs: Vec<(KeyId, i64)> = fields
            .into_iter()
            .filter_map(|(names, key_id, scale)| Some((key_id, first_decimal(item, names, scale)?)))
            .collect();
        pairs.extend(time_value(item, "nextFundingTime").map(|at| (KEY_NEXT_FUNDING_TS, at)));
        pairs.extend(statistics(self.category, item, px, qty));
        // Ten minutes before the delivery the exchange takes no more orders.
        if let Some("delivery_before" | "delivery_period") = text(item, "deliveryStatus") {
            pairs.push(TradingStatus::Closed.pair());
        }
        self.pub_shm.emit_kv_diffed(*local_id, sent_ns, &pairs);
        Some(())
    }
}

/// The statistics of the last 24 hours.
fn statistics(category: Category, item: &Value, px: u8, qty: u8) -> Vec<(KeyId, i64)> {
    let volume = match category {
        Category::Spot | Category::UsdtFutures | Category::UsdcFutures => "volume24h",
        // The size of these contracts is in dollars, and `volume24h` in the coin.
        Category::CoinFutures => "turnover24h",
    };
    let fields = [
        ("openPrice24h", KEY_OPEN24H, px),
        ("highPrice24h", KEY_HIGH24H, px),
        ("lowPrice24h", KEY_LOW24H, px),
        (volume, KEY_VOL24H, qty),
        ("turnover24h", KEY_VAL24H, AMOUNT_SCALE),
    ];
    let read = |(name, key, scale)| Some((key, statistic(item, name, scale)?));
    fields.into_iter().filter_map(read).collect()
}

fn book_side(item: &Value, short: &str, long: &str) -> Vec<BookLevelRaw> {
    levels(
        item,
        if item.get(short).is_some() {
            short
        } else {
            long
        },
    )
}

/// The first of `names` that is there. The interface versions of the exchange differ in them.
fn first<'a>(object: &'a Value, names: &[&str]) -> Option<&'a str> {
    names.iter().find_map(|name| text(object, name))
}

fn first_decimal(object: &Value, names: &[&str], scale: u8) -> Option<i64> {
    names.iter().find_map(|name| decimal(object, name, scale))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_crypto::okx_bitget_book_checksum;
    use hw_types::SourceId;
    use hw_types::SourceStatus;
    use serde_json::json;

    fn marks(slots: &[hw_types::BusSlot]) -> Vec<SourceStatus> {
        let status =
            |slot: &hw_types::BusSlot| slot.as_status().map(|s| SourceStatus::from_u8(s.status));
        slots.iter().filter_map(status).collect()
    }

    fn register(mapper: &mut BitgetMapper, name: &str, px_decimals: u8, qty_decimals: u8) -> u32 {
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
    fn bitget_books50_crc32_ticker_and_trade() {
        let mut mapper = BitgetMapper::new(
            Category::UsdtFutures,
            20,
            CryptoShmPublisher::in_memory(SourceId::BitgetFut),
        );
        register(&mut mapper, "BTCUSDT", 1, 3);

        let cs = okx_bitget_book_checksum([("95000.0", "2.500")], [("95000.5", "1.250")]);
        let snap = format!(
            r#"{{"action":"snapshot","arg":{{"instType":"USDT-FUTURES","topic":"books50","symbol":"BTCUSDT"}},"data":[{{"b":[["95000.0","2.500"]],"a":[["95000.5","1.250"]],"checksum":{cs},"ts":"1700000001000","seq":1}}]}}"#
        );
        assert!(mapper.on_ws_text(&snap).is_none());

        let tk = r#"{"action":"snapshot","arg":{"instType":"USDT-FUTURES","topic":"ticker","symbol":"BTCUSDT"},"data":[{"lastPrice":"95000.5","markPrice":"95000.2","indexPrice":"94999.9","fundingRate":"0.0001","openInterest":"4500.000","ts":"1700000002000"}]}"#;
        mapper.on_ws_text(tk);

        let tr = r#"{"action":"update","arg":{"instType":"USDT-FUTURES","topic":"publicTrade","symbol":"BTCUSDT"},"data":[{"P":"95000.5","V":"0.100","S":"Buy","T":"1700000003000","i":"bg-991"}]}"#;
        mapper.on_ws_text(tr);

        let slots = mapper.pub_shm.take_mem_slots();
        assert!(slots.iter().any(|s| s
            .as_trade()
            .is_some_and(|t| t.aggressor_side == 1 && t.qty == 100)));
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_MARK_PRICE && kv.values[i] == 950_002)
            })
        }));
    }

    /// The exchange has the time of a ticker next to the data, and not in it.
    #[test]
    fn a_ticker_has_the_time_of_its_message() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
        let mut mapper = BitgetMapper::new(Category::UsdtFutures, 20, shm);
        register(&mut mapper, "X", 1, 1);
        mapper.pub_shm.take_mem_slots();
        mapper.on_ws_text(r#"{"arg":{"topic":"ticker","symbol":"X"},"data":[{"lastPrice":"5"}],"ts":1700000002000}"#);
        let slots = mapper.pub_shm.take_mem_slots();
        assert_eq!(slots[0].hdr.ts_venue, 1_700_000_002_000_000_000);
    }

    /// Shortened messages of the exchange.
    #[test]
    fn statistics_and_changes_of_the_status() {
        for (category, volume) in [(Category::UsdtFutures, 25), (Category::CoinFutures, 1_235)] {
            let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
            let mut mapper = BitgetMapper::new(category, 20, shm);
            register(&mut mapper, "X", 1, 1);
            let mut sent = |topic: &str, item: Value| {
                mapper.pub_shm.take_mem_slots();
                let frame = json!({"arg": {"topic": topic, "symbol": "X"}, "data": [item]});
                assert_eq!(mapper.on_ws_text(&frame.to_string()), None);
                let slots = mapper.pub_shm.take_mem_slots();
                let kv = slots[0].as_kv_update().unwrap();
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                pairs.take(usize::from(kv.count)).collect::<Vec<_>>()
            };
            let ticker = json!({"openPrice24h": "49", "highPrice24h": "50.5", "lowPrice24h": "48",
                "volume24h": "2.5", "turnover24h": "123.456", "deliveryStatus": "delivery_normal"});
            let expected = [
                (KEY_OPEN24H, 490),
                (KEY_HIGH24H, 505),
                (KEY_LOW24H, 480),
                (KEY_VOL24H, volume),
                (KEY_VAL24H, 12_346),
            ];
            assert_eq!(sent("ticker", ticker), expected);
            let change = json!({"symbol": "X", "status": "limit_open"});
            assert_eq!(sent("instruments", change), [TradingStatus::Halted.pair()]);
            let ends = json!({"deliveryStatus": "delivery_before"});
            assert_eq!(sent("ticker", ends), [TradingStatus::Closed.pair()]);
        }
    }

    #[test]
    fn a_missing_update_is_noticed() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
        let mut mapper = BitgetMapper::new(Category::UsdtFutures, 20, shm);
        register(&mut mapper, "X", 1, 0);
        let mut send = |action, seq: u64, pseq: u64| {
            let data = json!([{"b": [["1.0", seq.to_string()]], "a": [], "ts": "1", "seq": seq, "pseq": pseq}]);
            let frame =
                json!({"arg": {"topic": "books50", "symbol": "X"}, "action": action, "data": data});
            mapper.on_ws_text(&frame.to_string())
        };
        assert_eq!(send("snapshot", 10, 0), None);
        assert_eq!(send("update", 12, 10), None);
        assert_eq!(send("update", 15, 14).as_deref(), Some("X"));
        assert_eq!(send("update", 16, 15), None);
        assert_eq!(send("snapshot", 20, 0), None);
        assert_eq!(send("update", 21, 20), None);
        let slots = mapper.pub_shm.take_mem_slots();
        // Nothing of the updates 15 and 16.
        let books = slots.iter().filter(|slot| slot.as_book_delta().is_some());
        assert_eq!(books.count(), 4);
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(marks(&slots), [ResyncBegin, ResyncEnd, Online]);
    }

    #[test]
    fn a_resync_ends_with_the_next_snapshot() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
        let mut mapper = BitgetMapper::new(Category::UsdtFutures, 20, shm);
        register(&mut mapper, "X", 1, 0);
        let good = okx_bitget_book_checksum([("1.0", "7")], []);
        let frame = |action, checksum: i32| {
            json!({"arg": {"topic": "books50", "symbol": "X"}, "action": action, "data": [
                {"b": [["1.0", "7"]], "a": [], "ts": "1", "seq": 1, "checksum": checksum}
            ]})
            .to_string()
        };
        assert_eq!(mapper.on_ws_text(&frame("snapshot", good)), None);
        assert_eq!(mapper.on_ws_text(&frame("update", 1)).as_deref(), Some("X"));
        assert_eq!(mapper.on_ws_text(&frame("snapshot", good)), None);
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            marks(&mapper.pub_shm.take_mem_slots()),
            [ResyncBegin, ResyncEnd, Online]
        );
    }
}
