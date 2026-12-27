//! Turns the messages of the exchange into records for `hw-core`.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::{
    now_ns, parse_fixed_decimal, sanitize_symbol, BookLevelRaw, CryptoShmPublisher, LocalOrderBook,
};
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_FUNDING_RATE, KEY_INDEX_PRICE, KEY_MARK_PRICE, KEY_OFFER,
    KEY_OFFERDEPTH, KEY_OPEN24H, KEY_OPENPOSITION, KEY_VAL24H, KEY_VOL24H,
};
use hw_types::{InstrumentClass, KeyId, SourceId};
use log::warn;
use serde_json::Value;

use crate::listing::Market;

const RATE_SCALE: u8 = 8;
const AMOUNT_SCALE: u8 = 2;
const NS_PER_MS: u64 = 1_000_000;

fn coin_board_and_class(coin: &str) -> (&'static str, SourceId, InstrumentClass) {
    match Market::of(coin) {
        Market::Perp => (
            "PERP",
            SourceId::HyperliquidPerp,
            InstrumentClass::Perpetual,
        ),
        Market::Spot => ("SPOT", SourceId::HyperliquidSpot, InstrumentClass::Spot),
        Market::Builder(_) => (
            "HIP3",
            SourceId::HyperliquidPerp,
            InstrumentClass::Perpetual,
        ),
    }
}

struct CoinState {
    local_id: u32,
    book: LocalOrderBook,
}

pub(crate) struct HyperliquidMapper {
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_coin: HashMap<String, CoinState, RandomState>,
}

impl HyperliquidMapper {
    pub(crate) fn new(book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            book_depth,
            pub_shm,
            by_coin: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub(crate) fn register_coin(&mut self, coin: &str, px_decimals: u8, qty_decimals: u8) -> u32 {
        let key = coin.trim().to_string();
        if let Some(st) = self.by_coin.get(&key) {
            return st.local_id;
        }
        let (board, source, class) = coin_board_and_class(&key);
        let path = format!("HL.{board}.{}", sanitize_symbol(&key));
        let local_id =
            self.pub_shm
                .register_instrument(&path, source, class, px_decimals, qty_decimals, &[]);
        self.by_coin.insert(
            key,
            CoinState {
                local_id,
                book: LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth),
            },
        );
        local_id
    }

    pub(crate) fn forget(&mut self, coin: &str) {
        self.by_coin.remove(coin);
    }

    /// The numbers of these coins.
    pub(crate) fn local_ids(&self, coins: &[String]) -> Vec<u32> {
        let known = coins.iter().filter_map(|coin| self.by_coin.get(coin));
        known.map(|coin| coin.local_id).collect()
    }

    pub(crate) fn on_ws_text(&mut self, raw: &str) {
        let Ok(message) = serde_json::from_str::<Value>(raw) else {
            return;
        };
        let (Some(channel), Some(data)) = (text(&message, "channel"), message.get("data")) else {
            return;
        };
        // A message that lacks something is skipped.
        let _handled = match channel {
            "l2Book" => self.handle_l2_book(data),
            "trades" => self.handle_trades(data),
            "bbo" => self.handle_bbo(data),
            "activeAssetCtx" | "activeSpotAssetCtx" => self.handle_asset_ctx(data),
            "error" => {
                warn!("[hl] a request was refused: {data}");
                None
            }
            _ => None,
        };
    }

    fn handle_l2_book(&mut self, data: &Value) -> Option<()> {
        let coin = self.by_coin.get_mut(text(data, "coin")?)?;
        let levels = data.get("levels")?.as_array()?;
        let bids = parse_side(levels.first());
        let asks = parse_side(levels.get(1));
        let seq = coin.book.last_seq.wrapping_add(1);
        let ops = coin.book.apply_snapshot(seq, &bids, &asks);
        self.pub_shm
            .emit_book_ops(coin.local_id, time_ns(data), low_word(seq), &ops);
        Some(())
    }

    fn handle_trades(&mut self, data: &Value) -> Option<()> {
        for row in data.as_array()? {
            self.handle_trade(row);
        }
        Some(())
    }

    fn handle_trade(&mut self, row: &Value) -> Option<()> {
        let coin = self.by_coin.get(text(row, "coin")?)?;
        let px = decimal(row, "px", coin.book.px_decimals)?;
        let qty = decimal(row, "sz", coin.book.qty_decimals)?;
        let trade_id = row.get("tid").and_then(Value::as_u64).unwrap_or(0);
        let side = match text(row, "side") {
            Some("B") => 1,
            Some("A") => 2,
            _ => 0,
        };
        self.pub_shm
            .emit_trade(coin.local_id, time_ns(row), px, qty, trade_id, side);
        Some(())
    }

    fn handle_bbo(&mut self, data: &Value) -> Option<()> {
        let coin = self.by_coin.get(text(data, "coin")?)?;
        // `[Level | null, Level | null]`
        let bbo = data.get("bbo")?.as_array()?;
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(4);
        for (level, px_key, qty_key) in [
            (bbo.first(), KEY_BID, KEY_BIDDEPTH),
            (bbo.get(1), KEY_OFFER, KEY_OFFERDEPTH),
        ] {
            let Some(level) = level else { continue };
            if level.is_null() {
                // The side is empty. `hw-core` cannot forget a price, so it becomes 0.
                pairs.extend([(px_key, 0), (qty_key, 0)]);
                continue;
            }
            pairs.extend(decimal(level, "px", coin.book.px_decimals).map(|px| (px_key, px)));
            pairs.extend(decimal(level, "sz", coin.book.qty_decimals).map(|qty| (qty_key, qty)));
        }
        self.pub_shm
            .emit_kv_diffed(coin.local_id, time_ns(data), &pairs);
        Some(())
    }

    fn handle_asset_ctx(&mut self, data: &Value) -> Option<()> {
        let coin = self.by_coin.get(text(data, "coin")?)?;
        let ctx = data.get("ctx")?;
        let (px_decimals, qty_decimals) = (coin.book.px_decimals, coin.book.qty_decimals);
        let pairs: Vec<(KeyId, i64)> = [
            ("markPx", KEY_MARK_PRICE, px_decimals),
            ("oraclePx", KEY_INDEX_PRICE, px_decimals),
            ("funding", KEY_FUNDING_RATE, RATE_SCALE),
            ("openInterest", KEY_OPENPOSITION, qty_decimals),
            // Of the last 24 hours, not of the day. The exchange sends no high and low.
            ("prevDayPx", KEY_OPEN24H, px_decimals),
            ("dayBaseVlm", KEY_VOL24H, qty_decimals),
            ("dayNtlVlm", KEY_VAL24H, AMOUNT_SCALE),
        ]
        .into_iter()
        .filter_map(|(name, key, scale)| Some((key, decimal(ctx, name, scale)?)))
        .collect();
        self.pub_shm.emit_kv_diffed(coin.local_id, now_ns(), &pairs);
        Some(())
    }
}

fn text<'a>(object: &'a Value, name: &str) -> Option<&'a str> {
    object.get(name)?.as_str()
}

/// A number that the exchange sends as text.
fn decimal(object: &Value, name: &str, scale: u8) -> Option<i64> {
    parse_fixed_decimal(text(object, name)?, scale)
}

/// `time` in nanoseconds, or 0 if it is missing.
fn time_ns(object: &Value) -> u64 {
    let ms = object.get("time").and_then(Value::as_u64).unwrap_or(0);
    ms.saturating_mul(NS_PER_MS)
}

/// The lowest 32 bits. The sequence number of a record starts over after them.
fn low_word(seq: u64) -> u32 {
    let [a, b, c, d, ..] = seq.to_le_bytes();
    u32::from_le_bytes([a, b, c, d])
}

fn parse_side(side: Option<&Value>) -> Vec<BookLevelRaw> {
    let levels = side.and_then(Value::as_array).into_iter().flatten();
    levels
        .filter_map(|level| {
            let orders = level.get("n").and_then(Value::as_u64).unwrap_or(0);
            let orders = u32::try_from(orders).unwrap_or(u32::MAX);
            Some(BookLevelRaw::new(
                text(level, "px")?,
                text(level, "sz")?,
                orders,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hl_l2book_null_bbo_trades_and_oracle_ctx() {
        let mut mapper =
            HyperliquidMapper::new(20, CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp));
        let id = mapper.register_coin("BTC", 1, 5);
        assert_eq!(mapper.pub_shm.meta(id).unwrap().path, "HL.PERP.BTC");

        // Null ask side in BBO must NOT panic or fail deserialization!
        let bbo_null = r#"{"channel":"bbo","data":{"coin":"BTC","time":1700000001000,"bbo":[{"px":"95000.5","sz":"1.25000","n":3},null]}}"#;
        mapper.on_ws_text(bbo_null);

        // l2Book snapshot
        let l2 = r#"{"channel":"l2Book","data":{"coin":"BTC","time":1700000002000,"levels":[[{"px":"95000.0","sz":"2.00000","n":2}],[{"px":"95001.0","sz":"1.50000","n":1}]]}}"#;
        mapper.on_ws_text(l2);
        assert_eq!(
            mapper.by_coin["BTC"].book.best_bid(),
            Some((950_000, 200_000))
        );
        assert_eq!(
            mapper.by_coin["BTC"].book.best_ask(),
            Some((950_010, 150_000))
        );

        // activeAssetCtx emits oraclePx as KEY_INDEX_PRICE
        let ctx = r#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"markPx":"95000.4","oraclePx":"94999.8","funding":"0.0000125","openInterest":"500.12345"}}}"#;
        mapper.on_ws_text(ctx);

        // trades with real tid
        let tr = r#"{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"95001.0","sz":"0.01000","time":1700000003000,"tid":987654321}]}"#;
        mapper.on_ws_text(tr);

        let slots = mapper.pub_shm.take_mem_slots();
        let trades: Vec<_> = slots.iter().filter_map(|s| s.as_trade()).collect();
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].trade_id, 987654321);
        assert_eq!(trades[0].qty, 1_000);
        assert_eq!(trades[0].qty_decimals, 5);
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_INDEX_PRICE && kv.values[i] == 949_998)
            })
        }));
    }

    /// Shortened messages of the exchange.
    #[test]
    fn perpetuals_and_spot_have_statistics() {
        for (channel, coin) in [
            ("activeAssetCtx", "BTC"),
            ("activeSpotAssetCtx", "PURR/USDC"),
        ] {
            let shm = CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp);
            let mut mapper = HyperliquidMapper::new(20, shm);
            mapper.register_coin(coin, 1, 1);
            mapper.pub_shm.take_mem_slots();
            mapper.on_ws_text(&format!(
                r#"{{"channel":"{channel}","data":{{"coin":"{coin}","ctx":{{"prevDayPx":"49.0","dayNtlVlm":"123.456","dayBaseVlm":"2.5"}}}}}}"#
            ));
            let kv = mapper.pub_shm.take_mem_slots()[0].as_kv_update().unwrap();
            let sent: Vec<_> = kv.key_ids.into_iter().zip(kv.values).collect();
            let expected = [(KEY_OPEN24H, 490), (KEY_VOL24H, 25), (KEY_VAL24H, 12_346)];
            assert_eq!(sent[..usize::from(kv.count)], expected);
        }
    }

    #[test]
    fn unusable_messages_send_nothing() {
        let mut mapper =
            HyperliquidMapper::new(20, CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp));
        mapper.register_coin("BTC", 1, 5);
        mapper.pub_shm.take_mem_slots();
        for raw in [
            "",
            "{",
            "[]",
            r#"{"channel":"pong"}"#,
            r#"{"channel":"other","data":{"coin":"BTC"}}"#,
            r#"{"channel":"l2Book","data":{"coin":"BTC"}}"#,
            r#"{"channel":"l2Book","data":{"coin":"ETH","levels":[[],[]]}}"#,
            r#"{"channel":"trades","data":[{"coin":"BTC","px":"x","sz":"1"},7]}"#,
            r#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"markPx":1}}}"#,
        ] {
            mapper.on_ws_text(raw);
            assert!(mapper.pub_shm.take_mem_slots().is_empty(), "{raw}");
        }
    }

    #[test]
    fn extreme_numbers_do_not_wrap() {
        assert_eq!(time_ns(&serde_json::json!({ "time": u64::MAX })), u64::MAX);
        assert_eq!(time_ns(&serde_json::json!({})), 0);
        assert_eq!(low_word(0x1_0000_0002), 2);
        let side = serde_json::json!([{ "px": "1", "sz": "2", "n": u64::MAX }, { "px": "1" }]);
        let levels = parse_side(Some(&side));
        assert_eq!(levels.len(), 1);
        assert_eq!(levels[0].num_orders, u32::MAX);
    }

    #[test]
    fn coins_go_to_their_board() {
        for (coin, path) in [
            ("BTC", "HL.PERP.BTC"),
            ("PURR/USDC", "HL.SPOT.PURR_USDC"),
            ("xyz:TSLA", "HL.HIP3.XYZ_TSLA"),
        ] {
            let mut mapper = HyperliquidMapper::new(
                20,
                CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp),
            );
            let id = mapper.register_coin(coin, 2, 4);
            assert_eq!(mapper.register_coin(coin, 2, 4), id);
            assert_eq!(mapper.pub_shm.meta(id).unwrap().path, path);
        }
    }

    /// A fault in an earlier version: the old price of a side that was gone stayed.
    #[test]
    fn an_empty_side_of_the_quote_is_zero() {
        let shm = CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp);
        let mut mapper = HyperliquidMapper::new(20, shm);
        mapper.register_coin("BTC", 1, 2);
        let mut quote = |bbo: &str| {
            mapper.pub_shm.take_mem_slots();
            mapper.on_ws_text(&format!(
                r#"{{"channel":"bbo","data":{{"coin":"BTC","time":1,"bbo":{bbo}}}}}"#
            ));
            let kv = mapper.pub_shm.take_mem_slots()[0].as_kv_update().unwrap();
            let pairs = kv.key_ids.into_iter().zip(kv.values);
            pairs.take(usize::from(kv.count)).collect::<Vec<_>>()
        };
        let ask = r#"{"px":"5","sz":"1"}"#;
        assert_eq!(quote(&format!(r#"[{{"px":"4","sz":"1"}},{ask}]"#)).len(), 4);
        assert_eq!(
            quote(&format!("[null,{ask}]")),
            [(KEY_BID, 0), (KEY_BIDDEPTH, 0)]
        );
        assert_eq!(quote("[null,null]"), [(KEY_OFFER, 0), (KEY_OFFERDEPTH, 0)]);
    }
}
