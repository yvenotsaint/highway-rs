#![forbid(unsafe_code)]

//! From the messages of the exchange to records for `hw-core`.

use std::collections::BTreeSet;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::fields::{
    aggressor, checksum, decimal, levels, low_word, statistic, text, time_ns, time_value,
};
use hw_crypto::{
    normalize_trade_id, now_ns, sanitize_symbol, CryptoShmPublisher, Listed, LocalOrderBook,
    TradingStatus,
};
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA, KEY_HIGH24H, KEY_INDEX_PRICE,
    KEY_LOW24H, KEY_MARK_IV, KEY_MARK_PRICE, KEY_NEXT_FUNDING_TS, KEY_OPEN24H, KEY_OPENPOSITION,
    KEY_THETA, KEY_UNDERLYING_PX, KEY_VAL24H, KEY_VEGA, KEY_VOL24H,
};
use hw_types::KeyId;
use log::warn;
use serde_json::Value;

use crate::listing::{index_of, trading_status};
use crate::product::InstType;

const RATE_SCALE: u8 = 8;
const AMOUNT_SCALE: u8 = 2;

struct Instrument {
    local_id: u32,
    book: LocalOrderBook,
}

/// Turns the messages of the exchange into records for `hw-core`.
pub(crate) struct OkxMapper {
    inst_type: InstType,
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, Instrument, RandomState>,
    /// Instruments that the exchange has named and that are not published.
    unknown: Vec<(String, TradingStatus)>,
    /// Subscriptions that the exchange has refused: the channel and the instrument.
    refused: Vec<(String, String)>,
}

impl OkxMapper {
    pub(crate) fn new(inst_type: InstType, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            inst_type,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
            unknown: Vec::new(),
            refused: Vec::new(),
        }
    }

    /// Returns the number under which it is published.
    pub(crate) fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        let key = name.trim().to_ascii_uppercase();
        if let Some(known) = self.by_sym.get(&key) {
            return known.local_id;
        }
        let path = format!("OKX.{}.{}", self.inst_type.board(), sanitize_symbol(&key));
        let (px_decimals, qty_decimals) = (listed.px_decimals, listed.qty_decimals);
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.inst_type.source_id(),
            self.inst_type.class(),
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

    pub(crate) fn take_refused(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.refused)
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

    /// Publish a message. What the exchange sends for a whole index or family is published for
    /// `own` only, if that is given. Returns the instrument whose book must be loaded again.
    pub(crate) fn on_ws_text(&mut self, raw: &str, own: Option<&[String]>) -> Option<String> {
        // Also ends here for "pong".
        let message: Value = serde_json::from_str(raw).ok()?;
        if let Some(event) = text(&message, "event") {
            if event == "error" && !has_ended_already(&message) {
                warn!(
                    "[okx] ws error code={} msg={}",
                    text(&message, "code").unwrap_or(""),
                    text(&message, "msg").unwrap_or("")
                );
                self.refused.extend(refused_subscription(&message));
            }
            return None;
        }
        let arg = message.get("arg")?;
        let channel = text(arg, "channel")?;
        let data = message.get("data")?.as_array()?;
        if matches!(
            channel,
            "books" | "books5" | "books50-l2-tbt" | "books-l2-tbt"
        ) {
            let action = text(&message, "action").unwrap_or("");
            return self.handle_books(text(arg, "instId")?, action, data);
        }
        if channel == "opt-summary" {
            self.handle_summaries(data, own);
            return None;
        }
        for item in data {
            // An item that lacks something is skipped.
            let _handled = match channel {
                "trades" => self.handle_trade(item),
                "index-tickers" => self.handle_index_price(item, own),
                "tickers" => self.handle_statistics(item),
                "instruments" => self.handle_state(item),
                _ => self.handle_values(channel, item),
            };
        }
        None
    }

    fn handle_books(&mut self, inst_id: &str, action: &str, data: &[Value]) -> Option<String> {
        let key = inst_id.to_ascii_uppercase();
        let Instrument { local_id, book } = self.by_sym.get_mut(&key)?;
        let snapshot = matches!(action, "snapshot" | "");
        if !snapshot && action != "update" {
            return None;
        }
        for item in data {
            let seq = item.get("seqId").and_then(Value::as_u64).unwrap_or(0);
            let (bids, asks) = (levels(item, "bids"), levels(item, "asks"));
            let ops = if snapshot {
                book.apply_snapshot(seq, &bids, &asks)
            } else {
                // -1 in a snapshot
                let previous = item.get("prevSeqId").and_then(Value::as_u64);
                // The same number again is a sign of life without a change.
                if !book.synced || previous == Some(seq) {
                    continue;
                }
                if previous.is_some_and(|previous| previous != book.last_seq) {
                    let last = book.last_seq;
                    warn!("[okx] {key}: {previous:?} -> {seq} does not follow {last}; resync");
                    book.reset();
                    self.pub_shm.begin_resync(*local_id);
                    return Some(key);
                }
                book.apply_deltas(seq, &bids, &asks)
            };
            if checksum(item).is_some_and(|sum| !book.verify_okx_bitget_crc32(sum)) {
                warn!("[okx] {key}: wrong checksum after {action} {seq}; resync");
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

    fn instrument(&self, item: &Value) -> Option<&Instrument> {
        self.by_sym.get(&text(item, "instId")?.to_ascii_uppercase())
    }

    fn handle_trade(&mut self, item: &Value) -> Option<()> {
        let Instrument { local_id, book } = self.instrument(item)?;
        let local_id = *local_id;
        let px = decimal(item, "px", book.px_decimals)?;
        let qty = decimal(item, "sz", book.qty_decimals)?;
        let trade_id = text(item, "tradeId").map_or(0, normalize_trade_id);
        let side = aggressor(item, "side");
        self.pub_shm
            .emit_trade(local_id, time_ns(item, "ts"), px, qty, trade_id, side);
        Some(())
    }

    /// The Greeks of all options of a family.
    fn handle_summaries(&mut self, data: &[Value], own: Option<&[String]>) {
        let own: Option<BTreeSet<&str>> =
            own.map(|names| names.iter().map(String::as_str).collect());
        for item in data {
            let is_own = |name| own.as_ref().is_none_or(|own| own.contains(name));
            if text(item, "instId").is_some_and(is_own) {
                // An item that lacks something is skipped.
                let _handled = self.handle_values("opt-summary", item);
            }
        }
    }

    /// The price of an index such as `BTC-USDT` goes to every instrument on it.
    fn handle_index_price(&mut self, item: &Value, own: Option<&[String]>) -> Option<()> {
        let index = text(item, "instId")?.to_ascii_uppercase();
        let names: Vec<&String> = match own {
            Some(own) => own.iter().collect(),
            None => self.by_sym.keys().collect(),
        };
        for name in names {
            if index_of(name) != index {
                continue;
            }
            let Some(Instrument { local_id, book }) = self.by_sym.get(name) else {
                continue;
            };
            if let Some(px) = decimal(item, "idxPx", book.px_decimals) {
                let pairs = [(KEY_INDEX_PRICE, px)];
                self.pub_shm
                    .emit_kv_diffed(*local_id, time_ns(item, "ts"), &pairs);
            }
        }
        Some(())
    }

    /// The statistics of the last 24 hours. The prices of this message come from other channels.
    fn handle_statistics(&mut self, item: &Value) -> Option<()> {
        let Instrument { local_id, book } = self.instrument(item)?;
        let (local_id, px, qty) = (*local_id, book.px_decimals, book.qty_decimals);
        let fields = [
            ("open24h", KEY_OPEN24H, px),
            ("high24h", KEY_HIGH24H, px),
            ("low24h", KEY_LOW24H, px),
            // In contracts, as the sizes of trades, or for spot in the coin.
            ("vol24h", KEY_VOL24H, qty),
        ];
        // For contracts it is in the coin too.
        let is_spot = self.inst_type == InstType::Spot;
        let amount = is_spot.then_some(("volCcy24h", KEY_VAL24H, AMOUNT_SCALE));
        let pairs: Vec<(KeyId, i64)> = fields
            .into_iter()
            .chain(amount)
            .filter_map(|(name, key, scale)| Some((key, statistic(item, name, scale)?)))
            .collect();
        self.pub_shm
            .emit_kv_diffed(local_id, time_ns(item, "ts"), &pairs);
        Some(())
    }

    /// The exchange sends an instrument again when something about it has changed.
    fn handle_state(&mut self, item: &Value) -> Option<()> {
        let status = trading_status(text(item, "state")?);
        let Some(Instrument { local_id, .. }) = self.instrument(item) else {
            let name = text(item, "instId")?.to_ascii_uppercase();
            self.unknown.push((name, status));
            return None;
        };
        let local_id = *local_id;
        self.pub_shm
            .emit_kv_diffed(local_id, now_ns(), &[status.pair()]);
        Some(())
    }

    fn handle_values(&mut self, channel: &str, item: &Value) -> Option<()> {
        let Instrument { local_id, book } = self.instrument(item)?;
        let local_id = *local_id;
        let fields: &[(&str, KeyId, u8)] = match channel {
            "mark-price" => &[("markPx", KEY_MARK_PRICE, book.px_decimals)],
            "open-interest" => &[("oi", KEY_OPENPOSITION, book.qty_decimals)],
            "funding-rate" => &[("fundingRate", KEY_FUNDING_RATE, RATE_SCALE)],
            // In dollars, as other exchanges send them. Without `BS` they are in the coin.
            "opt-summary" => &[
                ("deltaBS", KEY_DELTA, RATE_SCALE),
                ("gammaBS", KEY_GAMMA, RATE_SCALE),
                ("vegaBS", KEY_VEGA, RATE_SCALE),
                ("thetaBS", KEY_THETA, RATE_SCALE),
                ("markVol", KEY_MARK_IV, RATE_SCALE),
                ("bidVol", KEY_BID_IV, RATE_SCALE),
                ("askVol", KEY_ASK_IV, RATE_SCALE),
                ("fwdPx", KEY_UNDERLYING_PX, book.px_decimals),
            ],
            _ => return None,
        };
        let mut pairs: Vec<(KeyId, i64)> = fields
            .iter()
            .filter_map(|&(name, key, scale)| Some((key, decimal(item, name, scale)?)))
            .collect();
        if channel == "funding-rate" {
            // `nextFundingTime` is the one after that.
            pairs.extend(time_value(item, "fundingTime").map(|at| (KEY_NEXT_FUNDING_TS, at)));
        }
        // The time of the message, not that of the next funding.
        self.pub_shm
            .emit_kv_diffed(local_id, time_ns(item, "ts"), &pairs);
        Some(())
    }
}

/// The channel and the instrument of a subscription that the exchange does not know. It names them
/// in the text only.
fn refused_subscription(error: &Value) -> Option<(String, String)> {
    if text(error, "code") != Some("60018") {
        return None;
    }
    let (_, subject) = text(error, "msg")?.split_once("channel:")?;
    let (channel, rest) = subject.split_once(",instId:")?;
    let (name, _) = rest.split_once(" doesn't exist")?;
    Some((channel.to_owned(), name.to_owned()))
}

/// The exchange has removed an expired instrument, and so its subscriptions, before the adapter
/// ended them. There is one such answer for each channel of each instrument.
fn has_ended_already(error: &Value) -> bool {
    text(error, "code") == Some("60035")
        && text(error, "msg").is_some_and(|msg| msg.starts_with("Unsubscribe failed"))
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

    fn register(mapper: &mut OkxMapper, name: &str, px_decimals: u8, qty_decimals: u8) -> u32 {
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
    fn okx_crc32_book_resync_funding_ts_and_opt_greeks() {
        let mut mapper = OkxMapper::new(
            InstType::Swap,
            20,
            CryptoShmPublisher::in_memory(SourceId::OkxDeriv),
        );
        register(&mut mapper, "BTC-USDT-SWAP", 1, 2);

        let cs = okx_bitget_book_checksum(
            [("3366.1", "7"), ("3366", "6")],
            [("3366.8", "9"), ("3368", "8")],
        );
        let snap = format!(
            r#"{{"arg":{{"channel":"books","instId":"BTC-USDT-SWAP"}},"action":"snapshot","data":[{{"bids":[["3366.1","7","0","1"],["3366","6","0","1"]],"asks":[["3366.8","9","0","1"],["3368","8","0","1"]],"ts":"1700000001000","checksum":{cs},"seqId":100,"prevSeqId":-1}}]}}"#
        );
        assert!(mapper.on_ws_text(&snap, None).is_none());

        // Bad CRC32 triggers resync return value.
        let bad = r#"{"arg":{"channel":"books","instId":"BTC-USDT-SWAP"},"action":"update","data":[{"bids":[["3366.1","5","0","1"]],"asks":[],"ts":"1700000001100","checksum":12345,"seqId":101,"prevSeqId":100}]}"#;
        assert_eq!(
            mapper.on_ws_text(bad, None).as_deref(),
            Some("BTC-USDT-SWAP")
        );

        // Funding rate uses frame `ts` (not future `fundingTime`).
        let fund = r#"{"arg":{"channel":"funding-rate","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","fundingRate":"0.0001","fundingTime":"1700028800000","nextFundingTime":"1700057600000","ts":"1700000002000"}]}"#;
        mapper.on_ws_text(fund, None);
        let slots = mapper.pub_shm.take_mem_slots();
        let fund_slot = slots
            .iter()
            .find(|s| {
                s.as_kv_update().is_some_and(|kv| {
                    (0..kv.count as usize).any(|i| kv.key_ids[i] == KEY_FUNDING_RATE)
                })
            })
            .unwrap();
        assert_eq!(fund_slot.hdr.ts_venue, 1_700_000_002_000_000_000);
    }

    #[test]
    fn an_index_price_goes_only_to_instruments_on_it() {
        let shm = CryptoShmPublisher::in_memory(SourceId::OkxDeriv);
        let mut mapper = OkxMapper::new(InstType::Futures, 20, shm);
        let on_it =
            ["BTC-USD-270129", "BTC-USD_UM-270129"].map(|name| register(&mut mapper, name, 1, 0));
        register(&mut mapper, "BTC-USDT-270129", 1, 0);
        mapper.pub_shm.take_mem_slots();
        let price = json!({"arg": {"channel": "index-tickers", "instId": "BTC-USD"},
            "data": [{"instId": "BTC-USD", "idxPx": "5.0", "ts": "1"}]});
        assert_eq!(mapper.on_ws_text(&price.to_string(), None), None);
        let slots = mapper.pub_shm.take_mem_slots();
        let mut sent: Vec<u32> = slots.iter().map(|slot| slot.hdr.inst).collect();
        sent.sort_unstable();
        assert_eq!(sent, on_it);
    }

    /// Shortened messages of the exchange.
    #[test]
    fn statistics_and_changes_of_the_state() {
        let ticker = r#"{"arg":{"channel":"tickers","instId":"X"},"data":[{"instId":"X","last":"7","open24h":"49","high24h":"50.5","low24h":"48","volCcy24h":"123.456","vol24h":"2.5","ts":"1"}]}"#;
        let state = r#"{"arg":{"channel":"instruments","instType":"SPOT"},"data":[{"instId":"OTHER","state":"suspend"},{"instId":"X","state":"suspend"}]}"#;
        let expected = [
            (KEY_OPEN24H, 490),
            (KEY_HIGH24H, 505),
            (KEY_LOW24H, 480),
            (KEY_VOL24H, 25),
            (KEY_VAL24H, 12_346),
        ];
        for (inst_type, count) in [(InstType::Spot, 5), (InstType::Swap, 4)] {
            let shm = CryptoShmPublisher::in_memory(inst_type.source_id());
            let mut mapper = OkxMapper::new(inst_type, 20, shm);
            register(&mut mapper, "X", 1, 1);
            let mut sent = |raw: &str| {
                mapper.pub_shm.take_mem_slots();
                assert_eq!(mapper.on_ws_text(raw, None), None);
                let slots = mapper.pub_shm.take_mem_slots();
                assert_eq!(slots.len(), 1);
                let kv = slots[0].as_kv_update().unwrap();
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                pairs.take(usize::from(kv.count)).collect::<Vec<_>>()
            };
            assert_eq!(sent(ticker), expected[..count]);
            assert_eq!(sent(state), [(hw_types::keys::KEY_TRADINGSTATUS, 2)]);
        }
    }

    #[test]
    fn a_resync_ends_with_the_next_snapshot() {
        let shm = CryptoShmPublisher::in_memory(SourceId::OkxDeriv);
        let mut mapper = OkxMapper::new(InstType::Swap, 20, shm);
        register(&mut mapper, "X", 1, 0);
        let frame = |action, seq: i64, prev: i64| {
            json!({"arg": {"channel": "books", "instId": "X"}, "action": action, "data": [
                {"bids": [["1.0", "7", "0", "1"]], "asks": [], "ts": "1", "seqId": seq, "prevSeqId": prev}
            ]})
            .to_string()
        };
        assert_eq!(mapper.on_ws_text(&frame("snapshot", 10, -1), None), None);
        assert_eq!(
            mapper.on_ws_text(&frame("update", 13, 12), None).as_deref(),
            Some("X")
        );
        assert_eq!(mapper.on_ws_text(&frame("update", 14, 13), None), None);
        assert_eq!(mapper.on_ws_text(&frame("snapshot", 20, -1), None), None);
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            marks(&mapper.pub_shm.take_mem_slots()),
            [ResyncBegin, ResyncEnd, Online]
        );
    }

    /// Faults in an earlier version: the greeks were in the coin, and the funding time was that
    /// of the period after the next one.
    #[test]
    fn greeks_are_in_dollars_and_the_next_funding_is_the_nearest() {
        let shm = CryptoShmPublisher::in_memory(SourceId::OkxDeriv);
        let mut mapper = OkxMapper::new(InstType::Option, 20, shm);
        let listed = Listed::new("0.0001", "1").unwrap();
        mapper.register("BTC-USD-270326-50000-C", &listed);
        mapper.pub_shm.take_mem_slots();
        for (channel, fields) in [
            (
                "opt-summary",
                r#""theta":"-0.0003","thetaBS":"-15.5","delta":"0.4","deltaBS":"0.5""#,
            ),
            (
                "funding-rate",
                r#""fundingRate":"0.1","fundingTime":"1000","nextFundingTime":"2000""#,
            ),
        ] {
            mapper.on_ws_text(&format!(
                r#"{{"arg":{{"channel":"{channel}"}},"data":[{{"instId":"BTC-USD-270326-50000-C",{fields},"ts":"1"}}]}}"#
            ), None);
        }
        let mut values = Vec::new();
        for slot in mapper.pub_shm.take_mem_slots() {
            let kv = slot.as_kv_update().unwrap();
            let pairs = kv.key_ids.into_iter().zip(kv.values);
            values.extend(pairs.take(usize::from(kv.count)));
        }
        for expected in [
            (KEY_THETA, -1_550_000_000),
            (KEY_DELTA, 50_000_000),
            (KEY_NEXT_FUNDING_TS, 1_000_000_000),
        ] {
            assert!(values.contains(&expected), "{expected:?} in {values:?}");
        }
    }

    /// Shortened messages of the exchange.
    #[test]
    fn only_the_end_of_an_expired_instrument_is_no_fault() {
        let error = |code: &str, msg: &str| {
            has_ended_already(&serde_json::json!({"event": "error", "code": code, "msg": msg}))
        };
        let gone = "channel:books,instId:BTC-USD-261227-38000-C doesn't exist.";
        assert!(error(
            "60035",
            &format!("Unsubscribe failed, wrong URL or {gone}")
        ));
        assert!(!error("60018", &format!("Wrong URL or {gone}")));
        assert!(!error("60035", "Something else"));
        assert!(!error("60012", "Invalid request"));
    }
}
