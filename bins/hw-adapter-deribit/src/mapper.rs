#![forbid(unsafe_code)]

//! From the messages of the exchange to records for `hw-core`.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_crypto::fields::{aggressor, low_word, statistic, text, time_ns};
use hw_crypto::{
    normalize_trade_id, parse_json_decimal, sanitize_symbol, BookLevelRaw, CryptoShmPublisher,
    Listed, LocalOrderBook, TradingStatus,
};
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID, KEY_BIDDEPTH, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA,
    KEY_HIGH24H, KEY_INDEX_PRICE, KEY_LAST, KEY_LOW24H, KEY_MARK_IV, KEY_MARK_PRICE, KEY_OFFER,
    KEY_OFFERDEPTH, KEY_OPENPOSITION, KEY_THETA, KEY_UNDERLYING_PX, KEY_VAL24H, KEY_VEGA,
    KEY_VOL24H,
};
use hw_types::{InstrumentClass, KeyId, SourceId};
use log::warn;
use serde_json::Value;

use crate::listing::trading_status;

const RATE_SCALE: u8 = 8;
const AMOUNT_SCALE: u8 = 2;

/// Turns the percentages of the exchange into fractions of [`RATE_SCALE`], as other venues
/// send their volatility.
const PERCENT_SCALE: u8 = RATE_SCALE - 2;

/// What the message asks of the adapter.
pub(crate) enum Action {
    /// It checks whether the adapter is still there.
    AnswerTest,
    /// The book of this instrument has a gap.
    ReloadBook(String),
    /// The exchange names an instrument that is not published.
    Unknown(String, TradingStatus),
}

/// The part of the path, and what the instrument is.
pub(crate) fn classify(name: &str) -> (&'static str, SourceId, InstrumentClass) {
    let upper = name.to_ascii_uppercase();
    if upper.ends_with("-PERPETUAL") {
        ("PERP", SourceId::DeribitDeriv, InstrumentClass::Perpetual)
    } else if upper.ends_with("-C") || upper.ends_with("-P") {
        ("OPT", SourceId::DeribitDeriv, InstrumentClass::Option)
    } else if upper.contains('_') && !upper.contains('-') {
        ("SPOT", SourceId::DeribitSpot, InstrumentClass::Spot)
    } else {
        ("FUT", SourceId::DeribitDeriv, InstrumentClass::Future)
    }
}

struct Instrument {
    local_id: u32,
    book: LocalOrderBook,
}

/// Turns the messages of the exchange into records for `hw-core`.
pub(crate) struct DeribitMapper {
    book_depth: usize,
    pub(crate) pub_shm: CryptoShmPublisher,
    by_inst: HashMap<String, Instrument, RandomState>,
}

impl DeribitMapper {
    pub(crate) fn new(book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            book_depth,
            pub_shm,
            by_inst: HashMap::with_hasher(RandomState::new()),
        }
    }

    /// Returns the number under which it is published.
    pub(crate) fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        let key = name.trim().to_ascii_uppercase();
        if let Some(known) = self.by_inst.get(&key) {
            return known.local_id;
        }
        let (board, source, class) = classify(&key);
        let path = format!("DERIBIT.{board}.{}", sanitize_symbol(&key));
        let (px_decimals, qty_decimals) = (listed.px_decimals, listed.qty_decimals);
        let local_id = self.pub_shm.register_instrument(
            &path,
            source,
            class,
            px_decimals,
            qty_decimals,
            &listed.refs,
        );
        let book = LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth);
        self.by_inst.insert(key, Instrument { local_id, book });
        local_id
    }

    pub(crate) fn forget(&mut self, name: &str) {
        self.by_inst.remove(name);
    }

    /// Returns the numbers of the instruments.
    pub(crate) fn reset_books_of(&mut self, names: &[String]) -> Vec<u32> {
        let mut local_ids = Vec::with_capacity(names.len());
        for name in names {
            if let Some(Instrument { local_id, book }) = self.by_inst.get_mut(name) {
                book.reset();
                local_ids.push(*local_id);
            }
        }
        local_ids
    }

    pub(crate) fn reset_books(&mut self) {
        for instrument in self.by_inst.values_mut() {
            instrument.book.reset();
        }
    }

    /// Publish a message. Returns what the exchange needs then.
    pub(crate) fn on_ws_text(&mut self, raw: &str) -> Option<Action> {
        let message: Value = serde_json::from_str(raw).ok()?;
        if let Some(error) = message.get("error") {
            warn!("[deribit] json-rpc error: {error}");
            return None;
        }
        let method = text(&message, "method")?;
        let params = message.get("params")?;
        if method == "heartbeat" {
            return (text(params, "type") == Some("test_request")).then_some(Action::AnswerTest);
        }
        if method != "subscription" {
            return None;
        }
        let data = params.get("data")?;
        match text(params, "channel")?.split('.').next()? {
            "book" => return self.handle_book(data),
            "trades" => {
                for row in data.as_array()? {
                    self.handle_trade(row);
                }
            }
            "ticker" => {
                self.handle_ticker(data);
            }
            "instrument" => return self.handle_state(data),
            _ => {}
        }
        None
    }

    fn handle_book(&mut self, data: &Value) -> Option<Action> {
        let key = text(data, "instrument_name")?.to_ascii_uppercase();
        let Instrument { local_id, book } = self.by_inst.get_mut(&key)?;
        let kind = text(data, "type").unwrap_or("snapshot");
        let seq = data.get("change_id").and_then(Value::as_u64).unwrap_or(0);
        let (bids, asks) = (book_side(data, "bids"), book_side(data, "asks"));
        let snapshot = kind == "snapshot";
        let ops = if snapshot {
            book.apply_snapshot(seq, &bids, &asks)
        } else {
            if kind != "change" || !book.synced {
                return None;
            }
            let previous = data.get("prev_change_id").and_then(Value::as_u64);
            if previous.is_some_and(|previous| previous != book.last_seq) {
                let last = book.last_seq;
                warn!("[deribit] {key}: {previous:?} -> {seq} does not follow {last}; resync");
                book.reset();
                self.pub_shm.begin_resync(*local_id);
                return Some(Action::ReloadBook(key));
            }
            book.apply_deltas(seq, &bids, &asks)
        };
        self.pub_shm
            .emit_book_ops(*local_id, time_ns(data, "timestamp"), low_word(seq), &ops);
        if snapshot {
            self.pub_shm.book_loaded(*local_id);
        }
        None
    }

    fn handle_trade(&mut self, row: &Value) -> Option<()> {
        let key = text(row, "instrument_name")?.to_ascii_uppercase();
        let Instrument { local_id, book } = self.by_inst.get(&key)?;
        let px = parse_json_decimal(row.get("price")?, book.px_decimals)?;
        let qty = parse_json_decimal(row.get("amount")?, book.qty_decimals)?;
        let trade_id = text(row, "trade_id").map_or(0, normalize_trade_id);
        let side = aggressor(row, "direction");
        let ts_ns = time_ns(row, "timestamp");
        self.pub_shm
            .emit_trade(*local_id, ts_ns, px, qty, trade_id, side);
        Some(())
    }

    fn handle_ticker(&mut self, data: &Value) -> Option<()> {
        let key = text(data, "instrument_name")?.to_ascii_uppercase();
        let Instrument { local_id, book } = self.by_inst.get(&key)?;
        let (px, qty) = (book.px_decimals, book.qty_decimals);
        let fields = [
            ("/best_bid_price", KEY_BID, px),
            ("/best_bid_amount", KEY_BIDDEPTH, qty),
            ("/best_ask_price", KEY_OFFER, px),
            ("/best_ask_amount", KEY_OFFERDEPTH, qty),
            ("/last_price", KEY_LAST, px),
            ("/mark_price", KEY_MARK_PRICE, px),
            ("/index_price", KEY_INDEX_PRICE, px),
            ("/underlying_price", KEY_UNDERLYING_PX, px),
            ("/open_interest", KEY_OPENPOSITION, qty),
            ("/funding_8h", KEY_FUNDING_RATE, RATE_SCALE),
            ("/mark_iv", KEY_MARK_IV, PERCENT_SCALE),
            ("/bid_iv", KEY_BID_IV, PERCENT_SCALE),
            ("/ask_iv", KEY_ASK_IV, PERCENT_SCALE),
            ("/greeks/delta", KEY_DELTA, RATE_SCALE),
            ("/greeks/gamma", KEY_GAMMA, RATE_SCALE),
            ("/greeks/vega", KEY_VEGA, RATE_SCALE),
            ("/greeks/theta", KEY_THETA, RATE_SCALE),
        ];
        let mut pairs: Vec<(KeyId, i64)> = fields
            .into_iter()
            .filter_map(|(path, key_id, scale)| {
                Some((key_id, parse_json_decimal(data.pointer(path)?, scale)?))
            })
            .collect();
        pairs.extend(statistics(&key, data.get("stats"), px, qty));
        pairs.extend(text(data, "state").map(|state| trading_status(state).pair()));
        self.pub_shm
            .emit_kv_diffed(*local_id, time_ns(data, "timestamp"), &pairs);
        Some(())
    }

    /// A change of the state, for which there may be no ticker any more.
    fn handle_state(&mut self, data: &Value) -> Option<Action> {
        let key = text(data, "instrument_name")?.to_ascii_uppercase();
        let status = trading_status(text(data, "state")?);
        let Some(Instrument { local_id, .. }) = self.by_inst.get(&key) else {
            return Some(Action::Unknown(key, status));
        };
        self.pub_shm
            .emit_kv_diffed(*local_id, time_ns(data, "timestamp"), &[status.pair()]);
        None
    }
}

/// The statistics of the last 24 hours. The exchange has no price at their start.
fn statistics(name: &str, stats: Option<&Value>, px: u8, qty: u8) -> Vec<(KeyId, i64)> {
    // The size of inverse futures is in dollars, and `volume` always in the coin.
    let is_inverse = matches!(classify(name).0, "PERP" | "FUT") && !name.contains('_');
    let volume = if is_inverse { "volume_usd" } else { "volume" };
    let fields = [
        ("high", KEY_HIGH24H, px),
        ("low", KEY_LOW24H, px),
        (volume, KEY_VOL24H, qty),
        // In the currency of the price. Options and some spot pairs do not have it.
        ("volume_notional", KEY_VAL24H, AMOUNT_SCALE),
    ];
    let read = |(field, key, scale)| Some((key, statistic(stats?, field, scale)?));
    fields.into_iter().filter_map(read).collect()
}

/// Levels are `["new" | "change" | "delete", price, quantity]` or `[price, quantity]`.
fn book_side(data: &Value, name: &str) -> Vec<BookLevelRaw> {
    let rows = data.get(name).and_then(Value::as_array);
    rows.into_iter().flatten().filter_map(book_level).collect()
}

fn book_level(row: &Value) -> Option<BookLevelRaw> {
    let (action, px, qty) = match row.as_array()?.as_slice() {
        [Value::String(action), px, qty, ..] => (action.as_str(), px, qty),
        [px, qty, ..] => ("", px, qty),
        _ => return None,
    };
    let qty = if action == "delete" {
        "0".to_owned()
    } else {
        number(qty)?
    };
    Some(BookLevelRaw::new(number(px)?, qty, 0))
}

/// A number as the exchange wrote it, to read it without rounding.
pub(crate) fn number(value: &Value) -> Option<String> {
    match value {
        Value::Number(number) => Some(number.to_string()),
        Value::String(text) => Some(text.clone()),
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::SourceStatus;
    use serde_json::json;

    fn marks(slots: &[hw_types::BusSlot]) -> Vec<SourceStatus> {
        let status =
            |slot: &hw_types::BusSlot| slot.as_status().map(|s| SourceStatus::from_u8(s.status));
        slots.iter().filter_map(status).collect()
    }

    fn register(mapper: &mut DeribitMapper, name: &str, px_decimals: u8, qty_decimals: u8) -> u32 {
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
    fn deribit_option_greeks_iv_incremental_book_and_gap() {
        let mut mapper =
            DeribitMapper::new(20, CryptoShmPublisher::in_memory(SourceId::DeribitDeriv));
        let id = register(&mut mapper, "BTC-26DEC26-100000-C", 4, 2);
        assert_eq!(
            mapper.pub_shm.meta(id).unwrap().path,
            "DERIBIT.OPT.BTC-26DEC26-100000-C"
        );

        // Snapshot book
        let snap = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"snapshot","timestamp":1700000001000,"instrument_name":"BTC-26DEC26-100000-C","change_id":500,"bids":[["new",0.0550,10.0]],"asks":[["new",0.0575,8.0]]}}}"#;
        assert!(mapper.on_ws_text(snap).is_none());
        assert_eq!(
            mapper.by_inst["BTC-26DEC26-100000-C"].book.best_bid(),
            Some((550, 1000))
        );

        // Delta delete bid & update ask
        let chg = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"change","timestamp":1700000001100,"instrument_name":"BTC-26DEC26-100000-C","prev_change_id":500,"change_id":501,"bids":[["delete",0.0550,0]],"asks":[["change",0.0575,12.5]]}}}"#;
        assert!(mapper.on_ws_text(chg).is_none());
        assert_eq!(mapper.by_inst["BTC-26DEC26-100000-C"].book.best_bid(), None);
        assert_eq!(
            mapper.by_inst["BTC-26DEC26-100000-C"].book.best_ask(),
            Some((575, 1250))
        );

        // Gap triggers ResyncBook
        let gap = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"change","timestamp":1700000001200,"instrument_name":"BTC-26DEC26-100000-C","prev_change_id":999,"change_id":1000,"bids":[],"asks":[]}}}"#;
        assert!(matches!(
            mapper.on_ws_text(gap),
            Some(Action::ReloadBook(_))
        ));

        // Option ticker with full Greeks & IV
        let tk = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"ticker.BTC-26DEC26-100000-C.100ms","data":{"timestamp":1700000002000,"instrument_name":"BTC-26DEC26-100000-C","mark_price":0.0560,"index_price":95000.0,"underlying_price":95500.0,"mark_iv":58.25,"bid_iv":57.8,"ask_iv":58.7,"greeks":{"delta":0.4215,"gamma":0.00002,"vega":145.5,"theta":-82.1}}}}"#;
        mapper.on_ws_text(tk);

        let slots = mapper.pub_shm.take_mem_slots();
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_DELTA && kv.values[i] == 42_150_000)
            })
        }));
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_MARK_IV && kv.values[i] == 58_250_000)
            })
        }));
    }

    /// Shortened messages of the exchange.
    #[test]
    fn statistics_and_the_state() {
        use hw_types::keys::KEY_TRADINGSTATUS;
        let stats = json!({"high": 50.5, "low": null, "volume": 2.5, "volume_usd": 120.0, "volume_notional": 123.456});
        for (name, volume) in [("BTC-PERPETUAL", 12_000), ("ETH_USDC-PERPETUAL", 250)] {
            let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
            let mut mapper = DeribitMapper::new(20, shm);
            register(&mut mapper, name, 1, 2);
            let mut sent = |channel: &str, data: Value| {
                mapper.pub_shm.take_mem_slots();
                let frame =
                    json!({"method": "subscription", "params": {"channel": channel, "data": data}});
                assert!(mapper.on_ws_text(&frame.to_string()).is_none());
                let kv = mapper.pub_shm.take_mem_slots()[0].as_kv_update().unwrap();
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                pairs.take(usize::from(kv.count)).collect::<Vec<_>>()
            };
            let ticker =
                json!({"instrument_name": name, "timestamp": 1, "state": "open", "stats": stats});
            let expected = [
                (KEY_HIGH24H, 505),
                (KEY_LOW24H, 0),
                (KEY_VOL24H, volume),
                (KEY_VAL24H, 12_346),
                (KEY_TRADINGSTATUS, 17),
            ];
            assert_eq!(sent("ticker.X.100ms", ticker), expected);
            let change = json!({"instrument_name": name, "timestamp": 2, "state": "locked"});
            let status = sent("instrument.state.any.any", change);
            assert_eq!(status, [(KEY_TRADINGSTATUS, 2)]);
        }
    }

    #[test]
    fn a_resync_ends_with_the_next_snapshot() {
        let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
        let mut mapper = DeribitMapper::new(20, shm);
        register(&mut mapper, "X", 1, 0);
        let frame = |kind, id: u64, prev: u64| {
            json!({"method": "subscription", "params": {"channel": "book.X.100ms", "data": {
                "type": kind, "timestamp": 1, "instrument_name": "X", "change_id": id,
                "prev_change_id": prev, "bids": [["new", 1.0, 7.0]], "asks": []
            }}})
            .to_string()
        };
        assert!(mapper.on_ws_text(&frame("snapshot", 10, 0)).is_none());
        assert!(matches!(
            mapper.on_ws_text(&frame("change", 13, 12)),
            Some(Action::ReloadBook(_))
        ));
        assert!(mapper.on_ws_text(&frame("snapshot", 20, 0)).is_none());
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            marks(&mapper.pub_shm.take_mem_slots()),
            [ResyncBegin, ResyncEnd, Online]
        );
    }
}
