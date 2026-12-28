//! Made-up records of Databento.

use std::ffi::c_char;

use dbn::record::str_to_c_chars;
use dbn::{
    rtype, BidAskPair, ErrorCode, ErrorMsg, FlagSet, HasRType, InstrumentDefMsg, MboMsg, Mbp1Msg,
    Publisher, RecordHeader, SType, StatusMsg, SymbolMappingMsg, SystemCode, SystemMsg, TradeMsg,
    UNDEF_PRICE,
};

pub(crate) const CME: Publisher = Publisher::GlbxMdp3Glbx;

pub(crate) const LAST: u8 = 128;
pub(crate) const SNAPSHOT: u8 = 32;

/// 0.01 in Databento's prices.
pub(crate) const CENT: i64 = 10_000_000;

pub(crate) fn header<R: HasRType>(
    rtype: u8,
    publisher: Publisher,
    id: u32,
    ts: u64,
) -> RecordHeader {
    RecordHeader::new::<R>(rtype, u16::from(publisher), id, ts)
}

/// An instrument with a price step of 0.25.
pub(crate) fn definition(
    publisher: Publisher,
    id: u32,
    raw: &str,
    class: char,
) -> InstrumentDefMsg {
    InstrumentDefMsg {
        hd: header::<InstrumentDefMsg>(rtype::INSTRUMENT_DEF, publisher, id, 1),
        raw_symbol: str_to_c_chars(raw).unwrap(),
        instrument_class: class as c_char,
        security_update_action: 'A' as c_char,
        min_price_increment: 25 * CENT,
        ..InstrumentDefMsg::default()
    }
}

pub(crate) fn mapping(id: u32, wanted: &str, raw: &str) -> SymbolMappingMsg {
    let (kind, none) = (SType::RawSymbol, u64::MAX);
    SymbolMappingMsg::new(id, 1, kind, wanted, kind, raw, none, none).unwrap()
}

/// `price` is in cents.
pub(crate) fn order(
    id: u32,
    ts: u64,
    action: char,
    side: char,
    price: i64,
    size: u32,
    flags: u8,
) -> MboMsg {
    MboMsg {
        hd: header::<MboMsg>(rtype::MBO, CME, id, ts),
        // One order for each price is enough here.
        order_id: price.unsigned_abs(),
        price: if action == 'R' {
            UNDEF_PRICE
        } else {
            price * CENT
        },
        size,
        flags: FlagSet::new(flags),
        action: action as c_char,
        side: side as c_char,
        ..MboMsg::default()
    }
}

/// A snapshot with a bid and an ask of size 1. Prices are in cents.
pub(crate) fn snapshot(id: u32, ts: u64, bid: i64, ask: i64) -> [MboMsg; 3] {
    [
        order(id, ts, 'R', 'N', 0, 0, SNAPSHOT),
        order(id, ts, 'A', 'B', bid, 1, SNAPSHOT),
        order(id, ts, 'A', 'A', ask, 1, SNAPSHOT | LAST),
    ]
}

/// Prices are in cents.
pub(crate) fn pair(bid: i64, bid_sz: u32, ask: i64, ask_sz: u32) -> BidAskPair {
    BidAskPair {
        bid_px: bid * CENT,
        ask_px: ask * CENT,
        bid_sz,
        ask_sz,
        bid_ct: 1,
        ask_ct: 1,
    }
}

pub(crate) fn best(
    publisher: Publisher,
    id: u32,
    ts: u64,
    action: char,
    level: BidAskPair,
) -> Mbp1Msg {
    Mbp1Msg {
        hd: header::<Mbp1Msg>(rtype::MBP_1, publisher, id, ts),
        price: level.bid_px,
        size: 1,
        action: action as c_char,
        side: 'B' as c_char,
        ts_recv: ts,
        levels: [level],
        ..Mbp1Msg::default()
    }
}

/// `price` is in cents.
pub(crate) fn trade(publisher: Publisher, id: u32, ts: u64, price: i64, size: u32) -> TradeMsg {
    TradeMsg {
        hd: header::<TradeMsg>(rtype::MBP_0, publisher, id, ts),
        price: price * CENT,
        size,
        action: 'T' as c_char,
        side: 'A' as c_char,
        ts_recv: ts,
        sequence: 9,
        ..TradeMsg::default()
    }
}

pub(crate) fn status(id: u32, action: dbn::StatusAction) -> StatusMsg {
    StatusMsg {
        hd: header::<StatusMsg>(rtype::STATUS, CME, id, 6),
        action: u16::from(action),
        ..StatusMsg::default()
    }
}

pub(crate) fn system(ts: u64, code: SystemCode) -> SystemMsg {
    SystemMsg::new(ts, Some(code), "made up").unwrap()
}

pub(crate) fn error(code: ErrorCode, text: &str) -> ErrorMsg {
    ErrorMsg::new(1, Some(code), text, true)
}
