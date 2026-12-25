//! The SPECTRA instrument definition (`FUT-INFO` and `OPT-INFO`).

use hw_fast::DecodedFastMsg;
use hw_types::keys::{
    KEY_DECIMALS, KEY_HIGHLIMIT, KEY_INITIALMARGIN, KEY_LASTTRADEDATE, KEY_LOWLIMIT, KEY_MINSTEP,
    KEY_OPTIONTYPE, KEY_PREVSETTLEPRICE, KEY_STEPPRICE, KEY_STRIKE, KEY_THEORPRICE, KEY_VOLAT,
};
use hw_types::{InstrumentClass, KeyId};

use crate::fields::{decimal_places, text};

/// `EventType` of the last trading day in `EvntGrp`.
const EVENT_LAST_TRADE_DATE: i64 = 7;

/// Which instrument a definition is about.
pub(super) struct Definition {
    pub(super) security_id: u64,
    pub(super) path: String,
    pub(super) class: InstrumentClass,
    pub(super) decimals: u8,
}

impl Definition {
    pub(super) fn parse(msg: &DecodedFastMsg) -> Option<Self> {
        let security_id = msg.get_uint("SecurityID").filter(|&id| id > 0)?;
        let symbol = msg.get_str("Symbol").filter(|s| !s.is_empty())?;
        // The class tells options and futures apart, because all have the same source.
        let (class, board) = if is_option(msg) {
            (InstrumentClass::Option, "ROPT")
        } else {
            (InstrumentClass::Future, "RFUD")
        };
        let price_step = msg.get_decimal("MinPriceIncrement");
        Some(Self {
            security_id,
            path: format!("MOEX.{board}.{}", symbol.trim().to_ascii_uppercase()),
            class,
            decimals: price_step.map_or(0, |(_, exponent)| decimal_places(exponent)),
        })
    }
}

fn is_option(msg: &DecodedFastMsg) -> bool {
    let is_option_type = |s: &str| s.eq_ignore_ascii_case("OPT");
    msg.get_decimal("StrikePrice").is_some()
        || msg.get_str("CFICode").is_some_and(|c| c.starts_with('O'))
        || msg.get_str("SecurityType").is_some_and(is_option_type)
}

/// The values of a definition, with prices in the decimals of the instrument.
pub(super) fn values(msg: &DecodedFastMsg, decimals: u8) -> Vec<(KeyId, i64)> {
    let value = |key, name, scale| Some((key, msg.get_scaled_px(name, scale)?));
    let values = [
        Some((KEY_DECIMALS, i64::from(decimals))),
        value(KEY_MINSTEP, "MinPriceIncrement", decimals),
        value(KEY_STEPPRICE, "MinPriceIncrementAmount", 2),
        value(KEY_HIGHLIMIT, "HighLimitPx", decimals),
        value(KEY_LOWLIMIT, "LowLimitPx", decimals),
        value(KEY_PREVSETTLEPRICE, "SettlPrice", decimals),
        value(KEY_INITIALMARGIN, "InitialMarginOnBuy", 2),
        last_trade_date(msg).map(|date| (KEY_LASTTRADEDATE, date)),
        value(KEY_STRIKE, "StrikePrice", decimals),
        option_type(msg).map(|kind| (KEY_OPTIONTYPE, i64::from(kind))),
        value(KEY_VOLAT, "Volatility", 4),
        value(KEY_THEORPRICE, "TheorPrice", decimals),
    ];
    values.into_iter().flatten().collect()
}

/// The last trading day as `YYYYMMDD`. MOEX replaced `MaturityDate` by `EvntGrp`.
fn last_trade_date(msg: &DecodedFastMsg) -> Option<i64> {
    let events = msg.get_sequence("EvntGrp").unwrap_or_default();
    let date = events
        .iter()
        .find(|e| e.get_int("EventType") == Some(EVENT_LAST_TRADE_DATE))
        .and_then(|e| e.get_uint("EventDate"))
        .or_else(|| msg.get_uint("MaturityDate"))?;
    i64::try_from(date).ok()
}

/// `b'P'` or `b'C'`. The template has it only in the CFI code: `OP....` is a put, `OC....` a call.
fn option_type(msg: &DecodedFastMsg) -> Option<u8> {
    if let Some(put_or_call) = msg.get_int("PutOrCall") {
        return Some(if put_or_call == 0 { b'P' } else { b'C' });
    }
    match text(msg, "CFICode")?.as_bytes() {
        [b'O', kind @ (b'P' | b'C'), ..] => Some(*kind),
        _ => None,
    }
}
