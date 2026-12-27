//! The SPECTRA instrument definition (`FUT-INFO` and `OPT-INFO`).

use hw_fast::DecodedFastMsg;
use hw_types::keys::{
    KEY_DECIMALS, KEY_HIGHLIMIT, KEY_INITIALMARGIN, KEY_LASTTRADEDATE, KEY_LOWLIMIT, KEY_MINSTEP,
    KEY_OPTIONTYPE, KEY_PREVSETTLEPRICE, KEY_STEPPRICE, KEY_STRIKE, KEY_THEORPRICE,
    KEY_TRADINGSTATUS, KEY_VOLAT,
};
use hw_types::{InstrumentClass, KeyId};

use crate::fields::{decimal_places, text};
use crate::hub::Decimals;
use crate::stat::{Scale, Stat};

/// `EventType` of the last trading day in `EvntGrp`.
const EVENT_LAST_TRADE_DATE: i64 = 7;

/// Which instrument a definition is about.
pub(super) struct Definition {
    pub(super) security_id: u64,
    pub(super) path: String,
    pub(super) class: InstrumentClass,
    /// `None` if the message has no price step.
    pub(super) decimals: Option<u8>,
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
            decimals: price_step.map(|(_, exponent)| decimal_places(exponent)),
        })
    }
}

fn is_option(msg: &DecodedFastMsg) -> bool {
    let is_option_type = |s: &str| s.eq_ignore_ascii_case("OPT");
    msg.get_decimal("StrikePrice").is_some()
        || msg.get_str("CFICode").is_some_and(|c| c.starts_with('O'))
        || msg.get_str("SecurityType").is_some_and(is_option_type)
}

/// Values of a definition that can change during the day. `SecurityStatus`, `SecurityMassStatus`
/// and `SecurityDefinitionUpdateReport` then have the same fields.
const CHANGING: [(KeyId, &str, Scale); 6] = [
    (KEY_TRADINGSTATUS, "SecurityTradingStatus", Scale::Fixed(0)),
    (KEY_HIGHLIMIT, "HighLimitPx", Scale::Price),
    (KEY_LOWLIMIT, "LowLimitPx", Scale::Price),
    (KEY_INITIALMARGIN, "InitialMarginOnBuy", Scale::Fixed(2)),
    (KEY_VOLAT, "Volatility", Scale::Fixed(4)),
    (KEY_THEORPRICE, "TheorPrice", Scale::Price),
];

/// Limits of option prices that are only there during the additional weekend session, and hold
/// instead of the others then.
const WEEKEND_LIMITS: [(KeyId, &str); 2] = [
    (KEY_HIGHLIMIT, "HighLimitPxWeekend"),
    (KEY_LOWLIMIT, "LowLimitPxWeekend"),
];

/// Those of the [`CHANGING`] values that the message has.
pub(super) fn changing_values(msg: &DecodedFastMsg) -> impl Iterator<Item = Stat> + '_ {
    CHANGING.into_iter().filter_map(|(key, name, scale)| {
        let weekend = WEEKEND_LIMITS.iter().find(|(limit, _)| *limit == key);
        let value = weekend
            .and_then(|(_, weekend_name)| msg.get_decimal(weekend_name))
            .or_else(|| msg.get_decimal(name))?;
        Some(Stat { key, value, scale })
    })
}

/// The values of a definition.
pub(super) fn values(msg: &DecodedFastMsg, decimals: Decimals) -> Vec<Stat> {
    let price = |key, name| Some(Stat::price(key, msg.get_decimal(name)?));
    let step_price = msg.get_decimal("MinPriceIncrementAmount");
    let values = [
        Some(Stat::whole(KEY_DECIMALS, decimals.price.into())),
        price(KEY_MINSTEP, "MinPriceIncrement"),
        step_price.map(|value| Stat {
            key: KEY_STEPPRICE,
            value,
            scale: Scale::Fixed(2),
        }),
        price(KEY_PREVSETTLEPRICE, "SettlPrice"),
        last_trade_date(msg).map(|date| Stat::whole(KEY_LASTTRADEDATE, date)),
        price(KEY_STRIKE, "StrikePrice"),
        option_type(msg).map(|kind| Stat::whole(KEY_OPTIONTYPE, kind.into())),
    ];
    let values = values.into_iter().flatten();
    values.chain(changing_values(msg)).collect()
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
