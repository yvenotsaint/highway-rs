#![forbid(unsafe_code)]

//! What definitions, statistics and status messages say, as keys of `hw-core`.

use dbn::{
    InstrumentDefMsg, OhlcvMsg, StatMsg, StatType, StatUpdateAction, StatusAction, StatusMsg,
    UNDEF_STAT_QUANTITY, UNDEF_TIMESTAMP,
};
use hw_crypto::TradingStatus;
use hw_types::keys::{
    KEY_CLOSEPRICE, KEY_HIGH, KEY_HIGHLIMIT, KEY_LASTTRADEDATE, KEY_LOTSIZE, KEY_LOW, KEY_LOWLIMIT,
    KEY_MATDATE, KEY_MINSTEP, KEY_OPEN, KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_SETTLEPRICE,
    KEY_STEPPRICE, KEY_STRIKE, KEY_VOLTODAY, KEY_WAPRICE,
};
use hw_types::KeyId;

use crate::price::{exact, places, PLACES};

/// Stocks trade at prices between two steps. A report may have so many decimal places.
const STOCK_DECIMALS: u8 = 6;

/// `STEPPRICE` is an amount of money, which has two decimal places.
const MONEY_DECIMALS: u8 = 2;

/// In `stat_flags` of CME: a settlement price from before the official one.
const CME_INTRADAY: u8 = 8;

/// Letter for the kind of instrument. `?` if the byte is no letter.
pub(crate) fn class(def: &InstrumentDefMsg) -> char {
    letter(def.instrument_class)
}

pub(crate) fn letter(raw: std::ffi::c_char) -> char {
    let [byte] = raw.to_be_bytes();
    if byte.is_ascii_graphic() {
        char::from(byte)
    } else {
        '?'
    }
}

/// The decimal places for all prices of the instrument.
pub(crate) fn decimals(def: &InstrumentDefMsg, is_stocks: bool) -> u8 {
    let step = Some(def.min_price_increment).filter(|step| is_positive(*step));
    let by_step = match step {
        Some(step) => places(step),
        None if is_stocks => 0,
        None => PLACES,
    };
    let strike = strike(def).map_or(0, places);
    let least = if is_stocks { STOCK_DECIMALS } else { 0 };
    by_step.max(strike).max(least)
}

fn is_positive(price: i64) -> bool {
    price > 0 && crate::price::defined(price).is_some()
}

fn strike(def: &InstrumentDefMsg) -> Option<i64> {
    let is_option = matches!(class(def), 'C' | 'P');
    crate::price::defined(def.strike_price).filter(|_| is_option)
}

/// The keys that describe the instrument.
pub(crate) fn refs(def: &InstrumentDefMsg, decimals: u8) -> Vec<(KeyId, i64)> {
    let option_type = match class(def) {
        'C' => Some(1),
        'P' => Some(2),
        _ => None,
    };
    let date_key = if class(def) == 'B' {
        KEY_MATDATE
    } else {
        KEY_LASTTRADEDATE
    };
    [
        (KEY_MINSTEP, positive(def.min_price_increment, decimals)),
        (KEY_LOTSIZE, lot(def)),
        (
            KEY_STEPPRICE,
            positive(def.min_price_increment_amount, MONEY_DECIMALS),
        ),
        (KEY_HIGHLIMIT, exact(def.high_limit_price, decimals)),
        (KEY_LOWLIMIT, exact(def.low_limit_price, decimals)),
        (KEY_STRIKE, strike(def).and_then(|px| exact(px, decimals))),
        (KEY_OPTIONTYPE, option_type),
        (date_key, date(def.expiration)),
    ]
    .into_iter()
    .filter_map(|(key, value)| Some((key, value?)))
    .collect()
}

/// A price that must be above 0 to mean something.
fn positive(price: i64, decimals: u8) -> Option<i64> {
    exact(price, decimals).filter(|_| is_positive(price))
}

/// How much of the underlying a contract stands for, or the shares of a round lot.
fn lot(def: &InstrumentDefMsg) -> Option<i64> {
    let whole = |number: i32| (number > 0 && number != i32::MAX).then(|| i64::from(number));
    if matches!(class(def), 'F' | 'C' | 'P' | 'S' | 'T' | 'M') {
        let amount = Some(def.unit_of_measure_qty).filter(|amount| is_positive(*amount));
        return whole(def.contract_multiplier).or_else(|| exact(amount?, 0));
    }
    whole(def.min_lot_size_round_lot)
}

/// `YYYYMMDD` in UTC.
fn date(ts: u64) -> Option<i64> {
    if ts == 0 || ts == UNDEF_TIMESTAMP {
        return None;
    }
    let date = dbn::record::ts_to_dt(ts)?.date();
    let year = i64::from(date.year()).checked_mul(10_000)?;
    let month = i64::from(u8::from(date.month())).checked_mul(100)?;
    year.checked_add(month)?.checked_add(i64::from(date.day()))
}

/// The key and the value of a statistic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fact {
    /// Databento's price. `None` if the exchange has taken it back.
    Price(KeyId, Option<i64>),
    Number(KeyId, i64),
}

/// `None` for a statistic without a key, and for one without a value.
pub(crate) fn statistic(msg: &StatMsg, is_cme: bool) -> Option<Fact> {
    let kind = StatType::try_from(msg.stat_type).ok()?;
    let is_deleted = msg.update_action == u8::from(StatUpdateAction::Delete);
    if kind == StatType::OpenInterest {
        let quantity = if is_deleted { 0 } else { msg.quantity };
        return (quantity != UNDEF_STAT_QUANTITY)
            .then_some(Fact::Number(KEY_OPENPOSITION, quantity));
    }
    let is_early = is_cme && msg.stat_flags & CME_INTRADAY != 0;
    if kind == StatType::SettlementPrice && is_early {
        return None;
    }
    let key = price_key(kind)?;
    if is_deleted {
        return Some(Fact::Price(key, None));
    }
    crate::price::defined(msg.price).map(|price| Fact::Price(key, Some(price)))
}

fn price_key(kind: StatType) -> Option<KeyId> {
    let keys = [
        (StatType::OpeningPrice, KEY_OPEN),
        (StatType::SettlementPrice, KEY_SETTLEPRICE),
        (StatType::TradingSessionLowPrice, KEY_LOW),
        (StatType::TradingSessionHighPrice, KEY_HIGH),
        (StatType::ClosePrice, KEY_CLOSEPRICE),
        (StatType::Vwap, KEY_WAPRICE),
        (StatType::UpperPriceLimit, KEY_HIGHLIMIT),
        (StatType::LowerPriceLimit, KEY_LOWLIMIT),
    ];
    let found = keys.into_iter().find(|(name, _)| *name == kind)?;
    Some(found.1)
}

/// The bar of a whole day.
pub(crate) fn daily_bar(msg: &OhlcvMsg) -> [Fact; 5] {
    let price = |key, price| Fact::Price(key, Some(price));
    [
        price(KEY_OPEN, msg.open),
        price(KEY_HIGH, msg.high),
        price(KEY_LOW, msg.low),
        price(KEY_CLOSEPRICE, msg.close),
        Fact::Number(KEY_VOLTODAY, i64::try_from(msg.volume).unwrap_or(i64::MAX)),
    ]
}

/// `None` if the message says nothing about whether the instrument is traded.
pub(crate) fn trading_status(msg: &StatusMsg) -> Option<TradingStatus> {
    let is_trading = letter(msg.is_trading);
    let action = StatusAction::try_from(msg.action).unwrap_or(StatusAction::None);
    match action {
        StatusAction::Trading if is_trading != 'N' => Some(TradingStatus::Trading),
        StatusAction::PreOpen
        | StatusAction::PreCross
        | StatusAction::Quoting
        | StatusAction::Cross
        | StatusAction::Rotation
        | StatusAction::NewPriceIndication => Some(TradingStatus::PreOpen),
        StatusAction::Trading
        | StatusAction::Halt
        | StatusAction::Pause
        | StatusAction::Suspend
        | StatusAction::PreClose => Some(TradingStatus::Halted),
        StatusAction::Close | StatusAction::PostClose | StatusAction::NotAvailableForTrading => {
            Some(TradingStatus::Closed)
        }
        StatusAction::None | StatusAction::SsrChange => match is_trading {
            'Y' => Some(TradingStatus::Trading),
            'N' => Some(TradingStatus::Halted),
            _ => None,
        },
        // Newer than this program.
        _ => Some(TradingStatus::Unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbn::UNDEF_PRICE;

    #[test]
    fn a_definition_fills_the_keys_that_exist() {
        let def = InstrumentDefMsg {
            instrument_class: 'P' as _,
            min_price_increment: 50_000_000,
            min_price_increment_amount: 2_500_000_000,
            unit_of_measure_qty: 50_000_000_000,
            strike_price: 100_125_000_000,
            // 2031-01-17 21:00
            expiration: 1_926_450_000_000_000_000,
            high_limit_price: UNDEF_PRICE,
            low_limit_price: 0,
            ..InstrumentDefMsg::default()
        };
        let decimals = decimals(&def, false);
        assert_eq!(decimals, 3);
        assert_eq!(
            refs(&def, decimals),
            [
                (KEY_MINSTEP, 50),
                (KEY_LOTSIZE, 50),
                (KEY_STEPPRICE, 250),
                (KEY_LOWLIMIT, 0),
                (KEY_STRIKE, 100_125),
                (KEY_OPTIONTYPE, 2),
                (KEY_LASTTRADEDATE, 20_310_117),
            ]
        );
    }

    #[test]
    fn an_empty_definition_has_no_made_up_values() {
        let mut def = InstrumentDefMsg::default();
        assert_eq!(refs(&def, 9), []);
        assert_eq!((decimals(&def, false), decimals(&def, true)), (9, 6));
        def.min_price_increment = 0;
        assert_eq!(decimals(&def, false), 9);
        def.min_price_increment = 10_000_000;
        assert_eq!((decimals(&def, false), decimals(&def, true)), (2, 6));
    }

    fn stat(kind: StatType, price: i64, quantity: i64) -> StatMsg {
        StatMsg {
            stat_type: u16::from(kind),
            price,
            quantity,
            update_action: 1,
            ..StatMsg::default()
        }
    }

    #[test]
    fn statistics_have_a_key_or_are_left_out() {
        let none = UNDEF_STAT_QUANTITY;
        let settle = stat(StatType::SettlementPrice, 5, none);
        let fact = Fact::Price(KEY_SETTLEPRICE, Some(5));
        assert_eq!(statistic(&settle, true), Some(fact));
        let interest = stat(StatType::OpenInterest, UNDEF_PRICE, 7);
        let fact = Fact::Number(KEY_OPENPOSITION, 7);
        assert_eq!(statistic(&interest, false), Some(fact));
        // From the day before.
        let volume = stat(StatType::ClearedVolume, UNDEF_PRICE, 7);
        assert_eq!(statistic(&volume, false), None);
        for missing in [StatType::OpenInterest, StatType::OpeningPrice] {
            assert_eq!(statistic(&stat(missing, UNDEF_PRICE, none), false), None);
        }
    }

    #[test]
    fn an_early_settlement_price_is_not_the_official_one() {
        let mut settle = stat(StatType::SettlementPrice, 5, 0);
        settle.stat_flags = CME_INTRADAY;
        assert_eq!(statistic(&settle, true), None);
        assert!(statistic(&settle, false).is_some());
    }

    #[test]
    fn a_statistic_that_is_taken_back_becomes_empty() {
        let mut settle = stat(StatType::SettlementPrice, UNDEF_PRICE, 0);
        settle.update_action = 2;
        let fact = Fact::Price(KEY_SETTLEPRICE, None);
        assert_eq!(statistic(&settle, true), Some(fact));
    }

    #[test]
    fn the_status_has_the_same_meaning_as_elsewhere() {
        let status = |action: StatusAction, is_trading: char| {
            trading_status(&StatusMsg {
                action: u16::from(action),
                is_trading: is_trading as _,
                ..StatusMsg::default()
            })
        };
        use TradingStatus as S;
        assert_eq!(status(StatusAction::Trading, 'Y'), Some(S::Trading));
        assert_eq!(status(StatusAction::Trading, '~'), Some(S::Trading));
        assert_eq!(status(StatusAction::Halt, 'N'), Some(S::Halted));
        assert_eq!(status(StatusAction::PreOpen, 'N'), Some(S::PreOpen));
        assert_eq!(status(StatusAction::Close, 'N'), Some(S::Closed));
        assert_eq!(status(StatusAction::SsrChange, '~'), None);
        assert_eq!(status(StatusAction::None, 'Y'), Some(S::Trading));
    }
}
