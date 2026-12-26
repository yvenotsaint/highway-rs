#![forbid(unsafe_code)]

//! Fields of the JSON messages of exchanges, which send most numbers as text.

use hw_types::keys::KEY_LASTTRADEDATE;
use hw_types::KeyId;
use serde_json::Value;

use crate::{parse_fixed_decimal, parse_json_decimal, BookLevelRaw};

const NS_PER_MS: u64 = 1_000_000;
const MS_PER_DAY: u64 = 86_400_000;

/// A field that is text.
#[must_use]
pub fn text<'a>(object: &'a Value, name: &str) -> Option<&'a str> {
    object.get(name)?.as_str()
}

/// A decimal number that is sent as text, at `scale`.
#[must_use]
pub fn decimal(object: &Value, name: &str, scale: u8) -> Option<i64> {
    parse_fixed_decimal(text(object, name)?, scale)
}

/// A whole number without a sign, sent as a number or as text.
#[must_use]
pub fn unsigned(object: &Value, name: &str) -> Option<u64> {
    let value = object.get(name)?;
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

/// Milliseconds as nanoseconds. Zero if there are none.
#[must_use]
pub fn time_ns(object: &Value, name: &str) -> u64 {
    let ms = unsigned(object, name).unwrap_or(0);
    ms.saturating_mul(NS_PER_MS)
}

/// Milliseconds as nanoseconds, for a key whose value is a time.
#[must_use]
pub fn time_value(object: &Value, name: &str) -> Option<i64> {
    let ns = unsigned(object, name)?.checked_mul(NS_PER_MS)?;
    i64::try_from(ns).ok()
}

/// A statistic at `scale`, sent as a number or as text. Exchanges leave it empty when there was
/// no trade. `hw-core` cannot forget a value, so it becomes 0.
#[must_use]
pub fn statistic(object: &Value, name: &str, scale: u8) -> Option<i64> {
    let value = object.get(name)?;
    if value.is_null() || value.as_str() == Some("") {
        return Some(0);
    }
    parse_json_decimal(value, scale)
}

/// The value of `LASTTRADEDATE` from the milliseconds at which an instrument expires: the date
/// in UTC. `None` if there are none, which exchanges also write as 0.
#[must_use]
pub fn expiry(object: &Value, name: &str) -> Option<(KeyId, i64)> {
    let ms = unsigned(object, name).filter(|ms| *ms > 0)?;
    Some((KEY_LASTTRADEDATE, utc_date(ms)?))
}

/// `YYYYMMDD` in UTC of a time in milliseconds.
fn utc_date(ms: u64) -> Option<i64> {
    let mut days = ms / MS_PER_DAY;
    for year in 1970_u16..=9999 {
        let is_leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let february = if is_leap { 29 } else { 28 };
        let lengths = [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        for (month, length) in (1_i64..).zip(lengths) {
            if let Some(rest) = days.checked_sub(length) {
                days = rest;
                continue;
            }
            let day = i64::try_from(days).ok()?.checked_add(1)?;
            let year = i64::from(year).checked_mul(10_000)?;
            return year.checked_add(month.checked_mul(100)?)?.checked_add(day);
        }
    }
    None
}

/// Who started a trade: 1 for the buyer, 2 for the seller, 0 if it is not known.
#[must_use]
pub fn aggressor(object: &Value, name: &str) -> u8 {
    match text(object, name) {
        Some(side) if side.eq_ignore_ascii_case("buy") => 1,
        Some(side) if side.eq_ignore_ascii_case("sell") => 2,
        _ => 0,
    }
}

/// The field `checksum` of a book. Exchanges send 0 when they leave it out.
#[must_use]
pub fn checksum(object: &Value) -> Option<i32> {
    let value = object.get("checksum")?;
    let number = value.as_i64().or_else(|| value.as_str()?.parse().ok())?;
    // Some send the 32 bits with a sign, some without.
    let [a, b, c, d, ..] = number.to_le_bytes();
    Some(i32::from_le_bytes([a, b, c, d])).filter(|sum| *sum != 0)
}

/// Book levels `["price", "quantity"]`. OKX has the number of orders in the fourth place.
#[must_use]
pub fn levels(object: &Value, name: &str) -> Vec<BookLevelRaw> {
    let rows = object.get(name).and_then(Value::as_array);
    rows.into_iter()
        .flatten()
        .filter_map(|row| {
            let orders = row.get(3).and_then(Value::as_str);
            Some(BookLevelRaw::new(
                row.get(0)?.as_str()?,
                row.get(1)?.as_str()?,
                orders.and_then(|n| n.parse().ok()).unwrap_or(0),
            ))
        })
        .collect()
}

/// The lowest 32 bits. The sequence number of a record starts over after them.
#[must_use]
pub fn low_word(seq: u64) -> u32 {
    let [a, b, c, d, ..] = seq.to_le_bytes();
    u32::from_le_bytes([a, b, c, d])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn numbers_come_as_text_or_as_numbers() {
        let object = json!({"a": "12", "b": 12, "c": "x", "px": "0.5", "big": u64::MAX});
        assert_eq!(unsigned(&object, "a"), Some(12));
        assert_eq!(unsigned(&object, "b"), Some(12));
        assert_eq!(unsigned(&object, "c"), None);
        assert_eq!(decimal(&object, "px", 2), Some(50));
        assert_eq!(decimal(&object, "b", 2), None);
        assert_eq!(time_ns(&object, "a"), 12_000_000);
        assert_eq!(time_ns(&object, "none"), 0);
        assert_eq!(time_ns(&object, "big"), u64::MAX);
        assert_eq!(time_value(&object, "b"), Some(12_000_000));
        assert_eq!(time_value(&object, "big"), None);
    }

    #[test]
    fn a_statistic_without_trades_is_zero() {
        let object = json!({"a": "1.5", "b": 2, "c": "", "d": null, "e": "x"});
        let read = |name| statistic(&object, name, 1);
        assert_eq!(["a", "b", "c", "d"].map(read), [15, 20, 0, 0].map(Some));
        assert_eq!(["e", "none"].map(read), [None, None]);
    }

    #[test]
    fn an_expiry_is_a_date_in_utc() {
        for (ms, date) in [
            (1_806_048_000_000_u64, 20_270_326),
            (951_782_400_000, 20_000_229),
            (951_868_799_999, 20_000_229),
            (951_868_800_000, 20_000_301),
            (1_798_761_599_999, 20_261_231),
            (4_107_542_400_000, 21_000_301),
        ] {
            let object = json!({"at": ms.to_string()});
            assert_eq!(expiry(&object, "at"), Some((KEY_LASTTRADEDATE, date)));
        }
        for none in [json!("0"), json!(""), json!(null), json!(u64::MAX)] {
            assert_eq!(expiry(&json!({"at": none}), "at"), None);
        }
    }

    #[test]
    fn checksums_have_32_bits() {
        assert_eq!(checksum(&json!({"checksum": -2})), Some(-2));
        assert_eq!(checksum(&json!({"checksum": 4_294_967_294_u64})), Some(-2));
        assert_eq!(checksum(&json!({"checksum": "7"})), Some(7));
        assert_eq!(checksum(&json!({"checksum": 0})), None);
        assert_eq!(checksum(&json!({})), None);
        assert_eq!(low_word(0x1_0000_0002), 2);
    }

    #[test]
    fn sides_and_levels() {
        let object = json!({"a": "Buy", "b": "sell", "c": "?", "bids": [["1", "2", "0", "3"], ["4", "5"], ["6"], 7]});
        assert_eq!(aggressor(&object, "a"), 1);
        assert_eq!(aggressor(&object, "b"), 2);
        assert_eq!(aggressor(&object, "c"), 0);
        let read = levels(&object, "bids");
        let read: Vec<_> = read
            .iter()
            .map(|l| (l.px_str.as_str(), l.sz_str.as_str(), l.num_orders))
            .collect();
        assert_eq!(read, [("1", "2", 3), ("4", "5", 0)]);
        assert!(levels(&object, "asks").is_empty());
    }
}
