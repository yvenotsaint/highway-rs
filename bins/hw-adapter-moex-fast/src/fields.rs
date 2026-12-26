//! Field access shared by both mappers. MOEX sends the same kind of value as different FAST
//! types: sizes are integers in SPECTRA and decimals in ASTS, and some texts are byte vectors.

use hw_fast::{DecodedFastMsg, FastValue};

use crate::clock::now_ns;

/// `mantissa * 10^exponent`, exactly as sent.
pub(crate) type Decimal = (i64, i8);

/// Most decimal places of a published price.
pub(crate) const MAX_DECIMALS: u8 = 12;

/// A text that is not empty, from a string or a byte vector.
pub(crate) fn text<'a>(msg: &'a DecodedFastMsg, name: &str) -> Option<&'a str> {
    let raw = match msg.fields.get(name)? {
        FastValue::Str(s) => s.as_str(),
        FastValue::Bytes(bytes) => std::str::from_utf8(bytes).ok()?,
        FastValue::UInt(_)
        | FastValue::Int(_)
        | FastValue::Decimal { .. }
        | FastValue::Sequence(_) => return None,
    };
    let text = raw.trim_matches(|c: char| c == '\0' || c.is_whitespace());
    (!text.is_empty()).then_some(text)
}

/// A whole number, from an integer or a decimal.
pub(crate) fn whole(msg: &DecodedFastMsg, name: &str) -> Option<i64> {
    msg.get_scaled_px(name, 0)
}

/// A packet or change number. `None` if it is absent or too large.
pub(crate) fn number(msg: &DecodedFastMsg, name: &str) -> Option<u32> {
    msg.get_uint(name).and_then(|v| u32::try_from(v).ok())
}

/// `NumberOfOrders` of a price level, which is 1 if the exchange sends none.
pub(crate) fn order_count(msg: &DecodedFastMsg) -> u32 {
    msg.get_uint("NumberOfOrders")
        .map_or(1, |n| u32::try_from(n).unwrap_or(u32::MAX))
}

/// An identifier, from a string or a number.
pub(crate) fn identifier(msg: &DecodedFastMsg, name: &str) -> Option<String> {
    text(msg, name)
        .map(str::to_string)
        .or_else(|| msg.get_int(name).map(|id| id.to_string()))
}

/// Decimal places that a price step with this exponent has.
pub(crate) fn decimal_places(exponent: i8) -> u8 {
    exponent.min(0).unsigned_abs().min(MAX_DECIMALS)
}

/// `value` as an integer with `decimals` decimal places. Further places are cut off.
pub(crate) fn scaled(value: Decimal, decimals: u8) -> Option<i64> {
    hw_fast::scale_decimal(value, decimals)
}

/// When MOEX sent the message, in nanoseconds since 1970. 0 if the field makes no sense: the
/// local time would look like one of the exchange.
pub(crate) fn venue_time(msg: &DecodedFastMsg) -> u64 {
    msg.get_uint("SendingTime")
        .map_or_else(now_ns, |raw| sending_time_ns(raw).unwrap_or(0))
}

/// The smallest `SendingTime` with 17 digits, as in SPECTRA.
const SPECTRA_TIMES: u64 = 10_000_000_000_000_000;
/// The smallest `SendingTime` with 18 digits, as in ASTS.
const ASTS_TIMES: u64 = 10 * SPECTRA_TIMES;
const TIMES_END: u64 = 10 * ASTS_TIMES;

/// `SendingTime` is the digits of a UTC date and time: `yyMMDDHHmmSSuuuuuu` in ASTS and
/// `YYYYMMDDHHmmSSsss` in SPECTRA. Returns nanoseconds since 1970.
pub(crate) fn sending_time_ns(raw: u64) -> Option<u64> {
    let (date, time, fraction_ns) = match raw {
        SPECTRA_TIMES..ASTS_TIMES => {
            let seconds = raw / 1_000;
            let fraction_ns = (raw % 1_000).checked_mul(1_000_000)?;
            (seconds / 1_000_000, seconds % 1_000_000, fraction_ns)
        }
        ASTS_TIMES..TIMES_END => {
            let seconds = raw / 1_000_000;
            let date = (seconds / 1_000_000).checked_add(20_000_000)?;
            let fraction_ns = (raw % 1_000_000).checked_mul(1_000)?;
            (date, seconds % 1_000_000, fraction_ns)
        }
        _ => return None,
    };
    since_1970(day_number(date)?, time, fraction_ns)
}

/// Nanoseconds since 1970 of the time `HHmmSS` on a day.
fn since_1970(days: u64, time: u64, fraction_ns: u64) -> Option<u64> {
    days.checked_mul(86_400)?
        .checked_add(second_of_day(time)?)?
        .checked_mul(1_000_000_000)?
        .checked_add(fraction_ns)
}

/// A trade cannot be newer than its message, apart from differences between MOEX's clocks.
const CLOCK_TOLERANCE_NS: u64 = 60_000_000_000;
const DAY_NS: u64 = 86_400_000_000_000;

/// When the trade in entry `e` was made, in nanoseconds since 1970. `sent_ns` is the time of the
/// message. It is used if the entry has no time of its own, or one that is later than the message
/// and thus cannot be right. `clock` reads `MDEntryTime` as `HHmmSS` and nanoseconds.
///
/// Both guides call `MDEntryDate` and `MDEntryTime` UTC. A missing date is the current one.
pub(crate) fn trade_time(
    e: &DecodedFastMsg,
    sent_ns: u64,
    clock: impl Fn(&DecodedFastMsg) -> Option<(u64, u64)>,
) -> u64 {
    let latest = sent_ns.saturating_add(CLOCK_TOLERANCE_NS);
    let own_time = || {
        let (time, fraction_ns) = clock(e)?;
        if let Some(date) = e.get_uint("MDEntryDate") {
            return since_1970(day_number(date)?, time, fraction_ns);
        }
        let today = since_1970(sent_ns / DAY_NS, time, fraction_ns)?;
        // The message can come just after midnight.
        let yesterday = today.checked_sub(DAY_NS);
        if today > latest && today.saturating_sub(latest) > DAY_NS / 2 {
            yesterday
        } else {
            Some(today)
        }
    };
    own_time().filter(|&time| time <= latest).unwrap_or(sent_ns)
}

/// `MDEntryTime` of SPECTRA is `HHmmSS` and nine digits of the second.
pub(crate) fn spectra_clock(e: &DecodedFastMsg) -> Option<(u64, u64)> {
    let raw = e.get_uint("MDEntryTime")?;
    Some((raw / 1_000_000_000, raw % 1_000_000_000))
}

/// `MDEntryTime` of ASTS is `HHmmSS`, perhaps with milliseconds: the guide does not say. The
/// microseconds of the second are in `OrigTime`.
pub(crate) fn asts_clock(e: &DecodedFastMsg) -> Option<(u64, u64)> {
    let raw = e.get_uint("MDEntryTime")?;
    let (time, millis) = if raw < 1_000_000 {
        (raw, 0)
    } else {
        (raw / 1_000, raw % 1_000)
    };
    let micros = e.get_uint("OrigTime").filter(|&micros| micros < 1_000_000);
    let fraction_ns = match micros {
        Some(micros) => micros.checked_mul(1_000)?,
        None => millis.checked_mul(1_000_000)?,
    };
    Some((time, fraction_ns))
}

/// Days since 1970 of the date `YYYYMMDD`.
fn day_number(date: u64) -> Option<u64> {
    days_since_1970(date / 10_000, date / 100 % 100, date % 100)
}

/// The time from its digits, `HHmmSS`.
fn second_of_day(time: u64) -> Option<u64> {
    let (hour, minute, second) = (time / 10_000, time / 100 % 100, time % 100);
    // 60 is a leap second.
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let minutes = hour.checked_mul(60)?.checked_add(minute)?;
    minutes.checked_mul(60)?.checked_add(second)
}

fn days_since_1970(year: u64, month: u64, day: u64) -> Option<u64> {
    let is_leap = |y: u64| y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400));
    let february = if is_leap(year) { 29 } else { 28 };
    let month_days: [u64; 12] = [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let months_before = usize::try_from(month.checked_sub(1)?).ok()?;
    let days_in_month = *month_days.get(months_before)?;
    if year < 1970 || !(1..=days_in_month).contains(&day) {
        return None;
    }
    let years: u64 = (1970..year)
        .map(|y| if is_leap(y) { 366 } else { 365 })
        .sum();
    let months: u64 = month_days.iter().take(months_before).sum();
    years.checked_add(months)?.checked_add(day)?.checked_sub(1)
}
