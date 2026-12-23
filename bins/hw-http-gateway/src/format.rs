//! Raw integers as the numbers and times shown to people.

use hw_types::keys::{
    key_def, ValueType, KEY_ASK_IV, KEY_BID_IV, KEY_CONTRIB_VALUE, KEY_DELTA, KEY_FUNDING_RATE,
    KEY_GAMMA, KEY_MARK_IV, KEY_NEXT_FUNDING_TS, KEY_THETA, KEY_VEGA, KEY_YIELD,
};
use hw_types::num::f64_from_i64;
use hw_types::KeyId;
use serde_json::{json, Value};

/// Format Unix epoch seconds into RFC-3339 / ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`)
/// using Howard Hinnant's civil-from-days algorithm (zero external chrono dep).
///
/// Nothing here comes near the limits of `i64`: `secs` is first divided into days.
pub(crate) fn format_utc_secs(secs: i64) -> String {
    let time = secs.rem_euclid(86_400);
    let (hour, minute, second) = (time / 3600, (time % 3600) / 60, time % 60);

    // Days since 0000-03-01, in eras of 400 years. Years start in March, so that a leap
    // day is the last day of its year.
    let days = secs.div_euclid(86_400).saturating_add(719_468);
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let leap_days = (day_of_era / 1460)
        .saturating_sub(day_of_era / 36_524)
        .saturating_add(day_of_era / 146_096);
    let year_of_era = day_of_era.saturating_sub(leap_days) / 365;
    let year_start = year_of_era
        .saturating_mul(365)
        .saturating_add(year_of_era / 4)
        .saturating_sub(year_of_era / 100);
    let day_of_year = day_of_era.saturating_sub(year_start);
    let month_from_march = day_of_year.saturating_mul(5).saturating_add(2) / 153;
    let month_start = month_from_march.saturating_mul(153).saturating_add(2) / 5;
    let day = day_of_year.saturating_sub(month_start).saturating_add(1);

    let march_year = era.saturating_mul(400).saturating_add(year_of_era);
    let (year, month) = if month_from_march < 10 {
        (march_year, month_from_march.saturating_add(3))
    } else {
        (
            march_year.saturating_add(1),
            month_from_march.saturating_sub(9),
        )
    };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

pub(crate) fn format_utc_ms(ms: u64) -> String {
    format_utc_secs(i64::try_from(ms / 1000).unwrap_or(i64::MAX))
}

pub(crate) fn key_name(key: KeyId) -> String {
    key_def(key).map_or_else(|| format!("K{key}"), |def| def.name.to_string())
}

pub(crate) fn scale_value(key: KeyId, raw: i64, decimals: u8) -> Value {
    let value = f64_from_i64(raw);
    match key {
        KEY_FUNDING_RATE | KEY_DELTA | KEY_GAMMA | KEY_VEGA | KEY_THETA | KEY_MARK_IV
        | KEY_BID_IV | KEY_ASK_IV => json!(value / 1e8),
        KEY_CONTRIB_VALUE | KEY_YIELD => json!(value / 1e4),
        KEY_NEXT_FUNDING_TS if raw > 0 => json!(format_utc_secs(raw / 1_000_000_000)),
        KEY_NEXT_FUNDING_TS => Value::Null,
        _ => match key_def(key).map(|def| def.value_type) {
            Some(ValueType::Px) => json!(value / 10_f64.powi(i32::from(decimals))),
            Some(ValueType::Amt) => json!(value / 100.0),
            Some(ValueType::Rate) => json!(value / 1e4),
            _ => json!(raw),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_utc_times() {
        for (secs, text) in [
            (0, "1970-01-01T00:00:00Z"),
            (-1, "1969-12-31T23:59:59Z"),
            (951_782_399, "2000-02-28T23:59:59Z"),
            (951_782_400, "2000-02-29T00:00:00Z"),
            (4_107_542_400, "2100-03-01T00:00:00Z"),
            (1_766_448_000, "2025-12-23T00:00:00Z"),
        ] {
            assert_eq!(format_utc_secs(secs), text);
        }
        // Any input gives a text instead of an overflow.
        assert!(!format_utc_secs(i64::MIN).is_empty());
        assert!(!format_utc_ms(u64::MAX).is_empty());
    }
}
