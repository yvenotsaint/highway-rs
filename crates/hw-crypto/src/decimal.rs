#![forbid(unsafe_code)]

//! Exact decimal string -> fixed-point `i64` mantissa parser (zero `f64` rounding).
//!
//! Handles sign prefixes, arbitrary fractional lengths, and scientific notation
//! (e.g. `"1e-5"`, `"-2.5E-8"`, `"1.2e3"`).

use serde_json::Value;

/// Parse a decimal string (including scientific notation) into a fixed-point `i64`
/// scaled by `10^scale` (rounding half away from zero on excess fractional digits).
/// `None` if it is not a number or does not fit.
pub fn parse_fixed_decimal(raw: &str, scale: u8) -> Option<i64> {
    parse_scaled(raw, scale).map(|(value, _)| value)
}

/// Like [`parse_fixed_decimal`], but also `None` if a digit would be lost. For values where a
/// rounded number is a wrong number, such as the size of a position.
///
/// `raw` must be the text of the exchange. A number of `serde_json` has already been an `f64`.
#[must_use]
pub fn parse_exact_decimal(raw: &str, scale: u8) -> Option<i64> {
    match parse_scaled(raw, scale)? {
        (value, Precision::Exact) => Some(value),
        (_, Precision::Rounded) => None,
    }
}

/// Whether a parsed number is the one in the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Precision {
    Exact,
    Rounded,
}

fn parse_scaled(raw: &str, scale: u8) -> Option<(i64, Precision)> {
    let s = raw.trim();
    let (negative, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (body, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));

    // The value is these digits times 10^(exponent - fraction.len()).
    let digits = [whole.as_bytes(), fraction.as_bytes()].concat();
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let Some(first) = digits.iter().position(|&digit| digit != b'0') else {
        return Some((0, Precision::Exact));
    };
    let significant = digits.get(first..)?;
    let shift = i64::from(exponent)
        .saturating_add(i64::from(scale))
        .saturating_sub(i64::try_from(fraction.len()).ok()?);

    let (magnitude, precision) = match u32::try_from(shift) {
        Ok(zeros) => (
            digits_value(significant)?.checked_mul(10i128.checked_pow(zeros)?)?,
            Precision::Exact,
        ),
        Err(_) => round_off(significant, shift.unsigned_abs())?,
    };
    let signed = if negative {
        magnitude.checked_neg()?
    } else {
        magnitude
    };
    Some((i64::try_from(signed).ok()?, precision))
}

/// The number that `digits` (ASCII) spell. `None` if it does not fit.
fn digits_value(digits: &[u8]) -> Option<i128> {
    digits.iter().try_fold(0i128, |value, digit| {
        value
            .checked_mul(10)?
            .checked_add(i128::from(digit.checked_sub(b'0')?))
    })
}

/// The number that `digits` spell without the last `dropped` ones, rounded half up.
/// The first digit is not zero.
fn round_off(digits: &[u8], dropped: u64) -> Option<(i128, Precision)> {
    let kept = usize::try_from(dropped)
        .ok()
        .and_then(|dropped| digits.len().checked_sub(dropped));
    let Some(kept) = kept else {
        // Less than a tenth of the last place.
        return Some((0, Precision::Rounded));
    };
    let (kept, rest) = digits.split_at_checked(kept)?;
    let round_up = rest.first().is_some_and(|&digit| digit >= b'5');
    let precision = if rest.iter().all(|&digit| digit == b'0') {
        Precision::Exact
    } else {
        Precision::Rounded
    };
    let value = digits_value(kept)?.checked_add(i128::from(round_up))?;
    Some((value, precision))
}

/// Parse a `serde_json::Value` (String or Number) into a fixed-point `i64` at `scale`.
#[inline]
pub fn parse_json_decimal(val: &Value, scale: u8) -> Option<i64> {
    match val {
        Value::String(s) => parse_fixed_decimal(s, scale),
        Value::Number(n) => parse_fixed_decimal(&n.to_string(), scale),
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => None,
    }
}

/// Infer decimal places from an exchange tickSize / stepSize string (e.g. `"0.001000"` -> `3`, `"1e-5"` -> `5`).
/// At most 12.
pub fn decimals_from_step(raw: &str) -> u8 {
    let s = raw.trim();
    let (mantissa, exponent) = match s.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().unwrap_or(0)),
        None => (s, 0),
    };
    let fraction = mantissa
        .split_once('.')
        .map_or("", |(_, fraction)| fraction);
    let places = i64::try_from(fraction.trim_end_matches('0').len())
        .unwrap_or(i64::MAX)
        .saturating_sub(i64::from(exponent));
    u8::try_from(places.clamp(0, 12)).unwrap_or(12)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_and_scientific_decimals() {
        assert_eq!(parse_fixed_decimal("95432.50", 2), Some(9_543_250));
        assert_eq!(parse_fixed_decimal("-0.000125", 8), Some(-12_500));
        assert_eq!(parse_fixed_decimal("1e-5", 8), Some(1_000));
        assert_eq!(parse_fixed_decimal("2.5E-8", 8), Some(3)); // rounds half-up 2.5 -> 3
        assert_eq!(parse_fixed_decimal("1.25e3", 2), Some(125_000));
        assert_eq!(parse_fixed_decimal("0.00000000", 8), Some(0));
        assert_eq!(parse_fixed_decimal("", 2), None);
    }

    #[test]
    fn an_exact_number_loses_no_digit() {
        for (raw, scale, expected) in [
            ("1.25", 2, Some(125)),
            ("1.25", 1, None),
            ("1.2500", 2, Some(125)),
            ("-1.2500001", 2, None),
            ("0.000", 0, Some(0)),
            ("0.01", 0, None),
            ("0.001", 0, None),
            ("120", 0, Some(120)),
            ("1200e-2", 0, Some(12)),
            ("1250e-2", 0, None),
            ("1e-9", 8, None),
            ("9223372036854775807", 0, Some(i64::MAX)),
            ("9223372036854775808", 0, None),
            ("x", 2, None),
        ] {
            assert_eq!(
                parse_exact_decimal(raw, scale),
                expected,
                "{raw} at {scale}"
            );
        }
    }

    #[test]
    fn infers_decimals_from_tick_and_step_strings() {
        assert_eq!(decimals_from_step("0.01000000"), 2);
        assert_eq!(decimals_from_step("0.0001"), 4);
        assert_eq!(decimals_from_step("1"), 0);
        assert_eq!(decimals_from_step("1e-5"), 5);
        assert_eq!(decimals_from_step("2.5e-4"), 5);
    }

    #[test]
    fn extreme_and_malformed_numbers_do_not_overflow() {
        let nines = "9".repeat(400);
        for (raw, scale, expected) in [
            ("1e2147483647", 12, None),
            ("1e-2147483648", 0, Some(0)),
            ("0.5e-2147483648", 255, Some(0)),
            ("0e2147483647", 12, Some(0)),
            ("9223372036854775807", 0, Some(i64::MAX)),
            ("9223372036854775808", 0, None),
            ("-9223372036854775808", 0, Some(i64::MIN)),
            ("922337203685477580.65", 1, Some(9_223_372_036_854_775_807)),
            (&nines, 0, None),
            ("0.5", 0, Some(1)),
            ("-0.5", 0, Some(-1)),
            ("0.49", 0, Some(0)),
            ("0.05", 0, Some(0)),
            (".5", 1, Some(5)),
            ("5.", 1, Some(50)),
            ("+1e+2", 0, Some(100)),
        ] {
            assert_eq!(
                parse_fixed_decimal(raw, scale),
                expected,
                "{raw} at {scale}"
            );
        }
        let bad = [
            ".", "-", "+", "e5", "1e", "1e5e5", "--1", "+-1", "1 2", "1,5", "NaN", "inf", "\u{661}",
        ];
        for raw in bad {
            assert_eq!(parse_fixed_decimal(raw, 2), None, "{raw}");
        }
    }

    #[test]
    fn steps_never_need_more_than_12_decimals() {
        let long = format!("0.{}1", "0".repeat(256));
        for (raw, expected) in [
            (long.as_str(), 12),
            ("1e-2147483648", 12),
            ("1e2147483647", 0),
            ("1e-18", 12),
            ("1e3", 0),
            ("1e", 0),
            ("", 0),
        ] {
            assert_eq!(decimals_from_step(raw), expected, "{raw}");
        }
    }
}
