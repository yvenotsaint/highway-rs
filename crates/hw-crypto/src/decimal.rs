#![forbid(unsafe_code)]

//! Exact decimal string -> fixed-point `i64` mantissa parser (zero `f64` rounding).
//!
//! Handles sign prefixes, arbitrary fractional lengths, and scientific notation
//! (e.g. `"1e-5"`, `"-2.5E-8"`, `"1.2e3"`).

use hw_types::pow10;
use serde_json::Value;

/// Parse a decimal string (including scientific notation) into a fixed-point `i64`
/// scaled by `10^scale` (rounding half-up on excess fractional digits).
pub fn parse_fixed_decimal(raw: &str, scale: u8) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }

    let (neg, body) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };

    // Split optional exponent (`e` / `E`).
    let (mantissa_str, exp_shift): (&str, i32) =
        if let Some(pos) = body.find(['e', 'E']) {
            let exp: i32 = body[pos + 1..].parse().ok()?;
            (&body[..pos], exp)
        } else {
            (body, 0)
        };

    let (whole_str, frac_str) = match mantissa_str.split_once('.') {
        Some((w, f)) => (w, f),
        None => (mantissa_str, ""),
    };

    if whole_str.is_empty() && frac_str.is_empty() {
        return None;
    }
    if !whole_str.bytes().all(|b| b.is_ascii_digit())
        || !frac_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    // Collect all significant digits without the decimal point.
    // Value = digits * 10^(exp_shift - frac_str.len()).
    // Target scaled value = value * 10^scale = digits * 10^(exp_shift - frac_str.len() + scale).
    let mut digits = Vec::with_capacity(whole_str.len() + frac_str.len());
    digits.extend_from_slice(whole_str.as_bytes());
    digits.extend_from_slice(frac_str.as_bytes());

    // Trim leading zeros.
    let first_nz = digits.iter().position(|&b| b != b'0');
    let Some(start) = first_nz else {
        return Some(0);
    };
    let sig = &digits[start..];

    let net_shift: i32 = exp_shift - (frac_str.len() as i32) + (scale as i32);

    let scaled: i128 = if net_shift >= 0 {
        let mut acc: i128 = 0;
        for &b in sig {
            acc = acc.checked_mul(10)?.checked_add((b - b'0') as i128)?;
        }
        let mut shift = net_shift as u32;
        while shift > 0 {
            let step = shift.min(12) as u8;
            acc = acc.checked_mul(pow10(step) as i128)?;
            shift -= step as u32;
        }
        acc
    } else {
        let drop = (-net_shift) as usize;
        if drop > sig.len() {
            // Completely below 0.5 ULP unless drop == sig.len() + 1? No, drop > sig.len() means < 0.1.
            return Some(0);
        }
        let keep = sig.len() - drop;
        let mut acc: i128 = 0;
        for &b in &sig[..keep] {
            acc = acc.checked_mul(10)?.checked_add((b - b'0') as i128)?;
        }
        // Round half-up using the first dropped digit.
        if drop > 0 && sig[keep] >= b'5' {
            acc = acc.checked_add(1)?;
        }
        acc
    };

    let signed = if neg { -scaled } else { scaled };
    i64::try_from(signed).ok()
}

/// Parse a `serde_json::Value` (String or Number) into a fixed-point `i64` at `scale`.
#[inline]
pub fn parse_json_decimal(val: &Value, scale: u8) -> Option<i64> {
    match val {
        Value::String(s) => parse_fixed_decimal(s, scale),
        Value::Number(n) => parse_fixed_decimal(&n.to_string(), scale),
        _ => None,
    }
}

/// Infer decimal places from an exchange tickSize / stepSize string (e.g. `"0.001000"` -> `3`, `"1e-5"` -> `5`).
pub fn decimals_from_step(raw: &str) -> u8 {
    let s = raw.trim();
    if s.is_empty() {
        return 0;
    }
    if let Some(pos) = s.find(['e', 'E']) {
        let base = &s[..pos];
        let exp: i32 = s[pos + 1..].parse().unwrap_or(0);
        let frac = base
            .split_once('.')
            .map(|(_, f)| f.trim_end_matches('0').len() as i32)
            .unwrap_or(0);
        return (frac - exp).clamp(0, 12) as u8;
    }
    if let Some((_, frac)) = s.split_once('.') {
        let trimmed = frac.trim_end_matches('0');
        return (trimmed.len() as u8).min(12);
    }
    0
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
    fn infers_decimals_from_tick_and_step_strings() {
        assert_eq!(decimals_from_step("0.01000000"), 2);
        assert_eq!(decimals_from_step("0.0001"), 4);
        assert_eq!(decimals_from_step("1"), 0);
        assert_eq!(decimals_from_step("1e-5"), 5);
        assert_eq!(decimals_from_step("2.5e-4"), 5);
    }
}
