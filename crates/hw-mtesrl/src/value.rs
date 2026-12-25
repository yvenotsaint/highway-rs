#![forbid(unsafe_code)]

//! Exact values of table fields.

use thiserror::Error;

/// Digits after the decimal point that a number may have.
const MAX_SCALE: u8 = 18;

/// A field whose text does not fit its declared type.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("column {column}: {problem}")]
pub struct BadValue {
    pub column: String,
    pub problem: &'static str,
}

/// `mantissa / 10^scale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Number {
    pub mantissa: i64,
    pub scale: u8,
}

impl Number {
    /// Parse `[+-]digits[.digits]`. Nothing is rounded; `None` for anything else.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text.strip_prefix('+').unwrap_or(text)),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let fraction = fraction.trim_end_matches('0');
        if whole.is_empty() && !digits.contains(|c: char| c.is_ascii_digit()) {
            return None;
        }
        let scale = u8::try_from(fraction.len()).ok()?;
        if scale > MAX_SCALE {
            return None;
        }
        let mut mantissa = 0i64;
        for byte in whole.bytes().chain(fraction.bytes()) {
            let digit = byte.checked_sub(b'0').filter(|digit| *digit <= 9)?;
            mantissa = mantissa.checked_mul(10)?.checked_sub(i64::from(digit))?;
        }
        if !negative {
            mantissa = mantissa.checked_neg()?;
        }
        Some(Self { mantissa, scale })
    }

    /// The mantissa for another scale. Lost digits are rounded, halves away from zero.
    /// `None` if the result does not fit.
    #[must_use]
    pub fn at_scale(self, scale: u8) -> Option<i64> {
        if let Some(more) = scale.checked_sub(self.scale) {
            return self.mantissa.checked_mul(power_of_ten(more)?);
        }
        let divisor = power_of_ten(self.scale.checked_sub(scale)?)?;
        let quotient = self.mantissa.checked_div(divisor)?;
        let rest = self.mantissa.checked_rem(divisor)?;
        // Compared this way round because twice the rest might not fit.
        let half = divisor.checked_div(2)?;
        if rest.checked_abs()? >= half {
            quotient.checked_add(self.mantissa.signum())
        } else {
            Some(quotient)
        }
    }
}

fn power_of_ten(exponent: u8) -> Option<i64> {
    10i64.checked_pow(u32::from(exponent))
}

/// What a field of a row holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value<'a> {
    /// The server sent blanks: the field has no value.
    Null,
    Text(&'a str),
    /// Also dates (`YYYYMMDD`) and times (`HHMMSS`), with a scale of 0.
    Number(Number),
    /// A price without its decimal point. Its scale is the `DECIMALS` of the security.
    Price(i64),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_text_is_read_exactly() {
        let parsed = |text| Number::parse(text).map(|n| (n.mantissa, n.scale));
        assert_eq!(parsed("007.31946"), Some((731_946, 5)));
        assert_eq!(parsed("-0000000086420.5"), Some((-864_205, 1)));
        assert_eq!(parsed(" +7.500 "), Some((75, 1)));
        assert_eq!(parsed(".5"), Some((5, 1)));
        assert_eq!(parsed("0"), Some((0, 0)));
        assert_eq!(parsed("-9223372036854775808"), Some((i64::MIN, 0)));
        for bad in ["", "-", ".", "1.2.3", "1e5", "12a", "9223372036854775808"] {
            assert_eq!(parsed(bad), None, "{bad:?}");
        }
        assert_eq!(parsed("0.1234567890123456789"), None);
    }

    #[test]
    fn a_new_scale_rounds_half_away_from_zero() {
        let at = |mantissa, scale, to| Number { mantissa, scale }.at_scale(to);
        assert_eq!(at(12_345, 2, 4), Some(1_234_500));
        assert_eq!(at(12_345, 2, 1), Some(1235));
        assert_eq!(at(-12_345, 2, 1), Some(-1235));
        assert_eq!(at(12_344, 2, 1), Some(1234));
        assert_eq!(at(4, 1, 0), Some(0));
        assert_eq!(at(i64::MAX, 0, 1), None);
        assert_eq!(at(1, 0, 200), None);
        assert_eq!(at(i64::MIN, 18, 0), Some(-9));
    }
}
