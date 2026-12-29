//! Numbers of the exchange as whole numbers with a fixed count of decimal places.

use hw_crypto::{decimals_from_step, parse_exact_decimal, parse_fixed_decimal};
use thiserror::Error;

/// The decimal places of amounts, and at least of prices.
pub const PLACES: u8 = 8;

/// The text is no number, or does not fit, or would lose digits that matter. It is not in the
/// error, because it can be an amount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("a number cannot be read, or does not fit")]
pub struct BadNumber;

/// An amount of money or a price, rounded half away from zero. `None` for an empty text: the
/// exchange gives no value, and that is not zero.
///
/// # Errors
/// If it is no number or does not fit.
pub fn amount(text: &str, places: u8) -> Result<Option<i64>, BadNumber> {
    given(text, |text| parse_fixed_decimal(text, places))
}

/// The size of a contract. `None` for an empty text.
///
/// # Errors
/// If it is no number or does not fit, and if a digit would be lost: a rounded size is a wrong
/// one.
pub fn size(text: &str, places: u8) -> Result<Option<i64>, BadNumber> {
    given(text, |text| parse_exact_decimal(text, places))
}

/// The decimal places of a price whose smallest step is `step`.
#[must_use]
pub fn price_places(step: &str) -> u8 {
    decimals_from_step(step).max(PLACES)
}

fn given(text: &str, parse: impl FnOnce(&str) -> Option<i64>) -> Result<Option<i64>, BadNumber> {
    if text.is_empty() {
        return Ok(None);
    }
    parse(text).map(Some).ok_or(BadNumber)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_text_is_no_value_and_a_size_is_exact() {
        assert_eq!(amount("", PLACES), Ok(None));
        assert_eq!(size("", 2), Ok(None));
        assert_eq!(amount("0", PLACES), Ok(Some(0)));
        assert_eq!(amount("-0.000000005", PLACES), Ok(Some(-1)));
        assert_eq!(size("-1.50", 1), Ok(Some(-15)));
        assert_eq!(size("1.55", 1), Err(BadNumber));
        for bad in [" ", "null", "1,5", "NaN", "92233720368.6"] {
            assert_eq!(amount(bad, PLACES), Err(BadNumber), "{bad}");
        }
    }

    #[test]
    fn prices_have_the_places_of_their_step() {
        assert_eq!(price_places("0.1"), 8);
        assert_eq!(price_places("0.000000000001"), 12);
    }
}
