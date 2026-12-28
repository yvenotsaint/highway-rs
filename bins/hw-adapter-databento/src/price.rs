#![forbid(unsafe_code)]

//! Numbers of Databento, and what it sends where there is none.

use dbn::{UNDEF_ORDER_SIZE, UNDEF_PRICE, UNDEF_TIMESTAMP};
use hw_types::pow10;

/// Decimal places of the prices of Databento.
pub(crate) const PLACES: u8 = 9;

/// A price, or `None` where Databento sends that there is none.
pub(crate) fn defined(price: i64) -> Option<i64> {
    (price != UNDEF_PRICE).then_some(price)
}

/// `price` with `decimals` places. `None` if it needs more, because a number that is cut off is
/// a wrong price.
pub(crate) fn exact(price: i64, decimals: u8) -> Option<i64> {
    let divisor = pow10(PLACES.saturating_sub(decimals));
    let price = defined(price)?;
    (price.checked_rem(divisor)? == 0).then(|| price.checked_div(divisor))?
}

/// How many decimal places `price` needs.
pub(crate) fn places(price: i64) -> u8 {
    (0..PLACES)
        .find(|decimals| exact(price, *decimals).is_some())
        .unwrap_or(PLACES)
}

/// A quantity, or `None` where Databento sends that there is none.
pub(crate) fn size(size: u32) -> Option<i64> {
    (size != UNDEF_ORDER_SIZE).then(|| i64::from(size))
}

/// A time in nanoseconds. 0 stands for none in the records of `hw-core`.
pub(crate) fn time(ts: u64) -> u64 {
    if ts == UNDEF_TIMESTAMP {
        0
    } else {
        ts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_price_is_exact_or_missing() {
        assert_eq!(exact(5_950_250_000_000, 2), Some(595_025));
        assert_eq!(exact(-1_500_000_000, 1), Some(-15));
        assert_eq!(exact(1_005_000_000, 2), None);
        assert_eq!(exact(1, 9), Some(1));
        assert_eq!(exact(UNDEF_PRICE, 9), None);
        assert_eq!(exact(i64::MIN, 0), None);
    }

    #[test]
    fn a_step_tells_the_decimal_places() {
        for (step, decimals) in [
            (1_000_000_000, 0),
            (250_000_000, 2),
            (15_625_000, 6),
            (1, 9),
        ] {
            assert_eq!(places(step), decimals);
        }
    }

    #[test]
    fn missing_sizes_and_times_are_no_numbers() {
        assert_eq!((size(7), size(u32::MAX)), (Some(7), None));
        assert_eq!((time(7), time(u64::MAX)), (7, 0));
    }
}
