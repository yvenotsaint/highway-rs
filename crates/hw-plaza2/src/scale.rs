//! Decimals and dates in the form that highway-rs carries.

use hw_cgate::{DateTime, Decimal};

/// More places than any price or amount has.
const MAX_PLACES: u8 = 12;

/// `value` with `places` digits after the point, rounded to the nearest, halves away from
/// zero. `None` if it does not fit.
#[must_use]
pub fn fixed(value: Decimal, places: u8) -> Option<i64> {
    if value.scale > 18 || places > MAX_PLACES {
        return None;
    }
    let mantissa = i128::from(value.mantissa);
    let scaled = if places >= value.scale {
        let factor = 10_i128.checked_pow(u32::from(places.checked_sub(value.scale)?))?;
        mantissa.checked_mul(factor)?
    } else {
        let divisor = 10_i128.checked_pow(u32::from(value.scale.checked_sub(places)?))?;
        let half = divisor.checked_div(2)?.checked_mul(mantissa.signum())?;
        mantissa.checked_add(half)?.checked_div(divisor)?
    };
    i64::try_from(scaled).ok()
}

/// `YYYYMMDD`.
#[must_use]
pub fn date(time: DateTime) -> i64 {
    let year = i64::from(time.year).saturating_mul(10_000);
    let month = i64::from(time.month).saturating_mul(100);
    year.saturating_add(month)
        .saturating_add(i64::from(time.day))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fix(mantissa: i64, scale: u8, places: u8) -> Option<i64> {
        fixed(Decimal { mantissa, scale }, places)
    }

    #[test]
    fn decimals_are_scaled_exactly_or_rounded_to_the_nearest() {
        assert_eq!(fix(7_500_000_000, 5, 0), Some(75_000));
        assert_eq!(fix(7_500_000_000, 5, 5), Some(7_500_000_000));
        assert_eq!(fix(125, 2, 4), Some(12_500));
        assert_eq!(fix(125, 2, 1), Some(13));
        assert_eq!(fix(-125, 2, 1), Some(-13));
        assert_eq!(fix(124, 2, 1), Some(12));
        assert_eq!(fix(-124, 2, 1), Some(-12));
    }

    #[test]
    fn what_does_not_fit_is_refused() {
        assert_eq!(fix(i64::MAX, 0, 1), None);
        assert_eq!(fix(1, 19, 0), None);
        assert_eq!(fix(1, 0, 13), None);
        assert_eq!(fix(i64::MIN, 0, 0), Some(i64::MIN));
    }
}
