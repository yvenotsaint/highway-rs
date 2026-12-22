//! Conversions between integers and floats, without `as`.
//!
//! `std` offers no `From` or `TryFrom` for these pairs. Each function returns exactly what
//! the `as` cast returns, and its name says what happens to values that do not fit.

/// 2^32, exactly representable.
const HIGH_WORD: f64 = 4_294_967_296.0;

/// Stored mantissa bits of an `f64`.
const MANTISSA_BITS: u32 = 52;

/// The leading mantissa bit, which an `f64` does not store.
const IMPLICIT_BIT: u64 = 1 << MANTISSA_BITS;

/// Exponent field of an `f64` in `[1, 2)`.
const EXPONENT_BIAS: u64 = 1023;

/// The `f64` nearest to `value`.
///
/// Both halves convert exactly, so only the final addition rounds.
#[inline]
#[must_use]
pub fn f64_from_i64(value: i64) -> f64 {
    let [a, b, c, d, e, f, g, h] = value.to_be_bytes();
    f64::from(i32::from_be_bytes([a, b, c, d])) * HIGH_WORD
        + f64::from(u32::from_be_bytes([e, f, g, h]))
}

/// The integer part of `value`. Values outside `i64` saturate and NaN gives 0.
#[inline]
#[must_use]
pub fn i64_from_f64_saturating(value: f64) -> i64 {
    let magnitude = integer_part(value.abs());
    if value < 0.0 {
        0_i64.checked_sub_unsigned(magnitude).unwrap_or(i64::MIN)
    } else {
        i64::try_from(magnitude).unwrap_or(i64::MAX)
    }
}

/// The integer part of a non-negative `value`. Values from 2^64 up saturate and NaN gives 0.
fn integer_part(value: f64) -> u64 {
    if value.is_nan() || value < 1.0 {
        return 0;
    }
    let bits = value.to_bits();
    let mantissa = (bits & (IMPLICIT_BIT - 1)) | IMPLICIT_BIT;
    // At least 0, because `value` is at least 1.
    let exponent = (bits >> MANTISSA_BITS).saturating_sub(EXPONENT_BIAS);
    match u32::try_from(exponent) {
        Ok(e) if e <= MANTISSA_BITS => mantissa >> MANTISSA_BITS.saturating_sub(e),
        Ok(e) if e < u64::BITS => mantissa << e.saturating_sub(MANTISSA_BITS),
        Ok(_) | Err(_) => u64::MAX,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn i64_to_f64_matches_the_as_cast_bit_for_bit() {
        let check = |v: i64| assert_eq!(f64_from_i64(v).to_bits(), (v as f64).to_bits(), "{v}");
        for shift in 0..64 {
            let power = 1_u64 << shift;
            for v in [power - 1, power, power + 1, power.wrapping_neg(), !power] {
                check(v as i64);
            }
        }
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        for i in 0..100_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            check((x >> (i % 64)) as i64);
        }
    }

    #[test]
    fn f64_to_i64_matches_the_as_cast() {
        let check = |v: f64| assert_eq!(i64_from_f64_saturating(v), v as i64, "{v:e}");
        for v in [
            0.0,
            0.999,
            1.5,
            f64::NAN,
            f64::INFINITY,
            f64::MAX,
            f64::MIN_POSITIVE,
        ] {
            check(v);
            check(-v);
        }
        for p in 0..70 {
            let b = 2_f64.powi(p);
            for v in [b, b.next_down(), b.next_up(), b * 1.37] {
                check(v);
                check(-v);
            }
        }
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        for _ in 0..100_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            check(f64::from_bits(x));
        }
    }
}
