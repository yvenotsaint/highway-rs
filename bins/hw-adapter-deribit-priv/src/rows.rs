//! The answers of the exchange as values. Everything here is pure.
//!
//! All amounts, prices and sizes are JSON numbers. Their text is taken from the message, so no
//! `f64` is ever on the way. A missing number or `null` is not zero: the tag is left out.

mod balance;
mod position;
#[cfg(test)]
mod tests;

use hw_crypto_priv::{amount, BadNumber, Values, PLACES};
use hw_types::keys::{KEY_AMT_DECIMALS, KEY_DECIMALS, KEY_QTY_DECIMALS};
use serde_json::value::RawValue;

pub(crate) use balance::{cross_total, summaries, summary, Coin, Family, Summaries};
pub(crate) use position::{positions, Found, Positions};

use crate::instruments::Instrument;

/// How the numbers become whole ones.
pub(crate) struct Lookup<'a> {
    pub(crate) instrument: &'a dyn Fn(&str) -> Option<Instrument>,
    /// The decimal places of amounts in a currency.
    pub(crate) places: &'a dyn Fn(&str) -> u8,
}

/// The text of a number. `None` if there is none; `""` counts as none too.
fn text(value: Option<&RawValue>) -> Option<&str> {
    value.map(RawValue::get).filter(|text| *text != "\"\"")
}

/// An amount or a price, rounded.
fn number(value: Option<&RawValue>, places: u8) -> Result<Option<i64>, BadNumber> {
    text(value).map_or(Ok(None), |text| amount(text, places))
}

/// A size. It must be exact, except for the noise of a sum of binary numbers: the exchange
/// prints 0.1 + 0.2 as 0.30000000000000004, and a closed position as 5.5e-17.
fn exact(value: Option<&RawValue>) -> Result<Option<i64>, BadNumber> {
    text(value).map_or(Ok(None), |text| {
        let rounded = amount(text, PLACES)?;
        let is_noise = rounded.is_none_or(|rounded| is_noise_free(text, rounded));
        is_noise.then_some(rounded).ok_or(BadNumber)
    })
}

/// Digits below the last place that are looked at one by one, so that one unit of them is
/// 1e-24.
const BELOW: usize = 16;
/// One of the 8th decimal place, in units of 1e-24.
const ONE_PLACE: i128 = 10_000_000_000_000_000;
const HALF_PLACE: i128 = ONE_PLACE / 2;
/// The allowed noise in the same units: 1e-10 at least and 4e-9 at most.
const LEAST_NOISE: i128 = 100_000_000_000_000;
const MOST_NOISE: i128 = 4_000_000_000_000_000;
/// 4e-15 of the size, for each unit of the 8th place of it.
const NOISE_PER_UNIT: i128 = 40;

/// Whether the number is so close to `rounded`, its value with 8 places, that the difference is
/// only noise. Binary noise grows with the size, so 4e-15 of the size is allowed, within the two
/// bounds: no lot is as small as that. Decided on the digits, not through `f64`. `text` must be
/// a number.
fn is_noise_free(text: &str, rounded: i64) -> bool {
    let body = text.trim_start_matches(['-', '+']);
    let (mantissa, exponent) = body.split_once(['e', 'E']).unwrap_or((body, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let (Ok(exponent), Ok(places)) = (exponent.parse::<i64>(), i64::try_from(fraction.len()))
    else {
        return false;
    };
    // The value is the digits times 10^(exponent - places), here in units of 1e-8.
    let shift = exponent
        .saturating_add(i64::from(PLACES))
        .saturating_sub(places);
    if shift >= 0 {
        return true;
    }
    let digits = whole.bytes().chain(fraction.bytes());
    let count = whole.len().saturating_add(fraction.len());
    let below = usize::try_from(shift.unsigned_abs()).unwrap_or(usize::MAX);
    let zeros = below.saturating_sub(count).min(BELOW);
    let tail = std::iter::repeat_n(b'0', zeros).chain(digits.skip(count.saturating_sub(below)));
    let mut tail = tail.map(|digit| i128::from(digit.saturating_sub(b'0')));
    // What is below one unit of the 8th place, and whether anything follows that.
    let part = (0..BELOW).fold(0_i128, |part, _| {
        let digit = tail.next().unwrap_or(0);
        part.saturating_mul(10).saturating_add(digit)
    });
    let has_more = tail.any(|digit| digit != 0);
    let size = i128::from(rounded.unsigned_abs());
    let allowed = size
        .saturating_mul(NOISE_PER_UNIT)
        .clamp(LEAST_NOISE, MOST_NOISE);
    if part < HALF_PLACE {
        part < allowed || (part == allowed && !has_more)
    } else {
        ONE_PLACE.saturating_sub(part) <= allowed
    }
}

pub(crate) fn decimals(price: u8, quantity: u8, money: u8) -> Values {
    let places = [
        (KEY_DECIMALS, price),
        (KEY_QTY_DECIMALS, quantity),
        (KEY_AMT_DECIMALS, money),
    ];
    places.map(|(key, count)| (key, Some(count.into()))).into()
}

/// A name that can be part of a path without losing a letter.
fn is_currency(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_alphanumeric())
}
