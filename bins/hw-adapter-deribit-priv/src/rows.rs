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
/// prints 0.1 + 0.2 as 0.30000000000000004, and a closed position as 5.5e-17. No lot is as
/// small as 1e-10, so a size that is so close to one with 8 places is that one.
fn exact(value: Option<&RawValue>) -> Result<Option<i64>, BadNumber> {
    text(value).map_or(Ok(None), |text| {
        let rounded = amount(text, PLACES)?;
        is_noise_free(text).then_some(rounded).ok_or(BadNumber)
    })
}

/// Whether a number is within 1e-10 of one with 8 places. Decided on its digits, not through
/// `f64`. `text` must be a number.
fn is_noise_free(text: &str) -> bool {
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
    // What is below one unit: two digits of it and whether anything follows.
    let zeros = below.saturating_sub(count).min(2);
    let mut tail = std::iter::repeat_n(b'0', zeros).chain(digits.skip(count.saturating_sub(below)));
    let first = tail.next().unwrap_or(b'0');
    let second = tail.next().unwrap_or(b'0');
    match (first, second) {
        (b'0', b'0') | (b'9', b'9') => true,
        (b'0', b'1') => tail.all(|digit| digit == b'0'),
        _ => false,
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
