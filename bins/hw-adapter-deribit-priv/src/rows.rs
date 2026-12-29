//! The answers of the exchange as values. Everything here is pure.
//!
//! All amounts, prices and sizes are JSON numbers. Their text is taken from the message, so no
//! `f64` is ever on the way. A missing number or `null` is not zero: the tag is left out.

mod balance;
mod position;
#[cfg(test)]
mod tests;

use hw_crypto_priv::{amount, size, BadNumber, Values, PLACES};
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

/// A size, which must be exact.
fn exact(value: Option<&RawValue>) -> Result<Option<i64>, BadNumber> {
    text(value).map_or(Ok(None), |text| size(text, PLACES))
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
