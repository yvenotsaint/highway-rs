#![forbid(unsafe_code)]

//! Rows as a [`crate::Mapper`] sees them, whether from the exchange or from a file.

use hw_mtesrl::{BadValue, Number, Row, Value};

/// One row, or the changed fields of one.
///
/// `Ok(None)` always means that the row says nothing about the column, and `Value::Null` that
/// the column has no value now.
pub trait Record {
    fn value(&self, column: &str) -> Result<Option<Value<'_>>, BadValue>;
    /// Whether the row has all columns of its table.
    fn is_complete(&self) -> bool;
    /// Whether the row says that its table is empty now.
    fn is_empty(&self) -> bool;
    /// What identifies the row, if the server said which columns do.
    fn key(&self) -> Option<Vec<u8>>;
}

impl Record for Row<'_> {
    fn value(&self, column: &str) -> Result<Option<Value<'_>>, BadValue> {
        Row::value(self, column)
    }

    fn is_complete(&self) -> bool {
        Row::is_complete(self)
    }

    fn is_empty(&self) -> bool {
        Row::is_empty(self)
    }

    fn key(&self) -> Option<Vec<u8>> {
        Row::key(self)
    }
}

pub(crate) fn as_record(row: &impl Record) -> &dyn Record {
    row
}

/// How a column becomes a whole number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scale {
    /// Digits after the decimal point. A finer number is rounded.
    Digits(u8),
    /// The same, but a finer number is an error.
    Exact(u8),
    /// A price: as many digits as the `DECIMALS` of the security.
    Price,
    /// `HHMMSS` to `HHMMSSmmm`.
    Time,
    /// A code of one letter, as its ASCII number.
    Letter,
}

/// A text column. Blank and missing are the same here.
pub fn text<'a>(record: &'a dyn Record, column: &str) -> Result<Option<&'a str>, BadValue> {
    match record.value(column)? {
        Some(Value::Text(text)) => Ok(Some(text)),
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(_) | Value::Price(_)) => Err(bad(column, "not a text")),
    }
}

/// A column as a whole number. `Ok(None)`: not in this row. `Ok(Some(None))`: no value now.
/// `decimals` are those of the security, if known.
pub fn number(
    record: &dyn Record,
    column: &str,
    scale: Scale,
    decimals: Option<u8>,
) -> Result<Option<Option<i64>>, BadValue> {
    let Some(value) = record.value(column)? else {
        return Ok(None);
    };
    let known = || decimals.ok_or_else(|| bad(column, "DECIMALS is not known"));
    let number = match value {
        Value::Null => return Ok(Some(None)),
        Value::Text(text) if scale == Scale::Letter => match text.as_bytes() {
            [letter] => return Ok(Some(Some(i64::from(*letter)))),
            _ => return Err(bad(column, "not one letter")),
        },
        Value::Text(text) => {
            Number::parse(text).ok_or_else(|| bad(column, "not a decimal number"))?
        }
        Value::Number(number) => number,
        Value::Price(mantissa) => Number {
            mantissa,
            scale: known()?,
        },
    };
    let whole = match scale {
        Scale::Digits(digits) => number.at_scale(digits),
        Scale::Exact(digits) => {
            let whole = number.at_scale(digits);
            let back = whole.and_then(|mantissa| {
                Number {
                    mantissa,
                    scale: digits,
                }
                .at_scale(number.scale)
            });
            if whole.is_some() && number.scale > digits && back != Some(number.mantissa) {
                return Err(bad(column, "more decimal places than `decimals` allows"));
            }
            whole
        }
        Scale::Price => number.at_scale(known()?),
        Scale::Time => number.at_scale(0).and_then(|time| time.checked_mul(1000)),
        Scale::Letter => None,
    };
    whole
        .map(|whole| Some(Some(whole)))
        .ok_or_else(|| bad(column, "the number does not fit"))
}

/// The value of a column that must be there, without the difference between missing and null.
pub fn required(
    record: &dyn Record,
    column: &str,
    scale: Scale,
    decimals: Option<u8>,
) -> Result<i64, BadValue> {
    number(record, column, scale, decimals)?
        .flatten()
        .ok_or_else(|| bad(column, "no value"))
}

pub fn bad(column: &str, problem: &'static str) -> BadValue {
    BadValue {
        column: column.to_string(),
        problem,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::JsonRow;

    fn row(json: &str) -> JsonRow {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn numbers_get_the_scale_of_their_key() {
        let row = row(r#"{"P":"12.345","Q":7,"T":"93015","S":"T","N":null,"L":"9e9","Z":"5.00"}"#);
        let get = |column, scale| number(&row, column, scale, Some(2)).ok();
        assert_eq!(get("P", Scale::Price), Some(Some(Some(1235))));
        assert_eq!(get("P", Scale::Digits(4)), Some(Some(Some(123_450))));
        assert_eq!(get("Q", Scale::Digits(0)), Some(Some(Some(7))));
        assert_eq!(get("P", Scale::Exact(3)), Some(Some(Some(12_345))));
        assert_eq!(get("P", Scale::Exact(4)), Some(Some(Some(123_450))));
        assert_eq!(get("P", Scale::Exact(2)), None);
        assert_eq!(get("Z", Scale::Exact(0)), Some(Some(Some(5))));
        assert_eq!(get("T", Scale::Time), Some(Some(Some(93_015_000))));
        assert_eq!(get("S", Scale::Letter), Some(Some(Some(84))));
        assert_eq!(get("N", Scale::Price), Some(Some(None)));
        assert_eq!(get("X", Scale::Price), Some(None));
        assert_eq!(get("L", Scale::Price), None);
        assert_eq!(get("P", Scale::Letter), None);
        assert!(number(&row, "P", Scale::Price, None).is_err());
        assert!(required(&row, "N", Scale::Price, Some(2)).is_err());
        assert_eq!(text(&row, "S").unwrap(), Some("T"));
        assert!(text(&row, "Q").is_err());
    }
}
