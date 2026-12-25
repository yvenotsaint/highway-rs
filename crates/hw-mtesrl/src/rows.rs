#![forbid(unsafe_code)]

//! The rows of an opened or refreshed table.
//!
//! A reply is checked from its first to its last byte before any row is returned. If a length
//! or a field number is wrong, nothing after it can be trusted, so the whole reply is refused.

use crate::error::DecodeError;
use crate::reader::Reader;
use crate::structure::{Field, FieldType, Table};
use crate::value::{BadValue, Number, Value};

/// Number of fields and length of the data.
const ROW_HEADER: usize = 5;
/// Reference and number of rows.
const TABLE_HEADER: usize = 8;

#[derive(Debug, Clone, Copy)]
enum Cell<'a> {
    Absent,
    Null,
    Data(&'a [u8]),
}

/// One row, or the changed fields of one.
#[derive(Debug, Clone)]
pub struct Row<'a> {
    table: &'a Table,
    /// One cell per field of the table.
    cells: Vec<Cell<'a>>,
    present: usize,
}

impl<'a> Row<'a> {
    /// Whether the row has all fields, not only changed ones.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.present == self.cells.len()
    }

    /// Whether the row has no fields. In a table that is cleared on update this says that the
    /// table is empty now.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.present == 0
    }

    /// The fields that make up the key, as the server sent them. `None` if the table has no
    /// key or this row lacks a part of it.
    #[must_use]
    pub fn key(&self) -> Option<Vec<u8>> {
        let mut key = Vec::new();
        for (cell, field) in self.cells.iter().zip(&self.table.fields) {
            match cell {
                _ if !field.is_key() => {}
                Cell::Absent => return None,
                Cell::Null => key.extend(std::iter::repeat_n(b' ', field.width)),
                Cell::Data(raw) => key.extend_from_slice(raw),
            }
        }
        (!key.is_empty()).then_some(key)
    }

    /// The value of a column. `None` if this row does not have the column.
    pub fn value(&self, column: &str) -> Result<Option<Value<'a>>, BadValue> {
        let Some(index) = self.table.column(column) else {
            return Ok(None);
        };
        let (Some(cell), Some(field)) = (self.cells.get(index), self.table.fields.get(index))
        else {
            return Ok(None);
        };
        match cell {
            Cell::Absent => Ok(None),
            Cell::Null => Ok(Some(Value::Null)),
            Cell::Data(raw) => read_value(field, raw)
                .map(Some)
                .map_err(|problem| BadValue {
                    column: column.to_string(),
                    problem,
                }),
        }
    }
}

fn read_value<'a>(field: &Field, raw: &'a [u8]) -> Result<Value<'a>, &'static str> {
    let text = raw.trim_ascii();
    if text.is_empty() {
        return Ok(Value::Null);
    }
    if !text.is_ascii() {
        return Err("the text is not ASCII");
    }
    let text = std::str::from_utf8(text).map_err(|_| "the text is not ASCII")?;
    match field.kind {
        FieldType::Text | FieldType::Memo => Ok(Value::Text(text)),
        FieldType::Decimal => Number::parse(text)
            .map(Value::Number)
            .ok_or("not a decimal number"),
        FieldType::Integer => scaled(text, 0),
        FieldType::Fixed => {
            let scale = u8::try_from(field.decimals).map_err(|_| "no number of decimals")?;
            scaled(text, scale)
        }
        FieldType::Price => match u8::try_from(field.decimals) {
            Ok(scale) => scaled(text, scale),
            Err(_) => integer(text).map(Value::Price),
        },
        // Zeros stand for "no date".
        FieldType::Date if integer(text)? == 0 => Ok(Value::Null),
        FieldType::Date | FieldType::Time => {
            if integer(text)? < 0 {
                return Err("a date or time is negative");
            }
            scaled(text, 0)
        }
    }
}

fn scaled(text: &str, scale: u8) -> Result<Value<'_>, &'static str> {
    let mantissa = integer(text)?;
    Ok(Value::Number(Number { mantissa, scale }))
}

fn integer(text: &str) -> Result<i64, &'static str> {
    text.parse().map_err(|_| "not a whole number")
}

/// The changes of one table in the reply to a refresh.
#[derive(Debug, Clone)]
pub struct TableUpdate<'a> {
    /// The reference that was given to the refresh.
    pub reference: i32,
    pub rows: Vec<Row<'a>>,
}

/// Decode the reply to opening `table`.
pub fn decode_open<'a>(table: &'a Table, data: &'a [u8]) -> Result<Vec<Row<'a>>, DecodeError> {
    let mut reader = Reader::new(data);
    // The reference. It is always 0 here.
    reader.int()?;
    let rows = read_rows(&mut reader, table)?;
    reader.finish()?;
    Ok(rows)
}

/// Decode the reply to a refresh. `table_of` gives the table for a reference.
pub fn decode_refresh<'a>(
    data: &'a [u8],
    table_of: impl Fn(i32) -> Option<&'a Table>,
) -> Result<Vec<TableUpdate<'a>>, DecodeError> {
    let mut reader = Reader::new(data);
    let count = reader.count(TABLE_HEADER)?;
    let mut updates = Vec::with_capacity(count);
    for _ in 0..count {
        let reference = reader.int()?;
        let table = table_of(reference).ok_or_else(|| reader.error("unknown table reference"))?;
        let rows = read_rows(&mut reader, table)?;
        updates.push(TableUpdate { reference, rows });
    }
    reader.finish()?;
    Ok(updates)
}

fn read_rows<'a>(reader: &mut Reader<'a>, table: &'a Table) -> Result<Vec<Row<'a>>, DecodeError> {
    let count = reader.count(ROW_HEADER)?;
    (0..count).map(|_| read_row(reader, table)).collect()
}

fn read_row<'a>(reader: &mut Reader<'a>, table: &'a Table) -> Result<Row<'a>, DecodeError> {
    let field_count = usize::from(reader.byte()?);
    let length = reader.length()?;
    let numbers = reader.take(field_count)?;
    let mut data = Reader::new(reader.take(length)?);
    let mut row = Row {
        table,
        cells: vec![Cell::Absent; table.fields.len()],
        present: 0,
    };
    if field_count == 0 && length == 0 {
        return Ok(row);
    }
    let all = 0..table.fields.len();
    let listed = numbers.iter().map(|number| usize::from(*number));
    let filled = if field_count == 0 {
        fill(&mut row, all, &mut data)
    } else {
        fill(&mut row, listed, &mut data)
    };
    // The offset in the row's data means nothing to the caller, so point to the row's end.
    filled
        .and_then(|()| data.finish())
        .map_err(|e| reader.error(e.problem))?;
    Ok(row)
}

fn fill<'a>(
    row: &mut Row<'a>,
    numbers: impl Iterator<Item = usize>,
    data: &mut Reader<'a>,
) -> Result<(), DecodeError> {
    for number in numbers {
        let (Some(cell), Some(field)) = (row.cells.get_mut(number), row.table.fields.get(number))
        else {
            return Err(data.error("a row has an unknown field number"));
        };
        if !matches!(cell, Cell::Absent) {
            return Err(data.error("a row has the same field twice"));
        }
        *cell = read_cell(field, data)?;
        row.present = row.present.saturating_add(1);
    }
    Ok(())
}

fn read_cell<'a>(field: &Field, data: &mut Reader<'a>) -> Result<Cell<'a>, DecodeError> {
    if field.has_short_null() && data.starts_with(b'#') {
        data.byte()?;
        return Ok(Cell::Null);
    }
    let raw = data.take(field.width)?;
    if field.kind != FieldType::Memo {
        return Ok(Cell::Data(raw));
    }
    let digits = std::str::from_utf8(raw.trim_ascii()).unwrap_or("?");
    if digits.is_empty() {
        return Ok(Cell::Null);
    }
    let length = digits
        .parse()
        .map_err(|_| data.error("the length of a memo is not a number"))?;
    data.take(length).map(Cell::Data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Structure;
    use hw_mtesrl_fake::wire::{
        char, date, decimal, fixed, int, memo, opened, price, refreshed, structure, table, time,
        Row as Sent,
    };

    fn sample() -> Structure {
        let data = structure(&[table("T", 1)
            .field(char("CODE", 6).key())
            .field(int("LOTS", 5))
            .field(fixed("YIELD", 6, 2))
            .field(price("LAST", 8))
            .field(date("DAY"))
            .field(time("AT"))
            .field(decimal("RATE", 9))
            .field(memo("NOTE", 3))
            .field(char("KIND", 2).short_null())]);
        Structure::parse(&data).unwrap()
    }

    fn full_row() -> Sent {
        Sent::all("ABC   00042-00150000123452030010209301500001.250005hello#")
    }

    fn number(mantissa: i64, scale: u8) -> Option<Value<'static>> {
        Some(Value::Number(Number { mantissa, scale }))
    }

    #[test]
    fn every_type_of_field_is_read() {
        let structure = sample();
        let table = structure.table("T").unwrap();
        let data = opened(&[full_row()]);
        let rows = decode_open(table, &data).unwrap();
        let get = |column| rows[0].value(column).unwrap();
        assert!(rows[0].is_complete());
        assert_eq!(get("CODE"), Some(Value::Text("ABC")));
        assert_eq!(get("LOTS"), number(42, 0));
        assert_eq!(get("YIELD"), number(-150, 2));
        assert_eq!(get("LAST"), Some(Value::Price(12_345)));
        assert_eq!(get("DAY"), number(20_300_102, 0));
        assert_eq!(get("AT"), number(93_015, 0));
        assert_eq!(get("RATE"), number(125, 2));
        assert_eq!(get("NOTE"), Some(Value::Text("hello")));
        assert_eq!(get("KIND"), Some(Value::Null));
        assert_eq!(get("NO_SUCH_COLUMN"), None);
    }

    #[test]
    fn a_row_may_have_only_some_fields_in_any_order() {
        let structure = sample();
        let data = refreshed(&[(
            7,
            vec![Sent::some(&[3, 0], "     100XYZ   "), Sent::empty()],
        )]);
        let updates = decode_refresh(&data, |r| {
            assert_eq!(r, 7);
            structure.table("T")
        })
        .unwrap();
        let rows = &updates[0].rows;
        assert_eq!(rows[0].value("LAST"), Ok(Some(Value::Price(100))));
        assert_eq!(rows[0].value("CODE"), Ok(Some(Value::Text("XYZ"))));
        assert_eq!(rows[0].value("LOTS"), Ok(None));
        assert!(!rows[0].is_complete() && !rows[0].is_empty());
        assert_eq!(rows[0].key().unwrap(), b"XYZ   ");
        assert_eq!(rows[1].key(), None);
        assert!(rows[1].is_empty());
    }

    #[test]
    fn blanks_are_null_and_nonsense_is_an_error() {
        let structure = sample();
        let table = structure.table("T").unwrap();
        let data = opened(&[
            Sent::some(&[1, 4], "     00000000"),
            Sent::some(&[1, 3], "12x4512.45678"),
            Sent::some(&[0], "\u{e9}bcdef"),
        ]);
        let rows = decode_open(table, &data).unwrap();
        assert_eq!(rows[0].value("LOTS"), Ok(Some(Value::Null)));
        assert_eq!(rows[0].value("DAY"), Ok(Some(Value::Null)));
        for (row, column) in [(1, "LOTS"), (1, "LAST"), (2, "CODE")] {
            assert_eq!(rows[row].value(column).unwrap_err().column, column);
        }
    }

    #[test]
    fn a_cut_or_extended_reply_is_refused_at_every_length() {
        let structure = sample();
        let table = structure.table("T").unwrap();
        let mut data = opened(&[full_row(), Sent::some(&[0], "XYZ   ")]);
        for len in 0..data.len() {
            assert!(decode_open(table, &data[..len]).is_err(), "{len} bytes");
        }
        data.push(0);
        assert!(decode_open(table, &data).is_err());
    }

    #[test]
    fn wrong_counts_and_field_numbers_are_refused() {
        let structure = sample();
        let table = structure.table("T").unwrap();
        for bad in [
            Sent::some(&[9], ""),
            Sent::some(&[0, 0], "ABC   ABC   "),
            Sent::some(&[0], "ABC    "),
            Sent::some(&[0], "ABC  "),
            Sent::some(&[7], "00x"),
            Sent::some(&[7], "009abc"),
        ] {
            assert!(decode_open(table, &opened(&[bad])).is_err());
        }
        let mut huge = opened(&[]);
        huge[4..8].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(decode_open(table, &huge).is_err());
        let unknown = refreshed(&[(1, vec![])]);
        assert!(decode_refresh(&unknown, |_| None).is_err());
    }
}
