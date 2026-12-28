#![forbid(unsafe_code)]

//! The description of all tables, as the server sends it after the login.

use std::collections::HashMap;

use crate::error::{DecodeError, Error};
use crate::reader::Reader;

/// Bytes that the smallest possible item of any list takes: one empty string.
const SMALLEST_ITEM: usize = 4;
/// Far above any real field. It keeps sums of widths in range.
const MAX_FIELD_WIDTH: usize = 1 << 20;

const TABLE_UPDATEABLE: i32 = 0x01;
const TABLE_CLEAR_ON_UPDATE: i32 = 0x02;
const FIELD_KEY: i32 = 0x01;
const FIELD_SHORT_NULL: i32 = 0x80;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldType {
    Text,
    Integer,
    /// A number without its decimal point; [`Field::decimals`] says where it goes.
    Fixed,
    /// A price without its decimal point.
    Price,
    Date,
    Time,
    /// A number that has its decimal point.
    Decimal,
    /// Text with a length of its own.
    Memo,
}

impl FieldType {
    fn from_code(code: i32) -> Option<Self> {
        Some(match code {
            0 => Self::Text,
            1 => Self::Integer,
            2 => Self::Fixed,
            3 => Self::Price,
            4 => Self::Date,
            5 => Self::Time,
            6 => Self::Decimal,
            7 => Self::Memo,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub kind: FieldType,
    /// Width in bytes.
    pub width: usize,
    /// Digits after the decimal point. Negative if they depend on the security.
    pub decimals: i32,
    flags: i32,
}

impl Field {
    /// Whether the field is part of the row's key.
    #[must_use]
    pub fn is_key(&self) -> bool {
        self.flags & FIELD_KEY != 0
    }

    /// Whether a missing value may come as a single `#` instead of blanks.
    pub(crate) fn has_short_null(&self) -> bool {
        self.flags & FIELD_SHORT_NULL != 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub name: String,
    flags: i32,
    params: Vec<Field>,
    pub fields: Vec<Field>,
    by_name: HashMap<String, usize>,
}

impl Table {
    /// Whether the table can be refreshed.
    #[must_use]
    pub fn is_updateable(&self) -> bool {
        self.flags & TABLE_UPDATEABLE != 0
    }

    /// Whether an update replaces the rows sent before.
    #[must_use]
    pub fn is_clear_on_update(&self) -> bool {
        self.flags & TABLE_CLEAR_ON_UPDATE != 0
    }

    /// Position of a column in [`Self::fields`].
    #[must_use]
    pub fn column(&self, name: &str) -> Option<usize> {
        self.by_name.get(name).copied()
    }

    /// The text that opens this table. Parameters that are not in `values` stay blank, which
    /// means "all".
    pub fn open_params(&self, values: &[(&str, &str)]) -> Result<String, Error> {
        for (name, _) in values {
            if !self.params.iter().any(|param| param.name == *name) {
                let table = &self.name;
                let problem = format!("table {table} has no parameter {name}");
                return Err(Error::Params(problem));
            }
        }
        let mut out = String::new();
        for param in &self.params {
            let value = values.iter().find(|(name, _)| *name == param.name);
            let value = value.map_or("", |(_, value)| *value);
            pack(&mut out, param, value)?;
        }
        Ok(out)
    }
}

/// Append one parameter at its full width.
fn pack(out: &mut String, param: &Field, value: &str) -> Result<(), Error> {
    let refuse = |problem| {
        let name = &param.name;
        Err(Error::Params(format!("parameter {name}: {problem}")))
    };
    if !value.bytes().all(|byte| matches!(byte, b' '..=b'~')) {
        return refuse("only printable ASCII is allowed");
    }
    let Some(padding) = param.width.checked_sub(value.len()) else {
        return refuse("the value is too long");
    };
    match param.kind {
        _ if value.is_empty() => out.extend(std::iter::repeat_n(' ', padding)),
        FieldType::Text => {
            out.push_str(value);
            out.extend(std::iter::repeat_n(' ', padding));
        }
        FieldType::Integer | FieldType::Date | FieldType::Time => {
            if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return refuse("only digits are allowed");
            }
            out.extend(std::iter::repeat_n('0', padding));
            out.push_str(value);
        }
        FieldType::Fixed | FieldType::Price | FieldType::Decimal | FieldType::Memo => {
            return refuse("this type of parameter is not supported");
        }
    }
    Ok(())
}

/// All tables that the login may read.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Structure {
    tables: Vec<Table>,
}

impl Structure {
    /// What [`crate::Connection::structure`] asks the library for: version 4 of the format,
    /// with the captions in every language. The parser reads exactly this form.
    pub(crate) const REQUEST: i32 = 4 | 0x0100;

    pub fn parse(data: &[u8]) -> Result<Self, DecodeError> {
        let tables = read_tables(&mut Reader::new(data))?;
        // The transactions follow. No reader of tables needs them, so they are not read.
        Ok(Self { tables })
    }

    #[must_use]
    pub fn table(&self, name: &str) -> Option<&Table> {
        self.tables.iter().find(|table| table.name == name)
    }

    #[must_use]
    pub fn tables(&self) -> &[Table] {
        &self.tables
    }
}

/// Everything up to the end of the tables.
fn read_tables(reader: &mut Reader) -> Result<Vec<Table>, DecodeError> {
    skip_entry(reader)?;
    // The number of the message set.
    reader.string()?;
    for _ in 0..reader.count(SMALLEST_ITEM)? {
        skip_enumeration(reader)?;
    }
    list(reader, read_table)
}

/// The fields of the transaction `name`, or `None` if the login does not have it.
fn read_transaction(data: &[u8], name: &str) -> Result<Option<Vec<Field>>, DecodeError> {
    let mut reader = Reader::new(data);
    read_tables(&mut reader)?;
    for _ in 0..reader.count(SMALLEST_ITEM)? {
        let found = read_entry(&mut reader)?;
        // The subsystem, as for a table.
        reader.int()?;
        let params = list(&mut reader, read_param)?;
        if found == name {
            return Ok(Some(params));
        }
    }
    Ok(None)
}

/// The text of the transaction `name` that changes a password, from the description of the
/// interface. Refused unless it has exactly the two expected fields.
pub(crate) fn password_params(
    data: &[u8],
    name: &str,
    current: &str,
    new: &str,
) -> Result<String, Error> {
    let refuse = |problem| Err(Error::Params(format!("transaction {name}: {problem}")));
    let Some(fields) = read_transaction(data, name)? else {
        return refuse("the interface of this login does not have it");
    };
    let [first, second] = fields.as_slice() else {
        return refuse("it has other fields than expected");
    };
    let is_text = first.kind == FieldType::Text && second.kind == FieldType::Text;
    if first.name != "CURRENTPW" || second.name != "NEWPW" || !is_text {
        return refuse("it has other fields than expected");
    }
    let mut out = String::new();
    pack(&mut out, first, current)?;
    pack(&mut out, second, new)?;
    Ok(out)
}

fn list<T>(
    reader: &mut Reader,
    read: impl Fn(&mut Reader) -> Result<T, DecodeError>,
) -> Result<Vec<T>, DecodeError> {
    let count = reader.count(SMALLEST_ITEM)?;
    (0..count).map(|_| read(reader)).collect()
}

/// A text that comes once for every language.
fn skip_caption(reader: &mut Reader) -> Result<(), DecodeError> {
    for _ in 0..reader.count(SMALLEST_ITEM)? {
        reader.string()?;
    }
    Ok(())
}

/// Name, title and description. Returns the name.
fn read_entry(reader: &mut Reader) -> Result<String, DecodeError> {
    let name = reader.string()?;
    let name = std::str::from_utf8(name).map_err(|_| reader.error("a name is not ASCII"))?;
    skip_caption(reader)?;
    skip_caption(reader)?;
    Ok(name.trim_end().to_string())
}

fn skip_entry(reader: &mut Reader) -> Result<(), DecodeError> {
    reader.string()?;
    skip_caption(reader)?;
    skip_caption(reader)
}

fn skip_enumeration(reader: &mut Reader) -> Result<(), DecodeError> {
    skip_entry(reader)?;
    // Width and form of display.
    reader.int()?;
    reader.int()?;
    for _ in 0..reader.count(SMALLEST_ITEM)? {
        skip_entry(reader)?;
    }
    Ok(())
}

fn read_table(reader: &mut Reader) -> Result<Table, DecodeError> {
    let name = read_entry(reader)?;
    // The subsystem. It is 0 for all markets of this system.
    reader.int()?;
    let flags = reader.int()?;
    let params = list(reader, read_param)?;
    let fields = list(reader, read_field)?;
    let by_name = fields
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name.clone(), index))
        .collect();
    Ok(Table {
        name,
        flags,
        params,
        fields,
        by_name,
    })
}

fn read_param(reader: &mut Reader) -> Result<Field, DecodeError> {
    let field = read_field(reader)?;
    // The default value, meant for entry forms.
    reader.string()?;
    Ok(field)
}

fn read_field(reader: &mut Reader) -> Result<Field, DecodeError> {
    let name = read_entry(reader)?;
    let width = reader.length()?;
    if width > MAX_FIELD_WIDTH {
        return Err(reader.error("a field is too wide"));
    }
    let kind = reader.int()?;
    let kind = FieldType::from_code(kind).ok_or_else(|| reader.error("unknown field type"))?;
    let decimals = reader.int()?;
    let flags = reader.int()?;
    // The name of the enumeration that lists the values.
    reader.string()?;
    Ok(Field {
        name,
        kind,
        width,
        decimals,
        flags,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_mtesrl_fake::wire::{char, date, int, structure, structure_with, table};

    fn sample() -> Vec<u8> {
        structure(&[
            table("BOARDS", 1).field(char("BOARDID", 4).key()),
            table("BOOK", 7)
                .param(char("BOARD", 4))
                .param(int("DEPTH", 2))
                .param(date("DAY"))
                .field(char("CODE", 12)),
        ])
    }

    #[test]
    fn tables_and_fields_come_from_the_description() {
        let structure = Structure::parse(&sample()).unwrap();
        assert_eq!(structure.tables().len(), 2);
        let boards = structure.table("BOARDS").unwrap();
        assert!(boards.is_updateable() && !boards.is_clear_on_update());
        assert_eq!(boards.column("BOARDID"), Some(0));
        assert!(boards.fields[0].is_key());
        assert!(structure.table("BOOK").unwrap().is_clear_on_update());
        assert!(structure.table("ORDERS").is_none());
    }

    #[test]
    fn a_cut_description_is_an_error_at_every_length() {
        let data = sample();
        // The last list, of the transactions, is not read.
        let read = data.len() - 4;
        for len in 0..read {
            assert!(Structure::parse(&data[..len]).is_err(), "{len} bytes");
        }
        assert!(Structure::parse(&data[..read]).is_ok());
    }

    #[test]
    fn a_password_change_needs_exactly_the_expected_fields() {
        let change = |fields: &[hw_mtesrl_fake::wire::Field]| {
            let mut transaction = table("CHANGE_PASSWORD", 0);
            for field in fields {
                transaction = transaction.param(field.clone());
            }
            let all = [table("OTHER", 0).param(int("QUANTITY", 9)), transaction];
            structure_with(&[table("BOARDS", 1)], &all)
        };
        let packed = |data: &[u8]| {
            password_params(data, "CHANGE_PASSWORD", "old", "new12").map_err(|e| e.to_string())
        };
        let good = change(&[char("CURRENTPW", 10), char("NEWPW", 10)]);
        assert_eq!(packed(&good).unwrap(), "old       new12     ");
        for len in 0..good.len() {
            assert!(packed(&good[..len]).is_err(), "{len} bytes");
        }
        for bad in [
            &[char("NEWPW", 10), char("CURRENTPW", 10)][..],
            &[char("CURRENTPW", 10)],
            &[char("CURRENTPW", 10), char("NEWPW", 10), char("X", 1)],
            &[char("CURRENTPW", 10), int("NEWPW", 10)],
            &[char("CURRENTPW", 10), char("NEWPW", 4)],
        ] {
            let error = packed(&change(bad)).unwrap_err();
            assert!(
                !error.contains("old") && !error.contains("new12"),
                "{error}"
            );
        }
        assert!(packed(&sample()).unwrap_err().contains("does not have it"));
    }

    #[test]
    fn parameters_are_packed_at_full_width() {
        let structure = Structure::parse(&sample()).unwrap();
        let book = structure.table("BOOK").unwrap();
        let packed = |values| book.open_params(values).map_err(|e| e.to_string());
        assert_eq!(packed(&[]).unwrap(), " ".repeat(14));
        let values = [("DEPTH", "5"), ("BOARD", "AB"), ("DAY", "20300102")];
        assert_eq!(packed(&values).unwrap(), "AB  0520300102");
        for bad in [
            ("CODE", "X"),
            ("BOARD", "ABCDE"),
            ("BOARD", "A\0"),
            ("DEPTH", "x"),
        ] {
            assert!(book.open_params(&[bad]).is_err(), "{bad:?}");
        }
    }
}
