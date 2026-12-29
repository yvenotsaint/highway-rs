//! Reading the fields of a row by the scheme of its table.

use crate::scheme::{DateTime, Field, Kind, Scheme, Table, TIME_SIZE};

/// `mantissa / 10^scale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal {
    pub mantissa: i64,
    pub scale: u8,
}

/// Reads the packed form of a decimal field.
///
/// For rows of the library this is the [`Environment`](crate::Environment), because only the
/// library knows the form.
pub trait Decimals {
    fn decimal(&self, bytes: &[u8]) -> Option<Decimal>;
}

/// One row of a table.
#[derive(Clone, Copy)]
pub struct Row<'a> {
    table: &'a Table,
    table_index: usize,
    revision: i64,
    nulls: &'a [u8],
    body: &'a [u8],
    decimals: &'a dyn Decimals,
}

impl std::fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Row")
            .field("table", &self.table.name)
            .field("revision", &self.revision)
            .finish_non_exhaustive()
    }
}

impl<'a> Row<'a> {
    /// `nulls` has one byte per field, 1 for a field that is NULL; missing bytes mean "not
    /// NULL". Returns `None` if the scheme has no such table.
    #[must_use]
    pub fn new(
        scheme: &'a Scheme,
        table_index: usize,
        revision: i64,
        nulls: &'a [u8],
        body: &'a [u8],
        decimals: &'a dyn Decimals,
    ) -> Option<Self> {
        Some(Self {
            table: scheme.tables.get(table_index)?,
            table_index,
            revision,
            nulls,
            body,
            decimals,
        })
    }

    #[must_use]
    pub fn table(&self) -> &'a Table {
        self.table
    }

    /// Position of the table in the scheme.
    #[must_use]
    pub fn table_index(&self) -> usize {
        self.table_index
    }

    #[must_use]
    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// The bytes of `field`. `None` if it is NULL or does not lie within the row.
    #[must_use]
    pub fn bytes(&self, field: &Field) -> Option<&'a [u8]> {
        if self.nulls.get(field.index).is_some_and(|mark| *mark != 0) {
            return None;
        }
        self.body.get(field.offset..)?.get(..field.size)
    }

    /// An integer of any width. `None` also for another kind of field, or beyond `i64`.
    #[must_use]
    pub fn integer(&self, field: &Field) -> Option<i64> {
        let bytes = self.bytes(field)?;
        // The library has little-endian builds only.
        match field.kind()? {
            Kind::Signed => match *bytes {
                [a] => Some(i64::from(i8::from_le_bytes([a]))),
                [a, b] => Some(i64::from(i16::from_le_bytes([a, b]))),
                [a, b, c, d] => Some(i64::from(i32::from_le_bytes([a, b, c, d]))),
                _ => bytes.try_into().ok().map(i64::from_le_bytes),
            },
            Kind::Unsigned => {
                let mut wide = [0; 8];
                wide.get_mut(..bytes.len())?.copy_from_slice(bytes);
                i64::try_from(u64::from_le_bytes(wide)).ok()
            }
            Kind::Decimal | Kind::Text | Kind::Time => None,
        }
    }

    #[must_use]
    pub fn decimal(&self, field: &Field) -> Option<Decimal> {
        let bytes = self.bytes(field)?;
        if field.kind()? == Kind::Decimal {
            self.decimals.decimal(bytes)
        } else {
            None
        }
    }

    /// A text up to its NUL byte. `None` if it is not ASCII.
    #[must_use]
    pub fn text(&self, field: &Field) -> Option<&'a str> {
        let bytes = self.bytes(field)?;
        if field.kind()? != Kind::Text {
            return None;
        }
        let text = bytes.split(|byte| *byte == 0).next()?;
        std::str::from_utf8(text)
            .ok()
            .filter(|text| text.is_ascii())
    }

    /// A text for people, up to its NUL byte. The exchange writes it in Windows-1251; characters
    /// other than those of names become `?`.
    #[must_use]
    pub fn label(&self, field: &Field) -> Option<String> {
        let bytes = self.bytes(field)?;
        if field.kind()? != Kind::Text {
            return None;
        }
        let text = bytes.split(|byte| *byte == 0).next()?;
        let text: String = text.iter().map(|byte| character(*byte)).collect();
        Some(text.trim().to_owned())
    }

    /// `None` also for a date that does not exist, such as an unset one.
    #[must_use]
    pub fn time(&self, field: &Field) -> Option<DateTime> {
        let bytes: [u8; TIME_SIZE] = self.bytes(field)?.try_into().ok()?;
        if field.kind()? != Kind::Time {
            return None;
        }
        // Byte 7 is padding.
        let [year_0, year_1, month, day, hour, minute, second, _, milli_0, milli_1] = bytes;
        let time = DateTime {
            year: u16::from_le_bytes([year_0, year_1]),
            month,
            day,
            hour,
            minute,
            second,
            millisecond: u16::from_le_bytes([milli_0, milli_1]),
        };
        let is_date = (1..=12).contains(&month) && (1..=31).contains(&day) && time.year > 0;
        (is_date && hour < 24 && minute < 60 && second <= 60).then_some(time)
    }
}

/// A character of Windows-1251.
fn character(byte: u8) -> char {
    match byte {
        b' '..=b'~' => char::from(byte),
        // The Russian letters without their two special cases.
        0xC0..=0xFF => u32::from(byte)
            .checked_add(0x0350)
            .and_then(char::from_u32)
            .unwrap_or('?'),
        0xA0 => ' ',
        0xA8 => '\u{401}',
        0xB8 => '\u{451}',
        0xB9 => '\u{2116}',
        0xAB | 0xBB => char::from(byte),
        _ => '?',
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NoDecimals;

    impl Decimals for NoDecimals {
        fn decimal(&self, _: &[u8]) -> Option<Decimal> {
            None
        }
    }

    /// A scheme with one table of consecutive fields.
    fn scheme(fields: &[(&str, usize)]) -> Scheme {
        let mut offset = 0;
        let fields = fields
            .iter()
            .enumerate()
            .map(|(index, &(code, size))| {
                let field = Field {
                    name: format!("f{index}"),
                    type_code: code.into(),
                    index,
                    offset,
                    size,
                };
                offset += size;
                field
            })
            .collect();
        Scheme {
            tables: vec![Table {
                name: "t".into(),
                size: offset,
                fields,
            }],
        }
    }

    #[test]
    fn integers_of_every_width_keep_their_sign() {
        let scheme = scheme(&[
            ("i1", 1),
            ("i2", 2),
            ("i4", 4),
            ("i8", 8),
            ("u1", 1),
            ("u8", 8),
        ]);
        let mut body = vec![0xFE];
        body.extend((-300_i16).to_le_bytes());
        body.extend((-70_000_i32).to_le_bytes());
        body.extend(i64::MIN.to_le_bytes());
        body.push(0xFE);
        body.extend(u64::MAX.to_le_bytes());
        let row = Row::new(&scheme, 0, 1, &[], &body, &NoDecimals).unwrap();
        let read: Vec<_> = row.table().fields.iter().map(|f| row.integer(f)).collect();
        assert_eq!(
            read,
            [
                Some(-2),
                Some(-300),
                Some(-70_000),
                Some(i64::MIN),
                Some(254),
                None
            ]
        );
    }

    #[test]
    fn null_marks_and_short_rows_give_nothing() {
        let scheme = scheme(&[("i4", 4), ("i4", 4)]);
        let body = [1, 0, 0, 0, 2, 0, 0, 0];
        let fields = &scheme.tables[0].fields;
        let row = Row::new(&scheme, 0, 1, &[1, 0], &body, &NoDecimals).unwrap();
        assert_eq!(row.integer(&fields[0]), None);
        assert_eq!(row.integer(&fields[1]), Some(2));
        let short = Row::new(&scheme, 0, 1, &[], &body[..7], &NoDecimals).unwrap();
        assert_eq!(short.integer(&fields[0]), Some(1));
        assert_eq!(short.integer(&fields[1]), None);
        assert!(Row::new(&scheme, 1, 1, &[], &body, &NoDecimals).is_none());
    }

    #[test]
    fn a_field_is_read_only_as_what_it_is() {
        let scheme = scheme(&[("c4", 5), ("i4", 4), ("d16.5", 11), ("t", 10)]);
        let mut body = b"AB\0xy".to_vec();
        body.extend(7_i32.to_le_bytes());
        body.extend([0; 11]);
        body.extend([0xEA, 0x07, 12, 25, 23, 59, 58, 0, 0xE7, 0x03]);
        let row = Row::new(&scheme, 0, 1, &[], &body, &NoDecimals).unwrap();
        let [text, int, decimal, time] = &scheme.tables[0].fields[..] else {
            panic!()
        };
        assert_eq!(row.text(text), Some("AB"));
        assert_eq!(row.text(int), None);
        assert_eq!(row.integer(text), None);
        assert_eq!(row.integer(decimal), None);
        assert_eq!(row.decimal(int), None);
        assert_eq!(row.time(decimal), None);
        let read = row.time(time).unwrap();
        assert_eq!((read.year, read.month, read.day), (2026, 12, 25));
        assert_eq!((read.second, read.millisecond), (58, 999));
    }

    #[test]
    fn a_label_is_read_in_the_russian_code_page() {
        let scheme = scheme(&[("c9", 10)]);
        let body = b"\xC6\xE8 \xB91\x80\0x\0";
        let body = [&body[..], &[0; 1]].concat();
        let row = Row::new(&scheme, 0, 1, &[], &body[..10], &NoDecimals).unwrap();
        let label = row.label(&scheme.tables[0].fields[0]);
        assert_eq!(label.unwrap(), "\u{416}\u{438} \u{2116}1?");
    }

    #[test]
    fn text_that_is_not_ascii_and_unset_times_are_refused() {
        let scheme = scheme(&[("c4", 5), ("t", 10)]);
        let mut body = "\u{e9}\0\0\0".as_bytes().to_vec();
        body.extend([0; 10]);
        let row = Row::new(&scheme, 0, 1, &[], &body, &NoDecimals).unwrap();
        assert_eq!(row.text(&scheme.tables[0].fields[0]), None);
        assert_eq!(row.time(&scheme.tables[0].fields[1]), None);
    }
}
