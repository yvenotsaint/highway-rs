#![forbid(unsafe_code)]

//! Builds the binary replies of the library.

const KEY: i32 = 0x01;
const SHORT_NULL: i32 = 0x80;

#[derive(Debug, Clone)]
pub struct Field {
    name: String,
    width: usize,
    kind: i32,
    decimals: i32,
    flags: i32,
}

impl Field {
    fn new(name: &str, width: usize, kind: i32, decimals: i32) -> Self {
        Self {
            name: name.to_string(),
            width,
            kind,
            decimals,
            flags: 0,
        }
    }

    #[must_use]
    pub fn key(mut self) -> Self {
        self.flags |= KEY;
        self
    }

    #[must_use]
    pub fn short_null(mut self) -> Self {
        self.flags |= SHORT_NULL;
        self
    }

    fn encode(&self, out: &mut Vec<u8>) {
        entry(out, &self.name);
        size(out, self.width);
        for value in [self.kind, self.decimals, self.flags] {
            int32(out, value);
        }
        string(out, b"");
    }

    /// `value` at the width of the field. Text is padded with blanks, numbers with zeros.
    /// An empty value is null.
    fn pad(&self, value: &str) -> String {
        let width = self.width;
        if value.is_empty() || self.kind == 0 {
            format!("{value:<width$}")
        } else if let Some(digits) = value.strip_prefix('-') {
            format!("-{digits:0>width$}", width = width.saturating_sub(1))
        } else {
            format!("{value:0>width$}")
        }
    }
}

#[must_use]
pub fn char(name: &str, width: usize) -> Field {
    Field::new(name, width, 0, 0)
}

#[must_use]
pub fn int(name: &str, width: usize) -> Field {
    Field::new(name, width, 1, 0)
}

#[must_use]
pub fn fixed(name: &str, width: usize, decimals: i32) -> Field {
    Field::new(name, width, 2, decimals)
}

/// A price whose decimals depend on the security.
#[must_use]
pub fn price(name: &str, width: usize) -> Field {
    Field::new(name, width, 3, -1)
}

#[must_use]
pub fn date(name: &str) -> Field {
    Field::new(name, 8, 4, 0)
}

#[must_use]
pub fn time(name: &str) -> Field {
    Field::new(name, 6, 5, 0)
}

#[must_use]
pub fn decimal(name: &str, width: usize) -> Field {
    Field::new(name, width, 6, 0)
}

/// Text of any length. `width` is the number of digits of the length.
#[must_use]
pub fn memo(name: &str, width: usize) -> Field {
    Field::new(name, width, 7, 0)
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: String,
    flags: i32,
    params: Vec<Field>,
    fields: Vec<Field>,
}

/// `flags`: 1 can be refreshed, 2 is cleared on update, 4 is an order book.
#[must_use]
pub fn table(name: &str, flags: i32) -> Table {
    Table {
        name: name.to_string(),
        flags,
        params: Vec::new(),
        fields: Vec::new(),
    }
}

impl Table {
    #[must_use]
    pub fn param(mut self, field: Field) -> Self {
        self.params.push(field);
        self
    }

    #[must_use]
    pub fn field(mut self, field: Field) -> Self {
        self.fields.push(field);
        self
    }

    /// A row with all fields. Those that are not in `values` are null.
    #[must_use]
    pub fn full(&self, values: &[(&str, &str)]) -> Row {
        let value_of = |field: &Field| {
            let value = values.iter().find(|(name, _)| *name == field.name);
            field.pad(value.map_or("", |(_, value)| *value))
        };
        Row::all(&self.fields.iter().map(value_of).collect::<String>())
    }

    /// A row with only the fields in `values`. Names that the table does not have are left
    /// out.
    #[must_use]
    pub fn some(&self, values: &[(&str, &str)]) -> Row {
        let mut numbers = Vec::new();
        let mut data = String::new();
        for (name, value) in values {
            for (number, field) in (0..).zip(&self.fields) {
                if field.name == *name {
                    numbers.push(number);
                    data.push_str(&field.pad(value));
                }
            }
        }
        Row::some(&numbers, &data)
    }

    fn encode(&self, out: &mut Vec<u8>) {
        entry(out, &self.name);
        int32(out, 0);
        int32(out, self.flags);
        self.encode_params(out);
        size(out, self.fields.len());
        for field in &self.fields {
            field.encode(out);
        }
    }

    fn encode_params(&self, out: &mut Vec<u8>) {
        size(out, self.params.len());
        for param in &self.params {
            param.encode(out);
            string(out, b"");
        }
    }
}

/// The reply that describes `tables`.
#[must_use]
pub fn structure(tables: &[Table]) -> Vec<u8> {
    structure_with(tables, &[])
}

/// The reply that describes `tables` and `transactions`. Only the name and the parameters of a
/// transaction count.
#[must_use]
pub fn structure_with(tables: &[Table], transactions: &[Table]) -> Vec<u8> {
    let mut out = Vec::new();
    entry(&mut out, "EXAMPLE");
    string(&mut out, b"1");
    // One enumeration with one value.
    int32(&mut out, 1);
    entry(&mut out, "TExample");
    int32(&mut out, 1);
    int32(&mut out, 0);
    int32(&mut out, 1);
    entry(&mut out, "A");
    size(&mut out, tables.len());
    for table in tables {
        table.encode(&mut out);
    }
    size(&mut out, transactions.len());
    for transaction in transactions {
        entry(&mut out, &transaction.name);
        int32(&mut out, 0);
        transaction.encode_params(&mut out);
    }
    out
}

#[derive(Debug, Clone)]
pub struct Row {
    numbers: Vec<u8>,
    data: Vec<u8>,
}

impl Row {
    /// All fields of the table, already padded.
    #[must_use]
    pub fn all(data: &str) -> Self {
        Self::some(&[], data)
    }

    /// The fields with these numbers, already padded.
    #[must_use]
    pub fn some(numbers: &[u8], data: &str) -> Self {
        Self {
            numbers: numbers.to_vec(),
            data: single_bytes(data),
        }
    }

    /// The row that says that a table is empty now.
    #[must_use]
    pub fn empty() -> Self {
        Self::some(&[], "")
    }
}

/// One byte per character, as the server sends text.
fn single_bytes(text: &str) -> Vec<u8> {
    let byte = |c| u8::try_from(u32::from(c)).unwrap_or(b'?');
    text.chars().map(byte).collect()
}

/// The number of rows, then the rows.
#[must_use]
pub fn rows(rows: &[Row]) -> Vec<u8> {
    let mut out = Vec::new();
    size(&mut out, rows.len());
    for row in rows {
        out.push(u8::try_from(row.numbers.len()).unwrap_or(u8::MAX));
        size(&mut out, row.data.len());
        out.extend(&row.numbers);
        out.extend(&row.data);
    }
    out
}

/// The reply to opening a table.
#[must_use]
pub fn opened(sent: &[Row]) -> Vec<u8> {
    let mut out = vec![0; 4];
    out.extend(rows(sent));
    out
}

/// The reply to a refresh: rows for every table reference.
#[must_use]
pub fn refreshed(tables: &[(i32, Vec<Row>)]) -> Vec<u8> {
    let mut out = Vec::new();
    size(&mut out, tables.len());
    for (reference, sent) in tables {
        int32(&mut out, *reference);
        out.extend(rows(sent));
    }
    out
}

/// A name with a title and a description in two languages.
fn entry(out: &mut Vec<u8>, name: &str) {
    string(out, name.as_bytes());
    for _ in 0..2 {
        int32(out, 2);
        string(out, b"en:Text");
        string(out, b"ru:\xD2\xE5\xEA\xF1\xF2");
    }
}

pub(crate) fn int32(out: &mut Vec<u8>, value: i32) {
    out.extend(value.to_le_bytes());
}

pub(crate) fn size(out: &mut Vec<u8>, value: usize) {
    int32(out, i32::try_from(value).unwrap_or(i32::MAX));
}

pub(crate) fn string(out: &mut Vec<u8>, text: &[u8]) {
    size(out, text.len());
    out.extend(text);
}
