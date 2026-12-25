//! The tables and fields of a stream, as the library reports them.

/// The scheme of one stream. A row names its table by the position in `tables`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Scheme {
    pub tables: Vec<Table>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub name: String,
    /// Bytes of one row.
    pub size: usize,
    pub fields: Vec<Field>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    /// The library's type code, such as `i8`, `d16.5` or `c25`.
    pub type_code: String,
    /// Position in the table, which is also its position among the NULL marks of a row.
    pub index: usize,
    pub offset: usize,
    pub size: usize,
}

/// What a type code stands for, apart from its width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Signed,
    Unsigned,
    Decimal,
    Text,
    Time,
}

/// A date and time as sent: exchange time, no time zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DateTime {
    pub year: u16,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub millisecond: u16,
}

/// Bytes of a `t` field.
pub(crate) const TIME_SIZE: usize = 10;

impl Scheme {
    /// The position and description of the table `name`.
    #[must_use]
    pub fn table(&self, name: &str) -> Option<(usize, &Table)> {
        let mut tables = self.tables.iter().enumerate();
        tables.find(|(_, table)| table.name == name)
    }
}

impl Table {
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|field| field.name == name)
    }
}

impl Field {
    /// `None` for a type this crate cannot read, or one whose size does not fit its code.
    #[must_use]
    pub fn kind(&self) -> Option<Kind> {
        let mut chars = self.type_code.chars();
        let letter = chars.next()?;
        let rest = chars.as_str();
        let is_int = matches!((rest, self.size), ("1", 1) | ("2", 2) | ("4", 4) | ("8", 8));
        match letter {
            'i' if is_int => Some(Kind::Signed),
            'u' if is_int => Some(Kind::Unsigned),
            'd' if rest.contains('.') && self.size > 0 => Some(Kind::Decimal),
            'c' if rest.parse::<usize>().is_ok() && self.size > 0 => Some(Kind::Text),
            't' if rest.is_empty() && self.size == TIME_SIZE => Some(Kind::Time),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(type_code: &str, size: usize) -> Option<Kind> {
        let field = Field {
            name: "f".into(),
            type_code: type_code.into(),
            index: 0,
            offset: 0,
            size,
        };
        field.kind()
    }

    #[test]
    fn type_codes_are_recognised() {
        assert_eq!(kind("i1", 1), Some(Kind::Signed));
        assert_eq!(kind("i8", 8), Some(Kind::Signed));
        assert_eq!(kind("u8", 8), Some(Kind::Unsigned));
        assert_eq!(kind("d16.5", 11), Some(Kind::Decimal));
        assert_eq!(kind("c25", 26), Some(Kind::Text));
        assert_eq!(kind("t", 10), Some(Kind::Time));
    }

    #[test]
    fn unknown_types_and_wrong_sizes_are_not() {
        for (code, size) in [
            ("", 4),
            ("i4", 8),
            ("i3", 3),
            ("d16", 9),
            ("c", 1),
            ("c25", 0),
            ("t", 8),
            ("z9", 9),
            ("\u{e9}4", 4),
        ] {
            assert_eq!(kind(code, size), None, "{code} {size}");
        }
    }

    #[test]
    fn tables_and_fields_are_found_by_name() {
        let scheme = Scheme {
            tables: ["a", "b"]
                .map(|name| Table {
                    name: name.into(),
                    size: 0,
                    fields: Vec::new(),
                })
                .into(),
        };
        assert_eq!(scheme.table("b").map(|(index, _)| index), Some(1));
        assert!(scheme.table("c").is_none());
        assert!(scheme.tables[0].field("x").is_none());
    }
}
