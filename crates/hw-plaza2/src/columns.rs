//! Finding the columns of a table by name in the scheme that the library reports.

use hw_cgate::{DateTime, Decimal, Field, Kind, Row, Scheme, Table};
use thiserror::Error;

/// Why a stream cannot be used with the scheme it has.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SchemeError {
    #[error("the scheme has no table {0}")]
    NoTable(&'static str),
    #[error("the table {table} has no field {field}")]
    NoField {
        table: &'static str,
        field: &'static str,
    },
    #[error("the field {table}.{field} has the type {found}, not {wanted}")]
    WrongType {
        table: &'static str,
        field: &'static str,
        found: String,
        wanted: &'static str,
    },
}

/// An integer column of any width, signed or not.
#[derive(Debug, Clone)]
pub struct IntColumn(Field);
/// A decimal column of any precision.
#[derive(Debug, Clone)]
pub struct DecimalColumn(Field);
#[derive(Debug, Clone)]
pub struct TextColumn(Field);
#[derive(Debug, Clone)]
pub struct TimeColumn(Field);

impl IntColumn {
    #[must_use]
    pub fn get(&self, row: &Row<'_>) -> Option<i64> {
        row.integer(&self.0)
    }
}

impl DecimalColumn {
    #[must_use]
    pub fn get(&self, row: &Row<'_>) -> Option<Decimal> {
        row.decimal(&self.0)
    }
}

impl TextColumn {
    #[must_use]
    pub fn get<'a>(&self, row: &Row<'a>) -> Option<&'a str> {
        row.text(&self.0)
    }

    /// The text for people, which can have Russian letters.
    #[must_use]
    pub fn label(&self, row: &Row<'_>) -> Option<String> {
        row.label(&self.0)
    }
}

impl TimeColumn {
    #[must_use]
    pub fn get(&self, row: &Row<'_>) -> Option<DateTime> {
        row.time(&self.0)
    }
}

/// Looks up the columns of one table.
#[derive(Debug, Clone, Copy)]
pub struct Binder<'a> {
    name: &'static str,
    index: usize,
    table: &'a Table,
}

impl<'a> Binder<'a> {
    /// # Errors
    ///
    /// If the scheme has no table `name`.
    pub fn new(scheme: &'a Scheme, name: &'static str) -> Result<Self, SchemeError> {
        let (index, table) = scheme.table(name).ok_or(SchemeError::NoTable(name))?;
        Ok(Self { name, index, table })
    }

    /// Position of the table in the scheme.
    #[must_use]
    pub fn index(&self) -> usize {
        self.index
    }

    fn field(
        &self,
        field: &'static str,
        wanted: &'static str,
        fits: fn(Kind) -> bool,
    ) -> Result<Field, SchemeError> {
        let table = self.name;
        let found = self.table.field(field);
        let found = found.ok_or(SchemeError::NoField { table, field })?;
        if found.kind().is_some_and(fits) {
            return Ok(found.clone());
        }
        Err(SchemeError::WrongType {
            table,
            field,
            found: found.type_code.clone(),
            wanted,
        })
    }

    /// # Errors
    ///
    /// If there is no such field, or it is not an integer.
    pub fn int(&self, name: &'static str) -> Result<IntColumn, SchemeError> {
        let fits = |kind| matches!(kind, Kind::Signed | Kind::Unsigned);
        self.field(name, "an integer", fits).map(IntColumn)
    }

    /// An integer column that not every version of the scheme has.
    ///
    /// # Errors
    ///
    /// If there is such a field, but it is not an integer.
    pub fn int_if_present(&self, name: &'static str) -> Result<Option<IntColumn>, SchemeError> {
        let is_there = self.table.field(name).is_some();
        is_there.then(|| self.int(name)).transpose()
    }

    /// # Errors
    ///
    /// If there is no such field, or it is not a decimal.
    pub fn decimal(&self, name: &'static str) -> Result<DecimalColumn, SchemeError> {
        let field = self.field(name, "a decimal", |kind| kind == Kind::Decimal);
        field.map(DecimalColumn)
    }

    /// A column that not every version of the scheme has.
    ///
    /// # Errors
    ///
    /// If there is such a field, but it is not a decimal.
    pub fn decimal_if_present(
        &self,
        name: &'static str,
    ) -> Result<Option<DecimalColumn>, SchemeError> {
        let is_there = self.table.field(name).is_some();
        is_there.then(|| self.decimal(name)).transpose()
    }

    /// # Errors
    ///
    /// If there is no such field, or it is not a text.
    pub fn text(&self, name: &'static str) -> Result<TextColumn, SchemeError> {
        let field = self.field(name, "a text", |kind| kind == Kind::Text);
        field.map(TextColumn)
    }

    /// A text column that not every version of the scheme has.
    ///
    /// # Errors
    ///
    /// If there is such a field, but it is not a text.
    pub fn text_if_present(&self, name: &'static str) -> Result<Option<TextColumn>, SchemeError> {
        let is_there = self.table.field(name).is_some();
        is_there.then(|| self.text(name)).transpose()
    }

    /// # Errors
    ///
    /// If there is no such field, or it is not a time.
    pub fn time(&self, name: &'static str) -> Result<TimeColumn, SchemeError> {
        let field = self.field(name, "a time", |kind| kind == Kind::Time);
        field.map(TimeColumn)
    }
}
