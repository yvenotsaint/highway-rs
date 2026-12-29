//! The rows of one table, kept as the exchange holds them.

use std::cell::Cell;
use std::collections::BTreeMap;

use hw_cgate::{Row, Scheme};
use log::warn;

use crate::columns::{Binder, IntColumn, SchemeError};

/// The columns of a table that an adapter uses, and what it makes of a row.
pub trait Columns: Sized {
    type Record;
    /// `None` if the row lacks something without which it means nothing.
    fn decode(&self, row: &Row<'_>) -> Option<Self::Record>;
}

/// One row of a transaction: a new state of the row `id`, or its end.
#[derive(Debug, Clone, PartialEq)]
pub struct Write<T> {
    id: i64,
    revision: i64,
    record: Option<T>,
}

impl<T> Write<T> {
    /// The new state of the row, for a table of events that are used once. `None` if the row
    /// has ended.
    #[must_use]
    pub fn into_record(self) -> Option<T> {
        self.record
    }
}

struct Bound<C> {
    index: usize,
    id: IntColumn,
    deleted: IntColumn,
    columns: C,
}

/// The rows of one table, by the number the exchange gives each row.
///
/// Every change is reported to the caller as `(id, record, is_new)`: first the old record, if
/// there was one, then the new one. So indexes can follow.
pub struct Replica<C: Columns> {
    name: &'static str,
    bind: fn(&Binder<'_>) -> Result<C, SchemeError>,
    bound: Option<Bound<C>>,
    rows: BTreeMap<i64, (i64, C::Record)>,
    /// Whether a row could not be read since the last [`Replica::reset`].
    has_unread_rows: Cell<bool>,
}

impl<C: Columns> Replica<C> {
    #[must_use]
    pub fn new(name: &'static str, bind: fn(&Binder<'_>) -> Result<C, SchemeError>) -> Self {
        Self {
            name,
            bind,
            bound: None,
            rows: BTreeMap::new(),
            has_unread_rows: Cell::new(false),
        }
    }

    /// Find the table in `scheme`. The rows stay.
    ///
    /// # Errors
    ///
    /// If the table or one of the columns is missing or has another type.
    pub fn bind(&mut self, scheme: &Scheme) -> Result<(), SchemeError> {
        self.bound = None;
        let binder = Binder::new(scheme, self.name)?;
        self.bound = Some(Bound {
            index: binder.index(),
            id: binder.int("replID")?,
            deleted: binder.int("replAct")?,
            columns: (self.bind)(&binder)?,
        });
        Ok(())
    }

    /// Whether the last [`Replica::bind`] worked. If not, no rows says nothing about the
    /// exchange.
    #[must_use]
    pub fn is_bound(&self) -> bool {
        self.bound.is_some()
    }

    /// Whether the rows are all that the exchange has sent, so that what is not among them is
    /// not there. After an unreadable row this needs a new load.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.is_bound() && !self.has_unread_rows.get()
    }

    /// `None` if the row is of another table.
    #[must_use]
    pub fn decode(&self, row: &Row<'_>) -> Option<Write<C::Record>> {
        let bound = self.bound.as_ref()?;
        if bound.index != row.table_index() {
            return None;
        }
        let Some(id) = bound.id.get(row) else {
            warn!("{}: a row without a number is ignored", self.name);
            self.has_unread_rows.set(true);
            return None;
        };
        let record = if bound.deleted.get(row).is_some_and(|act| act != 0) {
            None
        } else {
            let record = bound.columns.decode(row);
            if record.is_none() {
                warn!("{}: the row {id} is incomplete and left out", self.name);
                self.has_unread_rows.set(true);
            }
            record
        };
        Some(Write {
            id,
            revision: row.revision(),
            record,
        })
    }

    pub fn write(&mut self, write: Write<C::Record>, mut on: impl FnMut(i64, &C::Record, bool)) {
        let id = write.id;
        if let Some((_, old)) = self.rows.remove(&id) {
            on(id, &old, false);
        }
        if let Some(record) = write.record {
            on(id, &record, true);
            self.rows.insert(id, (write.revision, record));
        }
    }

    /// Remove the rows with a revision below `revision`, if `table` is this table.
    pub fn clear(
        &mut self,
        table: usize,
        revision: i64,
        mut on: impl FnMut(i64, &C::Record, bool),
    ) {
        if self.bound.as_ref().is_none_or(|bound| bound.index != table) {
            return;
        }
        self.rows.retain(|id, (row_revision, record)| {
            let stays = *row_revision >= revision && revision != i64::MAX;
            if !stays {
                on(*id, record, false);
            }
            stays
        });
    }

    /// Remove all rows.
    pub fn reset(&mut self, mut on: impl FnMut(i64, &C::Record, bool)) {
        self.has_unread_rows.set(false);
        for (id, (_, record)) in std::mem::take(&mut self.rows) {
            on(id, &record, false);
        }
    }

    #[must_use]
    pub fn get(&self, id: i64) -> Option<&C::Record> {
        self.rows.get(&id).map(|(_, record)| record)
    }

    /// The record of the row `id` and its revision.
    #[must_use]
    pub fn get_with_revision(&self, id: i64) -> Option<(i64, &C::Record)> {
        self.rows
            .get(&id)
            .map(|(revision, record)| (*revision, record))
    }
}
