//! Messages of a listener, copied out of the library's buffers.

use std::ops::Range;
use std::rc::Rc;

use crate::row::{Decimals, Row};
use crate::scheme::Scheme;

/// Chosen by the caller of [`Connection::listen`](crate::Connection::listen), to tell the
/// listeners of a connection apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ListenerId(pub usize);

/// One message of a listener.
#[derive(Debug)]
pub enum Event<'a> {
    /// The stream is open and has this scheme.
    Open(Rc<Scheme>),
    /// The stream is closed. The number is the library's reason.
    Close(u32),
    Begin,
    Commit,
    Rollback,
    Row(Row<'a>),
    /// The snapshot is complete; what follows is live.
    Online,
    /// The numbering of the stream. If it changes, all rows held so far are void, unless
    /// `keep_rows` is set.
    LifeNumber {
        number: u32,
        keep_rows: bool,
    },
    /// Rows of the table at this position in the scheme with a revision below `revision` no
    /// longer exist. `i64::MAX` means all rows.
    ClearDeleted {
        table: usize,
        revision: i64,
    },
    /// Where to resume this stream after it is closed.
    ReplicationState(&'a str),
    /// A message that could not be read. The stream can no longer be trusted.
    Fault(&'a str),
}

/// An event whose bytes lie in [`Queue::bytes`].
#[derive(Debug)]
pub(crate) enum Stored {
    Open(Rc<Scheme>),
    Close(u32),
    Begin,
    Commit,
    Rollback,
    Row {
        scheme: Rc<Scheme>,
        table: usize,
        revision: i64,
        nulls: Range<usize>,
        body: Range<usize>,
    },
    Online,
    LifeNumber {
        number: u32,
        keep_rows: bool,
    },
    ClearDeleted {
        table: usize,
        revision: i64,
    },
    ReplicationState(String),
    Fault(String),
}

/// What the callback has copied since the last drain.
#[derive(Debug, Default)]
pub(crate) struct Queue {
    events: Vec<(ListenerId, Stored)>,
    bytes: Vec<u8>,
}

impl Queue {
    pub(crate) fn push(&mut self, listener: ListenerId, event: Stored) {
        self.events.push((listener, event));
    }

    /// Copy `bytes` and return where they are.
    pub(crate) fn store(&mut self, bytes: &[u8]) -> Range<usize> {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(bytes);
        start..self.bytes.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        self.events.clear();
        self.bytes.clear();
    }

    pub(crate) fn for_each<'a>(
        &'a self,
        decimals: &'a dyn Decimals,
        mut handle: impl FnMut(ListenerId, Event<'a>),
    ) {
        for (listener, stored) in &self.events {
            handle(*listener, self.view(stored, decimals));
        }
    }

    fn view<'a>(&'a self, stored: &'a Stored, decimals: &'a dyn Decimals) -> Event<'a> {
        match stored {
            Stored::Open(scheme) => Event::Open(Rc::clone(scheme)),
            Stored::Close(reason) => Event::Close(*reason),
            Stored::Begin => Event::Begin,
            Stored::Commit => Event::Commit,
            Stored::Rollback => Event::Rollback,
            Stored::Online => Event::Online,
            &Stored::LifeNumber { number, keep_rows } => Event::LifeNumber { number, keep_rows },
            &Stored::ClearDeleted { table, revision } => Event::ClearDeleted { table, revision },
            Stored::ReplicationState(state) => Event::ReplicationState(state),
            Stored::Fault(reason) => Event::Fault(reason),
            Stored::Row {
                scheme,
                table,
                revision,
                nulls,
                body,
            } => {
                let nulls = self.bytes.get(nulls.clone()).unwrap_or_default();
                let body = self.bytes.get(body.clone()).unwrap_or_default();
                Row::new(scheme, *table, *revision, nulls, body, decimals)
                    .map_or(Event::Fault("a row of an unknown table"), Event::Row)
            }
        }
    }
}
