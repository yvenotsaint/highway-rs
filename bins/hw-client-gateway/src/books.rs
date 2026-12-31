//! Which order books are complete. The feed writes an update of a book in parts, and a book that
//! is read in between is wrong.

use std::time::{Duration, Instant};

use hw_types::{flags, Hdr, InstrumentId};

/// Not every adapter marks the last part. An update counts as complete this long after its
/// first part, so such an adapter is waited for only once.
const PATIENCE: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, Default)]
struct LastPart {
    seq: u64,
    /// When the first part of the update came, until its last part comes.
    open_since: Option<Instant>,
}

pub(crate) struct Books {
    /// The last record of each book, by instrument.
    last: Vec<LastPart>,
    /// Everything up to this record has been seen.
    seen: u64,
}

fn index(inst: InstrumentId) -> usize {
    usize::try_from(inst).unwrap_or(usize::MAX)
}

impl Books {
    /// Begin behind the record `seen`.
    pub(crate) fn new(instruments: usize, seen: u64) -> Self {
        Self {
            last: vec![LastPart::default(); instruments],
            seen,
        }
    }

    /// Every record has to be shown to this, in order.
    pub(crate) fn see(&mut self, hdr: &Hdr, is_book: bool, now: Instant) {
        self.seen = hdr.seq;
        if !is_book {
            return;
        }
        if let Some(last) = self.last.get_mut(index(hdr.inst)) {
            let ends_update = hdr.flags & flags::LAST_IN_TXN != 0;
            *last = LastPart {
                seq: hdr.seq,
                open_since: (!ends_update).then(|| last.open_since.unwrap_or(now)),
            };
        }
    }

    /// Records up to `seen` were missed.
    pub(crate) fn skip_to(&mut self, seen: u64) {
        self.seen = seen;
        self.last.fill(LastPart::default());
    }

    /// Whether a book whose last change was the record `seq` has all parts of its update. A
    /// book from before the first record counts as complete, because nothing is known of it.
    pub(crate) fn is_complete(&self, inst: InstrumentId, seq: u64, now: Instant) -> bool {
        let last = self.last.get(index(inst)).copied().unwrap_or_default();
        let waited = last.open_since;
        let waited = waited.map(|since| now.saturating_duration_since(since));
        if waited.is_some_and(|waited| waited >= PATIENCE) {
            true
        } else if last.seq == seq {
            waited.is_none()
        } else {
            last.seq == 0 && seq <= self.seen
        }
    }
}
