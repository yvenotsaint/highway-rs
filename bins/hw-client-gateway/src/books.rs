//! Which order books are complete. The feed writes an update of a book in parts, and a book that
//! is read in between is wrong.

use std::time::{Duration, Instant};

use hw_types::{flags, Hdr, InstrumentId};

/// Not every adapter marks the last part. Books without the mark are sent after this time.
const PATIENCE: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, Default)]
struct LastPart {
    seq: u64,
    ends_update: bool,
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
    pub(crate) fn see(&mut self, hdr: &Hdr, is_book: bool) {
        self.seen = hdr.seq;
        if !is_book {
            return;
        }
        if let Some(last) = self.last.get_mut(index(hdr.inst)) {
            *last = LastPart {
                seq: hdr.seq,
                ends_update: hdr.flags & flags::LAST_IN_TXN != 0,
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
    pub(crate) fn is_complete(&self, inst: InstrumentId, seq: u64) -> bool {
        let last = self.last.get(index(inst)).copied().unwrap_or_default();
        if last.seq == seq {
            last.ends_update
        } else {
            last.seq == 0 && seq <= self.seen
        }
    }

    pub(crate) fn waited_enough(since: Instant, now: Instant) -> bool {
        now.saturating_duration_since(since) >= PATIENCE
    }
}
