//! Which order books are whole. The feed writes an update of a book in parts, and a book that is
//! read in between is wrong.
//!
//! The feed notes it here for all client threads, so that one that starts or that has missed
//! records knows as much as the others.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use hw_types::InstrumentId;

/// Not every adapter marks the last part. An update counts as complete if the hub has been
/// heard this long after its first part, so such an adapter is waited for only once.
const PATIENCE: Duration = Duration::from_millis(500);

/// Of `Update::open_since`: no update is open, or the rest of it will never come.
const NOT_OPEN: u64 = 0;
const CUT: u64 = u64::MAX;

/// The updates of one book.
#[derive(Default)]
struct Update {
    /// The record that ended the last one.
    ended: AtomicU64,
    /// When the first part of the current one came, as `Books::heard` counts.
    open_since: AtomicU64,
    /// The number at the hub of the last change in the last whole book from there.
    whole_from: AtomicU64,
}

/// Only the feed changes it.
pub(crate) struct Books {
    /// By instrument.
    updates: Box<[Update]>,
    start: Instant,
    /// When the hub was last heard, in milliseconds from a while before `start`.
    heard: AtomicU64,
}

fn index(inst: InstrumentId) -> usize {
    usize::try_from(inst).unwrap_or(usize::MAX)
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl Books {
    pub(crate) fn new(instruments: usize) -> Self {
        let updates = (0..instruments).map(|_| Update::default());
        Self {
            updates: updates.collect(),
            start: Instant::now(),
            heard: AtomicU64::new(1),
        }
    }

    /// The hub sent something, so what it sent before has arrived.
    pub(crate) fn hear(&self, now: Instant) {
        let since = millis(now.saturating_duration_since(self.start));
        self.heard.store(since.saturating_add(1), Ordering::Release);
    }

    /// The hub has sent a whole book, with everything up to its record `seq`.
    pub(crate) fn replaced(&self, inst: InstrumentId, seq: u64) {
        if let Some(update) = self.updates.get(index(inst)) {
            update.whole_from.store(seq, Ordering::Release);
        }
    }

    /// Whether the last whole book has the part `seq` of the hub already. After a loss, the hub
    /// sends its newest book and behind it older parts that were still on their way.
    pub(crate) fn is_old(&self, inst: InstrumentId, seq: u64) -> bool {
        let update = self.updates.get(index(inst));
        update.is_some_and(|update| seq <= update.whole_from.load(Ordering::Acquire))
    }

    /// A part of an update is about to be written.
    pub(crate) fn begin(&self, inst: InstrumentId) {
        if let Some(update) = self.updates.get(index(inst)) {
            if update.open_since.load(Ordering::Acquire) == NOT_OPEN {
                let now = self.heard.load(Ordering::Acquire);
                update.open_since.store(now, Ordering::Release);
            }
        }
    }

    /// The last part of an update has been written as the record `seq`.
    pub(crate) fn end(&self, inst: InstrumentId, seq: u64) {
        if let Some(update) = self.updates.get(index(inst)) {
            update.ended.store(seq, Ordering::Release);
            update.open_since.store(NOT_OPEN, Ordering::Release);
        }
    }

    /// The hub is gone. What is open stays so until the hub sends the book again.
    pub(crate) fn cut(&self) {
        for update in &self.updates {
            if update.open_since.load(Ordering::Acquire) != NOT_OPEN {
                update.open_since.store(CUT, Ordering::Release);
            }
        }
    }

    /// Whether a book whose last change was the record `seq` has all parts of its update. It
    /// must have been read before this is asked.
    pub(crate) fn is_whole(&self, inst: InstrumentId, seq: u64) -> bool {
        let Some(update) = self.updates.get(index(inst)) else {
            return false;
        };
        if update.ended.load(Ordering::Acquire) == seq {
            return true;
        }
        let since = update.open_since.load(Ordering::Acquire);
        let waited = self.heard.load(Ordering::Acquire).saturating_sub(since);
        since != NOT_OPEN && waited >= millis(PATIENCE)
    }
}
