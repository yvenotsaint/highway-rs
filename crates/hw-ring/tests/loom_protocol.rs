//! Loom models of the ring protocols. They compile the crate's own `src/protocol.rs`
//! against loom's atomics, so the orderings under test are the ones that ship.
//!
//! Run with `scripts/verify-hw-ring.sh`. An ordinary `cargo test` builds this file empty.
#![cfg(loom)]

mod atomics {
    pub(crate) use loom::sync::atomic::{fence, AtomicU64, Ordering};
}
#[path = "../src/protocol.rs"]
mod protocol;

use atomics::{AtomicU64, Ordering};
use loom::cell::UnsafeCell;
use loom::sync::Arc;
use loom::thread;
use protocol::{
    slot_index, spsc_next_free, spsc_next_ready, spsc_publish, spsc_release, stamp_begin_write,
    stamp_end_write, stamp_unchanged, widen,
};

/// `RingView` with plain cells for slots. Loom fails the model if the producer and the
/// consumer ever touch the same cell without a happens-before edge between them.
struct Spsc {
    head: AtomicU64,
    tail: AtomicU64,
    slots: Vec<UnsafeCell<u64>>,
}

// SAFETY: the models use one producer and one consumer; loom checks the cell accesses.
unsafe impl Sync for Spsc {}

impl Spsc {
    fn new(capacity: usize) -> Self {
        Self {
            head: AtomicU64::new(0),
            tail: AtomicU64::new(0),
            slots: (0..capacity).map(|_| UnsafeCell::new(u64::MAX)).collect(),
        }
    }

    fn mask(&self) -> u64 {
        widen(self.slots.len()) - 1
    }

    fn push(&self, value: u64) -> bool {
        let Some(sequence) = spsc_next_free(&self.tail, &self.head, self.mask()) else {
            return false;
        };
        let index = slot_index(sequence, self.mask()).unwrap();
        // SAFETY: the pointer is valid; loom checks that the access is exclusive.
        self.slots[index].with_mut(|slot| unsafe { *slot = value });
        spsc_publish(&self.tail, sequence);
        true
    }

    fn pop(&self) -> Option<u64> {
        let sequence = spsc_next_ready(&self.head, &self.tail)?;
        let index = slot_index(sequence, self.mask()).unwrap();
        // SAFETY: the pointer is valid; loom checks that no write overlaps.
        let value = self.slots[index].with(|slot| unsafe { *slot });
        spsc_release(&self.head, sequence);
        Some(value)
    }
}

fn check_spsc(capacity: usize, count: u64) {
    loom::model(move || {
        let ring = Arc::new(Spsc::new(capacity));
        let producer = Arc::clone(&ring);
        let handle = thread::spawn(move || {
            for value in 0..count {
                while !producer.push(value) {
                    thread::yield_now();
                }
            }
        });
        for expected in 0..count {
            let value = loop {
                match ring.pop() {
                    Some(value) => break value,
                    None => thread::yield_now(),
                }
            };
            assert_eq!(value, expected);
        }
        handle.join().unwrap();
        assert_eq!(ring.pop(), None);
    });
}

#[test]
fn loom_spsc_reuses_its_only_slot_safely() {
    check_spsc(1, 3);
}

#[test]
fn loom_spsc_wraps_a_two_slot_ring_safely() {
    check_spsc(2, 3);
}

/// `SeqLock` or one broadcast slot, with a two-word payload. The words are atomics: loom
/// would reject the plain racing copy that the real code makes (its "Known gap"), so this
/// model proves the stamps and fences, not that copy.
struct Stamped {
    stamp: AtomicU64,
    words: [AtomicU64; 2],
}

impl Stamped {
    fn new() -> Self {
        Self {
            stamp: AtomicU64::new(0),
            words: [AtomicU64::new(0), AtomicU64::new(0)],
        }
    }

    /// Write number `sequence`, storing `sequence` in both words.
    fn write(&self, sequence: u64) {
        stamp_begin_write(&self.stamp, sequence * 2 - 1);
        for word in &self.words {
            // ORDERING: ordered by the stamps alone, which is what the model checks.
            word.store(sequence, Ordering::Relaxed);
        }
        stamp_end_write(&self.stamp, sequence * 2);
    }

    /// One read attempt: the stamp and both words, if the check accepts the copy.
    fn read(&self) -> Option<(u64, u64, u64)> {
        let seen = self.stamp.load(Ordering::Acquire);
        if seen % 2 != 0 {
            return None;
        }
        // ORDERING: as in `write`.
        let first = self.words[0].load(Ordering::Relaxed);
        // ORDERING: as in `write`.
        let second = self.words[1].load(Ordering::Relaxed);
        stamp_unchanged(&self.stamp, seen).then_some((seen, first, second))
    }
}

#[test]
fn loom_accepted_copy_is_exactly_the_stamped_write() {
    loom::model(|| {
        let slot = Arc::new(Stamped::new());
        let writer = Arc::clone(&slot);
        let handle = thread::spawn(move || {
            writer.write(1);
            writer.write(2);
        });
        // One attempt is enough: a reader without earlier synchronization is the one that
        // may see the most outdated values.
        if let Some((stamp, first, second)) = slot.read() {
            assert_eq!(
                (first, second),
                (stamp / 2, stamp / 2),
                "torn or stale copy"
            );
        }
        handle.join().unwrap();
        assert_eq!(slot.read(), Some((4, 2, 2)));
    });
}
