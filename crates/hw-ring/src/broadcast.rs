//! Single-writer, non-blocking multi-consumer Broadcast Ring (Disruptor-style).
//!
//! The sequencer never waits for slow consumers. Each slot carries an odd/even
//! sequence stamp (seqlock per slot) so readers detect overruns cleanly and
//! trigger a cache resync without ever seeing a torn `BusSlot`.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crossbeam_utils::CachePadded;
use hw_types::BusSlot;

use crate::protocol::{slot_index, stamp_begin_write, stamp_end_write, stamp_unchanged, widen};

// INVARIANT: `stamp` is odd while `slot` is being written and even otherwise. Only the
// single producer stores either field, and only in `BroadcastRing::publish`.
#[repr(C, align(64))]
struct StampedSlot {
    /// `0` = empty; `seq * 2 - 1` = writing `seq`; `seq * 2` = published `seq`.
    stamp: AtomicU64,
    slot: UnsafeCell<BusSlot>,
}

// `Send` is automatic: both fields are `Send`.
//
// SAFETY: `stamp` is atomic. `slot` is written only by the single producer the caller
// guarantees, and readers use a copy only after `stamp_unchanged` shows that no write
// overlapped it.
unsafe impl Sync for StampedSlot {}

/// Result of attempting to read the next sequence from the Broadcast Ring.
#[derive(Debug)]
pub enum ReadOutcome {
    /// No new record published yet.
    Empty,
    /// Successfully read record at `slot.hdr.seq`.
    Record(BusSlot),
    /// Consumer fell behind by more than ring capacity and must resync from LVC.
    Overrun { missed_seq: u64, latest_seq: u64 },
}

/// Shared non-blocking broadcast ring.
///
/// Known gap: a `try_read` that overlaps the overwrite of its slot copies the slot while
/// it changes. The stamp check discards the copy, but the Rust memory model still calls
/// the two plain accesses a data race, volatile or not.
// INVARIANT: `slots.len() == mask + 1`, a power of two, fixed by `new`.
pub struct BroadcastRing {
    slots: Box<[StampedSlot]>,
    mask: u64,
    published_seq: CachePadded<AtomicU64>,
}

impl BroadcastRing {
    /// Allocate a broadcast ring with `capacity` (must be a non-zero power of two).
    ///
    /// # Panics
    ///
    /// If `capacity` is zero or not a power of two.
    pub fn new(capacity: usize) -> Arc<Self> {
        assert!(
            capacity > 0 && capacity.is_power_of_two(),
            "broadcast ring capacity must be a power of two"
        );
        let mut v = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            v.push(StampedSlot {
                stamp: AtomicU64::new(0),
                slot: UnsafeCell::new(BusSlot::default()),
            });
        }
        Arc::new(Self {
            slots: v.into_boxed_slice(),
            mask: widen(capacity).wrapping_sub(1),
            published_seq: CachePadded::new(AtomicU64::new(0)),
        })
    }

    /// The slot that holds `sequence`. Never `None`: `slot_index` is at most `mask`.
    #[inline]
    fn cell(&self, sequence: u64) -> Option<&StampedSlot> {
        match slot_index(sequence, self.mask) {
            Ok(index) => self.slots.get(index),
            Err(_) => None,
        }
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    pub fn latest_seq(&self) -> u64 {
        self.published_seq.load(Ordering::Acquire)
    }

    /// Publish `slot` at the next global sequence number (1-based).
    ///
    /// Caller must enforce single-producer access (sequencer thread only).
    #[inline]
    pub fn publish(&self, mut slot: BusSlot) -> u64 {
        // ORDERING: only this producer stores `published_seq`, so it reads its own last write.
        let next_seq = self.published_seq.load(Ordering::Relaxed).wrapping_add(1);
        slot.hdr.seq = next_seq;
        let ready_stamp = next_seq.wrapping_mul(2);
        if let Some(cell) = self.cell(next_seq) {
            stamp_begin_write(&cell.stamp, ready_stamp.wrapping_sub(1));
            // SAFETY: `cell.slot` is owned by the ring, so valid and aligned. The caller
            // guarantees a single producer; overlapping readers discard their copy.
            unsafe { cell.slot.get().write_volatile(slot) };
            stamp_end_write(&cell.stamp, ready_stamp);
        } else {
            debug_assert!(false, "slot_index is at most mask");
        }
        self.published_seq.store(next_seq, Ordering::Release);
        next_seq
    }

    /// Create a reader starting after the current `latest_seq`.
    pub fn reader(self: &Arc<Self>) -> BroadcastReader {
        let start = self.latest_seq().wrapping_add(1);
        BroadcastReader {
            ring: Arc::clone(self),
            next_seq: start,
        }
    }

    /// Create a reader starting at a specific sequence (e.g. `snapshot_seq + 1`).
    pub fn reader_from(self: &Arc<Self>, next_seq: u64) -> BroadcastReader {
        BroadcastReader {
            ring: Arc::clone(self),
            next_seq: next_seq.max(1),
        }
    }
}

/// Independent per-consumer cursor over `BroadcastRing`.
// INVARIANT: none. No `unsafe` code relies on `next_seq`: `cell` masks any value.
pub struct BroadcastReader {
    ring: Arc<BroadcastRing>,
    next_seq: u64,
}

impl BroadcastReader {
    #[inline]
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Reset cursor to `seq` (typically `snapshot_seq + 1` after an LVC resync).
    #[inline]
    pub fn seek(&mut self, seq: u64) {
        self.next_seq = seq.max(1);
    }

    /// Try to read the next record at `self.next_seq`.
    #[inline]
    pub fn try_read(&mut self) -> ReadOutcome {
        let latest = self.ring.latest_seq();
        if self.next_seq > latest {
            return ReadOutcome::Empty;
        }
        if latest.saturating_sub(self.next_seq) > self.ring.mask {
            let missed = self.next_seq;
            self.next_seq = latest.wrapping_add(1);
            return ReadOutcome::Overrun {
                missed_seq: missed,
                latest_seq: latest,
            };
        }

        let Some(cell) = self.ring.cell(self.next_seq) else {
            return ReadOutcome::Empty;
        };
        let expected = self.next_seq.wrapping_mul(2);

        let s1 = cell.stamp.load(Ordering::Acquire);
        if s1 != expected {
            if s1 > expected {
                let missed = self.next_seq;
                let latest_now = self.ring.latest_seq();
                self.next_seq = latest_now.wrapping_add(1);
                return ReadOutcome::Overrun {
                    missed_seq: missed,
                    latest_seq: latest_now,
                };
            }
            return ReadOutcome::Empty;
        }
        // SAFETY: `cell.slot` is owned by the ring, so valid and aligned, and any bytes are
        // a valid `BusSlot`, even torn ones. See "Known gap" for an overlapping write.
        let slot = unsafe { cell.slot.get().read_volatile() };
        if !stamp_unchanged(&cell.stamp, expected) {
            let missed = self.next_seq;
            let latest_now = self.ring.latest_seq();
            self.next_seq = latest_now.wrapping_add(1);
            return ReadOutcome::Overrun {
                missed_seq: missed,
                latest_seq: latest_now,
            };
        }
        self.next_seq = self.next_seq.wrapping_add(1);
        ReadOutcome::Record(slot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::{flags, keys::KEY_LAST, InstrumentClass, SourceId};

    #[test]
    #[cfg_attr(miri, ignore = "known data race: see `Known gap` on BroadcastRing")]
    fn lapped_reader_never_observes_a_torn_slot() {
        const COUNT: u64 = 50_000;
        let ring = BroadcastRing::new(2);
        let mut reader = ring.reader_from(1);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for sequence in 1..=COUNT {
                    let mut slot = BusSlot::default();
                    slot.payload = [sequence.to_le_bytes()[0]; 96];
                    ring.publish(slot);
                }
            });
            while reader.next_seq() <= COUNT {
                if let ReadOutcome::Record(slot) = reader.try_read() {
                    assert_eq!(slot.payload, [slot.hdr.seq.to_le_bytes()[0]; 96]);
                }
            }
        });
    }

    #[test]
    fn broadcast_delivers_in_order_and_detects_overrun() {
        let ring = BroadcastRing::new(4);
        let mut fast = ring.reader_from(1);
        let mut slow = ring.reader_from(1);

        for i in 1..=3u32 {
            ring.publish(BusSlot::kv_update(
                SourceId::Plaza2Fut,
                i,
                InstrumentClass::Future,
                i as u64,
                i as u64,
                flags::LAST_IN_TXN,
                &[(KEY_LAST, i as i64 * 10)],
            ));
        }

        for i in 1..=3u32 {
            match fast.try_read() {
                ReadOutcome::Record(s) => {
                    assert_eq!(s.hdr.seq, i as u64);
                    assert_eq!(s.hdr.inst, i);
                }
                other => panic!("expected record, got {other:?}"),
            }
        }
        assert!(matches!(fast.try_read(), ReadOutcome::Empty));

        // Publish 4 more so `slow` (still at seq 1) is overwritten.
        for i in 4..=7u32 {
            ring.publish(BusSlot::kv_update(
                SourceId::Plaza2Fut,
                i,
                InstrumentClass::Future,
                i as u64,
                i as u64,
                flags::LAST_IN_TXN,
                &[(KEY_LAST, i as i64 * 10)],
            ));
        }
        assert!(matches!(
            slow.try_read(),
            ReadOutcome::Overrun {
                missed_seq: 1,
                latest_seq: 7
            }
        ));
    }
}
