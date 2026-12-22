//! The atomic steps of the ring and seqlock protocols, free of `unsafe` and of payload access.
//!
//! Every ordering that decides whether a payload copy is safe lives here, so it is
//! justified once.
#![forbid(unsafe_code)]

use std::num::TryFromIntError;

use super::atomics::{fence, AtomicU64, Ordering};

const _: () = assert!(usize::BITS <= u64::BITS, "`widen` must be lossless");

/// Lossless `usize` to `u64`, given the assertion above.
#[inline]
pub(crate) fn widen(value: usize) -> u64 {
    match u64::try_from(value) {
        Ok(wide) => wide,
        // Unreachable: excluded by the compile-time assertion.
        Err(_) => u64::MAX,
    }
}

/// Slot index of `sequence` in a ring whose capacity is `mask + 1`, a power of two.
///
/// The result is at most `mask`. It never fails when `mask` came from a `usize` capacity,
/// and on a 64-bit target the check compiles away.
#[inline]
pub(crate) fn slot_index(sequence: u64, mask: u64) -> Result<usize, TryFromIntError> {
    usize::try_from(sequence & mask)
}

/// Writer: mark the payload as being written, by storing the odd `writing` stamp.
///
/// Must precede the payload write. Only the single writer may call this.
#[inline]
pub(crate) fn stamp_begin_write(stamp: &AtomicU64, writing: u64) {
    // ORDERING: the Release fence below orders this store before the payload write. A
    // reader that copies any new byte and then runs the Acquire fence in
    // `stamp_unchanged` therefore also sees this stamp, or a later one.
    stamp.store(writing, Ordering::Relaxed);
    fence(Ordering::Release);
}

/// Writer: mark the payload as complete, by storing the even `ready` stamp.
#[inline]
pub(crate) fn stamp_end_write(stamp: &AtomicU64, ready: u64) {
    fence(Ordering::Release);
    // Release pairs with the reader's Acquire load of the stamp: a reader that sees
    // `ready` sees the whole payload.
    stamp.store(ready, Ordering::Release);
}

/// Reader: whether the stamp is still `seen` after the payload copy, which means that no
/// write overlapped the copy.
#[inline]
pub(crate) fn stamp_unchanged(stamp: &AtomicU64, seen: u64) -> bool {
    fence(Ordering::Acquire);
    // ORDERING: the Acquire fence above orders the payload copy before this load, and
    // pairs with the Release fence in `stamp_begin_write`.
    stamp.load(Ordering::Relaxed) == seen
}

/// Producer: the sequence of the next free slot, or `None` if the ring is full.
#[inline]
pub(crate) fn spsc_next_free(tail: &AtomicU64, head: &AtomicU64, mask: u64) -> Option<u64> {
    // ORDERING: only this producer stores `tail`, so it reads its own last write.
    let next = tail.load(Ordering::Relaxed);
    // Acquire pairs with `spsc_release`: the consumer has finished copying every slot
    // below `head`, so the producer may overwrite them.
    let oldest = head.load(Ordering::Acquire);
    (next.wrapping_sub(oldest) <= mask).then_some(next)
}

/// Producer: publish the slot at `sequence`, which must already be written.
#[inline]
pub(crate) fn spsc_publish(tail: &AtomicU64, sequence: u64) {
    tail.store(sequence.wrapping_add(1), Ordering::Release);
}

/// Consumer: the sequence of the oldest unread slot, or `None` if the ring is empty.
#[inline]
pub(crate) fn spsc_next_ready(head: &AtomicU64, tail: &AtomicU64) -> Option<u64> {
    // ORDERING: only this consumer stores `head`, so it reads its own last write.
    let next = head.load(Ordering::Relaxed);
    // Acquire pairs with `spsc_publish`: every slot below `tail` is fully written.
    let end = tail.load(Ordering::Acquire);
    (next < end).then_some(next)
}

/// Consumer: hand the slot at `sequence` back, once it has been copied out.
#[inline]
pub(crate) fn spsc_release(head: &AtomicU64, sequence: u64) {
    head.store(sequence.wrapping_add(1), Ordering::Release);
}
