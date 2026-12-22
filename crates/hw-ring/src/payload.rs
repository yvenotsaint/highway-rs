//! A value that threads may copy in and out at the same time without a data race.

use std::cell::UnsafeCell;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};

use bytemuck::{bytes_of, bytes_of_mut, pod_read_unaligned, Pod};

/// Bytes per atomic word.
const WORD: usize = size_of::<AtomicU64>();

/// A `T` that is only ever accessed as relaxed atomic words.
///
/// A `load` that overlaps a `store` returns a mix of old and new words, never undefined
/// behaviour: `Pod` means that every bit pattern is a valid `T`. The owner pairs it with a
/// stamp to discard such copies (see `protocol`).
///
/// The size of `T` must be a multiple of 8 bytes, checked at compile time.
// INVARIANT: the cell is 8-byte aligned, holds `WORDS` whole words without padding, and
// is accessed only through `words`.
#[repr(C, align(8))]
pub(crate) struct Payload<T>(UnsafeCell<T>);

// SAFETY: every access after construction is atomic, through `words`. `T: Send` because
// `load` hands out copies on other threads.
unsafe impl<T: Pod + Send> Sync for Payload<T> {}

impl<T> Payload<T> {
    pub(crate) const fn new(value: T) -> Self {
        Self(UnsafeCell::new(value))
    }
}

impl<T: Pod> Payload<T> {
    const WORDS: usize = {
        assert!(
            size_of::<T>() % WORD == 0,
            "payload size must be a multiple of 8 bytes"
        );
        size_of::<T>() / WORD
    };

    #[inline]
    fn words(&self) -> &[AtomicU64] {
        // SAFETY: the pointer is valid for `WORDS * 8 == size_of::<T>()` bytes and 8-byte
        // aligned by `repr(align(8))`. `T: Pod` has no padding, so every word is
        // initialized. `UnsafeCell` allows the writes, and all other accesses are atomic.
        unsafe { slice::from_raw_parts(self.0.get().cast::<AtomicU64>(), Self::WORDS) }
    }

    #[inline]
    pub(crate) fn store(&self, value: &T) {
        for (word, bytes) in self.words().iter().zip(bytes_of(value).chunks_exact(WORD)) {
            // ORDERING: the stamp around the payload orders it, see `protocol`.
            word.store(pod_read_unaligned(bytes), Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn load(&self) -> T {
        let mut value = T::zeroed();
        for (word, bytes) in self
            .words()
            .iter()
            .zip(bytes_of_mut(&mut value).chunks_exact_mut(WORD))
        {
            // ORDERING: as in `store`.
            bytes.copy_from_slice(bytes_of(&word.load(Ordering::Relaxed)));
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Even two overlapping writers, which break the callers' contract, are not undefined
    /// behaviour: each word still comes from one of the stores.
    #[test]
    fn overlapping_writers_and_a_reader_only_mix_whole_words() {
        const ROUNDS: usize = if cfg!(miri) { 20 } else { 10_000 };
        let payload = Payload::new([0u64; 3]);
        std::thread::scope(|scope| {
            for value in [u64::MAX, 0x0123_4567_89ab_cdef] {
                let payload = &payload;
                scope.spawn(move || {
                    for _ in 0..ROUNDS {
                        payload.store(&[value; 3]);
                    }
                });
            }
            for _ in 0..ROUNDS {
                for word in payload.load() {
                    assert!([0, u64::MAX, 0x0123_4567_89ab_cdef].contains(&word));
                }
            }
        });
    }

    #[test]
    fn four_byte_aligned_payload_round_trips() {
        let payload = Payload::new([1u32, 2]);
        assert_eq!(payload.load(), [1, 2]);
        payload.store(&[3, 4]);
        assert_eq!(payload.load(), [3, 4]);
    }
}
