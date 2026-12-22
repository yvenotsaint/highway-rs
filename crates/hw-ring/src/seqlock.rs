//! Single-writer, lock-free multi-reader `SeqLock<T>`.

use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::protocol::{stamp_begin_write, stamp_end_write, stamp_unchanged};

/// Cache-line-aligned seqlock protecting a `Copy` payload `T`.
///
/// Safety contract: **only one writer thread** may call `write` / `write_with`.
/// Any number of reader threads may call `read` concurrently without blocking the writer.
///
/// Known gap: a `read` that overlaps a `write` copies `data` while it changes. The version
/// check discards the copy, but the Rust memory model still calls the two plain accesses
/// a data race, volatile or not. Closing it needs atomic word copies and a `T` without
/// padding.
// INVARIANT: `version` is odd while `data` is being written and even otherwise. Only the
// single writer stores either field, and only through `write` and `write_with`.
#[repr(C, align(64))]
pub struct SeqLock<T: Copy> {
    version: AtomicU64,
    data: UnsafeCell<T>,
}

// `Send` is automatic: both fields are `Send` when `T` is.
//
// SAFETY: `version` is atomic. `data` is written only by the single writer the caller
// guarantees, and readers use a copy only after `stamp_unchanged` shows that no write
// overlapped it. `T: Send` because `read` hands out copies on other threads.
unsafe impl<T: Copy + Send> Sync for SeqLock<T> {}

impl<T: Copy + Default> Default for SeqLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: Copy> SeqLock<T> {
    pub const fn new(value: T) -> Self {
        Self {
            version: AtomicU64::new(0),
            data: UnsafeCell::new(value),
        }
    }

    /// Current even/odd version counter.
    #[inline]
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Overwrite the value. Caller must guarantee exclusive writer access.
    #[inline]
    pub fn write(&self, value: T) {
        // ORDERING: only this writer stores `version`, so it reads its own last write.
        let v = self.version.load(Ordering::Relaxed);
        stamp_begin_write(&self.version, v.wrapping_add(1));
        // SAFETY: `data` is owned by `self`, so valid and aligned. The caller guarantees
        // a single writer; overlapping readers discard their copy.
        unsafe { self.data.get().write_volatile(value) };
        stamp_end_write(&self.version, v.wrapping_add(2));
    }

    /// Mutate the value in place via closure. Caller must guarantee exclusive writer access.
    #[inline]
    pub fn write_with<F: FnOnce(&mut T)>(&self, f: F) {
        // ORDERING: only this writer stores `version`, so it reads its own last write.
        let v = self.version.load(Ordering::Relaxed);
        stamp_begin_write(&self.version, v.wrapping_add(1));
        // SAFETY: `data` is owned by `self`, so valid, aligned and initialized. The caller
        // guarantees a single writer, so nobody writes it during this read.
        let mut copy = unsafe { self.data.get().read_volatile() };
        f(&mut copy);
        // SAFETY: as in `write`.
        unsafe { self.data.get().write_volatile(copy) };
        stamp_end_write(&self.version, v.wrapping_add(2));
    }

    /// Lock-free optimistic read. Retries until a consistent snapshot is observed.
    #[inline]
    pub fn read(&self) -> T {
        loop {
            let v1 = self.version.load(Ordering::Acquire);
            if v1 & 1 != 0 {
                spin_loop();
                continue;
            }
            // A torn copy may not be a valid `T`, so it stays `MaybeUninit` until checked.
            // SAFETY: `data` is owned by `self`, so valid and aligned, and any bytes are a
            // valid `MaybeUninit<T>`. See "Known gap" for an overlapping write.
            let copy = unsafe { self.data.get().cast::<MaybeUninit<T>>().read_volatile() };
            if stamp_unchanged(&self.version, v1) {
                // SAFETY: the version was even and did not change, so no write overlapped
                // the copy: it holds the complete `T` stored by the last write or `new`.
                return unsafe { copy.assume_init() };
            }
            spin_loop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
    struct Pair {
        a: u64,
        b: u64,
    }

    #[test]
    fn write_with_updates_in_place_and_keeps_the_version_even() {
        let lock = SeqLock::new(Pair { a: 1, b: 2 });
        lock.write_with(|pair| pair.b = 3);
        assert_eq!(lock.read(), Pair { a: 1, b: 3 });
        assert_eq!(lock.version(), 2);
    }

    #[test]
    fn seqlock_stays_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<SeqLock<Pair>>();
    }

    #[test]
    #[cfg_attr(miri, ignore = "known data race: see `Known gap` on SeqLock")]
    fn concurrent_readers_never_observe_torn_pair() {
        let lock = Arc::new(SeqLock::new(Pair { a: 0, b: 0 }));
        let r_lock = lock.clone();
        let reader = thread::spawn(move || {
            for _ in 0..50_000 {
                let p = r_lock.read();
                assert_eq!(p.a, p.b, "torn read observed: {p:?}");
            }
        });
        for i in 1..=50_000u64 {
            lock.write(Pair { a: i, b: i });
        }
        reader.join().unwrap();
        assert_eq!(lock.read(), Pair { a: 50_000, b: 50_000 });
    }
}
