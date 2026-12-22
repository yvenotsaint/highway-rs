//! Single-writer, lock-free multi-reader `SeqLock<T>`.
#![forbid(unsafe_code)]

use std::hint::spin_loop;
use std::sync::atomic::{AtomicU64, Ordering};

use bytemuck::Pod;

use crate::payload::Payload;
use crate::protocol::{stamp_begin_write, stamp_end_write, stamp_unchanged};

/// Cache-line-aligned seqlock protecting a `Pod` payload `T`, whose size must be a
/// multiple of 8 bytes.
///
/// Contract: **only one writer thread** may call `write` / `write_with`. Breaking it can
/// make `read` return a mix of two values, but is not undefined behaviour.
/// Any number of reader threads may call `read` concurrently without blocking the writer.
// INVARIANT: `version` is odd while `data` is being written and even otherwise. Only the
// single writer stores either field, and only through `write` and `write_with`.
#[repr(C, align(64))]
pub struct SeqLock<T: Copy> {
    version: AtomicU64,
    data: Payload<T>,
}

impl<T: Pod + Default> Default for SeqLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: Pod> SeqLock<T> {
    pub const fn new(value: T) -> Self {
        Self {
            version: AtomicU64::new(0),
            data: Payload::new(value),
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
        self.data.store(&value);
        stamp_end_write(&self.version, v.wrapping_add(2));
    }

    /// Mutate the value in place via closure. Caller must guarantee exclusive writer access.
    #[inline]
    pub fn write_with<F: FnOnce(&mut T)>(&self, f: F) {
        // ORDERING: only this writer stores `version`, so it reads its own last write.
        let v = self.version.load(Ordering::Relaxed);
        stamp_begin_write(&self.version, v.wrapping_add(1));
        let mut copy = self.data.load();
        f(&mut copy);
        self.data.store(&copy);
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
            let copy = self.data.load();
            if stamp_unchanged(&self.version, v1) {
                return copy;
            }
            spin_loop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use std::sync::Arc;
    use std::thread;

    #[derive(Clone, Copy, Default, PartialEq, Eq, Debug, Pod, Zeroable)]
    #[repr(C)]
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
    fn concurrent_readers_never_observe_torn_pair() {
        const COUNT: u64 = if cfg!(miri) { 100 } else { 50_000 };
        let lock = Arc::new(SeqLock::new(Pair { a: 0, b: 0 }));
        let r_lock = lock.clone();
        let reader = thread::spawn(move || {
            for _ in 0..COUNT {
                let p = r_lock.read();
                assert_eq!(p.a, p.b, "torn read observed: {p:?}");
            }
        });
        for i in 1..=COUNT {
            lock.write(Pair { a: i, b: i });
        }
        reader.join().unwrap();
        assert_eq!(lock.read(), Pair { a: COUNT, b: COUNT });
    }
}
