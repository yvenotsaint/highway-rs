//! Single-writer, lock-free multi-reader `SeqLock<T>`.

use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::sync::atomic::{fence, AtomicU64, Ordering};

/// Cache-line-aligned seqlock protecting a `Copy` payload `T`.
///
/// Safety contract: **only one writer thread** may call `write` / `write_with`.
/// Any number of reader threads may call `read` concurrently without blocking the writer.
#[repr(C, align(64))]
pub struct SeqLock<T: Copy> {
    version: AtomicU64,
    data: UnsafeCell<T>,
}

// SAFETY: Concurrent readers only perform torn-read-checked copies; single-writer
// discipline is enforced by the caller (the sequencer thread).
unsafe impl<T: Copy + Send> Send for SeqLock<T> {}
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
        let v = self.version.load(Ordering::Relaxed);
        // Mark odd (write in progress).
        self.version.store(v.wrapping_add(1), Ordering::Relaxed);
        fence(Ordering::Release);
        // SAFETY: Single-writer contract; readers detect odd/changed version.
        unsafe {
            std::ptr::write_volatile(self.data.get(), value);
        }
        fence(Ordering::Release);
        // Mark even (write complete).
        self.version.store(v.wrapping_add(2), Ordering::Release);
    }

    /// Mutate the value in place via closure. Caller must guarantee exclusive writer access.
    #[inline]
    pub fn write_with<F: FnOnce(&mut T)>(&self, f: F) {
        let v = self.version.load(Ordering::Relaxed);
        self.version.store(v.wrapping_add(1), Ordering::Relaxed);
        fence(Ordering::Release);
        // SAFETY: Single-writer contract; readers retry if version is odd or changed.
        unsafe {
            let mut copy = std::ptr::read_volatile(self.data.get());
            f(&mut copy);
            std::ptr::write_volatile(self.data.get(), copy);
        }
        fence(Ordering::Release);
        self.version.store(v.wrapping_add(2), Ordering::Release);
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
            // SAFETY: Volatile read prevents compiler from hoisting/sinking across fences.
            // If a concurrent write tears the value, v1 != v2 triggers a retry.
            let val = unsafe { std::ptr::read_volatile(self.data.get()) };
            fence(Ordering::Acquire);
            let v2 = self.version.load(Ordering::Relaxed);
            if v1 == v2 {
                return val;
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
