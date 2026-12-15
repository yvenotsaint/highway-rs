//! File-backed POSIX SHM SPSC ring for isolated source adapter processes -> `hw-core`.
//!
//! Layout:
//! - Cache line 0 (bytes 0..64): static header (`magic`, `capacity`, `source_id`)
//! - Cache line 1 (bytes 64..128): producer cache line (`tail`, `epoch`, `adapter_pid`, `last_heartbeat_ns`, `drop_count`)
//! - Cache line 2 (bytes 128..192): consumer cache line (`head`)
//! - Bytes 192..: `capacity` contiguous 128-byte `BusSlot` records

use std::fs::OpenOptions;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use hw_types::BusSlot;
use memmap2::{MmapMut, MmapOptions};
use thiserror::Error;

const SHM_MAGIC: u64 = 0x4857_5350_5343_3031; // "HWSPSC01"
const HEADER_SIZE: usize = 192; // 3 × 64-byte cache lines

#[derive(Debug, Error)]
pub enum RingError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("ring capacity {0} must be a non-zero power of two")]
    InvalidCapacity(usize),
    #[error("SHM ring magic mismatch")]
    BadMagic,
    #[error("SHM ring file too small")]
    Truncated,
}

#[repr(C, align(64))]
struct StaticHeader {
    magic: u64,
    capacity: u64,
    source_id: u16,
    _pad: [u8; 46],
}

#[repr(C, align(64))]
struct ProducerHeader {
    tail: AtomicU64,
    epoch: AtomicU64,
    last_heartbeat_ns: AtomicU64,
    drop_count: AtomicU64,
    adapter_pid: AtomicU32,
    _pad: [u8; 28],
}

#[repr(C, align(64))]
struct ConsumerHeader {
    head: AtomicU64,
    _pad: [u8; 56],
}

const _: () = assert!(std::mem::size_of::<StaticHeader>() == 64);
const _: () = assert!(std::mem::size_of::<ProducerHeader>() == 64);
const _: () = assert!(std::mem::size_of::<ConsumerHeader>() == 64);

fn total_bytes(capacity: usize) -> usize {
    HEADER_SIZE + capacity * std::mem::size_of::<BusSlot>()
}

/// Consumer side owned by `hw-core` (creates/initializes the SHM file).
pub struct ShmSpscConsumer {
    mmap: MmapMut,
    capacity: usize,
    mask: usize,
}

// SAFETY: Exclusive consumer ownership; synchronized with producer via Release/Acquire atomics.
unsafe impl Send for ShmSpscConsumer {}

impl ShmSpscConsumer {
    /// Create or reset an SHM SPSC ring file at `path`.
    pub fn create(path: impl AsRef<Path>, capacity: usize, source_id: u16) -> Result<Self, RingError> {
        if capacity == 0 || !capacity.is_power_of_two() {
            return Err(RingError::InvalidCapacity(capacity));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        let len = total_bytes(capacity);
        file.set_len(len as u64)?;
        // SAFETY: File is sized to `len` bytes and exclusively initialized before adapters attach.
        let mut mmap = unsafe { MmapOptions::new().len(len).map_mut(&file)? };
        mmap.fill(0);

        // SAFETY: Buffer is page-aligned (>= 64 B) and at least `HEADER_SIZE` bytes.
        unsafe {
            let hdr = &mut *(mmap.as_mut_ptr() as *mut StaticHeader);
            hdr.magic = SHM_MAGIC;
            hdr.capacity = capacity as u64;
            hdr.source_id = source_id;
        }
        Ok(Self {
            mmap,
            capacity,
            mask: capacity - 1,
        })
    }

    #[inline]
    fn producer_hdr(&self) -> &ProducerHeader {
        // SAFETY: Offset 64 is within HEADER_SIZE and 64-byte aligned.
        unsafe { &*(self.mmap.as_ptr().add(64) as *const ProducerHeader) }
    }

    #[inline]
    fn consumer_hdr(&self) -> &ConsumerHeader {
        // SAFETY: Offset 128 is within HEADER_SIZE and 64-byte aligned.
        unsafe { &*(self.mmap.as_ptr().add(128) as *const ConsumerHeader) }
    }

    #[inline]
    fn slot_ptr(&self, idx: usize) -> *const BusSlot {
        // SAFETY: HEADER_SIZE (192) is a multiple of 64; idx < capacity is in bounds.
        unsafe { (self.mmap.as_ptr().add(HEADER_SIZE) as *const BusSlot).add(idx) }
    }

    /// Pop the next `BusSlot`, if available (zero allocations, non-blocking).
    #[inline]
    pub fn pop(&mut self) -> Option<BusSlot> {
        let head = self.consumer_hdr().head.load(Ordering::Relaxed);
        let tail = self.producer_hdr().tail.load(Ordering::Acquire);
        if head >= tail {
            return None;
        }
        let idx = (head as usize) & self.mask;
        // SAFETY: `head < tail` guarantees the producer has published this slot with Release.
        let slot = unsafe { std::ptr::read_volatile(self.slot_ptr(idx)) };
        self.consumer_hdr()
            .head
            .store(head.wrapping_add(1), Ordering::Release);
        Some(slot)
    }

    /// Adapter liveness metadata.
    #[inline]
    pub fn last_heartbeat_ns(&self) -> u64 {
        self.producer_hdr().last_heartbeat_ns.load(Ordering::Acquire)
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.producer_hdr().epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub fn adapter_pid(&self) -> u32 {
        self.producer_hdr().adapter_pid.load(Ordering::Acquire)
    }

    #[inline]
    pub fn drop_count(&self) -> u64 {
        self.producer_hdr().drop_count.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn source_id(&self) -> u16 {
        // SAFETY: Offset 0 is StaticHeader.
        unsafe { (*(self.mmap.as_ptr() as *const StaticHeader)).source_id }
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

/// Producer side opened by an isolated adapter process.
pub struct ShmSpscProducer {
    mmap: MmapMut,
    capacity: usize,
    mask: usize,
}

// SAFETY: Exclusive producer ownership; synchronized with consumer via Release/Acquire atomics.
unsafe impl Send for ShmSpscProducer {}

impl ShmSpscProducer {
    /// Attach to an existing SHM SPSC ring created by `hw-core`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RingError> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let len = file.metadata()?.len() as usize;
        if len < HEADER_SIZE {
            return Err(RingError::Truncated);
        }
        // SAFETY: Validated minimum file length; memory-mapped RW for SPSC producer.
        let mmap = unsafe { MmapOptions::new().len(len).map_mut(&file)? };
        // SAFETY: Offset 0 is StaticHeader.
        let (magic, cap) = unsafe {
            let hdr = &*(mmap.as_ptr() as *const StaticHeader);
            (hdr.magic, hdr.capacity as usize)
        };
        if magic != SHM_MAGIC {
            return Err(RingError::BadMagic);
        }
        if cap == 0 || !cap.is_power_of_two() || len < total_bytes(cap) {
            return Err(RingError::Truncated);
        }
        Ok(Self {
            mmap,
            capacity: cap,
            mask: cap - 1,
        })
    }

    #[inline]
    fn producer_hdr(&self) -> &ProducerHeader {
        // SAFETY: Offset 64 is ProducerHeader.
        unsafe { &*(self.mmap.as_ptr().add(64) as *const ProducerHeader) }
    }

    #[inline]
    fn consumer_hdr(&self) -> &ConsumerHeader {
        // SAFETY: Offset 128 is ConsumerHeader.
        unsafe { &*(self.mmap.as_ptr().add(128) as *const ConsumerHeader) }
    }

    #[inline]
    fn slot_ptr_mut(&mut self, idx: usize) -> *mut BusSlot {
        // SAFETY: HEADER_SIZE (192) is 64-byte aligned; idx < capacity is in bounds.
        unsafe { (self.mmap.as_mut_ptr().add(HEADER_SIZE) as *mut BusSlot).add(idx) }
    }

    /// Announce adapter startup (bumps epoch, records PID and initial heartbeat).
    pub fn register_adapter(&self, now_ns: u64) -> u64 {
        let hdr = self.producer_hdr();
        hdr.adapter_pid.store(std::process::id(), Ordering::Release);
        hdr.last_heartbeat_ns.store(now_ns, Ordering::Release);
        hdr.epoch.fetch_add(1, Ordering::AcqRel).wrapping_add(1)
    }

    /// Refresh adapter heartbeat timestamp.
    #[inline]
    pub fn heartbeat(&self, now_ns: u64) {
        self.producer_hdr()
            .last_heartbeat_ns
            .store(now_ns, Ordering::Release);
    }

    /// Push a `BusSlot` into the ring. Returns `false` if full (increments `drop_count`).
    #[inline]
    pub fn push(&mut self, slot: BusSlot) -> bool {
        let tail = self.producer_hdr().tail.load(Ordering::Relaxed);
        let head = self.consumer_hdr().head.load(Ordering::Acquire);
        if tail.wrapping_sub(head) >= self.capacity as u64 {
            self.producer_hdr().drop_count.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let idx = (tail as usize) & self.mask;
        // SAFETY: Slot is free because `tail - head < capacity`.
        unsafe {
            std::ptr::write_volatile(self.slot_ptr_mut(idx), slot);
        }
        self.producer_hdr()
            .tail
            .store(tail.wrapping_add(1), Ordering::Release);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::{flags, keys::KEY_BID, InstrumentClass, SourceId};

    #[test]
    fn shm_spsc_round_trip_and_backpressure() {
        let path = std::env::temp_dir().join(format!(
            "hw-spsc-test-{}.ring",
            std::process::id()
        ));
        let mut consumer = ShmSpscConsumer::create(&path, 8, SourceId::AstsEq as u16).unwrap();
        let mut producer = ShmSpscProducer::open(&path).unwrap();

        let epoch = producer.register_adapter(123_456);
        assert_eq!(epoch, 1);
        assert_eq!(consumer.last_heartbeat_ns(), 123_456);
        assert_eq!(consumer.adapter_pid(), std::process::id());

        for i in 0..8u32 {
            let slot = BusSlot::kv_update(
                SourceId::AstsEq,
                i,
                InstrumentClass::Equity,
                i as u64,
                i as u64,
                flags::LAST_IN_TXN,
                &[(KEY_BID, (i as i64) * 100)],
            );
            assert!(producer.push(slot));
        }
        // 9th push hits full ring and increments drop_count.
        assert!(!producer.push(BusSlot::default()));
        assert_eq!(consumer.drop_count(), 1);

        for i in 0..8u32 {
            let got = consumer.pop().expect("slot present");
            assert_eq!(got.hdr.inst, i);
        }
        assert!(consumer.pop().is_none());
        let _ = std::fs::remove_file(&path);
    }
}
