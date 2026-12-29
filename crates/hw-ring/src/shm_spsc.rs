//! File-backed POSIX SHM SPSC ring for isolated source adapter processes -> `hw-core`.
//!
//! Layout:
//! - Cache line 0 (bytes 0..64): static header (`magic`, `capacity`, `source_id`)
//! - Cache line 1 (bytes 64..128): producer cache line (`tail`, `epoch`, `adapter_pid`, `last_heartbeat_ns`, `drop_count`)
//! - Cache line 2 (bytes 128..192): consumer cache line (`head`)
//! - Bytes 192..: `capacity` contiguous 128-byte `BusSlot` records

use std::fs::{File, Metadata, OpenOptions};
use std::num::TryFromIntError;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use hw_types::BusSlot;
use memmap2::{MmapOptions, MmapRaw};
use thiserror::Error;

use crate::protocol::{
    slot_index, spsc_next_free, spsc_next_ready, spsc_publish, spsc_release, widen,
};

const SHM_MAGIC: u64 = 0x4857_5350_5343_3031; // "HWSPSC01"
const PRODUCER_OFFSET: usize = 64;
const CONSUMER_OFFSET: usize = 128;
const HEADER_SIZE: usize = 192; // 3 × 64-byte cache lines

#[derive(Debug, Error)]
pub enum RingError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("ring capacity {0} must be a non-zero power of two")]
    InvalidCapacity(usize),
    #[error("SHM ring magic mismatch")]
    BadMagic,
    /// A ring takes only one writer. `pid` is 0 if the other one has just started.
    #[error("another program already writes to this ring (process {pid})")]
    InUse { pid: u32 },
    #[error("SHM ring file too small")]
    Truncated,
}

// INVARIANT: 64 bytes, no implicit padding, every bit pattern valid. Written once by
// `RingView::initialize`, before any producer attaches.
#[repr(C, align(64))]
struct StaticHeader {
    magic: u64,
    capacity: u64,
    source_id: u16,
    _pad: [u8; 46],
}

// INVARIANT: 64 bytes, every bit pattern valid. All shared fields are atomics.
#[repr(C, align(64))]
struct ProducerHeader {
    tail: AtomicU64,
    epoch: AtomicU64,
    last_heartbeat_ns: AtomicU64,
    drop_count: AtomicU64,
    adapter_pid: AtomicU32,
    _pad: [u8; 28],
}

// INVARIANT: 64 bytes, every bit pattern valid. All shared fields are atomics.
#[repr(C, align(64))]
struct ConsumerHeader {
    head: AtomicU64,
    _pad: [u8; 56],
}

const _: () = assert!(std::mem::size_of::<StaticHeader>() == 64);
const _: () = assert!(std::mem::size_of::<ProducerHeader>() == 64);
const _: () = assert!(std::mem::size_of::<ConsumerHeader>() == 64);
const _: () = assert!(HEADER_SIZE % std::mem::align_of::<BusSlot>() == 0);

/// Bytes a ring of `capacity` slots occupies, or `None` if that overflows `usize`.
fn total_bytes(capacity: usize) -> Option<usize> {
    capacity
        .checked_mul(std::mem::size_of::<BusSlot>())?
        .checked_add(HEADER_SIZE)
}

/// Raw view of one ring in memory it does not own. The only code here that touches
/// raw pointers, and independent of `mmap`, so Miri can run it over heap memory.
///
/// `base` is 64-byte aligned and valid for reads and writes of `total_bytes(mask + 1)`
/// bytes for as long as the view exists, and `mask + 1` is a power of two. `base` comes
/// from a raw pointer, never from a `&[u8]` or `&mut [u8]` over the ring: such a reference
/// would claim that the peer process does not write the memory.
// INVARIANT: `base` and `mask` are as documented above, set by `new` and never changed.
struct RingView {
    base: *mut u8,
    mask: u64,
}

// SAFETY: `base` points to memory that is not tied to a thread, and `mask` is an integer.
unsafe impl Send for RingView {}
// SAFETY: every `&self` method either touches atomics only or reads the static header,
// which nobody writes once the ring is shared. Slot access needs `&mut self`.
unsafe impl Sync for RingView {}

impl RingView {
    /// # Safety
    ///
    /// - `base` is 64-byte aligned, and valid for reads and writes of
    ///   `total_bytes(capacity)` bytes for as long as the view exists.
    /// - `capacity` is a non-zero power of two.
    /// - At most one view, in any process, calls `push`, and at most one calls `pop`.
    unsafe fn new(base: *mut u8, capacity: usize) -> Self {
        Self {
            base,
            mask: widen(capacity).wrapping_sub(1),
        }
    }

    /// Zero the ring, then write its static header.
    ///
    /// # Safety
    ///
    /// `base` is 64-byte aligned and valid for writes of `len` bytes, `len` is at least
    /// `HEADER_SIZE`, and nobody else accesses the memory during the call.
    unsafe fn initialize(base: *mut u8, len: usize, capacity: usize, source_id: u16) {
        // SAFETY: the caller guarantees `len` writable bytes with no other access.
        unsafe { base.write_bytes(0, len) };
        let header = StaticHeader {
            magic: SHM_MAGIC,
            capacity: widen(capacity),
            source_id,
            _pad: [0; 46],
        };
        // SAFETY: the caller guarantees alignment, `len >= 64` and no other access.
        unsafe { base.cast::<StaticHeader>().write(header) };
    }

    /// Copy the static header out of a ring that may not be valid yet.
    ///
    /// # Safety
    ///
    /// `base` is 64-byte aligned and valid for reads of `HEADER_SIZE` bytes, and nobody
    /// writes the static header during the call.
    unsafe fn read_static_header(base: *const u8) -> StaticHeader {
        // SAFETY: guaranteed by the caller; every bit pattern is a valid `StaticHeader`.
        unsafe { base.cast::<StaticHeader>().read() }
    }

    fn static_header(&self) -> StaticHeader {
        // SAFETY: by the INVARIANT `base` is aligned and covers the header, which nobody
        // writes once a view exists.
        unsafe { Self::read_static_header(self.base) }
    }

    #[inline]
    fn producer(&self) -> &ProducerHeader {
        // SAFETY: by the INVARIANT the header lies inside the allocation.
        let header = unsafe { self.base.add(PRODUCER_OFFSET) }.cast::<ProducerHeader>();
        // SAFETY: `header` is aligned (64 divides the offset) and valid while `self` is
        // borrowed. All shared fields are atomics, so concurrent writes are allowed.
        unsafe { &*header }
    }

    #[inline]
    fn consumer(&self) -> &ConsumerHeader {
        // SAFETY: by the INVARIANT the header lies inside the allocation.
        let header = unsafe { self.base.add(CONSUMER_OFFSET) }.cast::<ConsumerHeader>();
        // SAFETY: `header` is aligned (64 divides the offset) and valid while `self` is
        // borrowed. All shared fields are atomics, so concurrent writes are allowed.
        unsafe { &*header }
    }

    /// Pointer to the slot of `sequence`: always in bounds and aligned. Never fails,
    /// because `mask` came from a `usize`.
    #[inline]
    fn slot(&self, sequence: u64) -> Result<*mut BusSlot, TryFromIntError> {
        let index = slot_index(sequence, self.mask)?;
        // SAFETY: by the INVARIANT the slot array starts inside the allocation.
        let slots = unsafe { self.base.add(HEADER_SIZE) }.cast::<BusSlot>();
        // SAFETY: `index` is at most `mask`, so this stays inside the slot array.
        Ok(unsafe { slots.add(index) })
    }

    #[inline]
    fn pop(&mut self) -> Option<BusSlot> {
        let head = &self.consumer().head;
        let sequence = spsc_next_ready(head, &self.producer().tail)?;
        let Ok(source) = self.slot(sequence) else {
            return None;
        };
        // SAFETY: `source` is in bounds and aligned, and any bit pattern is a valid
        // `BusSlot`. `spsc_next_ready` saw the slot published, and the producer does not
        // write it again before `spsc_release`.
        let slot = unsafe { source.read_volatile() };
        spsc_release(head, sequence);
        Some(slot)
    }

    #[inline]
    fn has_room(&self) -> bool {
        spsc_next_free(&self.producer().tail, &self.consumer().head, self.mask).is_some()
    }

    #[inline]
    fn push(&mut self, slot: BusSlot) -> bool {
        let producer = self.producer();
        let Some(sequence) = spsc_next_free(&producer.tail, &self.consumer().head, self.mask)
        else {
            // ORDERING: standalone statistic; nothing is synchronized through it.
            producer.drop_count.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        let Ok(target) = self.slot(sequence) else {
            return false;
        };
        // SAFETY: `target` is in bounds and aligned. `spsc_next_free` saw that the consumer
        // released this slot, and it does not read it again before `spsc_publish`.
        unsafe { target.write_volatile(slot) };
        spsc_publish(&producer.tail, sequence);
        true
    }
}

/// Consumer side owned by `hw-core` (creates/initializes the SHM file).
// INVARIANT: `view` points into `_mapping`, which lives as long as this struct.
pub struct ShmSpscConsumer {
    view: RingView,
    capacity: usize,
    _mapping: MmapRaw,
}

impl ShmSpscConsumer {
    /// Create or reset an SHM SPSC ring file at `path`.
    ///
    /// # Errors
    ///
    /// `InvalidCapacity` if `capacity` is not a non-zero power of two or its size in
    /// bytes overflows; `Io` if the file cannot be created, sized or mapped.
    pub fn create(
        path: impl AsRef<Path>,
        capacity: usize,
        source_id: u16,
    ) -> Result<Self, RingError> {
        if !capacity.is_power_of_two() {
            return Err(RingError::InvalidCapacity(capacity));
        }
        let len = total_bytes(capacity).ok_or(RingError::InvalidCapacity(capacity))?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        file.set_len(widen(len))?;
        let mapping = MmapOptions::new().len(len).map_raw(&file)?;
        // SAFETY: the mapping is page-aligned and `len >= HEADER_SIZE` bytes long. That no
        // adapter uses the ring yet is the caller's protocol; nothing here can check it.
        unsafe { RingView::initialize(mapping.as_mut_ptr(), len, capacity, source_id) };
        // SAFETY: page-aligned, `total_bytes(capacity)` long and kept alive by `_mapping`;
        // `capacity` was checked above. One consumer per ring is the caller's protocol.
        let view = unsafe { RingView::new(mapping.as_mut_ptr(), capacity) };
        Ok(Self {
            view,
            capacity,
            _mapping: mapping,
        })
    }

    /// Pop the next `BusSlot`, if available (zero allocations, non-blocking).
    #[inline]
    pub fn pop(&mut self) -> Option<BusSlot> {
        self.view.pop()
    }

    /// Adapter liveness metadata.
    #[inline]
    pub fn last_heartbeat_ns(&self) -> u64 {
        self.view
            .producer()
            .last_heartbeat_ns
            .load(Ordering::Acquire)
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.view.producer().epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub fn adapter_pid(&self) -> u32 {
        self.view.producer().adapter_pid.load(Ordering::Acquire)
    }

    #[inline]
    pub fn drop_count(&self) -> u64 {
        // ORDERING: standalone statistic; nothing is synchronized through it.
        self.view.producer().drop_count.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn source_id(&self) -> u16 {
        self.view.static_header().source_id
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

/// Producer side opened by an isolated adapter process.
// INVARIANT: `view` points into `_mapping`, which lives as long as this struct.
pub struct ShmSpscProducer {
    view: RingView,
    path: PathBuf,
    file_id: Option<FileId>,
    _mapping: MmapRaw,
    /// Holds the lock of the ring. The system releases it when the process ends, however it does.
    _lock: File,
}

/// Tells files apart, also after another file took over the path.
type FileId = (u64, u64);

/// `None` on systems where the standard library offers no such id.
#[cfg(unix)]
fn file_id(metadata: &Metadata) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn file_id(_: &Metadata) -> Option<FileId> {
    None
}

/// Lock `file` against other producers. Returns whether that worked, without waiting.
#[cfg(unix)]
fn try_lock(file: &File) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;
    // SAFETY: the descriptor is open as long as `file` is borrowed, and `flock` takes no pointer.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::WouldBlock {
        Ok(false)
    } else {
        Err(error)
    }
}

/// Other systems have no such lock here, so the operator must see to it.
#[cfg(not(unix))]
fn try_lock(_: &File) -> std::io::Result<bool> {
    Ok(true)
}

impl ShmSpscProducer {
    /// Attach to an existing SHM SPSC ring created by `hw-core`, and keep every other producer
    /// out until this one is dropped. Producers older than this lock do not respect it.
    ///
    /// # Errors
    ///
    /// `Io` if the file cannot be opened or mapped, `BadMagic` if it is not a ring, and
    /// `Truncated` if it is shorter than its header says or its capacity is invalid. `InUse` if
    /// another producer has it.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RingError> {
        let path = path.as_ref();
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let metadata = file.metadata()?;
        let len = usize::try_from(metadata.len())
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::FileTooLarge))?;
        if len < HEADER_SIZE {
            return Err(RingError::Truncated);
        }
        let mapping = MmapOptions::new().len(len).map_raw(&file)?;
        // SAFETY: the mapping is page-aligned and at least `HEADER_SIZE` bytes long. That
        // `hw-core` finished `create` first is the caller's protocol.
        let header = unsafe { RingView::read_static_header(mapping.as_ptr()) };
        let capacity = validate_header(&header, len)?;
        // SAFETY: page-aligned, at least `total_bytes(capacity)` long as just validated,
        // and kept alive by `_mapping`. The lock below keeps other producers out, and until
        // then this one only reads an atomic.
        let view = unsafe { RingView::new(mapping.as_mut_ptr(), capacity) };
        if !try_lock(&file)? {
            let pid = view.producer().adapter_pid.load(Ordering::Acquire);
            return Err(RingError::InUse { pid });
        }
        Ok(Self {
            view,
            path: path.to_path_buf(),
            file_id: file_id(&metadata),
            _mapping: mapping,
            _lock: file,
        })
    }

    /// Whether `hw-core` has restarted and made a new ring at this path. It then no longer
    /// reads this ring. Open the path again, register every instrument again and send all
    /// current values and books.
    ///
    /// This asks the file system, so call it with the heartbeat, not for every record.
    /// Always `false` on systems other than Unix.
    #[must_use]
    pub fn ring_replaced(&self) -> bool {
        std::fs::metadata(&self.path).is_ok_and(|now| file_id(&now) != self.file_id)
    }

    /// Announce adapter startup (bumps epoch, records PID and initial heartbeat).
    pub fn register_adapter(&self, now_ns: u64) -> u64 {
        let hdr = self.view.producer();
        hdr.adapter_pid.store(std::process::id(), Ordering::Release);
        hdr.last_heartbeat_ns.store(now_ns, Ordering::Release);
        hdr.epoch.fetch_add(1, Ordering::AcqRel).wrapping_add(1)
    }

    /// Refresh adapter heartbeat timestamp.
    #[inline]
    pub fn heartbeat(&self, now_ns: u64) {
        self.view
            .producer()
            .last_heartbeat_ns
            .store(now_ns, Ordering::Release);
    }

    /// Whether the next push will succeed. Unlike a push, this does not count as a drop.
    #[inline]
    #[must_use]
    pub fn has_room(&self) -> bool {
        self.view.has_room()
    }

    /// Push a `BusSlot` into the ring. Returns `false` if full (increments `drop_count`).
    #[inline]
    pub fn push(&mut self, slot: BusSlot) -> bool {
        self.view.push(slot)
    }
}

/// Capacity stored in `header`, checked against a mapping of `len` bytes.
fn validate_header(header: &StaticHeader, len: usize) -> Result<usize, RingError> {
    if header.magic != SHM_MAGIC {
        return Err(RingError::BadMagic);
    }
    let capacity = usize::try_from(header.capacity).map_err(|_| RingError::Truncated)?;
    let needed = total_bytes(capacity).ok_or(RingError::Truncated)?;
    if !capacity.is_power_of_two() || len < needed {
        return Err(RingError::Truncated);
    }
    Ok(capacity)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::{flags, keys::KEY_BID, InstrumentClass, SourceId};

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot map files; heap_ring_* run the same RingView code"
    )]
    fn shm_spsc_round_trip_and_backpressure() {
        let path = std::env::temp_dir().join(format!("hw-spsc-test-{}.ring", std::process::id()));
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

    #[test]
    #[cfg(unix)]
    #[cfg_attr(miri, ignore = "Miri cannot map files")]
    fn a_producer_notices_a_new_ring_at_its_path() {
        let path = std::env::temp_dir().join(format!("hw-replaced-{}.ring", std::process::id()));
        let new_path = path.with_extension("new");
        let mut old = ShmSpscConsumer::create(&path, 8, 1).unwrap();
        let mut producer = ShmSpscProducer::open(&path).unwrap();
        assert!(!producer.ring_replaced());

        let mut new = ShmSpscConsumer::create(&new_path, 8, 1).unwrap();
        assert!(!producer.ring_replaced());
        std::fs::rename(&new_path, &path).unwrap();
        assert!(producer.ring_replaced());
        assert!(producer.push(BusSlot::default()));
        assert!(new.pop().is_none());
        assert!(old.pop().is_some());
        // The lock belongs to the file, so the producer of the old ring is not in the way.
        assert!(!ShmSpscProducer::open(&path).unwrap().ring_replaced());

        // No ring at all: there is nothing to attach to yet.
        std::fs::remove_file(&path).unwrap();
        assert!(!producer.ring_replaced());
    }

    #[test]
    #[cfg(unix)]
    #[cfg_attr(miri, ignore = "Miri cannot map files")]
    fn a_ring_takes_only_one_producer_at_a_time() {
        let path = std::env::temp_dir().join(format!("hw-one-writer-{}.ring", std::process::id()));
        let _consumer = ShmSpscConsumer::create(&path, 8, 1).unwrap();
        let first = ShmSpscProducer::open(&path).unwrap();
        first.register_adapter(1);
        let mine = std::process::id();
        for _ in 0..2 {
            let second = ShmSpscProducer::open(&path);
            assert!(matches!(second, Err(RingError::InUse { pid }) if pid == mine));
        }
        drop(first);
        assert!(ShmSpscProducer::open(&path).is_ok());
        std::fs::remove_file(&path).unwrap();
    }

    fn header(magic: u64, capacity: u64) -> StaticHeader {
        StaticHeader {
            magic,
            capacity,
            source_id: 7,
            _pad: [0; 46],
        }
    }

    #[test]
    fn header_validation_rejects_every_ring_that_does_not_fit() {
        let len = total_bytes(8).unwrap();
        assert_eq!(validate_header(&header(SHM_MAGIC, 8), len).unwrap(), 8);
        assert!(matches!(
            validate_header(&header(0, 8), len),
            Err(RingError::BadMagic)
        ));
        // 1 << 57 slots of 128 bytes is exactly 1 << 64, which wraps to 0 if unchecked.
        for capacity in [0, 3, 16, 1 << 57, 1 << 63, u64::MAX] {
            assert!(
                matches!(
                    validate_header(&header(SHM_MAGIC, capacity), len),
                    Err(RingError::Truncated)
                ),
                "capacity {capacity} must be rejected"
            );
        }
        assert!(matches!(
            validate_header(&header(SHM_MAGIC, 8), len - 1),
            Err(RingError::Truncated)
        ));
    }

    #[derive(Clone, Copy)]
    #[repr(C, align(64))]
    struct CacheLine([u8; 64]);

    /// A ring over heap memory, for Miri. The memory starts dirty, like a reused file.
    struct HeapRing(*mut [CacheLine]);

    impl HeapRing {
        fn new(capacity: usize, source_id: u16) -> Self {
            let len = total_bytes(capacity).unwrap();
            let lines = vec![CacheLine([0xAA; 64]); len / 64].into_boxed_slice();
            let ring = Self(Box::into_raw(lines));
            // SAFETY: the allocation is 64-byte aligned, `len` bytes long and not shared yet.
            unsafe { RingView::initialize(ring.0.cast(), len, capacity, source_id) };
            ring
        }

        /// What `ShmSpscProducer::open` does after mapping the file.
        fn view(&self) -> RingView {
            // SAFETY: `new` initialized the header, and nobody writes it afterwards.
            let header = unsafe { RingView::read_static_header(self.0.cast()) };
            let len = self.0.len() * 64;
            let capacity = validate_header(&header, len).unwrap();
            // SAFETY: the allocation holds the validated ring and outlives the view in
            // every test. Each test uses one view to push and one to pop.
            unsafe { RingView::new(self.0.cast(), capacity) }
        }
    }

    impl Drop for HeapRing {
        fn drop(&mut self) {
            // SAFETY: `self.0` came from `Box::into_raw` in `new` and is freed only here.
            drop(unsafe { Box::from_raw(self.0) });
        }
    }

    fn numbered(sequence: u64) -> BusSlot {
        let mut slot = BusSlot {
            payload: [sequence.to_le_bytes()[0]; 96],
            ..BusSlot::default()
        };
        slot.hdr.seq = sequence;
        slot
    }

    #[test]
    fn heap_ring_wraps_and_reports_full_and_empty() {
        let ring = HeapRing::new(4, 7);
        let (mut producer, mut consumer) = (ring.view(), ring.view());
        assert_eq!(consumer.static_header().source_id, 7);
        assert!(consumer.pop().is_none());
        for lap in 0..3 {
            for i in 0..4 {
                assert!(producer.push(numbered(lap * 4 + i)));
            }
            assert!(!producer.has_room());
            assert!(!producer.push(numbered(99)), "a full ring rejects the push");
            for i in 0..4 {
                assert_eq!(consumer.pop().unwrap().hdr.seq, lap * 4 + i);
            }
            assert!(consumer.pop().is_none());
            assert!(producer.has_room());
        }
        // ORDERING: single-threaded test.
        assert_eq!(consumer.producer().drop_count.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn heap_ring_transfers_across_threads_without_a_race() {
        const COUNT: u64 = if cfg!(miri) { 200 } else { 100_000 };
        let ring = HeapRing::new(4, 7);
        let (mut producer, mut consumer) = (ring.view(), ring.view());
        std::thread::scope(|scope| {
            scope.spawn(move || {
                for sequence in 0..COUNT {
                    while !producer.push(numbered(sequence)) {
                        std::thread::yield_now();
                    }
                }
            });
            for sequence in 0..COUNT {
                let slot = loop {
                    match consumer.pop() {
                        Some(slot) => break slot,
                        None => std::thread::yield_now(),
                    }
                };
                assert_eq!(slot.hdr.seq, sequence);
                assert_eq!(slot.payload, numbered(sequence).payload);
            }
        });
    }

    #[test]
    fn handles_stay_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<ShmSpscConsumer>();
        check::<ShmSpscProducer>();
    }
}
