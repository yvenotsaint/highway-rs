//! Lock-free concurrency primitives for Highway:
//! - `SeqLock<T>`: single-writer, lock-free multi-reader state slot
//! - `ShmSpscRing`: POSIX mmap SPSC ring with adapter heartbeat/epoch header
//! - `BroadcastRing`: single-writer, non-blocking multi-consumer ring with overrun detection

/// The atomics `protocol` runs on. `tests/loom_protocol.rs` compiles the same file against
/// loom's instead.
mod atomics {
    pub(crate) use std::sync::atomic::{fence, AtomicU64, Ordering};
}
pub mod broadcast;
mod protocol;
pub mod seqlock;
pub mod shm_spsc;

pub use broadcast::{BroadcastReader, BroadcastRing, ReadOutcome};
pub use seqlock::SeqLock;
pub use shm_spsc::{RingError, ShmSpscConsumer, ShmSpscProducer};
