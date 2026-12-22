//! Lock-free concurrency primitives for Highway:
//! - `SeqLock<T>`: single-writer, lock-free multi-reader state slot
//! - `ShmSpscRing`: POSIX mmap SPSC ring with adapter heartbeat/epoch header
//! - `BroadcastRing`: single-writer, non-blocking multi-consumer ring with overrun detection

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
// `unsafe` is allowed only in the modules listed in `.unsafe-allowlist`.
#![deny(
    static_mut_refs,
    unreachable_pub,
    unsafe_op_in_unsafe_fn,
    clippy::missing_safety_doc,
    clippy::multiple_unsafe_ops_per_block,
    clippy::undocumented_unsafe_blocks
)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

/// The atomics `protocol` runs on. `tests/loom_protocol.rs` compiles the same file against
/// loom's instead.
mod atomics {
    pub(crate) use std::sync::atomic::{fence, AtomicU64, Ordering};
}
pub mod broadcast;
mod payload;
mod protocol;
pub mod seqlock;
pub mod shm_spsc;

pub use broadcast::{BroadcastReader, BroadcastRing, ReadOutcome};
pub use seqlock::SeqLock;
pub use shm_spsc::{RingError, ShmSpscConsumer, ShmSpscProducer};
