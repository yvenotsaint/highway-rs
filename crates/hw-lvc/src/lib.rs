#![forbid(unsafe_code)]

//! Last-Value Cache (Seqlock SoA `KvRecord`), `InstrumentRegistry`, and atomic
//! `lvc.snap` / `registry.snap` restart persistence.

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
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

pub mod book;
pub mod lvc;
pub mod registry;
pub mod snapshot;

pub use book::{OrderBook, PriceLevel, DEFAULT_BOOK_DEPTH, MAX_BOOK_DEPTH};
pub use lvc::{KvRecord, Lvc};
pub use registry::{InstrumentMeta, InstrumentRegistry};
pub use snapshot::{load_snapshot, save_snapshot, SnapshotError, SnapshotStats};

/// A 32-bit id as an index. One that does not fit `usize` is out of range of every table.
#[inline]
fn table_index(id: u32) -> usize {
    usize::try_from(id).unwrap_or(usize::MAX)
}
