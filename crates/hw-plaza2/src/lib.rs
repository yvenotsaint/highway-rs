#![forbid(unsafe_code)]

//! What the MOEX Plaza2 adapters of highway-rs share.
//!
//! - [`engine`]: the state of the streams: transactions, loading, online, resuming
//! - [`session`]: the connection and its restarts
//! - [`publisher`]: changes, books and marks for `hw-core`
//! - [`replica`] and [`columns`]: the rows of a table, read by the scheme that the library reports
//! - [`contracts`]: futures and options
//! - [`replay`]: the same streams from a file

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

pub mod columns;
pub mod config;
pub mod contracts;
pub mod engine;
pub mod program;
pub mod publisher;
pub mod replay;
pub mod replica;
pub mod scale;
pub mod session;
