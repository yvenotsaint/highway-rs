//! A stand-in for the client library of the MOEX ASTS Bridge, for tests only.
//!
//! Built as a shared library it has the same C functions as the real one, so a program loads
//! it without knowing the difference. It answers from the files of a [`Scenario`], whose
//! folder it takes from the `LOGFOLDER` parameter of the connection.
//!
//! It is stricter than a mock: like the real library it refuses calls from a second thread
//! and calls between "add table" and "refresh", and it overwrites its last reply on every
//! call, so a program that keeps a pointer reads garbage. The only transaction it accepts is the
//! change of the password. After one, a login with any other password is refused.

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
#![deny(
    unsafe_op_in_unsafe_fn,
    clippy::missing_safety_doc,
    clippy::multiple_unsafe_ops_per_block,
    clippy::undocumented_unsafe_blocks
)]

mod exports;
mod scenario;
mod server;
pub mod wire;

pub use scenario::{library_path, Refresh, Scenario};
