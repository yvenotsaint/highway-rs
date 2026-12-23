#![forbid(unsafe_code)]

//! Rust client SDK for Highway (`hw-core` binary TCP protocol).
//!
//! Provides:
//! - `HighwayClient`: login, `subscribe`, streaming `next_event`, and one-shot `fetch_snapshot`
//! - `SnapshotRow`: decoded per-instrument KV map with path resolution and mark-price helpers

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

mod client;
mod row;

use std::io;

use hw_proto::ProtoError;
use hw_types::Seq;
use thiserror::Error;

pub use client::HighwayClient;
pub use row::SnapshotRow;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("protocol error: {0}")]
    Proto(#[from] ProtoError),
    #[error("login rejected by server")]
    LoginRejected,
    #[error("connection closed by peer")]
    Disconnected,
    #[error("timed out waiting for server response")]
    Timeout,
}

#[derive(Debug, Clone)]
pub struct SubSummary {
    pub req_id: u32,
    pub resolved_count: u32,
    pub snapshot_seq: Seq,
}
