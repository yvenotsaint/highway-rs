//! Safe, read-only wrapper around the MOEX CGate library (Plaza2 replication).
//!
//! The library is not part of this repository and is not needed to build it.
//! [`Environment::open`] loads it from a path at run time.
//!
//! ```no_run
//! use std::path::Path;
//! use hw_cgate::{Environment, Event, ListenerId};
//!
//! # fn main() -> Result<(), hw_cgate::Error> {
//! let environment = Environment::open(Path::new("/opt/cgate/libcgate.so"), "ini=client.ini")?;
//! let mut connection = environment.connect("p2tcp://127.0.0.1:4001;app_name=example")?;
//! connection.open("")?;
//! let listener = connection.listen(ListenerId(0), "p2repl://FORTS_REFDATA_REPL")?;
//! listener.open("mode=snapshot+online")?;
//! loop {
//!     connection.process(50)?;
//!     connection.drain(|id, event| {
//!         if let Event::Row(row) = event {
//!             println!("{id:?}: {}", row.table().name);
//!         }
//!     });
//! }
//! # }
//! ```
//!
//! What the types guarantee:
//!
//! - **One thread.** Nothing here is `Send` or `Sync`: the thread that opens the environment
//!   is the only one that can use it.
//! - **Order of closing.** A listener keeps its connection alive and a connection keeps its
//!   environment alive, so they are always released in that order.
//! - **Buffers.** The library's buffers are valid only during its callback. The callback
//!   copies each message into a queue; [`Connection::drain`] reads the queue afterwards. Code
//!   of the caller never runs below the library, so it cannot unwind through it either.
//! - **Read only.** No function that can send a message is declared or loaded.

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

mod error;
mod event;
mod ffi;
mod row;
mod scheme;

pub use error::Error;
pub use event::{Event, ListenerId};
pub use ffi::{Connection, Environment, Listener};
pub use row::{Decimal, Decimals, Row};
pub use scheme::{DateTime, Field, Kind, Scheme, Table};

/// State of a connection or listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Closed,
    Error,
    Opening,
    Active,
}

/// How [`Connection::process`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Processed {
    /// Something was handled.
    Handled,
    /// Nothing arrived in the given time.
    Idle,
}
