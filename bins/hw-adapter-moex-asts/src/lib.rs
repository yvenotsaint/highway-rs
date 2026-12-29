#![forbid(unsafe_code)]

//! What the two MOEX ASTS Bridge adapters have in common: the session with the exchange, the
//! publisher into the ring of `hw-core`, the configuration and the replay of a file.
//!
//! An adapter adds a [`Mapper`], which names the tables it needs and turns their rows into
//! values and books. Nothing here or in `hw-mtesrl` can send an order.
//!
//! The program `hw-moex-asts-password` uses the same settings to change the password of a login.
//!
//! Everything runs on one thread, because the exchange's library wants all calls of a
//! connection on one thread.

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

pub mod config;
mod logger;
pub mod record;
pub mod replay;
pub mod session;
mod stop;

pub use config::SessionConfig;
pub use hw_publisher as publisher;
pub use hw_publisher::{Absent, Level, Publisher, Trade};
pub use logger::log_to_stderr;
pub use record::{Record, Scale};
pub use session::{Mapper, Request};
pub use stop::Stop;
