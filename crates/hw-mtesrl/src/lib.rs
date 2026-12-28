//! Safe binding to the client library of the MOEX ASTS Bridge: reading tables, and changing the
//! password of the login.
//!
//! The library is not part of this crate. [`Library::load`] opens it at run time from a path
//! that you give, so everything builds and tests without it. You get it from the exchange.
//!
//! # Threads
//!
//! The library allows one call at a time per connection and refuses a call from a second
//! thread. So a [`Connection`] stays on the thread that opened it (it is neither `Send` nor
//! `Sync`), and every call takes `&mut self`:
//!
//! ```compile_fail,E0277
//! fn needs_send<T: Send>() {}
//! needs_send::<hw_mtesrl::Connection>();
//! ```
//!
//! # Buffers
//!
//! The library owns the memory of every reply and uses it again for the next one. A reply
//! therefore borrows its connection, and the compiler refuses another call while the reply
//! is in use:
//!
//! ```compile_fail,E0499
//! fn two_replies(connection: &mut hw_mtesrl::Connection) -> Result<(), hw_mtesrl::Error> {
//!     let first = connection.refresh(&[])?;
//!     let second = connection.refresh(&[])?;
//!     println!("{} {}", first.len(), second.len());
//!     Ok(())
//! }
//! ```
//!
//! # No orders
//!
//! The library can also send transactions. The only one that this crate can send is the change of
//! the own password, [`Connection::change_password`]. Nothing built on it can enter, change or
//! cancel an order.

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

mod error;
mod library;
mod params;
mod reader;
mod rows;
mod structure;
mod value;

pub use error::{code, DecodeError, Error, PasswordError};
pub use library::{Connection, Library, TableHandle};
pub use params::ConnectParams;
pub use rows::{decode_open, decode_refresh, Row, TableUpdate};
pub use structure::{Field, FieldType, Structure, Table};
pub use value::{BadValue, Number, Value};
