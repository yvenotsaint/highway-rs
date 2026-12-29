#![forbid(unsafe_code)]

//! What every adapter needs that reads the accounts of a crypto exchange with a key.
//!
//! - [`Settings`]: the logins of one program. [`Credentials`]: the key of a login, from a file
//!   that only the user of the program can read.
//! - [`Signer`]: signatures. What is signed is up to the adapter of each exchange.
//! - [`ExchangeClock`]: the time of the exchange, without changing the clock of the computer.
//! - [`Rest`] and [`Budget`]: requests that read, and one limit for all logins together.
//! - [`Directory`]: whose account it is. The exchange says so itself, not the settings.
//! - [`Table`]: what an account holds, what is newer, what is gone and what is stale.
//! - [`Schedule`]: when to load again. [`amount`], [`size`] and the functions for items: exact
//!   numbers and names.
//!
//! **Nothing here can change an account.** [`Rest`] can only send `GET`, and only to paths that
//! are constants in the source.
//!
//! No error and no `Debug` text contains a key, a signature, a query or an account number.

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

mod budget;
mod clock;
mod credentials;
mod directory;
mod item;
mod number;
mod rest;
mod schedule;
mod secret;
mod settings;
mod sign;
mod table;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
#[cfg(test)]
mod tests;
mod text;

pub use budget::{Budget, TooHeavy};
pub use clock::{ClockError, ExchangeClock};
pub use credentials::{Credentials, CredentialsError};
pub use directory::{ClaimError, Directory, DirectoryError};
pub use item::{balance_item, position_item, position_limit_item, total_item, Margin, Slot};
pub use number::{amount, price_places, size, BadNumber, PLACES};
pub use rest::{Answer, Call, Host, Refusal, Request, Rest, RestError};
pub use schedule::Schedule;
pub use secret::Secret;
pub use settings::{Exchange, KeySource, Login, Settings, SettingsError};
pub use sign::{BadKey, KeyKind, Signature, Signer};
pub use table::{Corrections, Holding, Kind, Load, Part, Row, State, Table, Values};
