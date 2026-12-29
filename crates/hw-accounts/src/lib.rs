#![forbid(unsafe_code)]

//! Whose account a code of the exchange is.
//!
//! One login can see the accounts of many clients. A file next to the adapter says which
//! client and account each code belongs to, and so under which path its data appears:
//!
//! ```toml
//! [[account]]
//! code    = "ab001"  # exactly as the exchange sends it: upper and lower case count
//! owner   = "C001"   # the client, 2 to 12 letters, digits or _
//! account = "MXD_1"  # 1 to 16 letters, digits or _
//!
//! [[account]]
//! code    = "FIRM1"
//! owner   = "FIRM"
//! account = "MXD_1"
//! scope   = "limits" # money and limits, no positions; "full" if left out
//! ```
//!
//! Where money and securities have codes of their own, each entry also has
//! `type = "money"` or `type = "securities"`. Two such codes may share an account.
//!
//! A mistake would show a client the data of another one, so any mistake in the file is an
//! error and the adapter must not start. The errors name lines, never codes, because account
//! codes do not belong in a log.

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

mod accounts;
mod error;
mod unknown;

pub use accounts::{Account, AccountMap, CodeType, Scope};
pub use error::AccountsError;
pub use unknown::{CodeDisplay, UnknownCodes};
