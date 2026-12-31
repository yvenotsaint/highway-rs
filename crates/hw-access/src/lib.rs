#![forbid(unsafe_code)]

//! Who sees which topics: the access file of Highway, without networking.
//!
//! An administrator writes users, groups and rules into one file. The most specific topic wins,
//! and what is set for a user goes before what is set for their groups. Private topics (`PRIV.*`
//! and `PRIVATE.*`) are hidden unless a rule names them.
//!
//! [`Store`] is how a program changes the file: one [`Edit`] at a time, with an audit log.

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

mod edit;
mod error;
mod file;
mod permissions;
mod policy;
mod sha256;
mod store;
mod topic;
mod view;
mod watch;

pub use edit::{Edit, EditError, Setting, Who};
pub use error::{AccessError, ParseProblem, Subject};
pub use file::{AccessFile, Admin, Group, Rules, User, Visibility};
pub use permissions::{exposure_of_access_file, exposure_of_token_file, Exposure};
pub use policy::{AccessPolicy, HashError, Identity, TokenHash};
pub use sha256::sha256_hex;
pub use store::{new_token, Revision, Store, StoreError};
pub use topic::{is_protected_path, Topic, TopicError};
pub use view::{Decision, Differences, Reason, Rule, View};
pub use watch::{Change, Watcher, POLL_INTERVAL};
