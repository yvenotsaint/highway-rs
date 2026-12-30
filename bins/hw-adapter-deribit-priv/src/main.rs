#![forbid(unsafe_code)]

//! `hw-adapter-deribit-priv`: balances and positions of Deribit accounts, read only.
//!
//! - `PRIV.<OWNER>.<ACCOUNT>.POS_<INSTRUMENT>`: a position
//! - `PRIV.<OWNER>.<ACCOUNT>.CASH_MAIN_<COIN>`: a coin
//! - `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_CROSS_USD`: the account with cross collateral
//! - `PRIV.<OWNER>.<ACCOUNT>.CASH_TOTAL_SEG_<COIN>`: the margin account of one coin
//!
//! Every login has a key of its own that may only read. The program refuses any other key, and
//! can send nothing but the methods in [`api::Method`].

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

mod access;
mod api;
mod book;
mod client;
mod holding;
mod instruments;
mod login;
mod rows;
mod session;
mod stream;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{init_stderr_logger, unless_stopped};
use hw_crypto_priv::{Credentials, Directory, Settings};
use hw_publisher::Publisher;
use log::warn;
use tokio::task::JoinSet;

use crate::api::{connection_warning, Shared, EXCHANGE};
use crate::login::Api;
use crate::session::{Pace, Session, PACE};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-deribit-priv",
    about = "Isolated read-only Deribit Highway balance and position adapter"
)]
struct Cli {
    /// The settings, see deploy/hw-adapter-deribit-priv.example.toml. Keys are in files of
    /// their own.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    let settings = Settings::load(&cli.config, &EXCHANGE)?;
    let directory = Directory::load(&settings.accounts, &EXCHANGE)?;
    if settings.allows_unbound_key {
        warn!("[deribit-priv] allow_unbound_key is set: a stolen key would work from everywhere");
    }
    if let Some(warning) = connection_warning(settings.logins.len()) {
        warn!("[deribit-priv] {warning}");
    }
    let sessions = sessions(Shared::new(settings, directory)?, &PACE)?;
    unless_stopped(run(sessions)).await.unwrap_or(Ok(()))
}

/// One session for each login. Any mistake in the settings ends the program before it asks the
/// exchange for anything.
fn sessions(shared: Shared, pace: &'static Pace) -> Result<Vec<Session>> {
    let shared = Arc::new(shared);
    let mut sessions = Vec::new();
    for (number, login) in (0..).zip(&shared.settings.logins) {
        let name = &login.name;
        let credentials = Credentials::load(&login.key, &EXCHANGE);
        let api = Api {
            budget: shared.login_budget(),
            name: name.clone(),
            shared: Arc::clone(&shared),
            credentials: credentials.with_context(|| format!("login {name}"))?,
        };
        let out = Publisher::new(login.shm_path.clone(), login.source_id.get());
        sessions.push(Session::new(api, out, pace, number));
    }
    Ok(sessions)
}

/// Ends only if a session does, and that is a mistake in the program or its settings.
async fn run(sessions: Vec<Session>) -> Result<()> {
    // It stops all of them when it is dropped.
    let mut tasks = JoinSet::new();
    for session in sessions {
        tasks.spawn(session.run());
    }
    match tasks.join_next().await {
        Some(Ok(Err(problem))) => Err(problem),
        ended => bail!("a part of the program has ended: {ended:?}"),
    }
}
