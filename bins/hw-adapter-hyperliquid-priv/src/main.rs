#![forbid(unsafe_code)]

//! `hw-adapter-hyperliquid-priv`: balances and positions of a Hyperliquid account, read only.
//!
//! - `PRIV.<ENTITY>.<ACCOUNT>.POS_<COIN>`: a position in a perpetual, also of a builder (HIP-3)
//! - `PRIV.<ENTITY>.<ACCOUNT>.CASH_PERP`, `CASH_PERP_<BUILDER>`: the margin accounts
//! - `PRIV.<ENTITY>.<ACCOUNT>.CASH_SPOT_<TOKEN>`: the spot balances
//!
//! The exchange shows every account to everyone, so the program needs only the address. It has
//! no key and cannot send orders.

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

mod account;
mod holding;
mod session;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use hw_crypto::{init_stderr_logger, unless_stopped, Network};
use hw_publisher::Publisher;
use log::warn;

use crate::account::Account;
use crate::holding::Known;
use crate::session::Endpoints;

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-hyperliquid-priv",
    about = "Isolated read-only Hyperliquid (HL) Highway balance and position adapter"
)]
struct Cli {
    /// Path to the SHM ring created by `hw-core`.
    #[arg(long, default_value = "/dev/shm/hw-in-hyperliquid-priv.ring")]
    shm_path: PathBuf,
    /// The `source_id` of this ring in the configuration of `hw-core`.
    #[arg(long, default_value_t = 101)]
    source_id: u16,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Address of the account, `0x` and 40 digits. Not the one of an API wallet: that has no
    /// balances.
    #[arg(long)]
    address: String,
    /// The second part of every path.
    #[arg(long)]
    entity: String,
    /// The third part of every path.
    #[arg(long)]
    account: String,
    /// File in which the program remembers what it has published, one for each account. With it
    /// a position that was closed while the program was down becomes 0 after a restart.
    #[arg(long)]
    known_file: Option<PathBuf>,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    let (known, before) = match &cli.known_file {
        Some(path) => Known::open(path).with_context(|| format!("open {}", path.display()))?,
        None => {
            warn!("[hl-priv] no --known-file: what is closed while this is down stays stale");
            (Known::nowhere(), BTreeSet::new())
        }
    };
    let publisher = Publisher::new(cli.shm_path, cli.source_id);
    let names = [&cli.entity, &cli.account, &cli.address].map(String::as_str);
    let account = Account::new(names, publisher, known, before)?;
    let endpoints = Endpoints::of(Network::parse(&cli.network));
    let ended = unless_stopped(session::run(endpoints, account)).await;
    ended.unwrap_or(Ok(()))
}
