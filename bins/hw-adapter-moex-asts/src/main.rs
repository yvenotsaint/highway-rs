#![forbid(unsafe_code)]

//! `hw-adapter-moex-asts`: instruments, statistics, trading status and order books of the MOEX
//! ASTS Bridge.
//!
//! The adapter needs the exchange's client library and a login. It opens the tables `BOARDS`,
//! `SECURITIES` and, for the instruments you name, `EXT_ORDERBOOK`, and publishes
//! `MOEX.<BOARD>.<CODE>`. It cannot send orders.
//!
//! It has not been run against the exchange, only against a stand-in for the library.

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

mod market;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use hw_adapter_moex_asts::{config, log_to_stderr, replay, session};
use hw_adapter_moex_asts::{Publisher, SessionConfig, Stop};
use serde::Deserialize;

use crate::market::{MarketConfig, MarketMapper};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-moex-asts",
    about = "Isolated MOEX ASTS Bridge Highway market-data adapter"
)]
struct Cli {
    /// Path to the SHM ring created by `hw-core`.
    #[arg(long, default_value = "/dev/shm/hw-in-moex-asts.ring")]
    shm_path: PathBuf,
    /// The `source_id` of this ring in the configuration of `hw-core`.
    #[arg(long, default_value_t = 1)]
    source_id: u16,
    /// TOML file with the login and the instruments. Optional with `--replay`.
    #[arg(long, required_unless_present = "replay")]
    config: Option<PathBuf>,
    /// Publish the rows of this JSONL file instead of connecting.
    #[arg(long)]
    replay: Option<PathBuf>,
    /// Pause after each line of the file.
    #[arg(long, default_value_t = 0)]
    replay_delay_ms: u64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    session: Option<SessionConfig>,
    #[serde(default)]
    market: MarketConfig,
}

fn main() -> Result<()> {
    log_to_stderr();
    let cli = Cli::parse();
    let config = match &cli.config {
        Some(path) => config::read(path)?,
        None => Config::default(),
    };
    let mut mapper = MarketMapper::new(&config.market)?;
    let mut publisher = Publisher::new(cli.shm_path, cli.source_id);
    let stop = Stop::on_signals()?;
    if let Some(path) = &cli.replay {
        if !session::wait_for_ring(&mut publisher, &stop)? {
            return Ok(());
        }
        let delay = Duration::from_millis(cli.replay_delay_ms);
        return replay::run(path, delay, &mut mapper, &mut publisher, &stop);
    }
    let settings = config
        .session
        .context("the configuration has no [session]")?;
    session::run(&settings, &mut mapper, &mut publisher, &stop)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_file_is_valid() {
        let text = include_str!("../../../deploy/hw-adapter-moex-asts.example.toml");
        let config: Config = toml::from_str(text).unwrap();
        assert!(MarketMapper::new(&config.market).is_ok());
        assert!(config.session.is_some());
    }
}
