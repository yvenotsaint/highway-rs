#![forbid(unsafe_code)]

//! `hw-adapter-moex-plaza2-priv`: money and positions of the MOEX derivatives market for
//! Highway, read only.
//!
//! Reads the Plaza2 streams through the exchange's CGate library, which it loads at run time:
//! - money: `PRIV.<OWNER>.<ACCOUNT>.CASH_<CURRENCY>`
//! - positions: `PRIV.<OWNER>.<ACCOUNT>.POS_<CODE>`
//!
//! A file says which owner and account each client code belongs to, see `hw-accounts`. Nothing
//! is published of a code that is not in it.
//!
//! It cannot send orders: `hw-cgate` has no function that sends anything.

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

mod portfolio;
mod tables;

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use hw_accounts::{AccountMap, CodeDisplay, UnknownCodes};
use hw_plaza2::config::{self, CgateConfig, StreamConfig};
use hw_plaza2::contracts::path_code;
use hw_plaza2::program;
use hw_types::InstrumentPath;
use log::info;
use serde::de::{Error, IgnoredAny};
use serde::{Deserialize, Deserializer};

use crate::portfolio::Portfolio;

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-moex-plaza2-priv",
    about = "MOEX derivatives money and position adapter for Highway (Plaza2 through CGate)"
)]
struct Cli {
    /// TOML config, see `deploy/moex-plaza2-priv.example.toml`.
    #[arg(long)]
    config: PathBuf,
    /// Play this file instead of connecting to the exchange.
    #[arg(long)]
    replay: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// The ring of this adapter, as in the config of `hw-core`.
    ring: PathBuf,
    /// The source id of the ring, as in the config of `hw-core`.
    source_id: u16,
    /// The file that says whose account each client code is.
    accounts: PathBuf,
    /// Write client codes that are not in that file into the log as they are, not shortened.
    #[serde(default)]
    log_full_codes: bool,
    /// The setting of earlier versions, only to say what to do instead.
    #[serde(default, rename = "entity", deserialize_with = "refuse_entity")]
    _entity: (),
    /// The currency of the money, as it appears in the paths.
    #[serde(default = "default_currency")]
    currency: String,
    cgate: CgateConfig,
    streams: Streams,
}

fn refuse_entity<'de, D: Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    IgnoredAny::deserialize(deserializer)?;
    Err(D::Error::custom(
        "`entity` is no longer used: remove it, and set `accounts` to a file that names the \
         owner of every client code, see deploy/moex-plaza2-priv.accounts.example.toml",
    ))
}

fn default_currency() -> String {
    "RUB".into()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Streams {
    /// Positions name their contract only by a number; this stream has the codes.
    contracts: StreamConfig,
    money: StreamConfig,
    positions: StreamConfig,
    /// The variation margin of the positions.
    margin: Option<StreamConfig>,
}

fn main() -> Result<()> {
    program::init_logger();
    let cli = Cli::parse();
    let config: Config = config::load(&cli.config)?;
    let currency = path_code(&config.currency).context("the currency has no letters")?;
    // It must fit even with the longest names that the accounts can have.
    InstrumentPath::parse(&format!(
        "PRIV.OWNER_OWNER_.ACCOUNT_ACCOUNT_.LIMIT_{currency}"
    ))
    .context("unusable currency")?;
    let accounts = AccountMap::load_clients(&config.accounts)?;
    info!(
        "the accounts file has {} client codes",
        accounts.code_count()
    );
    let display = if config.log_full_codes {
        CodeDisplay::Full
    } else {
        CodeDisplay::Shortened
    };
    let portfolio = Portfolio::new(accounts, UnknownCodes::new(display), &currency);
    let Streams {
        contracts,
        money,
        positions,
        margin,
    } = config.streams;
    let mut streams = vec![contracts, money, positions];
    streams.extend(margin);
    program::run(
        portfolio,
        (&config.ring, config.source_id),
        &config.cgate,
        &streams,
        cli.replay.as_deref(),
    )
}
