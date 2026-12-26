#![forbid(unsafe_code)]

//! `hw-adapter-moex-plaza2`: public data of the MOEX derivatives market for Highway.
//!
//! Reads the Plaza2 streams through the exchange's CGate library, which it loads at run time:
//! - futures and options (`MOEX.RFUD.<CODE>`, `MOEX.ROPT.<CODE>`)
//! - the state of the trading sessions
//! - common statistics: last price, open interest, volumes
//! - aggregated books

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
mod tables;

use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use hw_plaza2::config::{self, CgateConfig, StreamConfig};
use hw_plaza2::program;
use serde::Deserialize;

use crate::market::{Market, Source};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-moex-plaza2",
    about = "MOEX derivatives public data adapter for Highway (Plaza2 through CGate)"
)]
struct Cli {
    /// TOML config, see `deploy/moex-plaza2.example.toml`.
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
    cgate: CgateConfig,
    streams: Streams,
}

/// Every stream but the first can be left out.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Streams {
    contracts: StreamConfig,
    session_state: Option<StreamConfig>,
    common: Option<StreamConfig>,
    book: Option<StreamConfig>,
    trades: Option<StreamConfig>,
    volatility: Option<StreamConfig>,
    indices: Option<StreamConfig>,
}

impl Streams {
    fn list(self) -> (Vec<Source>, Vec<StreamConfig>) {
        let optional = [
            (Source::SessionState, self.session_state),
            (Source::Common, self.common),
            (Source::Book, self.book),
            (Source::Trades, self.trades),
            (Source::Theory, self.volatility),
            (Source::Indices, self.indices),
        ];
        let optional = optional.into_iter();
        let optional = optional.filter_map(|(source, stream)| Some((source, stream?)));
        let first = (Source::Contracts, self.contracts);
        std::iter::once(first).chain(optional).unzip()
    }
}

fn main() -> Result<()> {
    program::init_logger();
    let cli = Cli::parse();
    let config: Config = config::load(&cli.config)?;
    let (sources, streams) = config.streams.list();
    program::run(
        Market::new(sources),
        (&config.ring, config.source_id),
        &config.cgate,
        &streams,
        cli.replay.as_deref(),
    )
}
