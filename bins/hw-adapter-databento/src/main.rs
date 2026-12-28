#![forbid(unsafe_code)]

//! `hw-adapter-databento`: market data of Databento, live or from files, for
//! `/dev/shm/hw-in-databento.ring`.
//!
//! Prices have the decimal places of their instrument. A price that needs more is left out.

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

mod book;
mod facts;
mod feed;
mod mapper;
mod market;
mod options;
mod plan;
mod price;
mod replay;
mod session;

use anyhow::{Context, Result};
use clap::Parser;
use hw_crypto::{init_stderr_logger, CryptoShmPublisher, Ended};
use hw_ring::ShmSpscProducer;
use log::info;

use crate::feed::Feed;
use crate::options::Cli;
use crate::session::Runner;

fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    if cli.replay.is_empty() {
        return live(&cli);
    }
    replay::play(&cli, open_ring(&cli)?)
}

fn open_ring(cli: &Cli) -> Result<ShmSpscProducer> {
    ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn live(cli: &Cli) -> Result<()> {
    let (order, plan, choice) = (cli.order()?, cli.plan()?, cli.choice()?);
    let market = cli.market(None, &plan)?;
    loop {
        let publisher = CryptoShmPublisher::from_shm(open_ring(cli)?, market.source);
        let feed = Feed::new(publisher, market.clone(), plan.clone(), choice.clone());
        match Runner::new(feed, &market.dataset, &order)?.run().await {
            Ended::Finished => return Ok(()),
            Ended::StartOver => info!("[databento] starting over with hw-core"),
        }
    }
}
