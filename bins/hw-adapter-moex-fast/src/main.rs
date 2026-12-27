#![forbid(unsafe_code)]

//! `hw-adapter-moex-fast`: isolated MOEX FAST UDP multicast adapter for Highway.
//!
//! Supports three market profiles (`--market asts-fond|asts-curr|spectra-forts`):
//! - Instrument definitions, statuses and statistics as values of `MOEX.<BOARD>.<SYMBOL>`
//! - Order books from the ASTS `OLR` order log and from SPECTRA `FO-BOOK-N`
//! - Trades from `TLR` and `FO-TRADES`, one record for each and never merged
//! - Recovery: after a late start or a lost packet the books come from the snapshot channel, if
//!   the config has one (`snapshot_of`)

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

mod asts;
mod book;
mod channel;
mod channels;
mod clock;
mod config;
mod errors;
mod fields;
mod freshness;
mod header;
mod hub;
mod hub_link;
mod ladder;
mod mapper;
mod published;
mod recovery;
mod sockets;
mod spectra;
mod stat;

#[cfg(test)]
mod deploy_tests;
#[cfg(test)]
mod garbage_tests;
#[cfg(test)]
mod load_tests;
#[cfg(test)]
mod recovery_tests;
#[cfg(test)]
mod restart_tests;
#[cfg(test)]
mod status_tests;
#[cfg(test)]
mod template_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod wire_tests;

use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use hw_fast::{parse_templates_xml, FastDecoder};
use hw_ring::ShmSpscProducer;

use crate::channels::Channels;
use crate::clock::monotonic_ns;
use crate::config::{Cli, FastAdapterConfig};
use crate::hub_link::HubLink;
use crate::mapper::Mapper;
use crate::sockets::Sockets;

const HEARTBEAT_EVERY: Duration = Duration::from_millis(500);

fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = FastAdapterConfig::read(&cli.config)?;
    let decoder = read_templates(&cli.market, &config)?;
    let shm_path = &config.shm_path;
    let ring = ShmSpscProducer::open(shm_path)
        .with_context(|| format!("open SHM ring {}", shm_path.display()))?;
    let channels = Channels::new(&config.feeds)?;
    let mut mapper = cli.mapper(&config, ring)?;
    if channels.recovers_books() {
        mapper.enable_recovery();
    }
    let sockets = Sockets::join_all(&config.feeds, &channels)?;
    run(&config, decoder, channels, mapper, sockets)
}

fn read_templates(market: &str, config: &FastAdapterConfig) -> Result<FastDecoder> {
    let path = config.template_xml.display();
    let xml = std::fs::read_to_string(&config.template_xml)
        .with_context(|| format!("read FAST template XML {path}"))?;
    let templates = parse_templates_xml(&xml)?;
    eprintln!(
        "[hw-adapter-moex-fast] market={market} loaded {} FAST templates from {path}",
        templates.len()
    );
    Ok(FastDecoder::new(templates))
}

/// Take packets until the sockets fail.
fn run(
    config: &FastAdapterConfig,
    mut decoder: FastDecoder,
    mut channels: Channels,
    mut mapper: Mapper,
    mut sockets: Sockets,
) -> Result<()> {
    let mut hub = HubLink::new(&config.shm_path);
    let silence_ns = u64::from(config.silence_timeout_sec).saturating_mul(1_000_000_000);
    let mut last_heartbeat = Instant::now();
    loop {
        // Before the sockets are read, so that a missing packet in one of them is not given up.
        let now = monotonic_ns();
        sockets.wait(Duration::from_millis(
            match (sockets.has_more(), channels.is_waiting()) {
                (true, _) => 0,
                (false, true) => 1,
                (false, false) => 5,
            },
        ))?;
        sockets.read(&mut channels, &mut decoder, &mut mapper);
        if !sockets.has_more() {
            channels.release(now, &mut decoder, &mut mapper);
        }
        sockets.follow_snapshot(&config.feeds, &mut channels, &mut mapper);
        // After the sockets were read: after a pause of this process they have packets.
        channels.check_silence(now, silence_ns, &mut mapper);
        if last_heartbeat.elapsed() >= HEARTBEAT_EVERY {
            mapper.ring().heartbeat();
            hub.check(&mut mapper);
            last_heartbeat = Instant::now();
        }
    }
}
