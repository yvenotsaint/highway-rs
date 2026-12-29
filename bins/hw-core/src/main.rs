#![forbid(unsafe_code)]

//! `hw-core`: single-process zero-alloc SecDef-first KV market-data hub.
//!
//! - Ingests fixed 128 B `BusSlot` records from isolated adapter processes over SHM SPSC rings
//! - Applies updates to the pre-allocated Seqlock KV LVC (`hw-lvc`)
//! - Fans out over a non-blocking Broadcast Ring to `hw-gateway` (`mio`/epoll on VM)
//! - Persists atomic `lvc.snap` + `registry.snap` periodically and on shutdown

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

mod access_file;
mod config;
mod core;
mod holdings;
mod logger;
mod sequencer;

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

use self::config::CoreConfig;
use self::core::run_core;

#[derive(Parser, Debug)]
#[command(name = "hw-core", about = "Highway v1 core hub")]
struct Cli {
    #[arg(long, short, default_value = "deploy/highway.example.toml")]
    config: PathBuf,
}

fn main() -> Result<()> {
    logger::install();
    let cli = Cli::parse();
    let raw = std::fs::read_to_string(&cli.config)
        .with_context(|| format!("read config {}", cli.config.display()))?;
    let cfg: CoreConfig = toml::from_str(&raw)?;
    run_core(cfg, stop_on_signal()?, None)
}

/// A flag that the first signal sets, so that the hub saves a snapshot and ends. The second
/// signal ends it at once.
fn stop_on_signal() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [SIGINT, SIGTERM] {
        // In this order, or the first signal would already find the flag set.
        flag::register_conditional_shutdown(signal, 1, Arc::clone(&stop))?;
        flag::register(signal, Arc::clone(&stop))?;
    }
    unblock_stop_signals()?;
    Ok(stop)
}

/// A program inherits the blocked signals of the one that starts it. With these blocked, only
/// SIGKILL would end the hub, without a snapshot. The threads that start later inherit this too.
#[cfg(unix)]
fn unblock_stop_signals() -> Result<()> {
    use nix::sys::signal::{SigSet, Signal};
    SigSet::from_iter([Signal::SIGINT, Signal::SIGTERM]).thread_unblock()?;
    Ok(())
}

#[cfg(not(unix))]
fn unblock_stop_signals() -> Result<()> {
    Ok(())
}
