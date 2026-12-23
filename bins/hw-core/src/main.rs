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

mod config;
mod core;
mod logger;
mod sequencer;

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;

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
    run_core(cfg, Arc::new(AtomicBool::new(false)), None)
}
