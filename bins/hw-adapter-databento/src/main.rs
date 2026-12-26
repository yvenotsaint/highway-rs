#![forbid(unsafe_code)]

//! `hw-adapter-databento` — isolated Databento adapter (`definition`, `mbp-1`,
//! `trades`, `statistics`) pushing SecDef KV records into `/dev/shm/hw-in-databento.ring`.
//!
//! Converts Databento's 1e-9 fixed-point `i64` prices into each instrument's
//! `DECIMALS` scale and diffs unchanged fields per slot.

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

mod mapper;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{init_stderr_logger, REPLAY_PATIENCE};
use hw_ring::ShmSpscProducer;

use crate::mapper::{DatabentoMapper, DbnEvent};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-databento",
    about = "Isolated Databento SecDef KV adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-databento.ring")]
    shm_path: PathBuf,
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let mut mapper = DatabentoMapper::new(ring);

    if let Some(replay) = cli.replay {
        let f = File::open(&replay)?;
        for line in BufReader::new(f).lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let ev: DbnEvent = serde_json::from_str(&line)?;
            mapper.on_event(ev);
            mapper.heartbeat(REPLAY_PATIENCE);
        }
        return Ok(());
    }
    bail!("provide `--replay <file.jsonl>` (live DBN stream attaches via databento crate)");
}
