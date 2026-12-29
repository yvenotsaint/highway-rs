#![forbid(unsafe_code)]

//! `hw-adapter-sim` — deterministic, zero-`tokio` reference adapter for Highway.
//!
//! Connects to an SHM SPSC ring owned by `hw-core`, registers a configurable set
//! of synthetic instruments, and publishes live L2 order-book deltas, unconflated
//! `Trade` prints, and `KvUpdate` statistics at a configurable tick rate.
//!
//! Designed as both:
//! - a clean template for writing custom isolated Highway adapters, and
//! - a zero-dependency local demo / load generator (no exchange API keys needed).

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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use hw_ring::{RingError, ShmSpscProducer};
use hw_types::keys::{KEY_DECIMALS, KEY_LOTSIZE, KEY_MINSTEP, KEY_NUMTRADES, KEY_VOLTODAY};
use hw_types::{flags, BusSlot, KeyId, SourceId, MAX_BOOK_OPS_PER_SLOT};

use crate::market::{Instrument, Rng, Trade, CLEAR_BOOK};

const HEARTBEAT: Duration = Duration::from_millis(500);

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-sim",
    about = "Synthetic market-data & L2 order-book reference adapter for Highway"
)]
struct Cli {
    /// Path to the SHM SPSC ring created by `hw-core`.
    #[arg(long, default_value = "/tmp/highway-sim/hw-in-sim.ring")]
    shm: PathBuf,

    /// Source ID written into `BusSlot::hdr.source` (default: 99 = custom simulator).
    #[arg(long, default_value_t = 99)]
    source_id: u16,

    /// Tick batches per second (0 = publish as fast as possible).
    #[arg(long, default_value_t = 20)]
    rate_hz: u64,

    /// Number of L2 levels per side to maintain (1..=20).
    #[arg(long, default_value_t = 5)]
    depth: usize,

    /// Comma-separated canonical `EXCHANGE.BOARD.SYMBOL` instruments to simulate.
    #[arg(
        long,
        default_value = "SIM.SPOT.BTCUSDT,SIM.SPOT.ETHUSDT,SIM.EQ.AAPL,SIM.EQ.MSFT"
    )]
    symbols: String,
}

fn now_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| u64::try_from(now.as_nanos()).unwrap_or(u64::MAX))
}

/// The ring to `hw-core`.
struct Output {
    ring: ShmSpscProducer,
    /// Any number, so also one that `SourceId` does not have.
    source_id: u16,
}

impl Output {
    /// Waits while the ring is full.
    fn push(&mut self, mut slot: BusSlot) {
        slot.hdr.source = self.source_id;
        let mut spins: u16 = 0;
        while !self.ring.push(slot) {
            std::hint::spin_loop();
            spins = spins.wrapping_add(1);
            // Nobody will empty a ring that was replaced. The main loop attaches to the new one.
            if spins == 0 && self.ring.ring_replaced() {
                return;
            }
        }
    }

    fn values(&mut self, inst: &Instrument, ts: u64, values: &[(KeyId, i64)]) {
        self.push(BusSlot::kv_update(
            SourceId::Unknown,
            inst.local_id,
            inst.class,
            ts,
            ts,
            flags::LAST_IN_TXN,
            values,
        ));
    }

    /// A whole book: `CLEAR_BOOK`, then all levels.
    fn book(&mut self, inst: &Instrument, depth: u8, rpt_seq: u32) {
        let ts = now_ns();
        let mut send = |slot_flags, ops: &[_]| {
            self.push(BusSlot::book_delta(
                SourceId::Unknown,
                inst.local_id,
                ts,
                ts,
                slot_flags,
                inst.decimals,
                rpt_seq,
                ops,
            ));
        };
        send(flags::SNAPSHOT, &[CLEAR_BOOK]);
        let levels = inst.levels(depth);
        let mut chunks = levels.chunks(MAX_BOOK_OPS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            // Clients see the book once its last record is there.
            let last = if chunks.peek().is_none() {
                flags::LAST_IN_TXN
            } else {
                0
            };
            send(flags::SNAPSHOT | last, chunk);
        }
    }

    fn trade(&mut self, inst: &Instrument, ts: u64, trade: &Trade, trade_id: u64) {
        self.push(BusSlot::trade(
            SourceId::Unknown,
            inst.local_id,
            ts,
            ts,
            trade.px,
            trade.qty,
            trade_id,
            trade.side,
            inst.decimals,
        ));
    }

    /// The path, the fixed values and the first book of an instrument.
    fn register(&mut self, inst: &Instrument, depth: u8) -> Result<()> {
        let ts = now_ns();
        let path = &inst.path;
        let record = BusSlot::path_reg(SourceId::Unknown, inst.local_id, path, inst.class, ts);
        self.push(record.with_context(|| format!("invalid path {path}"))?);
        let fixed = [
            (KEY_DECIMALS, i64::from(inst.decimals)),
            (KEY_MINSTEP, inst.tick),
            (KEY_LOTSIZE, 1),
        ];
        self.values(inst, ts, &fixed);
        self.book(inst, depth, 1);
        Ok(())
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    loop {
        run_until_hub_restarts(&cli)?;
        eprintln!("[hw-adapter-sim] hw-core restarted; starting over");
    }
}

/// Register the instruments and publish ticks until `hw-core` makes a new ring.
fn run_until_hub_restarts(cli: &Cli) -> Result<()> {
    let depth = u8::try_from(cli.depth.clamp(1, 20))?;
    let mut instruments = market::instruments(&cli.symbols);
    anyhow::ensure!(!instruments.is_empty(), "at least one symbol is required");

    // Wait for `hw-core` to create the SHM ring if started concurrently.
    let ring = loop {
        match ShmSpscProducer::open(&cli.shm) {
            Ok(ring) => break ring,
            Err(error @ RingError::InUse { .. }) => return Err(error.into()),
            Err(_) => std::thread::sleep(Duration::from_millis(100)),
        }
    };
    let epoch = ring.register_adapter(now_ns());
    eprintln!(
        "[hw-adapter-sim] attached shm={} source_id={} epoch={epoch} instruments={}",
        cli.shm.display(),
        cli.source_id,
        instruments.len()
    );
    let mut output = Output {
        ring,
        source_id: cli.source_id,
    };
    for inst in &instruments {
        output.register(inst, depth)?;
    }

    // Without a rate, as fast as possible.
    let interval = 1_000_000_000_u64.checked_div(cli.rate_hz);
    let interval = interval.map_or(Duration::ZERO, Duration::from_nanos);
    publish_ticks(&mut output, &mut instruments, depth, interval);
    Ok(())
}

/// Publish ticks until `hw-core` makes a new ring.
fn publish_ticks(
    output: &mut Output,
    instruments: &mut [Instrument],
    depth: u8,
    interval: Duration,
) {
    let mut rng = Rng::new();
    let mut trade_id: u64 = 1;
    let mut rpt_seq: u32 = 2;
    let mut last_heartbeat = Instant::now();
    loop {
        let started = Instant::now();
        let ts = now_ns();
        for inst in &mut *instruments {
            inst.move_price(&mut rng, depth);
            // Also sets the best bid and offer in `hw-core`.
            output.book(inst, depth, rpt_seq);
            if let Some(trade) = inst.next_trade(&mut rng) {
                output.trade(inst, ts, &trade, trade_id);
                trade_id = trade_id.wrapping_add(1);
                let totals = [
                    (KEY_VOLTODAY, inst.vol_today),
                    (KEY_NUMTRADES, inst.num_trades),
                ];
                output.values(inst, ts, &totals);
            }
        }
        rpt_seq = rpt_seq.wrapping_add(1);

        if last_heartbeat.elapsed() >= HEARTBEAT {
            output.ring.heartbeat(now_ns());
            if output.ring.ring_replaced() {
                return;
            }
            last_heartbeat = Instant::now();
        }
        std::thread::sleep(interval.saturating_sub(started.elapsed()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_ring::ShmSpscConsumer;
    use hw_types::RecordKind;

    #[test]
    fn registers_an_instrument_with_its_whole_book() {
        let path = std::env::temp_dir().join(format!("hw-sim-test-{}.ring", std::process::id()));
        let mut hub = ShmSpscConsumer::create(&path, 64, 99).unwrap();
        let ring = ShmSpscProducer::open(&path).unwrap();
        let mut output = Output {
            ring,
            source_id: 1234,
        };
        let inst = &market::instruments("SIM.SPOT.BTCUSDT")[0];
        output.register(inst, 2).unwrap();
        std::fs::remove_file(&path).unwrap();

        let sent: Vec<BusSlot> = std::iter::from_fn(|| hub.pop()).collect();
        assert!(sent.iter().all(|slot| slot.hdr.source == 1234));
        assert!(sent.iter().all(|slot| slot.hdr.inst == inst.local_id));
        let kinds: Vec<RecordKind> = sent.iter().map(BusSlot::kind).collect();
        use RecordKind::{BookDelta, KvUpdate, PathReg};
        assert_eq!(kinds, [PathReg, KvUpdate, BookDelta, BookDelta, BookDelta]);
        let registered = sent[0].as_path_reg().unwrap();
        assert_eq!(registered.path_str(), Some("SIM.SPOT.BTCUSDT"));
        // Only the last record ends the update.
        let ends = |slot: &BusSlot| slot.hdr.flags & flags::LAST_IN_TXN != 0;
        let ends: Vec<bool> = sent[2..].iter().map(ends).collect();
        assert_eq!(ends, [false, false, true]);
    }

    #[test]
    fn a_path_that_is_too_long_is_an_error() {
        let path = std::env::temp_dir().join(format!("hw-sim-long-{}.ring", std::process::id()));
        let _hub = ShmSpscConsumer::create(&path, 64, 99).unwrap();
        let ring = ShmSpscProducer::open(&path).unwrap();
        let mut output = Output {
            ring,
            source_id: 99,
        };
        let result = output.register(&market::instruments(&"X".repeat(500))[0], 1);
        std::fs::remove_file(&path).unwrap();
        assert!(result.unwrap_err().to_string().contains("invalid path"));
    }
}
