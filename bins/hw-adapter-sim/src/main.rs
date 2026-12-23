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

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{KEY_DECIMALS, KEY_LOTSIZE, KEY_MINSTEP, KEY_NUMTRADES, KEY_VOLTODAY};
use hw_types::{
    book_action, flags, BookLevelOp, BusSlot, InstrumentClass, SourceId,
};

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

struct SimInst {
    local_id: u32,
    path: String,
    class: InstrumentClass,
    mid_px: i64,
    tick: i64,
    decimals: u8,
    vol_today: i64,
    num_trades: i64,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Fast deterministic xorshift64* PRNG (no external `rand` dependency).
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn next_step(&mut self) -> i64 {
        match self.next_u64() % 3 {
            0 => -1,
            1 => 0,
            _ => 1,
        }
    }
}

fn push_with_retry(prod: &mut ShmSpscProducer, mut slot: BusSlot, source_id: u16) {
    slot.hdr.source = source_id;
    let mut spins: u16 = 0;
    while !prod.push(slot) {
        std::hint::spin_loop();
        spins = spins.wrapping_add(1);
        // Nobody will empty a ring that was replaced. The main loop attaches to the new one.
        if spins == 0 && prod.ring_replaced() {
            return;
        }
    }
}

fn build_instruments(csv: &str) -> Vec<SimInst> {
    let mut out = Vec::new();
    for (idx, raw) in csv.split(',').enumerate() {
        let path = raw.trim().to_ascii_uppercase();
        if path.is_empty() {
            continue;
        }
        let is_crypto = path.contains("BTC") || path.contains("ETH") || path.contains("SPOT");
        let (mid_px, tick, decimals, class) = if path.contains("BTC") {
            (9_500_000, 10, 2, InstrumentClass::Spot)
        } else if path.contains("ETH") {
            (340_000, 5, 2, InstrumentClass::Spot)
        } else if is_crypto {
            (10_000, 1, 2, InstrumentClass::Spot)
        } else {
            (22_500 + (idx as i64) * 1_000, 1, 2, InstrumentClass::Equity)
        };
        out.push(SimInst {
            local_id: (idx as u32) + 1,
            path,
            class,
            mid_px,
            tick,
            decimals,
            vol_today: 0,
            num_trades: 0,
        });
    }
    out
}

fn publish_book_snapshot(
    prod: &mut ShmSpscProducer,
    inst: &SimInst,
    depth: usize,
    source_id: u16,
    rpt_seq: u32,
) {
    let ts = now_ns();
    // Clear book first.
    let clear = [BookLevelOp {
        price: 0,
        qty: 0,
        num_orders: 0,
        side: 0,
        action: book_action::CLEAR_BOOK,
        level: 0,
        _pad: 0,
    }];
    push_with_retry(
        prod,
        BusSlot::book_delta(
            SourceId::Unknown,
            inst.local_id,
            ts,
            ts,
            flags::SNAPSHOT,
            inst.decimals,
            rpt_seq,
            &clear,
        ),
        source_id,
    );

    let mut ops = Vec::with_capacity(depth * 2);
    for lvl in 0..depth {
        let offset = (lvl as i64 + 1) * inst.tick;
        let qty = 10 + (lvl as i64) * 5;
        ops.push(BookLevelOp {
            price: inst.mid_px - offset,
            qty,
            num_orders: (lvl as u32) + 1,
            side: 0,
            action: book_action::NEW,
            level: lvl as u8,
            _pad: 0,
        });
        ops.push(BookLevelOp {
            price: inst.mid_px + offset,
            qty,
            num_orders: (lvl as u32) + 1,
            side: 1,
            action: book_action::NEW,
            level: lvl as u8,
            _pad: 0,
        });
    }

    for (chunk_idx, chunk) in ops.chunks(hw_types::MAX_BOOK_OPS_PER_SLOT).enumerate() {
        let is_last = (chunk_idx + 1) * hw_types::MAX_BOOK_OPS_PER_SLOT >= ops.len();
        let slot_flags = if is_last {
            flags::SNAPSHOT | flags::LAST_IN_TXN
        } else {
            flags::SNAPSHOT
        };
        push_with_retry(
            prod,
            BusSlot::book_delta(
                SourceId::Unknown,
                inst.local_id,
                ts,
                ts,
                slot_flags,
                inst.decimals,
                rpt_seq,
                chunk,
            ),
            source_id,
        );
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
    let depth = cli.depth.clamp(1, 20);
    let mut instruments = build_instruments(&cli.symbols);
    anyhow::ensure!(!instruments.is_empty(), "at least one symbol is required");

    // Wait briefly for `hw-core` to create the SHM ring if started concurrently.
    let mut prod = loop {
        match ShmSpscProducer::open(&cli.shm) {
            Ok(p) => break p,
            Err(_) => std::thread::sleep(Duration::from_millis(100)),
        }
    };

    let epoch = prod.register_adapter(now_ns());
    eprintln!(
        "[hw-adapter-sim] attached shm={} source_id={} epoch={} instruments={}",
        cli.shm.display(),
        cli.source_id,
        epoch,
        instruments.len()
    );

    // 1. Register paths + static reference fields + initial L2 book snapshots.
    for inst in &instruments {
        let ts = now_ns();
        let reg = BusSlot::path_reg(
            SourceId::Unknown,
            inst.local_id,
            &inst.path,
            inst.class,
            ts,
        )
        .with_context(|| format!("invalid path {}", inst.path))?;
        push_with_retry(&mut prod, reg, cli.source_id);

        let ref_kv = BusSlot::kv_update(
            SourceId::Unknown,
            inst.local_id,
            inst.class,
            ts,
            ts,
            flags::LAST_IN_TXN,
            &[
                (KEY_DECIMALS, inst.decimals as i64),
                (KEY_MINSTEP, inst.tick),
                (KEY_LOTSIZE, 1),
            ],
        );
        push_with_retry(&mut prod, ref_kv, cli.source_id);
        publish_book_snapshot(&mut prod, inst, depth, cli.source_id, 1);
    }

    // 2. Continuous deterministic tick loop.
    let mut rng = Rng(0xC0FF_EE42_9E37_79B9);
    let mut trade_id: u64 = 1;
    let mut rpt_seq: u32 = 2;
    let mut last_hb = Instant::now();
    let tick_interval = if cli.rate_hz == 0 {
        Duration::ZERO
    } else {
        Duration::from_nanos(1_000_000_000 / cli.rate_hz)
    };

    loop {
        let cycle_start = Instant::now();
        let ts = now_ns();

        for inst in &mut instruments {
            let delta = rng.next_step() * inst.tick;
            inst.mid_px = (inst.mid_px + delta).max(inst.tick * (depth as i64 + 2));

            // Update top-of-book levels (automatically syncs L1 BBO into LVC KvRecord).
            publish_book_snapshot(&mut prod, inst, depth, cli.source_id, rpt_seq);

            // Emit an unconflated Trade every ~3rd tick.
            if rng.next_u64() % 3 == 0 {
                let qty = ((rng.next_u64() % 25) + 1) as i64;
                let side = if rng.next_u64() % 2 == 0 { 1 } else { 2 };
                let px = if side == 1 {
                    inst.mid_px + inst.tick
                } else {
                    inst.mid_px - inst.tick
                };
                push_with_retry(
                    &mut prod,
                    BusSlot::trade(
                        SourceId::Unknown,
                        inst.local_id,
                        ts,
                        ts,
                        px,
                        qty,
                        trade_id,
                        side,
                        inst.decimals,
                    ),
                    cli.source_id,
                );
                trade_id = trade_id.wrapping_add(1);
                inst.vol_today += qty;
                inst.num_trades += 1;

                push_with_retry(
                    &mut prod,
                    BusSlot::kv_update(
                        SourceId::Unknown,
                        inst.local_id,
                        inst.class,
                        ts,
                        ts,
                        flags::LAST_IN_TXN,
                        &[
                            (KEY_VOLTODAY, inst.vol_today),
                            (KEY_NUMTRADES, inst.num_trades),
                        ],
                    ),
                    cli.source_id,
                );
            }
        }
        rpt_seq = rpt_seq.wrapping_add(1);

        if last_hb.elapsed() >= Duration::from_millis(500) {
            prod.heartbeat(now_ns());
            if prod.ring_replaced() {
                return Ok(());
            }
            last_hb = Instant::now();
        }

        if !tick_interval.is_zero() {
            if let Some(rem) = tick_interval.checked_sub(cycle_start.elapsed()) {
                std::thread::sleep(rem);
            }
        }
    }
}
