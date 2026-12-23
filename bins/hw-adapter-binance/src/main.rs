#![forbid(unsafe_code)]

//! `hw-adapter-binance` — isolated Binance public market-data adapter for Highway.
//!
//! Supports `spot`, `usdm`, and `coinm` across `mainnet` and `testnet`:
//! - REST `exchangeInfo` SecDef bootstrap (`BINANCE.<BOARD>.<SYM>`)
//! - L2 OrderBook sync: REST `/depth` snapshot + WS `@depth@100ms` delta buffering with
//!   strict `U`/`u`/`pu` continuity checking and automatic resync on gap
//! - Unconflated `@aggTrade` trades with real `trade_id` & `aggressor_side`
//! - WS `@markPrice@1s` for USD-M / COIN-M (`MARK_PRICE`, `INDEX_PRICE`, `FUNDING_RATE`, `NEXT_FUNDING_TS`)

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
mod product;
mod rest;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    init_stderr_logger, run_managed_ws, CryptoShmPublisher, ManagedWsConfig, Network, PingStrategy,
    WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::SourceStatus;
use log::{info, warn};
use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::mapper::BinanceMapper;
use crate::product::Product;
use crate::rest::Rest;

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
enum Ended {
    Finished,
    HubRestarted,
}

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-binance",
    about = "Isolated Binance Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-binance.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "usdm")]
    product: String,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated uppercase Binance symbols (e.g. `BTCUSDT,ETHUSDT`).
    #[arg(long, default_value = "BTCUSDT,ETHUSDT")]
    symbols: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    /// Optional JSONL replay file for offline CI/staging verification.
    #[arg(long)]
    replay: Option<PathBuf>,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[binance] hw-core restarted; starting over");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let product = Product::parse(&cli.product)?;
    let net = Network::parse(&cli.network);
    let symbols: Vec<String> = cli
        .symbols
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    if symbols.is_empty() {
        bail!("--symbols must contain at least one symbol");
    }

    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, product.source_id());
    let mut mapper = BinanceMapper::new(product, cli.book_depth, pub_shm);

    if let Some(path) = &cli.replay {
        replay(path, &symbols, &mut mapper)?;
        return Ok(Ended::Finished);
    }

    let endpoints = product.endpoints(net);
    let ws_url = stream_url(endpoints.ws_base, product, &symbols);
    let rest = Rest::new(endpoints)?;
    rest.register_symbols(&symbols, &mut mapper).await;
    info!(
        "[binance] product={:?} network={:?} registered {} symbols",
        product,
        net,
        symbols.len()
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    // Nothing is sent, but the websocket ends once this sender is gone.
    let (_out_tx, out_rx) = mpsc::unbounded_channel();
    let ws_cfg = ManagedWsConfig::new(
        format!("binance-{product:?}"),
        ws_url,
        PingStrategy::ControlPing,
    );
    tokio::spawn(run_managed_ws(ws_cfg, Arc::clone(&shutdown), ev_tx, out_rx));

    let ended = publish(&symbols, &mut mapper, &rest, ev_rx).await;
    // ORDERING: a plain stop flag for the websocket task; no other data goes with it.
    shutdown.store(true, Ordering::Relaxed);
    Ok(ended)
}

/// Publish the recorded messages of a file, one per line.
fn replay(path: &Path, symbols: &[String], mapper: &mut BinanceMapper) -> Result<()> {
    for sym in symbols {
        mapper.register_symbol(sym, 2, 3, Some(1), Some(1));
    }
    let file = File::open(path)?;
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if !line.trim().is_empty() {
            mapper.on_ws_text(&line);
        }
    }
    mapper.pub_shm.heartbeat();
    Ok(())
}

/// The address of one combined stream for all symbols.
fn stream_url(ws_base: &str, product: Product, symbols: &[String]) -> String {
    let mut streams = Vec::new();
    for sym in symbols {
        let lower = sym.to_ascii_lowercase();
        streams.push(format!("{lower}@depth@100ms"));
        streams.push(format!("{lower}@aggTrade"));
        if product != Product::Spot {
            streams.push(format!("{lower}@markPrice@1s"));
        }
    }
    format!("{ws_base}?streams={}", streams.join("/"))
}

/// Publish what the websocket delivers until `hw-core` restarts or the user stops it.
async fn publish(
    symbols: &[String],
    mapper: &mut BinanceMapper,
    rest: &Rest,
    mut events: UnboundedReceiver<WsEvent>,
) -> Ended {
    let mut heartbeat = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            // CANCEL-SAFE: `ctrl_c`, `tick` and `recv` lose nothing when another branch wins.
            _ = tokio::signal::ctrl_c() => return Ended::Finished,
            _ = heartbeat.tick() => {
                mapper.pub_shm.heartbeat();
                if mapper.pub_shm.hub_restarted() {
                    return Ended::HubRestarted;
                }
            }
            event = events.recv() => match event {
                Some(event) => on_event(event, symbols, mapper, rest).await,
                None => return Ended::Finished,
            },
        }
    }
}

async fn on_event(event: WsEvent, symbols: &[String], mapper: &mut BinanceMapper, rest: &Rest) {
    match event {
        WsEvent::Connected => {
            mapper.reset_all_books();
            mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
            for sym in symbols {
                load_snapshot(sym, mapper, rest).await;
            }
            mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
            mapper.pub_shm.emit_status(SourceStatus::Online);
        }
        WsEvent::Text(text) => {
            if let Some(sym) = mapper.on_ws_text(&text) {
                if load_snapshot(&sym, mapper, rest).await {
                    mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                }
            }
        }
        WsEvent::Binary(_) => {}
        WsEvent::Disconnected(_) => {
            mapper.reset_all_books();
            mapper.pub_shm.emit_status(SourceStatus::Stale);
        }
    }
}

/// Fetch the order book of `sym` and publish it. Returns whether that worked.
async fn load_snapshot(sym: &str, mapper: &mut BinanceMapper, rest: &Rest) -> bool {
    match rest.depth_snapshot(sym).await {
        Ok(snapshot) => {
            mapper.on_rest_snapshot(sym, snapshot.last_update_id, &snapshot.bids, &snapshot.asks);
            true
        }
        Err(e) => {
            warn!("[binance] snapshot {sym} failed: {e}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_futures_have_a_mark_price_stream() {
        let symbols = ["BTCUSDT".to_owned(), "ETHUSDT".to_owned()];
        assert_eq!(
            stream_url("wss://x/stream", Product::Spot, &symbols),
            "wss://x/stream?streams=btcusdt@depth@100ms/btcusdt@aggTrade/ethusdt@depth@100ms/ethusdt@aggTrade"
        );
        assert_eq!(
            stream_url("wss://x/stream", Product::Usdm, &symbols[..1]),
            "wss://x/stream?streams=btcusdt@depth@100ms/btcusdt@aggTrade/btcusdt@markPrice@1s"
        );
    }
}
