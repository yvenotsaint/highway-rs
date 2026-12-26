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
mod session;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    init_stderr_logger, run_managed_ws, CryptoShmPublisher, ManagedWsConfig, Network, PingStrategy,
};
use hw_ring::ShmSpscProducer;
use log::info;
use tokio::sync::mpsc;

use crate::mapper::BinanceMapper;
use crate::product::{Endpoints, Product};
use crate::rest::Rest;
use crate::session::{Ended, Session, Stream, Streams};

const DEPTH: &str = "depth@100ms";
const TRADES: &str = "aggTrade";
const MARK_PRICE: &str = "markPrice@1s";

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
    let mut requested: Vec<String> = Vec::new();
    for sym in cli.symbols.split(',') {
        let sym = sym.trim().to_ascii_uppercase();
        if !sym.is_empty() && !requested.contains(&sym) {
            requested.push(sym);
        }
    }
    if requested.is_empty() {
        bail!("--symbols must contain at least one symbol");
    }

    if let Some(path) = &cli.replay {
        replay(path, &requested, &mut open_mapper(cli, product)?)?;
        return Ok(Ended::Finished);
    }

    let rest = Rest::new(product, product.endpoints(net))?;
    let listed = tokio::select! {
        // CANCEL-SAFE: nothing has been sent to `hw-core` yet.
        _ = tokio::signal::ctrl_c() => return Ok(Ended::Finished),
        listed = rest.listed_symbols(&requested) => listed,
    };
    if listed.is_empty() {
        bail!("the exchange lists none of --symbols {}", cli.symbols);
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli, product)?;
    for (sym, steps) in &listed {
        steps.register(sym, &mut mapper);
    }
    let symbols: Vec<String> = listed.into_iter().map(|(sym, _)| sym).collect();
    info!(
        "[binance] product={:?} network={:?} registered {} symbols",
        product,
        net,
        symbols.len()
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    let streams = open_streams(product, &product.endpoints(net), &symbols, &shutdown);
    let ended = Session::new(mapper, rest, symbols, &streams)
        .run(streams)
        .await;
    // ORDERING: a plain stop flag for the websocket tasks; no other data goes with it.
    shutdown.store(true, Ordering::Relaxed);
    Ok(ended)
}

fn open_mapper(cli: &Cli, product: Product) -> Result<BinanceMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, product.source_id());
    Ok(BinanceMapper::new(product, cli.book_depth, pub_shm))
}

/// Publish the recorded messages of a file, one per line.
fn replay(path: &Path, symbols: &[String], mapper: &mut BinanceMapper) -> Result<()> {
    for sym in symbols {
        mapper.register_symbol(sym, 2, 3, Some(1), Some(1));
    }
    let file = File::open(path)?;
    mapper.pub_shm.offline();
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
    let names: &[&str] = match product {
        Product::Spot => &[DEPTH, TRADES],
        Product::Usdm | Product::Coinm => &[DEPTH, TRADES, MARK_PRICE],
    };
    combined_url(ws_base, symbols, names)
}

fn combined_url(ws_base: &str, symbols: &[String], names: &[&str]) -> String {
    let mut streams = Vec::new();
    for sym in symbols {
        let lower = sym.to_ascii_lowercase();
        streams.extend(names.iter().map(|name| format!("{lower}@{name}")));
    }
    format!("{ws_base}?streams={}", streams.join("/"))
}

/// Connect to the exchange, twice if it has another address for trades and mark prices.
fn open_streams(
    product: Product,
    endpoints: &Endpoints,
    symbols: &[String],
    shutdown: &Arc<AtomicBool>,
) -> Streams {
    let open = |name: String, url: String| {
        let (events_tx, events) = mpsc::unbounded_channel();
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let config = ManagedWsConfig::new(name, url, PingStrategy::ControlPing);
        tokio::spawn(run_managed_ws(
            config,
            Arc::clone(shutdown),
            events_tx,
            outbound_rx,
        ));
        Stream {
            events,
            _outbound: outbound,
        }
    };
    let name = format!("binance-{product:?}");
    let ws_base = endpoints.ws_base;
    match endpoints.market_ws_base {
        Some(market) => Streams {
            books: open(name.clone(), combined_url(ws_base, symbols, &[DEPTH])),
            market: Some(open(
                format!("{name}-market"),
                combined_url(market, symbols, &[TRADES, MARK_PRICE]),
            )),
        },
        None => Streams {
            books: open(name, stream_url(ws_base, product, symbols)),
            market: None,
        },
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
