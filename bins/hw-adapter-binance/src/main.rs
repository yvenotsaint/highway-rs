#![forbid(unsafe_code)]

//! `hw-adapter-binance` — isolated Binance public market-data adapter for Highway.
//!
//! Supports `spot`, `usdm`, `coinm` and `option` across `mainnet` and `testnet`:
//! - One connection for every 25 symbols, two for `usdm`; for options one for every 100, and one
//!   for all mark prices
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
mod streams;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    first_listing, init_stderr_logger, parse_names, unless_stopped, watch_statuses,
    CryptoShmPublisher, Network, Selected, Selection, Watched, WsEvent, REPLAY_PATIENCE,
};
use hw_ring::ShmSpscProducer;
use log::{info, warn};
use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::mapper::BinanceMapper;
use crate::product::Product;
use crate::rest::{Rest, Steps};
use crate::session::{Ended, Session};
use crate::streams::{Link, Streams};

/// Published if the user names nothing.
const DEFAULT_SYMBOLS: &str = "BTCUSDT,ETHUSDT";

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-binance",
    about = "Isolated Binance Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-binance.ring")]
    shm_path: PathBuf,
    /// `spot`, `usdm`, `coinm` or `option`.
    #[arg(long, default_value = "usdm")]
    product: String,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated Binance symbols. Without them and without `--select`: `BTCUSDT,ETHUSDT`.
    #[arg(long)]
    symbols: Option<String>,
    /// Comma-separated patterns such as `ETH*`, also for symbols that are listed later.
    #[arg(long, requires = "max_instruments")]
    select: Option<String>,
    /// The most symbols to publish with `--select`.
    #[arg(long)]
    max_instruments: Option<usize>,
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
    while run(&cli).await? == Ended::StartOver {
        info!("[binance] starting over with hw-core");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let product = Product::parse(&cli.product)?;
    let net = Network::parse(&cli.network);
    if let (Some(patterns), Some(max), None) = (&cli.select, cli.max_instruments, &cli.replay) {
        let names = cli.symbols.as_deref().unwrap_or_default();
        let mut selection = Selection::new(names, patterns, max)?;
        if product == Product::Spot {
            // Thousands of old pairs stay on its list, as halted.
            selection = selection.without_halted();
        }
        return run_selecting(cli, product, net, selection).await;
    }
    let listed_names = cli.symbols.as_deref().unwrap_or(DEFAULT_SYMBOLS);
    let requested = parse_names(listed_names);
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
        bail!("the exchange lists none of --symbols {listed_names}");
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli, product)?;
    let register = |(sym, steps): &(String, Steps)| steps.register(sym, &mut mapper);
    let watched: Vec<Watched> = listed.iter().map(register).collect();
    let symbols: Vec<String> = listed.into_iter().map(|(sym, _)| sym).collect();
    info!(
        "[binance] product={:?} network={:?} registered {} symbols",
        product,
        net,
        symbols.len()
    );

    let (session, events) = open_session(cli, product, net, mapper, &symbols)?;
    let rest = Arc::new(rest);
    let ask_again = move || {
        let (source, names) = (Arc::clone(&rest), symbols.clone());
        async move { source.statuses(&names).await }
    };
    let statuses = watch_statuses("binance", product.status_interval(), watched, ask_again);
    let no_listings = mpsc::unbounded_channel().1;
    Ok(session.run(events, statuses, no_listings).await)
}

/// Publish what the patterns choose, and follow the changes of the exchange's list.
async fn run_selecting(
    cli: &Cli,
    product: Product,
    net: Network,
    selection: Selection,
) -> Result<Ended> {
    let source = Arc::new(Rest::new(product, product.endpoints(net))?);
    let ask = move || {
        let all = Arc::clone(&source);
        async move { all.all_listed().await }
    };
    let Some(listing) = unless_stopped(first_listing("binance", &ask)).await else {
        return Ok(Ended::Finished);
    };
    // Only now, because an open ring needs heartbeats.
    let mapper = open_mapper(cli, product)?;
    let (mut session, events) = open_session(cli, product, net, mapper, &[])?;
    session.selected = Selected::new("binance", selection);
    session.on_listing(listing);
    let count = session.selected.names().len();
    info!("[binance] product={product:?} network={net:?} selected {count} symbols");
    let listings = session
        .selected
        .watch_listings(product.status_interval(), ask);
    let no_statuses = mpsc::unbounded_channel().1;
    Ok(session.run(events, no_statuses, listings).await)
}

/// Connect for the registered `symbols`. Also returns what the connections deliver.
fn open_session(
    cli: &Cli,
    product: Product,
    net: Network,
    mut mapper: BinanceMapper,
    symbols: &[String],
) -> Result<(Session, UnboundedReceiver<(Link, WsEvent)>)> {
    let mut rest = Rest::new(product, product.endpoints(net))?;
    let (mut streams, events) = Streams::new(product, product.endpoints(net));
    streams.whole_levels = product.whole_levels(cli.book_depth);
    if streams.whole_levels < Some(cli.book_depth) && product == Product::Option {
        warn!("[binance] the order books of options have at most 20 levels");
    }
    if streams.whole_levels.is_some() {
        mapper.has_whole_books = true;
        rest = rest.with_small_snapshots();
    }
    Ok((Session::new(mapper, rest, streams, symbols), events))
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
        mapper.register_symbol(sym, 2, 3, Some(1), Some(1), false);
    }
    let file = File::open(path)?;
    mapper.pub_shm.offline();
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if !line.trim().is_empty() {
            mapper.on_ws_text(&line);
            mapper.pub_shm.flush(REPLAY_PATIENCE);
        }
    }
    mapper.pub_shm.heartbeat();
    Ok(())
}
