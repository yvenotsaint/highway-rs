#![forbid(unsafe_code)]

//! `hw-adapter-binance` — isolated Binance public market-data adapter for Highway.
//!
//! Supports `spot`, `usdm`, and `coinm` across `mainnet` and `testnet`:
//! - One connection for every 25 symbols, two for `usdm`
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
    init_stderr_logger, run_managed_ws, watch_statuses, CryptoShmPublisher, ManagedWsConfig,
    Network, PingStrategy, Watched, WsEvent, REPLAY_PATIENCE, STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;
use log::info;
use serde_json::json;
use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::mapper::BinanceMapper;
use crate::product::{Endpoints, Product};
use crate::rest::{Rest, Steps};
use crate::session::{Ended, Link, Session, GROUP};

const DEPTH: &str = "depth@100ms";
const TRADES: &str = "aggTrade";
const MARK_PRICE: &str = "markPrice@1s";
const STATISTICS: &str = "ticker";

/// The changes of all contracts. Spot has no such stream.
const CONTRACT_INFO: &str = "!contractInfo";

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
    while run(&cli).await? == Ended::StartOver {
        info!("[binance] starting over with hw-core");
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
    let register = |(sym, steps): &(String, Steps)| steps.register(sym, &mut mapper);
    let watched: Vec<Watched> = listed.iter().map(register).collect();
    let symbols: Vec<String> = listed.into_iter().map(|(sym, _)| sym).collect();
    info!(
        "[binance] product={:?} network={:?} registered {} symbols",
        product,
        net,
        symbols.len()
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    let events = open_streams(product, &product.endpoints(net), &symbols, &shutdown);
    let session = Session::new(mapper, rest, product, &symbols);
    let status_rest = Arc::new(Rest::new(product, product.endpoints(net))?);
    let ask_again = move || {
        let (source, names) = (Arc::clone(&status_rest), symbols.clone());
        async move { source.statuses(&names).await }
    };
    let statuses = watch_statuses("binance", STATUS_INTERVAL, watched, ask_again);
    let ended = session.run(events, statuses).await;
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

/// The request for these streams of all symbols. In the address there is only room for a few
/// hundred.
fn subscribe(symbols: &[String], names: &[&str], has_contracts: bool) -> String {
    let of = |sym: &String| {
        let lower = sym.to_ascii_lowercase();
        names.iter().map(move |name| format!("{lower}@{name}"))
    };
    let mut streams: Vec<String> = symbols.iter().flat_map(of).collect();
    if has_contracts {
        streams.push(CONTRACT_INFO.to_owned());
    }
    json!({"method": "SUBSCRIBE", "params": streams, "id": 1}).to_string()
}

/// Connect to the exchange for each group of symbols, twice if it has another address for trades
/// and mark prices.
fn open_streams(
    product: Product,
    endpoints: &Endpoints,
    symbols: &[String],
    shutdown: &Arc<AtomicBool>,
) -> UnboundedReceiver<(Link, WsEvent)> {
    let (events, received) = mpsc::unbounded_channel();
    let open = |link: Link, url: &str, subscribe: String| {
        let kind = if link.is_market { "-market" } else { "" };
        let name = format!("binance-{product:?}{kind}-{}", link.group);
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let config = ManagedWsConfig::new(name, url, PingStrategy::ControlPing);
        tokio::spawn(run_managed_ws(
            config,
            Arc::clone(shutdown),
            events_tx,
            outbound_rx,
        ));
        let events = events.clone();
        tokio::spawn(async move {
            while let Some(event) = events_rx.recv().await {
                let is_new = matches!(event, WsEvent::Connected);
                // Each fails only once the websocket task or the session has ended.
                if (is_new && outbound.send(subscribe.clone()).is_err())
                    || events.send((link, event)).is_err()
                {
                    return;
                }
            }
        });
    };
    for (group, members) in symbols.chunks(GROUP).enumerate() {
        let link = |is_market| Link { group, is_market };
        let books: &[&str] = match product {
            Product::Usdm => &[DEPTH],
            Product::Spot => &[DEPTH, TRADES, STATISTICS],
            Product::Coinm => &[DEPTH, TRADES, MARK_PRICE, STATISTICS],
        };
        open(
            link(false),
            endpoints.ws_base,
            subscribe(members, books, product == Product::Coinm),
        );
        if let Some(market) = endpoints.market_ws_base {
            let streams = subscribe(members, &[TRADES, MARK_PRICE, STATISTICS], true);
            open(link(true), market, streams);
        }
    }
    received
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fault in an earlier version: the streams were in the address, which got too long.
    #[test]
    fn the_streams_of_all_symbols_are_in_one_request() {
        let symbols = ["BTCUSDT".to_owned(), "ETHUSDT".to_owned()];
        assert_eq!(
            subscribe(&symbols, &[DEPTH, TRADES], false),
            r#"{"id":1,"method":"SUBSCRIBE","params":["btcusdt@depth@100ms","btcusdt@aggTrade","ethusdt@depth@100ms","ethusdt@aggTrade"]}"#
        );
        assert_eq!(
            subscribe(&symbols[..1], &[STATISTICS], true),
            r#"{"id":1,"method":"SUBSCRIBE","params":["btcusdt@ticker","!contractInfo"]}"#
        );
    }
}
