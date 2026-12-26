#![forbid(unsafe_code)]

//! `hw-adapter-hyperliquid` — isolated Hyperliquid public market-data adapter for Highway.
//!
//! Uses abbreviated canonical exchange prefix `HL`:
//! - Perps: `HL.PERP.<COIN>` (e.g. `HL.PERP.BTC`)
//! - Spot:  `HL.SPOT.<SYM>`  (e.g. `HL.SPOT.PURR_USDC`)
//! - HIP-3: `HL.HIP3.<DEX_COIN>` (e.g. `HL.HIP3.XYZ_BRENTOIL`)
//!
//! Fixes all legacy adapter bugs:
//! - Managed WS reconnect + 25s `{"method":"ping"}` + read-idle watchdog
//! - `bbo` supports `[Option<Level>; 2]` (no crash on one-sided null books)
//! - `activeAssetCtx` emits real `oraclePx` as `KEY_INDEX_PRICE` (not `allMids`)
//! - Full mainnet & testnet (`api.hyperliquid-testnet.xyz`) support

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

mod listing;
mod mapper;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    build_rest_client, init_stderr_logger, run_managed_ws, watch_statuses, CryptoShmPublisher,
    ListedStatuses, ManagedWsConfig, Network, PingStrategy, Watched, WsEvent, REPLAY_PATIENCE,
    STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;
use hw_types::{SourceId, SourceStatus};
use log::info;
use serde_json::json;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::mapper::HyperliquidMapper;

const CHANNELS: [&str; 4] = ["l2Book", "trades", "bbo", "activeAssetCtx"];

/// The exchange allows 1000 subscriptions for all connections of an IP address.
const MAX_COINS: usize = 1000 / CHANNELS.len();

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
enum Ended {
    Finished,
    StartOver,
}

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-hyperliquid",
    about = "Isolated Hyperliquid (HL) Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-hyperliquid.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated Hyperliquid coins (e.g. `BTC,ETH,SOL` or `PURR/USDC` or `xyz:BRENTOIL`).
    #[arg(long, default_value = "BTC,ETH,SOL")]
    coins: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn endpoints(net: Network) -> (&'static str, &'static str) {
    if net.is_sandbox() {
        (
            "wss://api.hyperliquid-testnet.xyz/ws",
            "https://api.hyperliquid-testnet.xyz",
        )
    } else {
        (
            "wss://api.hyperliquid.xyz/ws",
            "https://api.hyperliquid.xyz",
        )
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::StartOver {
        info!("[hyperliquid] starting over with hw-core");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let net = Network::parse(&cli.network);
    let requested: Vec<String> = cli
        .coins
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if requested.is_empty() {
        bail!("--coins must contain at least one coin");
    }

    if let Some(path) = &cli.replay {
        replay(path, &requested, &mut open_mapper(cli)?)?;
        return Ok(Ended::Finished);
    }

    let (ws_url, rest_base) = endpoints(net);
    let client = build_rest_client(10)?;
    let listed = tokio::select! {
        // CANCEL-SAFE: nothing has been sent to `hw-core` yet.
        _ = tokio::signal::ctrl_c() => return Ok(Ended::Finished),
        listed = listing::fetch(&client, rest_base, &requested) => listed,
    };
    if listed.is_empty() {
        bail!("the exchange lists none of --coins {}", cli.coins);
    }
    if listed.len() > MAX_COINS {
        bail!("Hyperliquid allows subscriptions for at most {MAX_COINS} coins from one address");
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli)?;
    let mut coins = Vec::with_capacity(listed.len());
    let mut watched = Vec::with_capacity(listed.len());
    for (coin, decimals) in listed {
        let local_id = mapper.register_coin(&coin, decimals.px, decimals.qty);
        let status = decimals.status;
        mapper.pub_shm.emit_listed(local_id, &[status.pair()]);
        coins.push(coin.clone());
        watched.push(Watched {
            name: coin,
            local_id,
            status,
        });
    }
    info!("[hl] network={:?} registered {} coins", net, coins.len());

    let names = coins.clone();
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move { listing::fetch_statuses(&client, rest_base, &names).await }
    };
    let statuses = watch_statuses("hl", STATUS_INTERVAL, watched, ask_again);
    Ok(stream(ws_url, &coins, &mut mapper, statuses).await)
}

/// Connect to the exchange and publish what it sends.
async fn stream(
    ws_url: &str,
    coins: &[String],
    mapper: &mut HyperliquidMapper,
    statuses: UnboundedReceiver<ListedStatuses>,
) -> Ended {
    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let mut ws_cfg = ManagedWsConfig::new(
        "hyperliquid",
        ws_url,
        PingStrategy::TextFrame(r#"{"method":"ping"}"#.into()),
    );
    ws_cfg.ping_interval = Duration::from_secs(25);
    tokio::spawn(run_managed_ws(ws_cfg, Arc::clone(&shutdown), ev_tx, out_rx));

    let ended = publish(coins, mapper, ev_rx, statuses, &out_tx).await;
    // ORDERING: a plain stop flag for the websocket task; no other data goes with it.
    shutdown.store(true, Ordering::Relaxed);
    ended
}

fn open_mapper(cli: &Cli) -> Result<HyperliquidMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::HyperliquidPerp);
    Ok(HyperliquidMapper::new(cli.book_depth, pub_shm))
}

/// Publish the recorded messages of a file, one per line.
fn replay(path: &Path, coins: &[String], mapper: &mut HyperliquidMapper) -> Result<()> {
    for coin in coins {
        mapper.register_coin(coin, 2, 5);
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

/// Publish what the websocket delivers until `hw-core` restarts or the user stops it.
async fn publish(
    coins: &[String],
    mapper: &mut HyperliquidMapper,
    mut events: UnboundedReceiver<WsEvent>,
    mut statuses: UnboundedReceiver<ListedStatuses>,
    outbound: &UnboundedSender<String>,
) -> Ended {
    let mut heartbeat = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            // CANCEL-SAFE: `ctrl_c`, `tick` and `recv` lose nothing when another branch wins.
            _ = tokio::signal::ctrl_c() => return Ended::Finished,
            _ = heartbeat.tick() => {
                mapper.pub_shm.heartbeat();
                if mapper.pub_shm.must_start_over() {
                    return Ended::StartOver;
                }
            }
            Some(answer) = statuses.recv() => mapper.pub_shm.emit_statuses(&answer),
            event = events.recv() => match event {
                Some(event) => on_event(event, coins, mapper, outbound),
                None => return Ended::Finished,
            },
        }
    }
}

fn on_event(
    event: WsEvent,
    coins: &[String],
    mapper: &mut HyperliquidMapper,
    outbound: &UnboundedSender<String>,
) {
    match event {
        WsEvent::Connected => {
            mapper.pub_shm.connected();
            mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
            subscribe(coins, outbound);
            mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
            mapper.pub_shm.emit_status(SourceStatus::Online);
        }
        WsEvent::Text(text) => mapper.on_ws_text(&text),
        WsEvent::Binary(_) => {}
        WsEvent::Disconnected(_) => mapper.pub_shm.connection_lost(true),
    }
}

fn subscribe(coins: &[String], outbound: &UnboundedSender<String>) {
    for coin in coins {
        for sub_type in CHANNELS {
            let request = json!({
                "method": "subscribe",
                "subscription": { "type": sub_type, "coin": coin }
            });
            // Fails only once the websocket task has ended, which ends the session too.
            drop(outbound.send(request.to_string()));
        }
    }
}
