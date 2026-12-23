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

mod mapper;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ahash::RandomState;
use anyhow::{bail, Context, Result};
use clap::Parser;
use hashbrown::HashMap;
use hw_crypto::{
    build_rest_client, init_stderr_logger, run_managed_ws, CryptoShmPublisher, ManagedWsConfig,
    Network, PingStrategy, WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::{SourceId, SourceStatus};
use log::{info, warn};
use serde_json::{json, Value};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::mapper::HyperliquidMapper;

/// Decimal places of a quantity when the exchange does not list the coin.
const DEFAULT_QTY_DECIMALS: u8 = 4;

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
enum Ended {
    Finished,
    HubRestarted,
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

/// Register every coin, with the decimal places that the exchange lists for it.
async fn register_coins(
    client: &reqwest::Client,
    rest_base: &str,
    coins: &[String],
    mapper: &mut HyperliquidMapper,
) {
    let listed = match fetch_qty_decimals(client, rest_base).await {
        Ok(listed) => listed,
        Err(e) => {
            warn!("[hl] no list of coins: {e}");
            HashMap::default()
        }
    };
    for coin in coins {
        let qty_decimals = listed.get(coin).copied().unwrap_or_else(|| {
            warn!("[hl] {coin} is not listed; its decimal places are a guess");
            DEFAULT_QTY_DECIMALS
        });
        // Hyperliquid perp price decimals rule: max_decimals(6) - szDecimals (min 1).
        let px_decimals = 6u8.saturating_sub(qty_decimals).max(1);
        mapper.register_coin(coin, px_decimals, qty_decimals);
    }
}

async fn fetch_qty_decimals(
    client: &reqwest::Client,
    rest_base: &str,
) -> reqwest::Result<HashMap<String, u8, RandomState>> {
    let url = format!("{rest_base}/info");
    let request = client.post(&url).json(&json!({"type": "meta"}));
    let meta: Value = request.send().await?.json().await?;
    let universe = meta.get("universe").and_then(Value::as_array);
    Ok(universe
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let name = item.get("name")?.as_str()?;
            let decimals = u8::try_from(item.get("szDecimals")?.as_u64()?).ok()?;
            Some((name.to_string(), decimals))
        })
        .collect())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[hyperliquid] hw-core restarted; starting over");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let net = Network::parse(&cli.network);
    let coins: Vec<String> = cli
        .coins
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if coins.is_empty() {
        bail!("--coins must contain at least one coin");
    }

    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::HyperliquidPerp);
    let mut mapper = HyperliquidMapper::new(cli.book_depth, pub_shm);

    if let Some(path) = &cli.replay {
        replay(path, &coins, &mut mapper)?;
        return Ok(Ended::Finished);
    }

    let (ws_url, rest_base) = endpoints(net);
    let client = build_rest_client(10)?;
    register_coins(&client, rest_base, &coins, &mut mapper).await;
    info!("[hl] network={:?} registered {} coins", net, coins.len());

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

    let ended = publish(&coins, &mut mapper, ev_rx, &out_tx).await;
    // ORDERING: a plain stop flag for the websocket task; no other data goes with it.
    shutdown.store(true, Ordering::Relaxed);
    Ok(ended)
}

/// Publish the recorded messages of a file, one per line.
fn replay(path: &Path, coins: &[String], mapper: &mut HyperliquidMapper) -> Result<()> {
    for coin in coins {
        mapper.register_coin(coin, 2, 5);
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

/// Publish what the websocket delivers until `hw-core` restarts or the user stops it.
async fn publish(
    coins: &[String],
    mapper: &mut HyperliquidMapper,
    mut events: UnboundedReceiver<WsEvent>,
    outbound: &UnboundedSender<String>,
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
            mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
            subscribe(coins, outbound);
            mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
            mapper.pub_shm.emit_status(SourceStatus::Online);
        }
        WsEvent::Text(text) => mapper.on_ws_text(&text),
        WsEvent::Binary(_) => {}
        WsEvent::Disconnected(_) => mapper.pub_shm.emit_status(SourceStatus::Stale),
    }
}

fn subscribe(coins: &[String], outbound: &UnboundedSender<String>) {
    for coin in coins {
        for sub_type in ["l2Book", "trades", "bbo", "activeAssetCtx"] {
            let request = json!({
                "method": "subscribe",
                "subscription": { "type": sub_type, "coin": coin }
            });
            // Fails only once the websocket task has ended, which ends the session too.
            drop(outbound.send(request.to_string()));
        }
    }
}
