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

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    apply_listing, build_rest_client, changed_topics, first_listing, init_stderr_logger, listed,
    replay, run_feed, run_selecting_feed, statuses, unless_stopped, watch_statuses,
    CryptoShmPublisher, Ended, Feed, Listed, ManagedWsConfig, Network, PingStrategy, Selected,
    SelectingFeed, Selection, Watched,
};
use hw_ring::ShmSpscProducer;
use hw_types::SourceId;
use log::info;
use serde_json::json;

use crate::listing::Market;
use crate::mapper::HyperliquidMapper;

/// Published if the user names nothing.
const DEFAULT_COINS: &str = "BTC,ETH,SOL";

const CHANNELS: [&str; 4] = ["l2Book", "trades", "bbo", "activeAssetCtx"];

/// The exchange allows 1000 subscriptions for all connections of an IP address.
const MAX_COINS: usize = 1000 / CHANNELS.len();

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
    /// Without them and without `--select`: `BTC,ETH,SOL`.
    #[arg(long)]
    coins: Option<String>,
    /// Comma-separated patterns, also for coins that are listed later: `*` for perpetuals,
    /// `@*` and `*/USDC` for spot, `xyz:*` for those of a builder.
    #[arg(long, requires = "max_instruments")]
    select: Option<String>,
    /// The most coins to publish with `--select`.
    #[arg(long)]
    max_instruments: Option<usize>,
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
    if let (Some(patterns), Some(max), None) = (&cli.select, cli.max_instruments, &cli.replay) {
        let names = coin_names(cli.coins.as_deref().unwrap_or_default());
        let selection = Selection::from_lists(names, coin_names(patterns), max)?;
        return run_selecting(cli, net, selection).await;
    }
    let coins = cli.coins.as_deref().unwrap_or(DEFAULT_COINS);
    let requested = coin_names(coins);
    if requested.is_empty() {
        bail!("--coins must contain at least one coin");
    }
    if let Some(path) = &cli.replay {
        return replay_file(cli, &requested, path);
    }

    let (ws_url, rest_base) = endpoints(net);
    let client = build_rest_client(10)?;
    let ask = || listing::fetch(&client, rest_base, &requested);
    let Some(found) = unless_stopped(listed("hl", &requested, ask)).await else {
        return Ok(Ended::Finished);
    };
    if found.is_empty() {
        bail!("the exchange lists none of --coins {coins}");
    }
    if found.len() > MAX_COINS {
        bail!("Hyperliquid allows subscriptions for at most {MAX_COINS} coins from one address");
    }
    // Only now, because an open ring needs heartbeats.
    let mut feed = HyperliquidFeed::new(open_mapper(cli)?);
    let register =
        |(name, entry): &(String, Listed)| entry.watched(name, feed.register(name, entry));
    let watched: Vec<Watched> = found.iter().map(register).collect();
    feed.coins = found.into_iter().map(|(name, _)| name).collect();
    info!("[hl] network={net:?} registered {} coins", feed.coins.len());

    let names = feed.coins.clone();
    let every = listing::interval(&names);
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move { Ok(statuses(listing::fetch(&client, rest_base, &names).await?)) }
    };
    let statuses = watch_statuses("hl", every, watched, ask_again);
    Ok(run_feed(&mut feed, ws_config(ws_url), statuses).await)
}

/// Publish what the patterns choose, and follow the changes of the exchange's list.
async fn run_selecting(cli: &Cli, net: Network, selection: Selection) -> Result<Ended> {
    if cli.max_instruments > Some(MAX_COINS) {
        bail!("Hyperliquid allows subscriptions for at most {MAX_COINS} coins from one address");
    }
    let terms = selection.terms();
    let is_open = |term: &String| matches!(Market::of(term), Market::Builder(b) if b.contains('*'));
    if terms.iter().any(is_open) {
        bail!("--select must name the builder, such as xyz:*");
    }
    let every = listing::interval(&terms);
    let (ws_url, rest_base) = endpoints(net);
    let client = build_rest_client(10)?;
    let ask = move || {
        let (client, terms) = (client.clone(), terms.clone());
        async move {
            let listing = listing::fetch(&client, rest_base, &terms).await?;
            Ok(listing::chosen(listing, &terms))
        }
    };
    let Some(listing) = unless_stopped(first_listing("hl", &ask)).await else {
        return Ok(Ended::Finished);
    };
    // Only now, because an open ring needs heartbeats.
    let mut feed = HyperliquidFeed::new(open_mapper(cli)?);
    feed.selected = Selected::new("hl", selection);
    // Everything is subscribed to after the connect.
    drop(apply_listing(&mut feed, listing));
    info!("[hl] network={net:?} selected {} coins", feed.coins.len());
    let listings = feed.selected.watch_listings(every, ask);
    Ok(run_selecting_feed(&mut feed, ws_config(ws_url), listings).await)
}

/// Comma-separated names. Unlike other exchanges this one has names with lower-case letters.
fn coin_names(names: &str) -> Vec<String> {
    let names = names.split(',').map(str::trim);
    names.filter(|s| !s.is_empty()).map(str::to_owned).collect()
}

fn ws_config(url: &str) -> ManagedWsConfig {
    let ping = PingStrategy::TextFrame(r#"{"method":"ping"}"#.into());
    let mut ws = ManagedWsConfig::new("hyperliquid", url, ping);
    ws.ping_interval = Duration::from_secs(25);
    ws
}

fn open_mapper(cli: &Cli) -> Result<HyperliquidMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::HyperliquidPerp);
    Ok(HyperliquidMapper::new(cli.book_depth, pub_shm))
}

fn replay_file(cli: &Cli, coins: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli)?;
    for coin in coins {
        mapper.register_coin(coin, 2, 5);
    }
    replay(&mut HyperliquidFeed::new(mapper), path)?;
    Ok(Ended::Finished)
}

struct HyperliquidFeed {
    mapper: HyperliquidMapper,
    selected: Selected,
    coins: Vec<String>,
}

impl HyperliquidFeed {
    fn new(mapper: HyperliquidMapper) -> Self {
        Self {
            mapper,
            selected: Selected::nothing("hl"),
            coins: Vec::new(),
        }
    }
}

impl Feed for HyperliquidFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    /// Nothing to forget: every message has the whole book.
    fn reset_books(&mut self) {}

    fn subscriptions(&mut self) -> Vec<String> {
        requests("subscribe", &self.coins)
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        self.mapper.on_ws_text(text);
        Vec::new()
    }
}

impl SelectingFeed for HyperliquidFeed {
    fn selected(&mut self) -> &mut Selected {
        &mut self.selected
    }

    fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        let (px, qty) = (listed.px_decimals, listed.qty_decimals);
        let local_id = self.mapper.register_coin(name, px, qty);
        self.mapper.pub_shm.emit_listed(local_id, &listed.refs);
        local_id
    }

    fn forget(&mut self, name: &str) {
        self.mapper.forget(name);
    }

    fn resubscribe(&mut self) -> Vec<String> {
        let before = std::mem::replace(&mut self.coins, self.selected.names());
        let (new, ended) = changed_topics(&before, &self.coins);
        let mut changes = requests("unsubscribe", &ended);
        changes.extend(requests("subscribe", &new));
        changes
    }
}

/// The exchange takes one channel of one coin at a time.
fn requests(method: &str, coins: &[String]) -> Vec<String> {
    let of = |coin| {
        CHANNELS.map(|channel| {
            let subscription = json!({"type": channel, "coin": coin});
            json!({"method": method, "subscription": subscription}).to_string()
        })
    };
    coins.iter().flat_map(of).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_crypto::TradingStatus;

    #[test]
    fn subscriptions_follow_the_list() {
        let listing = |names: &[&str]| {
            let status = TradingStatus::Trading;
            let listed = Listed::new("0.1", "1").unwrap().with_status(status);
            let of = |name: &&str| ((*name).to_owned(), listed.clone());
            names.iter().map(of).collect::<hw_crypto::Listing>()
        };
        let shm = CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp);
        let mut feed = HyperliquidFeed::new(HyperliquidMapper::new(20, shm));
        let selection = Selection::from_lists(Vec::new(), coin_names(" k*,"), 10).unwrap();
        feed.selected = Selected::new("hl", selection);
        drop(apply_listing(&mut feed, listing(&["BTC", "kPEPE"])));
        assert_eq!(feed.subscriptions().len(), 4);

        let sent = apply_listing(&mut feed, listing(&["kBONK"]));
        assert_eq!(sent.len(), 4);
        let first = r#"{"method":"subscribe","subscription":{"coin":"kBONK","type":"l2Book"}}"#;
        assert_eq!(sent[0], first);
        let sent = apply_listing(&mut feed, listing(&["kBONK"]));
        assert_eq!(sent.len(), 4);
        let first = r#"{"method":"unsubscribe","subscription":{"coin":"kPEPE","type":"l2Book"}}"#;
        assert_eq!(sent[0], first);
        assert_eq!(feed.coins, ["kBONK"]);
    }
}
