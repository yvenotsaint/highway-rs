#![forbid(unsafe_code)]

//! `hw-adapter-okx` — isolated OKX v5 public market-data adapter for Highway.
//!
//! Fixes all legacy OKX MD gaps:
//! - Literal text `"ping"` / `"pong"` keepalive (not `{"op":"ping"}`)
//! - Full `books` snapshot + update state machine with `prevSeqId`/`seqId` continuity AND
//!   IEEE CRC32 `checksum` verification (automatic unsubscribe/resubscribe on mismatch)
//! - Full demo/simulated trading (`wss://wspap.okx.com/ws/v5/public` + `x-simulated-trading: 1`)
//! - `funding-rate` uses frame `ts` (not future `fundingTime`)
//! - `opt-summary` emits full Options Greeks & IV (`DELTA`, `GAMMA`, `VEGA`, `THETA`, `MARK_IV`, `BID_IV`, `ASK_IV`)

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
mod product;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    build_rest_client, init_stderr_logger, listed, parse_names, replay, run_feed, statuses,
    unless_stopped, watch_statuses, CryptoShmPublisher, Ended, Feed, Listed, ManagedWsConfig,
    Network, PingStrategy, TradingStatus, Watched, STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;

use log::info;
use serde_json::{json, Value};

use crate::mapper::OkxMapper;
use crate::product::InstType;

const OKX_REST: &str = "https://www.okx.com";

/// A recording does not have the list of instruments.
const REPLAYED: Listed = Listed {
    px_decimals: 1,
    qty_decimals: 4,
    refs: Vec::new(),
    is_dated: false,
    status: TradingStatus::Unknown,
};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-okx",
    about = "Isolated OKX v5 Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-okx.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "SWAP")]
    inst_type: String,
    #[arg(long, default_value = "demo")]
    network: String,
    /// Comma-separated OKX instIds (e.g. `BTC-USDT-SWAP,ETH-USDT-SWAP`).
    #[arg(long, default_value = "BTC-USDT-SWAP,ETH-USDT-SWAP")]
    symbols: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn ws_url(net: Network) -> &'static str {
    if net.is_sandbox() {
        "wss://wspap.okx.com/ws/v5/public"
    } else {
        "wss://ws.okx.com/ws/v5/public"
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::StartOver {
        info!("[okx] starting over with hw-core");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let inst_type = InstType::parse(&cli.inst_type)?;
    let net = Network::parse(&cli.network);
    let requested = parse_names(&cli.symbols);
    if requested.is_empty() {
        bail!("--symbols must contain at least one instId");
    }
    if let Some(path) = &cli.replay {
        return replay_file(cli, inst_type, &requested, path);
    }

    let client = build_rest_client(10)?;
    let ask = || listing::fetch(&client, OKX_REST, net, inst_type, &requested);
    let Some(found) = unless_stopped(listed("okx", &requested, ask)).await else {
        return Ok(Ended::Finished);
    };
    if found.is_empty() {
        bail!("the exchange lists none of --symbols {}", cli.symbols);
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli, inst_type)?;
    let register =
        |(name, entry): &(String, Listed)| entry.watched(name, mapper.register(name, entry));
    let watched: Vec<Watched> = found.iter().map(register).collect();
    let names: Vec<String> = found.into_iter().map(|(name, _)| name).collect();
    info!(
        "[okx] inst_type={inst_type:?} network={net:?} registered {} symbols",
        names.len()
    );

    // OKX wants the bare word "ping".
    let ping = PingStrategy::TextFrame("ping".into());
    let ws = ManagedWsConfig::new(format!("okx-{inst_type:?}"), ws_url(net), ping);
    let args = subscription_args(inst_type, &names);
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move {
            let listing = listing::fetch(&client, OKX_REST, net, inst_type, &names).await?;
            Ok(statuses(listing))
        }
    };
    let statuses = watch_statuses("okx", STATUS_INTERVAL, watched, ask_again);
    Ok(run_feed(&mut OkxFeed { mapper, args }, ws, statuses).await)
}

fn replay_file(cli: &Cli, inst_type: InstType, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli, inst_type)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    let args = Vec::new();
    replay(&mut OkxFeed { mapper, args }, path)?;
    Ok(Ended::Finished)
}

fn open_mapper(cli: &Cli, inst_type: InstType) -> Result<OkxMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, inst_type.source_id());
    Ok(OkxMapper::new(inst_type, cli.book_depth, pub_shm))
}

fn subscription_args(inst_type: InstType, symbols: &[String]) -> Vec<Value> {
    let mut args = Vec::new();
    for sym in symbols {
        args.push(json!({"channel": "books", "instId": sym}));
        args.push(json!({"channel": "trades", "instId": sym}));
        args.push(json!({"channel": "tickers", "instId": sym}));
        if inst_type != InstType::Spot {
            args.push(json!({"channel": "mark-price", "instId": sym}));
            args.push(json!({"channel": "open-interest", "instId": sym}));
        }
        // Some futures have a funding rate too, the X-Perps. For the others nothing comes.
        if matches!(inst_type, InstType::Swap | InstType::Futures) {
            args.push(json!({"channel": "funding-rate", "instId": sym}));
        }
    }
    let indices: BTreeSet<&str> = symbols.iter().map(|name| listing::index_of(name)).collect();
    for index in indices {
        args.push(json!({"channel": "index-tickers", "instId": index}));
    }
    if inst_type == InstType::Option {
        for family in listing::families(symbols) {
            args.push(json!({"channel": "opt-summary", "instFamily": family}));
        }
    }
    // Changes of the state. The exchange sends them for the whole market.
    args.push(json!({"channel": "instruments", "instType": inst_type.api_name()}));
    args
}

struct OkxFeed {
    mapper: OkxMapper,
    args: Vec<Value>,
}

impl Feed for OkxFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    fn subscriptions(&mut self) -> Vec<String> {
        let chunks = self.args.chunks(20);
        chunks.map(|args| request("subscribe", args)).collect()
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        let Some(name) = self.mapper.on_ws_text(text) else {
            return Vec::new();
        };
        let args = [json!({"channel": "books", "instId": name})];
        vec![request("unsubscribe", &args), request("subscribe", &args)]
    }
}

fn request(op: &str, args: &[Value]) -> String {
    json!({"op": op, "args": args}).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::SourceId;

    #[test]
    fn asks_for_every_channel_and_for_a_book_with_a_gap() {
        let symbols = parse_names("BTC-USDT-SWAP,ETH-USDT-SWAP");
        let mut feed = feed(InstType::Swap, &symbols);
        // Six channels each, two indices and the states.
        assert_eq!(feed.args.len(), 15);
        assert_eq!(feed.subscriptions().len(), 1);
        assert!(feed.subscriptions()[0]
            .starts_with(r#"{"args":[{"channel":"books","instId":"BTC-USDT-SWAP"},"#));
        let book = |action: &str, previous: i64| {
            let data = json!([{"bids": [], "asks": [], "seqId": 10, "prevSeqId": previous}]);
            json!({"arg": {"channel": "books", "instId": symbols[0]}, "action": action, "data": data}).to_string()
        };
        assert!(feed.on_text(&book("snapshot", -1)).is_empty());
        assert_eq!(
            feed.on_text(&book("update", 5)),
            ["unsubscribe", "subscribe"].map(|op| format!(
                r#"{{"args":[{{"channel":"books","instId":"BTC-USDT-SWAP"}}],"op":"{op}"}}"#
            ))
        );
    }

    #[test]
    fn options_have_a_summary_of_their_family() {
        let feed = feed(InstType::Option, &parse_names("BTC-USD-261225-50000-C"));
        assert_eq!(feed.args.len(), 8);
        assert_eq!(
            feed.args[6..],
            [
                json!({"channel": "opt-summary", "instFamily": "BTC-USD"}),
                json!({"channel": "instruments", "instType": "OPTION"})
            ]
        );
    }

    #[test]
    fn futures_of_two_families_ask_for_their_index_once() {
        let feed = feed(
            InstType::Futures,
            &parse_names("BTC-USD-270129,BTC-USD_UM-270129"),
        );
        let indices: Vec<_> = feed
            .args
            .iter()
            .filter(|arg| arg["channel"] == "index-tickers")
            .collect();
        assert_eq!(
            indices,
            [&json!({"channel": "index-tickers", "instId": "BTC-USD"})]
        );
    }

    fn feed(inst_type: InstType, symbols: &[String]) -> OkxFeed {
        let shm = CryptoShmPublisher::in_memory(SourceId::OkxDeriv);
        let mut mapper = OkxMapper::new(inst_type, 20, shm);
        for symbol in symbols {
            mapper.register(symbol, &REPLAYED);
        }
        OkxFeed {
            mapper,
            args: subscription_args(inst_type, symbols),
        }
    }
}
