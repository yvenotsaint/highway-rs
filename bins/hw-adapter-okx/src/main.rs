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
    apply_listing, build_rest_client, changed_topics, first_listing, init_stderr_logger, listed,
    parse_names, replay, run_feed, run_selecting_feed, statuses, unless_stopped, watch_statuses,
    CryptoShmPublisher, Ended, Feed, Listed, ManagedWsConfig, Network, PingStrategy, Selected,
    SelectingFeed, Selection, TradingStatus, Watched, STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;

use log::info;
use serde_json::{json, Value};

use crate::mapper::OkxMapper;
use crate::product::InstType;

const OKX_REST: &str = "https://www.okx.com";

/// Published if the user names nothing.
const DEFAULT_SYMBOLS: &str = "BTC-USDT-SWAP,ETH-USDT-SWAP";

/// The exchange takes 480 requests in an hour on a connection, of 64 KB each.
const ARGS_PER_REQUEST: usize = 100;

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
    /// Comma-separated OKX instIds. Without them and without `--select`:
    /// `BTC-USDT-SWAP,ETH-USDT-SWAP`.
    #[arg(long)]
    symbols: Option<String>,
    /// Comma-separated patterns such as `BTC-USD-*`, also for instruments that are listed later.
    /// Those of options start with the family.
    #[arg(long, requires = "max_instruments")]
    select: Option<String>,
    /// The most instruments to publish with `--select`.
    #[arg(long)]
    max_instruments: Option<usize>,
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
    if let (Some(patterns), Some(max), None) = (&cli.select, cli.max_instruments, &cli.replay) {
        let names = cli.symbols.as_deref().unwrap_or_default();
        let selection = Selection::new(names, patterns, max)?;
        return run_selecting(cli, inst_type, net, selection).await;
    }
    let symbols = cli.symbols.as_deref().unwrap_or(DEFAULT_SYMBOLS);
    let requested = parse_names(symbols);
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
        bail!("the exchange lists none of --symbols {symbols}");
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

    let args = subscription_args(inst_type, &names);
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move {
            let listing = listing::fetch(&client, OKX_REST, net, inst_type, &names).await?;
            Ok(statuses(listing))
        }
    };
    let statuses = watch_statuses("okx", STATUS_INTERVAL, watched, ask_again);
    let mut feed = OkxFeed::new(inst_type, mapper, args);
    Ok(run_feed(&mut feed, ws_config(inst_type, net), statuses).await)
}

/// Publish what the patterns choose, and follow the changes of the exchange's list.
async fn run_selecting(
    cli: &Cli,
    inst_type: InstType,
    net: Network,
    selection: Selection,
) -> Result<Ended> {
    let terms = selection.terms();
    if inst_type == InstType::Option {
        let is_open = |family: &String| family.contains('*');
        if listing::families(&terms).iter().any(is_open) || terms.iter().any(|t| !t.contains('-')) {
            bail!("--select for options must start with the family, such as BTC-USD-*");
        }
    }
    let client = build_rest_client(10)?;
    let ask = move || {
        let (client, terms) = (client.clone(), terms.clone());
        async move { listing::fetch(&client, OKX_REST, net, inst_type, &terms).await }
    };
    let Some(listing) = unless_stopped(first_listing("okx", &ask)).await else {
        return Ok(Ended::Finished);
    };
    // Only now, because an open ring needs heartbeats.
    let args = subscription_args(inst_type, &[]);
    let mut feed = OkxFeed::new(inst_type, open_mapper(cli, inst_type)?, args);
    feed.selected = Selected::new("okx", selection);
    // Everything is subscribed to after the connect.
    drop(apply_listing(&mut feed, listing));
    let count = feed.selected.names().len();
    info!("[okx] inst_type={inst_type:?} network={net:?} selected {count} symbols");
    let listings = feed.selected.watch_listings(STATUS_INTERVAL, ask);
    Ok(run_selecting_feed(&mut feed, ws_config(inst_type, net), listings).await)
}

/// OKX wants the bare word "ping".
fn ws_config(inst_type: InstType, net: Network) -> ManagedWsConfig {
    let ping = PingStrategy::TextFrame("ping".into());
    ManagedWsConfig::new(format!("okx-{inst_type:?}"), ws_url(net), ping)
}

fn replay_file(cli: &Cli, inst_type: InstType, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli, inst_type)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    replay(&mut OkxFeed::new(inst_type, mapper, Vec::new()), path)?;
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
    inst_type: InstType,
    mapper: OkxMapper,
    selected: Selected,
    args: Vec<Value>,
}

impl OkxFeed {
    fn new(inst_type: InstType, mapper: OkxMapper, args: Vec<Value>) -> Self {
        Self {
            inst_type,
            mapper,
            selected: Selected::nothing("okx"),
            args,
        }
    }
}

impl Feed for OkxFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    fn subscriptions(&mut self) -> Vec<String> {
        requests("subscribe", &self.args)
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        let reload = self.mapper.on_ws_text(text);
        for (name, status) in self.mapper.take_unknown() {
            self.selected.heard_of(&name, status);
        }
        let Some(name) = reload else {
            return Vec::new();
        };
        let args = [json!({"channel": "books", "instId": name})];
        vec![request("unsubscribe", &args), request("subscribe", &args)]
    }
}

impl SelectingFeed for OkxFeed {
    fn selected(&mut self) -> &mut Selected {
        &mut self.selected
    }

    fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        self.mapper.register(name, listed)
    }

    fn forget(&mut self, name: &str) {
        self.mapper.forget(name);
    }

    fn resubscribe(&mut self) -> Vec<String> {
        let args = subscription_args(self.inst_type, &self.selected.names());
        let before = std::mem::replace(&mut self.args, args);
        let (new, ended) = changed_topics(&before, &self.args);
        let mut changes = requests("unsubscribe", &ended);
        changes.extend(requests("subscribe", &new));
        changes
    }
}

fn requests(op: &str, args: &[Value]) -> Vec<String> {
    let chunks = args.chunks(ARGS_PER_REQUEST);
    chunks.map(|chunk| request(op, chunk)).collect()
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
        OkxFeed::new(inst_type, mapper, subscription_args(inst_type, symbols))
    }

    #[test]
    fn subscriptions_follow_the_list() {
        let listing = |names: &[&str]| {
            let of = |name: &&str| ((*name).to_owned(), REPLAYED);
            names.iter().map(of).collect::<hw_crypto::Listing>()
        };
        let mut feed = feed(InstType::Futures, &[]);
        let selection = Selection::new("", "BTC-*", 10).unwrap();
        feed.selected = Selected::new("okx", selection);
        apply_listing(&mut feed, listing(&["BTC-USD-1", "ETH-USD-1"]));
        // Six channels, the index and the states.
        assert_eq!(feed.args.len(), 8);

        // The index and the states are there already.
        let later = ["BTC-USD-2"];
        let sent = apply_listing(&mut feed, listing(&later));
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].matches("BTC-USD-2").count(), 6);
        assert!(!sent[0].contains("index-tickers") && !sent[0].contains("instType"));
        let sent = apply_listing(&mut feed, listing(&later));
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("unsubscribe") && sent[0].matches("BTC-USD-1").count() == 6);
    }

    #[test]
    fn a_new_name_is_told_apart() {
        let mut feed = feed(InstType::Swap, &parse_names("X"));
        for name in ["X", "NEW"] {
            let data = json!([{"instId": name, "state": "preopen"}]);
            let message = json!({"arg": {"channel": "instruments"}, "data": data}).to_string();
            assert_eq!(feed.mapper.on_ws_text(&message), None);
        }
        let expected = [("NEW".to_owned(), TradingStatus::PreOpen)];
        assert_eq!(feed.mapper.take_unknown(), expected);
    }
}
