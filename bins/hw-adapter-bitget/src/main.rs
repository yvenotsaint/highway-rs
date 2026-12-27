#![forbid(unsafe_code)]

//! `hw-adapter-bitget` — isolated BitGet UTA v3 public market-data adapter for Highway.
//!
//! Fixes all legacy BitGet MD gaps:
//! - Managed WS reconnect with exponential backoff, literal `"ping"` keepalive, and idle watchdog
//! - Full `books50` snapshot + delta sync with `pseq` continuity (and IEEE CRC32 `checksum`, if it is sent) & auto-resync
//! - Adds `ticker` channel (mark price, index price, funding rate, next funding time, open interest)
//! - Supports `demo` / paper trading (`paptrading: 1` header) alongside `mainnet`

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

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    build_rest_client, changed_topics, first_listing, init_stderr_logger, listed, parse_names,
    replay, statuses, unless_stopped, watch_statuses, CryptoShmPublisher, Ended, Feed, GroupedFeed,
    Groups, Listed, ManagedWsConfig, Network, PingStrategy, Selected, Selection, TradingStatus,
    Watched, STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;

use log::info;
use serde_json::{json, Value};

use crate::mapper::BitgetMapper;
use crate::product::Category;

const TOPICS: [&str; 3] = ["books50", "publicTrade", "ticker"];

/// The exchange advises fewer than 50 topics on a connection. With 999 it closed the connection
/// every few minutes. The first connection has one more, for the status of all symbols.
const SYMBOLS_PER_CONNECTION: usize = 48 / TOPICS.len();

/// The exchange allows 100 connections from one address.
const MAX_SYMBOLS: usize = 100 * SYMBOLS_PER_CONNECTION;

const BITGET_REST: &str = "https://api.bitget.com";

/// Published if the user names nothing.
const DEFAULT_SYMBOLS: &str = "BTCUSDT,ETHUSDT";

/// A recording does not have the list of instruments.
const REPLAYED: Listed = Listed {
    px_decimals: 2,
    qty_decimals: 4,
    refs: Vec::new(),
    is_dated: false,
    status: TradingStatus::Unknown,
};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-bitget",
    about = "Isolated BitGet UTA v3 Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-bitget.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "USDT-FUTURES")]
    category: String,
    #[arg(long, default_value = "demo")]
    network: String,
    /// Comma-separated symbols. Without them and without `--select`: `BTCUSDT,ETHUSDT`.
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
    #[arg(long)]
    replay: Option<PathBuf>,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::StartOver {
        info!("[bitget] starting over with hw-core");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let category = Category::parse(&cli.category)?;
    let net = Network::parse(&cli.network);
    if let (Some(patterns), Some(max), None) = (&cli.select, cli.max_instruments, &cli.replay) {
        let names = cli.symbols.as_deref().unwrap_or_default();
        let selection = Selection::new(names, patterns, max)?;
        return run_selecting(cli, category, net, selection).await;
    }
    let symbols = cli.symbols.as_deref().unwrap_or(DEFAULT_SYMBOLS);
    let requested = parse_names(symbols);
    if requested.is_empty() {
        bail!("--symbols must contain at least one symbol");
    }
    if let Some(path) = &cli.replay {
        return replay_file(cli, category, &requested, path);
    }

    let client = build_rest_client(10)?;
    let ask = || listing::fetch(&client, BITGET_REST, net, category);
    let Some(found) = unless_stopped(listed("bitget", &requested, ask)).await else {
        return Ok(Ended::Finished);
    };
    if found.is_empty() {
        bail!("the exchange lists none of --symbols {symbols}");
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli, category)?;
    let register =
        |(name, entry): &(String, Listed)| entry.watched(name, mapper.register(name, entry));
    let watched: Vec<Watched> = found.iter().map(register).collect();
    let names: Vec<String> = found.into_iter().map(|(name, _)| name).collect();
    if names.len() > MAX_SYMBOLS {
        bail!("at most {MAX_SYMBOLS} symbols; start more adapters for the rest");
    }
    info!(
        "[bitget] category={category:?} network={net:?} registered {} symbols",
        names.len()
    );

    let feed = BitgetFeed::new(category, mapper);
    let config = ws_config(category, net);
    let groups = Groups::new(feed, config, SYMBOLS_PER_CONNECTION, names);
    let ask_again = move || {
        let client = client.clone();
        async move {
            let listing = listing::fetch(&client, BITGET_REST, net, category).await?;
            Ok(statuses(listing))
        }
    };
    let statuses = watch_statuses("bitget", STATUS_INTERVAL, watched, ask_again);
    Ok(groups.run_with_statuses(statuses).await)
}

/// Publish what the patterns choose, and follow the changes of the exchange's list.
async fn run_selecting(
    cli: &Cli,
    category: Category,
    net: Network,
    selection: Selection,
) -> Result<Ended> {
    if cli.max_instruments > Some(MAX_SYMBOLS) {
        bail!("at most {MAX_SYMBOLS} symbols; start more adapters for the rest");
    }
    let client = build_rest_client(10)?;
    let ask = move || {
        let client = client.clone();
        async move { listing::fetch_streamed(&client, BITGET_REST, net, category).await }
    };
    let Some(listing) = unless_stopped(first_listing("bitget", &ask)).await else {
        return Ok(Ended::Finished);
    };
    // Only now, because an open ring needs heartbeats.
    let mut feed = BitgetFeed::new(category, open_mapper(cli, category)?);
    feed.selected = Selected::new("bitget", selection);
    let listings = feed.selected.watch_listings(STATUS_INTERVAL, ask);
    let config = ws_config(category, net);
    let mut groups = Groups::new(feed, config, SYMBOLS_PER_CONNECTION, Vec::new());
    groups.on_listing(listing);
    let count = groups.count();
    info!("[bitget] category={category:?} network={net:?} selected {count} symbols");
    Ok(groups.run_with_listings(listings).await)
}

fn replay_file(cli: &Cli, category: Category, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli, category)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    replay(&mut BitgetFeed::new(category, mapper), path)?;
    Ok(Ended::Finished)
}

fn open_mapper(cli: &Cli, category: Category) -> Result<BitgetMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, category.source_id());
    Ok(BitgetMapper::new(category, cli.book_depth, pub_shm))
}

fn ws_config(category: Category, net: Network) -> ManagedWsConfig {
    let mut ws = ManagedWsConfig::new(
        format!("bitget-{category:?}"),
        // With the header alone, the live address sends live prices.
        if net.is_sandbox() {
            "wss://wspap.bitget.com/v3/ws/public"
        } else {
            "wss://ws.bitget.com/v3/ws/public"
        },
        PingStrategy::TextFrame("ping".into()),
    );
    ws.ping_interval = Duration::from_secs(25);
    if net.is_sandbox() {
        ws.extra_headers.push(("paptrading".into(), "1".into()));
    }
    ws
}

struct BitgetFeed {
    mapper: BitgetMapper,
    category: Category,
    selected: Selected,
}

impl BitgetFeed {
    fn new(category: Category, mapper: BitgetMapper) -> Self {
        Self {
            mapper,
            category,
            selected: Selected::nothing("bitget"),
        }
    }

    /// Everything that is published for `symbols`.
    fn args(&self, symbols: &[String]) -> Vec<Value> {
        let of = |symbol| TOPICS.map(|topic| self.arg(topic, symbol));
        symbols.iter().flat_map(|symbol| of(symbol)).collect()
    }

    fn arg(&self, topic: &str, symbol: &str) -> Value {
        json!({"instType": self.category.ws_inst_type(), "topic": topic, "symbol": symbol})
    }
}

impl Feed for BitgetFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    fn subscriptions(&mut self) -> Vec<String> {
        let states = json!({"instType": self.category.ws_inst_type(), "topic": "instruments"});
        vec![request("subscribe", &[states])]
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        let reload = self.mapper.on_ws_text(text);
        for (name, status) in self.mapper.take_unknown() {
            self.selected.heard_of(&name, status);
        }
        let Some(symbol) = reload else {
            return Vec::new();
        };
        let args = [self.arg("books50", &symbol)];
        vec![request("unsubscribe", &args), request("subscribe", &args)]
    }
}

impl GroupedFeed for BitgetFeed {
    fn selected(&mut self) -> &mut Selected {
        &mut self.selected
    }

    fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        self.mapper.register(name, listed)
    }

    fn forget(&mut self, name: &str) {
        self.mapper.forget(name);
    }

    fn reset_books_of(&mut self, names: &[String]) -> Vec<u32> {
        self.mapper.reset_books_of(names)
    }

    fn change(&mut self, before: &[String], after: &[String]) -> Vec<String> {
        let (new, ended) = changed_topics(before, after);
        let changes = [("unsubscribe", ended), ("subscribe", new)].into_iter();
        changes
            .filter(|(_, names)| !names.is_empty())
            .map(|(op, names)| request(op, &self.args(&names)))
            .collect()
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
    fn asks_for_every_topic_and_for_a_wrong_book() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
        let mut mapper = BitgetMapper::new(Category::UsdtFutures, 20, shm);
        mapper.register("X", &REPLAYED);
        let mut feed = BitgetFeed::new(Category::UsdtFutures, mapper);
        let states =
            r#"{"args":[{"instType":"usdt-futures","topic":"instruments"}],"op":"subscribe"}"#;
        assert_eq!(feed.subscriptions(), [states]);
        let names = ["S0".to_owned(), "S1".to_owned()];
        let requests = feed.change(&[], &names);
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with(
            r#"{"args":[{"instType":"usdt-futures","symbol":"S0","topic":"books50"},"#
        ));
        assert_eq!(requests[0].matches("S1").count(), 3);
        assert!(requests[0].ends_with(r#""op":"subscribe"}"#));
        assert!(feed.change(&names, &[])[0].ends_with(r#""op":"unsubscribe"}"#));
        let wrong = json!({"arg": {"topic": "books50", "symbol": "X"}, "data": [{"checksum": 1}]});
        assert_eq!(
            feed.on_text(&wrong.to_string()),
            ["unsubscribe", "subscribe"].map(|op| format!(
                r#"{{"args":[{{"instType":"usdt-futures","symbol":"X","topic":"books50"}}],"op":"{op}"}}"#
            ))
        );
        assert_eq!(feed.reset_books_of(&["X".into(), "S0".into()]), [1]);
    }

    /// With the topic for the status of all symbols.
    #[test]
    fn a_connection_has_fewer_than_fifty_topics() {
        assert_eq!(SYMBOLS_PER_CONNECTION * TOPICS.len() + 1, 49);
    }

    #[test]
    fn a_new_name_is_told_apart() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
        let mut mapper = BitgetMapper::new(Category::UsdtFutures, 20, shm);
        mapper.register("X", &REPLAYED);
        for name in ["X", "NEW"] {
            let data = json!([{"symbol": name, "status": "listed"}]);
            let message = json!({"arg": {"topic": "instruments"}, "data": data}).to_string();
            assert_eq!(mapper.on_ws_text(&message), None);
        }
        let expected = [("NEW".to_owned(), TradingStatus::PreOpen)];
        assert_eq!(mapper.take_unknown(), expected);
    }
}
