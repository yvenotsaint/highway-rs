#![forbid(unsafe_code)]

//! `hw-adapter-bybit` — isolated Bybit v5 public market-data adapter for Highway.
//!
//! Supports `spot`, `linear`, `inverse`, and `option` across `mainnet`, `testnet`, and `demo`:
//! - REST `/v5/market/instruments-info` SecDef bootstrap (`BYBIT.<CATEGORY>.<SYM>`)
//! - Properly handles `type: "snapshot"` AND `type: "delta"` (with `u == 1` reset & sequence check)
//! - Strict Spot subscription batching (<= 10 args/frame per Bybit v5 spec)
//! - Single multiplexed WS per category (`orderbook`, `publicTrade`, `tickers` incl. Option Greeks/IV)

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
use serde_json::json;

use crate::mapper::BybitMapper;
use crate::product::Category;

/// Published if the user names nothing.
const DEFAULT_SYMBOLS: &str = "BTCUSDT,ETHUSDT";

/// A recording does not have the list of instruments.
const REPLAYED: Listed = Listed {
    px_decimals: 2,
    qty_decimals: 3,
    refs: Vec::new(),
    is_dated: false,
    status: TradingStatus::Unknown,
};

/// The exchange takes 2000 topics of options on a connection, and names no number for others.
/// Each option has two, and the trades have one for each coin: this has room for 20 coins.
const MAX_OPTIONS: usize = 990;

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-bybit",
    about = "Isolated Bybit v5 Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-bybit.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "linear")]
    category: String,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated symbols. Without them and without `--select`: `BTCUSDT,ETHUSDT`.
    #[arg(long)]
    symbols: Option<String>,
    /// Comma-separated patterns such as `ETH*`, also for symbols that are listed later.
    /// Those of options start with the coin, such as `BTC-*`.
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
        info!("[bybit] starting over with hw-core");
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

    let (ws_url, rest_base) = category.endpoints(net);
    let client = build_rest_client(10)?;
    let ask = || listing::fetch(&client, rest_base, category, &requested);
    let Some(found) = unless_stopped(listed("bybit", &requested, ask)).await else {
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
    info!(
        "[bybit] category={category:?} network={net:?} registered {} symbols",
        names.len()
    );

    let ws = ws_config(category, ws_url);
    let mut feed = BybitFeed::new(category, mapper, topics(category, &names));
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move {
            let listing = listing::fetch(&client, rest_base, category, &names).await?;
            Ok(statuses(listing))
        }
    };
    let statuses = watch_statuses("bybit", STATUS_INTERVAL, watched, ask_again);
    Ok(run_feed(&mut feed, ws, statuses).await)
}

/// Publish what the patterns choose, and follow the changes of the exchange's list.
async fn run_selecting(
    cli: &Cli,
    category: Category,
    net: Network,
    selection: Selection,
) -> Result<Ended> {
    let terms = selection.terms();
    if category == Category::Option {
        let has_coin = |term: &String| term.split_once('-').is_some_and(|(c, _)| !c.contains('*'));
        if !terms.iter().all(has_coin) {
            bail!("--select for options must start with the coin, such as BTC-*");
        }
        if cli.max_instruments > Some(MAX_OPTIONS) {
            bail!("at most {MAX_OPTIONS} options; start more adapters for the rest");
        }
    }
    let (ws_url, rest_base) = category.endpoints(net);
    let client = build_rest_client(10)?;
    let ask = move || {
        let (client, terms) = (client.clone(), terms.clone());
        async move { listing::fetch(&client, rest_base, category, &terms).await }
    };
    let Some(listing) = unless_stopped(first_listing("bybit", &ask)).await else {
        return Ok(Ended::Finished);
    };
    // Only now, because an open ring needs heartbeats.
    let mut feed = BybitFeed::new(category, open_mapper(cli, category)?, Vec::new());
    feed.selected = Selected::new("bybit", selection);
    // Everything is subscribed to after the connect.
    drop(apply_listing(&mut feed, listing));
    let count = feed.selected.names().len();
    info!("[bybit] category={category:?} network={net:?} selected {count} symbols");
    let listings = feed.selected.watch_listings(STATUS_INTERVAL, ask);
    Ok(run_selecting_feed(&mut feed, ws_config(category, ws_url), listings).await)
}

fn ws_config(category: Category, url: String) -> ManagedWsConfig {
    let ping = PingStrategy::TextFrame(r#"{"op":"ping"}"#.into());
    ManagedWsConfig::new(format!("bybit-{category:?}"), url, ping)
}

fn replay_file(cli: &Cli, category: Category, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli, category)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    replay(&mut BybitFeed::new(category, mapper, Vec::new()), path)?;
    Ok(Ended::Finished)
}

fn open_mapper(cli: &Cli, category: Category) -> Result<BybitMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, category.source_id());
    Ok(BybitMapper::new(category, cli.book_depth, pub_shm))
}

struct BybitFeed {
    category: Category,
    mapper: BybitMapper,
    selected: Selected,
    topics: Vec<String>,
    /// How many topics a request may have.
    batch: usize,
    /// The topics of each numbered request on this connection.
    requested: Vec<Vec<String>>,
}

impl BybitFeed {
    fn new(category: Category, mapper: BybitMapper, topics: Vec<String>) -> Self {
        Self {
            category,
            mapper,
            selected: Selected::nothing("bybit"),
            topics,
            batch: category.subscribe_batch_limit(),
            requested: Vec::new(),
        }
    }

    fn subscribe(&mut self, topics: &[String]) -> Vec<String> {
        let mut requests = Vec::new();
        for part in topics.chunks(self.batch) {
            let number = self.requested.len().to_string();
            requests.push(request("subscribe", &number, part));
            self.requested.push(part.to_vec());
        }
        requests
    }
}

impl Feed for BybitFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    fn subscriptions(&mut self) -> Vec<String> {
        self.requested.clear();
        let topics = self.topics.clone();
        self.subscribe(&topics)
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        let refused = self.mapper.on_ws_text(text);
        let Some(number) = refused.and_then(|id| id.parse::<usize>().ok()) else {
            return Vec::new();
        };
        // One unknown topic is enough to refuse all of them, so ask for each by itself. These
        // requests have no number, so a refused one is not repeated.
        let topics = self.requested.get(number);
        let of = |topic: &String| request("subscribe", topic, std::slice::from_ref(topic));
        topics.into_iter().flatten().map(of).collect()
    }
}

impl SelectingFeed for BybitFeed {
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
        let topics = topics(self.category, &self.selected.names());
        let before = std::mem::replace(&mut self.topics, topics);
        let (new, ended) = changed_topics(&before, &self.topics);
        // Without a number: if it is refused, there is nothing to repeat.
        let end = |part| request("unsubscribe", "end", part);
        let mut changes: Vec<String> = ended.chunks(self.batch).map(end).collect();
        changes.extend(self.subscribe(&new));
        changes
    }
}

fn request(op: &str, id: &str, topics: &[String]) -> String {
    json!({"op": op, "req_id": id, "args": topics}).to_string()
}

fn topics(category: Category, symbols: &[String]) -> Vec<String> {
    let depth = category.book_channel_depth();
    // The trades of all options of a coin are one topic. The exchange accepts the name of an
    // option there too, but then sends nothing.
    let traded = |symbol: &String| match symbol.split_once('-') {
        Some((coin, _)) if category == Category::Option => coin.to_owned(),
        _ => symbol.clone(),
    };
    let mut with_trades = BTreeSet::new();
    let mut all = Vec::new();
    for symbol in symbols {
        all.push(format!("orderbook.{depth}.{symbol}"));
        let traded = traded(symbol);
        if with_trades.insert(traded.clone()) {
            all.push(format!("publicTrade.{traded}"));
        }
        all.push(format!("tickers.{symbol}"));
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::Value;

    #[test]
    fn spot_may_ask_for_ten_topics_at_once() {
        let names: Vec<String> = (0..4).map(|n| format!("S{n}")).collect();
        for (category, depth, sizes) in [
            (Category::Spot, 50, vec![10, 2]),
            (Category::Option, 25, vec![12]),
        ] {
            let shm = CryptoShmPublisher::in_memory(category.source_id());
            let mapper = BybitMapper::new(category, 20, shm);
            let mut feed = BybitFeed::new(category, mapper, topics(category, &names));
            let topics = [
                format!("orderbook.{depth}.S0"),
                "publicTrade.S0".into(),
                "tickers.S0".into(),
            ];
            assert_eq!(feed.topics[..3], topics);
            let requests: Vec<Value> = feed
                .subscriptions()
                .iter()
                .map(|r| serde_json::from_str(r).unwrap())
                .collect();
            let asked: Vec<usize> = requests
                .iter()
                .map(|r| r["args"].as_array().unwrap().len())
                .collect();
            assert_eq!(asked, sizes);
            assert_eq!(requests[0]["op"], "subscribe");
        }
    }

    /// A fault in an earlier version: trades were asked for by option, and none came.
    #[test]
    fn a_new_strike_joins_the_trades_of_its_coin() {
        let listing = |names: &[&str]| {
            let of = |name: &&str| ((*name).to_owned(), REPLAYED);
            names.iter().map(of).collect::<hw_crypto::Listing>()
        };
        let category = Category::Option;
        let shm = CryptoShmPublisher::in_memory(category.source_id());
        let mapper = BybitMapper::new(category, 20, shm);
        let mut feed = BybitFeed::new(category, mapper, Vec::new());
        let selection = Selection::new("", "BTC-*,ETH-*", MAX_OPTIONS).unwrap();
        feed.selected = Selected::new("bybit", selection);
        let (old, new) = ("BTC-1JAN27-50000-C-USDT", "BTC-1JAN27-50500-C-USDT");
        let other = "ETH-1JAN27-3000-P-USDT";
        drop(apply_listing(&mut feed, listing(&[old, other])));
        let coins = |topics: &[String]| {
            let trades = topics.iter().filter(|t| t.starts_with("publicTrade"));
            trades.cloned().collect::<BTreeSet<_>>()
        };
        let both = BTreeSet::from(["publicTrade.BTC", "publicTrade.ETH"].map(str::to_owned));
        assert_eq!(coins(&feed.topics), both);
        assert_eq!(feed.subscriptions().len(), 1);

        let sent = apply_listing(&mut feed, listing(&[old, new, other]));
        let args = |name: &str| format!(r#"{{"args":["orderbook.25.{name}","tickers.{name}"]"#);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].starts_with(&args(new)) && sent[0].contains(r#""op":"subscribe""#));
        let trade = json!({"topic": "publicTrade.BTC", "ts": 1, "data": [
            {"T": 1, "s": new, "S": "Buy", "v": "0.25", "p": "34", "i": "a"},
            {"T": 1, "s": "BTC-1JAN27-1-C-USDT", "S": "Buy", "v": "1", "p": "1", "i": "b"}]});
        assert!(feed.on_text(&trade.to_string()).is_empty());
        let slots = feed.publisher().take_mem_slots();
        assert_eq!(slots.iter().filter_map(|s| s.as_trade()).count(), 1);

        // The first option of the coin ends, but the trades of the others go on.
        drop(apply_listing(&mut feed, listing(&[new, other])));
        let sent = apply_listing(&mut feed, listing(&[new, other]));
        assert_eq!(sent.len(), 1);
        assert!(sent[0].starts_with(&args(old)) && sent[0].contains(r#""op":"unsubscribe""#));
        assert_eq!(coins(&feed.topics), both);
    }

    #[test]
    fn the_most_options_fit_on_a_connection() {
        let of = |n: usize| format!("COIN{}-1JAN27-{n}-C-USDT", n % 20);
        let names: Vec<String> = (0..MAX_OPTIONS).map(of).collect();
        assert_eq!(topics(Category::Option, &names).len(), 2000);
    }

    /// A fault in an earlier version: one unknown symbol took up to 15 others with it.
    #[test]
    fn a_refused_request_is_repeated_topic_by_topic() {
        let names = ["GONE".to_owned(), "BTCUSDT".to_owned()];
        let category = Category::Linear;
        let shm = CryptoShmPublisher::in_memory(category.source_id());
        let mapper = BybitMapper::new(category, 20, shm);
        let mut feed = BybitFeed::new(category, mapper, topics(category, &names));
        feed.batch = 4;
        let refusal = |id: &str| {
            json!({"success": false, "ret_msg": "error", "req_id": id, "op": "subscribe"})
                .to_string()
        };
        assert!(feed.subscriptions()[1].contains(r#""req_id":"1""#));
        let again = feed.on_text(&refusal("1"));
        assert_eq!(
            again,
            [
                r#"{"args":["publicTrade.BTCUSDT"],"op":"subscribe","req_id":"publicTrade.BTCUSDT"}"#,
                r#"{"args":["tickers.BTCUSDT"],"op":"subscribe","req_id":"tickers.BTCUSDT"}"#
            ]
        );
        // Not again and again.
        assert!(feed.on_text(&refusal("tickers.GONE")).is_empty());
        assert!(feed.on_text(&refusal("7")).is_empty());
    }

    #[test]
    fn subscriptions_follow_the_list() {
        let listing = |names: &[&str]| {
            let of = |name: &&str| ((*name).to_owned(), REPLAYED);
            names.iter().map(of).collect::<hw_crypto::Listing>()
        };
        let category = Category::Linear;
        let shm = CryptoShmPublisher::in_memory(category.source_id());
        let mapper = BybitMapper::new(category, 20, shm);
        let mut feed = BybitFeed::new(category, mapper, Vec::new());
        let selection = Selection::new("", "*USDT", 10).unwrap();
        feed.selected = Selected::new("bybit", selection);
        drop(apply_listing(&mut feed, listing(&["AUSDT", "BUSDC"])));
        assert_eq!(feed.subscriptions().len(), 1);

        let sent = apply_listing(&mut feed, listing(&["CUSDT"]));
        let new = r#"{"args":["orderbook.50.CUSDT","publicTrade.CUSDT","tickers.CUSDT"],"op":"subscribe","req_id":"1"}"#;
        assert_eq!(sent, [new]);
        // The number is that of the later request.
        let refusal = r#"{"success":false,"op":"subscribe","req_id":"1"}"#;
        assert_eq!(feed.on_text(refusal).len(), 3);
        let sent = apply_listing(&mut feed, listing(&["CUSDT"]));
        let end = r#"{"args":["orderbook.50.AUSDT","publicTrade.AUSDT","tickers.AUSDT"],"op":"unsubscribe","req_id":"end"}"#;
        assert_eq!(sent, [end]);
    }
}
