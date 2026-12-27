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

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    build_rest_client, changed_topics, first_listing, init_stderr_logger, listed, parse_names,
    replay, statuses, unless_stopped, watch_statuses, CryptoShmPublisher, Ended, Feed, GroupedFeed,
    Groups, Listed, ManagedWsConfig, Network, PingStrategy, Selected, Selection, TradingStatus,
    Watched, FAST_STATUS_INTERVAL,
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

/// The exchange takes topics of 21,000 characters on a connection. The longest names need about
/// 100 characters for their three topics.
const SYMBOLS_PER_CONNECTION: usize = 100;

/// Requests that the exchange may still refuse. It answers within seconds.
const MAX_REQUESTED: usize = 1000;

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
    let feed = BybitFeed::new(category, mapper);
    let groups = Groups::new(feed, ws, SYMBOLS_PER_CONNECTION, names.clone());
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move {
            let listing = listing::fetch(&client, rest_base, category, &names).await?;
            Ok(statuses(listing))
        }
    };
    let statuses = watch_statuses("bybit", FAST_STATUS_INTERVAL, watched, ask_again);
    Ok(groups.run_with_statuses(statuses).await)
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
    let mut feed = BybitFeed::new(category, open_mapper(cli, category)?);
    feed.selected = Selected::new("bybit", selection);
    let listings = feed.selected.watch_listings(FAST_STATUS_INTERVAL, ask);
    let ws = ws_config(category, ws_url);
    let mut groups = Groups::new(feed, ws, SYMBOLS_PER_CONNECTION, Vec::new());
    groups.on_listing(listing);
    let count = groups.count();
    info!("[bybit] category={category:?} network={net:?} selected {count} symbols");
    Ok(groups.run_with_listings(listings).await)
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
    replay(&mut BybitFeed::new(category, mapper), path)?;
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
    /// How many topics a request may have.
    batch: usize,
    /// The topics of the latest requests, by their number.
    requested: BTreeMap<usize, Vec<String>>,
    next_request: usize,
}

impl BybitFeed {
    fn new(category: Category, mapper: BybitMapper) -> Self {
        Self {
            category,
            mapper,
            selected: Selected::nothing("bybit"),
            batch: category.subscribe_batch_limit(),
            requested: BTreeMap::new(),
            next_request: 0,
        }
    }

    fn subscribe(&mut self, topics: &[String]) -> Vec<String> {
        let mut requests = Vec::new();
        for part in topics.chunks(self.batch) {
            let number = self.next_request;
            self.next_request = number.wrapping_add(1);
            requests.push(request("subscribe", &number.to_string(), part));
            self.requested.insert(number, part.to_vec());
            if self.requested.len() > MAX_REQUESTED {
                self.requested.pop_first();
            }
        }
        requests
    }

    /// Publish a message, with the option trades of `traded` only. Returns what to ask for again.
    fn publish(&mut self, text: &str, traded: Option<&[String]>) -> Vec<String> {
        let refused = self.mapper.on_ws_text(text, traded);
        let Some(number) = refused.and_then(|id| id.parse::<usize>().ok()) else {
            return Vec::new();
        };
        // One unknown topic is enough to refuse all of them, so ask for each by itself. These
        // requests have no number, so a refused one is not repeated.
        let topics = self.requested.remove(&number);
        let of = |topic: String| request("subscribe", &topic, std::slice::from_ref(&topic));
        topics.into_iter().flatten().map(of).collect()
    }
}

impl Feed for BybitFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    /// Every topic belongs to an instrument.
    fn subscriptions(&mut self) -> Vec<String> {
        Vec::new()
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        self.publish(text, None)
    }
}

impl GroupedFeed for BybitFeed {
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
        let topics = |names| topics(self.category, names);
        let (new, ended) = changed_topics(&topics(before), &topics(after));
        // Without a number: if it is refused, there is nothing to repeat.
        let end = |part| request("unsubscribe", "end", part);
        let mut changes: Vec<String> = ended.chunks(self.batch).map(end).collect();
        changes.extend(self.subscribe(&new));
        changes
    }

    /// The trades of all options of a coin come on every connection that has one of them.
    fn on_text_of(&mut self, names: &[String], text: &str) -> Vec<String> {
        let traded = (self.category == Category::Option).then_some(names);
        self.publish(text, traded)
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

    fn feed(category: Category) -> BybitFeed {
        let shm = CryptoShmPublisher::in_memory(category.source_id());
        BybitFeed::new(category, BybitMapper::new(category, 20, shm))
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn spot_may_ask_for_ten_topics_at_once() {
        let names: Vec<String> = (0..4).map(|n| format!("S{n}")).collect();
        for (category, depth, sizes) in [
            (Category::Spot, 50, vec![10, 2]),
            (Category::Option, 25, vec![12]),
        ] {
            let requests: Vec<Value> = feed(category)
                .change(&[], &names)
                .iter()
                .map(|r| serde_json::from_str(r).unwrap())
                .collect();
            let first = [
                format!("orderbook.{depth}.S0"),
                "publicTrade.S0".into(),
                "tickers.S0".into(),
            ];
            assert_eq!(requests[0]["args"].as_array().unwrap()[..3], first);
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
        let mut feed = feed(Category::Option);
        let (old, new) = ("BTC-1JAN27-50000-C-USDT", "BTC-1JAN27-50500-C-USDT");
        let other = "ETH-1JAN27-3000-P-USDT";
        let first = names(&[old, other]);
        let sent = feed.change(&[], &first);
        assert_eq!(sent.len(), 1);
        for coin in ["BTC", "ETH"] {
            assert_eq!(
                sent[0].matches(&format!("\"publicTrade.{coin}\"")).count(),
                1
            );
        }

        let both = names(&[old, other, new]);
        let sent = feed.change(&first, &both);
        let args = |name: &str| format!(r#"{{"args":["orderbook.25.{name}","tickers.{name}"]"#);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].starts_with(&args(new)) && sent[0].contains(r#""op":"subscribe""#));

        // The first option of the coin ends, but the trades of the others go on.
        let sent = feed.change(&both, &names(&[other, new]));
        assert_eq!(sent.len(), 1);
        assert!(sent[0].starts_with(&args(old)) && sent[0].contains(r#""op":"unsubscribe""#));
    }

    /// Two connections get the trades of the coin, and each publishes those of its own options.
    #[test]
    fn a_trade_is_published_once() {
        let mut feed = feed(Category::Option);
        let (one, two) = ("BTC-1JAN27-50000-C-USDT", "BTC-1JAN27-50500-C-USDT");
        for name in [one, two] {
            feed.register(name, &REPLAYED);
        }
        feed.publisher().take_mem_slots();
        let trade = json!({"topic": "publicTrade.BTC", "ts": 1, "data": [
            {"T": 1, "s": two, "S": "Buy", "v": "0.25", "p": "34", "i": "a"},
            {"T": 1, "s": "BTC-1JAN27-1-C-USDT", "S": "Buy", "v": "1", "p": "1", "i": "b"}]});
        let mut trades = |name: &str| {
            feed.on_text_of(&names(&[name]), &trade.to_string());
            let slots = feed.publisher().take_mem_slots();
            slots.iter().filter_map(|s| s.as_trade()).count()
        };
        assert_eq!([trades(one), trades(two)], [0, 1]);
    }

    #[test]
    fn a_connection_stays_below_the_limit() {
        for (category, name) in [
            (Category::Linear, "1000000BABYDOGEUSDT"),
            (Category::Option, "BTC-24SEP27-1000000-C-USDT"),
        ] {
            let names = vec![name.to_owned(); SYMBOLS_PER_CONNECTION];
            let topics = topics(category, &names);
            // Each has its quotes and a comma.
            let length: usize = topics.iter().map(|topic| topic.len() + 3).sum();
            assert!(length < 21_000, "{length}");
        }
    }

    /// A fault in an earlier version: one unknown symbol took up to 15 others with it.
    #[test]
    fn a_refused_request_is_repeated_topic_by_topic() {
        let mut feed = feed(Category::Linear);
        feed.batch = 4;
        let refusal = |id: &str| {
            json!({"success": false, "ret_msg": "error", "req_id": id, "op": "subscribe"})
                .to_string()
        };
        let sent = feed.change(&[], &names(&["GONE", "BTCUSDT"]));
        assert!(sent[1].contains(r#""req_id":"1""#));
        // The numbers go on over all connections.
        assert!(feed.change(&[], &names(&["X"]))[0].contains(r#""req_id":"2""#));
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
        assert!(feed.on_text(&refusal("1")).is_empty());
        assert!(feed.on_text(&refusal("7")).is_empty());
    }

    #[test]
    fn subscriptions_follow_the_list() {
        let mut feed = feed(Category::Linear);
        let (a, b) = (names(&["AUSDT"]), names(&["AUSDT", "CUSDT"]));
        let new = r#"{"args":["orderbook.50.CUSDT","publicTrade.CUSDT","tickers.CUSDT"],"op":"subscribe","req_id":"0"}"#;
        assert_eq!(feed.change(&a, &b), [new]);
        let end = r#"{"args":["orderbook.50.AUSDT","publicTrade.AUSDT","tickers.AUSDT"],"op":"unsubscribe","req_id":"end"}"#;
        assert_eq!(feed.change(&b, &names(&["CUSDT"])), [end]);
    }
}
