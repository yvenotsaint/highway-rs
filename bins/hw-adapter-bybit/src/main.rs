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
use serde_json::json;

use crate::mapper::BybitMapper;
use crate::product::Category;

/// A recording does not have the list of instruments.
const REPLAYED: Listed = Listed {
    px_decimals: 2,
    qty_decimals: 3,
    refs: Vec::new(),
    is_dated: false,
    status: TradingStatus::Unknown,
};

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
    #[arg(long, default_value = "BTCUSDT,ETHUSDT")]
    symbols: String,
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
    let requested = parse_names(&cli.symbols);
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
        bail!("the exchange lists none of --symbols {}", cli.symbols);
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

    let ping = PingStrategy::TextFrame(r#"{"op":"ping"}"#.into());
    let ws = ManagedWsConfig::new(format!("bybit-{category:?}"), ws_url, ping);
    let mut feed = BybitFeed {
        mapper,
        topics: topics(category, &names),
        batch: category.subscribe_batch_limit(),
    };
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

fn replay_file(cli: &Cli, category: Category, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli, category)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    let mut feed = BybitFeed {
        mapper,
        topics: Vec::new(),
        batch: 1,
    };
    replay(&mut feed, path)?;
    Ok(Ended::Finished)
}

fn open_mapper(cli: &Cli, category: Category) -> Result<BybitMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, category.source_id());
    Ok(BybitMapper::new(category, cli.book_depth, pub_shm))
}

struct BybitFeed {
    mapper: BybitMapper,
    topics: Vec<String>,
    /// How many topics a request may have.
    batch: usize,
}

impl Feed for BybitFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    fn subscriptions(&mut self) -> Vec<String> {
        let chunks = self.topics.chunks(self.batch);
        (0..)
            .zip(chunks)
            .map(|(number, topics): (usize, _)| request(&number.to_string(), topics))
            .collect()
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        let refused = self.mapper.on_ws_text(text);
        let Some(number) = refused.and_then(|id| id.parse::<usize>().ok()) else {
            return Vec::new();
        };
        // One unknown topic is enough to refuse all of them, so ask for each by itself. These
        // requests have no number, so a refused one is not repeated.
        let topics = self.topics.chunks(self.batch).nth(number);
        let of = |topic: &String| request(topic, std::slice::from_ref(topic));
        topics.into_iter().flatten().map(of).collect()
    }
}

fn request(id: &str, topics: &[String]) -> String {
    json!({"op": "subscribe", "req_id": id, "args": topics}).to_string()
}

fn topics(category: Category, symbols: &[String]) -> Vec<String> {
    let depth = category.book_channel_depth();
    let of = |symbol| {
        [
            format!("orderbook.{depth}.{symbol}"),
            format!("publicTrade.{symbol}"),
            format!("tickers.{symbol}"),
        ]
    };
    symbols.iter().flat_map(of).collect()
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
            let mut feed = BybitFeed {
                mapper: BybitMapper::new(category, 20, shm),
                topics: topics(category, &names),
                batch: category.subscribe_batch_limit(),
            };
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

    /// A fault in an earlier version: one unknown symbol took up to 15 others with it.
    #[test]
    fn a_refused_request_is_repeated_topic_by_topic() {
        let names = ["GONE".to_owned(), "BTCUSDT".to_owned()];
        let category = Category::Linear;
        let mut feed = BybitFeed {
            mapper: BybitMapper::new(
                category,
                20,
                CryptoShmPublisher::in_memory(category.source_id()),
            ),
            topics: topics(category, &names),
            batch: 4,
        };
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
}
