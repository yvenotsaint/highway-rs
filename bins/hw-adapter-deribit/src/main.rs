#![forbid(unsafe_code)]

//! `hw-adapter-deribit` — isolated Deribit v2 public market-data adapter for Highway.
//!
//! Fixes all legacy Deribit MD gaps:
//! - Full Options Greeks & IV (`DELTA`, `GAMMA`, `VEGA`, `THETA`, `MARK_IV`, `BID_IV`, `ASK_IV`, `UNDERLYING_PX`)
//! - Incremental `book.{inst}.100ms` sync with `type: "snapshot" | "change"`, `"new" | "change" | "delete"`,
//!   and `prev_change_id == last_seq` continuity check (auto-resubscribe on gap)
//! - Single multiplexed WS with JSON-RPC `public/set_heartbeat` (30s) + `test_request` -> `public/test`
//! - Full `mainnet` (`www.deribit.com`) and `testnet` (`test.deribit.com`) support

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
    build_rest_client, changed_topics, first_listing, init_stderr_logger, listed, parse_names,
    replay, statuses, unless_stopped, watch_statuses, ConnectPace, CryptoShmPublisher, Ended, Feed,
    GroupedFeed, Groups, Listed, ManagedWsConfig, Network, PingStrategy, Selected, Selection,
    TradingStatus, Watched, STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;
use hw_types::SourceId;
use log::info;
use serde_json::{json, Value};

use crate::mapper::{Action, DeribitMapper};

/// The changes of the state of all instruments, which are few.
const STATES: &str = "instrument.state.any.any";

/// Published if the user names nothing.
const DEFAULT_INSTRUMENTS: &str = "BTC-PERPETUAL,ETH-PERPETUAL";

/// The exchange takes so many channels in a request.
const CHANNELS_PER_REQUEST: usize = 500;

/// Its book, trades and ticker.
const CHANNELS_PER_INSTRUMENT: usize = 3;

/// The exchange takes ten requests to subscribe at once from an address, on all connections
/// together. New instruments may need one on each connection, and books that are loaded again
/// need some too. It also takes only 32 connections from an address.
const MAX_CONNECTIONS: usize = 8;

/// So many have all their channels in one request.
const MIN_PER_CONNECTION: usize = 160;

/// After ten requests to subscribe, the exchange takes about three in a second.
const REQUEST_GAP: Duration = Duration::from_millis(400);

/// A recording does not have the list of instruments.
const REPLAYED: Listed = Listed {
    px_decimals: 4,
    qty_decimals: 2,
    refs: Vec::new(),
    is_dated: false,
    status: TradingStatus::Unknown,
};

#[derive(Parser, Debug)]
#[command(
    name = "hw-adapter-deribit",
    about = "Isolated Deribit v2 Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-deribit.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated Deribit instrument names. Without them and without `--select`:
    /// `BTC-PERPETUAL,ETH-PERPETUAL`.
    #[arg(long)]
    instruments: Option<String>,
    /// Comma-separated patterns such as `BTC-*` or `ETH-*-C`, also for instruments that are
    /// listed later.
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

fn endpoints(net: Network) -> (&'static str, &'static str) {
    if net.is_sandbox() {
        (
            "wss://test.deribit.com/ws/api/v2",
            "https://test.deribit.com/api/v2",
        )
    } else {
        (
            "wss://www.deribit.com/ws/api/v2",
            "https://www.deribit.com/api/v2",
        )
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::StartOver {
        info!("[deribit] starting over with hw-core");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let net = Network::parse(&cli.network);
    if let (Some(patterns), Some(max), None) = (&cli.select, cli.max_instruments, &cli.replay) {
        let names = cli.instruments.as_deref().unwrap_or_default();
        return run_selecting(cli, net, Selection::new(names, patterns, max)?).await;
    }
    let instruments = cli.instruments.as_deref().unwrap_or(DEFAULT_INSTRUMENTS);
    let requested = parse_names(instruments);
    if requested.is_empty() {
        bail!("--instruments must contain at least one Deribit instrument");
    }
    if let Some(path) = &cli.replay {
        return replay_file(cli, &requested, path);
    }

    let (ws_url, rest_base) = endpoints(net);
    let client = build_rest_client(10)?;
    let ask = || listing::fetch(&client, rest_base, &requested);
    let Some(found) = unless_stopped(listed("deribit", &requested, ask)).await else {
        return Ok(Ended::Finished);
    };
    if found.is_empty() {
        bail!("the exchange lists none of --instruments {instruments}");
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli)?;
    let register =
        |(name, entry): &(String, Listed)| entry.watched(name, mapper.register(name, entry));
    let watched: Vec<Watched> = found.iter().map(register).collect();
    let names: Vec<String> = found.into_iter().map(|(name, _)| name).collect();
    info!(
        "[deribit] network={net:?} registered {} instruments",
        names.len()
    );

    let size = connection_size(names.len());
    let ws = ws_config(ws_url, size);
    let groups = Groups::new(DeribitFeed::new(mapper), ws, size, names.clone());
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move { Ok(statuses(listing::fetch(&client, rest_base, &names).await?)) }
    };
    let statuses = watch_statuses("deribit", STATUS_INTERVAL, watched, ask_again);
    Ok(groups.run_with_statuses(statuses).await)
}

/// Publish what the patterns choose, and follow the changes of the exchange's list.
async fn run_selecting(cli: &Cli, net: Network, selection: Selection) -> Result<Ended> {
    let (ws_url, rest_base) = endpoints(net);
    let size = connection_size(cli.max_instruments.unwrap_or_default());
    let client = build_rest_client(10)?;
    let terms = selection.terms();
    let ask = move || {
        let (client, terms) = (client.clone(), terms.clone());
        async move { listing::fetch(&client, rest_base, &terms).await }
    };
    let Some(listing) = unless_stopped(first_listing("deribit", &ask)).await else {
        return Ok(Ended::Finished);
    };
    // Only now, because an open ring needs heartbeats.
    let mut feed = DeribitFeed::new(open_mapper(cli)?);
    feed.selected = Selected::new("deribit", selection);
    let listings = feed.selected.watch_listings(STATUS_INTERVAL, ask);
    let mut groups = Groups::new(feed, ws_config(ws_url, size), size, Vec::new());
    groups.on_listing(listing);
    let count = groups.count();
    info!("[deribit] network={net:?} selected {count} instruments");
    Ok(groups.run_with_listings(listings).await)
}

fn replay_file(cli: &Cli, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    let mut feed = DeribitFeed::new(mapper);
    replay(&mut feed, path)?;
    Ok(Ended::Finished)
}

/// How many instruments share a connection if there are at most `count`.
fn connection_size(count: usize) -> usize {
    count.div_ceil(MAX_CONNECTIONS).max(MIN_PER_CONNECTION)
}

/// The heartbeats that the adapter asks for every 30 s show that the connection is alive.
fn ws_config(url: &str, size: usize) -> ManagedWsConfig {
    let mut ws = ManagedWsConfig::new("deribit", url, PingStrategy::Disabled);
    ws.read_idle_timeout = Duration::from_secs(65);
    let channels = size.saturating_mul(CHANNELS_PER_INSTRUMENT);
    let requests = u32::try_from(channels.div_ceil(CHANNELS_PER_REQUEST)).unwrap_or(u32::MAX);
    ws.pace = Some(ConnectPace::new(REQUEST_GAP.saturating_mul(requests)));
    ws
}

fn open_mapper(cli: &Cli) -> Result<DeribitMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::DeribitDeriv);
    Ok(DeribitMapper::new(cli.book_depth, pub_shm))
}

struct DeribitFeed {
    mapper: DeribitMapper,
    selected: Selected,
    last_id: u64,
}

impl DeribitFeed {
    fn new(mapper: DeribitMapper) -> Self {
        Self {
            mapper,
            selected: Selected::nothing("deribit"),
            last_id: 0,
        }
    }

    /// One request for every [`CHANNELS_PER_REQUEST`] of the `channels`.
    fn requests(&mut self, method: &str, channels: &[String]) -> Vec<String> {
        let chunks = channels.chunks(CHANNELS_PER_REQUEST);
        chunks
            .map(|chunk| self.request(method, &json!({"channels": chunk})))
            .collect()
    }

    fn heartbeat(&mut self) -> String {
        self.request("public/set_heartbeat", &json!({"interval": 30}))
    }

    fn request(&mut self, method: &str, params: &Value) -> String {
        self.last_id = self.last_id.wrapping_add(1);
        json!({"jsonrpc": "2.0", "id": self.last_id, "method": method, "params": params})
            .to_string()
    }
}

impl Feed for DeribitFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    fn subscriptions(&mut self) -> Vec<String> {
        vec![
            self.heartbeat(),
            self.request("public/subscribe", &json!({"channels": [STATES]})),
        ]
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        match self.mapper.on_ws_text(text) {
            None => Vec::new(),
            Some(Action::AnswerTest) => vec![self.request("public/test", &json!({}))],
            Some(Action::Unknown(name, status)) => {
                self.selected.heard_of(&name, status);
                Vec::new()
            }
            Some(Action::ReloadBook(name)) => {
                let params = json!({"channels": [channel("book", &name)]});
                ["public/unsubscribe", "public/subscribe"]
                    .map(|method| self.request(method, &params))
                    .into()
            }
        }
    }
}

impl GroupedFeed for DeribitFeed {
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
        let (new, ended) = changed_topics(&channels(before), &channels(after));
        let mut requests = Vec::new();
        if before.is_empty() {
            // Each new connection needs it.
            requests.push(self.heartbeat());
        }
        requests.extend(self.requests("public/unsubscribe", &ended));
        requests.extend(self.requests("public/subscribe", &new));
        requests
    }
}

fn channels(instruments: &[String]) -> Vec<String> {
    let of = |name: &String| ["book", "trades", "ticker"].map(|kind| channel(kind, name));
    instruments.iter().flat_map(of).collect()
}

fn channel(kind: &str, instrument: &str) -> String {
    format!("{kind}.{}.100ms", spelled(instrument))
}

/// The name as the exchange writes it: a strike of 5.2 is `5d2`, and all other letters are
/// capitals. The exchange ignores a request for `5D2` without an error.
fn spelled(name: &str) -> String {
    let mut spelled = String::with_capacity(name.len());
    let mut follows_digit = false;
    let mut letters = name.chars().peekable();
    while let Some(letter) = letters.next() {
        let is_point =
            letter == 'D' && follows_digit && letters.peek().is_some_and(char::is_ascii_digit);
        spelled.push(if is_point { 'd' } else { letter });
        follows_digit = letter.is_ascii_digit();
    }
    spelled
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_are_numbered_and_the_exchange_gets_its_answers() {
        let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
        let mut mapper = DeribitMapper::new(20, shm);
        mapper.register("X", &REPLAYED);
        let mut feed = DeribitFeed::new(mapper);
        let mut sent = feed.subscriptions();
        sent.extend(feed.change(&[], &["X".into()]));
        let test = json!({"method": "heartbeat", "params": {"type": "test_request"}});
        sent.extend(feed.on_text(&test.to_string()));
        for (kind, previous) in [("snapshot", 0), ("change", 5)] {
            let data = json!({"instrument_name": "X", "type": kind, "change_id": 9, "prev_change_id": previous});
            let book = json!({"method": "subscription", "params": {"channel": "book.X.100ms", "data": data}});
            sent.extend(feed.on_text(&book.to_string()));
        }
        let expected = [
            ("public/set_heartbeat", json!({"interval": 30})),
            ("public/subscribe", json!({"channels": [STATES]})),
            ("public/set_heartbeat", json!({"interval": 30})),
            (
                "public/subscribe",
                json!({"channels": ["book.X.100ms", "trades.X.100ms", "ticker.X.100ms"]}),
            ),
            ("public/test", json!({})),
            ("public/unsubscribe", json!({"channels": ["book.X.100ms"]})),
            ("public/subscribe", json!({"channels": ["book.X.100ms"]})),
        ];
        assert_eq!(sent.len(), expected.len());
        for (id, (sent, (method, params))) in (1..).zip(sent.iter().zip(expected)) {
            let sent: Value = serde_json::from_str(sent).unwrap();
            assert_eq!(
                sent,
                json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
            );
        }
    }

    #[test]
    fn subscriptions_follow_the_list() {
        let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
        let mut feed = DeribitFeed::new(DeribitMapper::new(20, shm));
        let (first, both) = (
            parse_names("BTC-1JAN27"),
            parse_names("BTC-1JAN27,BTC-3JAN27"),
        );
        let sent = feed.change(&first, &both);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains(r#"{"channels":["book.BTC-3JAN27.100ms","trades.BTC-3JAN27.100ms","ticker.BTC-3JAN27.100ms"]}"#));
        let sent = feed.change(&both, &both[1..]);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("public/unsubscribe") && sent[0].contains("book.BTC-1JAN27"));
        assert!(feed.change(&both, &both).is_empty());
    }

    /// A fault in earlier versions: options with a decimal strike had no data.
    #[test]
    fn a_decimal_strike_is_spelled_as_the_exchange_does() {
        for name in [
            "XRP_USDC-28DEC26-2d65-C",
            "XRP_USDC-CS-1JAN27-0d82_0d9",
            "DOGE-1DEC26-D",
        ] {
            assert_eq!(spelled(&name.to_ascii_uppercase()), name);
            assert_eq!(channel("book", name), format!("book.{name}.100ms"));
        }
    }

    /// New instruments on every connection must not need more requests than the exchange takes.
    #[test]
    fn many_instruments_make_connections_larger_and_not_more() {
        for (count, size, requests) in [(1, 160, 1), (1280, 160, 1), (1281, 161, 1), (4000, 500, 3)]
        {
            assert_eq!(connection_size(count), size);
            assert!(count.div_ceil(size) <= MAX_CONNECTIONS);
            let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
            let mut feed = DeribitFeed::new(DeribitMapper::new(20, shm));
            let names: Vec<String> = (0..size).map(|n| format!("BTC-{n}")).collect();
            // And the one for the heartbeat.
            assert_eq!(feed.change(&[], &names).len(), requests + 1);
        }
    }

    #[test]
    fn a_new_name_is_told_apart() {
        use crate::mapper::Action;
        let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
        let mut mapper = DeribitMapper::new(20, shm);
        mapper.register("X", &REPLAYED);
        let mut state = |name: &str| {
            let data = json!({"instrument_name": name, "state": "open", "timestamp": 1});
            let message =
                json!({"method": "subscription", "params": {"channel": STATES, "data": data}});
            mapper.on_ws_text(&message.to_string())
        };
        assert!(state("X").is_none());
        let unknown = state("NEW");
        assert!(
            matches!(unknown, Some(Action::Unknown(name, TradingStatus::Trading)) if name == "NEW")
        );
    }
}
