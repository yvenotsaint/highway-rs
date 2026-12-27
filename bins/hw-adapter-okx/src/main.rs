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

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::Parser;
use hw_crypto::{
    build_rest_client, changed_topics, first_listing, init_stderr_logger, listed, parse_names,
    replay, statuses, unless_stopped, watch_statuses, ConnectPace, CryptoShmPublisher, Ended, Feed,
    GroupedFeed, Groups, Listed, ManagedWsConfig, Network, PingStrategy, Selected, Selection,
    TradingStatus, Watched, STATUS_INTERVAL,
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

/// The exchange closes connections that read too slowly, and names no number. The channels of
/// this many instruments have less than the 64 KB that it allows.
const SYMBOLS_PER_CONNECTION: usize = 100;

/// The exchange takes three new connections in a second from an address.
const CONNECT_GAP: Duration = Duration::from_millis(400);

/// Wait before a refused subscription is asked for again. The exchange announces an instrument
/// some seconds before its order books know it.
const ASK_AGAIN: Duration = Duration::from_secs(15);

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

    let feed = OkxFeed::new(inst_type, mapper);
    let ws = ws_config(inst_type, net);
    let groups = Groups::new(feed, ws, SYMBOLS_PER_CONNECTION, names.clone());
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move {
            let listing = listing::fetch(&client, OKX_REST, net, inst_type, &names).await?;
            Ok(statuses(listing))
        }
    };
    let statuses = watch_statuses("okx", STATUS_INTERVAL, watched, ask_again);
    Ok(groups.run_with_statuses(statuses).await)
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
    let mut feed = OkxFeed::new(inst_type, open_mapper(cli, inst_type)?);
    feed.selected = Selected::new("okx", selection);
    let listings = feed.selected.watch_listings(STATUS_INTERVAL, ask);
    let ws = ws_config(inst_type, net);
    let mut groups = Groups::new(feed, ws, SYMBOLS_PER_CONNECTION, Vec::new());
    groups.on_listing(listing);
    let count = groups.count();
    info!("[okx] inst_type={inst_type:?} network={net:?} selected {count} symbols");
    Ok(groups.run_with_listings(listings).await)
}

/// OKX wants the bare word "ping".
fn ws_config(inst_type: InstType, net: Network) -> ManagedWsConfig {
    let ping = PingStrategy::TextFrame("ping".into());
    let mut config = ManagedWsConfig::new(format!("okx-{inst_type:?}"), ws_url(net), ping);
    config.pace = Some(ConnectPace::new(CONNECT_GAP));
    config
}

fn replay_file(cli: &Cli, inst_type: InstType, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli, inst_type)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    replay(&mut OkxFeed::new(inst_type, mapper), path)?;
    Ok(Ended::Finished)
}

fn open_mapper(cli: &Cli, inst_type: InstType) -> Result<OkxMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, inst_type.source_id());
    Ok(OkxMapper::new(inst_type, cli.book_depth, pub_shm))
}

/// What the data of these instruments needs. Connections with the same index or family each ask
/// for it.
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
    args
}

struct OkxFeed {
    inst_type: InstType,
    mapper: OkxMapper,
    selected: Selected,
    /// Refused subscriptions, by channel and instrument, and when to ask again.
    refused: BTreeMap<(String, String), Instant>,
    ask_again: Duration,
}

impl OkxFeed {
    fn new(inst_type: InstType, mapper: OkxMapper) -> Self {
        Self {
            inst_type,
            mapper,
            selected: Selected::nothing("okx"),
            refused: BTreeMap::new(),
            ask_again: ASK_AGAIN,
        }
    }

    /// Publish a message, with the index prices and Greeks of `own` only. Returns what to ask for
    /// again.
    fn publish(&mut self, text: &str, own: Option<&[String]>) -> Vec<String> {
        let reload = self.mapper.on_ws_text(text, own);
        for (name, status) in self.mapper.take_unknown() {
            self.selected.heard_of(&name, status);
        }
        let mut requests = self.refused_before(own.unwrap_or_default());
        for subscription in self.mapper.take_refused() {
            if let Some(at) = Instant::now().checked_add(self.ask_again) {
                self.refused.insert(subscription, at);
            }
        }
        if let Some(name) = reload {
            let args = [json!({"channel": "books", "instId": name})];
            requests.extend(["unsubscribe", "subscribe"].map(|op| request(op, &args)));
        }
        requests
    }

    /// What to ask for again on the connection of `own`, because it is time.
    fn refused_before(&mut self, own: &[String]) -> Vec<String> {
        if self.refused.is_empty() {
            return Vec::new();
        }
        let now = Instant::now();
        let is_due = |(_, name): &(String, String), at: &Instant| *at <= now && own.contains(name);
        let mut args = Vec::new();
        self.refused.retain(|subscription, at| {
            let is_due = is_due(subscription, at);
            if is_due {
                let (channel, name) = subscription;
                args.push(json!({"channel": channel, "instId": name}));
            }
            !is_due
        });
        requests("subscribe", &args)
    }
}

impl Feed for OkxFeed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher {
        &mut self.mapper.pub_shm
    }

    fn reset_books(&mut self) {
        self.mapper.reset_books();
    }

    /// Changes of the state. The exchange sends them for the whole market.
    fn subscriptions(&mut self) -> Vec<String> {
        let states = json!({"channel": "instruments", "instType": self.inst_type.api_name()});
        vec![request("subscribe", &[states])]
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        self.publish(text, None)
    }
}

impl GroupedFeed for OkxFeed {
    fn selected(&mut self) -> &mut Selected {
        &mut self.selected
    }

    fn register(&mut self, name: &str, listed: &Listed) -> u32 {
        self.mapper.register(name, listed)
    }

    fn forget(&mut self, name: &str) {
        self.mapper.forget(name);
        self.refused.retain(|(_, refused), _| refused != name);
    }

    fn reset_books_of(&mut self, names: &[String]) -> Vec<u32> {
        self.mapper.reset_books_of(names)
    }

    fn change(&mut self, before: &[String], after: &[String]) -> Vec<String> {
        let args = |names| subscription_args(self.inst_type, names);
        let (new, ended) = changed_topics(&args(before), &args(after));
        let mut changes = requests("unsubscribe", &ended);
        changes.extend(requests("subscribe", &new));
        changes
    }

    fn on_text_of(&mut self, names: &[String], text: &str) -> Vec<String> {
        self.publish(text, Some(names))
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

    fn feed(inst_type: InstType, symbols: &[String]) -> OkxFeed {
        let shm = CryptoShmPublisher::in_memory(SourceId::OkxDeriv);
        let mut mapper = OkxMapper::new(inst_type, 20, shm);
        for symbol in symbols {
            mapper.register(symbol, &REPLAYED);
        }
        OkxFeed::new(inst_type, mapper)
    }

    #[test]
    fn asks_for_every_channel_and_for_a_book_with_a_gap() {
        let symbols = parse_names("BTC-USDT-SWAP,ETH-USDT-SWAP");
        let mut feed = feed(InstType::Swap, &symbols);
        // Six channels each and two indices.
        assert_eq!(subscription_args(InstType::Swap, &symbols).len(), 14);
        let sent = feed.change(&[], &symbols);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].starts_with(r#"{"args":[{"channel":"books","instId":"BTC-USDT-SWAP"},"#));
        let states = r#"{"args":[{"channel":"instruments","instType":"SWAP"}],"op":"subscribe"}"#;
        assert_eq!(feed.subscriptions(), [states]);
        let book = |action: &str, previous: i64| {
            let data = json!([{"bids": [], "asks": [], "seqId": 10, "prevSeqId": previous}]);
            json!({"arg": {"channel": "books", "instId": symbols[0]}, "action": action, "data": data}).to_string()
        };
        assert!(feed.on_text(&book("snapshot", -1)).is_empty());
        assert_eq!(
            feed.on_text_of(&symbols, &book("update", 5)),
            ["unsubscribe", "subscribe"].map(|op| format!(
                r#"{{"args":[{{"channel":"books","instId":"BTC-USDT-SWAP"}}],"op":"{op}"}}"#
            ))
        );
    }

    #[test]
    fn options_have_a_summary_of_their_family() {
        let args = subscription_args(InstType::Option, &parse_names("BTC-USD-261225-50000-C"));
        assert_eq!(args.len(), 7);
        assert_eq!(
            args[6],
            json!({"channel": "opt-summary", "instFamily": "BTC-USD"})
        );
    }

    #[test]
    fn futures_of_two_families_ask_for_their_index_once() {
        let args = subscription_args(
            InstType::Futures,
            &parse_names("BTC-USD-270129,BTC-USD_UM-270129"),
        );
        let indices: Vec<_> = args
            .iter()
            .filter(|arg| arg["channel"] == "index-tickers")
            .collect();
        assert_eq!(
            indices,
            [&json!({"channel": "index-tickers", "instId": "BTC-USD"})]
        );
    }

    /// Two connections get the data of the family, and each publishes that of its own options. If
    /// one is lost, the other must not write to its instruments.
    #[test]
    fn data_of_a_family_is_published_for_the_own_options() {
        let both = parse_names("BTC-USD-270101-50000-C,BTC-USD-270101-50500-C");
        let mut feed = feed(InstType::Option, &both);
        feed.publisher().take_mem_slots();
        let greeks = |name: &String| json!({"instId": name, "deltaBS": "0.5", "ts": "1"});
        let summary = json!({
            "arg": {"channel": "opt-summary", "instFamily": "BTC-USD"},
            "data": both.iter().map(greeks).collect::<Vec<_>>()});
        let price = json!({"arg": {"channel": "index-tickers", "instId": "BTC-USD"},
            "data": [{"instId": "BTC-USD", "idxPx": "50000", "ts": "1"}]});
        for name in &both {
            let own = std::slice::from_ref(name);
            let local_id = feed.reset_books_of(own)[0];
            for message in [&summary, &price] {
                feed.on_text_of(own, &message.to_string());
                let slots = feed.publisher().take_mem_slots();
                assert!(!slots.is_empty());
                assert!(slots.iter().all(|slot| slot.hdr.inst == local_id));
            }
        }
    }

    #[test]
    fn a_connection_stays_below_the_limit() {
        for (inst_type, name) in [
            (InstType::Option, "BTC-USD-271231-1000000-C"),
            (InstType::Futures, "1000000BABYDOGE-USDT_UM-271231"),
        ] {
            let names = vec![name.to_owned(); SYMBOLS_PER_CONNECTION];
            let args = subscription_args(inst_type, &names);
            let length: usize = args.iter().map(|arg| arg.to_string().len() + 1).sum();
            assert!(length < 64_000, "{length}");
        }
    }

    #[test]
    fn subscriptions_follow_the_list() {
        let mut feed = feed(InstType::Futures, &[]);
        let (first, both) = (parse_names("BTC-USD-1"), parse_names("BTC-USD-1,BTC-USD-2"));
        // The index is there already.
        let sent = feed.change(&first, &both);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].matches("BTC-USD-2").count(), 6);
        assert!(!sent[0].contains("index-tickers"));
        // It stays for the other one.
        let sent = feed.change(&both, &both[1..]);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("unsubscribe") && sent[0].matches("BTC-USD-1").count() == 6);
        assert!(!sent[0].contains("index-tickers"));
    }

    #[test]
    fn a_new_name_is_told_apart() {
        let own = parse_names("X");
        let mut feed = feed(InstType::Swap, &own);
        for name in ["X", "NEW"] {
            let data = json!([{"instId": name, "state": "preopen"}]);
            let message = json!({"arg": {"channel": "instruments"}, "data": data}).to_string();
            assert_eq!(feed.mapper.on_ws_text(&message, Some(&own)), None);
        }
        let expected = [("NEW".to_owned(), TradingStatus::PreOpen)];
        assert_eq!(feed.mapper.take_unknown(), expected);
    }

    /// A fault in an earlier version: a new option had no data until the connection was lost,
    /// because the exchange had announced it before its order books knew it.
    #[test]
    fn a_refused_subscription_is_asked_for_again() {
        let names = parse_names("BTC-USD-261229-49750-C,BTC-USD-261229-49750-P");
        let mut feed = feed(InstType::Option, &names);
        let (own, other) = names.split_at(1);
        let refusal = json!({"event": "error", "code": "60018", "msg": "Subscribe failed, wrong URL or channel:books,instId:BTC-USD-261229-49750-C doesn't exist. Please use the correct URL, channel and parameters referring to API document."}).to_string();
        // Not at once.
        assert!(feed.on_text_of(own, &refusal).is_empty());
        assert!(feed.on_text_of(own, "pong").is_empty());

        feed.ask_again = Duration::ZERO;
        assert!(feed.on_text_of(own, &refusal).is_empty());
        // The connection of another instrument does not ask for it.
        assert!(feed.on_text_of(other, "pong").is_empty());
        let again =
            r#"{"args":[{"channel":"books","instId":"BTC-USD-261229-49750-C"}],"op":"subscribe"}"#;
        assert_eq!(feed.on_text_of(own, "pong"), [again]);
        assert!(feed.on_text_of(own, "pong").is_empty());

        // Refused again, and then delisted.
        assert!(feed.on_text_of(own, &refusal).is_empty());
        feed.forget(&names[0]);
        assert!(feed.on_text_of(own, "pong").is_empty());
    }
}
