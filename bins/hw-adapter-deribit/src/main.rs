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
    build_rest_client, init_stderr_logger, listed, parse_names, replay, run_feed, statuses,
    unless_stopped, watch_statuses, CryptoShmPublisher, Ended, Feed, Listed, ManagedWsConfig,
    Network, PingStrategy, TradingStatus, Watched, STATUS_INTERVAL,
};
use hw_ring::ShmSpscProducer;
use hw_types::SourceId;
use log::info;
use serde_json::{json, Value};

use crate::mapper::{Action, DeribitMapper};

/// The changes of the state of all instruments, which are few.
const STATES: &str = "instrument.state.any.any";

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
    /// Comma-separated Deribit instrument names (e.g. `BTC-PERPETUAL,ETH-PERPETUAL` or option names).
    #[arg(long, default_value = "BTC-PERPETUAL,ETH-PERPETUAL")]
    instruments: String,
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
    let requested = parse_names(&cli.instruments);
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
        bail!(
            "the exchange lists none of --instruments {}",
            cli.instruments
        );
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

    let mut feed = DeribitFeed {
        mapper,
        instruments: names.clone(),
        last_id: 0,
    };
    let ask_again = move || {
        let (client, names) = (client.clone(), names.clone());
        async move { Ok(statuses(listing::fetch(&client, rest_base, &names).await?)) }
    };
    let statuses = watch_statuses("deribit", STATUS_INTERVAL, watched, ask_again);
    Ok(run_feed(&mut feed, ws_config(ws_url), statuses).await)
}

fn replay_file(cli: &Cli, names: &[String], path: &Path) -> Result<Ended> {
    let mut mapper = open_mapper(cli)?;
    for name in names {
        mapper.register(name, &REPLAYED);
    }
    let mut feed = DeribitFeed {
        mapper,
        instruments: Vec::new(),
        last_id: 0,
    };
    replay(&mut feed, path)?;
    Ok(Ended::Finished)
}

/// The heartbeats that the adapter asks for every 30 s show that the connection is alive.
fn ws_config(url: &str) -> ManagedWsConfig {
    let mut ws = ManagedWsConfig::new("deribit", url, PingStrategy::Disabled);
    ws.read_idle_timeout = Duration::from_secs(65);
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
    instruments: Vec<String>,
    last_id: u64,
}

impl DeribitFeed {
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
        let mut channels: Vec<String> = self
            .instruments
            .iter()
            .flat_map(|name| ["book", "trades", "ticker"].map(|kind| channel(kind, name)))
            .collect();
        channels.push(STATES.to_owned());
        let mut requests = vec![self.request("public/set_heartbeat", &json!({"interval": 30}))];
        for chunk in channels.chunks(50) {
            requests.push(self.request("public/subscribe", &json!({"channels": chunk})));
        }
        requests
    }

    fn on_text(&mut self, text: &str) -> Vec<String> {
        match self.mapper.on_ws_text(text) {
            None => Vec::new(),
            Some(Action::AnswerTest) => vec![self.request("public/test", &json!({}))],
            Some(Action::ReloadBook(name)) => {
                let params = json!({"channels": [channel("book", &name)]});
                ["public/unsubscribe", "public/subscribe"]
                    .map(|method| self.request(method, &params))
                    .into()
            }
        }
    }
}

fn channel(kind: &str, instrument: &str) -> String {
    format!("{kind}.{instrument}.100ms")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_are_numbered_and_the_exchange_gets_its_answers() {
        let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
        let mut mapper = DeribitMapper::new(20, shm);
        mapper.register("X", &REPLAYED);
        let mut feed = DeribitFeed {
            mapper,
            instruments: vec!["X".into()],
            last_id: 0,
        };
        let mut sent = feed.subscriptions();
        let test = json!({"method": "heartbeat", "params": {"type": "test_request"}});
        sent.extend(feed.on_text(&test.to_string()));
        for (kind, previous) in [("snapshot", 0), ("change", 5)] {
            let data = json!({"instrument_name": "X", "type": kind, "change_id": 9, "prev_change_id": previous});
            let book = json!({"method": "subscription", "params": {"channel": "book.X.100ms", "data": data}});
            sent.extend(feed.on_text(&book.to_string()));
        }
        let expected = [
            ("public/set_heartbeat", json!({"interval": 30})),
            (
                "public/subscribe",
                json!({"channels": ["book.X.100ms", "trades.X.100ms", "ticker.X.100ms", STATES]}),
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
}
