#![forbid(unsafe_code)]

//! `hw-adapter-deribit` — isolated Deribit v2 public market-data adapter for Highway.
//!
//! Fixes all legacy Deribit MD gaps:
//! - Full Options Greeks & IV (`DELTA`, `GAMMA`, `VEGA`, `THETA`, `MARK_IV`, `BID_IV`, `ASK_IV`, `UNDERLYING_PX`)
//! - Incremental `book.{inst}.100ms` sync with `type: "snapshot" | "change"`, `"new" | "change" | "delete"`,
//!   and `prev_change_id == last_seq` continuity check (auto-resubscribe on gap)
//! - Single multiplexed WS with JSON-RPC `public/set_heartbeat` (30s) + `test_request` -> `public/test`
//! - Full `mainnet` (`www.deribit.com`) and `testnet` (`test.deribit.com`) support

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ahash::RandomState;
use anyhow::{bail, Context, Result};
use clap::Parser;
use hashbrown::HashMap;
use hw_crypto::{
    build_rest_client, get_json, init_stderr_logger, listed, normalize_trade_id,
    parse_json_decimal, parse_names, run_managed_ws, sanitize_symbol, BookLevelRaw,
    CryptoShmPublisher, Listed, Listing, LocalOrderBook, ManagedWsConfig, Network, PingStrategy,
    WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID, KEY_BIDDEPTH, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA,
    KEY_INDEX_PRICE, KEY_LAST, KEY_MARK_IV, KEY_MARK_PRICE, KEY_OFFER, KEY_OFFERDEPTH,
    KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_STRIKE, KEY_THETA, KEY_UNDERLYING_PX, KEY_VEGA,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::{info, warn};
use serde_json::{json, Value};
use tokio::sync::mpsc;

const RATE_SCALE: u8 = 8;

/// Turns the percentages of the exchange into fractions of [`RATE_SCALE`], as other venues
/// send their volatility.
const PERCENT_SCALE: u8 = RATE_SCALE - 2;

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
enum Ended {
    Finished,
    HubRestarted,
}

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

fn classify_deribit_inst(name: &str) -> (&'static str, SourceId, InstrumentClass) {
    let upper = name.to_ascii_uppercase();
    if upper.ends_with("-PERPETUAL") {
        ("PERP", SourceId::DeribitDeriv, InstrumentClass::Perpetual)
    } else if upper.ends_with("-C") || upper.ends_with("-P") {
        ("OPT", SourceId::DeribitDeriv, InstrumentClass::Option)
    } else if upper.contains('_') && !upper.contains('-') {
        ("SPOT", SourceId::DeribitSpot, InstrumentClass::Spot)
    } else {
        ("FUT", SourceId::DeribitDeriv, InstrumentClass::Future)
    }
}

struct InstState {
    local_id: u32,
    book: LocalOrderBook,
}

pub enum DeribitAction {
    None,
    SendJson(String),
    ResyncBook(String),
}

pub struct DeribitMapper {
    book_depth: usize,
    pub pub_shm: CryptoShmPublisher,
    by_inst: HashMap<String, InstState, RandomState>,
}

impl DeribitMapper {
    fn new(book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            book_depth,
            pub_shm,
            by_inst: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub fn register_instrument(
        &mut self,
        name: &str,
        px_decimals: u8,
        qty_decimals: u8,
        ref_pairs: &[(KeyId, i64)],
    ) -> u32 {
        let key = name.trim().to_ascii_uppercase();
        if let Some(st) = self.by_inst.get(&key) {
            return st.local_id;
        }
        let (board, source, class) = classify_deribit_inst(&key);
        let path = format!("DERIBIT.{board}.{}", sanitize_symbol(&key));
        let local_id = self.pub_shm.register_instrument(
            &path,
            source,
            class,
            px_decimals,
            qty_decimals,
            ref_pairs,
        );
        self.by_inst.insert(
            key,
            InstState {
                local_id,
                book: LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth),
            },
        );
        local_id
    }

    pub fn reset_all_books(&mut self) {
        for st in self.by_inst.values_mut() {
            st.book.reset();
        }
        self.pub_shm.forget_resyncs();
    }

    pub fn on_ws_text(&mut self, raw: &str) -> DeribitAction {
        let Ok(v) = serde_json::from_str::<Value>(raw) else {
            return DeribitAction::None;
        };
        if let Some(err) = v.get("error") {
            warn!("[deribit] json-rpc error: {err}");
            return DeribitAction::None;
        }
        let Some(method) = v.get("method").and_then(Value::as_str) else {
            return DeribitAction::None;
        };
        if method == "heartbeat" {
            if v.pointer("/params/type").and_then(Value::as_str) == Some("test_request") {
                return DeribitAction::SendJson(
                    json!({"jsonrpc": "2.0", "id": 9999, "method": "public/test", "params": {}})
                        .to_string(),
                );
            }
            return DeribitAction::None;
        }
        if method != "subscription" {
            return DeribitAction::None;
        }
        let Some(channel) = v.pointer("/params/channel").and_then(Value::as_str) else {
            return DeribitAction::None;
        };
        let Some(data) = v.pointer("/params/data") else {
            return DeribitAction::None;
        };

        if channel.starts_with("book.") {
            return self.handle_book(data);
        } else if channel.starts_with("trades.") {
            self.handle_trades(data);
        } else if channel.starts_with("ticker.") {
            self.handle_ticker(data);
        }
        DeribitAction::None
    }

    fn handle_book(&mut self, data: &Value) -> DeribitAction {
        let Some(name) = data.get("instrument_name").and_then(Value::as_str) else {
            return DeribitAction::None;
        };
        let key = name.to_ascii_uppercase();
        let Some(st) = self.by_inst.get_mut(&key) else {
            return DeribitAction::None;
        };
        let msg_type = data
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("snapshot");
        let change_id = data.get("change_id").and_then(Value::as_u64).unwrap_or(0);
        let prev_change_id = data.get("prev_change_id").and_then(Value::as_u64);
        let ts_ns = data.get("timestamp").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
        let bids = parse_deribit_levels(data.get("bids"));
        let asks = parse_deribit_levels(data.get("asks"));

        if msg_type == "snapshot" {
            let ops = st.book.apply_snapshot(change_id, &bids, &asks);
            self.pub_shm
                .emit_book_ops(st.local_id, ts_ns, change_id as u32, &ops);
            self.pub_shm.book_loaded(st.local_id);
            DeribitAction::None
        } else if msg_type == "change" && st.book.synced {
            if let Some(prev) = prev_change_id {
                if prev != st.book.last_seq {
                    warn!(
                        "[deribit] {key} change_id gap (last={}, prev={}, cur={}) -> resync",
                        st.book.last_seq, prev, change_id
                    );
                    st.book.reset();
                    self.pub_shm.begin_resync(st.local_id);
                    return DeribitAction::ResyncBook(key);
                }
            }
            let ops = st.book.apply_deltas(change_id, &bids, &asks);
            if !ops.is_empty() {
                self.pub_shm
                    .emit_book_ops(st.local_id, ts_ns, change_id as u32, &ops);
            }
            DeribitAction::None
        } else {
            DeribitAction::None
        }
    }

    fn handle_trades(&mut self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        for row in arr {
            let Some(name) = row.get("instrument_name").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_inst.get(&name.to_ascii_uppercase()) else {
                continue;
            };
            let Some(px) = row
                .get("price")
                .and_then(|v| parse_json_decimal(v, st.book.px_decimals))
            else {
                continue;
            };
            let Some(qty) = row
                .get("amount")
                .and_then(|v| parse_json_decimal(v, st.book.qty_decimals))
            else {
                continue;
            };
            let tid = row
                .get("trade_id")
                .and_then(Value::as_str)
                .map(normalize_trade_id)
                .unwrap_or(0);
            let side = match row.get("direction").and_then(Value::as_str) {
                Some("buy") => 1,
                Some("sell") => 2,
                _ => 0,
            };
            let ts_ns = row.get("timestamp").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
            self.pub_shm
                .emit_trade(st.local_id, ts_ns, px, qty, tid, side);
        }
    }

    fn handle_ticker(&mut self, data: &Value) {
        let Some(name) = data.get("instrument_name").and_then(Value::as_str) else {
            return;
        };
        let Some(st) = self.by_inst.get(&name.to_ascii_uppercase()) else {
            return;
        };
        let (local_id, px_dec, qty_dec) = (st.local_id, st.book.px_decimals, st.book.qty_decimals);
        let ts_ns = data.get("timestamp").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(18);

        for (field, key, scale) in [
            ("best_bid_price", KEY_BID, px_dec),
            ("best_bid_amount", KEY_BIDDEPTH, qty_dec),
            ("best_ask_price", KEY_OFFER, px_dec),
            ("best_ask_amount", KEY_OFFERDEPTH, qty_dec),
            ("last_price", KEY_LAST, px_dec),
            ("mark_price", KEY_MARK_PRICE, px_dec),
            ("index_price", KEY_INDEX_PRICE, px_dec),
            ("underlying_price", KEY_UNDERLYING_PX, px_dec),
            ("open_interest", KEY_OPENPOSITION, qty_dec),
            ("funding_8h", KEY_FUNDING_RATE, RATE_SCALE),
            ("mark_iv", KEY_MARK_IV, PERCENT_SCALE),
            ("bid_iv", KEY_BID_IV, PERCENT_SCALE),
            ("ask_iv", KEY_ASK_IV, PERCENT_SCALE),
        ] {
            if let Some(v) = data
                .get(field)
                .and_then(|val| parse_json_decimal(val, scale))
            {
                pairs.push((key, v));
            }
        }
        // Full Options Greeks (`greeks.{delta,gamma,vega,theta}`).
        if let Some(greeks) = data.get("greeks") {
            for (field, key) in [
                ("delta", KEY_DELTA),
                ("gamma", KEY_GAMMA),
                ("vega", KEY_VEGA),
                ("theta", KEY_THETA),
            ] {
                if let Some(v) = greeks
                    .get(field)
                    .and_then(|val| parse_json_decimal(val, RATE_SCALE))
                {
                    pairs.push((key, v));
                }
            }
        }

        self.pub_shm.emit_kv_diffed(local_id, ts_ns, &pairs);
    }
}

/// Parse Deribit book level entries: either `[px, sz]` (snapshot) or `["new"|"change"|"delete", px, sz]` (delta).
fn parse_deribit_levels(val: Option<&Value>) -> Vec<BookLevelRaw> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|row| {
            let cols = row.as_array()?;
            if cols.len() >= 3 && cols[0].is_string() {
                let action = cols[0].as_str()?;
                let px = json_num_to_string(&cols[1])?;
                let sz = if action == "delete" {
                    "0".to_string()
                } else {
                    json_num_to_string(&cols[2])?
                };
                Some(BookLevelRaw::new(px, sz, 0))
            } else if cols.len() >= 2 {
                let px = json_num_to_string(&cols[0])?;
                let sz = json_num_to_string(&cols[1])?;
                Some(BookLevelRaw::new(px, sz, 0))
            } else {
                None
            }
        })
        .collect()
}

fn json_num_to_string(v: &Value) -> Option<String> {
    match v {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) => Some(s.clone()),
        _ => None,
    }
}

/// The parts of the exchange's list that have `instruments`. All of it takes 10 s.
async fn listing(
    client: &reqwest::Client,
    rest_base: &str,
    instruments: &[String],
) -> Result<Listing> {
    let parts: BTreeSet<(&str, Option<&str>)> = instruments.iter().map(|i| list_part(i)).collect();
    let mut listing = Listing::new();
    for (currency, kind) in parts {
        let mut request = client
            .get(format!("{rest_base}/public/get_instruments"))
            .query(&[("currency", currency), ("expired", "false")]);
        if let Some(kind) = kind {
            request = request.query(&[("kind", kind)]);
        }
        let Some(answer) = get_json(request).await? else {
            continue;
        };
        let rows = answer.get("result").and_then(Value::as_array);
        listing.extend(
            rows.context("no result in the answer")?
                .iter()
                .filter_map(listed_row),
        );
    }
    Ok(listing)
}

/// Currency and kind to ask for. Perpetuals and spot are few, options and dated futures are
/// asked for by the currency that they are paid in.
fn list_part(name: &str) -> (&str, Option<&str>) {
    match classify_deribit_inst(name).0 {
        "PERP" => ("any", Some("future")),
        "SPOT" => ("any", Some("spot")),
        _ => {
            let pair = name.split_once('-').map_or(name, |(pair, _)| pair);
            (pair.split_once('_').map_or(pair, |(_, quote)| quote), None)
        }
    }
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let number = |field| row.get(field).and_then(json_num_to_string);
    // Mark prices are finer than the step.
    let (tick, lot) = (number("tick_size")?, number("min_trade_amount")?);
    let mut listed = Listed::with_min_decimals(&tick, &lot, 4, 2)?;
    if let Some(kind) = row.get("option_type").and_then(Value::as_str) {
        let code = if kind.eq_ignore_ascii_case("call") {
            1
        } else {
            2
        };
        listed.refs.push((KEY_OPTIONTYPE, code));
    }
    let strike = row.get("strike");
    if let Some(strike) = strike.and_then(|v| parse_json_decimal(v, listed.px_decimals)) {
        listed.refs.push((KEY_STRIKE, strike));
    }
    let name = row.get("instrument_name")?.as_str()?;
    Some((name.to_ascii_uppercase(), listed))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[deribit] hw-core restarted; starting over");
    }
    Ok(())
}

fn open_mapper(cli: &Cli) -> Result<DeribitMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::DeribitDeriv);
    Ok(DeribitMapper::new(cli.book_depth, pub_shm))
}

async fn run(cli: &Cli) -> Result<Ended> {
    let net = Network::parse(&cli.network);
    let requested = parse_names(&cli.instruments);
    if requested.is_empty() {
        bail!("--instruments must contain at least one Deribit instrument");
    }

    if let Some(replay_path) = &cli.replay {
        let mut mapper = open_mapper(cli)?;
        for inst in &requested {
            mapper.register_instrument(inst, 4, 2, &[]);
        }
        let file = File::open(replay_path)?;
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            if !line.trim().is_empty() {
                mapper.on_ws_text(&line);
            }
        }
        mapper.pub_shm.heartbeat();
        return Ok(Ended::Finished);
    }

    let (ws_url, rest_base) = endpoints(net);
    let client = build_rest_client(10)?;
    let found = tokio::select! {
        // CANCEL-SAFE: nothing has been sent to `hw-core` yet.
        _ = tokio::signal::ctrl_c() => return Ok(Ended::Finished),
        found = listed("deribit", &requested, || listing(&client, rest_base, &requested)) => found,
    };
    if found.is_empty() {
        bail!(
            "the exchange lists none of --instruments {}",
            cli.instruments
        );
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli)?;
    let mut instruments = Vec::with_capacity(found.len());
    for (name, entry) in found {
        mapper.register_instrument(&name, entry.px_decimals, entry.qty_decimals, &entry.refs);
        instruments.push(name);
    }
    info!(
        "[deribit] network={:?} registered {} instruments",
        net,
        instruments.len()
    );

    let mut channels = Vec::with_capacity(instruments.len() * 3);
    for inst in &instruments {
        channels.push(format!("book.{inst}.100ms"));
        channels.push(format!("trades.{inst}.100ms"));
        channels.push(format!("ticker.{inst}.100ms"));
    }

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let mut ws_cfg = ManagedWsConfig::new("deribit", ws_url, PingStrategy::Disabled);
    ws_cfg.read_idle_timeout = Duration::from_secs(65);
    let ws_shutdown = Arc::clone(&shutdown);
    tokio::spawn(async move {
        run_managed_ws(ws_cfg, ws_shutdown, ev_tx, out_rx).await;
    });

    let mut rpc_id: u64 = 1;
    let mut hb_tick = tokio::time::interval(Duration::from_millis(500));
    let ended = loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                break Ended::Finished;
            }
            _ = hb_tick.tick() => {
                mapper.pub_shm.heartbeat();
                if mapper.pub_shm.hub_restarted() {
                    break Ended::HubRestarted;
                }
            }
            ev = ev_rx.recv() => {
                let Some(ev) = ev else { break Ended::Finished };
                match ev {
                    WsEvent::Connected => {
                        mapper.reset_all_books();
                        mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
                        rpc_id += 1;
                        let _ = out_tx.send(
                            json!({"jsonrpc": "2.0", "id": rpc_id, "method": "public/set_heartbeat", "params": {"interval": 30}}).to_string()
                        );
                        for chunk in channels.chunks(50) {
                            rpc_id += 1;
                            let _ = out_tx.send(
                                json!({"jsonrpc": "2.0", "id": rpc_id, "method": "public/subscribe", "params": {"channels": chunk}}).to_string()
                            );
                        }
                        mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                        mapper.pub_shm.emit_status(SourceStatus::Online);
                    }
                    WsEvent::Text(txt) => match mapper.on_ws_text(&txt) {
                        DeribitAction::None => {}
                        DeribitAction::SendJson(reply) => {
                            let _ = out_tx.send(reply);
                        }
                        DeribitAction::ResyncBook(inst) => {
                            let ch = format!("book.{inst}.100ms");
                            rpc_id += 1;
                            let _ = out_tx.send(
                                json!({"jsonrpc": "2.0", "id": rpc_id, "method": "public/unsubscribe", "params": {"channels": [ch]}}).to_string()
                            );
                            rpc_id += 1;
                            let _ = out_tx.send(
                                json!({"jsonrpc": "2.0", "id": rpc_id, "method": "public/subscribe", "params": {"channels": [ch]}}).to_string()
                            );
                        }
                    },
                    WsEvent::Binary(_) => {}
                    WsEvent::Disconnected(_) => {
                        mapper.reset_all_books();
                        mapper.pub_shm.emit_status(SourceStatus::Stale);
                    }
                }
            }
        }
    };
    // ORDERING: a plain stop flag for the websocket task; no other data goes with it.
    shutdown.store(true, Ordering::Relaxed);
    Ok(ended)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deribit_option_greeks_iv_incremental_book_and_gap() {
        let mut mapper =
            DeribitMapper::new(20, CryptoShmPublisher::in_memory(SourceId::DeribitDeriv));
        let id = mapper.register_instrument("BTC-26DEC26-100000-C", 4, 2, &[]);
        assert_eq!(
            mapper.pub_shm.meta(id).unwrap().path,
            "DERIBIT.OPT.BTC-26DEC26-100000-C"
        );

        // Snapshot book
        let snap = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"snapshot","timestamp":1700000001000,"instrument_name":"BTC-26DEC26-100000-C","change_id":500,"bids":[["new",0.0550,10.0]],"asks":[["new",0.0575,8.0]]}}}"#;
        assert!(matches!(mapper.on_ws_text(snap), DeribitAction::None));
        assert_eq!(
            mapper.by_inst["BTC-26DEC26-100000-C"].book.best_bid(),
            Some((550, 1000))
        );

        // Delta delete bid & update ask
        let chg = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"change","timestamp":1700000001100,"instrument_name":"BTC-26DEC26-100000-C","prev_change_id":500,"change_id":501,"bids":[["delete",0.0550,0]],"asks":[["change",0.0575,12.5]]}}}"#;
        assert!(matches!(mapper.on_ws_text(chg), DeribitAction::None));
        assert_eq!(mapper.by_inst["BTC-26DEC26-100000-C"].book.best_bid(), None);
        assert_eq!(
            mapper.by_inst["BTC-26DEC26-100000-C"].book.best_ask(),
            Some((575, 1250))
        );

        // Gap triggers ResyncBook
        let gap = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"change","timestamp":1700000001200,"instrument_name":"BTC-26DEC26-100000-C","prev_change_id":999,"change_id":1000,"bids":[],"asks":[]}}}"#;
        assert!(matches!(
            mapper.on_ws_text(gap),
            DeribitAction::ResyncBook(_)
        ));

        // Option ticker with full Greeks & IV
        let tk = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"ticker.BTC-26DEC26-100000-C.100ms","data":{"timestamp":1700000002000,"instrument_name":"BTC-26DEC26-100000-C","mark_price":0.0560,"index_price":95000.0,"underlying_price":95500.0,"mark_iv":58.25,"bid_iv":57.8,"ask_iv":58.7,"greeks":{"delta":0.4215,"gamma":0.00002,"vega":145.5,"theta":-82.1}}}}"#;
        mapper.on_ws_text(tk);

        let slots = mapper.pub_shm.take_mem_slots();
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_DELTA && kv.values[i] == 42_150_000)
            })
        }));
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_MARK_IV && kv.values[i] == 58_250_000)
            })
        }));
    }

    fn marks(slots: &[hw_types::BusSlot]) -> Vec<SourceStatus> {
        let status =
            |slot: &hw_types::BusSlot| slot.as_status().map(|s| SourceStatus::from_u8(s.status));
        slots.iter().filter_map(status).collect()
    }

    #[test]
    fn asks_only_for_the_part_with_the_instrument() {
        for (name, part) in [
            ("BTC-PERPETUAL", ("any", Some("future"))),
            ("AVAX_USDC-PERPETUAL", ("any", Some("future"))),
            ("ETH_BTC", ("any", Some("spot"))),
            ("BTC-29JAN27-90000-C", ("BTC", None)),
            ("AVAX_USDC-27DEC26-5-P", ("USDC", None)),
            ("ETH-26MAR27", ("ETH", None)),
        ] {
            assert_eq!(list_part(name), part, "{name}");
        }
    }

    #[test]
    fn reads_the_listed_steps() {
        let row = json!({"instrument_name": "BTC-29JAN27-90000-C", "tick_size": 0.0001, "min_trade_amount": 0.1, "option_type": "call", "strike": 90000.0});
        let (name, option) = listed_row(&row).unwrap();
        assert_eq!(
            (name.as_str(), option.px_decimals, option.qty_decimals),
            ("BTC-29JAN27-90000-C", 4, 2)
        );
        assert!(option.refs.contains(&(KEY_OPTIONTYPE, 1)));
        assert!(option.refs.contains(&(KEY_STRIKE, 900_000_000)));
        let row = json!({"instrument_name": "1000MOG_USDC-PERPETUAL", "tick_size": 1e-8, "min_trade_amount": 1.0});
        assert_eq!(listed_row(&row).unwrap().1.px_decimals, 8);
    }

    #[test]
    fn a_resync_ends_with_the_next_snapshot() {
        let shm = CryptoShmPublisher::in_memory(SourceId::DeribitDeriv);
        let mut mapper = DeribitMapper::new(20, shm);
        mapper.register_instrument("X", 1, 0, &[]);
        let frame = |kind, id: u64, prev: u64| {
            json!({"method": "subscription", "params": {"channel": "book.X.100ms", "data": {
                "type": kind, "timestamp": 1, "instrument_name": "X", "change_id": id,
                "prev_change_id": prev, "bids": [["new", 1.0, 7.0]], "asks": []
            }}})
            .to_string()
        };
        assert!(matches!(
            mapper.on_ws_text(&frame("snapshot", 10, 0)),
            DeribitAction::None
        ));
        assert!(matches!(
            mapper.on_ws_text(&frame("change", 13, 12)),
            DeribitAction::ResyncBook(_)
        ));
        assert!(matches!(
            mapper.on_ws_text(&frame("snapshot", 20, 0)),
            DeribitAction::None
        ));
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            marks(&mapper.pub_shm.take_mem_slots()),
            [ResyncBegin, ResyncEnd, Online]
        );
    }
}
