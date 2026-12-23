#![forbid(unsafe_code)]

//! `hw-adapter-deribit` — isolated Deribit v2 public market-data adapter for Highway.
//!
//! Fixes all legacy Deribit MD gaps:
//! - Full Options Greeks & IV (`DELTA`, `GAMMA`, `VEGA`, `THETA`, `MARK_IV`, `BID_IV`, `ASK_IV`, `UNDERLYING_PX`)
//! - Incremental `book.{inst}.100ms` sync with `type: "snapshot" | "change"`, `"new" | "change" | "delete"`,
//!   and `prev_change_id == last_seq` continuity check (auto-resubscribe on gap)
//! - Single multiplexed WS with JSON-RPC `public/set_heartbeat` (30s) + `test_request` -> `public/test`
//! - Full `mainnet` (`www.deribit.com`) and `testnet` (`test.deribit.com`) support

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
    build_rest_client, decimals_from_step, init_stderr_logger, normalize_trade_id,
    parse_fixed_decimal, parse_json_decimal, run_managed_ws, sanitize_symbol, BookLevelRaw,
    CryptoShmPublisher, LocalOrderBook, ManagedWsConfig, Network, PingStrategy, WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID, KEY_BIDDEPTH, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA,
    KEY_INDEX_PRICE, KEY_LAST, KEY_LOTSIZE, KEY_MARK_IV, KEY_MARK_PRICE, KEY_MINSTEP, KEY_OFFER,
    KEY_OFFERDEPTH, KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_STRIKE, KEY_THETA, KEY_UNDERLYING_PX,
    KEY_VEGA,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::{info, warn};
use serde_json::{json, Value};
use tokio::sync::mpsc;

const RATE_SCALE: u8 = 8;

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
enum Ended {
    Finished,
    HubRestarted,
}

#[derive(Parser, Debug)]
#[command(name = "hw-adapter-deribit", about = "Isolated Deribit v2 Highway market-data adapter")]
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
        let msg_type = data.get("type").and_then(Value::as_str).unwrap_or("snapshot");
        let change_id = data.get("change_id").and_then(Value::as_u64).unwrap_or(0);
        let prev_change_id = data.get("prev_change_id").and_then(Value::as_u64);
        let ts_ns = data.get("timestamp").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
        let bids = parse_deribit_levels(data.get("bids"));
        let asks = parse_deribit_levels(data.get("asks"));

        if msg_type == "snapshot" {
            let ops = st.book.apply_snapshot(change_id, &bids, &asks);
            self.pub_shm
                .emit_book_ops(st.local_id, ts_ns, change_id as u32, &ops);
            DeribitAction::None
        } else if msg_type == "change" && st.book.synced {
            if let Some(prev) = prev_change_id {
                if prev != st.book.last_seq {
                    warn!(
                        "[deribit] {key} change_id gap (last={}, prev={}, cur={}) -> resync",
                        st.book.last_seq, prev, change_id
                    );
                    st.book.reset();
                    self.pub_shm.emit_status(SourceStatus::ResyncBegin);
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
            ("mark_iv", KEY_MARK_IV, RATE_SCALE),
            ("bid_iv", KEY_BID_IV, RATE_SCALE),
            ("ask_iv", KEY_ASK_IV, RATE_SCALE),
        ] {
            if let Some(v) = data.get(field).and_then(|val| parse_json_decimal(val, scale)) {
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

async fn fetch_secdef(
    client: &reqwest::Client,
    rest_base: &str,
    instruments: &[String],
    mapper: &mut DeribitMapper,
) {
    let mut meta: HashMap<String, Value, RandomState> = HashMap::with_hasher(RandomState::new());
    for ccy in ["BTC", "ETH", "USDC", "USDT", "SOL"] {
        let url = format!("{rest_base}/public/get_instruments?currency={ccy}&expired=false");
        if let Ok(resp) = client.get(&url).send().await {
            if let Ok(json) = resp.json::<Value>().await {
                if let Some(arr) = json.get("result").and_then(Value::as_array) {
                    for item in arr {
                        if let Some(name) = item.get("instrument_name").and_then(Value::as_str) {
                            meta.insert(name.to_ascii_uppercase(), item.clone());
                        }
                    }
                }
            }
        }
    }

    for inst in instruments {
        let mut refs: Vec<(KeyId, i64)> = Vec::new();
        let (px_dec, qty_dec) = if let Some(item) = meta.get(inst) {
            let tick = item
                .get("tick_size")
                .and_then(json_num_to_string)
                .unwrap_or_else(|| "0.5".into());
            let step = item
                .get("min_trade_amount")
                .and_then(json_num_to_string)
                .unwrap_or_else(|| "0.1".into());
            let pd = decimals_from_step(&tick).max(4);
            let qd = decimals_from_step(&step).max(2);
            if let Some(ms) = parse_fixed_decimal(&tick, pd) {
                refs.push((KEY_MINSTEP, ms));
            }
            if let Some(ls) = parse_fixed_decimal(&step, qd) {
                refs.push((KEY_LOTSIZE, ls));
            }
            if let Some(ot) = item.get("option_type").and_then(Value::as_str) {
                refs.push((KEY_OPTIONTYPE, if ot.eq_ignore_ascii_case("call") { 1 } else { 2 }));
            }
            if let Some(stk) = item.get("strike").and_then(|v| parse_json_decimal(v, pd)) {
                refs.push((KEY_STRIKE, stk));
            }
            (pd, qd)
        } else {
            (4, 2)
        };
        mapper.register_instrument(inst, px_dec, qty_dec, &refs);
    }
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

async fn run(cli: &Cli) -> Result<Ended> {
    let net = Network::parse(&cli.network);
    let instruments: Vec<String> = cli
        .instruments
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    if instruments.is_empty() {
        bail!("--instruments must contain at least one Deribit instrument");
    }

    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::DeribitDeriv);
    let mut mapper = DeribitMapper::new(cli.book_depth, pub_shm);

    if let Some(replay_path) = &cli.replay {
        for inst in &instruments {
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
    fetch_secdef(&client, rest_base, &instruments, &mut mapper).await;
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
        let mut mapper = DeribitMapper::new(
            20,
            CryptoShmPublisher::in_memory(SourceId::DeribitDeriv),
        );
        let id = mapper.register_instrument("BTC-26DEC26-100000-C", 4, 2, &[]);
        assert_eq!(
            mapper.pub_shm.meta(id).unwrap().path,
            "DERIBIT.OPT.BTC-26DEC26-100000-C"
        );

        // Snapshot book
        let snap = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"snapshot","timestamp":1700000001000,"instrument_name":"BTC-26DEC26-100000-C","change_id":500,"bids":[["new",0.0550,10.0]],"asks":[["new",0.0575,8.0]]}}}"#;
        assert!(matches!(mapper.on_ws_text(snap), DeribitAction::None));
        assert_eq!(mapper.by_inst["BTC-26DEC26-100000-C"].book.best_bid(), Some((550, 1000)));

        // Delta delete bid & update ask
        let chg = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"change","timestamp":1700000001100,"instrument_name":"BTC-26DEC26-100000-C","prev_change_id":500,"change_id":501,"bids":[["delete",0.0550,0]],"asks":[["change",0.0575,12.5]]}}}"#;
        assert!(matches!(mapper.on_ws_text(chg), DeribitAction::None));
        assert_eq!(mapper.by_inst["BTC-26DEC26-100000-C"].book.best_bid(), None);
        assert_eq!(mapper.by_inst["BTC-26DEC26-100000-C"].book.best_ask(), Some((575, 1250)));

        // Gap triggers ResyncBook
        let gap = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-26DEC26-100000-C.100ms","data":{"type":"change","timestamp":1700000001200,"instrument_name":"BTC-26DEC26-100000-C","prev_change_id":999,"change_id":1000,"bids":[],"asks":[]}}}"#;
        assert!(matches!(mapper.on_ws_text(gap), DeribitAction::ResyncBook(_)));

        // Option ticker with full Greeks & IV
        let tk = r#"{"jsonrpc":"2.0","method":"subscription","params":{"channel":"ticker.BTC-26DEC26-100000-C.100ms","data":{"timestamp":1700000002000,"instrument_name":"BTC-26DEC26-100000-C","mark_price":0.0560,"index_price":95000.0,"underlying_price":95500.0,"mark_iv":58.25,"bid_iv":57.8,"ask_iv":58.7,"greeks":{"delta":0.4215,"gamma":0.00002,"vega":145.5,"theta":-82.1}}}}"#;
        mapper.on_ws_text(tk);

        let slots = mapper.pub_shm.take_mem_slots();
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize).any(|i| kv.key_ids[i] == KEY_DELTA && kv.values[i] == 42_150_000)
            })
        }));
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize).any(|i| kv.key_ids[i] == KEY_MARK_IV && kv.values[i] == 5_825_000_000)
            })
        }));
    }
}
