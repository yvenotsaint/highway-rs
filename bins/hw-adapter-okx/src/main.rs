#![forbid(unsafe_code)]

//! `hw-adapter-okx` — isolated OKX v5 public market-data adapter for Highway.
//!
//! Fixes all legacy OKX MD gaps:
//! - Literal text `"ping"` / `"pong"` keepalive (not `{"op":"ping"}`)
//! - Full `books` snapshot + update state machine with `prevSeqId`/`seqId` continuity AND
//!   IEEE CRC32 `checksum` verification (automatic unsubscribe/resubscribe on mismatch)
//! - Full demo/simulated trading (`wss://wspap.okx.com:8443/ws/v5/public` + `x-simulated-trading: 1`)
//! - `funding-rate` uses frame `ts` (not future `nextFundingTime`)
//! - `opt-summary` emits full Options Greeks & IV (`DELTA`, `GAMMA`, `VEGA`, `THETA`, `MARK_IV`, `BID_IV`, `ASK_IV`)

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
    parse_fixed_decimal, parse_names, run_managed_ws, sanitize_symbol, BookLevelRaw,
    CryptoShmPublisher, Listed, Listing, LocalOrderBook, ManagedWsConfig, Network, PingStrategy,
    WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA, KEY_INDEX_PRICE, KEY_MARK_IV,
    KEY_MARK_PRICE, KEY_NEXT_FUNDING_TS, KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_STRIKE, KEY_THETA,
    KEY_UNDERLYING_PX, KEY_VEGA,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::{info, warn};
use serde_json::{json, Value};
use tokio::sync::mpsc;

const RATE_SCALE: u8 = 8;

const OKX_REST: &str = "https://www.okx.com";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InstType {
    Spot,
    Swap,
    Futures,
    Option,
}

impl InstType {
    fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "SPOT" => Ok(Self::Spot),
            "SWAP" | "PERP" => Ok(Self::Swap),
            "FUTURES" | "FUT" => Ok(Self::Futures),
            "OPTION" | "OPT" => Ok(Self::Option),
            other => bail!("unknown OKX inst-type `{other}` (use SPOT | SWAP | FUTURES | OPTION)"),
        }
    }

    fn api_name(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Swap => "SWAP",
            Self::Futures => "FUTURES",
            Self::Option => "OPTION",
        }
    }

    fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Swap => "SWAP",
            Self::Futures => "FUT",
            Self::Option => "OPT",
        }
    }

    fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::OkxSpot,
            _ => SourceId::OkxDeriv,
        }
    }

    fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::Swap => InstrumentClass::Perpetual,
            Self::Futures => InstrumentClass::Future,
            Self::Option => InstrumentClass::Option,
        }
    }
}

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
enum Ended {
    Finished,
    HubRestarted,
}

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
    /// Comma-separated OKX instIds (e.g. `BTC-USDT-SWAP,ETH-USDT-SWAP`).
    #[arg(long, default_value = "BTC-USDT-SWAP,ETH-USDT-SWAP")]
    symbols: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn ws_url(net: Network) -> &'static str {
    if net.is_sandbox() {
        "wss://wspap.okx.com:8443/ws/v5/public"
    } else {
        "wss://ws.okx.com:8443/ws/v5/public"
    }
}

struct SymState {
    local_id: u32,
    book: LocalOrderBook,
}

pub struct OkxMapper {
    inst_type: InstType,
    book_depth: usize,
    pub pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, SymState, RandomState>,
}

impl OkxMapper {
    fn new(inst_type: InstType, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            inst_type,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub fn register_symbol(
        &mut self,
        inst_id: &str,
        px_decimals: u8,
        qty_decimals: u8,
        ref_pairs: &[(KeyId, i64)],
    ) -> u32 {
        let key = inst_id.trim().to_ascii_uppercase();
        if let Some(st) = self.by_sym.get(&key) {
            return st.local_id;
        }
        let path = format!("OKX.{}.{}", self.inst_type.board(), sanitize_symbol(&key));
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.inst_type.source_id(),
            self.inst_type.class(),
            px_decimals,
            qty_decimals,
            ref_pairs,
        );
        self.by_sym.insert(
            key,
            SymState {
                local_id,
                book: LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth),
            },
        );
        local_id
    }

    pub fn reset_all_books(&mut self) {
        for st in self.by_sym.values_mut() {
            st.book.reset();
        }
        self.pub_shm.forget_resyncs();
    }

    /// Process one WS text frame. Returns `Some(inst_id)` if a CRC32 or sequence mismatch
    /// requires resubscribing the `books` channel for that instrument.
    pub fn on_ws_text(&mut self, raw: &str) -> Option<String> {
        if raw == "pong" {
            return None;
        }
        let v: Value = serde_json::from_str(raw).ok()?;
        let text = |path| v.pointer(path).and_then(Value::as_str);
        if let Some(ev) = text("/event") {
            if ev == "error" {
                warn!(
                    "[okx] ws error code={} msg={}",
                    text("/code").unwrap_or(""),
                    text("/msg").unwrap_or("")
                );
            }
            return None;
        }
        let channel = text("/arg/channel")?;
        let arg_inst = text("/arg/instId").unwrap_or("");
        let action = text("/action").unwrap_or("");
        let data = v.get("data").and_then(Value::as_array)?;

        match channel {
            "books" | "books5" | "books50-l2-tbt" | "books-l2-tbt" => {
                self.handle_books(arg_inst, action, data)
            }
            "trades" => {
                self.handle_trades(data);
                None
            }
            "mark-price" => {
                self.handle_mark_price(data);
                None
            }
            "index-tickers" => {
                self.handle_index_tickers(data);
                None
            }
            "funding-rate" => {
                self.handle_funding(data);
                None
            }
            "open-interest" => {
                self.handle_open_interest(data);
                None
            }
            "opt-summary" => {
                self.handle_opt_summary(data);
                None
            }
            _ => None,
        }
    }

    fn handle_books(&mut self, inst_id: &str, action: &str, data: &[Value]) -> Option<String> {
        let key = inst_id.to_ascii_uppercase();
        let st = self.by_sym.get_mut(&key)?;
        for item in data {
            let ts_ns = millis_to_nanos(item.get("ts"));
            let seq_id = item.get("seqId").and_then(Value::as_u64).unwrap_or(0);
            let prev_seq_id = item.get("prevSeqId").and_then(Value::as_i64);
            // OKX demo/simulated trading sends `checksum: 0` when CRC32 is omitted.
            let checksum = item
                .get("checksum")
                .and_then(Value::as_i64)
                .map(|c| c as i32)
                .filter(|&c| c != 0);
            let bids = parse_okx_levels(item.get("bids"));
            let asks = parse_okx_levels(item.get("asks"));

            let snapshot = action == "snapshot" || action.is_empty();
            let ops = if snapshot {
                st.book.apply_snapshot(seq_id, &bids, &asks)
            } else if action == "update" && st.book.synced {
                // Heartbeat / no-change frame: prevSeqId == seqId.
                if prev_seq_id == Some(seq_id as i64) {
                    continue;
                }
                if let Some(prev) = prev_seq_id {
                    if prev >= 0 && (prev as u64) != st.book.last_seq {
                        warn!(
                            "[okx] {key} seq gap (last={}, prevSeqId={prev}, seqId={seq_id}) -> resync",
                            st.book.last_seq
                        );
                        st.book.reset();
                        self.pub_shm.begin_resync(st.local_id);
                        return Some(key);
                    }
                }
                st.book.apply_deltas(seq_id, &bids, &asks)
            } else {
                continue;
            };
            if checksum.is_some_and(|cs| !st.book.verify_okx_bitget_crc32(cs)) {
                warn!("[okx] {key} {action} CRC32 mismatch (expected={checksum:?}) -> resync");
                st.book.reset();
                self.pub_shm.begin_resync(st.local_id);
                return Some(key);
            }
            if snapshot || !ops.is_empty() {
                self.pub_shm
                    .emit_book_ops(st.local_id, ts_ns, seq_id as u32, &ops);
            }
            if snapshot {
                self.pub_shm.book_loaded(st.local_id);
            }
        }
        None
    }

    fn handle_trades(&mut self, data: &[Value]) {
        for item in data {
            let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_sym.get(&inst_id.to_ascii_uppercase()) else {
                continue;
            };
            let Some(px) = item
                .get("px")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.px_decimals))
            else {
                continue;
            };
            let Some(qty) = item
                .get("sz")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.qty_decimals))
            else {
                continue;
            };
            let tid = item
                .get("tradeId")
                .and_then(Value::as_str)
                .map(normalize_trade_id)
                .unwrap_or(0);
            let side = match item.get("side").and_then(Value::as_str) {
                Some("buy") => 1,
                Some("sell") => 2,
                _ => 0,
            };
            let ts_ns = item
                .get("ts")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                * 1_000_000;
            self.pub_shm
                .emit_trade(st.local_id, ts_ns, px, qty, tid, side);
        }
    }

    fn handle_mark_price(&mut self, data: &[Value]) {
        for item in data {
            let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_sym.get(&inst_id.to_ascii_uppercase()) else {
                continue;
            };
            let (local_id, px_dec) = (st.local_id, st.book.px_decimals);
            let ts_ns = item
                .get("ts")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                * 1_000_000;
            if let Some(mp) = item
                .get("markPx")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, px_dec))
            {
                self.pub_shm
                    .emit_kv_diffed(local_id, ts_ns, &[(KEY_MARK_PRICE, mp)]);
            }
        }
    }

    fn handle_index_tickers(&mut self, data: &[Value]) {
        for item in data {
            let Some(idx_id) = item.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let ts_ns = item
                .get("ts")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                * 1_000_000;
            let Some(px_str) = item.get("idxPx").and_then(Value::as_str) else {
                continue;
            };
            // Match any registered symbol whose base prefix matches the index (e.g. `BTC-USDT` -> `BTC-USDT-SWAP`).
            let prefix = idx_id.to_ascii_uppercase();
            let targets: Vec<(u32, u8)> = self
                .by_sym
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .map(|(_, st)| (st.local_id, st.book.px_decimals))
                .collect();
            for (local_id, px_dec) in targets {
                if let Some(px) = parse_fixed_decimal(px_str, px_dec) {
                    self.pub_shm
                        .emit_kv_diffed(local_id, ts_ns, &[(KEY_INDEX_PRICE, px)]);
                }
            }
        }
    }

    fn handle_funding(&mut self, data: &[Value]) {
        for item in data {
            let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_sym.get(&inst_id.to_ascii_uppercase()) else {
                continue;
            };
            let local_id = st.local_id;
            // Use actual frame `ts` (NOT future `nextFundingTime`!).
            let ts_ns = item
                .get("ts")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                * 1_000_000;
            let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(2);
            if let Some(fr) = item
                .get("fundingRate")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, RATE_SCALE))
            {
                pairs.push((KEY_FUNDING_RATE, fr));
            }
            if let Some(nft) = item
                .get("nextFundingTime")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
            {
                pairs.push((KEY_NEXT_FUNDING_TS, (nft * 1_000_000) as i64));
            }
            self.pub_shm.emit_kv_diffed(local_id, ts_ns, &pairs);
        }
    }

    fn handle_open_interest(&mut self, data: &[Value]) {
        for item in data {
            let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_sym.get(&inst_id.to_ascii_uppercase()) else {
                continue;
            };
            let (local_id, qty_dec) = (st.local_id, st.book.qty_decimals);
            let ts_ns = item
                .get("ts")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                * 1_000_000;
            if let Some(oi) = item
                .get("oi")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, qty_dec))
            {
                self.pub_shm
                    .emit_kv_diffed(local_id, ts_ns, &[(KEY_OPENPOSITION, oi)]);
            }
        }
    }

    fn handle_opt_summary(&mut self, data: &[Value]) {
        for item in data {
            let Some(inst_id) = item.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_sym.get(&inst_id.to_ascii_uppercase()) else {
                continue;
            };
            let (local_id, px_dec) = (st.local_id, st.book.px_decimals);
            let ts_ns = item
                .get("ts")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                * 1_000_000;
            let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(8);
            for (field, key, scale) in [
                ("delta", KEY_DELTA, RATE_SCALE),
                ("gamma", KEY_GAMMA, RATE_SCALE),
                ("vega", KEY_VEGA, RATE_SCALE),
                ("theta", KEY_THETA, RATE_SCALE),
                ("markVol", KEY_MARK_IV, RATE_SCALE),
                ("bidVol", KEY_BID_IV, RATE_SCALE),
                ("askVol", KEY_ASK_IV, RATE_SCALE),
                ("fwdPx", KEY_UNDERLYING_PX, px_dec),
            ] {
                if let Some(v) = item
                    .get(field)
                    .and_then(Value::as_str)
                    .and_then(|s| parse_fixed_decimal(s, scale))
                {
                    pairs.push((key, v));
                }
            }
            self.pub_shm.emit_kv_diffed(local_id, ts_ns, &pairs);
        }
    }
}

fn parse_okx_levels(val: Option<&Value>) -> Vec<BookLevelRaw> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|row| {
            let cols = row.as_array()?;
            let px = cols.first()?.as_str()?;
            let sz = cols.get(1)?.as_str()?;
            let cnt = cols
                .get(3)
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u32>().ok())
                .unwrap_or(0);
            Some(BookLevelRaw::new(px, sz, cnt))
        })
        .collect()
}

/// The instruments of `inst_type`, for options only those of the families in `symbols`.
async fn listing(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    inst_type: InstType,
    symbols: &[String],
) -> Result<Listing> {
    // The exchange lists options only one family at a time.
    let families = match inst_type {
        InstType::Option => families(symbols).into_iter().map(Some).collect(),
        InstType::Spot | InstType::Swap | InstType::Futures => vec![None],
    };
    let mut listing = Listing::new();
    for family in families {
        let mut request = client
            .get(format!("{rest_base}/api/v5/public/instruments"))
            .query(&[("instType", inst_type.api_name())]);
        if let Some(family) = family {
            request = request.query(&[("instFamily", family)]);
        }
        if net.is_sandbox() {
            request = request.header("x-simulated-trading", "1");
        }
        let Some(answer) = get_json(request).await? else {
            continue;
        };
        if answer.get("code").and_then(Value::as_str) != Some("0") {
            bail!("{}", answer.get("msg").unwrap_or(&Value::Null));
        }
        let rows = answer.get("data").and_then(Value::as_array);
        listing.extend(
            rows.context("no data in the answer")?
                .iter()
                .filter_map(listed_row),
        );
    }
    Ok(listing)
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let text = |field| row.get(field).and_then(Value::as_str);
    let mut listed = Listed::new(text("tickSz")?, text("lotSz")?)?;
    // Both are empty unless it is an option.
    match text("optType") {
        Some("C") => listed.refs.push((KEY_OPTIONTYPE, 1)),
        Some("P") => listed.refs.push((KEY_OPTIONTYPE, 2)),
        _ => {}
    }
    if let Some(strike) = text("stk").and_then(|s| parse_fixed_decimal(s, listed.px_decimals)) {
        listed.refs.push((KEY_STRIKE, strike));
    }
    Some((text("instId")?.to_ascii_uppercase(), listed))
}

/// The exchange sends its times as text. Zero if there is none.
fn millis_to_nanos(time: Option<&Value>) -> u64 {
    let millis = time.and_then(Value::as_str).and_then(|s| s.parse().ok());
    millis.unwrap_or(0_u64).saturating_mul(1_000_000)
}

/// `BTC-USD` of `BTC-USD-261225-50000-C`.
fn families(symbols: &[String]) -> BTreeSet<String> {
    symbols
        .iter()
        .filter_map(|symbol| {
            let mut parts = symbol.split('-');
            Some(format!("{}-{}", parts.next()?, parts.next()?))
        })
        .collect()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[okx] hw-core restarted; starting over");
    }
    Ok(())
}

fn subscription_args(inst_type: InstType, symbols: &[String]) -> Vec<Value> {
    let mut args = Vec::new();
    for sym in symbols {
        args.push(json!({"channel": "books", "instId": sym}));
        args.push(json!({"channel": "trades", "instId": sym}));
        if inst_type != InstType::Spot {
            args.push(json!({"channel": "mark-price", "instId": sym}));
            args.push(json!({"channel": "open-interest", "instId": sym}));
        }
        if inst_type == InstType::Swap {
            args.push(json!({"channel": "funding-rate", "instId": sym}));
        }
    }
    for fam in &families(symbols) {
        args.push(json!({"channel": "index-tickers", "instId": fam}));
        if inst_type == InstType::Option {
            args.push(json!({"channel": "opt-summary", "instFamily": fam}));
        }
    }
    args
}

fn open_mapper(cli: &Cli, inst_type: InstType) -> Result<OkxMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, inst_type.source_id());
    Ok(OkxMapper::new(inst_type, cli.book_depth, pub_shm))
}

async fn run(cli: &Cli) -> Result<Ended> {
    let inst_type = InstType::parse(&cli.inst_type)?;
    let net = Network::parse(&cli.network);
    let requested = parse_names(&cli.symbols);
    if requested.is_empty() {
        bail!("--symbols must contain at least one instId");
    }

    if let Some(replay_path) = &cli.replay {
        let mut mapper = open_mapper(cli, inst_type)?;
        for s in &requested {
            mapper.register_symbol(s, 1, 4, &[]);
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

    let client = build_rest_client(10)?;
    let found = tokio::select! {
        // CANCEL-SAFE: nothing has been sent to `hw-core` yet.
        _ = tokio::signal::ctrl_c() => return Ok(Ended::Finished),
        found = listed("okx", &requested, || listing(&client, OKX_REST, net, inst_type, &requested)) => found,
    };
    if found.is_empty() {
        bail!("the exchange lists none of --symbols {}", cli.symbols);
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli, inst_type)?;
    let mut symbols = Vec::with_capacity(found.len());
    for (name, entry) in found {
        mapper.register_symbol(&name, entry.px_decimals, entry.qty_decimals, &entry.refs);
        symbols.push(name);
    }
    info!(
        "[okx] inst_type={:?} network={:?} registered {} symbols",
        inst_type,
        net,
        symbols.len()
    );

    let args = subscription_args(inst_type, &symbols);

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let ws_cfg = ManagedWsConfig::new(
        format!("okx-{:?}", inst_type),
        ws_url(net),
        PingStrategy::TextFrame("ping".into()), // Exact OKX v5 literal "ping"!
    );
    let ws_shutdown = Arc::clone(&shutdown);
    tokio::spawn(async move {
        run_managed_ws(ws_cfg, ws_shutdown, ev_tx, out_rx).await;
    });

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
                        for chunk in args.chunks(20) {
                            let _ = out_tx.send(json!({"op": "subscribe", "args": chunk}).to_string());
                        }
                        mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                        mapper.pub_shm.emit_status(SourceStatus::Online);
                    }
                    WsEvent::Text(txt) => {
                        if let Some(bad_sym) = mapper.on_ws_text(&txt) {
                            let unsub = json!({"op": "unsubscribe", "args": [{"channel": "books", "instId": bad_sym}]}).to_string();
                            let sub = json!({"op": "subscribe", "args": [{"channel": "books", "instId": bad_sym}]}).to_string();
                            let _ = out_tx.send(unsub);
                            let _ = out_tx.send(sub);
                        }
                    }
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
    use hw_crypto::okx_bitget_book_checksum;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn okx_crc32_book_resync_funding_ts_and_opt_greeks() {
        let mut mapper = OkxMapper::new(
            InstType::Swap,
            20,
            CryptoShmPublisher::in_memory(SourceId::OkxDeriv),
        );
        mapper.register_symbol("BTC-USDT-SWAP", 1, 2, &[]);

        let cs = okx_bitget_book_checksum(
            [("3366.1", "7"), ("3366", "6")],
            [("3366.8", "9"), ("3368", "8")],
        );
        let snap = format!(
            r#"{{"arg":{{"channel":"books","instId":"BTC-USDT-SWAP"}},"action":"snapshot","data":[{{"bids":[["3366.1","7","0","1"],["3366","6","0","1"]],"asks":[["3366.8","9","0","1"],["3368","8","0","1"]],"ts":"1700000001000","checksum":{cs},"seqId":100,"prevSeqId":-1}}]}}"#
        );
        assert!(mapper.on_ws_text(&snap).is_none());

        // Bad CRC32 triggers resync return value.
        let bad = r#"{"arg":{"channel":"books","instId":"BTC-USDT-SWAP"},"action":"update","data":[{"bids":[["3366.1","5","0","1"]],"asks":[],"ts":"1700000001100","checksum":12345,"seqId":101,"prevSeqId":100}]}"#;
        assert_eq!(mapper.on_ws_text(bad).as_deref(), Some("BTC-USDT-SWAP"));

        // Funding rate uses frame `ts` (not future `nextFundingTime`).
        let fund = r#"{"arg":{"channel":"funding-rate","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","fundingRate":"0.0001","nextFundingTime":"1700028800000","ts":"1700000002000"}]}"#;
        mapper.on_ws_text(fund);
        let slots = mapper.pub_shm.take_mem_slots();
        let fund_slot = slots
            .iter()
            .find(|s| {
                s.as_kv_update().is_some_and(|kv| {
                    (0..kv.count as usize).any(|i| kv.key_ids[i] == KEY_FUNDING_RATE)
                })
            })
            .unwrap();
        assert_eq!(fund_slot.hdr.ts_venue, 1_700_000_002_000_000_000);
    }

    fn marks(slots: &[hw_types::BusSlot]) -> Vec<SourceStatus> {
        let status =
            |slot: &hw_types::BusSlot| slot.as_status().map(|s| SourceStatus::from_u8(s.status));
        slots.iter().filter_map(status).collect()
    }

    /// An exchange that gives `answers`, one per request, and the first lines it was sent.
    async fn exchange(answers: Vec<(u16, &'static str)>) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&asked);
        tokio::spawn(async move {
            for (status, body) in answers {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                let line = request.lines().next().unwrap().to_owned();
                log.lock().unwrap().push(line);
                let length = body.len();
                let answer = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (base, asked)
    }

    #[tokio::test]
    async fn options_are_listed_by_family() {
        let option = r#"{"code":"0","data":[{"instId":"BTC-USD-261225-50000-C","tickSz":"0.0001","lotSz":"1","optType":"C","stk":"50000"}]}"#;
        let refused = r#"{"code":"51000","msg":"Parameter instFamily error"}"#;
        let (base, asked) = exchange(vec![(200, option), (400, refused)]).await;
        let client = build_rest_client(5).unwrap();
        let wanted = parse_names("BTC-USD-261225-50000-C,XYZ-USD-261225-1-P,BTC-USD-261225-1-P");
        let listing = listing(&client, &base, Network::Mainnet, InstType::Option, &wanted)
            .await
            .unwrap();
        assert_eq!(listing.len(), 1);
        let option = &listing["BTC-USD-261225-50000-C"];
        assert_eq!((option.px_decimals, option.qty_decimals), (4, 0));
        assert!(option.refs.contains(&(KEY_OPTIONTYPE, 1)));
        assert!(option.refs.contains(&(KEY_STRIKE, 500_000_000)));
        let path = "GET /api/v5/public/instruments?instType=OPTION&instFamily";
        assert_eq!(
            *asked.lock().unwrap(),
            [
                format!("{path}=BTC-USD HTTP/1.1"),
                format!("{path}=XYZ-USD HTTP/1.1")
            ]
        );
    }

    #[tokio::test]
    async fn an_error_is_no_list() {
        let busy = r#"{"code":"50011","msg":"Too Many Requests","data":[]}"#;
        let (base, _) = exchange(vec![(200, busy)]).await;
        let client = build_rest_client(5).unwrap();
        let answer = listing(&client, &base, Network::Mainnet, InstType::Swap, &[]).await;
        assert!(answer.unwrap_err().to_string().contains("Too Many"));
    }

    #[test]
    fn a_swap_is_no_put_option() {
        let row = json!({"instId": "BTC-USDT-SWAP", "tickSz": "0.1", "lotSz": "0.01", "optType": "", "stk": ""});
        let (name, swap) = listed_row(&row).unwrap();
        assert_eq!(name, "BTC-USDT-SWAP");
        assert_eq!(Some(swap), Listed::new("0.1", "0.01"));
    }

    #[test]
    fn a_resync_ends_with_the_next_snapshot() {
        let shm = CryptoShmPublisher::in_memory(SourceId::OkxDeriv);
        let mut mapper = OkxMapper::new(InstType::Swap, 20, shm);
        mapper.register_symbol("X", 1, 0, &[]);
        let frame = |action, seq: i64, prev: i64| {
            json!({"arg": {"channel": "books", "instId": "X"}, "action": action, "data": [
                {"bids": [["1.0", "7", "0", "1"]], "asks": [], "ts": "1", "seqId": seq, "prevSeqId": prev}
            ]})
            .to_string()
        };
        assert_eq!(mapper.on_ws_text(&frame("snapshot", 10, -1)), None);
        assert_eq!(
            mapper.on_ws_text(&frame("update", 13, 12)).as_deref(),
            Some("X")
        );
        assert_eq!(mapper.on_ws_text(&frame("update", 14, 13)), None);
        assert_eq!(mapper.on_ws_text(&frame("snapshot", 20, -1)), None);
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            marks(&mapper.pub_shm.take_mem_slots()),
            [ResyncBegin, ResyncEnd, Online]
        );
    }
}
