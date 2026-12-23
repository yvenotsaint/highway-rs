#![forbid(unsafe_code)]

//! `hw-adapter-binance` — isolated Binance public market-data adapter for Highway.
//!
//! Supports `spot`, `usdm`, and `coinm` across `mainnet` and `testnet`:
//! - REST `exchangeInfo` SecDef bootstrap (`BINANCE.<BOARD>.<SYM>`)
//! - L2 OrderBook sync: REST `/depth` snapshot + WS `@depth@100ms` delta buffering with
//!   strict `U`/`u`/`pu` continuity checking and automatic resync on gap
//! - Unconflated `@aggTrade` trades with real `trade_id` & `aggressor_side`
//! - WS `@markPrice@1s` for USD-M / COIN-M (`MARK_PRICE`, `INDEX_PRICE`, `FUNDING_RATE`, `NEXT_FUNDING_TS`)

use std::collections::VecDeque;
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
    build_rest_client, decimals_from_step, init_stderr_logger, now_ns, parse_fixed_decimal,
    run_managed_ws, sanitize_symbol, BookLevelRaw, CryptoShmPublisher, LocalOrderBook,
    ManagedWsConfig, Network, PingStrategy, WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_FUNDING_RATE, KEY_INDEX_PRICE, KEY_LOTSIZE, KEY_MARK_PRICE, KEY_MINSTEP,
    KEY_NEXT_FUNDING_TS,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::{info, warn};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;

const RATE_SCALE: u8 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Product {
    Spot,
    Usdm,
    Coinm,
}

impl Product {
    fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "usdm" | "um" | "linear" => Ok(Self::Usdm),
            "coinm" | "cm" | "inverse" => Ok(Self::Coinm),
            other => bail!("unknown Binance product `{other}` (use spot | usdm | coinm)"),
        }
    }

    fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Usdm => "USDM",
            Self::Coinm => "COINM",
        }
    }

    fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BinanceSpot,
            Self::Usdm => SourceId::BinanceUsdm,
            Self::Coinm => SourceId::BinanceCoinm,
        }
    }

    fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::Usdm | Self::Coinm => InstrumentClass::Perpetual,
        }
    }

    fn endpoints(self, net: Network) -> (&'static str, &'static str, &'static str, &'static str) {
        // (ws_base, rest_base, exchange_info_path, depth_path)
        match (self, net.is_sandbox()) {
            (Self::Spot, false) => (
                "wss://stream.binance.com:9443/stream",
                "https://api.binance.com",
                "/api/v3/exchangeInfo",
                "/api/v3/depth",
            ),
            (Self::Spot, true) => (
                "wss://stream.testnet.binance.vision/stream",
                "https://testnet.binance.vision",
                "/api/v3/exchangeInfo",
                "/api/v3/depth",
            ),
            (Self::Usdm, false) => (
                "wss://fstream.binance.com/stream",
                "https://fapi.binance.com",
                "/fapi/v1/exchangeInfo",
                "/fapi/v1/depth",
            ),
            (Self::Usdm, true) => (
                "wss://fstream.binancefuture.com/stream",
                "https://testnet.binancefuture.com",
                "/fapi/v1/exchangeInfo",
                "/fapi/v1/depth",
            ),
            (Self::Coinm, false) => (
                "wss://dstream.binance.com/stream",
                "https://dapi.binance.com",
                "/dapi/v1/exchangeInfo",
                "/dapi/v1/depth",
            ),
            (Self::Coinm, true) => (
                "wss://dstream.binancefuture.com/stream",
                "https://testnet.binancefuture.com",
                "/dapi/v1/exchangeInfo",
                "/dapi/v1/depth",
            ),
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
#[command(name = "hw-adapter-binance", about = "Isolated Binance Highway market-data adapter")]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-binance.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "usdm")]
    product: String,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated uppercase Binance symbols (e.g. `BTCUSDT,ETHUSDT`).
    #[arg(long, default_value = "BTCUSDT,ETHUSDT")]
    symbols: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    /// Optional JSONL replay file for offline CI/staging verification.
    #[arg(long)]
    replay: Option<PathBuf>,
}

#[derive(Debug, Clone)]
struct BufferedDepth {
    first_u: u64,
    final_u: u64,
    ts_ms: u64,
    bids: Vec<BookLevelRaw>,
    asks: Vec<BookLevelRaw>,
}

struct SymState {
    local_id: u32,
    book: LocalOrderBook,
    buffer: VecDeque<BufferedDepth>,
    needs_snapshot: bool,
}

#[derive(Debug, Deserialize)]
struct RestDepthSnap {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

pub struct BinanceMapper {
    product: Product,
    book_depth: usize,
    pub pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, SymState, RandomState>,
}

impl BinanceMapper {
    fn new(product: Product, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            product,
            book_depth,
            pub_shm,
            by_sym: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub fn register_symbol(
        &mut self,
        symbol: &str,
        px_decimals: u8,
        qty_decimals: u8,
        min_step: Option<i64>,
        lot_size: Option<i64>,
    ) -> u32 {
        let sym_upper = symbol.trim().to_ascii_uppercase();
        if let Some(st) = self.by_sym.get(&sym_upper) {
            return st.local_id;
        }
        let path = format!(
            "BINANCE.{}.{}",
            self.product.board(),
            sanitize_symbol(&sym_upper)
        );
        let mut refs: Vec<(KeyId, i64)> = Vec::new();
        if let Some(ms) = min_step {
            refs.push((KEY_MINSTEP, ms));
        }
        if let Some(ls) = lot_size {
            refs.push((KEY_LOTSIZE, ls));
        }
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.product.source_id(),
            self.product.class(),
            px_decimals,
            qty_decimals,
            &refs,
        );
        self.by_sym.insert(
            sym_upper,
            SymState {
                local_id,
                book: LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth),
                buffer: VecDeque::new(),
                needs_snapshot: true,
            },
        );
        local_id
    }

    pub fn reset_all_books(&mut self) {
        for st in self.by_sym.values_mut() {
            st.book.reset();
            st.buffer.clear();
            st.needs_snapshot = true;
        }
    }

    /// Apply a REST depth snapshot and drain any buffered WS deltas with strict continuity.
    pub fn on_rest_snapshot(
        &mut self,
        symbol: &str,
        last_update_id: u64,
        bids: &[BookLevelRaw],
        asks: &[BookLevelRaw],
    ) {
        let sym_upper = symbol.to_ascii_uppercase();
        let Some(st) = self.by_sym.get_mut(&sym_upper) else {
            return;
        };
        let ts = now_ns();
        let snap_ops = st.book.apply_snapshot(last_update_id, bids, asks);
        self.pub_shm
            .emit_book_ops(st.local_id, ts, last_update_id as u32, &snap_ops);
        st.needs_snapshot = false;

        // Drain buffered deltas whose final_u > last_update_id.
        let mut synced_bridge = false;
        while let Some(d) = st.buffer.pop_front() {
            if d.final_u <= last_update_id {
                continue;
            }
            if !synced_bridge {
                let bridge_ok = match self.product {
                    Product::Spot => d.first_u <= last_update_id + 1 && d.final_u > last_update_id,
                    Product::Usdm | Product::Coinm => {
                        d.first_u <= last_update_id && d.final_u >= last_update_id
                    }
                };
                if !bridge_ok && d.first_u > last_update_id + 1 {
                    warn!("[binance] {sym_upper} snapshot bridge gap (snap={last_update_id}, first_u={}); re-requesting", d.first_u);
                    st.book.reset();
                    st.needs_snapshot = true;
                    return;
                }
                synced_bridge = true;
            }
            let ops = st.book.apply_deltas(d.final_u, &d.bids, &d.asks);
            self.pub_shm
                .emit_book_ops(st.local_id, d.ts_ms * 1_000_000, d.final_u as u32, &ops);
        }
    }

    /// Handle one combined-stream or raw WS JSON frame. Returns `Some(symbol)` if a depth gap
    /// requires a fresh REST snapshot.
    pub fn on_ws_text(&mut self, raw: &str) -> Option<String> {
        let v: Value = serde_json::from_str(raw).ok()?;
        let data = v.get("data").unwrap_or(&v);
        let event_type = data.get("e").and_then(Value::as_str)?;
        let sym = data.get("s").and_then(Value::as_str)?.to_ascii_uppercase();

        match event_type {
            "depthUpdate" => self.handle_depth_update(&sym, data),
            "aggTrade" | "trade" => {
                self.handle_trade(&sym, data);
                None
            }
            "markPriceUpdate" => {
                self.handle_mark_price(&sym, data);
                None
            }
            _ => None,
        }
    }

    fn handle_depth_update(&mut self, sym: &str, data: &Value) -> Option<String> {
        let first_u = data.get("U").and_then(Value::as_u64)?;
        let final_u = data.get("u").and_then(Value::as_u64)?;
        let prev_u = data.get("pu").and_then(Value::as_u64);
        let ts_ms = data.get("E").and_then(Value::as_u64).unwrap_or(0);
        let bids = parse_levels(data.get("b"));
        let asks = parse_levels(data.get("a"));

        let st = self.by_sym.get_mut(sym)?;
        if !st.book.synced {
            if st.buffer.len() < 2048 {
                st.buffer.push_back(BufferedDepth {
                    first_u,
                    final_u,
                    ts_ms,
                    bids,
                    asks,
                });
            }
            return None;
        }

        // Drop stale deltas.
        if final_u <= st.book.last_seq {
            return None;
        }

        // Verify strict continuity.
        let gap = match self.product {
            Product::Usdm | Product::Coinm => prev_u.is_some_and(|pu| pu != st.book.last_seq),
            Product::Spot => first_u > st.book.last_seq + 1,
        };
        if gap {
            warn!(
                "[binance] {sym} L2 sequence gap (last={}, U={}, u={}, pu={:?}) -> resync",
                st.book.last_seq, first_u, final_u, prev_u
            );
            st.book.reset();
            st.buffer.clear();
            st.needs_snapshot = true;
            self.pub_shm.emit_status(SourceStatus::ResyncBegin);
            return Some(sym.to_string());
        }

        let ops = st.book.apply_deltas(final_u, &bids, &asks);
        if !ops.is_empty() {
            self.pub_shm
                .emit_book_ops(st.local_id, ts_ms * 1_000_000, final_u as u32, &ops);
        }
        None
    }

    fn handle_trade(&mut self, sym: &str, data: &Value) {
        let Some(st) = self.by_sym.get(sym) else {
            return;
        };
        let px_str = data.get("p").and_then(Value::as_str).unwrap_or("");
        let qty_str = data.get("q").and_then(Value::as_str).unwrap_or("");
        let Some(px) = parse_fixed_decimal(px_str, st.book.px_decimals) else {
            return;
        };
        let Some(qty) = parse_fixed_decimal(qty_str, st.book.qty_decimals) else {
            return;
        };
        let trade_id = data
            .get("a")
            .or_else(|| data.get("t"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let is_buyer_maker = data.get("m").and_then(Value::as_bool).unwrap_or(false);
        let aggressor_side = if is_buyer_maker { 2 } else { 1 };
        let ts_ms = data
            .get("T")
            .or_else(|| data.get("E"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        self.pub_shm.emit_trade(
            st.local_id,
            ts_ms * 1_000_000,
            px,
            qty,
            trade_id,
            aggressor_side,
        );
    }

    fn handle_mark_price(&mut self, sym: &str, data: &Value) {
        let Some(st) = self.by_sym.get(sym) else {
            return;
        };
        let local_id = st.local_id;
        let px_dec = st.book.px_decimals;
        let ts_ms = data.get("E").and_then(Value::as_u64).unwrap_or(0);
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(4);
        if let Some(p) = data.get("p").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, px_dec)) {
            pairs.push((KEY_MARK_PRICE, p));
        }
        if let Some(i) = data.get("i").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, px_dec)) {
            pairs.push((KEY_INDEX_PRICE, i));
        }
        if let Some(r) = data.get("r").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, RATE_SCALE)) {
            pairs.push((KEY_FUNDING_RATE, r));
        }
        if let Some(t) = data.get("T").and_then(Value::as_u64) {
            pairs.push((KEY_NEXT_FUNDING_TS, (t * 1_000_000) as i64));
        }
        self.pub_shm.emit_kv_diffed(local_id, ts_ms * 1_000_000, &pairs);
    }
}

fn parse_levels(val: Option<&Value>) -> Vec<BookLevelRaw> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|row| {
            let pair = row.as_array()?;
            let px = pair.first()?.as_str()?;
            let sz = pair.get(1)?.as_str()?;
            Some(BookLevelRaw::new(px, sz, 0))
        })
        .collect()
}

async fn fetch_secdef(
    client: &reqwest::Client,
    rest_base: &str,
    info_path: &str,
    symbols: &[String],
    mapper: &mut BinanceMapper,
) {
    let url = format!("{rest_base}{info_path}");
    let mut found = HashMap::with_hasher(RandomState::new());
    match client.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {
            if let Ok(json) = resp.json::<Value>().await {
                if let Some(arr) = json.get("symbols").and_then(Value::as_array) {
                    for item in arr {
                        let Some(sym) = item.get("symbol").and_then(Value::as_str) else {
                            continue;
                        };
                        let mut tick = None;
                        let mut step = None;
                        if let Some(filters) = item.get("filters").and_then(Value::as_array) {
                            for f in filters {
                                match f.get("filterType").and_then(Value::as_str) {
                                    Some("PRICE_FILTER") => {
                                        tick = f.get("tickSize").and_then(Value::as_str).map(str::to_string);
                                    }
                                    Some("LOT_SIZE") => {
                                        step = f.get("stepSize").and_then(Value::as_str).map(str::to_string);
                                    }
                                    _ => {}
                                }
                            }
                        }
                        found.insert(sym.to_ascii_uppercase(), (tick, step));
                    }
                }
            }
        }
        Ok(resp) => warn!("[binance] exchangeInfo HTTP {}", resp.status()),
        Err(e) => warn!("[binance] exchangeInfo fetch failed: {e}"),
    }

    for sym in symbols {
        let (tick, step) = found
            .get(sym)
            .cloned()
            .unwrap_or((Some("0.01".into()), Some("0.001".into())));
        let px_dec = tick.as_deref().map(decimals_from_step).unwrap_or(2);
        let qty_dec = step.as_deref().map(decimals_from_step).unwrap_or(3);
        let min_step = tick.as_deref().and_then(|s| parse_fixed_decimal(s, px_dec));
        let lot_size = step.as_deref().and_then(|s| parse_fixed_decimal(s, qty_dec));
        mapper.register_symbol(sym, px_dec, qty_dec, min_step, lot_size);
    }
}

async fn fetch_depth_snapshot(
    client: &reqwest::Client,
    rest_base: &str,
    depth_path: &str,
    symbol: &str,
) -> Result<(u64, Vec<BookLevelRaw>, Vec<BookLevelRaw>)> {
    let url = format!("{rest_base}{depth_path}?symbol={symbol}&limit=100");
    let snap: RestDepthSnap = client
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let bids = snap
        .bids
        .into_iter()
        .map(|[p, q]| BookLevelRaw::new(p, q, 0))
        .collect();
    let asks = snap
        .asks
        .into_iter()
        .map(|[p, q]| BookLevelRaw::new(p, q, 0))
        .collect();
    Ok((snap.last_update_id, bids, asks))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[binance] hw-core restarted; starting over");
    }
    Ok(())
}

async fn publish_depth_snapshots(
    client: &reqwest::Client,
    rest_base: &str,
    depth_path: &str,
    symbols: &[String],
    mapper: &mut BinanceMapper,
) {
    for sym in symbols {
        match fetch_depth_snapshot(client, rest_base, depth_path, sym).await {
            Ok((last_id, bids, asks)) => {
                mapper.on_rest_snapshot(sym, last_id, &bids, &asks);
            }
            Err(e) => warn!("[binance] snapshot {sym} failed: {e}"),
        }
    }
}

async fn run(cli: &Cli) -> Result<Ended> {
    let product = Product::parse(&cli.product)?;
    let net = Network::parse(&cli.network);
    let symbols: Vec<String> = cli
        .symbols
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    if symbols.is_empty() {
        bail!("--symbols must contain at least one symbol");
    }

    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, product.source_id());
    let mut mapper = BinanceMapper::new(product, cli.book_depth, pub_shm);

    if let Some(replay_path) = &cli.replay {
        for sym in &symbols {
            mapper.register_symbol(sym, 2, 3, Some(1), Some(1));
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

    let (ws_base, rest_base, info_path, depth_path) = product.endpoints(net);
    let client = build_rest_client(10)?;
    fetch_secdef(&client, rest_base, info_path, &symbols, &mut mapper).await;
    info!(
        "[binance] product={:?} network={:?} registered {} symbols",
        product,
        net,
        symbols.len()
    );

    // Build combined stream URL.
    let mut streams = Vec::new();
    for sym in &symbols {
        let lower = sym.to_ascii_lowercase();
        streams.push(format!("{lower}@depth@100ms"));
        streams.push(format!("{lower}@aggTrade"));
        if product != Product::Spot {
            streams.push(format!("{lower}@markPrice@1s"));
        }
    }
    let ws_url = format!("{ws_base}?streams={}", streams.join("/"));

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (_out_tx, out_rx) = mpsc::unbounded_channel();
    let ws_cfg = ManagedWsConfig::new(
        format!("binance-{:?}", product),
        ws_url,
        PingStrategy::ControlPing,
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
                        publish_depth_snapshots(&client, rest_base, depth_path, &symbols, &mut mapper).await;
                        mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                        mapper.pub_shm.emit_status(SourceStatus::Online);
                    }
                    WsEvent::Text(txt) => {
                        if let Some(gap_sym) = mapper.on_ws_text(&txt) {
                            if let Ok((last_id, bids, asks)) =
                                fetch_depth_snapshot(&client, rest_base, depth_path, &gap_sym).await
                            {
                                mapper.on_rest_snapshot(&gap_sym, last_id, &bids, &asks);
                                mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                            }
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
    use hw_types::RecordKind;

    #[test]
    fn binance_usdm_depth_sync_gap_resync_trade_and_mark() {
        let mut mapper = BinanceMapper::new(
            Product::Usdm,
            20,
            CryptoShmPublisher::in_memory(SourceId::BinanceUsdm),
        );
        mapper.register_symbol("BTCUSDT", 2, 3, Some(1), Some(1));

        // 1. Buffer a delta before REST snapshot arrives.
        let delta1 = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000001000,"s":"BTCUSDT","U":100,"u":105,"pu":99,"b":[["95000.10","2.500"]],"a":[["95000.50","1.250"]]}}"#;
        assert!(mapper.on_ws_text(delta1).is_none());

        // 2. REST snapshot with lastUpdateId=102 bridges delta1 (100 <= 102 <= 105).
        mapper.on_rest_snapshot(
            "BTCUSDT",
            102,
            &[BookLevelRaw::new("95000.00", "1.000", 0)],
            &[BookLevelRaw::new("95001.00", "3.000", 0)],
        );
        let st = mapper.by_sym.get("BTCUSDT").unwrap();
        assert!(st.book.synced);
        assert_eq!(st.book.last_seq, 105);
        assert_eq!(st.book.best_bid(), Some((9_500_010, 2_500)));
        assert_eq!(st.book.best_ask(), Some((9_500_050, 1_250)));

        // 3. Gap (pu=999 != 105) triggers resync.
        let gap_msg = r#"{"data":{"e":"depthUpdate","E":1700000002000,"s":"BTCUSDT","U":1000,"u":1001,"pu":999,"b":[],"a":[]}}"#;
        assert_eq!(mapper.on_ws_text(gap_msg).as_deref(), Some("BTCUSDT"));

        // 4. Trade + MarkPrice emit reliable Trade & KV updates.
        let trade = r#"{"data":{"e":"aggTrade","E":1700000003000,"s":"BTCUSDT","a":424242,"p":"95000.50","q":"0.125","T":1700000003000,"m":false}}"#;
        mapper.on_ws_text(trade);
        let mark = r#"{"data":{"e":"markPriceUpdate","E":1700000003000,"s":"BTCUSDT","p":"95000.25","i":"94999.80","r":"0.00010000","T":1700006400000}}"#;
        mapper.on_ws_text(mark);

        let slots = mapper.pub_shm.take_mem_slots();
        let trades: Vec<_> = slots.iter().filter_map(|s| s.as_trade()).collect();
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].trade_id, 424242);
        assert_eq!(trades[0].price, 9_500_050);
        assert_eq!(trades[0].qty, 125);
        assert_eq!(trades[0].qty_decimals, 3);
        assert_eq!(trades[0].aggressor_side, 1);

        assert!(slots.iter().any(|s| s.kind() == RecordKind::BookDelta));
        assert!(slots.iter().any(|s| {
            s.as_kv_update()
                .is_some_and(|kv| (0..kv.count as usize).any(|i| kv.key_ids[i] == KEY_FUNDING_RATE && kv.values[i] == 10_000))
        }));
    }
}
