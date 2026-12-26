#![forbid(unsafe_code)]

//! `hw-adapter-bitget` — isolated BitGet UTA v3 public market-data adapter for Highway.
//!
//! Fixes all legacy BitGet MD gaps:
//! - Managed WS reconnect with exponential backoff, literal `"ping"` keepalive, and idle watchdog
//! - Full `books50` snapshot + delta sync with IEEE CRC32 `checksum` verification & auto-resync
//! - Adds `ticker` channel (mark price, index price, funding rate, next funding time, open interest)
//! - Supports `demo` / paper trading (`paptrading: 1` header) alongside `mainnet`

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
    KEY_BID, KEY_BIDDEPTH, KEY_FUNDING_RATE, KEY_INDEX_PRICE, KEY_LAST, KEY_MARK_PRICE,
    KEY_NEXT_FUNDING_TS, KEY_OFFER, KEY_OFFERDEPTH, KEY_OPENPOSITION,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::{info, warn};
use serde_json::{json, Value};
use tokio::sync::mpsc;

const RATE_SCALE: u8 = 8;

const BITGET_REST: &str = "https://api.bitget.com";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Category {
    Spot,
    UsdtFutures,
    CoinFutures,
    UsdcFutures,
}

impl Category {
    fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "SPOT" => Ok(Self::Spot),
            "USDT-FUTURES" | "USDTFUT" | "LINEAR" | "PERP" => Ok(Self::UsdtFutures),
            "COIN-FUTURES" | "COINFUT" | "INVERSE" => Ok(Self::CoinFutures),
            "USDC-FUTURES" | "USDCFUT" => Ok(Self::UsdcFutures),
            other => bail!("unknown BitGet category `{other}`"),
        }
    }

    fn api_name(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::UsdtFutures => "USDT-FUTURES",
            Self::CoinFutures => "COIN-FUTURES",
            Self::UsdcFutures => "USDC-FUTURES",
        }
    }

    /// BitGet UTA v3 public WS requires lowercase `instType` (`"spot"`, `"usdt-futures"`, ...).
    fn ws_inst_type(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::UsdtFutures => "usdt-futures",
            Self::CoinFutures => "coin-futures",
            Self::UsdcFutures => "usdc-futures",
        }
    }

    fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::UsdtFutures => "USDTFUT",
            Self::CoinFutures => "COINFUT",
            Self::UsdcFutures => "USDCFUT",
        }
    }

    fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BitgetSpot,
            _ => SourceId::BitgetFut,
        }
    }

    fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            _ => InstrumentClass::Perpetual,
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
    name = "hw-adapter-bitget",
    about = "Isolated BitGet UTA v3 Highway market-data adapter"
)]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-bitget.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "USDT-FUTURES")]
    category: String,
    #[arg(long, default_value = "demo")]
    network: String,
    #[arg(long, default_value = "BTCUSDT,ETHUSDT")]
    symbols: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    #[arg(long)]
    replay: Option<PathBuf>,
}

struct SymState {
    local_id: u32,
    book: LocalOrderBook,
}

pub struct BitgetMapper {
    category: Category,
    book_depth: usize,
    pub pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, SymState, RandomState>,
}

impl BitgetMapper {
    fn new(category: Category, book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            category,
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
        ref_pairs: &[(KeyId, i64)],
    ) -> u32 {
        let key = symbol.trim().to_ascii_uppercase();
        if let Some(st) = self.by_sym.get(&key) {
            return st.local_id;
        }
        let path = format!("BITGET.{}.{}", self.category.board(), sanitize_symbol(&key));
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.category.source_id(),
            self.category.class(),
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

    /// Handle one BitGet UTA v3 JSON frame. Returns `Some(symbol)` if a CRC32 mismatch requires resync.
    pub fn on_ws_text(&mut self, raw: &str) -> Option<String> {
        if raw == "pong" {
            return None;
        }
        let Ok(v) = serde_json::from_str::<Value>(raw) else {
            return None;
        };
        if let Some(ev) = v.get("event").and_then(Value::as_str) {
            if ev == "error" {
                warn!(
                    "[bitget] ws error code={} msg={}",
                    v.get("code").and_then(Value::as_str).unwrap_or(""),
                    v.get("msg").and_then(Value::as_str).unwrap_or("")
                );
            }
            return None;
        }
        let topic = v
            .pointer("/arg/topic")
            .or_else(|| v.pointer("/arg/channel"))
            .and_then(Value::as_str)?;
        let sym = v
            .pointer("/arg/symbol")
            .or_else(|| v.pointer("/arg/instId"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let action = v
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("snapshot");
        let data = v.get("data").and_then(Value::as_array)?;

        match topic {
            "books50" | "books15" | "books5" | "books1" | "books" => {
                self.handle_books(sym, action, data)
            }
            "publicTrade" | "trade" => {
                self.handle_trades(sym, data);
                None
            }
            "ticker" => {
                self.handle_ticker(sym, data);
                None
            }
            _ => None,
        }
    }

    fn handle_books(&mut self, sym: &str, action: &str, data: &[Value]) -> Option<String> {
        let key = sym.to_ascii_uppercase();
        let st = self.by_sym.get_mut(&key)?;
        for item in data {
            let ts_ns = parse_ts_ms(item.get("ts")) * 1_000_000;
            let seq = item
                .get("seq")
                .and_then(|s| s.as_u64().or_else(|| s.as_str()?.parse().ok()))
                .unwrap_or_else(|| st.book.last_seq.wrapping_add(1));
            let checksum = item
                .get("checksum")
                .and_then(|c| c.as_i64().or_else(|| c.as_str()?.parse().ok()))
                .map(|c| c as i32)
                .filter(|&c| c != 0);
            let bids = parse_levels(item.get("b").or_else(|| item.get("bids")));
            let asks = parse_levels(item.get("a").or_else(|| item.get("asks")));

            if action == "snapshot" {
                let ops = st.book.apply_snapshot(seq, &bids, &asks);
                if let Some(cs) = checksum {
                    if !st.book.verify_okx_bitget_crc32(cs) {
                        warn!("[bitget] {key} snapshot CRC32 mismatch (expected={cs}) -> resync");
                        st.book.reset();
                        self.pub_shm.begin_resync(st.local_id);
                        return Some(key);
                    }
                }
                self.pub_shm
                    .emit_book_ops(st.local_id, ts_ns, seq as u32, &ops);
                self.pub_shm.book_loaded(st.local_id);
            } else if action == "update" && st.book.synced {
                let ops = st.book.apply_deltas(seq, &bids, &asks);
                if let Some(cs) = checksum {
                    if !st.book.verify_okx_bitget_crc32(cs) {
                        warn!("[bitget] {key} delta CRC32 mismatch (expected={cs}) -> resync");
                        st.book.reset();
                        self.pub_shm.begin_resync(st.local_id);
                        return Some(key);
                    }
                }
                if !ops.is_empty() {
                    self.pub_shm
                        .emit_book_ops(st.local_id, ts_ns, seq as u32, &ops);
                }
            }
        }
        None
    }

    fn handle_trades(&mut self, sym: &str, data: &[Value]) {
        let key = sym.to_ascii_uppercase();
        let Some(st) = self.by_sym.get(&key) else {
            return;
        };
        for item in data {
            let Some(px) = item
                .get("P")
                .or_else(|| item.get("p"))
                .or_else(|| item.get("price"))
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.px_decimals))
            else {
                continue;
            };
            let Some(qty) = item
                .get("V")
                .or_else(|| item.get("v"))
                .or_else(|| item.get("size"))
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.qty_decimals))
            else {
                continue;
            };
            let tid = item
                .get("i")
                .or_else(|| item.get("tradeId"))
                .and_then(Value::as_str)
                .map(normalize_trade_id)
                .unwrap_or(0);
            let side = match item
                .get("S")
                .or_else(|| item.get("side"))
                .and_then(Value::as_str)
                .map(|s| s.to_ascii_lowercase())
                .as_deref()
            {
                Some("buy") => 1,
                Some("sell") => 2,
                _ => 0,
            };
            let ts_ns = parse_ts_ms(item.get("T").or_else(|| item.get("ts"))) * 1_000_000;
            self.pub_shm
                .emit_trade(st.local_id, ts_ns, px, qty, tid, side);
        }
    }

    fn handle_ticker(&mut self, sym: &str, data: &[Value]) {
        let key = sym.to_ascii_uppercase();
        let Some(st) = self.by_sym.get(&key) else {
            return;
        };
        let (local_id, px_dec, qty_dec) = (st.local_id, st.book.px_decimals, st.book.qty_decimals);
        for item in data {
            let ts_ns = parse_ts_ms(item.get("ts")) * 1_000_000;
            let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(10);
            for (fields, key_id, scale) in [
                (&["bid1Price", "bidPr"][..], KEY_BID, px_dec),
                (&["bid1Size", "bidSz"][..], KEY_BIDDEPTH, qty_dec),
                (&["ask1Price", "askPr"][..], KEY_OFFER, px_dec),
                (&["ask1Size", "askSz"][..], KEY_OFFERDEPTH, qty_dec),
                (&["lastPrice", "lastPr"][..], KEY_LAST, px_dec),
                (&["markPrice"][..], KEY_MARK_PRICE, px_dec),
                (&["indexPrice"][..], KEY_INDEX_PRICE, px_dec),
                (
                    &["openInterest", "holdingAmount"][..],
                    KEY_OPENPOSITION,
                    qty_dec,
                ),
                (&["fundingRate"][..], KEY_FUNDING_RATE, RATE_SCALE),
            ] {
                for &f in fields {
                    if let Some(v) = item
                        .get(f)
                        .and_then(Value::as_str)
                        .and_then(|s| parse_fixed_decimal(s, scale))
                    {
                        pairs.push((key_id, v));
                        break;
                    }
                }
            }
            if let Some(nft) = item
                .get("nextFundingTime")
                .and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
            {
                pairs.push((KEY_NEXT_FUNDING_TS, (nft * 1_000_000) as i64));
            }
            self.pub_shm.emit_kv_diffed(local_id, ts_ns, &pairs);
        }
    }
}

fn parse_ts_ms(val: Option<&Value>) -> u64 {
    val.and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
        .unwrap_or(0)
}

fn parse_levels(val: Option<&Value>) -> Vec<BookLevelRaw> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|row| {
            let pair = row.as_array()?;
            Some(BookLevelRaw::new(
                pair.first()?.as_str()?,
                pair.get(1)?.as_str()?,
                0,
            ))
        })
        .collect()
}

async fn listing(
    client: &reqwest::Client,
    rest_base: &str,
    net: Network,
    category: Category,
) -> Result<Listing> {
    let mut request = client
        .get(format!("{rest_base}/api/v3/market/instruments"))
        .query(&[("category", category.api_name())]);
    if net.is_sandbox() {
        request = request.header("paptrading", "1");
    }
    let answer = get_json(request)
        .await?
        .context("the question was refused")?;
    if answer.get("code").and_then(Value::as_str) != Some("00000") {
        bail!("{}", answer.get("msg").unwrap_or(&Value::Null));
    }
    let rows = answer.get("data").and_then(Value::as_array);
    Ok(rows
        .context("no data in the answer")?
        .iter()
        .filter_map(listed_row)
        .collect())
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let text = |field| row.get(field).and_then(Value::as_str);
    let places = |field| -> Option<u8> { text(field)?.parse().ok() };
    let (px, qty) = (places("pricePrecision")?, places("quantityPrecision")?);
    // Only futures have a step besides the number of decimal places.
    let step =
        |field, digits: u8| text(field).map_or_else(|| format!("1e-{digits}"), str::to_owned);
    let (tick, lot) = (step("priceMultiplier", px), step("quantityMultiplier", qty));
    let listed = Listed::with_min_decimals(&tick, &lot, px, qty)?;
    Some((text("symbol")?.to_ascii_uppercase(), listed))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[bitget] hw-core restarted; starting over");
    }
    Ok(())
}

fn subscription_args(category: Category, symbols: &[String]) -> Vec<Value> {
    let mut args = Vec::new();
    for sym in symbols {
        for topic in ["books50", "publicTrade", "ticker"] {
            args.push(json!({
                "instType": category.ws_inst_type(),
                "topic": topic,
                "symbol": sym
            }));
        }
    }
    args
}

fn open_mapper(cli: &Cli, category: Category) -> Result<BitgetMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, category.source_id());
    Ok(BitgetMapper::new(category, cli.book_depth, pub_shm))
}

async fn run(cli: &Cli) -> Result<Ended> {
    let category = Category::parse(&cli.category)?;
    let net = Network::parse(&cli.network);
    let requested = parse_names(&cli.symbols);
    if requested.is_empty() {
        bail!("--symbols must contain at least one symbol");
    }

    if let Some(replay_path) = &cli.replay {
        let mut mapper = open_mapper(cli, category)?;
        for s in &requested {
            mapper.register_symbol(s, 2, 4, &[]);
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
        found = listed("bitget", &requested, || listing(&client, BITGET_REST, net, category)) => found,
    };
    if found.is_empty() {
        bail!("the exchange lists none of --symbols {}", cli.symbols);
    }
    // Only now, because an open ring needs heartbeats.
    let mut mapper = open_mapper(cli, category)?;
    let mut symbols = Vec::with_capacity(found.len());
    for (name, entry) in found {
        mapper.register_symbol(&name, entry.px_decimals, entry.qty_decimals, &entry.refs);
        symbols.push(name);
    }
    info!(
        "[bitget] category={:?} network={:?} registered {} symbols",
        category,
        net,
        symbols.len()
    );

    let args = subscription_args(category, &symbols);

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let mut ws_cfg = ManagedWsConfig::new(
        format!("bitget-{:?}", category),
        "wss://ws.bitget.com/v3/ws/public",
        PingStrategy::TextFrame("ping".into()),
    );
    ws_cfg.ping_interval = Duration::from_secs(25);
    if net.is_sandbox() {
        ws_cfg.extra_headers.push(("paptrading".into(), "1".into()));
    }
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
                            let arg = json!({"instType": category.ws_inst_type(), "topic": "books50", "symbol": bad_sym});
                            let _ = out_tx.send(json!({"op": "unsubscribe", "args": [arg]}).to_string());
                            let _ = out_tx.send(json!({"op": "subscribe", "args": [arg]}).to_string());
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
    use hw_types::keys::{KEY_LOTSIZE, KEY_MINSTEP};

    #[test]
    fn bitget_books50_crc32_ticker_and_trade() {
        let mut mapper = BitgetMapper::new(
            Category::UsdtFutures,
            20,
            CryptoShmPublisher::in_memory(SourceId::BitgetFut),
        );
        mapper.register_symbol("BTCUSDT", 1, 3, &[]);

        let cs = okx_bitget_book_checksum([("95000.0", "2.500")], [("95000.5", "1.250")]);
        let snap = format!(
            r#"{{"action":"snapshot","arg":{{"instType":"USDT-FUTURES","topic":"books50","symbol":"BTCUSDT"}},"data":[{{"b":[["95000.0","2.500"]],"a":[["95000.5","1.250"]],"checksum":{cs},"ts":"1700000001000","seq":1}}]}}"#
        );
        assert!(mapper.on_ws_text(&snap).is_none());

        let tk = r#"{"action":"snapshot","arg":{"instType":"USDT-FUTURES","topic":"ticker","symbol":"BTCUSDT"},"data":[{"lastPrice":"95000.5","markPrice":"95000.2","indexPrice":"94999.9","fundingRate":"0.0001","openInterest":"4500.000","ts":"1700000002000"}]}"#;
        mapper.on_ws_text(tk);

        let tr = r#"{"action":"update","arg":{"instType":"USDT-FUTURES","topic":"publicTrade","symbol":"BTCUSDT"},"data":[{"P":"95000.5","V":"0.100","S":"Buy","T":"1700000003000","i":"bg-991"}]}"#;
        mapper.on_ws_text(tr);

        let slots = mapper.pub_shm.take_mem_slots();
        assert!(slots.iter().any(|s| s
            .as_trade()
            .is_some_and(|t| t.aggressor_side == 1 && t.qty == 100)));
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize)
                    .any(|i| kv.key_ids[i] == KEY_MARK_PRICE && kv.values[i] == 950_002)
            })
        }));
    }

    fn marks(slots: &[hw_types::BusSlot]) -> Vec<SourceStatus> {
        let status =
            |slot: &hw_types::BusSlot| slot.as_status().map(|s| SourceStatus::from_u8(s.status));
        slots.iter().filter_map(status).collect()
    }

    #[test]
    fn futures_have_steps_and_spot_only_decimals() {
        let row = json!({"symbol": "BTCUSDT", "pricePrecision": "1", "quantityPrecision": "4", "priceMultiplier": "0.5", "quantityMultiplier": "0.0001"});
        let (name, future) = listed_row(&row).unwrap();
        assert_eq!(
            (name.as_str(), future.px_decimals, future.qty_decimals),
            ("BTCUSDT", 1, 4)
        );
        assert_eq!(future.refs, [(KEY_MINSTEP, 5), (KEY_LOTSIZE, 1)]);
        let row = json!({"symbol": "PEPEUSDT", "pricePrecision": "9", "quantityPrecision": "0"});
        let spot = listed_row(&row).unwrap().1;
        assert_eq!((spot.px_decimals, spot.qty_decimals), (9, 0));
        assert_eq!(spot.refs, [(KEY_MINSTEP, 1), (KEY_LOTSIZE, 1)]);
        assert_eq!(listed_row(&json!({"symbol": "X"})), None);
    }

    #[test]
    fn a_resync_ends_with_the_next_snapshot() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BitgetFut);
        let mut mapper = BitgetMapper::new(Category::UsdtFutures, 20, shm);
        mapper.register_symbol("X", 1, 0, &[]);
        let good = okx_bitget_book_checksum([("1.0", "7")], []);
        let frame = |action, checksum: i32| {
            json!({"arg": {"topic": "books50", "symbol": "X"}, "action": action, "data": [
                {"b": [["1.0", "7"]], "a": [], "ts": "1", "seq": 1, "checksum": checksum}
            ]})
            .to_string()
        };
        assert_eq!(mapper.on_ws_text(&frame("snapshot", good)), None);
        assert_eq!(mapper.on_ws_text(&frame("update", 1)).as_deref(), Some("X"));
        assert_eq!(mapper.on_ws_text(&frame("snapshot", good)), None);
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            marks(&mapper.pub_shm.take_mem_slots()),
            [ResyncBegin, ResyncEnd, Online]
        );
    }
}
