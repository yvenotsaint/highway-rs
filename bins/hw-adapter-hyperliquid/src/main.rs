#![forbid(unsafe_code)]

//! `hw-adapter-hyperliquid` — isolated Hyperliquid public market-data adapter for Highway.
//!
//! Uses abbreviated canonical exchange prefix `HL`:
//! - Perps: `HL.PERP.<COIN>` (e.g. `HL.PERP.BTC`)
//! - Spot:  `HL.SPOT.<SYM>`  (e.g. `HL.SPOT.PURR_USDC`)
//! - HIP-3: `HL.HIP3.<DEX_COIN>` (e.g. `HL.HIP3.XYZ_BRENTOIL`)
//!
//! Fixes all legacy adapter bugs:
//! - Managed WS reconnect + 25s `{"method":"ping"}` + read-idle watchdog
//! - `bbo` supports `[Option<Level>; 2]` (no crash on one-sided null books)
//! - `activeAssetCtx` emits real `oraclePx` as `KEY_INDEX_PRICE` (not `allMids`)
//! - Full mainnet & testnet (`api.hyperliquid-testnet.xyz`) support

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
    build_rest_client, init_stderr_logger, parse_fixed_decimal, run_managed_ws, sanitize_symbol,
    BookLevelRaw, CryptoShmPublisher, LocalOrderBook, ManagedWsConfig, Network, PingStrategy,
    WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_FUNDING_RATE, KEY_INDEX_PRICE, KEY_MARK_PRICE, KEY_OFFER,
    KEY_OFFERDEPTH, KEY_OPENPOSITION,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::info;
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
#[command(name = "hw-adapter-hyperliquid", about = "Isolated Hyperliquid (HL) Highway market-data adapter")]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-hyperliquid.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "testnet")]
    network: String,
    /// Comma-separated Hyperliquid coins (e.g. `BTC,ETH,SOL` or `PURR/USDC` or `xyz:BRENTOIL`).
    #[arg(long, default_value = "BTC,ETH,SOL")]
    coins: String,
    #[arg(long, default_value_t = 20)]
    book_depth: usize,
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn endpoints(net: Network) -> (&'static str, &'static str) {
    if net.is_sandbox() {
        (
            "wss://api.hyperliquid-testnet.xyz/ws",
            "https://api.hyperliquid-testnet.xyz",
        )
    } else {
        (
            "wss://api.hyperliquid.xyz/ws",
            "https://api.hyperliquid.xyz",
        )
    }
}

fn coin_board_and_class(coin: &str) -> (&'static str, SourceId, InstrumentClass) {
    if coin.contains(':') {
        ("HIP3", SourceId::HyperliquidPerp, InstrumentClass::Perpetual)
    } else if coin.contains('/') || coin.starts_with('@') {
        ("SPOT", SourceId::HyperliquidSpot, InstrumentClass::Spot)
    } else {
        ("PERP", SourceId::HyperliquidPerp, InstrumentClass::Perpetual)
    }
}

struct CoinState {
    local_id: u32,
    book: LocalOrderBook,
}

pub struct HyperliquidMapper {
    book_depth: usize,
    pub pub_shm: CryptoShmPublisher,
    by_coin: HashMap<String, CoinState, RandomState>,
}

impl HyperliquidMapper {
    fn new(book_depth: usize, pub_shm: CryptoShmPublisher) -> Self {
        Self {
            book_depth,
            pub_shm,
            by_coin: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub fn register_coin(&mut self, coin: &str, px_decimals: u8, qty_decimals: u8) -> u32 {
        let key = coin.trim().to_string();
        if let Some(st) = self.by_coin.get(&key) {
            return st.local_id;
        }
        let (board, source, class) = coin_board_and_class(&key);
        let path = format!("HL.{board}.{}", sanitize_symbol(&key));
        let local_id = self.pub_shm.register_instrument(
            &path,
            source,
            class,
            px_decimals,
            qty_decimals,
            &[],
        );
        self.by_coin.insert(
            key,
            CoinState {
                local_id,
                book: LocalOrderBook::new(px_decimals, qty_decimals, self.book_depth),
            },
        );
        local_id
    }

    pub fn on_ws_text(&mut self, raw: &str) {
        let Ok(v) = serde_json::from_str::<Value>(raw) else {
            return;
        };
        let Some(channel) = v.get("channel").and_then(Value::as_str) else {
            return;
        };
        let Some(data) = v.get("data") else {
            return;
        };
        match channel {
            "l2Book" => self.handle_l2_book(data),
            "trades" => self.handle_trades(data),
            "bbo" => self.handle_bbo(data),
            "activeAssetCtx" | "activeSpotAssetCtx" => self.handle_asset_ctx(data),
            "pong" | "subscriptionResponse" => {}
            _ => {}
        }
    }

    fn handle_l2_book(&mut self, data: &Value) {
        let Some(coin) = data.get("coin").and_then(Value::as_str) else {
            return;
        };
        let Some(st) = self.by_coin.get_mut(coin) else {
            return;
        };
        let ts_ns = data.get("time").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
        let Some(levels) = data.get("levels").and_then(Value::as_array) else {
            return;
        };
        let bids = parse_hl_side(levels.first());
        let asks = parse_hl_side(levels.get(1));
        let next_seq = st.book.last_seq.wrapping_add(1);
        let ops = st.book.apply_snapshot(next_seq, &bids, &asks);
        self.pub_shm
            .emit_book_ops(st.local_id, ts_ns, next_seq as u32, &ops);
    }

    fn handle_trades(&mut self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        for row in arr {
            let Some(coin) = row.get("coin").and_then(Value::as_str) else {
                continue;
            };
            let Some(st) = self.by_coin.get(coin) else {
                continue;
            };
            let Some(px) = row
                .get("px")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.px_decimals))
            else {
                continue;
            };
            let Some(qty) = row
                .get("sz")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.qty_decimals))
            else {
                continue;
            };
            let tid = row.get("tid").and_then(Value::as_u64).unwrap_or(0);
            let side = match row.get("side").and_then(Value::as_str) {
                Some("B") => 1,
                Some("A") => 2,
                _ => 0,
            };
            let ts_ns = row.get("time").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
            self.pub_shm
                .emit_trade(st.local_id, ts_ns, px, qty, tid, side);
        }
    }

    fn handle_bbo(&mut self, data: &Value) {
        let Some(coin) = data.get("coin").and_then(Value::as_str) else {
            return;
        };
        let Some(st) = self.by_coin.get(coin) else {
            return;
        };
        let (local_id, px_dec, qty_dec) = (st.local_id, st.book.px_decimals, st.book.qty_decimals);
        let ts_ns = data.get("time").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
        let Some(bbo) = data.get("bbo").and_then(Value::as_array) else {
            return;
        };
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(4);
        // Safely handle `[Level | null, Level | null]`!
        if let Some(bid) = bbo.first().filter(|v| !v.is_null()) {
            if let Some(px) = bid.get("px").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, px_dec)) {
                pairs.push((KEY_BID, px));
            }
            if let Some(sz) = bid.get("sz").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, qty_dec)) {
                pairs.push((KEY_BIDDEPTH, sz));
            }
        }
        if let Some(ask) = bbo.get(1).filter(|v| !v.is_null()) {
            if let Some(px) = ask.get("px").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, px_dec)) {
                pairs.push((KEY_OFFER, px));
            }
            if let Some(sz) = ask.get("sz").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, qty_dec)) {
                pairs.push((KEY_OFFERDEPTH, sz));
            }
        }
        self.pub_shm.emit_kv_diffed(local_id, ts_ns, &pairs);
    }

    fn handle_asset_ctx(&mut self, data: &Value) {
        let Some(coin) = data.get("coin").and_then(Value::as_str) else {
            return;
        };
        let Some(st) = self.by_coin.get(coin) else {
            return;
        };
        let Some(ctx) = data.get("ctx") else {
            return;
        };
        let (local_id, px_dec, qty_dec) = (st.local_id, st.book.px_decimals, st.book.qty_decimals);
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(4);
        if let Some(m) = ctx.get("markPx").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, px_dec)) {
            pairs.push((KEY_MARK_PRICE, m));
        }
        if let Some(o) = ctx.get("oraclePx").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, px_dec)) {
            pairs.push((KEY_INDEX_PRICE, o));
        }
        if let Some(f) = ctx.get("funding").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, RATE_SCALE)) {
            pairs.push((KEY_FUNDING_RATE, f));
        }
        if let Some(oi) = ctx.get("openInterest").and_then(Value::as_str).and_then(|s| parse_fixed_decimal(s, qty_dec)) {
            pairs.push((KEY_OPENPOSITION, oi));
        }
        self.pub_shm.emit_kv_diffed(local_id, hw_crypto::now_ns(), &pairs);
    }
}

fn parse_hl_side(val: Option<&Value>) -> Vec<BookLevelRaw> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|lvl| {
            let px = lvl.get("px")?.as_str()?;
            let sz = lvl.get("sz")?.as_str()?;
            let n = lvl.get("n").and_then(Value::as_u64).unwrap_or(0) as u32;
            Some(BookLevelRaw::new(px, sz, n))
        })
        .collect()
}

async fn fetch_secdef(
    client: &reqwest::Client,
    rest_base: &str,
    coins: &[String],
    mapper: &mut HyperliquidMapper,
) {
    let mut sz_dec_map: HashMap<String, u8, RandomState> = HashMap::with_hasher(RandomState::new());
    let url = format!("{rest_base}/info");
    if let Ok(resp) = client.post(&url).json(&json!({"type": "meta"})).send().await {
        if let Ok(json) = resp.json::<Value>().await {
            if let Some(univ) = json.get("universe").and_then(Value::as_array) {
                for item in univ {
                    if let (Some(name), Some(sz_dec)) = (
                        item.get("name").and_then(Value::as_str),
                        item.get("szDecimals").and_then(Value::as_u64),
                    ) {
                        sz_dec_map.insert(name.to_string(), sz_dec as u8);
                    }
                }
            }
        }
    }

    for coin in coins {
        let qty_dec = sz_dec_map.get(coin).copied().unwrap_or(4);
        // Hyperliquid perp price decimals rule: max_decimals(6) - szDecimals (min 1).
        let px_dec = 6u8.saturating_sub(qty_dec).max(1);
        mapper.register_coin(coin, px_dec, qty_dec);
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[hyperliquid] hw-core restarted; starting over");
    }
    Ok(())
}

async fn run(cli: &Cli) -> Result<Ended> {
    let net = Network::parse(&cli.network);
    let coins: Vec<String> = cli
        .coins
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if coins.is_empty() {
        bail!("--coins must contain at least one coin");
    }

    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, SourceId::HyperliquidPerp);
    let mut mapper = HyperliquidMapper::new(cli.book_depth, pub_shm);

    if let Some(replay_path) = &cli.replay {
        for c in &coins {
            mapper.register_coin(c, 2, 5);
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
    fetch_secdef(&client, rest_base, &coins, &mut mapper).await;
    info!("[hl] network={:?} registered {} coins", net, coins.len());

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let mut ws_cfg = ManagedWsConfig::new(
        "hyperliquid",
        ws_url,
        PingStrategy::TextFrame(r#"{"method":"ping"}"#.into()),
    );
    ws_cfg.ping_interval = Duration::from_secs(25);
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
                        mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
                        for coin in &coins {
                            for sub_type in ["l2Book", "trades", "bbo", "activeAssetCtx"] {
                                let msg = json!({
                                    "method": "subscribe",
                                    "subscription": { "type": sub_type, "coin": coin }
                                })
                                .to_string();
                                let _ = out_tx.send(msg);
                            }
                        }
                        mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                        mapper.pub_shm.emit_status(SourceStatus::Online);
                    }
                    WsEvent::Text(txt) => mapper.on_ws_text(&txt),
                    WsEvent::Binary(_) => {}
                    WsEvent::Disconnected(_) => {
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
    fn hl_l2book_null_bbo_trades_and_oracle_ctx() {
        let mut mapper = HyperliquidMapper::new(
            20,
            CryptoShmPublisher::in_memory(SourceId::HyperliquidPerp),
        );
        let id = mapper.register_coin("BTC", 1, 5);
        assert_eq!(mapper.pub_shm.meta(id).unwrap().path, "HL.PERP.BTC");

        // Null ask side in BBO must NOT panic or fail deserialization!
        let bbo_null = r#"{"channel":"bbo","data":{"coin":"BTC","time":1700000001000,"bbo":[{"px":"95000.5","sz":"1.25000","n":3},null]}}"#;
        mapper.on_ws_text(bbo_null);

        // l2Book snapshot
        let l2 = r#"{"channel":"l2Book","data":{"coin":"BTC","time":1700000002000,"levels":[[{"px":"95000.0","sz":"2.00000","n":2}],[{"px":"95001.0","sz":"1.50000","n":1}]]}}"#;
        mapper.on_ws_text(l2);
        assert_eq!(mapper.by_coin["BTC"].book.best_bid(), Some((950_000, 200_000)));
        assert_eq!(mapper.by_coin["BTC"].book.best_ask(), Some((950_010, 150_000)));

        // activeAssetCtx emits oraclePx as KEY_INDEX_PRICE
        let ctx = r#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"markPx":"95000.4","oraclePx":"94999.8","funding":"0.0000125","openInterest":"500.12345"}}}"#;
        mapper.on_ws_text(ctx);

        // trades with real tid
        let tr = r#"{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"95001.0","sz":"0.01000","time":1700000003000,"tid":987654321}]}"#;
        mapper.on_ws_text(tr);

        let slots = mapper.pub_shm.take_mem_slots();
        let trades: Vec<_> = slots.iter().filter_map(|s| s.as_trade()).collect();
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].trade_id, 987654321);
        assert_eq!(trades[0].qty, 1_000);
        assert_eq!(trades[0].qty_decimals, 5);
        assert!(slots.iter().any(|s| {
            s.as_kv_update().is_some_and(|kv| {
                (0..kv.count as usize).any(|i| kv.key_ids[i] == KEY_INDEX_PRICE && kv.values[i] == 949_998)
            })
        }));
    }
}
