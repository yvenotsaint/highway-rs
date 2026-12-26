#![forbid(unsafe_code)]

//! `hw-adapter-bybit` — isolated Bybit v5 public market-data adapter for Highway.
//!
//! Supports `spot`, `linear`, `inverse`, and `option` across `mainnet`, `testnet`, and `demo`:
//! - REST `/v5/market/instruments-info` SecDef bootstrap (`BYBIT.<CATEGORY>.<SYM>`)
//! - Properly handles `type: "snapshot"` AND `type: "delta"` (with `u == 1` reset & sequence check)
//! - Strict Spot subscription batching (<= 10 args/frame per Bybit v5 spec)
//! - Single multiplexed WS per category (`orderbook`, `publicTrade`, `tickers` incl. Option Greeks/IV)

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
    build_rest_client, decimals_from_step, get_json, init_stderr_logger, listed,
    normalize_trade_id, parse_fixed_decimal, parse_names, run_managed_ws, sanitize_symbol,
    BookLevelRaw, CryptoShmPublisher, Listed, Listing, LocalOrderBook, ManagedWsConfig, Network,
    PingStrategy, WsEvent,
};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_ASK_IV, KEY_BID, KEY_BIDDEPTH, KEY_BID_IV, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA,
    KEY_INDEX_PRICE, KEY_LAST, KEY_MARK_IV, KEY_MARK_PRICE, KEY_NEXT_FUNDING_TS, KEY_OFFER,
    KEY_OFFERDEPTH, KEY_OPENPOSITION, KEY_OPTIONTYPE, KEY_STRIKE, KEY_THETA, KEY_UNDERLYING_PX,
    KEY_VEGA,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};
use log::{info, warn};
use serde_json::{json, Value};
use tokio::sync::mpsc;

const RATE_SCALE: u8 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Category {
    Spot,
    Linear,
    Inverse,
    Option,
}

impl Category {
    fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "linear" | "usdt" | "perp" => Ok(Self::Linear),
            "inverse" => Ok(Self::Inverse),
            "option" | "options" => Ok(Self::Option),
            other => {
                bail!("unknown Bybit category `{other}` (use spot | linear | inverse | option)")
            }
        }
    }

    fn api_name(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Linear => "linear",
            Self::Inverse => "inverse",
            Self::Option => "option",
        }
    }

    fn board(self) -> &'static str {
        match self {
            Self::Spot => "SPOT",
            Self::Linear => "LINEAR",
            Self::Inverse => "INVERSE",
            Self::Option => "OPT",
        }
    }

    fn source_id(self) -> SourceId {
        match self {
            Self::Spot => SourceId::BybitSpot,
            Self::Linear => SourceId::BybitLinear,
            Self::Inverse => SourceId::BybitInverse,
            Self::Option => SourceId::BybitOpt,
        }
    }

    fn class(self) -> InstrumentClass {
        match self {
            Self::Spot => InstrumentClass::Spot,
            Self::Linear | Self::Inverse => InstrumentClass::Perpetual,
            Self::Option => InstrumentClass::Option,
        }
    }

    fn book_channel_depth(self) -> usize {
        match self {
            Self::Option => 25,
            _ => 50,
        }
    }

    fn subscribe_batch_limit(self) -> usize {
        // Bybit v5 Spot strictly caps subscribe args at 10 per frame.
        match self {
            Self::Spot => 10,
            _ => 50,
        }
    }

    fn endpoints(self, net: Network) -> (String, &'static str) {
        let cat = self.api_name();
        match net {
            Network::Mainnet => (
                format!("wss://stream.bybit.com/v5/public/{cat}"),
                "https://api.bybit.com",
            ),
            Network::Testnet => (
                format!("wss://stream-testnet.bybit.com/v5/public/{cat}"),
                "https://api-testnet.bybit.com",
            ),
            Network::Demo => (
                format!("wss://stream-demo.bybit.com/v5/public/{cat}"),
                "https://api-demo.bybit.com",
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

struct SymState {
    local_id: u32,
    book: LocalOrderBook,
}

pub struct BybitMapper {
    category: Category,
    book_depth: usize,
    pub pub_shm: CryptoShmPublisher,
    by_sym: HashMap<String, SymState, RandomState>,
}

impl BybitMapper {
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
        let sym_upper = symbol.trim().to_ascii_uppercase();
        if let Some(st) = self.by_sym.get(&sym_upper) {
            return st.local_id;
        }
        let path = format!(
            "BYBIT.{}.{}",
            self.category.board(),
            sanitize_symbol(&sym_upper)
        );
        let local_id = self.pub_shm.register_instrument(
            &path,
            self.category.source_id(),
            self.category.class(),
            px_decimals,
            qty_decimals,
            ref_pairs,
        );
        self.by_sym.insert(
            sym_upper,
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
    }

    pub fn on_ws_text(&mut self, raw: &str) {
        let Ok(v) = serde_json::from_str::<Value>(raw) else {
            return;
        };
        // Ignore pong / subscribe acks, log errors.
        if let Some(op) = v.get("op").and_then(Value::as_str) {
            if v.get("success").and_then(Value::as_bool) == Some(false) {
                warn!(
                    "[bybit] op={op} failed: {}",
                    v.get("ret_msg").and_then(Value::as_str).unwrap_or("")
                );
            }
            return;
        }
        let Some(topic) = v.get("topic").and_then(Value::as_str) else {
            return;
        };
        let ts_ns = v.get("ts").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
        let msg_type = v.get("type").and_then(Value::as_str).unwrap_or("");
        let Some(data) = v.get("data") else {
            return;
        };

        if topic.starts_with("orderbook.") {
            self.handle_orderbook(msg_type, ts_ns, data);
        } else if topic.starts_with("publicTrade.") {
            self.handle_trades(data);
        } else if topic.starts_with("tickers.") {
            self.handle_ticker(ts_ns, data);
        }
    }

    fn handle_orderbook(&mut self, msg_type: &str, ts_ns: u64, data: &Value) {
        let Some(sym) = data.get("s").and_then(Value::as_str) else {
            return;
        };
        let sym_upper = sym.to_ascii_uppercase();
        let Some(st) = self.by_sym.get_mut(&sym_upper) else {
            return;
        };
        let u = data.get("u").and_then(Value::as_u64).unwrap_or(0);
        let seq = data.get("seq").and_then(Value::as_u64).unwrap_or(u);
        let bids = parse_levels(data.get("b"));
        let asks = parse_levels(data.get("a"));

        // Per Bybit v5 spec: `type == "snapshot"` OR `u == 1` is a full snapshot reset.
        if msg_type == "snapshot" || u == 1 {
            let ops = st.book.apply_snapshot(seq, &bids, &asks);
            self.pub_shm
                .emit_book_ops(st.local_id, ts_ns, seq as u32, &ops);
        } else if msg_type == "delta" && st.book.synced {
            if seq > 0 && seq < st.book.last_seq {
                return; // stale
            }
            let ops = st.book.apply_deltas(seq, &bids, &asks);
            if !ops.is_empty() {
                self.pub_shm
                    .emit_book_ops(st.local_id, ts_ns, seq as u32, &ops);
            }
        }
    }

    fn handle_trades(&mut self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        for row in arr {
            let Some(sym) = row.get("s").and_then(Value::as_str) else {
                continue;
            };
            let sym_upper = sym.to_ascii_uppercase();
            let Some(st) = self.by_sym.get(&sym_upper) else {
                continue;
            };
            let Some(px) = row
                .get("p")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.px_decimals))
            else {
                continue;
            };
            let Some(qty) = row
                .get("v")
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, st.book.qty_decimals))
            else {
                continue;
            };
            let tid = row
                .get("i")
                .and_then(Value::as_str)
                .map(normalize_trade_id)
                .unwrap_or(0);
            let side = match row.get("S").and_then(Value::as_str) {
                Some("Buy") => 1,
                Some("Sell") => 2,
                _ => 0,
            };
            let ts_ns = row.get("T").and_then(Value::as_u64).unwrap_or(0) * 1_000_000;
            self.pub_shm
                .emit_trade(st.local_id, ts_ns, px, qty, tid, side);
        }
    }

    fn handle_ticker(&mut self, ts_ns: u64, data: &Value) {
        let Some(sym) = data.get("symbol").and_then(Value::as_str) else {
            return;
        };
        let sym_upper = sym.to_ascii_uppercase();
        let Some(st) = self.by_sym.get(&sym_upper) else {
            return;
        };
        let (local_id, px_dec, qty_dec) = (st.local_id, st.book.px_decimals, st.book.qty_decimals);
        let mut pairs: Vec<(KeyId, i64)> = Vec::with_capacity(16);

        let push_scaled = |pairs: &mut Vec<(KeyId, i64)>, field: &str, key: KeyId, scale: u8| {
            if let Some(v) = data
                .get(field)
                .and_then(Value::as_str)
                .and_then(|s| parse_fixed_decimal(s, scale))
            {
                pairs.push((key, v));
            }
        };

        push_scaled(&mut pairs, "bid1Price", KEY_BID, px_dec);
        push_scaled(&mut pairs, "bid1Size", KEY_BIDDEPTH, qty_dec);
        push_scaled(&mut pairs, "ask1Price", KEY_OFFER, px_dec);
        push_scaled(&mut pairs, "ask1Size", KEY_OFFERDEPTH, qty_dec);
        push_scaled(&mut pairs, "lastPrice", KEY_LAST, px_dec);
        push_scaled(&mut pairs, "markPrice", KEY_MARK_PRICE, px_dec);
        push_scaled(&mut pairs, "indexPrice", KEY_INDEX_PRICE, px_dec);
        push_scaled(&mut pairs, "underlyingPrice", KEY_UNDERLYING_PX, px_dec);
        push_scaled(&mut pairs, "openInterest", KEY_OPENPOSITION, qty_dec);
        push_scaled(&mut pairs, "fundingRate", KEY_FUNDING_RATE, RATE_SCALE);
        if let Some(nft) = data
            .get("nextFundingTime")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<u64>().ok())
        {
            pairs.push((KEY_NEXT_FUNDING_TS, (nft * 1_000_000) as i64));
        }
        // Option Greeks & IV (present on Category::Option).
        push_scaled(&mut pairs, "delta", KEY_DELTA, RATE_SCALE);
        push_scaled(&mut pairs, "gamma", KEY_GAMMA, RATE_SCALE);
        push_scaled(&mut pairs, "vega", KEY_VEGA, RATE_SCALE);
        push_scaled(&mut pairs, "theta", KEY_THETA, RATE_SCALE);
        push_scaled(&mut pairs, "markPriceIv", KEY_MARK_IV, RATE_SCALE);
        push_scaled(&mut pairs, "bidIv", KEY_BID_IV, RATE_SCALE);
        push_scaled(&mut pairs, "askIv", KEY_ASK_IV, RATE_SCALE);

        self.pub_shm.emit_kv_diffed(local_id, ts_ns, &pairs);
    }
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

/// The instruments of `category`, for options only those on the coins in `symbols`.
async fn listing(
    client: &reqwest::Client,
    rest_base: &str,
    category: Category,
    symbols: &[String],
) -> Result<Listing> {
    // Without a coin the exchange lists only the options on BTC.
    let coins: BTreeSet<Option<&str>> = match category {
        Category::Option => symbols.iter().map(|s| s.split('-').next()).collect(),
        Category::Spot | Category::Linear | Category::Inverse => BTreeSet::from([None]),
    };
    let mut listing = Listing::new();
    for coin in coins {
        let mut cursor = String::new();
        loop {
            // The exchange sends the cursor in the form that belongs into an address.
            let mut request = client
                .get(format!(
                    "{rest_base}/v5/market/instruments-info?cursor={cursor}"
                ))
                .query(&[("category", category.api_name()), ("limit", "1000")]);
            if let Some(coin) = coin {
                request = request.query(&[("baseCoin", coin)]);
            }
            let Some(answer) = get_json(request).await? else {
                break;
            };
            let next = add_page(&answer, &mut listing)?;
            if next.is_empty() || next == cursor {
                break;
            }
            cursor = next;
        }
    }
    Ok(listing)
}

/// Add the instruments of one page. Returns the cursor of the next one, empty after the last.
fn add_page(answer: &Value, listing: &mut Listing) -> Result<String> {
    if answer.get("retCode").and_then(Value::as_i64) != Some(0) {
        bail!("{}", answer.get("retMsg").unwrap_or(&Value::Null));
    }
    let rows = answer.pointer("/result/list").and_then(Value::as_array);
    listing.extend(
        rows.context("no list in the answer")?
            .iter()
            .filter_map(listed_row),
    );
    let next = answer
        .pointer("/result/nextPageCursor")
        .and_then(Value::as_str);
    Ok(next.unwrap_or_default().to_owned())
}

fn listed_row(row: &Value) -> Option<(String, Listed)> {
    let text = |path| row.pointer(path).and_then(Value::as_str);
    let symbol = text("/symbol")?.to_ascii_uppercase();
    let lot = text("/lotSizeFilter/qtyStep").or_else(|| text("/lotSizeFilter/basePrecision"))?;
    // Cheap options have a finer step than `tickSize`.
    let finer = row
        .pointer("/priceFilter/tickSizeStep")
        .and_then(Value::as_array);
    let finest = finer
        .into_iter()
        .flatten()
        .filter_map(|step| step.get("tickSize")?.as_str())
        .chain(text("/priceFilter/tickSize"))
        .max_by_key(|step| decimals_from_step(step))?;
    let mut listed = Listed::new(finest, lot)?;
    if let Some(kind) = text("/optionsType") {
        let code = if kind.eq_ignore_ascii_case("Call") {
            1
        } else {
            2
        };
        listed.refs.push((KEY_OPTIONTYPE, code));
        // `BTC-26DEC26-100000-C`
        let strike = symbol.split('-').nth(2);
        if let Some(strike) = strike.and_then(|s| parse_fixed_decimal(s, listed.px_decimals)) {
            listed.refs.push((KEY_STRIKE, strike));
        }
    }
    Some((symbol, listed))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    init_stderr_logger();
    let cli = Cli::parse();
    while run(&cli).await? == Ended::HubRestarted {
        info!("[bybit] hw-core restarted; starting over");
    }
    Ok(())
}

fn open_mapper(cli: &Cli, category: Category) -> Result<BybitMapper> {
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let pub_shm = CryptoShmPublisher::from_shm(ring, category.source_id());
    Ok(BybitMapper::new(category, cli.book_depth, pub_shm))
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
        for sym in &requested {
            mapper.register_symbol(sym, 2, 3, &[]);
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

    let (ws_url, rest_base) = category.endpoints(net);
    let client = build_rest_client(10)?;
    let found = tokio::select! {
        // CANCEL-SAFE: nothing has been sent to `hw-core` yet.
        _ = tokio::signal::ctrl_c() => return Ok(Ended::Finished),
        found = listed("bybit", &requested, || listing(&client, rest_base, category, &requested)) => found,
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
        "[bybit] category={:?} network={:?} registered {} symbols",
        category,
        net,
        symbols.len()
    );

    let mut topics = Vec::with_capacity(symbols.len() * 3);
    let depth_n = category.book_channel_depth();
    for sym in &symbols {
        topics.push(format!("orderbook.{depth_n}.{sym}"));
        topics.push(format!("publicTrade.{sym}"));
        topics.push(format!("tickers.{sym}"));
    }

    let shutdown = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let ws_cfg = ManagedWsConfig::new(
        format!("bybit-{:?}", category),
        ws_url,
        PingStrategy::TextFrame(r#"{"op":"ping"}"#.into()),
    );
    let ws_shutdown = Arc::clone(&shutdown);
    tokio::spawn(async move {
        run_managed_ws(ws_cfg, ws_shutdown, ev_tx, out_rx).await;
    });

    let batch_limit = category.subscribe_batch_limit();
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
                        for chunk in topics.chunks(batch_limit) {
                            let sub = json!({"op": "subscribe", "args": chunk}).to_string();
                            let _ = out_tx.send(sub);
                        }
                        mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
                        mapper.pub_shm.emit_status(SourceStatus::Online);
                    }
                    WsEvent::Text(txt) => mapper.on_ws_text(&txt),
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
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn bybit_snapshot_delta_delete_and_option_greeks() {
        let mut mapper = BybitMapper::new(
            Category::Linear,
            20,
            CryptoShmPublisher::in_memory(SourceId::BybitLinear),
        );
        mapper.register_symbol("BTCUSDT", 1, 3, &[]);

        // Snapshot
        let snap = r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1700000001000,"data":{"s":"BTCUSDT","b":[["95000.0","1.500"],["94999.5","2.000"]],"a":[["95000.5","1.000"]],"u":10,"seq":100}}"#;
        mapper.on_ws_text(snap);

        // Delta deletes top bid (size=0) and updates ask
        let delta = r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1700000001100,"data":{"s":"BTCUSDT","b":[["95000.0","0"]],"a":[["95000.5","2.250"]],"u":11,"seq":101}}"#;
        mapper.on_ws_text(delta);

        let st = mapper.by_sym.get("BTCUSDT").unwrap();
        assert_eq!(st.book.best_bid(), Some((950_000 - 5, 2_000))); // 94999.5 survived!
        assert_eq!(st.book.best_ask(), Some((950_005, 2_250)));

        // Trade with UUID trade_id
        let tr = r#"{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1700000002000,"data":[{"T":1700000002000,"s":"BTCUSDT","S":"Sell","v":"0.250","p":"94999.5","i":"uuid-trade-1"}]}"#;
        mapper.on_ws_text(tr);

        // Ticker with funding & mark/index
        let tk = r#"{"topic":"tickers.BTCUSDT","type":"delta","ts":1700000003000,"data":{"symbol":"BTCUSDT","markPrice":"95000.2","indexPrice":"94999.9","fundingRate":"0.0001","openInterest":"1234.500"}}"#;
        mapper.on_ws_text(tk);

        let slots = mapper.pub_shm.take_mem_slots();
        let trades: Vec<_> = slots.iter().filter_map(|s| s.as_trade()).collect();
        assert_eq!(trades.len(), 1);
        assert_ne!(trades[0].trade_id, 0);
        assert_eq!(trades[0].aggressor_side, 2);
        assert_eq!(trades[0].qty, 250);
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
    async fn options_are_listed_by_coin_and_page() {
        let first = r#"{"retCode":0,"result":{"list":[{"symbol":"ETH-26MAR27-2600-P-USDT","optionsType":"Put","priceFilter":{"tickSize":"0.1","tickSizeStep":[{"min":"0","max":"5","tickSize":"0.01"},{"min":"5","max":"","tickSize":"0.1"}]},"lotSizeFilter":{"qtyStep":"0.1"}}],"nextPageCursor":"0%2C1"}}"#;
        let last = r#"{"retCode":0,"result":{"list":[{"symbol":"ETH-26MAR27-2600-C-USDT","optionsType":"Call","priceFilter":{"tickSize":"0.1"},"lotSizeFilter":{"qtyStep":"0.1"}}],"nextPageCursor":""}}"#;
        let (base, asked) = exchange(vec![(200, first), (200, last)]).await;
        let client = build_rest_client(5).unwrap();
        let wanted = parse_names("ETH-26MAR27-2600-P-USDT,ETH-26MAR27-2600-C-USDT");
        let listing = listing(&client, &base, Category::Option, &wanted)
            .await
            .unwrap();
        let put = &listing["ETH-26MAR27-2600-P-USDT"];
        assert_eq!((put.px_decimals, put.qty_decimals), (2, 1));
        assert!(put.refs.contains(&(KEY_OPTIONTYPE, 2)));
        assert!(put.refs.contains(&(KEY_STRIKE, 260_000)));
        let call = &listing["ETH-26MAR27-2600-C-USDT"];
        assert_eq!(call.px_decimals, 1);
        assert!(call.refs.contains(&(KEY_OPTIONTYPE, 1)));
        let line = |cursor| {
            format!("GET /v5/market/instruments-info?cursor={cursor}&category=option&limit=1000&baseCoin=ETH HTTP/1.1")
        };
        assert_eq!(*asked.lock().unwrap(), [line(""), line("0%2C1")]);
    }

    #[tokio::test]
    async fn an_error_is_no_list() {
        let (base, _) = exchange(vec![(
            200,
            r#"{"retCode":10006,"retMsg":"Too many visits!"}"#,
        )])
        .await;
        let client = build_rest_client(5).unwrap();
        let answer = listing(&client, &base, Category::Linear, &[]).await;
        assert!(answer.unwrap_err().to_string().contains("Too many"));
    }

    #[test]
    fn spot_has_another_name_for_the_quantity_step() {
        let row = json!({"symbol": "PEPEUSDT", "priceFilter": {"tickSize": "0.000000001"}, "lotSizeFilter": {"basePrecision": "1"}});
        assert_eq!(
            listed_row(&row).unwrap().1,
            Listed::new("0.000000001", "1").unwrap()
        );
    }

    #[test]
    fn options_have_their_volatility() {
        let shm = CryptoShmPublisher::in_memory(SourceId::BybitOpt);
        let mut mapper = BybitMapper::new(Category::Option, 20, shm);
        mapper.register_symbol("X", 2, 1, &[]);
        mapper.pub_shm.take_mem_slots();
        mapper.on_ws_text(r#"{"topic":"tickers.X","ts":1,"data":{"symbol":"X","markPriceIv":"0.6512","bidIv":"0.64","askIv":"0.66"}}"#);
        let slots = mapper.pub_shm.take_mem_slots();
        let values = slots[0].as_kv_update().unwrap();
        assert_eq!(values.key_ids[..3], [KEY_MARK_IV, KEY_BID_IV, KEY_ASK_IV]);
        assert_eq!(values.values[..3], [65_120_000, 64_000_000, 66_000_000]);
    }
}
