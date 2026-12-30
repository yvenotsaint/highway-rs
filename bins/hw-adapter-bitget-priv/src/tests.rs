//! The whole program against an invented Bitget on this computer.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once, PoisonError};
use std::time::Duration;

use hw_crypto_priv::test_support::{Asked, FakeExchange, FakeStream, Hub, Reply, Seen};
use hw_crypto_priv::{Call, Credentials, KeySource};
use hw_types::complete_load::{CASH, POSITIONS as ALL_POSITIONS};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_CASH_DEBT, KEY_CASH_EQUITY, KEY_POS_CURRENT};
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use super::*;
use crate::api::{ASSETS, FUNDING, INFO, INSTRUMENTS, LOANS, POSITIONS, SETTINGS};
use crate::stream::Watch;

/// Everything happens at once, but in the same order as usual.
const FAST: Pace = Pace {
    beat: Duration::from_millis(10),
    check: Duration::from_millis(200),
    longest_trust: Duration::from_secs(600),
    trading: Duration::from_millis(700),
    funding: Duration::from_millis(700),
    gap: Duration::from_millis(50),
    cash_gap: Duration::from_millis(100),
    start: Duration::from_millis(1),
    watch: Watch {
        ping: Duration::from_secs(1),
        silence: Duration::from_secs(10),
    },
    refused: Duration::from_secs(600),
    balance_log: Duration::from_secs(300),
    stream_retry: [
        Duration::from_millis(50),
        Duration::from_millis(500),
        Duration::from_secs(600),
    ],
    streams: 80,
};
const UIDS: [&str; 3] = ["7000000001", "7000000002", "7999999999"];
const UNIT: i64 = 100_000_000;

/// Everything that any test logs. Of the websocket library only what the program can print: below
/// that it writes whole messages.
struct Log(Mutex<String>);

static LOG: Log = Log(Mutex::new(String::new()));

impl log::Log for Log {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        !metadata.target().contains("tungstenite") || metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.push_str(&format!("{} {}\n", record.target(), record.args()));
    }

    fn flush(&self) {}
}

fn logged(text: &str) -> bool {
    let all = LOG.0.lock().unwrap_or_else(PoisonError::into_inner);
    all.contains(text)
}

/// The account of one key.
struct Client {
    info: Value,
    settings: Value,
    positions: Vec<Value>,
    coins: Vec<Value>,
    /// Instead of the sum of the coins.
    equity: Option<&'static str>,
    funding: Vec<Value>,
    loans: Vec<&'static str>,
}

struct Bitget {
    clients: Vec<Client>,
    /// Instead of the answer to requests whose path and query begin so, for the key with this
    /// number.
    instead: Option<(&'static str, usize, Reply)>,
    is_demo: bool,
    asked: Vec<(usize, String)>,
    signatures: Vec<String>,
    /// What a request did wrong.
    faults: Vec<String>,
    /// The connections of the stream that have logged in, with the number of the key and the
    /// topics.
    streams: BTreeMap<usize, (usize, Vec<String>)>,
    /// Instead of an accepted login.
    stream_code: Option<&'static str>,
    /// No answer to `ping`.
    is_mute: bool,
    /// How many logins were tried.
    logins: usize,
    /// Changes the accounts before an answer to the first key.
    each: Option<fn(&mut Client, &str)>,
}

fn reply(code: &str, data: &Value) -> Reply {
    let body = json!({"code": code, "msg": "HIDDEN text", "requestTime": 1, "data": data});
    Reply {
        status: 200,
        body: body.to_string(),
    }
}

fn exchange_ms() -> u64 {
    // Its clock is 10 s ahead of ours.
    hw_crypto::now_ns() / 1_000_000 + 10_000
}

fn position(category: &str, symbol: &str, side: &str, size: &str, time: u64) -> Value {
    let coin = match category {
        "USDC-FUTURES" => "USDC",
        "COIN-FUTURES" => "ACME",
        _ => "USDT",
    };
    json!({
        "category": category, "symbol": symbol, "marginCoin": coin, "holdMode": "hedge_mode",
        "posSide": side, "marginMode": "crossed", "positionBalance": "5", "available": size,
        "frozen": "0", "total": size, "leverage": "5", "avgPrice": "1", "markPrice": "1",
        "positionStatus": "normal", "unrealisedPnl": "0", "liquidationPrice": "0",
        "mmr": "0.004", "updatedTime": time.to_string(),
    })
}

fn coin(name: &str, balance: &str) -> Value {
    json!({
        "coin": name, "equity": balance, "usdValue": balance, "balance": balance,
        "balanceOriginal": balance, "loan": "0", "debt": "0", "available": balance,
        "locked": "0",
    })
}

fn funds(name: &str, balance: &str) -> Value {
    json!({"coin": name, "balance": balance, "available": balance, "frozen": "0"})
}

fn client(number: usize) -> Client {
    Client {
        info: json!({
            "userId": UIDS[number], "parentId": "", "ips": "203.0.113.7",
            "permType": "read-only", "permissions": ["uta_mgt", "uta_trade"],
            "traderType": "not_trader",
        }),
        settings: json!({
            "uid": UIDS[number], "accountMode": "unified", "accountLevel": "advanced",
            "holdMode": "hedge_mode",
        }),
        positions: vec![
            position("USDT-FUTURES", "ACMEUSDT", "long", "5", 1),
            position("USDC-FUTURES", "ACMEPERP", "short", "7", 1),
            position("COIN-FUTURES", "ACMEUSD_CM", "long", "300", 1),
        ],
        coins: vec![coin("USDT", "100"), coin("ACME", "3")],
        equity: None,
        funding: vec![funds("ETH", "2")],
        loans: Vec::new(),
    }
}

/// The invented key and passphrase with the signature of `text`.
fn signed(number: usize, text: &str) -> [String; 3] {
    let folder = Folder::new();
    let source = KeySource::File(folder.key(number, true));
    let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
    let passphrase = credentials.passphrase().unwrap().expose();
    let signature = credentials.signer().sign(text).to_base64();
    [credentials.key().expose(), passphrase, &signature].map(str::to_string)
}

/// Whether Bitget would accept the request, computed from its own documentation.
fn is_signed(asked: &Asked, number: usize) -> bool {
    let time = asked.header("access-timestamp");
    let mark = if asked.query.is_empty() { "" } else { "?" };
    let text = format!("{time}GET{}{mark}{}", asked.path, asked.query);
    let names = ["access-key", "access-passphrase", "access-sign"];
    names.map(|name| asked.header(name).to_string()) == signed(number, &text)
}

fn value_of<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .filter_map(|part| part.split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

impl Bitget {
    fn answer(&mut self, asked: &Asked) -> Reply {
        // ASSUMED: nothing else than this header tells a demo request from a real one.
        let header = asked.header("paptrading");
        if asked.method != "GET" || (header == "1") != self.is_demo {
            self.faults.push(format!("{} {header}", asked.method));
        }
        let text = format!("{}?{}", asked.path, asked.query);
        if asked.path == "/api/v3/market/time" {
            return reply("00000", &json!({"serverTime": exchange_ms().to_string()}));
        }
        if asked.path == INSTRUMENTS.path {
            return instruments(value_of(&asked.query, "category").unwrap_or_default());
        }
        self.signatures
            .push(asked.header("access-sign").to_string());
        let time: u64 = asked.header("access-timestamp").parse().unwrap_or(0);
        if time.abs_diff(exchange_ms()) > 5_000 {
            return reply("40008", &Value::Null);
        }
        if asked.header("content-type") != "application/json" || asked.header("locale") != "en-US" {
            self.faults.push("headers".to_string());
        }
        let Some(number) = (0..self.clients.len()).find(|n| is_signed(asked, *n)) else {
            return reply("40009", &Value::Null);
        };
        self.asked.push((number, text.clone()));
        if let Some(each) = self.each.filter(|_| number == 0) {
            each(&mut self.clients[0], &text);
        }
        let instead = self.instead.as_ref();
        if let Some((.., reply)) = instead.filter(|(p, n, _)| text.starts_with(p) && *n == number) {
            return reply.clone();
        }
        reply("00000", &self.data(number, &asked.path, &asked.query))
    }

    fn data(&self, number: usize, path: &str, query: &str) -> Value {
        let client = &self.clients[number];
        match path {
            path if path == INFO.path => client.info.clone(),
            path if path == SETTINGS.path => client.settings.clone(),
            // ASSUMED: asked for one symbol, the list has only its rows, and none when it is closed.
            path if path == POSITIONS.path => {
                let is_asked = |row: &&Value| {
                    row["category"].as_str() == value_of(query, "category")
                        && value_of(query, "symbol").is_none_or(|symbol| row["symbol"] == symbol)
                };
                let rows: Vec<&Value> = client.positions.iter().filter(is_asked).collect();
                json!({"list": rows})
            }
            // ASSUMED: asked for one coin, the list has only that coin, and none when it is gone.
            path if path == FUNDING.path => {
                let is_asked =
                    |row: &&Value| value_of(query, "coin").is_none_or(|coin| row["coin"] == coin);
                let rows: Vec<&Value> = client.funding.iter().filter(is_asked).collect();
                json!(rows)
            }
            // ASSUMED: the list of loans names every coin that owes something, in this shape.
            path if path == LOANS.path => {
                let debt = |coin: &&str| json!({"coin": coin, "debt": "1"});
                json!({"debtCoinList": client.loans.iter().map(debt).collect::<Vec<_>>()})
            }
            path => {
                assert_eq!(path, ASSETS.path);
                let sum: f64 = client
                    .coins
                    .iter()
                    .filter_map(|coin| coin["usdValue"].as_str()?.parse::<f64>().ok())
                    .sum();
                let equity = client
                    .equity
                    .map_or_else(|| sum.to_string(), str::to_string);
                json!({
                    "accountEquity": equity, "effEquity": equity, "unrealisedPnl": "0",
                    "imr": "0", "mmr": "0", "assets": client.coins,
                })
            }
        }
    }
}

impl Bitget {
    /// A text that has come on the stream.
    fn hear(&mut self, connection: usize, text: &str) -> Vec<String> {
        if text == "ping" {
            let pong = (!self.is_mute).then(|| "pong".to_string());
            return pong.into_iter().collect();
        }
        let command: Value = serde_json::from_str(text).unwrap();
        if command["op"] == "login" {
            return self.log_in(connection, &command["args"][0]);
        }
        // ASSUMED: every subscription is accepted by an answer of its own that repeats it.
        assert_eq!(command["op"], "subscribe");
        let args = command["args"].as_array().unwrap();
        let (_, topics) = self.streams.get_mut(&connection).unwrap();
        *topics = args
            .iter()
            .map(|arg| {
                assert_eq!(arg["instType"], "UTA");
                arg["topic"].as_str().unwrap().to_string()
            })
            .collect();
        args.iter()
            .map(|arg| json!({"event": "subscribe", "arg": arg}).to_string())
            .collect()
    }

    fn log_in(&mut self, connection: usize, first: &Value) -> Vec<String> {
        self.logins += 1;
        let of = |name: &str| first[name].as_str().unwrap().to_string();
        self.signatures.push(of("sign"));
        // In milliseconds.
        let time: u64 = of("timestamp").parse().unwrap();
        if time.abs_diff(exchange_ms()) > 5_000 {
            self.faults.push(format!("login time {time}"));
        }
        let text = format!("{time}GET/user/verify");
        let sent = ["apiKey", "passphrase", "sign"].map(of);
        let number = (0..self.clients.len()).find(|number| sent == signed(*number, &text));
        // ASSUMED: a refused login is an `error` event with the code, as a text or a number.
        let refusal = self.stream_code.or(number.is_none().then_some("30015"));
        if let Some(code) = refusal {
            return vec![json!({"event": "error", "code": code, "msg": "HIDDEN"}).to_string()];
        }
        self.streams
            .insert(connection, (number.unwrap(), Vec::new()));
        vec![json!({"event": "login", "code": "0", "msg": ""}).to_string()]
    }
}

fn instruments(category: &str) -> Reply {
    let symbols: &[&str] = match category {
        "USDT-FUTURES" => &["ACMEUSDT", "BETAUSDT", "\u{5e01}USDT"],
        "USDC-FUTURES" => &["ACMEPERP"],
        _ => &["ACMEUSD_CM"],
    };
    let rows: Vec<Value> = symbols
        .iter()
        .map(|symbol| json!({"symbol": symbol, "pricePrecision": "2"}))
        .collect();
    reply("00000", &json!(rows))
}

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static COUNT: Mutex<u32> = Mutex::new(0);
        let mut count = COUNT.lock().unwrap_or_else(PoisonError::into_inner);
        *count += 1;
        let name = format!("hw-bitget-priv-{}-{count}", std::process::id());
        let path = std::env::temp_dir().join(name);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        let mut options = fs::OpenOptions::new();
        let options = options.write(true).create(true).truncate(true).mode(0o600);
        let mut file = options.open(&path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
        path
    }

    /// The words are easy to find in any output.
    fn key(&self, number: usize, is_right: bool) -> PathBuf {
        let secret = if is_right {
            "HIDDEN-SECRET"
        } else {
            "HIDDEN-WRONG"
        };
        let text = format!(
            "key = \"HIDDEN-KEY-{number}\"\nsecret = \"{secret}-{number}\"\n\
             passphrase = \"HIDDEN-PASS-{number}\"\n"
        );
        self.write(&format!("key{number}.toml"), &text)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

/// The program with two logins.
struct World {
    pace: &'static Pace,
    /// The first account shows only balances.
    is_limited: bool,
    bitget: Arc<Mutex<Bitget>>,
    stream: FakeStream,
    hubs: [Hub; 2],
    folder: Folder,
    server: FakeExchange,
    program: Option<JoinHandle<Result<()>>>,
}

impl World {
    async fn new() -> Self {
        static LOGGER: Once = Once::new();
        LOGGER.call_once(|| {
            log::set_logger(&LOG).unwrap();
            log::set_max_level(log::LevelFilter::Trace);
        });
        let bitget = Arc::new(Mutex::new(Bitget {
            clients: vec![client(0), client(1)],
            instead: None,
            is_demo: false,
            asked: Vec::new(),
            signatures: Vec::new(),
            faults: Vec::new(),
            streams: BTreeMap::new(),
            stream_code: None,
            is_mute: false,
            logins: 0,
            each: None,
        }));
        let state = Arc::clone(&bitget);
        let answer = move |asked: &Asked| state.lock().unwrap().answer(asked);
        let state = Arc::clone(&bitget);
        let hear = move |connection, text: &str| state.lock().unwrap().hear(connection, text);
        Self {
            stream: FakeStream::start(hear).await.unwrap(),
            pace: &FAST,
            is_limited: false,
            bitget,
            hubs: [231, 232].map(|source| Hub::new(source).unwrap()),
            folder: Folder::new(),
            server: FakeExchange::start(answer).await.unwrap(),
            program: None,
        }
    }

    /// Start the program. `keys` says which logins have the right secret.
    async fn start(&mut self, network: &str, keys: [bool; 2]) {
        self.stop().await;
        let account = |number: usize| {
            let (uid, owner) = (UIDS[number], number + 1);
            format!("[[account]]\ncode = \"{uid}\"\nowner = \"C{owner}\"\naccount = \"BG_1\"\n")
        };
        let scope = if self.is_limited {
            "scope = \"limits\"\n"
        } else {
            ""
        };
        let accounts = [&account(0), scope, &account(1)].concat();
        let accounts = self.folder.write("accounts.toml", &accounts);
        let accounts = accounts.display();
        let mut text = format!("network = \"{network}\"\naccounts = \"{accounts}\"\n");
        for (number, (is_right, hub)) in keys.into_iter().zip(&self.hubs).enumerate() {
            let key = self.folder.key(number, is_right);
            text.push_str(&format!(
                "[[login]]\nname = \"a{number}\"\nregion = \"global\"\nkey_file = \"{}\"\n\
                 shm_path = \"{}\"\nsource_id = {}\n",
                key.display(),
                hub.path().display(),
                231 + number
            ));
        }
        let config = self.folder.write("bitget.toml", &text);
        let settings = Settings::load(&config, &EXCHANGE).unwrap();
        let directory = Directory::load(&settings.accounts, &EXCHANGE).unwrap();
        let shared = Shared::new(settings, directory).unwrap();
        let shared = self.shared_at(shared);
        self.program = Some(tokio::spawn(run(sessions(shared, self.pace).unwrap())));
    }

    fn shared_at(&self, shared: Shared) -> Shared {
        shared
            .at(self.server.host(), self.stream.address())
            .unwrap()
    }

    /// It has given back its rings afterwards.
    async fn stop(&mut self) {
        if let Some(program) = self.program.take() {
            program.abort();
            assert!(program.await.unwrap_err().is_cancelled());
        }
    }

    fn change(&self, change: impl FnOnce(&mut Bitget)) {
        change(&mut self.bitget.lock().unwrap());
    }

    fn see(&mut self, number: usize, item: &str) -> Option<Seen> {
        let key = match item {
            "CASH_TOTAL_UTA_USD" => KEY_CASH_EQUITY,
            _ if item.starts_with("CASH") => KEY_CASH_CURRENT,
            _ => KEY_POS_CURRENT,
        };
        self.hubs[number].drain();
        let path = format!("PRIV.C{}.BG_1.{item}", number + 1);
        self.hubs[number].see(&path, key)
    }

    /// Wait until the hub sees this. Waits long, because the computer can be busy.
    async fn wait(&mut self, number: usize, item: &str, expected: Option<Seen>) {
        for _ in 0..1_500 {
            if self.see(number, item) == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let seen = self.see(number, item);
        panic!("{item} is {seen:?} and not {expected:?}");
    }

    async fn wait_complete(&mut self, number: usize, kinds: u64) {
        for _ in 0..1_500 {
            self.hubs[number].drain();
            if self.hubs[number].complete() == Some(kinds) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("not loaded: {:?}", self.hubs[number].complete());
    }

    async fn wait_loaded(&mut self, number: usize) {
        self.wait_complete(number, ALL_POSITIONS | CASH).await;
    }

    async fn wait_logged(&self, text: &str) {
        for _ in 0..1_500 {
            if logged(text) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("`{text}` is not in the log");
    }

    /// How often a login has asked for something that begins so.
    fn asked(&self, number: usize, start: &str) -> usize {
        let bitget = self.bitget.lock().unwrap();
        let of_login = bitget.asked.iter().filter(|(n, _)| *n == number);
        of_login.filter(|(_, text)| text.starts_with(start)).count()
    }

    async fn wait_asked(&self, number: usize, call: &Call, more: usize) {
        let before = self.asked(number, call.path);
        for _ in 0..1_500 {
            if self.asked(number, call.path) >= before + more {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{} is not asked for any more", call.path);
    }

    /// The newest connection of a login that has subscribed.
    fn connection(&self, number: usize) -> Option<usize> {
        let bitget = self.bitget.lock().unwrap();
        let mut newest = bitget.streams.iter().rev();
        let is_ready = |(of, topics): &(usize, Vec<String>)| *of == number && !topics.is_empty();
        newest
            .find(|(_, stream)| is_ready(stream))
            .map(|(connection, _)| *connection)
    }

    /// Wait for a connection after `last`.
    async fn wait_connected(&self, number: usize, last: Option<usize>) -> usize {
        for _ in 0..1_500 {
            if let Some(connection) = self.connection(number).filter(|new| Some(*new) > last) {
                return connection;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no new connection after {last:?}");
    }

    fn send(&self, connection: usize, topic: &str, time: u64, data: &Value) {
        let message = json!({
            "action": "snapshot", "arg": {"instType": "UTA", "topic": topic}, "ts": time,
            "data": data,
        });
        self.stream.send(connection, &message.to_string());
    }

    /// No key, signature, account number or text of the exchange may be in the log, and every
    /// request was as the exchange wants it.
    fn check(&self) {
        assert!(!logged("HIDDEN"));
        assert!(UIDS.iter().all(|uid| !logged(uid)));
        let bitget = self.bitget.lock().unwrap();
        assert!(bitget.faults.is_empty(), "{:?}", bitget.faults);
        assert!(!bitget.signatures.is_empty());
        assert!(bitget
            .signatures
            .iter()
            .all(|s| s.len() == 44 && !logged(s)));
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if let Some(program) = &self.program {
            program.abort();
        }
    }
}

fn live(size: i64) -> Option<Seen> {
    Some(Seen::Live(size * UNIT))
}

fn stale(size: i64) -> Option<Seen> {
    Some(Seen::Stale(Some(size * UNIT)))
}

const CLOSED: Option<Seen> = Some(Seen::Closed);

async fn started() -> World {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world
}

#[tokio::test(flavor = "multi_thread")]
async fn two_accounts_are_loaded_and_closed_only_with_proof() {
    let mut world = started().await;
    for number in [0, 1] {
        for (item, seen) in [
            ("POS_ACMEUSDT_L", live(5)),
            ("POS_ACMEPERP_S", live(-7)),
            ("CASH_UTA_USDT", live(100)),
            ("CASH_UTA_ACME", live(3)),
            ("CASH_FUND_ETH", live(2)),
            ("CASH_TOTAL_UTA_USD", live(103)),
        ] {
            assert_eq!(world.see(number, item), seen, "{item}");
        }
        // The unit of its size is not known, so its path is there and no value.
        assert_eq!(world.see(number, "POS_ACMEUSD_CM_L"), None);
        let path = format!("PRIV.C{}.BG_1.POS_ACMEUSD_CM_L", number + 1);
        assert!(world.hubs[number].holdings().any(|other| other == path));
    }
    world.change(|bitget| {
        let client = &mut bitget.clients[0];
        client.positions[0] = position("USDT-FUTURES", "BETAUSDT", "short", "1", 2);
        client.positions.pop();
        client.coins.pop();
        client.funding.clear();
    });
    world.wait(0, "POS_BETAUSDT_S", live(-1)).await;
    for gone in ["POS_ACMEUSDT_L", "CASH_UTA_ACME", "CASH_FUND_ETH"] {
        world.wait(0, gone, CLOSED).await;
        assert_ne!(world.see(1, gone), CLOSED);
    }
    assert!(
        world.asked(
            0,
            "/api/v3/position/current-position?category=USDT-FUTURES&symbol=ACMEUSDT"
        ) > 0
    );
    assert!(world.asked(0, "/api/v3/account/funding-assets?coin=ETH") > 0);
    // Nothing was owed, so the list of loans was not needed.
    assert_eq!(world.asked(0, LOANS.path), 0);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_coin_that_may_owe_something_stays_until_the_loans_lack_it() {
    let mut world = World::new().await;
    world.change(|bitget| {
        let client = &mut bitget.clients[0];
        client.coins[1]["loan"] = json!("100");
        client.coins[1]["balance"] = json!("-97");
        client.loans = vec!["ACME"];
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bitget| {
        bitget.clients[0].coins.pop();
    });
    world.wait(0, "CASH_UTA_ACME", stale(3)).await;
    world.wait_asked(0, &LOANS, 2).await;
    assert_eq!(world.see(0, "CASH_UTA_ACME"), stale(3));
    world.change(|bitget| bitget.clients[0].loans.clear());
    world.wait(0, "CASH_UTA_ACME", CLOSED).await;
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn coins_that_do_not_add_up_close_nothing() {
    let mut world = started().await;
    world.change(|bitget| {
        let client = &mut bitget.clients[0];
        client.equity = Some("103");
        client.coins.pop();
    });
    world.wait(0, "CASH_UTA_ACME", stale(3)).await;
    world.wait_asked(0, &ASSETS, 3).await;
    assert_eq!(world.see(0, "CASH_UTA_ACME"), stale(3));
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_that_cannot_be_asked_for_is_closed_after_two_loads() {
    let mut world = World::new().await;
    world.change(|bitget| {
        bitget.clients[0].positions[0] = position("USDT-FUTURES", "\u{5e01}USDT", "long", "4", 1);
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait(0, "POS_U5E01USDT_L", live(4)).await;
    world.change(|bitget| {
        bitget.clients[0].positions.remove(0);
    });
    world.wait(0, "POS_U5E01USDT_L", CLOSED).await;
    assert_eq!(
        world.asked(
            0,
            "/api/v3/position/current-position?category=USDT-FUTURES&symbol"
        ),
        0
    );
    world.check();
}

/// The list lacks a position that the exchange still has when it is asked for it alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_position_that_the_exchange_still_has_is_not_closed() {
    let mut world = started().await;
    let empty = reply("00000", &json!({"list": []}));
    world.change(|bitget| {
        let list = "/api/v3/position/current-position?category=USDT-FUTURES";
        bitget.instead = Some((list, 0, empty));
    });
    // The request for one symbol gets the same answer, so it is proof of the close.
    world.wait(0, "POS_ACMEUSDT_L", CLOSED).await;
    let failed = reply("45001", &Value::Null);
    world.change(|bitget| bitget.instead = None);
    world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
    world.change(|bitget| {
        bitget.instead = Some((
            "/api/v3/position/current-position?category=USDT-FUTURES&symbol",
            0,
            failed,
        ));
        bitget.clients[0].positions.remove(0);
    });
    world.wait(0, "POS_ACMEUSDT_L", stale(5)).await;
    world.wait_asked(0, &POSITIONS, 9).await;
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), stale(5));
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_category_closes_nothing_and_is_not_complete() {
    let mut world = World::new().await;
    let unsupported = reply("40017", &Value::Null);
    world.change(|bitget| {
        let list = "/api/v3/position/current-position?category=COIN-FUTURES";
        bitget.instead = Some((list, 0, unsupported));
    });
    world.start("mainnet", [true, true]).await;
    world.wait_complete(0, CASH).await;
    world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
    assert_eq!(world.see(0, "POS_ACMEUSD_CM_L"), None);
    world.check();
}

/// Errors, and answers that are not what they should be, never become zeros. When they last,
/// everything of the part is stale.
#[tokio::test(flavor = "multi_thread")]
async fn answers_that_are_wrong_make_stale_and_never_close() {
    let mut world = started().await;
    for bad in [
        reply("00000", &Value::Null),
        reply("00000", &json!({"assets": null})),
        Reply {
            status: 200,
            body: "<html>HIDDEN</html>".to_string(),
        },
        reply("45001", &json!({"accountEquity": "0", "assets": []})),
        // Refused for this key: not asked for again soon.
        reply("40014", &json!([])),
    ] {
        world.change(|bitget| bitget.instead = Some((ASSETS.path, 0, bad)));
        world.wait_asked(0, &ASSETS, 1).await;
        assert_ne!(world.see(0, "CASH_UTA_USDT"), CLOSED);
        assert_ne!(world.see(0, "CASH_TOTAL_UTA_USD"), live(0));
    }
    world.wait(0, "CASH_UTA_USDT", stale(100)).await;
    assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), stale(103));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = world.asked(0, ASSETS.path);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.asked(0, ASSETS.path), asked);
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), live(5));
    assert_eq!(world.see(1, "CASH_UTA_USDT"), live(100));
    world.change(|bitget| bitget.instead = None);
    // A refused permission is asked for again after 10 minutes only, so the program restarts.
    world.start("mainnet", [true, true]).await;
    world.wait(0, "CASH_UTA_USDT", live(100)).await;
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_key_or_an_unknown_account_does_not_disturb_the_other_login() {
    let mut world = World::new().await;
    world.start("mainnet", [false, true]).await;
    world.wait_loaded(1).await;
    world.wait_logged("account or address, code 40009").await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);

    world.change(|bitget| {
        bitget.clients[0].info["userId"] = json!(UIDS[2]);
        bitget.clients[0].settings["uid"] = json!(UIDS[2]);
    });
    world.start("mainnet", [true, true]).await;
    world
        .wait_logged("the accounts file lacks the account of this key")
        .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_or_account_that_is_not_allowed_publishes_nothing() {
    let mut world = World::new().await;
    world.change(|bitget| {
        bitget.clients[0].info["permType"] = json!("read-and-write");
        bitget.clients[1].settings["accountMode"] = json!("hybrid");
    });
    world.start("mainnet", [true, true]).await;
    world
        .wait_logged("stopped: the key must be read-only")
        .await;
    world.wait_logged("stopped: only unified accounts").await;
    for hub in &mut world.hubs {
        hub.drain();
        assert_eq!(hub.holdings().count(), 0);
    }
    assert_eq!(world.asked(0, SETTINGS.path), 0);
    for number in [0, 1] {
        assert_eq!(world.asked(number, ASSETS.path), 0);
        assert_eq!(world.asked(number, POSITIONS.path), 0);
    }
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_gets_more_rights_is_not_used_any_more() {
    let mut world = started().await;
    world.change(|bitget| {
        bitget.clients[0].info["permissions"] = json!(["uta_mgt", "uta_trade", "withdraw"]);
    });
    world.wait(0, "POS_ACMEUSDT_L", stale(5)).await;
    assert_eq!(world.see(0, "CASH_FUND_ETH"), stale(2));
    assert_eq!(world.see(1, "POS_ACMEUSDT_L"), live(5));
    assert_eq!(world.hubs[0].complete(), None);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_that_is_being_moved_is_stale_and_not_empty() {
    let mut world = started().await;
    world.change(|bitget| bitget.clients[0].settings["accountMode"] = json!("switching"));
    world.wait(0, "POS_ACMEUSDT_L", stale(5)).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), stale(100));
    world.change(|bitget| bitget.clients[0].settings["accountMode"] = json!("unified"));
    world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
    world.wait_loaded(0).await;
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn too_many_requests_stop_all_logins() {
    let world = started().await;
    let limit = reply("30006", &Value::Null);
    world.change(|bitget| bitget.instead = Some((ASSETS.path, 0, limit)));
    world.wait_logged("too many requests, code 30006").await;
    // What was on its way arrives.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = world.bitget.lock().unwrap().asked.len();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.bitget.lock().unwrap().asked.len(), before);
    world.check();
}

/// Nothing open and nothing held: connected and live for longer than every age limit.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_account_stays_live() {
    let mut world = World::new().await;
    world.change(|bitget| {
        let client = &mut bitget.clients[0];
        client.positions.clear();
        client.coins.clear();
        client.funding.clear();
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_connected(0, None).await;
    world.wait_connected(1, None).await;
    assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), live(0));
    for _ in 0..32 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), live(0));
    }
    assert_eq!(world.hubs[0].complete(), Some(ALL_POSITIONS | CASH));
    // No message at all but `pong`, and no reason to connect again.
    assert_eq!(world.stream.count(), 2);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_for_limits_shows_no_positions() {
    let mut world = World::new().await;
    world.is_limited = true;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(1).await;
    world.wait(0, "CASH_UTA_USDT", live(100)).await;
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), None);
    assert_eq!(world.asked(0, POSITIONS.path), 0);
    let limited = world.wait_connected(0, None).await;
    assert_eq!(
        world.bitget.lock().unwrap().streams[&limited].1,
        ["account"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_either_side_loses_nothing() {
    let mut world = started().await;
    world.hubs[0].restart().unwrap();
    world.wait(0, "POS_ACMEUSDT_L", live(5)).await;

    world.stop().await;
    world.change(|bitget| {
        bitget.clients[0].positions.remove(0);
    });
    world.hubs[0].restart().unwrap();
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Not mentioned, so `hw-core` closes what it has from before.
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), None);
    assert_eq!(world.see(0, "POS_ACMEPERP_S"), live(-7));
}

/// Every request of a demo login has the header, and none of a login for real money: the
/// invented exchange notes each one that is wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_demo_key_needs_no_address_and_says_in_every_request_what_it_is() {
    let mut world = World::new().await;
    world.change(|bitget| {
        bitget.is_demo = true;
        bitget.clients[0].info["ips"] = json!("");
    });
    world.start("demo", [true, true]).await;
    world.wait_loaded(0).await;
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_for_real_money_must_be_bound_to_an_address() {
    let mut world = World::new().await;
    world.change(|bitget| bitget.clients[0].info["ips"] = json!(""));
    world.start("mainnet", [true, true]).await;
    world.wait_logged("bind it to ours").await;
    world.wait_loaded(1).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), None);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_program_on_the_same_ring_ends() {
    let mut world = started().await;
    let first = world.program.take().unwrap();
    world.start("mainnet", [true, true]).await;
    let ended = world.program.take().unwrap().await.unwrap();
    let problem = ended.unwrap_err().to_string();
    assert!(problem.contains("already writes to its ring"), "{problem}");
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), live(5));
    world.program = Some(first);
}

#[test]
fn the_examples_can_be_read() {
    let deploy = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
    let settings = Settings::load(
        &deploy.join("hw-adapter-bitget-priv.example.toml"),
        &EXCHANGE,
    );
    assert_eq!(settings.unwrap().logins.len(), 1);
    let accounts = deploy.join("hw-adapter-bitget-priv.accounts.example.toml");
    Directory::load(&accounts, &EXCHANGE).unwrap();
    // A copy, because git does not keep who may read a file.
    let key = fs::read_to_string(deploy.join("hw-adapter-bitget-priv.key.example.toml")).unwrap();
    let folder = Folder::new();
    let source = KeySource::File(folder.write("key.toml", &key));
    Credentials::load(&source, &EXCHANGE).unwrap();
}

// ASSUMED: `updatedTime` means the same in the lists and in the stream, so that the two
// can be put in order. A turn of a one-way position does not end later than it opens.
fn streamed(symbol: &str, side: &str, size: &str, time: u64) -> Value {
    let status = if size == "0" { "ended" } else { "opening" };
    json!({
        "symbol": symbol, "marginCoin": "USDT", "marginMode": "crossed",
        "holdMode": "hedge_mode", "posSide": side, "positionStatus": status, "size": size,
        "available": size, "frozen": "0", "avgPrice": "1", "leverage": "5", "marginSize": "5",
        "unrealisedPnl": "0", "liqPrice": "", "markPrice": "1", "updatedTime": time.to_string(),
    })
}

/// The loads keep the older time of the change. After three of them they are taken: loads
/// decide, a newer message still wins, and it all works again.
#[tokio::test(flavor = "multi_thread")]
async fn loads_that_stay_older_than_a_message_decide() {
    let mut world = started().await;
    let mut connection = world.wait_connected(0, None).await;
    for (size, time) in [(6, 10), (7, 20), (8, 30)] {
        let change = json!([streamed("ACMEUSDT", "long", &size.to_string(), time)]);
        world.send(connection, "position", exchange_ms(), &change);
        world.wait(0, "POS_ACMEUSDT_L", live(size)).await;
        // A message with one row says nothing about the others.
        assert_eq!(world.see(0, "POS_ACMEPERP_S"), live(-7));
        world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
        connection = world.wait_connected(0, Some(connection)).await;
    }
    // The next change of the loads counts at once, although its time is older too.
    world.change(|bitget| {
        bitget.clients[0].positions[0] = position("USDT-FUTURES", "ACMEUSDT", "long", "9", 1);
    });
    world.wait(0, "POS_ACMEUSDT_L", live(9)).await;
    assert_eq!(world.see(1, "POS_ACMEUSDT_L"), live(5));
    world.wait_logged("are older in the loads").await;
    world.check();
}

/// An end that the loads never confirm must not hide the position for ever.
#[tokio::test(flavor = "multi_thread")]
async fn an_end_that_the_loads_do_not_confirm_is_taken_back() {
    let mut world = started().await;
    let mut connection = world.wait_connected(0, None).await;
    for time in [10, 20] {
        let end = json!([streamed("ACMEUSDT", "long", "0", time)]);
        world.send(connection, "position", exchange_ms(), &end);
        world.wait(0, "POS_ACMEUSDT_L", CLOSED).await;
        world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
        connection = world.wait_connected(0, Some(connection)).await;
    }
    world.check();
}

/// A message that is too old to be used is no sign that the position is still there, and it
/// must not let a list that lacks it close it without proof.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_is_not_used_does_not_stand_in_for_a_proof() {
    let mut world = started().await;
    let connection = world.wait_connected(0, None).await;
    world.change(|bitget| {
        let one = "/api/v3/position/current-position?category=USDT-FUTURES&symbol";
        bitget.instead = Some((one, 0, reply("45001", &Value::Null)));
        bitget.clients[0].positions.remove(0);
    });
    let old = json!([streamed("ACMEUSDT", "long", "6", 0)]);
    let before = world.asked(0, POSITIONS.path);
    for _ in 0..3_000 {
        if world.asked(0, POSITIONS.path) >= before + 18 {
            break;
        }
        world.send(connection, "position", exchange_ms(), &old);
        assert_ne!(world.see(0, "POS_ACMEUSDT_L"), CLOSED);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    world.wait(0, "POS_ACMEUSDT_L", stale(5)).await;
    world.check();
}

fn account_message(balance: &str) -> Value {
    json!([{
        "totalEquity": balance, "effEquity": balance, "unrealisedPnL": "0", "imr": "0",
        "mmr": "0",
        "coin": [{"coin": "USDT", "equity": balance, "balance": balance,
                  "balanceOriginal": balance, "borrow": "0", "debts": "0", "available": balance,
                  "locked": "0", "usdValue": balance}],
    }])
}

/// The time of a message can be ahead of what we take for the time of a load. The loads still
/// decide, and only they bring the debts.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_from_the_future_does_not_freeze_coins_totals_or_debts() {
    let mut world = started().await;
    let connection = world.wait_connected(0, None).await;
    let message = account_message("150");
    world.send(connection, "account", exchange_ms() + 60_000, &message);
    world.wait(0, "CASH_UTA_USDT", live(150)).await;
    world.change(|bitget| {
        let coin = &mut bitget.clients[0].coins[0];
        coin["loan"] = json!("40");
        coin["balanceOriginal"] = json!("140");
    });
    let path = "PRIV.C1.BG_1.CASH_UTA_USDT";
    let owed = Some(Seen::Live(40 * UNIT));
    for _ in 0..1_500 {
        world.hubs[0].drain();
        if world.hubs[0].see(path, KEY_CASH_DEBT) == owed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(world.hubs[0].see(path, KEY_CASH_DEBT), owed);
    world.wait(0, "CASH_UTA_USDT", live(140)).await;
    world.wait(0, "CASH_TOTAL_UTA_USD", live(103)).await;
    // Balances never cost the stream.
    assert_eq!(world.connection(0), Some(connection));
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_about_the_account_brings_coins_and_totals() {
    let mut world = started().await;
    let first = world.wait_connected(0, None).await;
    // The lists fail for a moment, so only the message can bring this.
    world.change(|bitget| {
        bitget.instead = Some((ASSETS.path, 0, reply("45001", &Value::Null)));
    });
    let account = json!([{
        "totalEquity": "150", "effEquity": "150", "unrealisedPnL": "0", "imr": "0", "mmr": "0",
        "coin": [{"coin": "USDT", "equity": "150", "balance": "150", "balanceOriginal": "150",
                  "borrow": "0", "debts": "0", "available": "150", "locked": "0",
                  "usdValue": "150"}],
    }]);
    world.send(first, "account", exchange_ms(), &account);
    world.wait(0, "CASH_UTA_USDT", live(150)).await;
    assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), live(150));
    assert_eq!(world.see(0, "CASH_UTA_ACME"), live(3));
    world.check();
}

/// The same time of the change, but another size, again and again.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_differs_from_the_loads_is_given_up() {
    let mut world = started().await;
    let first = world.wait_connected(0, None).await;
    let wrong = json!([streamed("ACMEUSDT", "long", "4", 1)]);
    for _ in 0..1_500 {
        if world.connection(0) > Some(first) {
            break;
        }
        world.send(first, "position", exchange_ms(), &wrong);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    world.wait_connected(0, Some(first)).await;
    world.wait_logged("differ from the stream").await;
    world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_stream_the_loads_are_enough() {
    let mut world = World::new().await;
    world.change(|bitget| bitget.stream_code = Some("30015"));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.change(|bitget| {
        bitget.clients[0].positions[0] = position("USDT-FUTURES", "ACMEUSDT", "long", "6", 2);
    });
    world.wait(0, "POS_ACMEUSDT_L", live(6)).await;
    world.wait_logged("refuses the stream, code 30015").await;
    // A refused login is not repeated soon, and never with another unit of the time.
    world.wait_asked(0, &POSITIONS, 6).await;
    assert_eq!(world.bitget.lock().unwrap().logins, 2);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn values_stay_live_over_lost_and_bad_connections() {
    let mut world = started().await;
    let first = world.wait_connected(0, None).await;
    let other = world.wait_connected(1, None).await;
    let checks = world.asked(0, INFO.path);
    world.stream.cut(first);
    let second = world.wait_connected(0, Some(first)).await;
    // The key was checked again before.
    assert!(world.asked(0, INFO.path) > checks);
    let reset = json!({"event": "error", "code": "30033", "msg": "HIDDEN"});
    world.stream.send(second, &reset.to_string());
    let third = world.wait_connected(0, Some(second)).await;
    world.stream.send(third, "{\"data\": 5}");
    let fourth = world.wait_connected(0, Some(third)).await;
    world.send(fourth, "account", exchange_ms(), &json!([]));
    world.wait_connected(0, Some(fourth)).await;
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), live(5));
    assert_eq!(world.connection(1), Some(other));
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_without_pong_is_given_up() {
    let mut world = started().await;
    let first = world.wait_connected(0, None).await;
    world.change(|bitget| bitget.is_mute = true);
    world.wait_connected(0, Some(first)).await;
    assert_eq!(world.see(0, "POS_ACMEUSDT_L"), live(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn further_logins_use_loads_only() {
    const ONE: Pace = Pace { streams: 1, ..FAST };
    let mut world = World::new().await;
    world.pace = &ONE;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.wait_connected(0, None).await;
    world.wait_logged("[a1] loads only: at most 1 logins").await;
    world.wait_asked(1, &POSITIONS, 6).await;
    assert_eq!(world.connection(1), None);
    assert_eq!(world.stream.count(), 1);
}

/// Money moves all the time between two loads. That is no sign of a lost message.
#[tokio::test(flavor = "multi_thread")]
async fn balances_that_move_do_not_restart_the_stream() {
    let world = started().await;
    let connection = world.wait_connected(0, None).await;
    world.change(|bitget| {
        bitget.each = Some(|client, asked| {
            if asked.starts_with(ASSETS.path) {
                let coin = &mut client.coins[0];
                let next = coin["balance"].as_str().unwrap().parse::<u64>().unwrap() + 1;
                for name in [
                    "balance",
                    "balanceOriginal",
                    "equity",
                    "available",
                    "usdValue",
                ] {
                    coin[name] = json!(next.to_string());
                }
            }
        });
    });
    world.wait_asked(0, &ASSETS, 6).await;
    assert_eq!(world.connection(0), Some(connection));
    world.check();
}

/// Positions that come and go without any message are lost messages too.
#[tokio::test(flavor = "multi_thread")]
async fn openings_and_closings_without_a_message_restart_the_stream() {
    let world = started().await;
    let connection = world.wait_connected(0, None).await;
    world.change(|bitget| {
        bitget.each = Some(|client, asked| {
            let list = "/api/v3/position/current-position?category=USDT-FUTURES";
            if asked == list {
                if client
                    .positions
                    .iter()
                    .any(|row| row["symbol"] == "BETAUSDT")
                {
                    client.positions.retain(|row| row["symbol"] != "BETAUSDT");
                } else {
                    client
                        .positions
                        .push(position("USDT-FUTURES", "BETAUSDT", "long", "1", 2));
                }
            }
        });
    });
    world.wait_connected(0, Some(connection)).await;
    world.wait_logged("had no message").await;
    world.check();
}

/// The list fails after a good load, for longer than the age limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_that_fails_for_long_makes_stale_closes_nothing_and_recovers() {
    let mut world = started().await;
    world.change(|bitget| {
        let list = "/api/v3/position/current-position?category=USDT-FUTURES";
        bitget.instead = Some((list, 0, reply("45001", &Value::Null)));
    });
    for _ in 0..1_500 {
        let seen = world.see(0, "POS_ACMEUSDT_L");
        if seen == stale(5) {
            break;
        }
        assert_eq!(seen, live(5));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    world.wait(0, "POS_ACMEUSDT_L", stale(5)).await;
    assert_eq!(world.see(0, "POS_ACMEPERP_S"), live(-7));
    world.change(|bitget| bitget.instead = None);
    world.wait(0, "POS_ACMEUSDT_L", live(5)).await;
    world.check();
}

/// Nothing hurries a request that the exchange has refused: not a message, not a new stream and
/// not the end of one.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_permission_is_not_hurried() {
    let world = started().await;
    let first = world.wait_connected(0, None).await;
    world.change(|bitget| bitget.instead = Some((ASSETS.path, 0, reply("40014", &json!([])))));
    world.wait_asked(0, &ASSETS, 1).await;
    // What was on its way arrives.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = world.asked(0, ASSETS.path);
    world.send(first, "account", exchange_ms(), &account_message("100"));
    tokio::time::sleep(Duration::from_millis(500)).await;
    world.stream.cut(first);
    world.wait_connected(0, Some(first)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.asked(0, ASSETS.path), asked);
    world.check();
}

/// After the pause the request is made again, and no sooner.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_permission_is_asked_again_after_the_pause() {
    const SHORT: Pace = Pace {
        refused: Duration::from_secs(3),
        ..FAST
    };
    let mut world = World::new().await;
    world.pace = &SHORT;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bitget| bitget.instead = Some((ASSETS.path, 0, reply("40014", &json!([])))));
    world.wait_asked(0, &ASSETS, 1).await;
    let refused = std::time::Instant::now();
    world.change(|bitget| bitget.instead = None);
    world.wait_asked(0, &ASSETS, 1).await;
    assert!(refused.elapsed() >= Duration::from_millis(2_500));
    world.wait(0, "CASH_UTA_USDT", live(100)).await;
    world.check();
}

/// Each connection that is lost soon makes the next one wait longer.
#[tokio::test(flavor = "multi_thread")]
async fn lost_streams_are_started_again_ever_later() {
    const SLOW: Pace = Pace {
        stream_retry: [
            Duration::from_millis(400),
            Duration::from_secs(30),
            Duration::from_secs(600),
        ],
        streams: 1,
        ..FAST
    };
    let mut world = World::new().await;
    world.pace = &SLOW;
    world.start("mainnet", [true, true]).await;
    let mut connection = world.wait_connected(0, None).await;
    // At least half of 400 ms, then of twice as much each time.
    for least in [200, 400, 800, 1_600] {
        let lost = std::time::Instant::now();
        world.stream.cut(connection);
        connection = world.wait_connected(0, Some(connection)).await;
        assert!(lost.elapsed() >= Duration::from_millis(least), "{least}");
    }
    world.check();
}

/// The stream repeats positions every few seconds. A repeat says nothing new, so the loads that
/// are behind it still add up.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_message_does_not_keep_the_loads_out() {
    let mut world = started().await;
    let connection = world.wait_connected(0, None).await;
    let change = json!([streamed("ACMEUSDT", "long", "6", 10)]);
    world.send(connection, "position", exchange_ms(), &change);
    world.wait(0, "POS_ACMEUSDT_L", live(6)).await;
    for tick in 0..1_500 {
        if world.see(0, "POS_ACMEUSDT_L") == live(5) {
            return world.check();
        }
        if tick % 10 == 0 {
            let newest = world.connection(0).unwrap();
            world.send(newest, "position", exchange_ms(), &change);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the loads never decide");
}

/// The time of a message about the account is the time of sending, so every repeat looks new.
#[tokio::test(flavor = "multi_thread")]
async fn repeated_account_messages_do_not_keep_the_loads_out() {
    let mut world = started().await;
    let connection = world.wait_connected(0, None).await;
    let message = account_message("150");
    world.send(connection, "account", exchange_ms() + 60_000, &message);
    world.wait(0, "CASH_UTA_USDT", live(150)).await;
    for tick in 0..1_500 {
        if world.see(0, "CASH_UTA_USDT") == live(100) {
            return world.check();
        }
        if tick % 10 == 0 {
            world.send(connection, "account", exchange_ms() + 60_000, &message);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the loads never decide");
}

const USDT_LIST: &str = "/api/v3/position/current-position?category=USDT-FUTURES";

/// A position that opens or closes before every answer with the list.
fn toggle(client: &mut Client, asked: &str) {
    if asked != USDT_LIST {
        return;
    }
    if client
        .positions
        .iter()
        .any(|row| row["symbol"] == "BETAUSDT")
    {
        client.positions.retain(|row| row["symbol"] != "BETAUSDT");
    } else {
        let now = exchange_ms();
        let opened = position("USDT-FUTURES", "BETAUSDT", "long", "1", now);
        client.positions.push(opened);
    }
}

/// On a busy account a list often shows a change before its message has come.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_follows_the_load_is_not_lost() {
    let world = started().await;
    let connection = world.wait_connected(0, None).await;
    // The loads after the subscription are over.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let count = |world: &World| world.asked(0, USDT_LIST);
    let mut seen = count(&world);
    world.change(|bitget| bitget.each = Some(toggle));
    for _ in 0..8 {
        while count(&world) == seen {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        seen = count(&world);
        let is_open = {
            let bitget = world.bitget.lock().unwrap();
            let positions = &bitget.clients[0].positions;
            positions.iter().any(|row| row["symbol"] == "BETAUSDT")
        };
        // The answer is processed first.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let size = if is_open { "1" } else { "0" };
        let message = json!([streamed("BETAUSDT", "long", size, exchange_ms())]);
        world.send(connection, "position", exchange_ms(), &message);
    }
    assert_eq!(world.connection(0), Some(connection));
    world.check();
}

/// A new start of the loads asks a refused request once more. Without that the part would never
/// be loaded, and the load of the account would not end.
async fn refused_then_started_again(
    pace: &'static Pace,
    start_again: fn(&mut Bitget),
    back: fn(&mut Bitget),
) {
    let mut world = World::new().await;
    world.pace = pace;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bitget| bitget.instead = Some((ASSETS.path, 0, reply("40014", &json!([])))));
    world.wait_asked(0, &ASSETS, 1).await;
    // What was on its way arrives.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = world.asked(0, ASSETS.path);
    world.change(start_again);
    // Longer than a key is trusted without a check.
    tokio::time::sleep(pace.longest_trust.min(Duration::from_secs(3)) + Duration::from_secs(1))
        .await;
    let checks = world.asked(0, SETTINGS.path);
    world.change(back);
    // Still refused: asked once, then the load ends without this part being whole.
    world.wait_asked(0, &SETTINGS, 2).await;
    assert!(world.asked(0, SETTINGS.path) > checks);
    world.wait_complete(0, ALL_POSITIONS).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), stale(100));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.asked(0, ASSETS.path), asked + 1);
    world.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_the_mode_asks_a_refused_request_once_more() {
    refused_then_started_again(
        &FAST,
        |bitget| bitget.clients[0].settings["accountLevel"] = json!("basic"),
        |_| {},
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_account_asks_a_refused_request_once_more() {
    refused_then_started_again(
        &FAST,
        |bitget| bitget.clients[0].settings["accountMode"] = json!("switching"),
        |bitget| bitget.clients[0].settings["accountMode"] = json!("unified"),
    )
    .await;
}

/// The key could not be checked for too long, and is accepted again.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_is_accepted_again_asks_a_refused_request_once_more() {
    const SHORT: Pace = Pace {
        longest_trust: Duration::from_secs(3),
        ..FAST
    };
    refused_then_started_again(
        &SHORT,
        |bitget| bitget.instead = Some((INFO.path, 0, reply("45001", &Value::Null))),
        |bitget| bitget.instead = Some((ASSETS.path, 0, reply("40014", &json!([])))),
    )
    .await;
}
