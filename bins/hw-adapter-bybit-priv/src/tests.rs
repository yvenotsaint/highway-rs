//! The whole program against an invented Bybit on this computer.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once, PoisonError, Weak};
use std::time::{Duration, Instant};

use hw_crypto_priv::test_support::{Asked, FakeExchange, FakeStream, Hub, Reply, Seen};
use hw_crypto_priv::{Credentials, KeySource};
use hw_types::complete_load::{CASH, POSITIONS as ALL_POSITIONS};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_POS_CURRENT};
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use super::*;
use crate::api::{ACCOUNT, CONTRACTS, FUNDING, KEY, POSITIONS, UNIFIED};
use crate::holding::Category;
use crate::link::Retry;

/// Everything happens at once, but in the same order as usual.
const FAST: Pace = Pace {
    beat: Duration::from_millis(10),
    check: Duration::from_millis(200),
    longest_trust: Duration::from_secs(600),
    trading: Duration::from_millis(700),
    funding: Duration::from_millis(700),
    gap: Duration::from_millis(50),
    start: Duration::from_millis(1),
    proofs: Duration::from_secs(5),
    patience: Duration::from_secs(600),
    stream_retry: Retry {
        first: Duration::from_millis(50),
        longest: Duration::from_millis(500),
        refused: Duration::from_secs(600),
    },
};
/// Only what the stream asks for is loaded while it runs.
const FOLLOW: Pace = Pace {
    trading: Duration::from_secs(600),
    funding: Duration::from_secs(600),
    ..FAST
};
/// The stream has little time to tell what a load has shown.
const STRICT: Pace = Pace {
    patience: Duration::from_millis(500),
    ..FAST
};
const UIDS: [u64; 3] = [70_000_001, 70_000_002, 79_999_999];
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
    key: Value,
    account: Value,
    /// The answer to each query for positions.
    linear: Vec<Value>,
    inverse: Vec<Value>,
    options: Vec<Value>,
    coins: Vec<Value>,
    funding: Vec<Value>,
    /// Symbols and coins that the lists lack, although a question for one of them finds it.
    unlisted: Vec<&'static str>,
}

struct Bybit {
    clients: Vec<Client>,
    /// Instead of the answer to this path, for the key with this number.
    instead: Option<(&'static str, usize, Reply)>,
    /// The rows of one page of linear positions.
    page: usize,
    /// The currencies in the list of contracts. Without any, there is no list.
    currencies: Vec<&'static str>,
    /// Contracts that have just come into that list.
    new_contracts: Vec<&'static str>,
    /// There is an error for the positions in this currency.
    broken: &'static str,
    /// The answer to every question for one symbol or one coin.
    one: Option<Reply>,
    /// How long such an answer takes.
    one_takes: Duration,
    /// The connections of the stream that are logged in, with the number of the key and the
    /// topics.
    streams: BTreeMap<usize, (usize, Vec<String>)>,
    /// The request on the stream that is refused.
    refused: &'static str,
    asked: Vec<String>,
    /// The same with the number of the key, and when it came.
    times: Vec<(usize, Instant, String)>,
    signatures: Vec<String>,
}

fn reply(code: i64, result: &Value) -> Reply {
    let body = json!({"retCode": code, "retMsg": "HIDDEN text", "result": result, "time": 1});
    let body = body.to_string();
    Reply { status: 200, body }
}

fn exchange_ms() -> u64 {
    // Its clock is 10 s ahead of ours.
    hw_crypto::now_ns() / 1_000_000 + 10_000
}

/// `size` is negative if short.
fn position(symbol: &str, size: &str, time: u64) -> Value {
    let short = size.strip_prefix('-');
    json!({
        "positionIdx": 0, "symbol": symbol, "side": if short.is_some() { "Sell" } else { "Buy" },
        "size": short.unwrap_or(size), "avgPrice": "1", "markPrice": "1", "unrealisedPnl": "0",
        "liqPrice": "", "leverage": "5", "positionIM": "1", "positionMM": "1",
        "positionStatus": "Normal", "seq": 1, "updatedTime": time.to_string(),
    })
}

fn coin(name: &str, balance: &str) -> Value {
    json!({
        "coin": name, "walletBalance": balance, "equity": balance, "borrowAmount": "0",
        "locked": "0", "bonus": "0", "totalOrderIM": "0", "totalPositionIM": "0",
        "totalPositionMM": "0",
    })
}

/// What Bybit really answers for a symbol without a position, also in hedge mode.
fn no_position(symbol: &str) -> Value {
    json!({
        "positionIdx": 0, "symbol": symbol, "side": "", "size": "0", "avgPrice": "",
        "positionValue": "", "markPrice": "1", "unrealisedPnl": "", "liqPrice": "",
        "leverage": "10", "positionIM": "", "positionMM": "", "positionStatus": "", "seq": -1,
        "updatedTime": "",
    })
}

/// What it really answers for a coin that the account does not have.
fn no_coin(name: &str) -> Value {
    json!({
        "coin": name, "walletBalance": "", "equity": "", "borrowAmount": "", "accruedInterest": "",
        "locked": "", "usdValue": "", "spotBorrow": "0", "transferBalance": "",
    })
}

fn client(number: usize) -> Client {
    Client {
        // The fields of a real answer, which has no `isFixApi`.
        key: json!({
            "readOnly": 1, "type": 1, "isMaster": true, "userID": UIDS[number], "uta": 1,
            "ips": ["192.0.2.10"], "deadlineDay": -2,
            "permissions": {
                "ContractTrade": ["Order", "Position"], "Spot": ["SpotTrade"],
                "Wallet": ["AccountTransfer"], "Options": ["OptionsTrade"],
                "Derivatives": ["DerivativesTrade"], "CopyTrading": [], "BlockTrade": [],
                "Exchange": ["ExchangeHistory"], "NFT": [], "Affiliate": [],
            },
        }),
        account: json!({"unifiedMarginStatus": 5, "marginMode": "REGULAR_MARGIN"}),
        linear: vec![position("BTCUSDT", "5", 1), position("ETHUSDT", "-7", 1)],
        inverse: vec![position("BTCUSD", "300", 1)],
        options: vec![position("BTC-26MAR27-90000-C-USDT", "2", 1)],
        coins: vec![coin("USDT", "100")],
        funding: vec![json!({"coin": "ETH", "walletBalance": "2", "transferBalance": "2"})],
        unlisted: Vec::new(),
    }
}

/// Whether Bybit would accept the request, computed from its own documentation.
fn is_signed(asked: &Asked, number: usize) -> bool {
    let folder = Folder::new();
    let source = KeySource::File(folder.key(number, true));
    let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
    let key = credentials.key().expose();
    let (time, window) = (
        asked.header("x-bapi-timestamp"),
        asked.header("x-bapi-recv-window"),
    );
    let text = format!("{time}{key}{window}{}", asked.query);
    asked.header("x-bapi-api-key") == key
        && asked.header("x-bapi-sign") == credentials.signer().sign(&text).to_hex()
}

fn parameter<'a>(asked: &'a Asked, name: &str) -> &'a str {
    let mut pairs = asked
        .query
        .split('&')
        .filter_map(|pair| pair.split_once('='));
    pairs
        .find(|(key, _)| *key == name)
        .map_or("", |(_, value)| value)
}

impl Client {
    fn is_unlisted(&self, name: &Value) -> bool {
        self.unlisted.iter().any(|unlisted| name == unlisted)
    }

    /// Those of a wallet that an answer has. A coin that is asked for is always there.
    fn coins(&self, asked: &Asked, all: &[Value]) -> Vec<Value> {
        let name = parameter(asked, "coin");
        if name.is_empty() {
            let is_listed = |coin: &&Value| !self.is_unlisted(&coin["coin"]);
            return all.iter().filter(is_listed).cloned().collect();
        }
        let found = all.iter().find(|coin| coin["coin"] == name);
        vec![found.cloned().unwrap_or_else(|| no_coin(name))]
    }
}

impl Bybit {
    fn answer(&mut self, asked: &Asked) -> Reply {
        assert_eq!(asked.method, "GET");
        self.asked.push(format!("{}?{}", asked.path, asked.query));
        if asked.path == "/v5/market/time" {
            let micros = (exchange_ms() * 1_000).to_string();
            return reply(0, &json!({"timeMicro": micros}));
        }
        if asked.path == CONTRACTS.path {
            return self.contracts(asked);
        }
        self.signatures
            .push(asked.header("x-bapi-sign").to_string());
        let is_known = |number: &usize| is_signed(asked, *number);
        let Some(number) = (0..self.clients.len()).find(is_known) else {
            return reply(10_003, &json!({}));
        };
        let time: u64 = asked.header("x-bapi-timestamp").parse().unwrap();
        assert!(time < exchange_ms() + 1_000 && time + 5_000 >= exchange_ms());
        let text = format!("{}?{}", asked.path, asked.query);
        self.times.push((number, Instant::now(), text));
        let instead = self.instead.as_ref();
        if let Some((.., reply)) = instead.filter(|(p, n, _)| (*p, *n) == (&asked.path, number)) {
            return reply.clone();
        }
        let is_one = ["symbol", "coin"]
            .iter()
            .any(|name| !parameter(asked, name).is_empty());
        if is_one {
            std::thread::sleep(self.one_takes);
        }
        if let Some(reply) = self.one.as_ref().filter(|_| is_one) {
            return reply.clone();
        }
        if !self.broken.is_empty() && parameter(asked, "settleCoin") == self.broken {
            return reply(10_016, &json!({}));
        }
        let client = &self.clients[number];
        let result = match &asked.path {
            path if path == KEY.path => client.key.clone(),
            path if path == ACCOUNT.path => client.account.clone(),
            path if path == POSITIONS.path => self.positions(asked, client),
            path if path == FUNDING.path => json!({
                "accountType": parameter(asked, "accountType"),
                "memberId": client.key["userID"].to_string(),
                "balance": client.coins(asked, &client.funding),
            }),
            path => {
                assert_eq!(path, UNIFIED.path);
                json!({"list": [{
                    "accountType": parameter(asked, "accountType"), "totalEquity": "100",
                    "coin": client.coins(asked, &client.coins),
                }]})
            }
        };
        reply(0, &result)
    }

    fn contracts(&self, asked: &Asked) -> Reply {
        assert_eq!(asked.query, "category=linear&limit=1000");
        if self.currencies.is_empty() {
            return reply(10_016, &json!({}));
        }
        let row = |symbol: String, currency: &str| json!({"symbol": symbol, "settleCoin": currency, "priceFilter": {"tickSize": "0.1"}});
        let of = |currency: &&str| {
            ["BTC", "ETH", "SOL"].map(|coin| row(format!("{coin}{currency}"), currency))
        };
        let mut rows: Vec<Value> = self.currencies.iter().flat_map(of).collect();
        rows.push(row("BTCPERP".to_string(), "USDC"));
        let new = self.new_contracts.iter();
        rows.extend(new.map(|symbol| row((*symbol).to_string(), "USDT")));
        reply(
            0,
            &json!({"category": "linear", "nextPageCursor": "", "list": rows}),
        )
    }

    /// A text that has come on the stream. Bybit never says there what an account has already.
    fn hear(&mut self, connection: usize, text: &str) -> Vec<String> {
        let command: Value = serde_json::from_str(text).unwrap();
        let (id, op) = (&command["req_id"], command["op"].as_str().unwrap());
        let answer = |is_good: bool| {
            let answer = json!({"success": is_good, "ret_msg": "HIDDEN", "op": op, "req_id": id,
                                "conn_id": "c"});
            vec![answer.to_string()]
        };
        match op {
            "ping" => vec![json!({"req_id": id, "op": "pong", "args": ["1"]}).to_string()],
            "auth" => {
                let number = self.stream_key(&command["args"]);
                let is_good = number.is_some() && self.refused != "auth";
                if is_good {
                    self.streams
                        .insert(connection, (number.unwrap(), Vec::new()));
                }
                answer(is_good)
            }
            op => {
                assert_eq!(op, "subscribe");
                let topic = command["args"][0].as_str().unwrap();
                let is_good = topic != self.refused;
                let (_, topics) = self.streams.get_mut(&connection).unwrap();
                if is_good {
                    topics.push(topic.to_string());
                }
                answer(is_good)
            }
        }
    }

    /// The number of the key that has signed a login, computed from Bybit's documentation.
    fn stream_key(&mut self, args: &Value) -> Option<usize> {
        let expires = args[1].as_u64().unwrap();
        let now = exchange_ms();
        assert!(expires > now && expires <= now + 11_000);
        let signature = args[2].as_str().unwrap();
        self.signatures.push(signature.to_string());
        let is_right = |number: &usize| {
            let folder = Folder::new();
            let source = KeySource::File(folder.key(*number, true));
            let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
            let text = format!("GET/realtime{expires}");
            args[0] == credentials.key().expose()
                && signature == credentials.signer().sign(&text).to_hex()
        };
        (0..self.clients.len()).find(is_right)
    }

    fn positions(&self, asked: &Asked, client: &Client) -> Value {
        assert_eq!(parameter(asked, "limit"), "200");
        let category = parameter(asked, "category");
        let currency = parameter(asked, "settleCoin");
        let rows = match category {
            "linear" => &client.linear,
            "inverse" => &client.inverse,
            _ => &client.options,
        };
        let symbol = parameter(asked, "symbol");
        if !symbol.is_empty() {
            let is_asked = |row: &&Value| row["symbol"] == symbol;
            let mut found: Vec<Value> = rows.iter().filter(is_asked).cloned().collect();
            if found.is_empty() && category != "option" {
                found.push(no_position(symbol));
            }
            return json!({"category": category, "nextPageCursor": "", "list": found});
        }
        let is_listed = |row: &&Value| !client.is_unlisted(&row["symbol"]);
        let rows: Vec<&Value> = rows.iter().filter(is_listed).collect();
        if category != "linear" {
            assert_eq!(currency, "");
            return json!({"category": category, "nextPageCursor": "", "list": rows});
        }
        let is_asked = |row: &&Value| row["symbol"].as_str().unwrap().ends_with(currency);
        let rows: Vec<&Value> = rows.into_iter().filter(is_asked).collect();
        // Its cursors have percent signs.
        let start = parameter(asked, "cursor").trim_start_matches("X%2C");
        let start = start.parse().unwrap_or(0);
        let start = rows.len().min(start);
        let end = rows.len().min(start + self.page);
        // Also after the last row. The page after that is empty and has none.
        let next = if start < end {
            format!("X%2C{end}")
        } else {
            String::new()
        };
        json!({"category": category, "nextPageCursor": next, "list": rows[start..end]})
    }
}

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static COUNT: Mutex<u32> = Mutex::new(0);
        let mut count = COUNT.lock().unwrap_or_else(PoisonError::into_inner);
        *count += 1;
        let name = format!("hw-bybit-priv-{}-{count}", std::process::id());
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
        let text = format!("key = \"HIDDEN-KEY-{number}\"\nsecret = \"{secret}-{number}\"\n");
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
    stream: FakeStream,
    bybit: Arc<Mutex<Bybit>>,
    hubs: [Hub; 2],
    folder: Folder,
    server: FakeExchange,
    program: Option<JoinHandle<Result<()>>>,
    /// What all sessions of the program use.
    used: Weak<Shared>,
}

impl World {
    async fn new() -> Self {
        static LOGGER: Once = Once::new();
        LOGGER.call_once(|| {
            log::set_logger(&LOG).unwrap();
            log::set_max_level(log::LevelFilter::Trace);
        });
        let bybit = Arc::new(Mutex::new(Bybit {
            clients: vec![client(0), client(1)],
            instead: None,
            page: 200,
            currencies: vec!["USDT", "USDC"],
            new_contracts: Vec::new(),
            broken: "",
            one: None,
            one_takes: Duration::ZERO,
            streams: BTreeMap::new(),
            refused: "",
            asked: Vec::new(),
            times: Vec::new(),
            signatures: Vec::new(),
        }));
        let state = Arc::clone(&bybit);
        let answer = move |asked: &Asked| state.lock().unwrap().answer(asked);
        let state = Arc::clone(&bybit);
        let hear = move |connection, text: &str| state.lock().unwrap().hear(connection, text);
        Self {
            pace: &FAST,
            is_limited: false,
            stream: FakeStream::start(hear).await.unwrap(),
            bybit,
            hubs: [201, 202].map(|source| Hub::new(source).unwrap()),
            folder: Folder::new(),
            server: FakeExchange::start(answer).await.unwrap(),
            program: None,
            used: Weak::new(),
        }
    }

    /// Start the program. `keys` says which logins have the right secret.
    async fn start(&mut self, network: &str, keys: [bool; 2]) {
        self.stop().await;
        let shared = Arc::new(self.shared(network, keys));
        self.used = Arc::downgrade(&shared);
        self.program = Some(tokio::spawn(run(sessions(&shared, self.pace).unwrap())));
    }

    fn shared(&self, network: &str, keys: [bool; 2]) -> Shared {
        let account = |number: usize| {
            let (uid, owner) = (UIDS[number], number + 1);
            format!("[[account]]\ncode = \"{uid}\"\nowner = \"C{owner}\"\naccount = \"BY_1\"\n")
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
                201 + number
            ));
        }
        let config = self.folder.write("bybit.toml", &text);
        let settings = Settings::load(&config, &EXCHANGE).unwrap();
        let directory = Directory::load(&settings.accounts, &EXCHANGE).unwrap();
        let shared = Shared::new(settings, directory).unwrap();
        shared.at(self.server.host(), self.stream.address())
    }

    /// It has given back its rings afterwards.
    async fn stop(&mut self) {
        if let Some(program) = self.program.take() {
            program.abort();
            assert!(program.await.unwrap_err().is_cancelled());
            // Its sessions end a moment later, and only then their rings are free.
            while self.used.strong_count() > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    fn change(&self, change: impl FnOnce(&mut Bybit)) {
        change(&mut self.bybit.lock().unwrap());
    }

    fn see(&mut self, number: usize, item: &str) -> Option<Seen> {
        let key = match item {
            "CASH_TOTAL_UTA_USD" => KEY_CASH_EQUITY,
            _ if item.starts_with("CASH") => KEY_CASH_CURRENT,
            _ => KEY_POS_CURRENT,
        };
        self.hubs[number].drain();
        let path = format!("PRIV.C{}.BY_1.{item}", number + 1);
        self.hubs[number].see(&path, key)
    }

    /// Wait until the hub sees this. Waits long, because the computer can be busy.
    async fn wait(&mut self, number: usize, item: &str, expected: Option<Seen>) {
        for _ in 0..1_000 {
            if self.see(number, item) == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let seen = self.see(number, item);
        panic!("{item} is {seen:?} and not {expected:?}");
    }

    /// Everything is loaded, and only the stream brings news from now on.
    async fn following() -> (Self, usize) {
        let mut world = Self::new().await;
        world.pace = &FOLLOW;
        world.start("mainnet", [true, true]).await;
        world.wait_loaded(0).await;
        world.wait_loaded(1).await;
        let connection = world.wait_connected(0, None).await;
        world.wait_connected(1, None).await;
        for _ in 0..50 {
            let before = world.loads();
            tokio::time::sleep(Duration::from_millis(1_000)).await;
            if before == world.loads() {
                return (world, connection);
            }
        }
        panic!("the loads do not become less");
    }

    /// How often positions and coins were asked for.
    fn loads(&self) -> [usize; 2] {
        let asked = self.asked();
        [POSITIONS, UNIFIED].map(|call| {
            let of_call = asked.iter().filter(|text| text.starts_with(call.path));
            of_call.count()
        })
    }

    /// The newest connection of a login that has subscribed.
    fn connection(&self, number: usize) -> Option<usize> {
        let bybit = self.bybit.lock().unwrap();
        let mut newest = bybit.streams.iter().rev();
        let is_ready = |(of, topics): &(usize, Vec<String>)| *of == number && !topics.is_empty();
        newest
            .find(|(_, stream)| is_ready(stream))
            .map(|(connection, _)| *connection)
    }

    /// Wait for a connection after `last`.
    async fn wait_connected(&self, number: usize, last: Option<usize>) -> usize {
        for _ in 0..1_000 {
            if let Some(connection) = self.connection(number).filter(|new| Some(*new) > last) {
                return connection;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no new connection after {last:?}");
    }

    fn tell(&self, connection: usize, topic: &str, data: &Value) {
        let message = json!({
            "id": "x", "topic": topic, "creationTime": exchange_ms(), "data": data,
        });
        self.stream.send(connection, &message.to_string());
    }

    /// Tell that a linear position has changed. It has another name for the average price there.
    fn tell_position(&self, connection: usize, symbol: &str, size: &str, time: u64) {
        let mut row = position(symbol, size, time);
        let fields = row.as_object_mut().unwrap();
        let average = fields.remove("avgPrice").unwrap();
        fields.insert("entryPrice".to_string(), average);
        fields.insert("category".to_string(), json!("linear"));
        if size == "0" {
            fields.insert("side".to_string(), json!(""));
        }
        self.tell(connection, "position", &json!([row]));
    }

    fn asked(&self) -> Vec<String> {
        self.bybit.lock().unwrap().asked.clone()
    }

    /// When the first login has asked for this. Only the first page counts.
    fn times(&self, text: &str) -> Vec<Instant> {
        let bybit = self.bybit.lock().unwrap();
        let of = bybit.times.iter().filter(|(number, _, asked)| {
            *number == 0 && asked.contains(text) && !asked.contains("cursor=")
        });
        of.map(|(_, at, _)| *at).collect()
    }

    /// Wait until the first login has asked for this so many times more.
    async fn wait_asked(&self, text: &str, more: usize) {
        let wanted = self.times(text).len() + more;
        for _ in 0..1_000 {
            if self.times(text).len() >= wanted {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("`{text}` is not asked again");
    }

    async fn wait_loaded(&mut self, number: usize) {
        self.wait_complete(number, ALL_POSITIONS | CASH).await;
    }

    /// Wait until the hub hears that all holdings of these kinds are there.
    async fn wait_complete(&mut self, number: usize, kinds: u64) {
        for _ in 0..1_000 {
            self.hubs[number].drain();
            if self.hubs[number].complete() == Some(kinds) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("not loaded: {:?}", self.hubs[number].complete());
    }

    async fn wait_logged(&self, text: &str) {
        for _ in 0..1_000 {
            if logged(text) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("`{text}` is not in the log");
    }

    /// No key, signature, whole account number or text of the exchange may be in the log.
    fn check_log(&self) {
        assert!(!logged("HIDDEN"));
        assert!(UIDS.iter().all(|uid| !logged(&uid.to_string())));
        let bybit = self.bybit.lock().unwrap();
        assert!(!bybit.signatures.is_empty());
        assert!(bybit.signatures.iter().all(|s| s.len() == 64 && !logged(s)));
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

#[tokio::test(flavor = "multi_thread")]
async fn two_accounts_are_loaded_and_followed() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    for number in [0, 1] {
        world.wait_loaded(number).await;
        for (item, size) in [
            ("POS_BTCUSDT", 5),
            ("POS_ETHUSDT", -7),
            ("POS_BTCUSD", 300),
            ("POS_BTC-26MAR27-90000-C-USDT", 2),
            ("CASH_UTA_USDT", 100),
            ("CASH_FUND_ETH", 2),
            ("CASH_TOTAL_UTA_USD", 100),
        ] {
            assert_eq!(world.see(number, item), live(size), "{item}");
        }
    }
    world.change(|bybit| {
        let client = &mut bybit.clients[0];
        client.linear = vec![position("BTCUSDT", "6", 2), position("SOLUSDC", "1", 2)];
        client.inverse.clear();
        client.coins.clear();
        client.funding.clear();
    });
    world.wait(0, "POS_BTCUSDT", live(6)).await;
    world.wait(0, "POS_SOLUSDC", live(1)).await;
    for gone in [
        "POS_ETHUSDT",
        "POS_BTCUSD",
        "CASH_UTA_USDT",
        "CASH_FUND_ETH",
    ] {
        world.wait(0, gone, CLOSED).await;
        assert_ne!(world.see(1, gone), CLOSED);
    }
    // One list was enough for both logins.
    let asked = world.asked();
    let lists = asked.iter().filter(|path| path.starts_with(CONTRACTS.path));
    assert_eq!(lists.count(), 1);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn every_page_and_every_currency_is_read() {
    let mut world = World::new().await;
    world.change(|bybit| {
        bybit.page = 1;
        bybit.currencies.push("USDX");
        bybit.clients[0].linear.push(position("SOLUSDT", "3", 1));
        bybit.clients[0].linear.push(position("SOLUSDX", "4", 1));
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let sizes = [
        ("BTCUSDT", 5),
        ("ETHUSDT", -7),
        ("SOLUSDT", 3),
        ("SOLUSDX", 4),
    ];
    for (symbol, size) in sizes {
        assert_eq!(
            world.see(0, &format!("POS_{symbol}")),
            live(size),
            "{symbol}"
        );
    }
    let last = "category=linear&settleCoin=USDT&limit=200&cursor=X%2C2";
    assert!(world.asked().iter().any(|asked| asked.ends_with(last)));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_list_of_contracts_nobody_knows_all_positions() {
    let mut world = World::new().await;
    world.change(|bybit| bybit.currencies.clear());
    world.start("mainnet", [true, true]).await;
    world.wait_complete(0, CASH).await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_key_or_an_unknown_account_does_not_disturb_the_other_login() {
    let mut world = World::new().await;
    world.start("mainnet", [false, true]).await;
    world.wait_loaded(1).await;
    world
        .wait_logged("does not accept this key here, code 10003")
        .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);

    world.change(|bybit| bybit.clients[0].key["userID"] = json!(UIDS[2]));
    world.start("mainnet", [true, true]).await;
    world
        .wait_logged("the accounts file lacks the account of this key")
        .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_may_write_is_not_used_any_more() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.change(|bybit| bybit.clients[0].key["readOnly"] = json!(0));
    world.wait(0, "POS_BTCUSDT", stale(5)).await;
    assert_eq!(world.see(0, "CASH_FUND_ETH"), stale(2));
    assert_eq!(world.see(1, "POS_BTCUSDT"), live(5));
    assert_eq!(world.hubs[0].complete(), None);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_never_closes_anything() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let busy = reply(10_016, &json!({}));
    world.change(|bybit| {
        bybit.instead = Some((POSITIONS.path, 0, busy));
        bybit.clients[0].linear.clear();
    });
    world
        .wait_logged("position/list: failed with status 200 and code 10016")
        .await;
    // Not older than allowed, so still live.
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
    // Really empty: gone after two answers.
    world.change(|bybit| bybit.instead = None);
    world.wait(0, "POS_BTCUSDT", CLOSED).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_without_a_permission_makes_only_that_part_stale() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let refused = reply(10_005, &json!({}));
    world.change(|bybit| bybit.instead = Some((FUNDING.path, 0, refused.clone())));
    world.wait(0, "CASH_FUND_ETH", stale(2)).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    // From the start as well: the rest is loaded without it.
    world.stop().await;
    world.hubs[0].restart().unwrap();
    world.start("mainnet", [true, true]).await;
    world.wait_complete(0, ALL_POSITIONS).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    assert_eq!(world.see(0, "CASH_FUND_ETH"), None);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_address_is_left_alone() {
    let html = Reply {
        status: 403,
        body: "<html>HIDDEN</html>".to_string(),
    };
    is_left_alone(403, html).await;
    is_left_alone(10_018, reply(10_018, &json!({}))).await;
}

async fn is_left_alone(code: i64, answer: Reply) {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.change(|bybit| bybit.instead = Some((UNIFIED.path, 0, answer)));
    world
        .wait_logged(&format!("Bybit blocks this address, code {code}"))
        .await;
    // Those that were on their way may still come.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let before = world.asked().len();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.asked().len(), before);
    assert_eq!(world.see(1, "POS_BTCUSDT"), live(5));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_isolated_account_has_no_total_and_no_options() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| {
        let client = &mut bybit.clients[0];
        client.account["marginMode"] = json!("ISOLATED_MARGIN");
        client.options.clear();
        client.coins.clear();
    });
    // Zero, but not gone.
    world.wait(0, "CASH_UTA_USDT", live(0)).await;
    world.wait_loaded(0).await;
    assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), stale(100));
    world.wait(0, "POS_BTC-26MAR27-90000-C-USDT", CLOSED).await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
    assert!(logged("the mode of the account has changed"));
    world.change(|bybit| {
        bybit.clients[0].account["marginMode"] = json!("REGULAR_MARGIN");
    });
    world.wait(0, "CASH_TOTAL_UTA_USD", live(100)).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_side_of_a_hedge_replaces_the_old_position() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| {
        let mut long = position("BTCUSDT", "5", 2);
        long["positionIdx"] = json!(1);
        bybit.clients[0].linear = vec![long];
    });
    world.wait(0, "POS_BTCUSDT_L", live(5)).await;
    world.wait(0, "POS_BTCUSDT", CLOSED).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_either_side_loses_nothing() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.hubs[0].restart().unwrap();
    world.wait(0, "POS_BTCUSDT", live(5)).await;

    world.stop().await;
    world.change(|bybit| {
        bybit.clients[0].linear.remove(0);
    });
    world.hubs[0].restart().unwrap();
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Not mentioned, so `hw-core` closes what it has from before.
    assert_eq!(world.see(0, "POS_BTCUSDT"), None);
    assert_eq!(world.see(0, "POS_ETHUSDT"), live(-7));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_demo_key_needs_no_address_and_has_no_funding_wallet() {
    let mut world = World::new().await;
    world.change(|bybit| {
        bybit.clients[0].key["ips"] = json!(["*"]);
        bybit.clients[0].key["deadlineDay"] = json!(3);
    });
    world.start("demo", [true, true]).await;
    world.wait_loaded(0).await;
    let asked = world.asked();
    assert!(asked.iter().all(|asked| !asked.starts_with(FUNDING.path)));
    world.wait_logged("the key ends in 14 days or less").await;
    world.check_log();
}

#[test]
fn a_region_without_such_a_network_is_refused() {
    let folder = Folder::new();
    let accounts = folder.write(
        "accounts.toml",
        "[[account]]\ncode = \"1\"\nowner = \"C1\"\naccount = \"BY_1\"\n",
    );
    let text = format!(
        "network = \"demo\"\naccounts = \"{}\"\n[[login]]\nname = \"a\"\nregion = \"kz\"\n\
         key_file = \"k\"\nshm_path = \"s\"\nsource_id = 1\n",
        accounts.display()
    );
    let settings = Settings::load(&folder.write("bybit.toml", &text), &EXCHANGE).unwrap();
    let directory = Directory::load(&settings.accounts, &EXCHANGE).unwrap();
    let problem = Shared::new(settings, directory).err().unwrap().to_string();
    assert!(problem.contains("no such network"), "{problem}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_program_on_the_same_ring_ends() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.program.take().unwrap();
    world.start("mainnet", [true, true]).await;
    let ended = world.program.take().unwrap().await.unwrap();
    let problem = ended.unwrap_err().to_string();
    assert!(problem.contains("already writes to its ring"), "{problem}");
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
    world.program = Some(first);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stream_brings_positions_without_loads() {
    let (mut world, connection) = World::following().await;
    let loads = world.loads();
    world.tell_position(connection, "BTCUSDT", "6", 3);
    world.wait(0, "POS_BTCUSDT", live(6)).await;
    // An older message changes nothing, and a size of 0 closes at once.
    world.tell_position(connection, "BTCUSDT", "9", 2);
    world.tell_position(connection, "BTCPERP", "-1", 3);
    world.wait(0, "POS_BTCPERP", live(-1)).await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(6));
    world.tell_position(connection, "BTCPERP", "0", 4);
    world.wait(0, "POS_BTCPERP", CLOSED).await;
    world.tell_position(connection, "BTCPERP", "-1", 3);
    world.tell_position(connection, "ETHUSDT", "0", 4);
    world.wait(0, "POS_ETHUSDT", CLOSED).await;
    assert_eq!(world.see(0, "POS_BTCPERP"), CLOSED);
    assert_eq!(world.see(1, "POS_ETHUSDT"), live(-7));
    assert_eq!(world.loads(), loads);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stream_brings_coins_and_a_load_checks_them() {
    let (mut world, connection) = World::following().await;
    let busy = reply(10_016, &json!({}));
    world.change(|bybit| bybit.instead = Some((UNIFIED.path, 0, busy)));
    let coins = json!([{
        "accountType": "UNIFIED", "totalEquity": "", "coin": [coin("BTC", "3")],
    }]);
    world.tell(connection, "wallet", &coins);
    world.wait(0, "CASH_UTA_BTC", live(3)).await;
    // What the message lacks is as before.
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), live(100));
    // The load after it knows better.
    world.change(|bybit| {
        bybit.instead = None;
        bybit.clients[0].coins.push(coin("BTC", "4"));
    });
    world.wait(0, "CASH_UTA_BTC", live(4)).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_about_an_unknown_contract_leads_to_a_load() {
    let (mut world, connection) = World::following().await;
    world.change(|bybit| bybit.clients[0].linear.push(position("NEWUSDT", "4", 3)));
    world.tell_position(connection, "NEWUSDT", "4", 3);
    world.wait(0, "POS_NEWUSDT", live(4)).await;
    assert_eq!(world.connection(0), Some(connection));
    world.check_log();
}

/// Bybit says nothing while nothing happens, with and without positions.
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_stream_is_kept() {
    let mut world = World::new().await;
    world.pace = &STRICT;
    world.change(|bybit| {
        let client = &mut bybit.clients[0];
        client.linear.clear();
        client.inverse.clear();
        client.options.clear();
        client.coins.clear();
    });
    world.start("mainnet", [true, true]).await;
    let connections = [0, 1].map(|number| (number, None::<usize>));
    let mut first = Vec::new();
    for (number, last) in connections {
        first.push(world.wait_connected(number, last).await);
        world.wait_loaded(number).await;
    }
    tokio::time::sleep(STRICT.patience * 8).await;
    // Closed without a message, as when an option expires.
    world.change(|bybit| bybit.clients[1].options.clear());
    world.wait(1, "POS_BTC-26MAR27-90000-C-USDT", CLOSED).await;
    tokio::time::sleep(STRICT.patience * 3).await;
    for number in [0, 1] {
        assert_eq!(world.connection(number), Some(first[number]));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_keeps_quiet_about_a_change_is_given_up() {
    let mut world = World::new().await;
    world.pace = &STRICT;
    world.change(|bybit| bybit.clients[0].linear.clear());
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    // Its first position, and only the loads show it.
    world.change(|bybit| {
        bybit.clients[0].linear = vec![position("BTCUSDT", "5", exchange_ms())];
    });
    world.wait(0, "POS_BTCUSDT", live(5)).await;
    world.wait_connected(0, Some(first)).await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
    world
        .wait_logged("the stream has not told of a change")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn values_stay_live_over_a_lost_connection() {
    let (mut world, first) = World::following().await;
    // Nobody tells of this one, but every new connection begins with a load.
    world.change(|bybit| bybit.clients[0].linear[0] = position("BTCUSDT", "6", 2));
    world.stream.cut(first);
    world.wait(0, "POS_BTCUSDT", live(6)).await;
    let second = world.wait_connected(0, Some(first)).await;
    assert_eq!(world.see(0, "POS_ETHUSDT"), live(-7));
    // A message that makes no sense is not used.
    world.stream.send(second, "{\"data\": 5}");
    let third = world.wait_connected(0, Some(second)).await;
    world.tell(third, "order", &json!([]));
    let fourth = world.wait_connected(0, Some(third)).await;
    world.tell_position(fourth, "BTCUSDT", "7", 3);
    world.wait(0, "POS_BTCUSDT", live(7)).await;
    // The other login has kept its connection all the time.
    assert!(world.connection(1) < Some(second));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_stream_the_loads_are_enough() {
    let mut world = World::new().await;
    world.change(|bybit| bybit.refused = "auth");
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.wait_logged("Bybit refuses the login").await;
    world.change(|bybit| bybit.clients[0].linear[0] = position("BTCUSDT", "6", 2));
    world.wait(0, "POS_BTCUSDT", live(6)).await;
    // It is not repeated soon.
    assert_eq!(world.stream.count(), 2);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_topic_leaves_the_other_one() {
    let mut world = World::new().await;
    world.pace = &STRICT;
    world.change(|bybit| bybit.refused = "position");
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let connection = world.wait_connected(0, None).await;
    let coins = json!([{"accountType": "UNIFIED", "coin": [coin("BTC", "3")]}]);
    world.change(|bybit| bybit.clients[0].coins.push(coin("BTC", "3")));
    world.tell(connection, "wallet", &coins);
    world.wait(0, "CASH_UTA_BTC", live(3)).await;
    // Nobody can expect a message about this one.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    world.change(|bybit| {
        bybit.clients[0].linear[0] = position("BTCUSDT", "6", exchange_ms());
    });
    world.wait(0, "POS_BTCUSDT", live(6)).await;
    tokio::time::sleep(STRICT.patience * 3).await;
    assert_eq!(world.connection(0), Some(connection));
    world
        .wait_logged("Bybit refuses the stream of Positions")
        .await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_for_limits_does_not_subscribe_to_positions() {
    let mut world = World::new().await;
    world.is_limited = true;
    world.start("mainnet", [true, true]).await;
    world.wait_complete(0, CASH).await;
    world.wait_loaded(1).await;
    let limited = world.wait_connected(0, None).await;
    let full = world.wait_connected(1, None).await;
    world.wait_logged("follows the stream").await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), None);
    let bybit = world.bybit.lock().unwrap();
    assert_eq!(bybit.streams[&limited].1, ["wallet"]);
    assert_eq!(bybit.streams[&full].1[0], "position");
}

/// The numbers of the changes have begun anew, or the message was wrong.
#[tokio::test(flavor = "multi_thread")]
async fn loads_win_against_a_message_that_they_never_confirm() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let connection = world.wait_connected(0, None).await;
    world.tell_position(connection, "BTCUSDT", "9", 1_000);
    world.tell_position(connection, "ETHUSDT", "0", 1_000);
    world.wait(0, "POS_BTCUSDT", live(9)).await;
    world.wait(0, "POS_BTCUSDT", live(5)).await;
    world.wait(0, "POS_ETHUSDT", live(-7)).await;
    world.check_log();
}

/// It takes as long as a part may be without a load.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_does_not_hide_that_the_loads_fail() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let connection = world.wait_connected(0, None).await;
    let busy = reply(10_016, &json!({}));
    world.change(|bybit| bybit.instead = Some((POSITIONS.path, 0, busy)));
    tokio::time::sleep(Duration::from_secs(20)).await;
    world.wait(0, "POS_BTCUSDT", stale(5)).await;
    world.tell_position(connection, "BTCUSDT", "6", 3);
    // Its part is still loaded, so it shows that both messages have come.
    let coins = json!([{"accountType": "UNIFIED", "coin": [coin("BTC", "3")]}]);
    world.change(|bybit| bybit.clients[0].coins.push(coin("BTC", "3")));
    world.tell(connection, "wallet", &coins);
    world.wait(0, "CASH_UTA_BTC", live(3)).await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), stale(5));
    world.change(|bybit| {
        bybit.instead = None;
        bybit.clients[0].linear[0] = position("BTCUSDT", "6", 3);
    });
    world.wait(0, "POS_BTCUSDT", live(6)).await;
}

const LINEAR: &str = "category=linear&settleCoin=USDT&limit";
const COINS: &str = "wallet-balance?accountType=UNIFIED";

/// Loads that are far enough apart to look between them.
const SLOW: Pace = Pace {
    gap: Duration::from_secs(1),
    trading: Duration::from_secs(1),
    funding: Duration::from_secs(1),
    proofs: Duration::from_millis(600),
    ..FAST
};

#[tokio::test(flavor = "multi_thread")]
async fn a_holding_is_gone_after_two_looks_with_a_gap() {
    let mut world = World::new().await;
    world.pace = &SLOW;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Only the lists can tell.
    world.change(|bybit| bybit.one = Some(reply(10_001, &json!({}))));
    world.wait_asked(LINEAR, 1).await;
    let before = world.times(LINEAR).len();
    world.change(|bybit| bybit.clients[0].linear.clear());
    world.wait(0, "POS_BTCUSDT", CLOSED).await;
    let looks = world.times(LINEAR).split_off(before);
    assert!(looks.len() >= 2, "{looks:?}");
    let gap = looks[1].duration_since(looks[0]);
    // A second, but on a busy computer the first question can arrive late.
    assert!(gap >= Duration::from_millis(300), "{gap:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_holding_that_only_the_list_lacks_is_not_closed() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let names = [
        "BTCUSDT",
        "BTCUSD",
        "BTC-26MAR27-90000-C-USDT",
        "USDT",
        "ETH",
    ];
    world.change(|bybit| bybit.clients[0].unlisted = names.to_vec());
    world.wait_asked(LINEAR, 5).await;
    world.wait_asked(FUNDING.path, 5).await;
    for (item, size) in [
        ("POS_BTCUSDT", 5),
        ("POS_BTCUSD", 300),
        ("POS_BTC-26MAR27-90000-C-USDT", 2),
        ("CASH_UTA_USDT", 100),
        ("CASH_FUND_ETH", 2),
    ] {
        assert_eq!(world.see(0, item), live(size), "{item}");
    }
    // It is asked for once more, and now the exchange says that nothing is left.
    world.change(|bybit| {
        let client = &mut bybit.clients[0];
        client.linear.clear();
        client.coins.clear();
        client.funding.clear();
    });
    for gone in ["POS_BTCUSDT", "CASH_UTA_USDT", "CASH_FUND_ETH"] {
        world.wait(0, gone, CLOSED).await;
    }
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn one_answer_without_dollars_is_not_a_balance_of_zero() {
    let mut world = World::new().await;
    world.pace = &SLOW;
    world.change(|bybit| {
        bybit.clients[0].account["marginMode"] = json!("ISOLATED_MARGIN");
        bybit.one = Some(reply(10_001, &json!({})));
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    world.wait_asked(COINS, 1).await;
    world.change(|bybit| bybit.clients[0].unlisted = vec!["USDT"]);
    world.wait_asked(COINS, 1).await;
    world.change(|bybit| bybit.clients[0].unlisted.clear());
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    }
    // An account without anything still has a balance.
    world.change(|bybit| bybit.clients[0].coins.clear());
    world.wait(0, "CASH_UTA_USDT", live(0)).await;
    world.wait_asked(COINS, 4).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_message_does_not_hide_the_loads() {
    let mut world = World::new().await;
    world.change(|bybit| bybit.clients[0].linear.push(position("SOLUSDT", "3", 1)));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let connection = world.wait_connected(0, None).await;
    let repeat = |world: &World| {
        world.tell_position(connection, "BTCUSDT", "9", 1_000);
        // As old as what the loads have.
        world.tell_position(connection, "ETHUSDT", "0", 1);
        world.tell_position(connection, "SOLUSDT", "8", 1);
    };
    repeat(&world);
    world.wait(0, "POS_BTCUSDT", live(9)).await;
    world.wait(0, "POS_ETHUSDT", CLOSED).await;
    world.wait(0, "POS_SOLUSDT", live(8)).await;
    for _ in 0..60 {
        repeat(&world);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for _ in 0..10 {
        repeat(&world);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
        assert_eq!(world.see(0, "POS_ETHUSDT"), live(-7));
        assert_eq!(world.see(0, "POS_SOLUSDT"), live(3));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_about_a_new_contract_does_not_end_the_stream() {
    let mut world = World::new().await;
    world.pace = &STRICT;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let connection = world.wait_connected(0, None).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let time = exchange_ms();
    world.change(|bybit| bybit.clients[0].linear.push(position("NEWUSDT", "4", time)));
    world.tell_position(connection, "NEWUSDT", "4", time);
    world.wait(0, "POS_NEWUSDT", live(4)).await;
    tokio::time::sleep(STRICT.patience * 4).await;
    assert_eq!(world.connection(0), Some(connection));
    // The list is asked for again long before the hour is over, and then messages are enough.
    world.change(|bybit| bybit.new_contracts = vec!["NEWUSDT"]);
    for _ in 0..1_000 {
        let asked = world.asked();
        let lists = asked.iter().filter(|path| path.starts_with(CONTRACTS.path));
        if lists.count() > 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    world.wait_asked(LINEAR, 1).await;
    world.tell_position(connection, "NEWUSDT", "0", time + 1);
    world.wait(0, "POS_NEWUSDT", CLOSED).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_request_is_left_alone() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let connection = world.wait_connected(0, None).await;
    world.change(|bybit| {
        bybit.instead = Some((UNIFIED.path, 0, reply(10_005, &json!({}))));
    });
    world.wait(0, "CASH_UTA_USDT", stale(100)).await;
    let before = world.times(COINS).len();
    for _ in 0..20 {
        // Each of them asks for a load.
        let coins = json!([{"accountType": "UNIFIED", "coin": [coin("BTC", "3")]}]);
        world.tell(connection, "wallet", &coins);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(world.times(COINS).len(), before);
    assert_eq!(world.see(0, "POS_BTCUSDT"), live(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_for_one_currency_leaves_the_others() {
    let mut world = World::new().await;
    world.change(|bybit| bybit.clients[0].linear.push(position("SOLUSDC", "1", 1)));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Whichever of them is asked for first.
    for (broken, stays, item) in [
        ("USDC", "BTCUSDT", "POS_SOLUSDC"),
        ("USDT", "SOLUSDC", "POS_BTCUSDT"),
    ] {
        world.change(|bybit| {
            bybit.broken = broken;
            let rows = &mut bybit.clients[0].linear;
            rows.retain(|row| row["symbol"] != stays);
            rows.push(position(stays, "6", 2));
        });
        world.wait(0, &format!("POS_{stays}"), live(6)).await;
        let size = if broken == "USDC" { 1 } else { 6 };
        world.wait(0, item, stale(size)).await;
        world.change(|bybit| bybit.broken = "");
        world.wait(0, item, live(size)).await;
    }
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_error_from_a_load_stops_the_account() {
    for (code, part) in [(10_003, POSITIONS), (10_017, UNIFIED)] {
        let mut world = World::new().await;
        world.start("mainnet", [true, true]).await;
        world.wait_loaded(0).await;
        world.change(|bybit| bybit.instead = Some((part.path, 0, reply(code, &json!({})))));
        for (item, size) in [
            ("POS_BTCUSDT", 5),
            ("CASH_UTA_USDT", 100),
            ("CASH_FUND_ETH", 2),
        ] {
            world.wait(0, item, stale(size)).await;
        }
        // Nothing more for 10 minutes, but some may still be on their way.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let before = world.times("/v5/").len();
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(world.times("/v5/").len(), before, "{code}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_key_is_not_tried_again_soon() {
    let mut world = World::new().await;
    world.change(|bybit| {
        bybit.clients[0].key["readOnly"] = json!(0);
        bybit.clients[1].key["ips"] = json!(["*"]);
    });
    world.start("mainnet", [true, true]).await;
    world.wait_logged("the key must be read-only").await;
    // The other one works, but from every address.
    world
        .wait_logged("the key is valid from every address")
        .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(world.times(KEY.path).len(), 1);
    for hub in &mut world.hubs {
        hub.drain();
        assert_eq!(hub.holdings().count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_cannot_be_checked_is_not_trusted_for_long() {
    const DOUBT: Pace = Pace {
        longest_trust: Duration::from_secs(2),
        ..FAST
    };
    let mut world = World::new().await;
    world.pace = &DOUBT;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| bybit.instead = Some((KEY.path, 0, reply(10_016, &json!({})))));
    world.wait(0, "POS_BTCUSDT", stale(5)).await;
    assert_eq!(world.see(0, "CASH_FUND_ETH"), stale(2));
    world
        .wait_logged("the key could not be checked for too long")
        .await;
    world.change(|bybit| bybit.instead = None);
    world.wait(0, "POS_BTCUSDT", live(5)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_sides_of_a_hedge_close() {
    let mut world = World::new().await;
    world.change(|bybit| {
        let mut sides = [position("BTCUSDT", "5", 1), position("BTCUSDT", "-4", 1)];
        sides[0]["positionIdx"] = json!(1);
        sides[1]["positionIdx"] = json!(2);
        bybit.clients[0].linear = sides.to_vec();
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| {
        bybit.clients[0].linear.remove(0);
    });
    world.wait(0, "POS_BTCUSDT_L", CLOSED).await;
    assert_eq!(world.see(0, "POS_BTCUSDT_S"), live(-4));
    // Now the answer has only the row for the net position.
    world.change(|bybit| bybit.clients[0].linear.clear());
    world.wait(0, "POS_BTCUSDT_S", CLOSED).await;
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disturbance_ends_the_questions_of_a_load() {
    let mut world = World::new().await;
    world.pace = &SLOW;
    world.change(|bybit| bybit.clients[0].linear = many("AA", 10));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let broken = Reply {
        status: 502,
        body: "<html>HIDDEN</html>".to_string(),
    };
    world.change(|bybit| {
        bybit.one = Some(broken);
        bybit.clients[0].linear.clear();
    });
    world.wait(0, "POS_AA09USDT", stale(1)).await;
    let (loads, questions) = (world.times(LINEAR).len(), world.times("symbol=AA").len());
    assert!((1..=2).contains(&questions), "{questions} in {loads} loads");
    // Each answer takes long, so only some fit into the time for all of them.
    world.change(|bybit| {
        bybit.one = None;
        bybit.one_takes = SLOW.proofs / 4;
    });
    world.wait_asked("symbol=AA", 1).await;
    world.wait_asked(LINEAR, 1).await;
    let more = world.times("symbol=AA").len() - questions;
    assert!((1..=8).contains(&more), "{more}");
    world.change(|bybit| bybit.one_takes = Duration::ZERO);
    world.wait(0, "POS_AA00USDT", CLOSED).await;
    world.wait(0, "POS_AA09USDT", CLOSED).await;
    world.check_log();
}

fn many(start: &str, count: usize) -> Vec<Value> {
    let symbols = (0..count).map(|number| format!("{start}{number:02}USDT"));
    symbols.map(|symbol| position(&symbol, "1", 1)).collect()
}

/// More holdings are missing than a load asks for.
#[tokio::test(flavor = "multi_thread")]
async fn every_missing_holding_has_its_turn() {
    let mut world = World::new().await;
    world.change(|bybit| {
        let client = &mut bybit.clients[0];
        client.linear = [many("AA", 25), many("ZZ", 25)].concat();
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| {
        let client = &mut bybit.clients[0];
        // These are still there, but the list never has them.
        client.linear = many("AA", 25);
        let names = client
            .linear
            .iter()
            .map(|row| row["symbol"].as_str().unwrap().to_string());
        client.unlisted = names.map(|name| &*name.leak()).collect();
    });
    for number in [0, 12, 24] {
        world
            .wait(0, &format!("POS_ZZ{number:02}USDT"), CLOSED)
            .await;
    }
    for number in [0, 12, 24] {
        world
            .wait(0, &format!("POS_AA{number:02}USDT"), live(1))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_question_for_one_holding_is_logged() {
    let mut world = World::new().await;
    world.change(|bybit| {
        bybit.one = Some(reply(10_001, &json!({})));
        bybit.clients[0].linear.push(position("GONEUSDT", "1", 1));
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| {
        bybit.clients[0].linear.pop();
    });
    world.wait(0, "POS_GONEUSDT", CLOSED).await;
    world.wait_logged("POS_GONEUSDT is not listed, and").await;
    world.check_log();
}

/// Nobody can tell whether it is gone, if the question for it has no answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_holding_without_an_answer_is_stale() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|bybit| {
        bybit.one = Some(reply(10_016, &json!({})));
        bybit.clients[0].linear.remove(0);
        bybit.clients[0].funding.clear();
    });
    world.wait(0, "POS_BTCUSDT", stale(5)).await;
    world.wait(0, "CASH_FUND_ETH", stale(2)).await;
    world.wait_asked(LINEAR, 4).await;
    assert_eq!(world.see(0, "POS_BTCUSDT"), stale(5));
    assert_eq!(world.see(0, "POS_ETHUSDT"), live(-7));
    world.change(|bybit| bybit.one = None);
    world.wait(0, "POS_BTCUSDT", CLOSED).await;
    world.wait(0, "CASH_FUND_ETH", CLOSED).await;
    world.check_log();
}

/// A position that a message opens between two currencies is not missing in the load.
#[tokio::test(flavor = "multi_thread")]
async fn a_load_is_as_old_as_its_first_answer() {
    let world = World::new().await;
    let shared = Arc::new(world.shared("mainnet", [true, true]));
    let login = shared.settings.logins[0].clone();
    let credentials = Credentials::load(&login.key, &EXCHANGE).unwrap();
    let api = Api::new(Arc::clone(&shared), &login, credentials).unwrap();
    let currencies = ["USDC", "USDT"];
    let load = crate::load::load_positions(&api, Category::Linear, &currencies, false);
    let loaded = load.await.unwrap();
    let answered = world.times(POSITIONS.path);
    assert_eq!(answered.len(), 2);
    assert!(loaded.asked.into_std() <= answered[0]);
}

#[test]
fn the_waits_are_those_of_the_guide() {
    let seconds = |wait: Duration| wait.as_secs();
    assert_eq!((seconds(PACE.trading), seconds(PACE.funding)), (10, 60));
    assert_eq!((seconds(PACE.gap), seconds(PACE.check)), (5, 30));
    assert_eq!(seconds(PACE.longest_trust), 900);
    assert_eq!((seconds(PACE.patience), seconds(PACE.proofs)), (10, 5));
}

#[test]
fn the_examples_can_be_read() {
    let deploy = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
    let settings = Settings::load(
        &deploy.join("hw-adapter-bybit-priv.example.toml"),
        &EXCHANGE,
    );
    assert_eq!(settings.unwrap().logins.len(), 1);
    let accounts = deploy.join("hw-adapter-bybit-priv.accounts.example.toml");
    Directory::load(&accounts, &EXCHANGE).unwrap();
    // A copy, because git does not keep who may read a file.
    let key = fs::read_to_string(deploy.join("hw-adapter-bybit-priv.key.example.toml")).unwrap();
    let folder = Folder::new();
    let source = KeySource::File(folder.write("key.toml", &key));
    Credentials::load(&source, &EXCHANGE).unwrap();
}
