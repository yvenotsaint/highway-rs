//! The whole program against an invented Bybit on this computer.

use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once, PoisonError};
use std::time::Duration;

use hw_crypto_priv::test_support::{Asked, FakeExchange, Hub, Reply, Seen};
use hw_crypto_priv::{Credentials, KeySource};
use hw_types::complete_load::{CASH, POSITIONS as ALL_POSITIONS};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_POS_CURRENT};
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use super::*;
use crate::api::{ACCOUNT, CONTRACTS, FUNDING, KEY, POSITIONS, UNIFIED};

/// Everything happens at once, but in the same order as usual.
const FAST: Pace = Pace {
    beat: Duration::from_millis(10),
    check: Duration::from_millis(200),
    longest_trust: Duration::from_secs(600),
    trading: Duration::from_millis(700),
    funding: Duration::from_millis(700),
    gap: Duration::from_millis(50),
    start: Duration::from_millis(1),
};
const UIDS: [u64; 3] = [70_000_001, 70_000_002, 79_999_999];
const UNIT: i64 = 100_000_000;

/// Everything that any test logs.
struct Log(Mutex<String>);

static LOG: Log = Log(Mutex::new(String::new()));

impl log::Log for Log {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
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
}

struct Bybit {
    clients: Vec<Client>,
    /// Instead of the answer to this path, for the key with this number.
    instead: Option<(&'static str, usize, Reply)>,
    /// The rows of one page of linear positions.
    page: usize,
    /// The currencies in the list of contracts. Without any, there is no list.
    currencies: Vec<&'static str>,
    asked: Vec<String>,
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

fn client(number: usize) -> Client {
    Client {
        key: json!({
            "readOnly": 1, "userID": UIDS[number], "uta": 1, "ips": ["192.0.2.10"],
            "isFixApi": false, "deadlineDay": -2, "permissions": {"ContractTrade": ["Position"]},
        }),
        account: json!({"unifiedMarginStatus": 5, "marginMode": "REGULAR_MARGIN"}),
        linear: vec![position("BTCUSDT", "5", 1), position("ETHUSDT", "-7", 1)],
        inverse: vec![position("BTCUSD", "300", 1)],
        options: vec![position("BTC-26MAR27-90000-C-USDT", "2", 1)],
        coins: vec![coin("USDT", "100")],
        funding: vec![json!({"coin": "ETH", "walletBalance": "2", "transferBalance": "2"})],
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
        let instead = self.instead.as_ref();
        if let Some((.., reply)) = instead.filter(|(p, n, _)| (*p, *n) == (&asked.path, number)) {
            return reply.clone();
        }
        let client = &self.clients[number];
        let result = match &asked.path {
            path if path == KEY.path => client.key.clone(),
            path if path == ACCOUNT.path => client.account.clone(),
            path if path == POSITIONS.path => self.positions(asked, client),
            path if path == FUNDING.path => json!({
                "accountType": parameter(asked, "accountType"),
                "memberId": client.key["userID"].to_string(), "balance": client.funding,
            }),
            path => {
                assert_eq!(path, UNIFIED.path);
                json!({"list": [{
                    "accountType": parameter(asked, "accountType"), "totalEquity": "100",
                    "coin": client.coins,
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
        let row = |currency: &&str| {
            json!({"symbol": format!("BTC{currency}"), "settleCoin": currency,
                   "priceFilter": {"tickSize": "0.1"}})
        };
        let rows: Vec<Value> = self.currencies.iter().map(row).collect();
        reply(
            0,
            &json!({"category": "linear", "nextPageCursor": "", "list": rows}),
        )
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
        if category != "linear" {
            assert_eq!(currency, "");
            return json!({"category": category, "nextPageCursor": "", "list": rows});
        }
        let is_asked = |row: &&Value| row["symbol"].as_str().unwrap().ends_with(currency);
        let rows: Vec<&Value> = rows.iter().filter(is_asked).collect();
        // Its cursors have percent signs.
        let start = parameter(asked, "cursor").trim_start_matches("X%2C");
        let start = start.parse().unwrap_or(0);
        let end = rows.len().min(start + self.page);
        let next = if end < rows.len() {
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
    bybit: Arc<Mutex<Bybit>>,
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
        let bybit = Arc::new(Mutex::new(Bybit {
            clients: vec![client(0), client(1)],
            instead: None,
            page: 200,
            currencies: vec!["USDT", "USDC"],
            asked: Vec::new(),
            signatures: Vec::new(),
        }));
        let state = Arc::clone(&bybit);
        let answer = move |asked: &Asked| state.lock().unwrap().answer(asked);
        Self {
            bybit,
            hubs: [201, 202].map(|source| Hub::new(source).unwrap()),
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
            format!("[[account]]\ncode = \"{uid}\"\nowner = \"C{owner}\"\naccount = \"BY_1\"\n")
        };
        let accounts = [account(0), account(1)].concat();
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
        let shared = shared.at(self.server.host());
        self.program = Some(tokio::spawn(run(sessions(shared, &FAST).unwrap())));
    }

    /// It has given back its rings afterwards.
    async fn stop(&mut self) {
        if let Some(program) = self.program.take() {
            program.abort();
            assert!(program.await.unwrap_err().is_cancelled());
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

    fn asked(&self) -> Vec<String> {
        self.bybit.lock().unwrap().asked.clone()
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
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    let html = Reply {
        status: 403,
        body: "<html>HIDDEN</html>".to_string(),
    };
    world.change(|bybit| bybit.instead = Some((UNIFIED.path, 0, html)));
    world
        .wait_logged("Bybit blocks this address, code 403")
        .await;
    // Those that were on their way may still come.
    tokio::time::sleep(Duration::from_millis(500)).await;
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
