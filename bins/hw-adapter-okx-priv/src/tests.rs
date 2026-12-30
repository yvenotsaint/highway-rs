//! The whole program against an invented OKX on this computer.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once, PoisonError};
use std::time::Duration;

use hw_crypto_priv::test_support::{Asked, FakeExchange, FakeStream, Hub, Reply, Seen};
use hw_crypto_priv::{Call, Credentials, KeySource};
use hw_types::account::account_status;
use hw_types::complete_load::{CASH, POSITIONS as ALL_POSITIONS};
use hw_types::keys::{KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_POS_CURRENT, KEY_STATUS};
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use super::*;
use crate::api::{BALANCE, CONFIG, FUNDING, INSTRUMENTS, POSITIONS};

/// Everything happens at once, but in the same order as usual.
pub(crate) const FAST: Pace = Pace {
    beat: Duration::from_millis(10),
    check: Duration::from_millis(200),
    longest_trust: Duration::from_secs(600),
    trading: Duration::from_millis(700),
    followed: Duration::from_millis(700),
    funding: Duration::from_millis(700),
    gap: Duration::from_millis(50),
    start: Duration::from_millis(1),
    longest_gap: Duration::from_secs(5),
    longest_unseen: Duration::from_secs(600),
    stream_retry: [
        Duration::from_millis(50),
        Duration::from_millis(500),
        Duration::from_secs(600),
    ],
};
/// Only what the stream asks for is loaded while it runs.
const FOLLOW: Pace = Pace {
    followed: Duration::from_secs(600),
    longest_gap: Duration::from_secs(2),
    ..FAST
};
const UIDS: [&str; 3] = [
    "700000000000000001",
    "700000000000000002",
    "799999999999999999",
];
const UNIT: i64 = 100_000_000;
/// Amounts that are easy to find in any output.
const AMOUNTS: [&str; 2] = ["4242.4243", "6060.6061"];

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
    config: Value,
    positions: Vec<Value>,
    coins: Vec<Value>,
    funding: Vec<Value>,
}

pub(crate) struct Okx {
    clients: Vec<Client>,
    /// Instead of the answer to this path, for the key with this number.
    pub(crate) instead: Option<(&'static str, usize, Reply)>,
    is_demo: bool,
    /// So long OKX takes to answer.
    pub(crate) delay: Duration,
    /// How often `instead` was the answer.
    refusals: usize,
    /// Instead of the next answer to this path, for the key with this number.
    once: Option<(&'static str, usize, Reply)>,
    /// The connections of the stream that have subscribed, with the number of the key and the
    /// channels.
    streams: BTreeMap<usize, (usize, Vec<String>)>,
    has_snapshots: bool,
    /// The channels that have had their first snapshot, of each connection.
    begun: BTreeSet<(usize, &'static str)>,
    /// Instead of an accepted login.
    stream_code: Option<&'static str>,
    /// The stream lists this instead, for every key.
    stream_positions: Option<Vec<Value>>,
    /// The stream leaves out this coin.
    hidden_coin: &'static str,
    /// Every answer with the positions of the first key has another size and a newer time.
    is_moving: u64,
    asked: Vec<String>,
    signatures: Vec<String>,
}

fn reply(code: &str, data: &Value) -> Reply {
    let body = json!({"code": code, "msg": "HIDDEN text", "data": data}).to_string();
    Reply { status: 200, body }
}

fn exchange_ms() -> u64 {
    // Its clock is 10 s ahead of ours.
    hw_crypto::now_ns() / 1_000_000 + 10_000
}

fn position(id: &str, size: &str, time: u64) -> Value {
    json!({
        "instType": "SWAP", "instId": id, "mgnMode": "cross", "posSide": "net", "pos": size,
        "ccy": "USDT", "avgPx": AMOUNTS[0], "markPx": "1", "upl": "0", "liqPx": "", "lever": "5",
        "imr": "1", "margin": "", "mmr": "1", "uTime": time.to_string(),
    })
}

fn coin(name: &str, balance: &str) -> Value {
    json!({
        "ccy": name, "cashBal": balance, "eq": balance, "availBal": balance, "frozenBal": AMOUNTS[1],
        "liab": "", "interest": "", "imr": "", "mmr": "", "uTime": "1",
    })
}

fn client(number: usize) -> Client {
    Client {
        config: json!({
            "uid": UIDS[number], "acctLv": "2", "posMode": "net_mode", "perm": "read_only",
            "ip": "192.0.2.10", "type": "0", "stgyType": "0", "roleType": "0",
            "spotRoleType": "0",
        }),
        positions: vec![
            position("BTC-USDT-SWAP", "5", 1),
            position("ETH-USDT-SWAP", "-7", 1),
        ],
        coins: vec![coin("USDT", "100")],
        funding: vec![json!({"ccy": "ETH", "bal": "2", "availBal": "2", "frozenBal": "0"})],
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

/// Whether OKX would accept the request, computed from its own documentation.
fn is_signed(asked: &Asked, number: usize) -> bool {
    let time = asked.header("ok-access-timestamp");
    let text = format!("{time}GET{}", asked.path);
    let names = ["ok-access-key", "ok-access-passphrase", "ok-access-sign"];
    names.map(|name| asked.header(name).to_string()) == signed(number, &text)
}

impl Okx {
    fn answer(&mut self, asked: &Asked) -> Reply {
        assert_eq!(asked.method, "GET");
        std::thread::sleep(self.delay);
        self.asked.push(format!("{}?{}", asked.path, asked.query));
        if asked.path == "/api/v5/public/time" {
            return reply("0", &json!([{"ts": exchange_ms().to_string()}]));
        }
        if asked.path == INSTRUMENTS.path {
            assert_eq!(asked.query, "instType=SWAP");
            let row = |id| json!({"instType": "SWAP", "instId": id, "tickSz": "0.1"});
            let rows = ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"].map(row);
            return reply("0", &json!(rows));
        }
        self.signatures
            .push(asked.header("ok-access-sign").to_string());
        let is_known = |number: &usize| is_signed(asked, *number);
        let Some(number) = (0..self.clients.len()).find(is_known) else {
            return Reply {
                status: 401,
                ..reply("50113", &json!([]))
            };
        };
        assert_eq!(asked.header("x-simulated-trading") == "1", self.is_demo);
        let is_once = |(path, of, _): &(&str, usize, Reply)| (*path, *of) == (&asked.path, number);
        if self.once.as_ref().is_some_and(is_once) {
            return self.once.take().unwrap().2;
        }
        let instead = self.instead.as_ref();
        if let Some((.., reply)) = instead.filter(|(p, n, _)| (*p, *n) == (&asked.path, number)) {
            self.refusals += 1;
            return reply.clone();
        }
        if asked.path == POSITIONS.path && number == 0 && self.is_moving > 0 {
            self.is_moving += 1;
            let size = self.is_moving.to_string();
            self.clients[0].positions[0] = position("BTC-USDT-SWAP", &size, self.is_moving);
        }
        let client = &self.clients[number];
        let data = match &asked.path {
            path if path == CONFIG.path => json!([client.config]),
            path if path == POSITIONS.path => json!(client.positions),
            path if path == FUNDING.path => json!(client.funding),
            path => {
                assert_eq!(path, BALANCE.path);
                let time = exchange_ms().to_string();
                json!([{"uTime": time, "totalEq": "100", "details": client.coins}])
            }
        };
        reply("0", &data)
    }

    /// A text that has come on the stream.
    fn hear(&mut self, connection: usize, text: &str) -> Vec<String> {
        if text == "ping" {
            return vec!["pong".to_string()];
        }
        let command: Value = serde_json::from_str(text).unwrap();
        let first = &command["args"][0];
        if command["op"] == "login" {
            let of = |name: &str| first[name].as_str().unwrap().to_string();
            self.signatures.push(of("sign"));
            let now = exchange_ms() / 1_000;
            assert!(of("timestamp").parse::<u64>().unwrap().abs_diff(now) <= 2);
            let text = format!("{}GET/users/self/verify", of("timestamp"));
            let sent = ["apiKey", "passphrase", "sign"].map(of);
            let number = (0..self.clients.len()).find(|number| sent == signed(*number, &text));
            if let Some(code) = self.stream_code.or(number.is_none().then_some("60009")) {
                return vec![json!({"event": "error", "code": code, "msg": "HIDDEN"}).to_string()];
            }
            self.streams
                .insert(connection, (number.unwrap(), Vec::new()));
            return vec![json!({"event": "login", "code": "0", "msg": ""}).to_string()];
        }
        assert_eq!(command["op"], "subscribe");
        let args = command["args"].as_array().unwrap();
        let (_, channels) = self.streams.get_mut(&connection).unwrap();
        *channels = args
            .iter()
            .map(|arg| arg["channel"].as_str().unwrap().to_string())
            .collect();
        let accepted = |arg| json!({"event": "subscribe", "arg": arg, "connId": "c"}).to_string();
        let mut answers: Vec<String> = args.iter().map(accepted).collect();
        let count = json!({"event": "channel-conn-count", "channel": "account", "connCount": "1"});
        answers.push(count.to_string());
        answers
    }

    /// What OKX sends every 5 seconds. The positions come on several pages. Without any, there is
    /// one empty snapshot after the subscription and then nothing: seen on the demo. That an
    /// account without coins is as silent is an assumption.
    fn snapshots(&mut self) -> Vec<(usize, String)> {
        let mut all = Vec::new();
        for (connection, (number, channels)) in &self.streams {
            let client = &self.clients[*number];
            let begun = &mut self.begun;
            let mut is_first = |channel| begun.insert((*connection, channel));
            let mut add = |channel: &str, page: usize, is_last: bool, data: Value| {
                let message = json!({
                    "arg": {"channel": channel, "uid": UIDS[*number]}, "eventType": "snapshot",
                    "curPage": page, "lastPage": is_last, "data": data,
                });
                if channels.iter().any(|other| other == channel) {
                    all.push((*connection, message.to_string()));
                }
            };
            let coins = client
                .coins
                .iter()
                .filter(|coin| coin["ccy"] != self.hidden_coin);
            let coins: Vec<&Value> = coins.collect();
            let time = exchange_ms().to_string();
            let account = json!([{"uTime": time, "totalEq": "100", "details": coins}]);
            if is_first("account") || !coins.is_empty() {
                add("account", 1, true, account);
            }
            let positions = self.stream_positions.as_ref().unwrap_or(&client.positions);
            if is_first("positions") && positions.is_empty() {
                add("positions", 1, true, json!([]));
            }
            for (index, position) in positions.iter().enumerate() {
                let page = index + 1;
                add(
                    "positions",
                    page,
                    page == positions.len(),
                    json!([position]),
                );
            }
        }
        all
    }
}

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static COUNT: Mutex<u32> = Mutex::new(0);
        let mut count = COUNT.lock().unwrap_or_else(PoisonError::into_inner);
        *count += 1;
        let name = format!("hw-okx-priv-{}-{count}", std::process::id());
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
pub(crate) struct World {
    pace: &'static Pace,
    /// The first account shows only balances.
    is_limited: bool,
    stream: Arc<FakeStream>,
    ticker: JoinHandle<()>,
    okx: Arc<Mutex<Okx>>,
    pub(crate) hubs: [Hub; 2],
    folder: Folder,
    server: FakeExchange,
    program: Option<JoinHandle<Result<()>>>,
}

impl World {
    pub(crate) async fn new() -> Self {
        static LOGGER: Once = Once::new();
        LOGGER.call_once(|| {
            log::set_logger(&LOG).unwrap();
            log::set_max_level(log::LevelFilter::Trace);
        });
        let okx = Arc::new(Mutex::new(Okx {
            clients: vec![client(0), client(1)],
            instead: None,
            is_demo: false,
            refusals: 0,
            once: None,
            delay: Duration::ZERO,
            streams: BTreeMap::new(),
            has_snapshots: true,
            begun: BTreeSet::new(),
            stream_code: None,
            stream_positions: None,
            hidden_coin: "",
            is_moving: 0,
            asked: Vec::new(),
            signatures: Vec::new(),
        }));
        let state = Arc::clone(&okx);
        let answer = move |asked: &Asked| state.lock().unwrap().answer(asked);
        let state = Arc::clone(&okx);
        let hear = move |connection, text: &str| state.lock().unwrap().hear(connection, text);
        let stream = Arc::new(FakeStream::start(hear).await.unwrap());
        let (state, sender) = (Arc::clone(&okx), Arc::clone(&stream));
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let mut okx = state.lock().unwrap();
                let messages = if okx.has_snapshots {
                    okx.snapshots()
                } else {
                    Vec::new()
                };
                for (connection, text) in messages {
                    sender.send(connection, &text);
                }
            }
        });
        Self {
            pace: &FAST,
            is_limited: false,
            stream,
            ticker,
            okx,
            hubs: [201, 202].map(|source| Hub::new(source).unwrap()),
            folder: Folder::new(),
            server: FakeExchange::start(answer).await.unwrap(),
            program: None,
        }
    }

    /// Start the program. `keys` says which logins have the right secret.
    async fn start(&mut self, network: &str, keys: [bool; 2]) {
        self.stop().await;
        let shared = self.shared(network, keys);
        self.program = Some(tokio::spawn(run(sessions(shared, self.pace).unwrap())));
    }

    /// The settings of the program, for the invented exchange.
    pub(crate) fn shared(&self, network: &str, keys: [bool; 2]) -> Shared {
        let account = |number: usize| {
            let (uid, owner) = (UIDS[number], number + 1);
            format!("[[account]]\ncode = \"{uid}\"\nowner = \"C{owner}\"\naccount = \"OK_1\"\n")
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
                "[[login]]\nname = \"a{number}\"\nregion = \"eea\"\nkey_file = \"{}\"\n\
                 shm_path = \"{}\"\nsource_id = {}\n",
                key.display(),
                hub.path().display(),
                201 + number
            ));
        }
        let config = self.folder.write("okx.toml", &text);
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
        }
    }

    pub(crate) fn change(&self, change: impl FnOnce(&mut Okx)) {
        change(&mut self.okx.lock().unwrap());
    }

    pub(crate) fn see(&mut self, number: usize, item: &str) -> Option<Seen> {
        let key = match item {
            "CASH_TOTAL_UTA_USD" => KEY_CASH_EQUITY,
            _ if item.starts_with("CASH") => KEY_CASH_CURRENT,
            _ => KEY_POS_CURRENT,
        };
        self.hubs[number].drain();
        let path = format!("PRIV.C{}.OK_1.{item}", number + 1);
        self.hubs[number].see(&path, key)
    }

    fn status(&mut self, number: usize) -> Option<Seen> {
        self.hubs[number].drain();
        let path = format!("PRIV.C{}.OK_1.ACCOUNT", number + 1);
        self.hubs[number].see(&path, KEY_STATUS)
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

    async fn wait_loaded(&mut self, number: usize) {
        for _ in 0..1_000 {
            self.hubs[number].drain();
            if self.hubs[number].complete() == Some(ALL_POSITIONS | CASH) {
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

    /// How often a path was asked for.
    pub(crate) fn asked(&self, call: &Call) -> usize {
        let okx = self.okx.lock().unwrap();
        let of_call = okx.asked.iter().filter(|text| text.starts_with(call.path));
        of_call.count()
    }

    /// The newest connection of a login that has subscribed.
    fn connection(&self, number: usize) -> Option<usize> {
        let okx = self.okx.lock().unwrap();
        let mut newest = okx.streams.iter().rev();
        let is_ready =
            |(of, channels): &(usize, Vec<String>)| *of == number && !channels.is_empty();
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

    /// Everything is loaded, and only the stream brings news from now on.
    async fn following() -> (Self, usize) {
        let mut world = Self::new().await;
        world.pace = &FOLLOW;
        world.start("mainnet", [true, true]).await;
        world.wait_loaded(0).await;
        world.wait_loaded(1).await;
        let connection = world.wait_connected(0, None).await;
        for _ in 0..50 {
            let before = [world.asked(&POSITIONS), world.asked(&BALANCE)];
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            if before == [world.asked(&POSITIONS), world.asked(&BALANCE)] {
                return (world, connection);
            }
        }
        panic!("the loads do not become less");
    }

    /// Send a change of a position to the first login.
    fn send_position(&self, connection: usize, row: &Value) {
        let message = json!({
            "arg": {"channel": "positions", "uid": "7000***", "instType": "ANY"},
            "eventType": "event_update", "data": [row],
        });
        self.stream.send(connection, &message.to_string());
    }

    /// No key, signature, whole account number or text of the exchange may be in the log.
    fn check_log(&self) {
        assert!(!logged("HIDDEN"));
        // As sent, and as published.
        for amount in AMOUNTS {
            assert!(
                !logged(amount) && !logged(&amount.replace('.', "")),
                "{amount}"
            );
        }
        assert!(UIDS.iter().all(|uid| !logged(uid)));
        let okx = self.okx.lock().unwrap();
        assert!(!okx.signatures.is_empty());
        assert!(okx.signatures.iter().all(|s| s.len() == 44 && !logged(s)));
    }
}

impl Drop for World {
    fn drop(&mut self) {
        self.ticker.abort();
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
            ("POS_BTC-USDT-SWAP", 5),
            ("POS_ETH-USDT-SWAP", -7),
            ("CASH_UTA_USDT", 100),
            ("CASH_FUND_ETH", 2),
            ("CASH_TOTAL_UTA_USD", 100),
        ] {
            assert_eq!(world.see(number, item), live(size), "{item}");
        }
    }
    world.change(|okx| {
        let client = &mut okx.clients[0];
        client.positions = vec![
            position("BTC-USDT-SWAP", "6", 2),
            position("SOL-USDT-SWAP", "1", 2),
        ];
        client.coins.clear();
        client.funding.clear();
    });
    world.wait(0, "POS_BTC-USDT-SWAP", live(6)).await;
    world.wait(0, "POS_SOL-USDT-SWAP", live(1)).await;
    for gone in ["POS_ETH-USDT-SWAP", "CASH_UTA_USDT", "CASH_FUND_ETH"] {
        world.wait(0, gone, CLOSED).await;
        assert_ne!(world.see(1, gone), CLOSED);
    }
    // One list was enough for both logins.
    let okx = world.okx.lock().unwrap();
    let lists = okx
        .asked
        .iter()
        .filter(|path| path.starts_with(INSTRUMENTS.path));
    assert_eq!(lists.count(), 1);
    drop(okx);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_key_or_an_unknown_account_does_not_disturb_the_other_login() {
    let mut world = World::new().await;
    world.start("mainnet", [false, true]).await;
    world.wait_loaded(1).await;
    world
        .wait_logged("does not accept this key here, code 50113")
        .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);

    world.change(|okx| okx.clients[0].config["uid"] = json!(UIDS[2]));
    world.start("mainnet", [true, true]).await;
    world
        .wait_logged("the accounts file lacks the account of this key")
        .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_gets_more_rights_is_not_used_any_more() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.change(|okx| okx.clients[0].config["perm"] = json!("read_only,trade"));
    world.wait(0, "POS_BTC-USDT-SWAP", stale(5)).await;
    assert_eq!(world.see(0, "CASH_FUND_ETH"), stale(2));
    assert_eq!(world.see(1, "POS_BTC-USDT-SWAP"), live(5));
    assert_eq!(world.hubs[0].complete(), None);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_never_closes_anything() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let busy = reply("50001", &json!([]));
    world.change(|okx| {
        okx.instead = Some((POSITIONS.path, 0, busy));
        okx.clients[0].positions.clear();
    });
    world
        .wait_logged("account/positions: failed with status 200 and code 50001")
        .await;
    // Not older than allowed, so still live.
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));
    // Really empty: gone after two answers.
    world.change(|okx| okx.instead = None);
    world.wait(0, "POS_BTC-USDT-SWAP", CLOSED).await;
    world.check_log();
}

/// The new positions come long before the program can know of the new mode. Each row says itself
/// what it is, so everything is right already.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_mode_of_the_account_loads_everything_again() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    let side = |id, side: &str, size| {
        let mut row = position(id, size, 2);
        row["posSide"] = json!(side);
        row
    };
    let busy = reply("50001", &json!([]));
    world.change(|okx| {
        okx.instead = Some((CONFIG.path, 0, busy));
        okx.clients[0].config["posMode"] = json!("long_short_mode");
        okx.clients[0].positions = vec![
            side("BTC-USDT-SWAP", "long", "5"),
            side("BTC-USDT-SWAP", "short", "3"),
        ];
    });
    let expected = [
        ("POS_BTC-USDT-SWAP_L", live(5)),
        ("POS_BTC-USDT-SWAP_S", live(-3)),
        ("POS_BTC-USDT-SWAP", CLOSED),
        ("POS_ETH-USDT-SWAP", CLOSED),
        ("CASH_UTA_USDT", live(100)),
    ];
    for (item, seen) in expected {
        world.wait(0, item, seen).await;
    }
    let notice = "the mode of the account has changed";
    assert!(!logged(notice));

    // Now it hears of the mode, and begins anew with a new connection.
    world.change(|okx| okx.instead = None);
    world.wait_logged(notice).await;
    world.wait_connected(0, Some(first)).await;
    for (item, seen) in expected {
        world.wait(0, item, seen).await;
    }
    assert_eq!(world.see(1, "POS_BTC-USDT-SWAP"), live(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_either_side_loses_nothing() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.hubs[0].restart().unwrap();
    world.wait(0, "POS_BTC-USDT-SWAP", live(5)).await;

    world.stop().await;
    world.change(|okx| {
        okx.clients[0].positions.remove(0);
    });
    world.hubs[0].restart().unwrap();
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    // Not mentioned, so `hw-core` closes what it has from before.
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), None);
    assert_eq!(world.see(0, "POS_ETH-USDT-SWAP"), live(-7));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_demo_key_needs_no_address_but_says_that_it_is_one() {
    let mut world = World::new().await;
    world.change(|okx| {
        okx.is_demo = true;
        okx.clients[0].config["ip"] = json!("");
    });
    world.start("demo", [true, true]).await;
    world.wait_loaded(0).await;
    world.check_log();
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
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));
    world.program = Some(first);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stream_brings_changes_without_loads() {
    let (mut world, connection) = World::following().await;
    let loads = world.asked(&POSITIONS);
    world.change(|okx| {
        okx.has_snapshots = false;
        okx.clients[0].positions = vec![position("BTC-USDT-SWAP", "6", 3)];
    });
    world.send_position(connection, &position("BTC-USDT-SWAP", "6", 3));
    world.wait(0, "POS_BTC-USDT-SWAP", live(6)).await;
    // An older message changes nothing, and a size of 0 closes at once.
    world.send_position(connection, &position("BTC-USDT-SWAP", "9", 2));
    world.send_position(connection, &position("SOL-USDT-SWAP", "1", 3));
    world.wait(0, "POS_SOL-USDT-SWAP", live(1)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(6));
    world.send_position(connection, &position("SOL-USDT-SWAP", "0", 4));
    world.wait(0, "POS_SOL-USDT-SWAP", CLOSED).await;
    world.send_position(connection, &position("SOL-USDT-SWAP", "1", 3));
    world.send_position(connection, &position("ETH-USDT-SWAP", "0", 4));
    world.wait(0, "POS_ETH-USDT-SWAP", CLOSED).await;
    assert_eq!(world.see(0, "POS_SOL-USDT-SWAP"), CLOSED);
    assert_eq!(world.see(1, "POS_ETH-USDT-SWAP"), live(-7));
    assert_eq!(world.asked(&POSITIONS), loads);
    world.check_log();
}

/// Options that expire just disappear, and the stream never lists some coins.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_stream_lacks_is_closed_only_if_loads_lack_it_too() {
    let (mut world, _) = World::following().await;
    let loads = world.asked(&BALANCE);
    world.change(|okx| okx.hidden_coin = "USDT");
    while world.asked(&BALANCE) == loads {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    // Not asked for again and again. Both logins have asked once, maybe twice if a load was
    // just running.
    assert!(world.asked(&BALANCE) <= loads + 4);

    world.change(|okx| {
        okx.clients[0].positions.remove(0);
    });
    world.wait(0, "POS_BTC-USDT-SWAP", CLOSED).await;
    assert_eq!(world.see(0, "POS_ETH-USDT-SWAP"), live(-7));
    assert_eq!(world.see(1, "POS_BTC-USDT-SWAP"), live(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn values_stay_live_over_a_lost_connection() {
    let (mut world, first) = World::following().await;
    let loads = world.asked(&POSITIONS);
    world.stream.cut(first);
    let second = world.wait_connected(0, Some(first)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));
    // What happened in between came with a load or the first snapshot.
    while world.asked(&POSITIONS) == loads {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // OKX says that it will close the connection.
    let notice = json!({"event": "notice", "code": "64008", "msg": "HIDDEN"});
    world.stream.send(second, &notice.to_string());
    let third = world.wait_connected(0, Some(second)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));

    // Messages that make no sense, or are about somebody else, are not used.
    let other = json!({
        "arg": {"channel": "positions", "uid": UIDS[1]}, "eventType": "event_update",
        "data": [position("BTC-USDT-SWAP", "8", 9)],
    });
    world.stream.send(third, &other.to_string());
    let fourth = world.wait_connected(0, Some(third)).await;
    world.stream.send(fourth, "{\"data\": 5}");
    let fifth = world.wait_connected(0, Some(fourth)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));
    // The other login has kept its connection all the time.
    assert!(world
        .connection(1)
        .is_some_and(|connection| connection < second));

    world.change(|okx| okx.clients[0].positions[0] = position("BTC-USDT-SWAP", "6", 10));
    world.wait(0, "POS_BTC-USDT-SWAP", live(6)).await;
    assert!(world.connection(0) >= Some(fifth));
    world.check_log();
}

/// OKX repeats only what there is, so silence is no fault here.
#[tokio::test(flavor = "multi_thread")]
async fn an_account_without_anything_keeps_its_connection() {
    let mut world = World::new().await;
    world.pace = &FOLLOW;
    world.change(|okx| {
        okx.clients[0].positions.clear();
        okx.clients[0].coins.clear();
    });
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    tokio::time::sleep(FOLLOW.longest_gap * 3).await;
    assert_eq!(world.connection(0), Some(first));
    assert_eq!(world.see(0, "CASH_TOTAL_UTA_USD"), live(100));

    // The first position, and it comes on the same connection.
    world.change(|okx| okx.clients[0].positions = vec![position("BTC-USDT-SWAP", "5", 1)]);
    world.wait(0, "POS_BTC-USDT-SWAP", live(5)).await;
    tokio::time::sleep(FOLLOW.longest_gap * 2).await;
    assert_eq!(world.connection(0), Some(first));
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_end_of_the_last_position_keeps_the_connection() {
    let (mut world, first) = World::following().await;
    // The worst case: not even a message that it has closed.
    world.change(|okx| okx.clients[0].positions.clear());
    for symbol in ["BTC", "ETH"] {
        let item = format!("POS_{symbol}-USDT-SWAP");
        world.wait(0, &item, CLOSED).await;
    }
    tokio::time::sleep(FOLLOW.longest_gap * 3).await;
    assert_eq!(world.connection(0), Some(first));
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
}

/// The stream was silent for good reason, and then says nothing about the first position.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_is_deaf_for_the_first_position_is_given_up() {
    let mut world = World::new().await;
    world.pace = &FOLLOW;
    world.change(|okx| okx.clients[0].positions.clear());
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    tokio::time::sleep(FOLLOW.longest_gap * 2).await;
    assert_eq!(world.connection(0), Some(first));
    world.change(|okx| {
        okx.stream_positions = Some(Vec::new());
        okx.clients[0].positions = vec![position("BTC-USDT-SWAP", "5", 1)];
    });
    world.wait(0, "POS_BTC-USDT-SWAP", live(5)).await;
    world.wait_connected(0, Some(first)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));
}

/// The connection answers pings, but its data has stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_without_snapshots_is_given_up() {
    let (mut world, first) = World::following().await;
    world.change(|okx| {
        okx.has_snapshots = false;
        okx.clients[0].positions[0] = position("BTC-USDT-SWAP", "6", 2);
    });
    world.wait(0, "POS_BTC-USDT-SWAP", live(6)).await;
    world.wait_connected(0, Some(first)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_differs_from_the_loads_is_given_up() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    // The same time of the last change, but another size.
    let wrong = vec![
        position("BTC-USDT-SWAP", "4", 1),
        position("ETH-USDT-SWAP", "-7", 1),
    ];
    world.change(|okx| okx.stream_positions = Some(wrong));
    world.wait_connected(0, Some(first)).await;
    world.change(|okx| okx.stream_positions = None);
    world.wait(0, "POS_BTC-USDT-SWAP", live(5)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_stream_the_loads_are_enough() {
    let mut world = World::new().await;
    world.pace = &FOLLOW;
    world.change(|okx| okx.stream_code = Some("60009"));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_loaded(1).await;
    world.change(|okx| okx.clients[0].positions[0] = position("BTC-USDT-SWAP", "6", 2));
    world.wait(0, "POS_BTC-USDT-SWAP", live(6)).await;
    // A refused login is not repeated soon.
    assert_eq!(world.stream.count(), 2);
    world.check_log();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_for_limits_does_not_subscribe_to_positions() {
    let mut world = World::new().await;
    world.is_limited = true;
    world.start("mainnet", [true, true]).await;
    let limited = world.wait_connected(0, None).await;
    let full = world.wait_connected(1, None).await;
    world.wait(0, "CASH_UTA_USDT", live(100)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), None);
    let okx = world.okx.lock().unwrap();
    assert_eq!(okx.streams[&limited].1, ["account"]);
    assert_eq!(okx.streams[&full].1, ["account", "positions"]);
}

/// The stream still has news, but cannot tell whether something has expired.
#[tokio::test(flavor = "multi_thread")]
async fn without_loads_only_what_the_stream_lacks_is_stale() {
    const BLIND: Pace = Pace {
        longest_unseen: Duration::from_secs(1),
        ..FAST
    };
    let mut world = World::new().await;
    world.pace = &BLIND;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.wait_connected(0, None).await;
    let busy = reply("50001", &json!([]));
    world.change(|okx| {
        okx.instead = Some((POSITIONS.path, 0, busy));
        okx.clients[0].positions.remove(1);
    });
    world.wait(0, "POS_ETH-USDT-SWAP", stale(-7)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), live(5));
}

/// ASSUMED: a missing right is told for each call, and account/config still answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_right_for_one_call_holds_only_that_part() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let refused = reply("50120", &json!([]));
    world.change(|okx| okx.instead = Some((POSITIONS.path, 0, refused)));
    world.wait(0, "POS_BTC-USDT-SWAP", stale(5)).await;
    // The rest of the account goes on.
    world.change(|okx| okx.clients[0].funding[0]["bal"] = json!("3"));
    world.wait(0, "CASH_FUND_ETH", live(3)).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), live(100));
    let incomplete = Some(Seen::Live(account_status::INCOMPLETE));
    assert_eq!(world.status(0), incomplete);
    // It is not asked for again soon, and the stream does not bring it back.
    let refusals = world.okx.lock().unwrap().refusals;
    tokio::time::sleep(FAST.trading * 3).await;
    assert_eq!(world.okx.lock().unwrap().refusals, refusals);
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), stale(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_of_the_configuration_stops_the_account() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|okx| okx.instead = Some((CONFIG.path, 0, reply("50120", &json!([])))));
    world.wait(0, "CASH_FUND_ETH", stale(2)).await;
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), stale(5));
}

/// A refused key is refused for everything, whichever call says it first.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_key_on_a_load_stops_the_account() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|okx| okx.instead = Some((POSITIONS.path, 0, reply("50113", &json!([])))));
    world.wait(0, "CASH_FUND_ETH", stale(2)).await;
    assert_eq!(world.see(0, "CASH_UTA_USDT"), stale(100));
    assert_eq!(world.see(0, "POS_BTC-USDT-SWAP"), stale(5));
}

/// A change that is newer than what is known can still be on its way.
#[tokio::test(flavor = "multi_thread")]
async fn newer_changes_in_the_loads_do_not_restart_the_stream() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    // The stream goes on with the old positions, which count no more.
    let old = vec![
        position("BTC-USDT-SWAP", "5", 1),
        position("ETH-USDT-SWAP", "-7", 1),
    ];
    world.change(|okx| {
        okx.stream_positions = Some(old);
        okx.is_moving = 5;
    });
    let asked = world.asked(&POSITIONS);
    while world.asked(&POSITIONS) < asked + 10 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(world.connection(0), Some(first));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_repeats_an_ended_position_is_opened_again() {
    let mut world = World::new().await;
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let first = world.wait_connected(0, None).await;
    let both = world.okx.lock().unwrap().clients[0].positions.clone();
    world.change(|okx| {
        okx.stream_positions = Some(both);
        okx.clients[0].positions.remove(1);
    });
    world.wait(0, "POS_ETH-USDT-SWAP", CLOSED).await;
    world.wait_connected(0, Some(first)).await;
    assert_eq!(world.see(0, "POS_ETH-USDT-SWAP"), CLOSED);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_of_the_real_network_without_an_address_is_refused() {
    let mut world = World::new().await;
    world.change(|okx| okx.clients[0].config["ip"] = json!(""));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(1).await;
    world
        .wait_logged("the key is valid from every address")
        .await;
    world.hubs[0].drain();
    assert_eq!(world.hubs[0].holdings().count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_answer_without_a_position_does_not_close_it() {
    let mut world = World::new().await;
    // Without a stream, only the loads count.
    world.change(|okx| okx.stream_code = Some("60009"));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    world.change(|okx| okx.once = Some((POSITIONS.path, 0, reply("0", &json!([])))));
    while world.okx.lock().unwrap().once.is_some() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for _ in 0..100 {
        assert_eq!(world.see(0, "POS_ETH-USDT-SWAP"), live(-7));
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
}

/// ASSUMED: OKX can send a balance without `totalEq`.
#[tokio::test(flavor = "multi_thread")]
async fn a_balance_without_a_total_makes_the_total_stale() {
    let mut world = World::new().await;
    world.change(|okx| okx.stream_code = Some("60009"));
    world.start("mainnet", [true, true]).await;
    world.wait_loaded(0).await;
    let data = json!([{"uTime": exchange_ms().to_string(), "details": [coin("USDT", "100")]}]);
    world.change(|okx| okx.instead = Some((BALANCE.path, 0, reply("0", &data))));
    world.wait(0, "CASH_TOTAL_UTA_USD", stale(100)).await;
}

#[test]
fn the_examples_can_be_read() {
    let deploy = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
    let settings = Settings::load(&deploy.join("hw-adapter-okx-priv.example.toml"), &EXCHANGE);
    assert_eq!(settings.unwrap().logins.len(), 1);
    let accounts = deploy.join("hw-adapter-okx-priv.accounts.example.toml");
    Directory::load(&accounts, &EXCHANGE).unwrap();
    // A copy, because git does not keep who may read a file.
    let key = fs::read_to_string(deploy.join("hw-adapter-okx-priv.key.example.toml")).unwrap();
    let folder = Folder::new();
    let source = KeySource::File(folder.write("key.toml", &key));
    Credentials::load(&source, &EXCHANGE).unwrap();
}
