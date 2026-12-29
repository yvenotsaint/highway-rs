//! All parts together: a small adapter for an invented exchange, and what can go wrong with it.

use std::fs;
use std::io::Write as _;
use std::num::NonZeroU32;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once, PoisonError};
use std::time::Duration;

use hw_publisher::Publisher;
use hw_types::complete_load::POSITIONS;
use hw_types::keys::{KEY_POS_CURRENT, KEY_QTY_DECIMALS};
use hw_types::Names;
use serde_json::{json, Value};
use tokio::time::{timeout, Instant};

use crate::test_support::{Asked, FakeExchange, Hub, Reply, Seen};
use crate::*;

const EXCHANGE: Exchange = Exchange {
    name: "invented",
    account_mark: "IV_",
    regions: &["global"],
    has_passphrase: true,
    has_ed25519: false,
};
const TIME: Call = call("/time");
const ACCOUNT: Call = call("/account");
const POSITIONS_CALL: Call = call("/positions");
const BAN: Refusal = Refusal {
    status: 418,
    least: Duration::from_secs(120),
};
/// How far the clock of the exchange is ahead.
const AHEAD_MS: u64 = 10_000;
/// The exchange refuses a signature that is older or newer.
const VALID_MS: u64 = 5_000;
/// All numbers of accounts, which must not be in the log as a whole.
const CODES: [&str; 3] = ["70000001", "70000002", "79999999"];

const fn call(path: &'static str) -> Call {
    Call { path, weight: 1 }
}

/// Everything that any test of this crate logs.
struct Log(Mutex<String>);

static LOG: Log = Log(Mutex::new(String::new()));

impl log::Log for Log {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        note(&format!("{} {}", record.target(), record.args()));
    }

    fn flush(&self) {}
}

fn note(text: &str) {
    let mut all = LOG.0.lock().unwrap_or_else(PoisonError::into_inner);
    all.push_str(text);
    all.push('\n');
}

fn logged(text: &str) -> bool {
    let all = LOG.0.lock().unwrap_or_else(PoisonError::into_inner);
    all.contains(text)
}

/// What the exchange has for one key.
#[derive(Clone)]
struct Client {
    code: &'static str,
    rights: Value,
    /// Symbol, mark, side and size.
    positions: Vec<(&'static str, u64, &'static str, &'static str)>,
}

struct Exchanges {
    clients: Vec<Client>,
    /// Instead of the answer to a request for this path and query.
    instead: Option<(&'static str, &'static str, Reply)>,
    asked: usize,
    signatures: Vec<String>,
}

type Shared = Arc<Mutex<Exchanges>>;

fn ok(body: &Value) -> Reply {
    let (status, body) = (200, body.to_string());
    Reply { status, body }
}

fn exchange_ms() -> u64 {
    hw_crypto::now_ns() / 1_000_000 + AHEAD_MS
}

impl Exchanges {
    fn answer(&mut self, asked: &Asked) -> Reply {
        self.asked += 1;
        assert_eq!(asked.method, "GET");
        if asked.path != TIME.path {
            self.signatures.push(asked.header("x-sign").to_string());
        }
        let special = self.instead.as_ref();
        if let Some((.., reply)) =
            special.filter(|(path, query, _)| *path == asked.path && asked.query.contains(query))
        {
            return reply.clone();
        }
        if asked.path == TIME.path {
            return ok(&json!({ "now": exchange_ms() }));
        }
        let known = (1..)
            .zip(&self.clients)
            .find(|(number, _)| is_signed(asked, *number));
        let Some((_, client)) = known else {
            return ok(&json!({ "code": "invalid key" }));
        };
        if asked.path == ACCOUNT.path {
            return ok(&json!({ "code": "0", "account": client.code, "rights": client.rights }));
        }
        let page: usize = asked.query.trim_start_matches("page=").parse().unwrap();
        let rows = client.positions.iter().skip(page * 2).take(2);
        let rows = rows.map(|(s, mark, side, size)| json!([s, mark.to_string(), side, size]));
        let has_more = client.positions.len() > (page + 1) * 2;
        ok(&json!({ "code": "0", "rows": rows.collect::<Vec<_>>(), "more": has_more }))
    }
}

/// Whether the request has the key, passphrase and signature of a login, and in time.
fn is_signed(asked: &Asked, number: u16) -> bool {
    let time = asked.header("x-time");
    let folder = Folder::new();
    let source = KeySource::File(folder.key(number, true));
    let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
    let signature = credentials
        .signer()
        .sign(&format!("{time}{}?{}", asked.path, asked.query));
    let passphrase = credentials.passphrase().unwrap().expose();
    let late = time
        .parse()
        .map_or(u64::MAX, |time| exchange_ms().abs_diff(time));
    asked.header("x-key") == credentials.key().expose()
        && asked.header("x-passphrase") == passphrase
        && asked.header("x-sign") == signature.to_hex()
        && late < VALID_MS
}

/// A folder for the files of one test.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static COUNT: Mutex<u32> = Mutex::new(0);
        let mut count = COUNT.lock().unwrap_or_else(PoisonError::into_inner);
        *count += 1;
        let name = format!("hw-crypto-priv-all-{}-{count}", std::process::id());
        let path = std::env::temp_dir().join(name);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        let mut options = fs::OpenOptions::new();
        let file = options.write(true).create(true).truncate(true).mode(0o600);
        file.open(&path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
        path
    }

    /// The key file of a login. The words are easy to find in any output.
    fn key(&self, number: u16, is_right: bool) -> PathBuf {
        let secret = if is_right {
            "HIDDEN-SECRET"
        } else {
            "HIDDEN-WRONG"
        };
        let text = format!(
            "key = \"HIDDEN-KEY-{number}\"\nsecret = \"{secret}-{number}\"\n\
             passphrase = \"HIDDEN-PASSPHRASE-{number}\"\n"
        );
        self.write(&format!("key{number}.toml"), &text)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Contracts;

impl Part for Contracts {
    fn kind(self) -> Kind {
        Kind::Position
    }

    fn looks(self) -> u32 {
        1
    }

    fn longest_silence(self) -> Duration {
        Duration::from_secs(30)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Contract(String, Slot);

impl Holding for Contract {
    type Part = Contracts;

    fn part(&self) -> Contracts {
        Contracts
    }

    fn item(&self) -> String {
        position_item(&self.0, None, self.1, Margin::Cross)
    }

    fn names(&self) -> Names {
        let code = self.0.clone();
        Names {
            code,
            ..Names::default()
        }
    }
}

/// `None` if it is not known which holding this is.
fn read_row(row: &Value) -> Option<Row<Contract>> {
    let text = |index: usize| row.get(index)?.as_str();
    let side = match text(2)? {
        "long" => Slot::Long,
        "short" => Slot::Short,
        _ => return None,
    };
    let state = match size(text(3)?, 2) {
        Ok(Some(0)) => State::Closed,
        Ok(value @ Some(_)) => {
            State::Open(vec![(KEY_QTY_DECIMALS, Some(2)), (KEY_POS_CURRENT, value)])
        }
        Ok(None) | Err(BadNumber) => State::Unclear,
    };
    Some(Row {
        holding: Contract(text(0)?.to_string(), side),
        mark: text(1)?.parse().ok(),
        state,
    })
}

/// One login of the small adapter.
struct Adapter {
    name: &'static str,
    credentials: Credentials,
    rest: Rest,
    clock: ExchangeClock,
    directory: Arc<Directory>,
    ring: (PathBuf, u16),
    table: Option<Table<Contract>>,
}

impl Adapter {
    async fn ask(&self, call: &Call, query: &str) -> Result<Value, String> {
        let sign = || {
            let time = self.clock.now_ms().unwrap_or(0).to_string();
            let signer = self.credentials.signer();
            let signature = signer.sign(&format!("{time}{}?{query}", call.path));
            let passphrase = self.credentials.passphrase().map_or("", Secret::expose);
            Request::new(query)
                .header("x-key", self.credentials.key().expose())?
                .header("x-passphrase", passphrase)?
                .header("x-time", &time)?
                .header("x-sign", &signature.to_hex())
        };
        let answer = self
            .rest
            .get(call, sign)
            .await
            .map_err(|e| format!("{e} {e:?}"))?;
        if call.path == TIME.path {
            let time: Value = serde_json::from_slice(&answer.body).map_err(|e| e.to_string())?;
            let now = time["now"].as_u64().unwrap_or(0);
            let ahead = self.clock.set(now, answer.sent, answer.received);
            assert!((-11_000..-9_000).contains(&ahead.map_err(|e| e.to_string())?));
            return Ok(time);
        }
        let body: Value = serde_json::from_slice(&answer.body).map_err(|e| e.to_string())?;
        if answer.status == 200 && body["code"] == "0" {
            return Ok(body);
        }
        Err(format!(
            "refused with status {} and code {}",
            answer.status, body["code"]
        ))
    }

    async fn connect(&mut self) -> Result<(), String> {
        self.ask(&TIME, "").await?;
        let account = self.ask(&ACCOUNT, "").await?;
        if account["rights"] != json!(["read"]) {
            return Err("the key may do more than read".to_string());
        }
        let code = account["account"].as_str().unwrap_or("");
        let claimed = self.directory.claim(self.name, code);
        let account = claimed.map_err(|e| format!("{e} {e:?}"))?;
        let table = self.table.get_or_insert_with(|| {
            let out = Publisher::new(self.ring.0.clone(), self.ring.1);
            Table::new(self.name, account, out, &[Contracts])
        });
        table.begin();
        Ok(())
    }

    async fn load(&mut self) -> Result<Corrections, String> {
        let mut load = Load {
            asked: Instant::now(),
            rows: Vec::new(),
            is_whole: true,
        };
        for page in 0.. {
            let answer = self.ask(&POSITIONS_CALL, &format!("page={page}")).await?;
            for row in answer["rows"].as_array().ok_or("no rows")? {
                match read_row(row) {
                    Some(row) => load.rows.push(row),
                    None => load.is_whole = false,
                }
            }
            if answer["more"] == false {
                break;
            }
        }
        Ok(self
            .table
            .as_mut()
            .ok_or("no account")?
            .load(Contracts, load))
    }

    /// Connect and load. An error is logged, and then nothing is known any more.
    async fn run(&mut self) -> bool {
        let mut result = self.connect().await;
        if result.is_ok() {
            result = self.load().await.map(|_| ());
        }
        if let Err(problem) = &result {
            log::warn!("[{}] {problem}", self.name);
        }
        if let Some(table) = &mut self.table {
            if result.is_err() {
                table.lose();
            }
            table.service();
        }
        result.is_ok()
    }
}

struct World {
    exchange: Shared,
    server: FakeExchange,
    budget: Arc<Budget>,
    directory: Arc<Directory>,
    folder: Folder,
}

impl World {
    async fn new() -> Self {
        static LOGGER: Once = Once::new();
        LOGGER.call_once(|| {
            log::set_logger(&LOG).unwrap();
            log::set_max_level(log::LevelFilter::Trace);
        });
        let client = |code, positions| Client {
            code,
            rights: json!(["read"]),
            positions,
        };
        let first = vec![
            ("BTC", 1, "long", "1.5"),
            ("BTC", 1, "short", "-2"),
            ("ETH", 1, "long", "3"),
        ];
        let clients = vec![
            client(CODES[0], first),
            client(CODES[1], vec![("SOL", 1, "long", "4")]),
        ];
        let exchange = Arc::new(Mutex::new(Exchanges {
            clients,
            instead: None,
            asked: 0,
            signatures: Vec::new(),
        }));
        let state = Arc::clone(&exchange);
        let answer = move |asked: &Asked| state.lock().unwrap().answer(asked);
        let folder = Folder::new();
        let account = |code, number| {
            format!("[[account]]\ncode = \"{code}\"\nowner = \"C00{number}\"\naccount = \"IV_1\"\n")
        };
        let accounts = [account(CODES[0], 1), account(CODES[1], 2)].concat();
        let accounts = folder.write("accounts.toml", &accounts);
        let limit = NonZeroU32::new(1_000).unwrap();
        Self {
            exchange,
            server: FakeExchange::start(answer).await.unwrap(),
            budget: Arc::new(Budget::new(limit, Duration::from_secs(60))),
            directory: Arc::new(Directory::load(&accounts, &EXCHANGE).unwrap()),
            folder,
        }
    }

    fn adapter(&self, number: u16, is_right: bool, hub: &Hub) -> Adapter {
        let source = KeySource::File(self.folder.key(number, is_right));
        let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
        note(&format!("{credentials:?}"));
        Adapter {
            name: if number == 1 { "a1" } else { "a2" },
            credentials,
            rest: Rest::new(self.server.host(), Arc::clone(&self.budget), &[BAN]).unwrap(),
            clock: ExchangeClock::default(),
            directory: Arc::clone(&self.directory),
            ring: (hub.path().to_path_buf(), 200 + number),
            table: None,
        }
    }

    fn change(&self, change: impl FnOnce(&mut Exchanges)) {
        change(&mut self.exchange.lock().unwrap());
    }
}

fn hub(number: u16) -> Hub {
    Hub::new(200 + number).unwrap()
}

fn sizes(hub: &mut Hub, owner: u16, items: &[&str]) -> Vec<Option<Seen>> {
    hub.drain();
    let path = |item| format!("PRIV.C00{owner}.IV_1.POS_{item}");
    let sizes = items
        .iter()
        .map(|item| hub.see(&path(item), KEY_POS_CURRENT));
    sizes.collect()
}

const ITEMS: [&str; 3] = ["BTC_L", "BTC_S", "ETH_L"];

fn live(all: [i64; 3]) -> Vec<Option<Seen>> {
    all.map(|size| Some(Seen::Live(size))).to_vec()
}

fn stale(all: [i64; 3]) -> Vec<Option<Seen>> {
    all.map(|size| Some(Seen::Stale(Some(size)))).to_vec()
}

/// No key, passphrase, signature or whole account number may be in any output.
fn check_output(world: &World) {
    assert!(!logged("HIDDEN"), "a part of a key is in the log");
    for code in CODES {
        assert!(!logged(code), "an account number is in the log");
    }
    // Otherwise the search would prove nothing.
    assert!(logged("[a1] loaded") || logged("[a1] refused") || logged("[a1] the key"));
    world.change(|e| {
        assert!(!e.signatures.is_empty());
        let mut signatures = e.signatures.iter();
        assert!(signatures.all(|signature| signature.len() == 64 && !logged(signature)));
    });
}

#[tokio::test]
async fn an_account_is_loaded_over_several_pages_with_a_wrong_clock() {
    let (world, mut hub) = (World::new().await, hub(1));
    let mut adapter = world.adapter(1, true, &hub);
    assert!(adapter.run().await);
    assert_eq!(sizes(&mut hub, 1, &ITEMS), live([150, -200, 300]));
    assert_eq!(hub.complete(), Some(POSITIONS));

    // A message was lost: one is closed, one has changed.
    world.change(|e| e.clients[0].positions = vec![("BTC", 2, "long", "1")]);
    let corrections = adapter.load().await.unwrap();
    assert_eq!((corrections.sizes, corrections.closed), (1, 2));
    adapter.table.as_mut().unwrap().service();
    let closed = Some(Seen::Closed);
    assert_eq!(
        sizes(&mut hub, 1, &ITEMS),
        [Some(Seen::Live(100)), closed, closed]
    );
    check_output(&world);
}

#[tokio::test]
async fn a_key_that_may_do_more_than_read_publishes_nothing() {
    let (world, mut hub) = (World::new().await, hub(1));
    for rights in [
        json!(["read", "trade"]),
        json!(["read", "withdraw"]),
        json!(["read", "transfer"]),
        json!(["read", "something new"]),
        json!(["trade"]),
        json!([]),
        Value::Null,
    ] {
        world.change(|e| e.clients[0].rights = rights);
        assert!(!world.adapter(1, true, &hub).run().await);
    }
    hub.drain();
    assert_eq!(hub.holdings().count(), 0);
    check_output(&world);
}

#[tokio::test]
async fn an_account_that_is_unknown_or_changes_is_not_published() {
    let (world, mut first, mut second) = (World::new().await, hub(1), hub(2));
    world.change(|e| e.clients[1].code = CODES[2]);
    assert!(!world.adapter(2, true, &second).run().await);
    second.drain();
    assert_eq!(second.holdings().count(), 0);
    assert_eq!(world.directory.unknown_count(), 1);

    let mut adapter = world.adapter(1, true, &first);
    assert!(adapter.run().await);
    // The key belongs to the account of another client now.
    world.change(|e| e.clients[0].code = CODES[1]);
    assert!(!adapter.run().await);
    assert_eq!(sizes(&mut first, 1, &ITEMS), stale([150, -200, 300]));
    check_output(&world);
}

#[tokio::test]
async fn a_broken_key_does_not_disturb_the_other_login() {
    let (world, mut first, mut second) = (World::new().await, hub(1), hub(2));
    let mut broken = world.adapter(1, false, &first);
    let mut good = world.adapter(2, true, &second);
    let (is_broken_loaded, is_good_loaded) = tokio::join!(broken.run(), good.run());
    assert_eq!((is_broken_loaded, is_good_loaded), (false, true));
    first.drain();
    assert_eq!(first.holdings().count(), 0);
    assert_eq!(sizes(&mut second, 2, &["SOL_L"]), [Some(Seen::Live(400))]);
    assert_eq!(second.complete(), Some(POSITIONS));
    check_output(&world);
}

#[tokio::test]
async fn an_error_is_never_an_empty_account() {
    let (world, mut hub) = (World::new().await, hub(1));
    let mut adapter = world.adapter(1, true, &hub);
    let empty_with_error = json!({ "code": "50001", "rows": [], "more": false });
    let failure = Reply {
        status: 500,
        body: "{}".to_string(),
    };
    for (page, reply) in [
        ("page=1", failure.clone()),
        ("page=1", ok(&empty_with_error)),
        ("page=0", ok(&empty_with_error)),
        ("page=0", ok(&json!({ "code": "0" }))),
        ("page=0", ok(&json!("maintenance"))),
    ] {
        world.change(|e| e.instead = None);
        assert!(adapter.run().await);
        assert_eq!(sizes(&mut hub, 1, &ITEMS), live([150, -200, 300]));
        world.change(|e| e.instead = Some((POSITIONS_CALL.path, page, reply)));
        assert!(!adapter.run().await);
        assert_eq!(sizes(&mut hub, 1, &ITEMS), stale([150, -200, 300]));
        assert_eq!(hub.complete(), None);
    }
    check_output(&world);
}

#[tokio::test]
async fn what_is_not_understood_is_stale_and_closes_nothing() {
    let (world, mut hub) = (World::new().await, hub(1));
    let mut adapter = world.adapter(1, true, &hub);
    assert!(adapter.run().await);
    for size in ["1.555", "99999999999999999999", "much", ""] {
        world.change(|e| e.clients[0].positions[0].3 = size);
        assert!(adapter.run().await);
        let mut expected = live([150, -200, 300]);
        expected[0] = Some(Seen::Stale(Some(150)));
        assert_eq!(sizes(&mut hub, 1, &ITEMS), expected, "{size}");
        assert_eq!(hub.complete(), Some(POSITIONS));
    }
    // It could be any of the holdings.
    world.change(|e| e.clients[0].positions[0].2 = "sideways");
    assert!(adapter.run().await);
    let mut expected = live([150, -200, 300]);
    expected[0] = Some(Seen::Stale(Some(150)));
    assert_eq!(sizes(&mut hub, 1, &ITEMS), expected);
    assert_eq!(hub.complete(), Some(0));
    check_output(&world);
}

#[tokio::test]
async fn a_new_run_mentions_only_what_is_still_there() {
    let (world, mut hub) = (World::new().await, hub(1));
    let mut adapter = world.adapter(1, true, &hub);
    assert!(adapter.run().await);
    drop(adapter);
    world.change(|e| {
        e.clients[0].positions.remove(1);
    });
    // So only what the new run says is known here. `hw-core` closes the rest.
    hub.restart().unwrap();
    assert!(world.adapter(1, true, &hub).run().await);
    let (long, eth) = (Some(Seen::Live(150)), Some(Seen::Live(300)));
    assert_eq!(sizes(&mut hub, 1, &ITEMS), [long, None, eth]);
    assert_eq!(hub.complete(), Some(POSITIONS));
}

#[tokio::test]
async fn a_ban_stops_all_logins() {
    let (world, first, second) = (World::new().await, hub(1), hub(2));
    let ban = Reply {
        status: BAN.status,
        body: String::new(),
    };
    world.change(|e| e.instead = Some((ACCOUNT.path, "", ban)));
    assert!(!world.adapter(1, true, &first).run().await);
    let paused = world.budget.paused_for().unwrap();
    assert!(paused > Duration::from_secs(100), "{paused:?}");
    world.change(|e| (e.instead, e.asked) = (None, 0));
    let mut other = world.adapter(2, true, &second);
    let wait = Duration::from_millis(200);
    assert!(timeout(wait, other.run()).await.is_err());
    // CANCEL-SAFE: the login is not used again.
    world.change(|e| assert_eq!(e.asked, 0));
}
