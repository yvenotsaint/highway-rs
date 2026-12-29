//! The program between a made-up exchange and a stand-in for `hw-core`.

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use hw_lvc::Lvc;
use hw_publisher::Publisher;
use hw_ring::ShmSpscConsumer;
use hw_types::account::account_status;
use hw_types::keys as key;
use hw_types::{KeyId, Names, RecordKind, SourceStatus};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;

use crate::account::{Account, Mode};
use crate::holding::{Holding, Known};
use crate::session::{self, Endpoints};

const ADDRESS: &str = "0x00000000000000000000000000000000000000Aa";
const SOURCE: u16 = 101;
const UNIT: i64 = 100_000_000;
const LIMIT: Duration = Duration::from_secs(20);

/// Reads the ring and keeps the state, both like `hw-core`.
struct Hub {
    path: PathBuf,
    ring: ShmSpscConsumer,
    state: Arc<Lvc>,
    ids: HashMap<String, u32>,
    marks: Vec<SourceStatus>,
    names: HashMap<u32, Names>,
}

impl Hub {
    fn new() -> Self {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        // ORDERING: only the number has to be a new one.
        let number = COUNT.fetch_add(1, Ordering::Relaxed);
        let name = format!("hw-hl-priv-{}-{number}.ring", std::process::id());
        Self::at(std::env::temp_dir().join(name))
    }

    fn at(path: PathBuf) -> Self {
        let new = path.with_extension("new");
        let ring = ShmSpscConsumer::create(&new, 1024, SOURCE).unwrap();
        std::fs::rename(new, &path).unwrap();
        Self {
            path,
            ring,
            state: Lvc::new(256),
            ids: HashMap::new(),
            marks: Vec::new(),
            names: HashMap::new(),
        }
    }

    fn drain(&mut self) {
        while let Some(slot) = self.ring.pop() {
            assert_eq!(slot.hdr.source, SOURCE);
            match slot.kind() {
                RecordKind::PathReg => {
                    let path = slot.as_path_reg().unwrap().path_str().unwrap().to_owned();
                    self.ids.insert(path, slot.hdr.inst);
                }
                RecordKind::Status if slot.as_status().unwrap().scope == 0 => {
                    let status = slot.as_status().unwrap().status;
                    self.marks.push(SourceStatus::from_u8(status));
                }
                RecordKind::NameInfo => {
                    self.names.insert(slot.hdr.inst, slot.as_names().unwrap());
                }
                _ => {
                    self.state.apply(&slot);
                    self.check_account(slot.hdr.inst);
                }
            }
        }
    }

    /// The number of holdings, without the records about the account and the adapter.
    fn holdings(&self) -> usize {
        let is_record = |path: &str| path.ends_with(".ACCOUNT") || path.ends_with(".FEED");
        self.ids.keys().filter(|path| !is_record(path)).count()
    }

    /// At rest the account must count exactly the holdings that are up to date.
    fn check_account(&self, id: u32) {
        if self.ids.get("PRIV.DESK1.HL_1.ACCOUNT") != Some(&id) {
            return;
        }
        let number = self.live("ACCOUNT", key::KEY_UPDATE_NO);
        if number.is_some_and(|number| number % 2 == 0) {
            let paths = self
                .ids
                .iter()
                .filter(|(path, other)| path.starts_with("PRIV.DESK1.") && **other != id);
            let records = paths.filter_map(|(_, id)| self.state.read(*id));
            let live = records.filter(|record| {
                record.populated_mask() != 0 && record.source_status() != SourceStatus::Stale
            });
            let live = i64::try_from(live.count()).unwrap();
            assert_eq!(self.live("ACCOUNT", key::KEY_COUNT), Some(live));
        }
    }

    /// `None` without a value, or if it is stale.
    fn live(&self, item: &str, key: KeyId) -> Option<i64> {
        let id = self.ids.get(&format!("PRIV.DESK1.HL_1.{item}"))?;
        let record = self.state.read(*id)?;
        let is_stale = record.status == SourceStatus::Stale.as_u8();
        record.get_slot(key).filter(|_| !is_stale)
    }

    fn size(&self, coin: &str) -> Option<i64> {
        self.live(&format!("POS_{coin}"), key::KEY_POS_CURRENT)
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        // A restarted hub has replaced the file, and the last one removes it.
        drop(std::fs::remove_file(&self.path));
    }
}

fn account(hub: &Hub, before: BTreeSet<Holding>) -> Account {
    let out = Publisher::new(hub.path.clone(), SOURCE);
    Account::new(["desk1", "hl_1", ADDRESS], out, Known::nowhere(), before).unwrap()
}

/// `(coin, size, value)`. The price is 10 less than the entry.
fn market(time: u64, positions: &[(&str, &str, &str)]) -> Value {
    let total: f64 = positions.iter().map(|p| p.2.parse::<f64>().unwrap()).sum();
    let of = |(coin, size, value): &(&str, &str, &str)| {
        json!({"type": "oneWay", "position": {
            "coin": coin, "szi": size, "positionValue": value, "entryPx": "110.5",
            "unrealizedPnl": "-1.25", "liquidationPx": null, "marginUsed": "20.0",
            "leverage": {"type": "cross", "value": 5}}})
    };
    json!({"time": time, "withdrawable": "900.5",
        "marginSummary": {"accountValue": "1000.75", "totalMarginUsed": "100.25",
            "totalNtlPos": total.to_string(), "totalRawUsd": "0.0"},
        "assetPositions": positions.iter().map(of).collect::<Vec<_>>()})
}

fn nothing(time: u64) -> Value {
    json!({"time": time, "withdrawable": "0.0", "assetPositions": [],
        "marginSummary": {"accountValue": "0.0", "totalMarginUsed": "0.0", "totalNtlPos": "0.0"}})
}

fn perps(markets: &[(&str, Value)]) -> Value {
    json!({"channel": "allDexsClearinghouseState",
        "data": {"user": ADDRESS.to_lowercase(), "clearinghouseStates": markets}})
}

fn spot(balances: &[(&str, &str, &str)]) -> Value {
    let of = |(coin, total, hold): &(&str, &str, &str)| json!({"coin": coin, "total": total, "hold": hold});
    json!({"channel": "spotState", "data": {"user": ADDRESS.to_lowercase(),
        "spotState": {"balances": balances.iter().map(of).collect::<Vec<_>>()}}})
}

/// An account and its hub, without a network.
struct Bench {
    account: Account,
    hub: Hub,
    now: Instant,
    mode: Mode,
}

impl Bench {
    fn new(before: BTreeSet<Holding>) -> Self {
        let hub = Hub::new();
        let mut account = account(&hub, before);
        let now = Instant::now();
        assert_eq!(account.connected(now).len(), 2);
        Self {
            account,
            hub,
            now,
            mode: Mode::Separate,
        }
    }

    fn say(&mut self, message: &Value) {
        let text = message.to_string();
        self.account.on_text(&text, self.mode, self.now);
        self.serve();
    }

    fn serve(&mut self) {
        assert!(self.account.out.service());
        self.hub.drain();
    }
}

fn loaded() -> Bench {
    let mut bench = Bench::new(BTreeSet::new());
    let main = market(1, &[("BTC", "-0.5", "50.0"), ("ETH", "2", "200.0")]);
    bench.say(&perps(&[
        ("", main),
        ("xyz", market(1, &[("xyz:TSLA", "3", "300")])),
        ("flx", nothing(1)),
    ]));
    bench.say(&spot(&[("USDC", "70.5", "20.25"), ("PURR", "4", "0.0")]));
    bench
}

#[test]
fn the_record_of_the_account_says_whether_it_is_complete() {
    let mut bench = loaded();
    let state = |bench: &Bench| {
        let of = |key| bench.hub.live("ACCOUNT", key);
        (of(key::KEY_STATUS), of(key::KEY_COUNT))
    };
    assert_eq!(state(&bench), (Some(account_status::COMPLETE), Some(7)));
    let number = bench.hub.live("ACCOUNT", key::KEY_UPDATE_NO);
    assert!(number.is_some_and(|number| number % 2 == 0));

    // The size of a position cannot be read.
    let broken = market(2, &[("BTC", "much", "50.0"), ("ETH", "2", "200.0")]);
    let other = |time| ("xyz", market(time, &[("xyz:TSLA", "3", "300")]));
    bench.say(&perps(&[("", broken), other(2)]));
    assert_eq!(state(&bench).0, Some(account_status::INCOMPLETE));
    let whole = market(3, &[("BTC", "-0.5", "50.0"), ("ETH", "2", "200.0")]);
    bench.say(&perps(&[("", whole), other(3)]));
    assert_eq!(state(&bench), (Some(account_status::COMPLETE), Some(7)));
}

#[test]
fn the_name_of_the_adapters_own_records_is_refused() {
    let hub = Hub::new();
    for entity in ["OPS", "ops"] {
        let out = Publisher::new(hub.path.clone(), SOURCE);
        let names = [entity, "hl_1", ADDRESS];
        assert!(Account::new(names, out, Known::nowhere(), BTreeSet::new()).is_err());
    }
}

#[test]
fn holdings_keep_the_names_of_the_exchange() {
    let hub = loaded().hub;
    let names = |item: &str| &hub.names[&hub.ids[&format!("PRIV.DESK1.HL_1.{item}")]];
    assert_eq!(names("POS_XYZ_TSLA").code, "xyz:TSLA");
    assert_eq!(names("CASH_PERP_XYZ").code, "xyz");
    assert_eq!(names("CASH_SPOT_PURR").currency, "PURR");
    let nothing = hub.ids["PRIV.DESK1.HL_1.CASH_PERP"];
    assert!(!hub.names.contains_key(&nothing));
}

#[test]
fn a_state_becomes_positions_margins_and_balances() {
    let bench = loaded();
    let hub = &bench.hub;
    for (item, key, value) in [
        ("POS_BTC", key::KEY_POS_CURRENT, -UNIT / 2),
        ("POS_BTC", key::KEY_POS_AVG_PRICE, 11_050_000_000),
        ("POS_BTC", key::KEY_POS_VM, -125_000_000),
        ("POS_BTC", key::KEY_POS_LIQ_PRICE, 0),
        ("POS_BTC", key::KEY_POS_LEVERAGE, 5 * UNIT),
        ("POS_BTC", key::KEY_POS_IM, 20 * UNIT),
        ("POS_BTC", key::KEY_QTY_DECIMALS, 8),
        ("POS_XYZ_TSLA", key::KEY_POS_CURRENT, 3 * UNIT),
        ("CASH_PERP", key::KEY_CASH_EQUITY, 100_075_000_000),
        ("CASH_PERP", key::KEY_CASH_AVAIL, 90_050_000_000),
        ("CASH_PERP_XYZ", key::KEY_CASH_BLOCKED, 10_025_000_000),
        ("CASH_SPOT_USDC", key::KEY_CASH_CURRENT, 7_050_000_000),
        ("CASH_SPOT_USDC", key::KEY_CASH_AVAIL, 5_025_000_000),
        ("CASH_SPOT_USDC", key::KEY_CASH_BLOCKED, 2_025_000_000),
    ] {
        assert_eq!(hub.live(item, key), Some(value), "{item} {key}");
    }
    // A market that the account does not use takes no path.
    assert_eq!(hub.holdings(), 7, "{:?}", hub.ids);
    assert_eq!(hub.marks.last(), Some(&SourceStatus::ResyncEnd));
}

#[test]
fn what_a_state_no_longer_has_becomes_zero_in_its_own_market_only() {
    let mut bench = loaded();
    let rest = market(2, &[("ETH", "2", "200.0")]);
    bench.say(&perps(&[
        ("", rest),
        ("xyz", market(2, &[("xyz:TSLA", "3", "300")])),
    ]));
    bench.say(&spot(&[("USDC", "70.5", "20.25")]));
    assert_eq!(bench.hub.size("BTC"), Some(0));
    assert_eq!(bench.hub.live("POS_BTC", key::KEY_POS_AVG_PRICE), Some(0));
    assert_eq!(bench.hub.size("ETH"), Some(2 * UNIT));
    assert_eq!(bench.hub.size("XYZ_TSLA"), Some(3 * UNIT));
    assert_eq!(
        bench.hub.live("CASH_SPOT_PURR", key::KEY_CASH_CURRENT),
        Some(0)
    );
    // It can be opened again.
    let again = market(3, &[("ETH", "2", "200.0"), ("BTC", "1", "100")]);
    bench.say(&perps(&[("", again)]));
    assert_eq!(bench.hub.size("BTC"), Some(UNIT));
    // The other market was not named, so nothing is known about it.
    assert_eq!(bench.hub.size("XYZ_TSLA"), None);
}

#[test]
fn an_older_state_changes_nothing() {
    let mut bench = loaded();
    bench.say(&perps(&[("", nothing(1)), ("xyz", nothing(1))]));
    assert_eq!(bench.hub.size("BTC"), Some(-UNIT / 2));
    assert_eq!(bench.hub.size("XYZ_TSLA"), Some(3 * UNIT));
}

#[test]
fn a_state_with_too_few_positions_closes_nothing() {
    let mut bench = loaded();
    let mut short = market(2, &[("BTC", "-0.5", "50.0"), ("ETH", "2", "200.0")]);
    short["assetPositions"].as_array_mut().unwrap().remove(0);
    bench.say(&perps(&[("", short)]));
    assert_eq!(bench.hub.size("BTC"), None);
    assert_eq!(bench.hub.size("ETH"), Some(2 * UNIT));
}

/// Calls `visit` with a pointer to every value in `value`.
fn pointers(value: &Value, at: &str, visit: &mut Vec<String>) {
    visit.push(at.to_owned());
    match value {
        Value::Object(map) => map
            .iter()
            .for_each(|(name, value)| pointers(value, &format!("{at}/{name}"), visit)),
        Value::Array(list) => (0..)
            .zip(list)
            .for_each(|(i, value): (usize, _)| pointers(value, &format!("{at}/{i}"), visit)),
        _ => {}
    }
}

#[test]
fn a_damaged_message_never_closes_a_position_or_empties_a_balance() {
    let state = perps(&[("", market(2, &[("BTC", "-0.5", "50.0")]))]);
    let balances = spot(&[("USDC", "70.5", "20.25")]);
    let damages = [
        json!(null),
        json!([]),
        json!({}),
        json!(""),
        json!("?"),
        json!(true),
    ];
    for message in [&state, &balances] {
        let mut places = Vec::new();
        pointers(message, "", &mut places);
        for (place, damage) in places
            .iter()
            .flat_map(|p| damages.iter().map(move |d| (p, d)))
        {
            // An empty list of balances is a valid state.
            if place.ends_with("/balances") && damage.is_array() {
                continue;
            }
            let mut bench = Bench::new(BTreeSet::new());
            bench.say(&perps(&[("", market(1, &[("BTC", "-0.5", "50.0")]))]));
            bench.say(&balances);
            let mut damaged = message.clone();
            *damaged.pointer_mut(place).unwrap() = damage.clone();
            bench.say(&damaged);
            let size = bench.hub.size("BTC");
            assert!(
                matches!(size, None | Some(-50_000_000)),
                "{place} {damage}: {size:?}"
            );
            let cash = bench.hub.live("CASH_SPOT_USDC", key::KEY_CASH_CURRENT);
            assert!(
                matches!(cash, None | Some(7_050_000_000)),
                "{place} {damage}: {cash:?}"
            );
        }
    }
    let mut bench = loaded();
    bench.account.on_text("{", Mode::Separate, bench.now);
    bench.serve();
    assert_eq!(bench.hub.size("BTC"), Some(-UNIT / 2));
}

#[test]
fn a_value_that_does_not_fit_is_stale_and_so_is_a_path_with_two_owners() {
    let mut bench = loaded();
    bench.say(&spot(&[
        ("PURR", "999999999999", "0"),
        ("AB", "1", "0"),
        ("+AB", "2", "0"),
        ("USDC", "1", "0"),
    ]));
    let total = |item| bench.hub.live(item, key::KEY_CASH_CURRENT);
    assert_eq!(total("CASH_SPOT_PURR"), None);
    assert_eq!(total("CASH_SPOT_AB"), None);
    assert_eq!(total("CASH_SPOT_USDC"), Some(UNIT));
}

#[test]
fn a_unified_account_shows_its_money_once() {
    let equity = |bench: &Bench| bench.hub.live("CASH_PERP", key::KEY_CASH_EQUITY);
    let mut bench = loaded();
    let mut time = 1;
    for (mode, expected) in [
        (Mode::Unknown, None),
        (Mode::Unified, Some(0)),
        (Mode::Separate, Some(100_075_000_000)),
    ] {
        time += 1;
        bench.mode = mode;
        bench.say(&perps(&[("", market(time, &[("BTC", "1", "50.0")]))]));
        assert_eq!(equity(&bench), expected, "{mode:?}");
        assert_eq!(bench.hub.size("BTC"), Some(UNIT));
    }
    let mut bench = Bench::new(BTreeSet::new());
    bench.mode = Mode::Unified;
    bench.say(&perps(&[("", market(1, &[("BTC", "1", "50.0")]))]));
    assert!(!bench.hub.ids.contains_key("PRIV.DESK1.HL_1.CASH_PERP"));
    for (answer, mode) in [
        ("unifiedAccount", Mode::Unified),
        ("portfolioMargin", Mode::Unified),
        ("default", Mode::Separate),
        ("disabled", Mode::Separate),
        ("something new", Mode::Unknown),
    ] {
        assert_eq!(Mode::of(&json!(answer)), mode);
    }
}

#[test]
fn what_an_earlier_run_published_and_is_gone_becomes_zero() {
    let before = [
        Holding::Position("SOL".into()),
        Holding::Position("xyz:GOLD".into()),
        Holding::Spot("HYPE".into()),
    ];
    let mut bench = Bench::new(before.into());
    bench.serve();
    assert_eq!(bench.hub.holdings(), 3);
    assert_eq!(bench.hub.size("SOL"), None);
    bench.say(&perps(&[("", nothing(1))]));
    bench.say(&spot(&[]));
    assert_eq!(bench.hub.size("SOL"), Some(0));
    assert_eq!(
        bench.hub.live("CASH_SPOT_HYPE", key::KEY_CASH_CURRENT),
        Some(0)
    );
    assert_eq!(bench.hub.size("XYZ_GOLD"), None);
}

#[test]
fn a_silent_subscription_is_stale_and_asked_for_again() {
    let mut bench = loaded();
    bench.now += Duration::from_secs(20);
    bench.say(&spot(&[("USDC", "70.5", "20.25")]));
    // The same state again is no news.
    bench.say(&perps(&[("", nothing(1))]));
    let later = bench.now + Duration::from_secs(10);
    let asked = bench.account.check_silence(later);
    bench.serve();
    assert_eq!(asked.len(), 1);
    assert!(asked[0].contains("allDexsClearinghouseState"));
    assert_eq!(bench.hub.size("BTC"), None);
    let cash = |bench: &Bench| bench.hub.live("CASH_SPOT_USDC", key::KEY_CASH_CURRENT);
    assert!(cash(&bench).is_some());
    assert!(bench.account.check_silence(later).is_empty());
    bench.say(&perps(&[("", market(2, &[("BTC", "1", "50")]))]));
    assert_eq!(bench.hub.size("BTC"), Some(UNIT));

    bench.account.connection_lost();
    bench.serve();
    assert_eq!((bench.hub.size("BTC"), cash(&bench)), (None, None));
    assert_eq!(bench.hub.marks.last(), Some(&SourceStatus::Stale));
    let much_later = later + LIMIT + LIMIT;
    assert!(bench.account.check_silence(much_later).is_empty());
}

#[test]
fn only_this_account_and_valid_settings_count() {
    let mut bench = loaded();
    let mut other = perps(&[("", nothing(2))]);
    other["data"]["user"] = json!("0x01");
    bench.say(&other);
    assert_eq!(bench.hub.size("BTC"), Some(-UNIT / 2));
    for (entity, name, address) in [
        ("DESK1", "HL", "0x12"),
        ("DESK1", "HL", &ADDRESS[2..]),
        ("DESK.1", "HL", ADDRESS),
        ("DESK1", "", ADDRESS),
    ] {
        let out = Publisher::new(PathBuf::new(), SOURCE);
        let account = Account::new([entity, name, address], out, Known::nowhere(), [].into());
        assert!(account.is_err(), "{entity} {name} {address}");
    }
}

/// Answers one question about the mode.
async fn answer_mode(mut stream: TcpStream) {
    let mut question = vec![0; 4096];
    let length = stream.read(&mut question).await.unwrap();
    let question = String::from_utf8_lossy(&question[..length]).into_owned();
    assert!(question.starts_with("POST /info"), "{question}");
    let body = r#""disabled""#;
    let answer = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\n\
         content-length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(answer.as_bytes()).await.unwrap();
}

/// Sends a new state every 20 ms. The first connection breaks after `until`, and `BTC` is
/// closed when the next one comes.
async fn exchange(listener: TcpListener, until: Duration) {
    let mut time = 0;
    for coins in [
        &[("BTC", "1", "50"), ("ETH", "1", "50")][..],
        &[("ETH", "1", "50")],
    ] {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        for _ in 0..2 {
            let request = socket.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(request.contains(&ADDRESS.to_lowercase()), "{request}");
        }
        let started = Instant::now();
        let is_last = coins.len() == 1;
        while is_last || started.elapsed() < until {
            time += 1;
            let states = [
                perps(&[("", market(time, coins))]),
                spot(&[("USDC", "5", "0")]),
            ];
            for state in states {
                socket.send(Message::Text(state.to_string())).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn wait(hub: &mut Hub, what: &str, done: impl Fn(&Hub) -> bool) {
    let started = Instant::now();
    while !done(hub) {
        assert!(started.elapsed() < LIMIT, "waited in vain for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
        hub.drain();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_outlives_a_lost_connection_and_a_restart_of_hw_core() {
    let sockets = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let questions = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoints = Endpoints {
        ws: format!("ws://{}", sockets.local_addr().unwrap()),
        rest: format!("http://{}/info", questions.local_addr().unwrap()),
    };
    let server = tokio::spawn(exchange(sockets, Duration::from_secs(2)));
    let modes = tokio::spawn(async move {
        loop {
            answer_mode(questions.accept().await.unwrap().0).await;
        }
    });
    let mut hub = Hub::new();
    let program = tokio::spawn(session::run(endpoints, account(&hub, BTreeSet::new())));

    wait(&mut hub, "the first state", |hub| {
        hub.size("BTC") == Some(UNIT) && hub.live("CASH_PERP", key::KEY_CASH_EQUITY).is_some()
    })
    .await;
    let path = hub.path.clone();
    let mut hub = std::mem::replace(&mut hub, Hub::at(path.clone()));
    // The replaced hub must not remove the file of the new one.
    hub.path = path.with_extension("old");
    drop(hub);
    let mut hub = Hub::at(path);
    wait(&mut hub, "everything again", |hub| {
        hub.size("BTC") == Some(UNIT)
    })
    .await;
    let position = hub.ids["PRIV.DESK1.HL_1.POS_BTC"];
    assert_eq!(hub.names[&position].code, "BTC");
    wait(&mut hub, "the close", |hub| hub.size("BTC") == Some(0)).await;
    wait(&mut hub, "the rest", |hub| hub.size("ETH") == Some(UNIT)).await;
    assert!(hub.marks.contains(&SourceStatus::Stale));
    for task in [server, modes] {
        assert!(!task.is_finished());
        task.abort();
    }
    program.abort();
}
