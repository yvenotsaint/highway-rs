//! The whole program against a made-up gateway on this computer. It has never run against
//! Databento itself.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use dbn::{ErrorCode, SystemCode};
use hw_types::keys::{KEY_BID, KEY_LAST, KEY_MINSTEP};

use crate::gateway::{Gateway, Request, Session};
use crate::program::{self, directory, Hub, Program, KEY, PATIENCE};
use crate::records::*;

const FUTURE: &str = "CME.FUT.ZZH1";

struct Setup {
    // Dropped first, so that it does not outlive its files.
    program: Program,
    gateway: Gateway,
    hub: Hub,
    dir: PathBuf,
}

impl Setup {
    fn new(name: &str, schemas: &str) -> Self {
        let dir = directory(name);
        let hub = Hub::new(&dir);
        let gateway = Gateway::new();
        let address = gateway.address();
        let arguments = [
            "--dataset",
            "GLBX.MDP3",
            "--symbols",
            "ZZH1",
            "--schemas",
            schemas,
            "--gateway",
            &address,
        ];
        Self {
            program: Program::adapter(&dir, &arguments),
            gateway,
            hub,
            dir,
        }
    }

    /// The first session, up to its subscriptions for market data.
    fn first(&self, schemas: usize) -> (Session, Vec<Request>) {
        let (mut session, requests) = self.gateway.begin();
        assert_eq!(names(&requests), ["definition"]);
        session.send(&mapping(7, "ZZH1", "ZZH1"));
        session.send(&definition(CME, 7, "ZZH1", 'F'));
        session.send(&system(now(), SystemCode::ReplayCompleted));
        let requests = (0..schemas).map(|_| session.request()).collect();
        (session, requests)
    }

    fn end(mut self) {
        self.program.stop();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

fn names(requests: &[Request]) -> Vec<&str> {
    requests.iter().map(|r| r["schema"].as_str()).collect()
}

fn now() -> u64 {
    let now = std::time::SystemTime::now();
    let since = now.duration_since(std::time::UNIX_EPOCH).unwrap();
    since.as_nanos().try_into().unwrap()
}

#[test]
fn a_session_from_login_to_logout() {
    let mut setup = Setup::new("session", "mbo,trades,status");
    let mut session = setup.gateway.wait(PATIENCE).unwrap();
    let login = session.challenge();
    assert_eq!(login["dataset"], "GLBX.MDP3");
    assert_eq!(login["heartbeat_interval_s"], "10");
    assert_eq!(login["slow_reader_behavior"], "skip");
    session.write(b"success=1|session_id=5\n");

    // The definitions come first and alone, with everything from the past.
    let requests = session.requests();
    assert_eq!(names(&requests), ["definition"]);
    assert_eq!(requests[0]["start"], "0");
    assert_eq!(requests[0]["symbols"], "ZZH1");
    assert_eq!(requests[0]["stype_in"], "raw_symbol");
    session.start();
    session.send(&mapping(7, "ZZH1", "ZZH1"));
    session.send(&definition(CME, 7, "ZZH1", 'F'));
    setup.hub.wait("definition", |hub| hub.has(FUTURE));
    session.send(&system(2, SystemCode::ReplayCompleted));

    let requests = [session.request(), session.request(), session.request()];
    assert_eq!(names(&requests), ["mbo", "trades", "status"]);
    let snapshots = requests
        .each_ref()
        .map(|request| request["snapshot"].as_str());
    assert_eq!(snapshots, ["1", "0", "0"]);
    assert!(requests
        .iter()
        .all(|request| !request.contains_key("start")));

    for record in &snapshot(7, 5, 100, 125) {
        session.send(record);
    }
    session.send(&trade(CME, 7, 6, 125, 3));
    session.send(&status(7, dbn::StatusAction::Trading));
    setup.hub.wait("book", |hub| hub.is_online(FUTURE));
    setup.hub.wait("trade", |hub| hub.trades.len() == 1);
    assert_eq!(setup.hub.store.trades, [(FUTURE.to_owned(), 125, 3, 2, 6)]);
    assert_eq!(
        setup.hub.store.book(FUTURE),
        [vec![(100, 1)], vec![(125, 1)]]
    );
    assert_eq!(setup.hub.store.value(FUTURE, KEY_MINSTEP), Some(25));

    setup.program.stop();
    assert!(session.closed());
    setup.hub.pump();
    assert!(!setup.hub.store.is_online(FUTURE));
    std::fs::remove_dir_all(&setup.dir).unwrap();
}

#[test]
fn a_refused_login_is_not_tried_again() {
    let mut setup = Setup::new("refused", "trades");
    let mut session = setup.gateway.wait(PATIENCE).unwrap();
    session.challenge();
    // A gateway that repeats the key must not bring it into the log.
    session.write(format!("success=0|error=Authentication failed for {KEY}.\n").as_bytes());
    assert!(setup.gateway.wait(Duration::from_secs(4)).is_none());
    assert!(setup.program.is_running());
    let output = setup.program.output();
    assert!(
        output.contains("Authentication failed for (the key)"),
        "{output}"
    );
    // It still tells the hub that it is there.
    let heartbeat = setup.hub.heartbeat();
    program::wait_until("heartbeat", || setup.hub.heartbeat() > heartbeat);
    setup.end();
}

#[test]
fn a_cut_connection_comes_back_without_repeated_trades() {
    let mut setup = Setup::new("cut", "mbp-1,trades");
    let (mut session, _) = setup.first(2);
    let start = now();
    session.send(&best(CME, 7, start, 'A', pair(100, 1, 125, 1)));
    session.send(&trade(CME, 7, start, 101, 1));
    session.send(&trade(CME, 7, start, 102, 1));
    setup.hub.wait("trades", |hub| hub.trades.len() == 2);
    assert!(setup.hub.store.is_online(FUTURE));
    // In the middle of a record.
    let next = trade(CME, 7, start + 1, 103, 1);
    session.write(&next.as_ref()[..20]);
    drop(session);
    setup.hub.wait("stale", |hub| !hub.is_online(FUTURE));

    let (mut session, requests) = setup.gateway.begin();
    assert_eq!(names(&requests), ["definition", "mbp-1", "trades"]);
    assert_eq!(requests[0]["start"], "0");
    for request in &requests[1..] {
        let from: u64 = request["start"].parse().unwrap();
        assert_eq!(from, start - 10_000_000_000);
    }
    // The numbers are different now.
    session.send(&mapping(70, "ZZH1", "ZZH1"));
    session.send(&definition(CME, 70, "ZZH1", 'F'));
    for (ts, price) in [(start, 101), (start, 102), (start + 1, 103)] {
        session.send(&trade(CME, 70, ts, price, 1));
    }
    session.send(&system(start + 2, SystemCode::ReplayCompleted));
    session.send(&system(start + 2, SystemCode::ReplayCompleted));
    setup
        .hub
        .wait("trade of the outage", |hub| hub.trades.len() == 3);
    assert!(!setup.hub.store.is_online(FUTURE));
    session.send(&system(start + 2, SystemCode::ReplayCompleted));
    setup.hub.wait("live again", |hub| hub.is_online(FUTURE));
    session.send(&trade(CME, 70, start + 3, 104, 1));
    setup.hub.wait("new trade", |hub| hub.trades.len() == 4);
    let prices: Vec<_> = setup.hub.store.trades.iter().map(|trade| trade.1).collect();
    assert_eq!(prices, [101, 102, 103, 104]);
    setup.end();
}

#[test]
fn a_book_of_orders_is_loaded_again_after_a_cut() {
    let mut setup = Setup::new("orders", "mbo");
    let (mut session, _) = setup.first(1);
    for record in &snapshot(7, now(), 100, 125) {
        session.send(record);
    }
    setup.hub.wait("book", |hub| hub.is_online(FUTURE));
    drop(session);
    setup.hub.wait("stale", |hub| !hub.is_online(FUTURE));
    let (mut session, requests) = setup.gateway.begin();
    assert_eq!(names(&requests), ["definition", "mbo"]);
    assert_eq!(requests[1]["snapshot"], "1");
    assert!(!requests[1].contains_key("start"));
    session.send(&mapping(7, "ZZH1", "ZZH1"));
    session.send(&system(1, SystemCode::ReplayCompleted));
    let [clear, bid, ask] = snapshot(7, now(), 50, 75);
    session.send(&clear);
    session.send(&bid);
    session.send(&system(now(), SystemCode::Heartbeat));
    std::thread::sleep(Duration::from_millis(100));
    setup.hub.pump();
    assert!(!setup.hub.store.is_online(FUTURE));
    assert_eq!(
        setup.hub.store.book(FUTURE),
        [vec![(100, 1)], vec![(125, 1)]]
    );
    session.send(&ask);
    setup.hub.wait("new book", |hub| hub.is_online(FUTURE));
    assert_eq!(setup.hub.store.book(FUTURE), [vec![(50, 1)], vec![(75, 1)]]);
    setup.end();
}

#[test]
fn a_slow_gateway_loses_nothing() {
    let mut setup = Setup::new("slow", "trades");
    let (mut session, _) = setup.first(1);
    let bytes: Vec<u8> = (0..20)
        .flat_map(|i| trade(CME, 7, now(), 100 + i, 1).as_ref().to_vec())
        .collect();
    // Pieces that end anywhere, over longer than the adapter's own rhythm.
    for piece in bytes.chunks(17) {
        session.write(piece);
        std::thread::sleep(Duration::from_millis(20));
    }
    setup.hub.wait("trades", |hub| hub.trades.len() == 20);
    let prices: Vec<_> = setup.hub.store.trades.iter().map(|trade| trade.1).collect();
    assert_eq!(prices, (100..120).collect::<Vec<_>>());
    setup.end();
}

#[test]
fn a_silent_gateway_is_left() {
    let mut setup = Setup::new("silent", "trades");
    let (mut session, _) = setup.first(1);
    session.send(&trade(CME, 7, now(), 100, 1));
    setup.hub.wait("live", |hub| hub.is_online(FUTURE));
    let start = Instant::now();
    // A sign of life keeps the connection.
    std::thread::sleep(Duration::from_secs(8));
    session.send(&system(now(), SystemCode::Heartbeat));
    let next = setup.gateway.wait(Duration::from_secs(40));
    assert!(next.is_some(), "{}", setup.program.output());
    assert!(start.elapsed() > Duration::from_secs(20));
    setup.hub.pump();
    assert!(!setup.hub.store.is_online(FUTURE));
    setup.end();
}

#[test]
fn a_wrong_subscription_ends_all_tries() {
    let mut setup = Setup::new("wrong", "trades");
    let refusal = error(ErrorCode::InvalidSubscription, "no such thing");
    // The past may be what is wrong, so there is one more try without it.
    let (mut session, _) = setup.gateway.begin();
    session.send(&refusal);
    let (mut session, requests) = setup.gateway.begin();
    assert_eq!(names(&requests), ["definition", "trades"]);
    assert!(requests
        .iter()
        .all(|request| !request.contains_key("start")));
    session.send(&refusal);
    assert!(setup.gateway.wait(Duration::from_secs(4)).is_none());
    assert!(setup.program.is_running());
    assert!(setup.program.output().contains("no such thing"));
    setup.end();
}

#[test]
fn a_limit_of_connections_is_waited_out() {
    let setup = Setup::new("limit", "trades");
    let mut last: Option<Instant> = None;
    // The waiting times grow.
    for least in [0, 1, 2] {
        let (mut session, _) = setup.gateway.begin();
        if let Some(last) = last {
            let waited = last.elapsed();
            assert!(waited >= Duration::from_secs(least), "{waited:?}");
        }
        last = Some(Instant::now());
        session.send(&error(ErrorCode::ConnectionLimitExceeded, "too many"));
        assert!(session.closed());
    }
    setup.end();
}

#[test]
fn nonsense_and_a_cut_login_are_tried_again() {
    let mut setup = Setup::new("nonsense", "trades");
    let mut session = setup.gateway.wait(PATIENCE).unwrap();
    session.write(b"HTTP/1.1 400 Bad Request\n\n");
    drop(session);
    // Closed instead of an answer to the login.
    let mut session = setup.gateway.wait(PATIENCE).unwrap();
    session.challenge();
    drop(session);
    let (mut session, _) = setup.first(1);
    session.write(&[0; 64]);
    let mut session = setup.gateway.wait(PATIENCE).unwrap();
    session.challenge();
    assert!(setup.program.is_running());
    setup.end();
}

#[test]
fn skipped_records_make_best_prices_stale() {
    let mut setup = Setup::new("skipped", "mbp-1");
    let (mut session, _) = setup.first(1);
    session.send(&best(CME, 7, now(), 'A', pair(100, 1, 125, 1)));
    setup.hub.wait("live", |hub| hub.is_online(FUTURE));
    let skipped = ErrorCode::SkippedRecordsAfterSlowReading;
    session.send(&error(skipped, "too slow"));
    setup.hub.wait("stale", |hub| !hub.is_online(FUTURE));
    session.send(&best(CME, 7, now(), 'A', pair(101, 1, 125, 1)));
    setup.hub.wait("live again", |hub| hub.is_online(FUTURE));
    assert_eq!(setup.hub.store.value(FUTURE, KEY_BID), Some(101));
    setup.end();
}

#[test]
fn a_new_hub_gets_everything_again() {
    let mut setup = Setup::new("hub", "trades");
    let (mut session, _) = setup.first(1);
    session.send(&trade(CME, 7, now(), 100, 1));
    setup.hub.wait("trade", |hub| hub.trades.len() == 1);
    setup.hub.restart();
    assert!(session.closed());
    let (mut session, _) = setup.first(1);
    session.send(&trade(CME, 7, now(), 101, 1));
    setup.hub.wait("trade", |hub| hub.trades.len() == 1);
    assert_eq!(setup.hub.store.value(FUTURE, KEY_LAST), Some(101));
    assert!(setup.hub.store.is_online(FUTURE));
    setup.end();
}

#[test]
fn without_a_usable_key_nothing_is_tried() {
    let dir = directory("key");
    let hub = Hub::new(&dir);
    let gateway = Gateway::new();
    let address = gateway.address();
    let order = [
        "--dataset",
        "GLBX.MDP3",
        "--symbols",
        "ZZH1",
        "--gateway",
        &address,
    ];
    let short = dir.join("key");
    std::fs::write(&short, "TooShortSecret").unwrap();
    let missing = dir.join("none");
    for file in [&short, &missing] {
        let file = ["--api-key-file", file.to_str().unwrap()];
        let mut program = Program::adapter(&dir, &[&order[..], &file].concat());
        assert!(!program.end().success());
        assert!(!program.output().contains("TooShortSecret"));
    }
    // There is no argument for the key itself, where every user of the computer could see it.
    let mut program = Program::adapter(&dir, &[&order[..], &["--api-key", KEY]].concat());
    assert!(!program.end().success());
    assert!(gateway.wait(Duration::from_millis(200)).is_none());
    drop(hub);
    std::fs::remove_dir_all(&dir).unwrap();
}
