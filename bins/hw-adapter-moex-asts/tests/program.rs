//! The whole program, from the calls into the library to the records for `hw-core`.

mod support;

use std::time::{Duration, Instant};

use hw_mtesrl_fake::wire::{char, date, fixed, int, price, table, time, Row, Table};
use hw_mtesrl_fake::{Refresh, Scenario};
use hw_types::keys as key;
use hw_types::InstrumentClass;
use hw_types::SourceStatus::{ResyncBegin, ResyncEnd, Stale};

use support::{replay, Hub, Stage};

const SHARE: &str = "MOEX.EXMP.DEMO";
const BOND: &str = "MOEX.EXMP.DEMOBOND";
const BOOK_PARAMS: &str = "EXMPDEMO        05";
const CONFIG: &str = "[market]
    boards = ['EXMP']
    depth = 5
    books = [{ board = 'EXMP', code = 'DEMO' }]";

fn boards() -> Table {
    table("BOARDS", 1)
        .field(char("BOARDID", 4).key())
        .field(char("BOARDNAME", 30))
        .field(char("MARKETID", 4))
}

/// The columns are in another order than in the exchange's documents, and one is unknown.
fn securities() -> Table {
    table("SECURITIES", 1)
        .param(char("MARKETID", 4))
        .param(char("BOARDID", 4))
        .field(char("SECCODE", 12).key())
        .field(char("EXTRA", 7))
        .field(char("SECBOARD", 4).key())
        .field(price("LAST", 17))
        .field(int("DECIMALS", 2))
        .field(char("TRADINGSTATUS", 1))
        .field(int("LOTSIZE", 8))
        .field(price("BID", 17))
        .field(price("HIGH", 17))
        .field(fixed("YIELD", 9, 2))
        .field(price("FACEVALUE", 17))
        .field(date("MATDATE"))
        .field(time("TIME"))
        .field(price("VOLTODAY", 17))
        .field(fixed("VALUE", 16, 2))
}

fn book() -> Table {
    table("EXT_ORDERBOOK", 7)
        .param(char("SECBOARD", 4))
        .param(char("SECCODE", 12))
        .param(int("DEPTH", 2))
        .field(char("SECBOARD", 4).key())
        .field(char("SECCODE", 12).key())
        .field(char("BUYSELL", 1).key())
        .field(price("PRICE", 17).key())
        .field(int("QUANTITY", 16))
}

fn tables() -> [Table; 3] {
    [boards(), securities(), book()]
}

fn share(last: &str) -> Row {
    securities().full(&[
        ("SECBOARD", "EXMP"),
        ("SECCODE", "DEMO"),
        ("DECIMALS", "2"),
        ("LAST", last),
        ("TRADINGSTATUS", "T"),
        ("LOTSIZE", "10"),
        ("BID", "1111"),
        ("HIGH", "12000"),
        ("TIME", "100115"),
        ("VOLTODAY", "50000"),
        ("VALUE", "777"),
    ])
}

fn bond() -> Row {
    securities().full(&[
        ("SECBOARD", "EXMP"),
        ("SECCODE", "DEMOBOND"),
        ("DECIMALS", "4"),
        ("LAST", "995000"),
        ("YIELD", "1234"),
        ("FACEVALUE", "10000000"),
        ("MATDATE", "20350615"),
        ("BID", "994000"),
    ])
}

fn change(code: &str, values: &[(&str, &str)]) -> Row {
    let mut all = vec![("SECBOARD", "EXMP"), ("SECCODE", code)];
    all.extend(values);
    securities().some(&all)
}

fn level(side: &str, price: &str, quantity: &str) -> Row {
    book().full(&[
        ("SECBOARD", "EXMP"),
        ("SECCODE", "DEMO"),
        ("BUYSELL", side),
        ("PRICE", price),
        ("QUANTITY", quantity),
    ])
}

fn empty_book() -> Row {
    book().some(&[("SECBOARD", "EXMP"), ("SECCODE", "DEMO")])
}

fn first_load(exchange: &Scenario) {
    let board = boards().full(&[("BOARDID", "EXMP"), ("MARKETID", "EXMK")]);
    exchange.open(&boards(), "", &[board]).unwrap();
    let elsewhere = securities().full(&[("SECBOARD", "OTHR"), ("SECCODE", "DEMO")]);
    let rows = [share("11050"), bond(), elsewhere];
    exchange.open(&securities(), "        ", &rows).unwrap();
    let levels = [
        level("S", "11060", "3"),
        level("B", "11030", "1"),
        level("B", "11040", "2"),
        level("B", "11040", "5"),
    ];
    exchange.open(&book(), BOOK_PARAMS, &levels).unwrap();
}

fn start(name: &str, prepare: impl Fn(&Scenario)) -> Stage {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts");
    Stage::start(name, program, 1, CONFIG, &tables(), prepare)
}

/// A program that has published its first load.
fn started(name: &str) -> Stage {
    let mut stage = start(name, first_load);
    stage.hub.wait("the first load", is_loaded);
    // Stale is what the feed is before the login.
    assert_eq!(stage.hub.marks, [Stale, ResyncBegin, ResyncEnd]);
    stage.hub.marks.clear();
    stage
}

fn is_loaded(hub: &Hub) -> bool {
    hub.marks.last() == Some(&ResyncEnd)
}

/// Wait until the program has made this call `times` times, without reading the ring.
fn wait_calls(stage: &Stage, call: &str, times: usize) {
    let started = Instant::now();
    while stage.count(call) < times {
        let waited = started.elapsed();
        assert!(waited.as_secs() < 20, "too few {call}: {}", stage.log());
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn security_change(rows: &[Row]) -> Refresh {
    Refresh::new().table(&securities(), "        ", rows)
}

#[test]
fn the_first_load_brings_instruments_values_and_books() {
    let stage = started("first");
    let hub = &stage.hub;
    assert_eq!(hub.ids.len(), 2, "{:?}", hub.ids);
    assert_eq!(hub.classes[SHARE], InstrumentClass::Equity);
    assert_eq!(hub.classes[BOND], InstrumentClass::Bond);
    for (path, key, value) in [
        (SHARE, key::KEY_DECIMALS, 2),
        (SHARE, key::KEY_LAST, 11_050),
        (SHARE, key::KEY_TRADINGSTATUS, i64::from(b'T')),
        (SHARE, key::KEY_LOTSIZE, 10),
        (SHARE, key::KEY_TIME, 100_115_000),
        (SHARE, key::KEY_VOLTODAY, 500),
        // From the book, not from the column BID.
        (SHARE, key::KEY_BID, 11_040),
        (BOND, key::KEY_BID, 994_000),
        (BOND, key::KEY_YIELD, 123_400),
        (BOND, key::KEY_FACEVALUE, 100_000),
        (BOND, key::KEY_MATDATE, 20_350_615),
    ] {
        assert_eq!(hub.value(path, key), Some(value), "{path} {key}");
    }
    // The exchange's VALUE is a turnover; the key of that name is something else.
    assert_eq!(hub.value(SHARE, key::KEY_CONTRIB_VALUE), None);
    assert_eq!(hub.value(BOND, key::KEY_HIGH), None);
    let expected = [vec![(11_040, 7), (11_030, 1)], vec![(11_060, 3)]];
    assert_eq!(hub.book(SHARE), Some(expected));
    assert!(!hub.is_stale(SHARE) && !hub.is_stale(BOND));
}

#[test]
fn changes_are_published_and_nothing_else() {
    let mut stage = started("changes");
    let before = stage.hub.records.len();
    let rows = [change(
        "DEMO",
        &[("LAST", "11070"), ("LOTSIZE", "10"), ("HIGH", "")],
    )];
    stage.exchange.refresh(&security_change(&rows)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the new price", |h| {
        h.value(SHARE, key::KEY_LAST) == Some(11_070)
    });
    // A value that is gone becomes 0, because a key cannot be taken back.
    assert_eq!(hub.value(SHARE, key::KEY_HIGH), Some(0));
    let sent = hub.records[before..].to_vec();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].as_kv_update().unwrap().count, 2);

    let levels = [level("B", "11050", "9"), level("S", "11080", "4")];
    let update = Refresh::new().table(&book(), BOOK_PARAMS, &levels);
    stage.exchange.refresh(&update).unwrap();
    let expected = Some([vec![(11_050, 9)], vec![(11_080, 4)]]);
    stage
        .hub
        .wait("the new book", |h| h.book(SHARE) == expected);
    let update = Refresh::new().table(&book(), BOOK_PARAMS, &[empty_book()]);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the empty book", |h| {
        h.book(SHARE) == Some([vec![], vec![]])
    });
    assert_eq!(hub.value(SHARE, key::KEY_BID), Some(0));
}

#[test]
fn a_lost_connection_makes_everything_stale_until_the_next_load() {
    let mut stage = started("lost");
    // The next load has only the share, at another price.
    let rows = [share("12000")];
    stage
        .exchange
        .open(&securities(), "        ", &rows)
        .unwrap();
    for _ in 0..2 {
        stage
            .exchange
            .refuse_connect(-2, "server not available")
            .unwrap();
    }
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the stale mark", |h| h.marks.contains(&Stale));
    assert!(hub.is_stale(SHARE) && hub.is_stale(BOND));
    hub.wait("the second load", |h| h.marks.last() == Some(&ResyncEnd));
    assert_eq!(hub.marks, [Stale, ResyncBegin, ResyncEnd]);
    assert_eq!(hub.value(SHARE, key::KEY_LAST), Some(12_000));
    assert!(!hub.is_stale(SHARE), "the share is back");
    assert!(hub.is_stale(BOND), "the bond is no longer listed");
    // Two refused attempts and a good one, and the old session was closed first.
    assert_eq!(stage.count("connect"), 4);
    assert_eq!(stage.count("disconnect"), 1);
    let log = stage.log();
    assert!(log.contains("50 ms") && log.contains("100 ms") && log.contains("200 ms"));
}

#[test]
fn an_unchanged_price_is_sent_again_after_a_new_load() {
    let mut stage = started("again");
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the second load", is_loaded);
    for path in [SHARE, BOND] {
        assert!(!hub.is_stale(path), "{path}");
    }
    assert_eq!(hub.value(SHARE, key::KEY_LAST), Some(11_050));
    assert_eq!(hub.book(SHARE).unwrap()[1], [(11_060, 3)]);
}

#[test]
fn a_bad_value_makes_only_its_own_instrument_stale() {
    let mut stage = started("bad-value");
    let rows = [
        change("DEMO", &[("LAST", "11x70"), ("LOTSIZE", "77")]),
        change("DEMOBOND", &[("LAST", "996000")]),
    ];
    stage.exchange.refresh(&security_change(&rows)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the bond", |h| {
        h.value(BOND, key::KEY_LAST) == Some(996_000)
    });
    hub.wait("the stale share", |h| h.is_stale(SHARE));
    assert_eq!(hub.value(SHARE, key::KEY_LOTSIZE), Some(10));
    assert!(!hub.is_stale(BOND));

    // A change is not enough to trust it again, a whole row is.
    let rows = [
        change("DEMO", &[("LAST", "11080")]),
        change("DEMOBOND", &[("LAST", "997000")]),
    ];
    stage.exchange.refresh(&security_change(&rows)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the bond", |h| {
        h.value(BOND, key::KEY_LAST) == Some(997_000)
    });
    assert!(hub.is_stale(SHARE));
    let update = security_change(&[share("11090")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the healed share", |h| !h.is_stale(SHARE));
    assert_eq!(stage.hub.value(SHARE, key::KEY_LAST), Some(11_090));
    assert_eq!(stage.count("connect"), 1);
}

#[test]
fn a_cut_reply_ends_the_session_and_publishes_nothing_of_it() {
    let mut stage = started("cut");
    let update = security_change(&[
        change("DEMO", &[("LAST", "99999")]),
        change("DEMOBOND", &[("LAST", "888888")]),
    ]);
    stage.exchange.refresh(&update.cut(1)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the second load", is_loaded);
    assert_eq!(hub.marks[0], Stale);
    let sent = |record: &hw_types::BusSlot| {
        record
            .as_kv_update()
            .is_some_and(|kv| kv.values.contains(&99_999))
    };
    assert!(!hub.records.iter().any(sent));
    assert_eq!(stage.count("connect"), 2);
    assert!(stage.log().contains("ends too early"), "{}", stage.log());
}

#[test]
fn a_refused_login_is_not_repeated() {
    for (name, code, text) in [
        ("login", -30, "login refused"),
        ("password", -8, "(207) Invalid password"),
    ] {
        let mut stage = start(name, |exchange| {
            first_load(exchange);
            exchange.refuse_connect(code, text).unwrap();
        });
        stage.hub.wait("the first heartbeat", |h| h.heartbeat() > 0);
        let first = stage.hub.heartbeat();
        // Far longer than the longest wait between attempts.
        std::thread::sleep(Duration::from_millis(700));
        assert_eq!(stage.count("connect"), 1);
        assert!(stage.log().contains(text), "{}", stage.log());
        assert!(stage.hub.heartbeat() > first, "the program must stay alive");
        stage.stop();
    }
}

#[test]
fn a_table_that_does_not_open_is_tried_again() {
    let mut stage = start("no-table", |exchange| {
        first_load(exchange);
        let text = b"the trading system is busy";
        exchange
            .open_raw(&securities(), "        ", -8, text)
            .unwrap();
    });
    stage.hub.wait("the ring", |h| h.heartbeat() > 0);
    wait_calls(&stage, "connect", 3);
    assert!(stage.log().contains("the trading system is busy"));
    first_load(&stage.exchange);
    stage.hub.wait("the load", is_loaded);
    assert_eq!(stage.hub.value(SHARE, key::KEY_LAST), Some(11_050));
}

#[test]
fn a_restart_of_hw_core_brings_everything_again_without_a_new_login() {
    let mut stage = started("restart");
    let update = security_change(&[change("DEMO", &[("LAST", "11070")])]);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the new price", |h| {
        h.value(SHARE, key::KEY_LAST) == Some(11_070)
    });
    hub.restart();
    hub.wait("the second load", is_loaded);
    assert_eq!(hub.marks, [ResyncBegin, ResyncEnd]);
    assert_eq!(hub.value(SHARE, key::KEY_LAST), Some(11_070));
    assert_eq!(hub.value(BOND, key::KEY_MATDATE), Some(20_350_615));
    assert_eq!(hub.book(SHARE).unwrap()[0], [(11_040, 7), (11_030, 1)]);
    assert_eq!(stage.count("connect"), 1);
}

#[test]
fn after_a_long_silence_everything_is_sent_again() {
    let mut stage = started("silence");
    let before = stage.hub.records.len();
    let nothing = Refresh::new().delay(Duration::from_millis(2300));
    stage.exchange.refresh(&nothing).unwrap();
    // `hw-core` may have marked every instrument stale meanwhile, and only a record with a
    // value takes that mark away.
    let has_values = |hub: &Hub, path: &str| {
        let mut sent = hub.records[before..].iter();
        sent.any(|s| s.as_kv_update().is_some() && s.hdr.inst == hub.ids[path])
    };
    let all = |hub: &Hub| has_values(hub, SHARE) && has_values(hub, BOND);
    stage.hub.wait("all values", all);
    assert_eq!(stage.count("connect"), 1);
}

#[test]
fn a_full_ring_delays_records_but_loses_none() {
    let codes: Vec<String> = (0..700).map(|number| format!("X{number}")).collect();
    let mut stage = start("full", |exchange| {
        let row = |code: &String| {
            let values = [("SECBOARD", "EXMP"), ("SECCODE", code), ("DECIMALS", "0")];
            let mut all = values.to_vec();
            all.push(("LAST", &code[1..]));
            all.push(("LOTSIZE", "1"));
            securities().full(&all)
        };
        first_load(exchange);
        let rows: Vec<Row> = codes.iter().map(row).collect();
        exchange.open(&securities(), "        ", &rows).unwrap();
    });
    wait_calls(&stage, "refresh", 3);
    assert!(stage.log().contains("full"), "{}", stage.log());
    let hub = &mut stage.hub;
    hub.wait("the whole load", is_loaded);
    for (number, code) in (0..).zip(&codes) {
        let path = format!("MOEX.EXMP.{code}");
        assert_eq!(hub.value(&path, key::KEY_LAST), Some(number), "{path}");
    }
    assert_eq!(stage.count("connect"), 1);
}

#[test]
fn a_missing_column_waits_for_an_operator() {
    let short = table("SECURITIES", 1).field(char("SECCODE", 12));
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts");
    let known = [boards(), short, book()];
    let mut stage = Stage::start("column", program, 1, CONFIG, &known, first_load);
    stage.hub.wait("the ring", |h| h.heartbeat() > 0);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(stage.count("connect"), 1);
    assert!(stage.log().contains("no column SECBOARD; it has SECCODE"));
}

#[test]
fn the_program_logs_out_and_calls_nothing_but_what_it_needs() {
    let mut stage = started("logout");
    stage.stop();
    stage
        .hub
        .wait("the stale mark", |h| h.marks.last() == Some(&Stale));
    let mut calls = stage.exchange.calls().unwrap();
    assert_eq!(calls.last().unwrap(), "disconnect");
    // The stop can come before the first refresh.
    calls.retain(|call| call != "refresh");
    let expected = [
        "connect",
        "structure",
        "open BOARDS []",
        "open SECURITIES [        ]",
        "open EXT_ORDERBOOK [EXMPDEMO        05]",
        "disconnect",
    ];
    assert_eq!(calls, expected);
    assert!(!stage.log().contains("password"), "{}", stage.log());
}

#[test]
fn a_bad_level_empties_its_book_and_leaves_the_values() {
    let mut stage = started("bad-level");
    let levels = [level("B", "11050", "9"), level("S", "11080", "-4")];
    let update = Refresh::new().table(&book(), BOOK_PARAMS, &levels);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the empty book", |h| {
        h.book(SHARE) == Some([vec![], vec![]])
    });
    assert_eq!(hub.value(SHARE, key::KEY_LAST), Some(11_050));
    assert!(!hub.is_stale(SHARE));
}

#[test]
fn a_file_is_published_like_a_load() {
    let lines = r#"{"table":"BOARDS","rows":[{"BOARDID":"EXMP","MARKETID":"EXMK"}]}
{"table":"SECURITIES","rows":[{"SECBOARD":"EXMP","SECCODE":"DEMO","DECIMALS":2,"LAST":"10.50"}]}

{"table":"SECURITIES","rows":[{"SECBOARD":"EXMP","SECCODE":"DEMO","LAST":10.55,"TIME":null}]}
"#;
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts");
    let hub = replay("replay", program, None, lines);
    assert_eq!(hub.marks, [Stale, ResyncBegin, ResyncEnd]);
    assert_eq!(hub.value(SHARE, key::KEY_LAST), Some(1055));
}
