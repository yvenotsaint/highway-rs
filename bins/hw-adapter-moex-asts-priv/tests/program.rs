//! The whole program, from the calls into the library to the records for `hw-core`.

#[path = "../../hw-adapter-moex-asts/tests/support/mod.rs"]
mod support;

use std::time::Duration;

use hw_mtesrl_fake::wire::{char, fixed, int, table, Row, Table};
use hw_mtesrl_fake::{Refresh, Scenario};
use hw_types::keys as key;
use hw_types::SourceStatus::{ResyncBegin, ResyncEnd, Stale};
use hw_types::{flags, BusSlot};

use support::{replay, Hub, Stage};

const ROUBLES: &str = "PRIV.DESK1.ACC_1.CASH_RUB_T0";
const DOLLARS: &str = "PRIV.DESK1.ACC_1.CASH_USD_T1";
const SHARES: &str = "PRIV.DESK1.DEPO7.POS_DEMO_T0";
const CONFIG: &str = "[private]
    entity = 'DESK1'
    [[private.tables]]
    name = 'MONEY'
    kind = 'cash'
    account = 'BANKACC'
    item = 'CURRENCY'
    settle = { column = 'TAG' }
    values = { current = 'POS', oblig_buy = 'DEBIT', oblig_sell = 'CREDIT' }
    [[private.tables]]
    name = 'DEPO'
    kind = 'position'
    account = 'ACCOUNT'
    item = 'CODE'
    settle = { label = 'T0' }
    params = { ACCOUNT = 'DEPO7' }
    values = { current = 'POS', oblig_buy = 'TOBUY', oblig_sell = 'TOSELL' }";

fn money() -> Table {
    table("MONEY", 1)
        .field(char("BANKACC", 8).key())
        .field(char("CURRENCY", 4).key())
        .field(char("TAG", 4).key())
        .field(fixed("DEBIT", 16, 2))
        .field(fixed("CREDIT", 16, 2))
        .field(fixed("POS", 16, 2))
}

/// Every update brings the whole table.
fn depo() -> Table {
    table("DEPO", 3)
        .param(char("ACCOUNT", 7))
        .field(char("ACCOUNT", 7).key())
        .field(char("CODE", 12).key())
        .field(int("POS", 16))
        .field(int("TOBUY", 16))
        .field(int("TOSELL", 16))
}

fn cash(currency: &str, tag: &str, position: &str) -> Row {
    money().full(&[
        ("BANKACC", "ACC-1"),
        ("CURRENCY", currency),
        ("TAG", tag),
        ("DEBIT", "10000"),
        ("CREDIT", "2500"),
        ("POS", position),
    ])
}

fn cash_change(currency: &str, tag: &str, values: &[(&str, &str)]) -> Row {
    let mut all = vec![("BANKACC", "ACC-1"), ("CURRENCY", currency), ("TAG", tag)];
    all.extend(values);
    money().some(&all)
}

fn shares(code: &str, position: &str) -> Row {
    depo().full(&[
        ("ACCOUNT", "DEPO7"),
        ("CODE", code),
        ("POS", position),
        ("TOBUY", "30"),
        ("TOSELL", "10"),
    ])
}

fn first_load(exchange: &Scenario) {
    let rows = [cash("RUB", "T0", "123456"), cash("USD", "T1", "-700")];
    exchange.open(&money(), "", &rows).unwrap();
    let rows = [shares("DEMO", "500"), shares("OTHER", "5")];
    exchange.open(&depo(), "DEPO7  ", &rows).unwrap();
}

fn started(name: &str) -> Stage {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let mut stage = Stage::start(name, program, 100, CONFIG, &[money(), depo()], first_load);
    stage.hub.wait("the first load", is_loaded);
    assert_eq!(stage.hub.marks, [Stale, ResyncBegin, ResyncEnd]);
    stage.hub.marks.clear();
    stage
}

fn is_loaded(hub: &Hub) -> bool {
    hub.marks.last() == Some(&ResyncEnd)
}

fn is_deleted(hub: &Hub, path: &str) -> bool {
    let of_path = |slot: &&BusSlot| slot.hdr.inst == hub.ids[path];
    let last = hub.records.iter().rev().find(of_path);
    last.is_some_and(|slot| slot.hdr.flags & flags::DELETED != 0)
}

#[test]
fn cash_and_positions_come_under_private_paths() {
    let stage = started("priv-first");
    let hub = &stage.hub;
    assert_eq!(hub.ids.len(), 4, "{:?}", hub.ids);
    for (path, key, value) in [
        (ROUBLES, key::KEY_CASH_CURRENT, 123_456),
        (ROUBLES, key::KEY_CASH_OBLIG_BUY, 10_000),
        (ROUBLES, key::KEY_CASH_NET_OBLIG, -7500),
        (DOLLARS, key::KEY_CASH_CURRENT, -700),
        (SHARES, key::KEY_POS_CURRENT, 500),
        (SHARES, key::KEY_POS_NET_OBLIG, 20),
    ] {
        assert_eq!(hub.value(path, key), Some(value), "{path} {key}");
        assert!(!hub.is_stale(path));
    }
    assert_eq!(hub.book(SHARES), None);
}

#[test]
fn the_program_only_reads_and_logs_out() {
    let mut stage = started("priv-logout");
    assert!(stage.hub.heartbeat() > 0);
    stage.stop();
    let mut calls = stage.exchange.calls().unwrap();
    // The stop can come before the first refresh.
    calls.retain(|call| call != "refresh");
    let expected = [
        "connect",
        "structure",
        "open MONEY []",
        "open DEPO [DEPO7  ]",
        "disconnect",
    ];
    assert_eq!(calls, expected);
}

#[test]
fn changes_update_the_net_and_a_missing_row_is_deleted() {
    let mut stage = started("priv-changes");
    let update = Refresh::new()
        .table(
            &money(),
            "",
            &[cash_change("RUB", "T0", &[("CREDIT", "12000")])],
        )
        .table(&depo(), "DEPO7  ", &[shares("DEMO", "400")]);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the position", |h| {
        h.value(SHARES, key::KEY_POS_CURRENT) == Some(400)
    });
    hub.wait("the net", |h| {
        h.value(ROUBLES, key::KEY_CASH_NET_OBLIG) == Some(2000)
    });
    let other = "PRIV.DESK1.DEPO7.POS_OTHER_T0";
    hub.wait("the deletion", |h| is_deleted(h, other));
    assert_eq!(hub.value(other, key::KEY_POS_CURRENT), Some(0));
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(123_456));

    let update = Refresh::new().table(&depo(), "DEPO7  ", &[Row::empty()]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the empty table", |h| is_deleted(h, SHARES));
    assert!(!is_deleted(&stage.hub, ROUBLES));
}

#[test]
fn a_bad_amount_makes_only_its_own_holding_stale() {
    let mut stage = started("priv-bad");
    let rows = [
        cash_change("RUB", "T0", &[("POS", "12a")]),
        cash_change("USD", "T1", &[("POS", "900")]),
    ];
    let update = Refresh::new().table(&money(), "", &rows);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the dollars", |h| {
        h.value(DOLLARS, key::KEY_CASH_CURRENT) == Some(900)
    });
    hub.wait("the stale roubles", |h| h.is_stale(ROUBLES));
    assert!(!hub.is_stale(DOLLARS));
    assert!(
        !stage.log().contains("ACC"),
        "no account in the log: {}",
        stage.log()
    );
}

#[test]
fn after_a_lost_connection_what_is_gone_is_deleted() {
    let mut stage = started("priv-lost");
    stage
        .exchange
        .open(&money(), "", &[cash("RUB", "T0", "99")])
        .unwrap();
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the second load", is_loaded);
    assert_eq!(hub.marks, [Stale, ResyncBegin, ResyncEnd]);
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(99));
    assert!(is_deleted(hub, DOLLARS) && !is_deleted(hub, SHARES));
    assert_eq!(hub.value(DOLLARS, key::KEY_CASH_CURRENT), Some(0));

    // The same after a restart of `hw-core`, which knows nothing.
    hub.restart();
    hub.wait("everything again", is_loaded);
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(99));
    assert_eq!(hub.value(SHARES, key::KEY_POS_CURRENT), Some(500));
    assert_eq!(stage.count("connect"), 2);
}

#[test]
fn of_two_rows_with_one_path_only_the_first_is_published() {
    let mut stage = started("priv-twice");
    // `ACC 1` and `ACC-1` are both `ACC_1` in a path.
    let twin = money().full(&[
        ("BANKACC", "ACC 1"),
        ("CURRENCY", "RUB"),
        ("TAG", "T0"),
        ("POS", "777"),
    ]);
    let rows = [twin, cash_change("USD", "T1", &[("POS", "5")])];
    let update = Refresh::new().table(&money(), "", &rows);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the dollars", |h| {
        h.value(DOLLARS, key::KEY_CASH_CURRENT) == Some(5)
    });
    std::thread::sleep(Duration::from_millis(100));
    hub.drain();
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(123_456));
    assert!(stage.log().contains("two rows have the same path"));
}

#[test]
fn a_file_is_published_like_a_load() {
    let lines = r#"{"table":"MONEY","rows":[{"BANKACC":"ACC-1","CURRENCY":"RUB","TAG":"T0","POS":"12.34"}]}
{"table":"DEPO","rows":[{"ACCOUNT":"DEPO7","CODE":"DEMO","POS":5}],"clear":true}
{"table":"DEPO","rows":[{"ACCOUNT":"DEPO7","CODE":"OTHER","POS":6}],"clear":true}"#;
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let hub = replay("priv-replay", program, Some(CONFIG), lines);
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(1234));
    assert_eq!(hub.value(SHARES, key::KEY_POS_CURRENT), Some(0));
    assert!(is_deleted(&hub, SHARES));
}
