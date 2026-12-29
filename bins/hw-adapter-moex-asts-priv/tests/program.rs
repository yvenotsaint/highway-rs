//! The whole program, from the calls into the library to the records for `hw-core`.

#[path = "../../hw-adapter-moex-asts/tests/support/mod.rs"]
mod support;

use hw_mtesrl_fake::wire::{char, date, decimal, fixed, int, table, Row, Table};
use hw_mtesrl_fake::{Refresh, Scenario};
use hw_types::keys as key;
use hw_types::SourceStatus::{ResyncBegin, ResyncEnd, Stale};
use hw_types::{complete_load, flags, BusSlot, StatusPayload};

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
    // Loading the table again does not help.
    let still = [
        cash_change("RUB", "T0", &[("POS", "12a")]),
        cash("USD", "T1", "900"),
    ];
    stage.exchange.open(&money(), "", &still).unwrap();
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

/// The kinds that the last load has vouched for.
fn vouched(hub: &Hub) -> u64 {
    let of_source = |slot: &BusSlot| slot.as_status().filter(|status| status.scope == 0);
    let end = |status: &StatusPayload| status.status == ResyncEnd.as_u8();
    let last = hub.records.iter().rev().filter_map(of_source).find(end);
    last.unwrap().detail
}

#[test]
fn a_load_vouches_for_its_kinds_unless_a_row_is_unknown() {
    let both = complete_load::CASH | complete_load::POSITIONS;
    let mut stage = started("priv-vouch");
    assert_eq!(vouched(&stage.hub), both);

    // Without a currency nobody knows which holding the row is.
    let rows = [cash("RUB", "T0", "99"), cash("", "T1", "5")];
    stage.exchange.open(&money(), "", &rows).unwrap();
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    stage.hub.wait("the second load", is_loaded);
    assert_eq!(vouched(&stage.hub), 0);
    assert!(stage.hub.is_stale(DOLLARS) && !is_deleted(&stage.hub, DOLLARS));

    stage.hub.marks.clear();
    first_load(&stage.exchange);
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    stage.hub.wait("the third load", is_loaded);
    assert_eq!(vouched(&stage.hub), both);
    assert!(!stage.hub.is_stale(DOLLARS));

    stage.hub.restart();
    stage.hub.wait("everything again", is_loaded);
    assert_eq!(vouched(&stage.hub), both);
    stage.stop();

    // Only a table with cash.
    let stage = owed("priv-cash", "settle = { label = 'T0' }\nsum = true");
    assert_eq!(vouched(&stage.hub), complete_load::CASH);
}

#[test]
fn two_rows_with_one_path_make_it_stale() {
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
    hub.wait("the stale roubles", |h| h.is_stale(ROUBLES));
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(123_456));
    assert!(!hub.is_stale(DOLLARS));
    let log = stage.log();
    assert!(log.contains("several rows have the same path"), "{log}");
}

/// Claims and liabilities for every settlement date and type.
fn dated(name: &str) -> Table {
    table(name, 1)
        .field(char("BANKACC", 12).key())
        .field(char("CURRENCY", 4).key())
        .field(date("DATE").key())
        .field(char("TYPE", 1).key())
        .field(decimal("DEBIT", 16))
        .field(decimal("CREDIT", 16))
}

fn dated_row(account: &str, day: &str, kind: &str, values: &[(&str, &str)]) -> Row {
    let mut all = vec![
        ("BANKACC", account),
        ("CURRENCY", "RUB"),
        ("DATE", day),
        ("TYPE", kind),
    ];
    all.extend(values);
    dated("OWED").full(&all)
}

fn dated_config(name: &str, settle: &str) -> String {
    format!(
        "[private]
        entity = 'DESK1'
        [[private.tables]]
        name = '{name}'
        kind = 'cash'
        account = 'BANKACC'
        item = 'CURRENCY'
        {settle}
        values = {{ oblig_buy = 'DEBIT', oblig_sell = 'CREDIT' }}"
    )
}

fn owed(name: &str, settle: &str) -> Stage {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let config = dated_config("OWED", settle);
    let known = [dated("OWED")];
    let mut stage = Stage::start(name, program, 100, &config, &known, |exchange| {
        let sides = [("DEBIT", "10.50"), ("CREDIT", "4.00")];
        let rows = [
            dated_row("L01+0001", "20350615", "A", &sides),
            dated_row("L01+0001", "20350615", "B", &[("DEBIT", "1.00")]),
            dated_row("L01+0001", "20350616", "A", &[("CREDIT", "7.00")]),
            dated_row("L01-0001", "20350615", "A", &[("DEBIT", "3.00")]),
        ];
        exchange.open(&dated("OWED"), "", &rows).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    stage
}

#[test]
fn several_columns_and_the_sign_in_an_account_keep_rows_apart() {
    let stage = owed("priv-columns", "settle = { columns = ['DATE', 'TYPE'] }");
    let hub = &stage.hub;
    for (path, key, value) in [
        (
            "L01__0001.CASH_RUB_20350615_A",
            key::KEY_CASH_NET_OBLIG,
            -650,
        ),
        (
            "L01__0001.CASH_RUB_20350615_B",
            key::KEY_CASH_OBLIG_BUY,
            100,
        ),
        (
            "L01__0001.CASH_RUB_20350616_A",
            key::KEY_CASH_OBLIG_SELL,
            700,
        ),
        ("L01_0001.CASH_RUB_20350615_A", key::KEY_CASH_OBLIG_BUY, 300),
    ] {
        let path = format!("PRIV.DESK1.{path}");
        assert_eq!(hub.value(&path, key), Some(value), "{path}");
        assert!(!hub.is_stale(&path));
    }
    assert_eq!(hub.ids.len(), 4);
}

#[test]
fn rows_with_one_path_are_added_up_on_request() {
    let mut stage = owed("priv-sum", "settle = { label = 'ALL' }\nsum = true");
    let path = "PRIV.DESK1.L01__0001.CASH_RUB_ALL";
    let hub = &stage.hub;
    assert_eq!(hub.ids.len(), 2, "{:?}", hub.ids);
    for (key, value) in [
        (key::KEY_CASH_OBLIG_BUY, 1150),
        (key::KEY_CASH_OBLIG_SELL, 1100),
        (key::KEY_CASH_NET_OBLIG, -50),
    ] {
        assert_eq!(hub.value(path, key), Some(value));
    }
    let row = dated("OWED").some(&[
        ("BANKACC", "L01+0001"),
        ("CURRENCY", "RUB"),
        ("DATE", "20350616"),
        ("TYPE", "A"),
        ("CREDIT", "0000000000008.00"),
    ]);
    let update = Refresh::new().table(&dated("OWED"), "", &[row]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the new sum", |h| {
        h.value(path, key::KEY_CASH_NET_OBLIG) == Some(50)
    });
}

#[test]
fn a_damaged_holding_is_loaded_again() {
    let mut stage = started("priv-reload");
    let update = |position| {
        let row = cash_change("RUB", "T0", &[("POS", position)]);
        Refresh::new().table(&money(), "", &[row])
    };
    let rows = [cash("RUB", "T0", "555"), cash("USD", "T1", "-700")];
    stage.exchange.open(&money(), "", &rows).unwrap();
    stage.exchange.refresh(&update("12a")).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the healed roubles", |h| {
        h.value(ROUBLES, key::KEY_CASH_CURRENT) == Some(555)
    });
    assert!(!hub.is_stale(ROUBLES) && !hub.is_stale(DOLLARS));
    assert_eq!(stage.count("open MONEY"), 2);
    assert_eq!(stage.count("connect"), 1);
}

/// The exchange sends the rows of this table only once per session.
#[test]
fn a_damaged_table_that_loads_only_once_needs_a_new_session() {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let config = dated_config("POSITIONS", "settle = { label = 'T0' }");
    let positions = dated("POSITIONS");
    let known = [positions.clone()];
    let row = |debit: &str| dated_row("L01", "20350615", "A", &[("DEBIT", debit)]);
    let mut stage = Stage::start("priv-once", program, 100, &config, &known, |exchange| {
        exchange.open(&positions, "", &[row("1.00")]).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    stage.exchange.open(&positions, "", &[row("2.00")]).unwrap();
    let update = Refresh::new().table(&positions, "", &[row("2x")]);
    stage.exchange.refresh(&update).unwrap();
    let path = "PRIV.DESK1.L01.CASH_RUB_T0";
    stage.hub.wait("the new session", |h| {
        h.value(path, key::KEY_CASH_OBLIG_BUY) == Some(200)
    });
    assert_eq!(stage.count("close"), 0);
    assert_eq!(stage.count("connect"), 2);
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
