//! The whole program, from the calls into the library to the records for `hw-core`.

#[path = "../../hw-adapter-moex-asts/tests/support/mod.rs"]
mod support;

use hw_mtesrl_fake::wire::{char, date, decimal, fixed, int, table, Row, Table};
use hw_mtesrl_fake::{Refresh, Scenario};
use hw_types::account::account_status;
use hw_types::keys as key;
use hw_types::SourceStatus::{ResyncBegin, ResyncEnd, Stale};
use hw_types::{complete_load, flags, BusSlot, Names, StatusPayload};

use support::{replay, Hub, Stage};

const ROUBLES: &str = "PRIV.C001.MXS_1.CASH_RUB_T0";
const DOLLARS: &str = "PRIV.C001.MXS_1.CASH_USD_T1";
const SHARES: &str = "PRIV.C001.MXS_1.POS_DEMO_T0";
/// Money and securities of one client share an account.
const FEED: &str = "PRIV.OPS.SOURCE_100.FEED";

const ACCOUNTS: &str = "
    account = [
        { code = 'ACC-1', type = 'money', owner = 'C001', account = 'MXS_1' },
        { code = 'DEPO7', type = 'securities', owner = 'C001', account = 'MXS_1' },
        { code = 'ACC 1', type = 'money', owner = 'C002', account = 'MXS_1' },
        { code = 'L01+0001', type = 'money', owner = 'C001', account = 'MXS_2' },
        { code = 'L01-0001', type = 'money', owner = 'C002', account = 'MXS_2' },
        { code = 'L01', type = 'money', owner = 'C003', account = 'MXS_2' },
        { code = 'FIRM', type = 'money', owner = 'FIRM', account = 'MXS_1', scope = 'limits' },
        { code = 'FIRM', type = 'securities', owner = 'FIRM', account = 'MXS_1', scope = 'limits' },
    ]";
/// The tables of most tests, without the accounts.
const TABLES: &str = "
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

/// The config with an accounts file for the test `name`.
fn config(name: &str, tables: &str) -> String {
    let file = format!("{}/{name}.accounts.toml", env!("CARGO_TARGET_TMPDIR"));
    std::fs::write(&file, ACCOUNTS).unwrap();
    format!("[private]\naccounts = '{file}'\n{tables}")
}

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
    let config = config(name, TABLES);
    let mut stage = Stage::start(name, program, 100, &config, &[money(), depo()], first_load);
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
    assert_eq!(holdings(hub).len(), 4, "{:?}", hub.ids);
    for (path, key, value) in [
        (ROUBLES, key::KEY_CASH_CURRENT, 123_456),
        (ROUBLES, key::KEY_CASH_OBLIG_BUY, 10_000),
        (ROUBLES, key::KEY_CASH_NET_OBLIG, -7500),
        (DOLLARS, key::KEY_CASH_CURRENT, -700),
        (SHARES, key::KEY_POS_CURRENT, 500),
        (SHARES, key::KEY_POS_NET_OBLIG, 20),
        (ROUBLES, key::KEY_AMT_DECIMALS, 2),
        (SHARES, key::KEY_QTY_DECIMALS, 0),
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
    let other = "PRIV.C001.MXS_1.POS_OTHER_T0";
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
        !["ACC-1", "DEPO7"]
            .iter()
            .any(|code| stage.log().contains(code)),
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

/// The paths of holdings, without the records about accounts and the adapter.
fn holdings(hub: &Hub) -> Vec<&str> {
    let is_record = |path: &&str| path.ends_with(".ACCOUNT") || path.ends_with(".FEED");
    let paths = hub.ids.keys().map(String::as_str);
    let mut paths: Vec<&str> = paths.filter(|path| !is_record(path)).collect();
    paths.sort_unstable();
    paths
}

/// The state of the account, and how many of its holdings are up to date.
fn account(hub: &Hub) -> (Option<i64>, Option<i64>) {
    let of = |key| hub.value("PRIV.C001.MXS_1.ACCOUNT", key);
    (of(key::KEY_STATUS), of(key::KEY_COUNT))
}

fn is_complete(hub: &Hub) -> bool {
    account(hub).0 == Some(account_status::COMPLETE)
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
    let incomplete = |h: &Hub| account(h).0 == Some(account_status::INCOMPLETE);
    stage.hub.wait("the state", incomplete);
    assert!(stage.hub.is_stale(DOLLARS) && !is_deleted(&stage.hub, DOLLARS));

    stage.hub.marks.clear();
    first_load(&stage.exchange);
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    stage.hub.wait("the third load", is_loaded);
    assert_eq!(vouched(&stage.hub), both);
    stage.hub.wait("the state", is_complete);
    assert_eq!(account(&stage.hub).1, Some(4));
    assert!(!stage.hub.is_stale(DOLLARS));

    stage.hub.restart();
    stage.hub.wait("everything again", is_loaded);
    assert_eq!(vouched(&stage.hub), both);
    stage.hub.wait("the state", is_complete);
    assert_eq!(account(&stage.hub).1, Some(4));

    // All holdings are up to date, and still a row belongs to nobody.
    let update = Refresh::new().table(&money(), "", &[cash("", "T1", "5")]);
    stage.exchange.refresh(&update).unwrap();
    let expected = (Some(account_status::INCOMPLETE), Some(4));
    stage.hub.wait("the state", |h| account(h) == expected);
    stage.stop();

    // Only a table with cash.
    let stage = owed("priv-cash", "settle = { label = 'T0' }\nsum = true");
    assert_eq!(vouched(&stage.hub), complete_load::CASH);
}

#[test]
fn two_rows_with_one_path_make_it_stale() {
    let mut stage = started("priv-twice");
    // `T-0` and `T.0` are both `T_0` in a path.
    let path = "PRIV.C001.MXS_1.CASH_RUB_T_0";
    let update = Refresh::new().table(&money(), "", &[cash("RUB", "T-0", "7")]);
    stage.exchange.refresh(&update).unwrap();
    let value = |h: &Hub, path| h.value(path, key::KEY_CASH_CURRENT);
    stage
        .hub
        .wait("the first row", |h| value(h, path) == Some(7));
    let rows = [
        cash("RUB", "T.0", "777"),
        cash_change("USD", "T1", &[("POS", "5")]),
    ];
    let update = Refresh::new().table(&money(), "", &rows);
    stage.exchange.refresh(&update).unwrap();
    let hub = &mut stage.hub;
    hub.wait("the dollars", |h| value(h, DOLLARS) == Some(5));
    hub.wait("the stale roubles", |h| h.is_stale(path));
    assert_eq!(value(hub, path), Some(7));
    assert!(!hub.is_stale(DOLLARS) && !hub.is_stale(ROUBLES));
    // Four of five are up to date.
    let expected = (Some(account_status::INCOMPLETE), Some(4));
    hub.wait("the state", |h| account(h) == expected);
    let log = stage.log();
    assert!(log.contains("several rows have the same path"), "{log}");
}

/// Both were `ACC_1` in a path before, so one client could get the money of another.
#[test]
fn accounts_that_look_alike_belong_to_different_owners() {
    let mut stage = started("priv-alike");
    let other = [
        ("BANKACC", "ACC 1"),
        ("CURRENCY", "RUB"),
        ("TAG", "T0"),
        ("POS", "777"),
    ];
    let update = Refresh::new().table(&money(), "", &[money().full(&other)]);
    stage.exchange.refresh(&update).unwrap();
    let theirs = "PRIV.C002.MXS_1.CASH_RUB_T0";
    stage.hub.wait("the other client", |h| {
        h.value(theirs, key::KEY_CASH_CURRENT) == Some(777)
    });
    assert_eq!(
        stage.hub.value(ROUBLES, key::KEY_CASH_CURRENT),
        Some(123_456)
    );
    assert!(!stage.hub.is_stale(ROUBLES) && !stage.hub.is_stale(theirs));
}

#[test]
fn nothing_is_published_of_an_unknown_account_or_the_positions_of_a_firm() {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let full_codes = format!("log_full_codes = true\n{TABLES}");
    for (name, tables, shown) in [
        ("priv-hidden", TABLES, "account ***99 is not in"),
        (
            "priv-hidden-full",
            &full_codes,
            "account \"XYZ-99\" is not in",
        ),
    ] {
        let of = |code, currency| {
            money().full(&[
                ("BANKACC", code),
                ("CURRENCY", currency),
                ("TAG", "T0"),
                ("POS", "5"),
            ])
        };
        let load = |exchange: &Scenario| {
            // One without a currency: nobody needs to know which holding it is.
            let rows = [
                cash("RUB", "T0", "123456"),
                of("XYZ-99", "RUB"),
                of("XYZ-99", ""),
                of("FIRM", "RUB"),
            ];
            exchange.open(&money(), "", &rows).unwrap();
            let firm = [("ACCOUNT", "FIRM"), ("CODE", "DEMO"), ("POS", "9")];
            let rows = [shares("DEMO", "500"), depo().full(&firm)];
            exchange.open(&depo(), "DEPO7  ", &rows).unwrap();
        };
        let config = config(name, tables);
        let known = [money(), depo()];
        let mut stage = Stage::start(name, program, 100, &config, &known, load);
        stage.hub.wait("the first load", is_loaded);
        // A change of a hidden row, and one that is published, to know when both have come.
        let hidden = [
            ("BANKACC", "XYZ-99"),
            ("CURRENCY", "RUB"),
            ("TAG", "T0"),
            ("POS", "6"),
        ];
        let rows = [
            money().some(&hidden),
            cash_change("RUB", "T0", &[("POS", "8")]),
        ];
        let update = Refresh::new().table(&money(), "", &rows);
        stage.exchange.refresh(&update).unwrap();
        stage.hub.wait("the change", |h| {
            h.value(ROUBLES, key::KEY_CASH_CURRENT) == Some(8)
        });
        let paths = holdings(&stage.hub);
        assert!(stage.hub.value(FEED, key::KEY_COUNT) > Some(0));
        assert_eq!(paths, [ROUBLES, SHARES, "PRIV.FIRM.MXS_1.CASH_RUB_T0"]);
        let both = complete_load::CASH | complete_load::POSITIONS;
        assert_eq!(vouched(&stage.hub), both);
        let log = stage.log();
        assert!(log.contains(shown), "{log}");
        assert_eq!(
            log.matches("is not in the accounts file").count(),
            1,
            "{log}"
        );
        assert_eq!(log.contains("XYZ"), name.ends_with("full"), "{log}");
        assert!(!log.contains("ERROR"), "{log}");
    }
}

/// The last names that came for `path`.
fn names(hub: &Hub, path: &str) -> Option<Names> {
    let id = *hub.ids.get(path)?;
    let of_path = hub.records.iter().filter(|slot| slot.hdr.inst == id);
    of_path.filter_map(BusSlot::as_names).last()
}

#[test]
fn clients_can_read_what_the_exchange_calls_a_holding() {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let tables = "[[private.tables]]
        name = 'STOCK'
        kind = 'position'
        account = 'ACC'
        item = 'CODE'
        settle = { label = 'T0' }
        unit = 'lot'
        values = { current = 'QTY' }";
    let stock = || {
        table("STOCK", 1)
            .field(char("ACC", 12).key())
            .field(char("CODE", 8).key())
            .field(decimal("QTY", 16))
    };
    let row = |code| stock().full(&[("ACC", "DEPO7"), ("CODE", code), ("QTY", "5.00")]);
    let config = config("priv-names", tables);
    let known = [stock()];
    let mut stage = Stage::start("priv-names", program, 100, &config, &known, |exchange| {
        let rows = [row("DEMO+"), row("AB.1"), row("AB-1")];
        exchange.open(&stock(), "", &rows).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    let of = |code: &str| Names {
        code: code.into(),
        unit: "lot".into(),
        ..Names::default()
    };
    let hub = &stage.hub;
    assert_eq!(
        names(hub, "PRIV.C001.MXS_1.POS_DEMO___T0"),
        Some(of("DEMO+"))
    );
    // Two securities with one path: neither name is right.
    let path = "PRIV.C001.MXS_1.POS_AB_1_T0";
    assert!(hub.value(path, key::KEY_POS_CURRENT).is_none());
    let both = names(hub, path).unwrap_or_default();
    assert_eq!(both, Names::default());
}

/// The exchange's own date and time.
fn clock() -> Table {
    table("CLOCK", 3).field(date("DAY"))
}

fn today(day: &str) -> Row {
    clock().full(&[("DAY", day)])
}

/// What is due; every update brings the whole table.
fn dues() -> Table {
    table("DUES", 3)
        .field(char("BANKACC", 12).key())
        .field(char("CURRENCY", 4).key())
        .field(date("DATE").key())
        .field(decimal("DEBIT", 16))
        .field(decimal("CREDIT", 16))
}

fn due(day: &str, debit: &str) -> Row {
    dues().full(&[
        ("BANKACC", "ACC-1"),
        ("CURRENCY", "RUB"),
        ("DATE", day),
        ("DEBIT", debit),
        ("CREDIT", "1.00"),
    ])
}

fn due_stage(name: &str, rows: &[Row], day: &str) -> Stage {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let tables = "trade_date = { table = 'CLOCK', column = 'DAY' }
        [[private.tables]]
        name = 'DUES'
        kind = 'due'
        account = 'BANKACC'
        item = 'CURRENCY'
        date = 'DATE'
        values = { oblig_buy = 'DEBIT', oblig_sell = 'CREDIT' }";
    let config = config(name, tables);
    let mut stage = Stage::start(
        name,
        program,
        100,
        &config,
        &[dues(), clock()],
        |exchange| {
            exchange.open(&dues(), "", rows).unwrap();
            exchange.open(&clock(), "", &[today(day)]).unwrap();
        },
    );
    stage.hub.wait("the first load", is_loaded);
    stage
}

fn tag(number: usize) -> String {
    format!("PRIV.C001.MXS_1.DUE_T{number}_RUB")
}

/// The date and the net amount of a tag.
fn owes(hub: &Hub, number: usize) -> (Option<i64>, Option<i64>) {
    let value = |key| hub.value(&tag(number), key);
    (value(key::KEY_DUE_DATE), value(key::KEY_CASH_NET_OBLIG))
}

#[test]
fn what_is_due_moves_up_with_the_trading_day_and_needs_no_new_paths() {
    let rows = [due("20350615", "3.00"), due("20350618", "5.50")];
    let mut stage = due_stage("priv-due", &rows, "20350615");
    let hub = &stage.hub;
    assert_eq!(owes(hub, 0), (Some(20_350_615), Some(-200)));
    // Nothing is due on the 16th and 17th, so `T1` is the 18th.
    assert_eq!(owes(hub, 1), (Some(20_350_618), Some(-450)));
    assert_eq!(hub.value(&tag(0), key::KEY_AMT_DECIMALS), Some(2));
    for path in [tag(0), tag(1)] {
        assert_eq!(names(hub, &path).unwrap().currency, "RUB", "{path}");
    }
    assert_eq!(vouched(hub), complete_load::DUE);
    assert_eq!(holdings(hub).len(), 2);

    // The day changes before the amounts do: nothing is due today, and yesterday has no tag.
    let update = Refresh::new().table(&clock(), "", &[today("20350616")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the new day", |h| {
        owes(h, 0) == (Some(20_350_616), Some(0)) && !h.is_stale(&tag(0))
    });
    assert_eq!(owes(&stage.hub, 1), (Some(20_350_618), Some(-450)));
    let log = stage.log();
    assert!(log.contains("before the trading date"), "{log}");

    // 30 more days, each with amounts for that day and the two after it.
    for day in 1..=28 {
        let name = |day: i64| (20_350_700 + day).to_string();
        let rows = [
            due(&name(day), "2.00"),
            due(&name(day + 1), "3.00"),
            due(&name(day + 2), "4.00"),
        ];
        let update = Refresh::new()
            .table(&clock(), "", &[today(&name(day))])
            .table(&dues(), "", &rows);
        stage.exchange.refresh(&update).unwrap();
        stage.hub.wait("the next day", |h| {
            let is = |number: i64, net| {
                let place = usize::try_from(number).unwrap();
                owes(h, place) == (Some(20_350_700 + day + number), Some(net))
            };
            is(0, -100) && is(1, -200) && is(2, -300)
        });
    }
    assert_eq!(holdings(&stage.hub).len(), 3);

    // Fewer days than before: the last tags are closed.
    let update = Refresh::new().table(&dues(), "", &[due("20350728", "9.00")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the last tag", |h| is_deleted(h, &tag(2)));
    assert!(is_deleted(&stage.hub, &tag(1)) && !is_deleted(&stage.hub, &tag(0)));
    assert_eq!(owes(&stage.hub, 0).1, Some(-800));
}

#[test]
fn without_a_trading_date_what_is_due_is_stale_and_nothing_is_closed() {
    let mut stage = due_stage("priv-due-clock", &[due("20350615", "3.00")], "20350615");
    // The date is gone, also when the table is loaded again.
    stage.exchange.open(&clock(), "", &[today("0")]).unwrap();
    let update = Refresh::new().table(&clock(), "", &[today("0")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the mark", |h| h.is_stale(&tag(0)));
    let log = stage.log();
    assert!(log.contains("CLOCK: no trading date"), "{log}");
    stage.hub.marks.clear();
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    stage.hub.wait("the second load", is_loaded);
    assert_eq!(vouched(&stage.hub), 0);
    assert!(stage.hub.is_stale(&tag(0)) && !is_deleted(&stage.hub, &tag(0)));
}

#[test]
fn without_a_trading_date_from_the_start_nothing_is_complete() {
    let mut stage = due_stage("priv-due-never", &[due("20350615", "3.00")], "0");
    let is = |state| move |h: &Hub| h.value(FEED, key::KEY_STATUS) == Some(state);
    stage.hub.wait("the state", is(account_status::INCOMPLETE));
    assert!(holdings(&stage.hub).is_empty());
    let update = Refresh::new().table(&clock(), "", &[today("20350615")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the state", is(account_status::COMPLETE));
    assert_eq!(account(&stage.hub).1, Some(1));
}

/// Of several rows with one day nobody knows which is right. The other days are not affected.
#[test]
fn a_day_with_several_types_needs_the_type_in_the_path_or_a_sum() {
    let sides = |debit| [("DEBIT", debit), ("CREDIT", "0.00")];
    let rows = [
        dated_row("ACC-1", "20350615", "A", &sides("3.00")),
        dated_row("ACC-1", "20350615", "B", &sides("4.00")),
        dated_row("ACC-1", "20350616", "A", &sides("5.00")),
    ];
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let start = |name: &str, more: &str| {
        let settings = format!("kind = 'due'\ndate = 'DATE'\n{more}");
        let tables = dated_config("OWED", &settings).replace("kind = 'cash'\n", "");
        let config = config(name, &tables);
        let mut stage = Stage::start(name, program, 100, &config, &[dated("OWED")], |exchange| {
            exchange.open(&dated("OWED"), "", &rows).unwrap();
        });
        stage.hub.wait("the first load", is_loaded);
        stage
    };
    let stage = start("priv-due-twice", "");
    let log = stage.log();
    assert!(log.contains("several rows have the same path"), "{log}");
    assert_eq!(owes(&stage.hub, 0), (None, None));
    assert_eq!(owes(&stage.hub, 1), (Some(20_350_616), Some(-500)));

    let stage = start("priv-due-sum", "sum = true");
    assert_eq!(owes(&stage.hub, 0), (Some(20_350_615), Some(-700)));

    let stage = start("priv-due-type", "type = 'TYPE'");
    let net = |path: &str| {
        let path = format!("PRIV.C001.MXS_1.{path}");
        stage.hub.value(&path, key::KEY_CASH_NET_OBLIG)
    };
    assert_eq!(net("DUE_T0_RUB_A"), Some(-300));
    assert_eq!(net("DUE_T0_RUB_B"), Some(-400));
    assert_eq!(net("DUE_T1_RUB_A"), Some(-500));
    assert_eq!(holdings(&stage.hub).len(), 3);
}

fn limits() -> Table {
    table("LIMITS", 1)
        .field(char("BANKACC", 12).key())
        .field(char("CURRENCY", 4).key())
        .field(decimal("MAX", 16))
        .field(char("ISSET", 1))
}

fn limit(account: &str, max: &str, is_set: &str) -> Row {
    limits().full(&[
        ("BANKACC", account),
        ("CURRENCY", "RUB"),
        ("MAX", max),
        ("ISSET", is_set),
    ])
}

#[test]
fn a_limit_is_published_with_its_places_and_whether_it_is_set() {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let tables = "[[private.tables]]
        name = 'LIMITS'
        kind = 'limit'
        account = 'BANKACC'
        item = 'CURRENCY'
        set = 'ISSET'
        decimals = 4
        values = { value = 'MAX' }";
    let config = config("priv-limit", tables);
    let known = [limits()];
    let mut stage = Stage::start("priv-limit", program, 100, &config, &known, |exchange| {
        let rows = [limit("ACC-1", "10.1234", "Y"), limit("FIRM", "7.00", "N")];
        exchange.open(&limits(), "", &rows).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    let (mine, firm) = ("PRIV.C001.MXS_1.LIMIT_RUB", "PRIV.FIRM.MXS_1.LIMIT_RUB");
    let hub = &stage.hub;
    assert_eq!(hub.value(mine, key::KEY_LIMIT_VALUE), Some(101_234));
    assert_eq!(hub.value(mine, key::KEY_AMT_DECIMALS), Some(4));
    assert_eq!(hub.value(mine, key::KEY_STATUS), Some(1));
    assert_eq!(hub.value(firm, key::KEY_STATUS), Some(0));
    assert_eq!(hub.value(firm, key::KEY_LIMIT_VALUE), None);
    assert_eq!(vouched(hub), complete_load::LIMITS);

    let rows = [limit("ACC-1", "10.1234", "N"), limit("FIRM", "7.00", "Y")];
    let update = Refresh::new().table(&limits(), "", &rows);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the change", |h| {
        h.value(firm, key::KEY_LIMIT_VALUE) == Some(70_000)
            && h.value(mine, key::KEY_STATUS) == Some(0)
    });
    assert_eq!(stage.hub.value(mine, key::KEY_LIMIT_VALUE), Some(0));
}

/// Before, it was rounded, and nobody could see it.
#[test]
fn an_amount_with_too_many_places_is_stale() {
    let row = |debit| dated_row("ACC-1", "20350615", "A", &[("DEBIT", debit)]);
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let tables = dated_config("OWED", "settle = { label = 'T0' }");
    let config = config("priv-fine", &tables);
    let known = [dated("OWED")];
    let mut stage = Stage::start("priv-fine", program, 100, &config, &known, |exchange| {
        exchange.open(&dated("OWED"), "", &[row("1.500")]).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    let debit = |h: &Hub| h.value(ROUBLES, key::KEY_CASH_OBLIG_BUY);
    assert_eq!(debit(&stage.hub), Some(150));
    assert_eq!(stage.hub.value(ROUBLES, key::KEY_AMT_DECIMALS), Some(2));
    stage
        .exchange
        .open(&dated("OWED"), "", &[row("1.505")])
        .unwrap();
    let update = Refresh::new().table(&dated("OWED"), "", &[row("1.505")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the mark", |h| h.is_stale(ROUBLES));
    assert_eq!(debit(&stage.hub), Some(150));
    let log = stage.log();
    assert!(log.contains("more decimal places"), "{log}");
}

/// The key of this table does not say whose row it is.
#[test]
fn a_row_that_goes_to_another_account_takes_no_values_along() {
    let slots = table("SLOTS", 1)
        .field(int("SLOT", 4).key())
        .field(char("BANKACC", 12))
        .field(char("CURRENCY", 4))
        .field(decimal("DEBIT", 16))
        .field(decimal("CREDIT", 16));
    let row = |slot, code, debit| {
        let all = [
            ("SLOT", slot),
            ("BANKACC", code),
            ("CURRENCY", "RUB"),
            ("DEBIT", debit),
        ];
        slots.full(&all)
    };
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let tables = dated_config("SLOTS", "settle = { label = 'T0' }");
    let config = config("priv-slots", &tables);
    let known = [slots.clone()];
    let rows = [
        row("1", "ACC-1", "1.00"),
        row("2", "L01+0001", "2.00"),
        row("3", "XYZ-99", "3.00"),
    ];
    let mut stage = Stage::start("priv-slots", program, 100, &config, &known, |exchange| {
        exchange.open(&slots, "", &rows).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    let debit = |h: &Hub, path| h.value(path, key::KEY_CASH_OBLIG_BUY);
    let mine = "PRIV.C001.MXS_2.CASH_RUB_T0";
    let theirs = "PRIV.C002.MXS_1.CASH_RUB_T0";
    assert_eq!(debit(&stage.hub, ROUBLES), Some(100));

    // The whole row, then one that was hidden, then only the account of a row.
    let rows = [row("1", "ACC 1", "7.00"), row("3", "L01-0001", "4.00")];
    let update = Refresh::new().table(&slots, "", &rows);
    stage.exchange.refresh(&update).unwrap();
    stage
        .hub
        .wait("the new owner", |h| debit(h, theirs) == Some(700));
    stage.hub.wait("the old one", |h| is_deleted(h, ROUBLES));
    let shown = "PRIV.C002.MXS_2.CASH_RUB_T0";
    stage
        .hub
        .wait("the hidden one", |h| debit(h, shown) == Some(400));

    let rows = [
        row("1", "ACC 1", "7.00"),
        row("2", "L01", "9.00"),
        row("3", "L01-0001", "4.00"),
    ];
    stage.exchange.open(&slots, "", &rows).unwrap();
    let change = slots.some(&[("SLOT", "2"), ("BANKACC", "L01")]);
    let update = Refresh::new().table(&slots, "", &[change]);
    stage.exchange.refresh(&update).unwrap();
    let last = "PRIV.C003.MXS_2.CASH_RUB_T0";
    stage
        .hub
        .wait("the table again", |h| debit(h, last) == Some(900));
    stage.hub.wait("the old one", |h| is_deleted(h, mine));
}

/// A table whose rows have no key fields.
fn plain() -> Table {
    table("PLAIN", 1)
        .field(char("BANKACC", 12))
        .field(char("CURRENCY", 4))
        .field(decimal("DEBIT", 16))
        .field(decimal("CREDIT", 16))
}

fn plain_row(currency: &str, debit: &str) -> Row {
    plain().full(&[
        ("BANKACC", "ACC-1"),
        ("CURRENCY", currency),
        ("DEBIT", debit),
    ])
}

fn plain_stage(name: &str, settle: &str, rows: &[Row]) -> Stage {
    let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
    let config = config(name, &dated_config("PLAIN", settle));
    let mut stage = Stage::start(name, program, 100, &config, &[plain()], |exchange| {
        exchange.open(&plain(), "", rows).unwrap();
    });
    stage.hub.wait("the first load", is_loaded);
    stage
}

/// Before, the last row won and nobody could see it.
#[test]
fn without_key_fields_two_rows_of_one_load_make_it_stale() {
    let settle = "settle = { label = 'T0' }";
    let rows = [plain_row("RUB", "1.00"), plain_row("USD", "3.00")];
    let mut stage = plain_stage("priv-plain", settle, &rows);
    let debit = |h: &Hub, path| h.value(path, key::KEY_CASH_OBLIG_BUY);
    // A later row is a change of the first one.
    let update = Refresh::new().table(&plain(), "", &[plain_row("RUB", "2.00")]);
    stage.exchange.refresh(&update).unwrap();
    stage
        .hub
        .wait("the change", |h| debit(h, ROUBLES) == Some(200));
    assert!(!stage.hub.is_stale(ROUBLES));

    let rows = [
        plain_row("RUB", "4.00"),
        plain_row("RUB", "5.00"),
        plain_row("USD", "6.00"),
    ];
    stage.exchange.open(&plain(), "", &rows).unwrap();
    stage.hub.marks.clear();
    stage.exchange.refresh(&Refresh::new().fail(-5)).unwrap();
    stage.hub.wait("the second load", is_loaded);
    assert!(stage.hub.is_stale(ROUBLES));
    assert_eq!(debit(&stage.hub, ROUBLES), Some(200));
    let dollars = "PRIV.C001.MXS_1.CASH_USD_T0";
    assert_eq!(debit(&stage.hub, dollars), Some(600));
    let log = stage.log();
    assert!(log.contains("several rows have the same path"), "{log}");
    assert!(log.contains("PLAIN: no key fields"), "{log}");
}

/// `hw-core` closes only holdings from before the start that are not registered again.
#[test]
fn a_holding_that_is_stale_from_the_start_is_not_called_gone() {
    let rows = [plain_row("RUB", "4.00"), plain_row("RUB", "5.00")];
    let stage = plain_stage("priv-plain-new", "settle = { label = 'T0' }", &rows);
    assert!(stage.hub.ids.contains_key(ROUBLES));
}

#[test]
fn without_key_fields_the_rows_of_a_load_are_added_up_on_request() {
    let settle = "settle = { label = 'T0' }\nsum = true";
    let rows = [plain_row("RUB", "1.00"), plain_row("RUB", "2.50")];
    let mut stage = plain_stage("priv-plain-sum", settle, &rows);
    let debit = |h: &Hub| h.value(ROUBLES, key::KEY_CASH_OBLIG_BUY);
    assert_eq!(debit(&stage.hub), Some(350));

    // Nobody knows which of the two rows this is, so the table is loaded again.
    let rows = [plain_row("RUB", "1.00"), plain_row("RUB", "7.00")];
    stage.exchange.open(&plain(), "", &rows).unwrap();
    let update = Refresh::new().table(&plain(), "", &[plain_row("RUB", "7.00")]);
    stage.exchange.refresh(&update).unwrap();
    stage.hub.wait("the new sum", |h| debit(h) == Some(800));
    assert!(!stage.hub.is_stale(ROUBLES));
    assert_eq!(stage.count("open PLAIN"), 2);
}

/// The program must end before it logs in.
#[test]
fn an_old_config_or_a_bad_accounts_file_ends_the_program() {
    let good = config("priv-refused", TABLES);
    let file = format!("{}/priv-refused", env!("CARGO_TARGET_TMPDIR"));
    let without_type = format!("{file}.type.toml");
    let entry = "[[account]]\ncode = 'ACC-1'\nowner = 'C001'\naccount = 'A1'\n";
    std::fs::write(&without_type, entry).unwrap();
    let old = format!("[private]\nentity = 'DESK1'\n{TABLES}");
    for (config, reason) in [
        (old, "`entity` is no longer used"),
        (format!("[private]\n{TABLES}"), "missing field `accounts`"),
        (
            good.replace("priv-refused", "no-such"),
            "cannot read the accounts file",
        ),
        (
            good.replace("priv-refused.accounts", "priv-refused.type"),
            "line 2: this adapter needs type = ",
        ),
        (
            good.replace("kind = 'cash'", "kind = 'cash'\n    unit = 'lot'"),
            "unit needs kind",
        ),
        (
            good.replace("kind = 'cash'", "kind = 'due'"),
            "date is missing",
        ),
        (
            good.replace("kind = 'cash'", "kind = 'limit'\n    sum = true"),
            "limits cannot be added up",
        ),
        (
            good.replace("settle = { column = 'TAG' }", ""),
            "settle is missing",
        ),
        (
            good.replace("name = 'MONEY'", "name = 'MONEY'\n    set = 'TAG'"),
            "set needs kind",
        ),
    ] {
        let path = format!("{file}.config.toml");
        std::fs::write(&path, config).unwrap();
        let program = env!("CARGO_BIN_EXE_hw-adapter-moex-asts-priv");
        let output = std::process::Command::new(program)
            .args(["--config", &path, "--shm-path", "/no/such/ring"])
            .output()
            .unwrap();
        let log = String::from_utf8(output.stderr).unwrap();
        assert!(!output.status.success() && log.contains(reason), "{log}");
        assert!(!log.contains("ACC-1"), "{log}");
    }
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
        "[[private.tables]]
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
    let config = config(name, &dated_config("OWED", settle));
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
            "C001.MXS_2.CASH_RUB_20350615_A",
            key::KEY_CASH_NET_OBLIG,
            -650,
        ),
        (
            "C001.MXS_2.CASH_RUB_20350615_B",
            key::KEY_CASH_OBLIG_BUY,
            100,
        ),
        (
            "C001.MXS_2.CASH_RUB_20350616_A",
            key::KEY_CASH_OBLIG_SELL,
            700,
        ),
        (
            "C002.MXS_2.CASH_RUB_20350615_A",
            key::KEY_CASH_OBLIG_BUY,
            300,
        ),
    ] {
        let path = format!("PRIV.{path}");
        assert_eq!(hub.value(&path, key), Some(value), "{path}");
        assert!(!hub.is_stale(&path));
    }
    assert_eq!(holdings(hub).len(), 4);
}

#[test]
fn rows_with_one_path_are_added_up_on_request() {
    let mut stage = owed("priv-sum", "settle = { label = 'ALL' }\nsum = true");
    let path = "PRIV.C001.MXS_2.CASH_RUB_ALL";
    let hub = &stage.hub;
    assert_eq!(holdings(hub).len(), 2, "{:?}", hub.ids);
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
    let tables = dated_config("POSITIONS", "settle = { label = 'T0' }");
    let config = config("priv-once", &tables);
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
    let path = "PRIV.C003.MXS_2.CASH_RUB_T0";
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
    let hub = replay(
        "priv-replay",
        program,
        Some(&config("priv-replay", TABLES)),
        lines,
    );
    assert_eq!(hub.value(ROUBLES, key::KEY_CASH_CURRENT), Some(1234));
    assert_eq!(hub.value(SHARES, key::KEY_POS_CURRENT), Some(0));
    assert!(is_deleted(&hub, SHARES));
}
