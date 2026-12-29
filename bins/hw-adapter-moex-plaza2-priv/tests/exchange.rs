//! The whole program against a made-up exchange, through a library with CGate's interface.

#![cfg(unix)]

#[path = "../../../crates/hw-plaza2/tests/support/mod.rs"]
mod support;

use hw_types::account::account_status;
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT,
    KEY_CASH_OPEN, KEY_COUNT, KEY_DECIMALS, KEY_LIMIT_VALUE, KEY_LOADED_AT, KEY_POS_AVG_PRICE,
    KEY_POS_CURRENT, KEY_POS_OPEN, KEY_POS_VM, KEY_QTY_DECIMALS, KEY_STATUS, KEY_UPDATE_NO,
};
use hw_types::SourceStatus::Online;
use hw_types::{complete_load, is_private_path, KeyId, Names};
use serde_json::{json, Value};
use support::{future, Exchange, Fields, Hub, Program, CONTRACTS, CONTRACT_TABLES};

const MONEY: &str = "FORTS_PART_REPL";
const POSITIONS: &str = "FORTS_POS_REPL";
const MONEY_TABLE: Fields<'static> = (
    "part",
    "client_code c7, money_free d26.2, money_blocked d26.2, money_old d26.2, \
     money_amount d26.2, money_pledge_amount d26.2, limits_set i1",
);
const POSITION_TABLE: Fields<'static> = (
    "position",
    "client_code c7, isin_id i4, xpos i8, xopen_qty i8, waprice d16.5, account_type i1",
);

const CASH: &str = "PRIV.C001.MXD_1.CASH_RUB";
const LIMIT: &str = "PRIV.C001.MXD_1.LIMIT_RUB";
const ACCOUNT: &str = "PRIV.C001.MXD_1.ACCOUNT";
const POSITION: &str = "PRIV.C001.MXD_1.POS_AAH1";
const SOURCE_ID: u16 = 200;
const FEED: &str = "PRIV.OPS.SOURCE_200.FEED";
/// One client with one account.
const ACCOUNTS: &str = "[[account]]\ncode = \"test001\"\nowner = \"C001\"\naccount = \"MXD_1\"\n";
/// Two more codes that differ from the first one only in a letter's case or a sign, and the
/// firm, which has only money.
const MORE_ACCOUNTS: &str = "\
    [[account]]\ncode = \"TEST001\"\nowner = \"C002\"\naccount = \"MXD_1\"\n\
    [[account]]\ncode = \"TST-001\"\nowner = \"C003\"\naccount = \"MXD_1\"\n\
    [[account]]\ncode = \"TST_001\"\nowner = \"C004\"\naccount = \"MXD_1\"\n\
    [[account]]\ncode = \"FIRM\"\nowner = \"FIRM\"\naccount = \"MXD_1\"\nscope = \"limits\"\n";

fn money(free: &str) -> Value {
    json!({"client_code": "test001", "money_free": free, "money_blocked": "250.50",
           "money_old": "900.00", "money_amount": "-1000.25", "money_pledge_amount": "10.00",
           "limits_set": 1})
}

/// `row` of another client code.
fn of(code: &str, mut row: Value) -> Value {
    row["client_code"] = code.into();
    row
}

fn position(isin_id: i64, current: i64) -> Value {
    json!({"client_code": "test001", "isin_id": isin_id, "xpos": current, "xopen_qty": 4,
           "waprice": "100.12345"})
}

/// The number of holdings, without the records about accounts and the adapter.
fn holdings(hub: &Hub) -> usize {
    let all = hub.registry.match_pattern("*").into_iter();
    let paths = all.filter_map(|id| hub.registry.meta_for(id));
    let is_record = |path: &str| path.ends_with(".ACCOUNT") || path.ends_with(".FEED");
    paths.filter(|meta| !is_record(&meta.path)).count()
}

/// The state of the account, and how many of its holdings are up to date.
fn account(setup: &Setup) -> [Option<i64>; 2] {
    let number = setup.hub.value(ACCOUNT, KEY_UPDATE_NO);
    assert_eq!(number.map(|number| number % 2), Some(0));
    [KEY_STATUS, KEY_COUNT].map(|key| setup.hub.value(ACCOUNT, key))
}

struct Setup {
    // Dropped first, so that it does not outlive its files.
    program: Program,
    exchange: Exchange,
    hub: Hub,
}

impl Setup {
    /// The program with this accounts file.
    fn with_accounts(name: &str, accounts: &str, more: &str) -> Self {
        Self::start(name, accounts, more, |_| {})
    }

    /// The program, online with one future, one account and one position.
    fn online(name: &str) -> Self {
        Self::with(name, "", |_| {})
    }

    /// The same with more in the config, and streams that `load` opens.
    fn with(name: &str, more: &str, load: impl FnOnce(&mut Exchange)) -> Self {
        Self::start(name, ACCOUNTS, more, load)
    }

    /// `more` begins with settings of the first level, if it has any.
    fn start(name: &str, accounts: &str, more: &str, load: impl FnOnce(&mut Exchange)) -> Self {
        let mut exchange = Exchange::new(name);
        exchange.define(CONTRACTS, &CONTRACT_TABLES);
        exchange.define(MONEY, &[MONEY_TABLE]);
        exchange.define(POSITIONS, &[POSITION_TABLE]);
        let ring = exchange.script.dir.join("ring");
        let hub = Hub::new(ring.clone(), SOURCE_ID);
        let accounts_file = exchange.script.dir.join("accounts.toml");
        std::fs::write(&accounts_file, accounts).unwrap();
        let stream = |key: &str, name: &str| {
            format!("[streams.{key}]\nname = \"{name}\"\nscheme_file = \"none.ini\"\n")
        };
        let config = format!(
            "ring = \"{}\"\nsource_id = {SOURCE_ID}\naccounts = \"{}\"\n{more}{}{}{}",
            ring.display(),
            accounts_file.display(),
            stream("contracts", CONTRACTS),
            stream("money", MONEY),
            stream("positions", POSITIONS),
        );
        let binary = env!("CARGO_BIN_EXE_hw-adapter-moex-plaza2-priv");
        let program = Program::start(binary, &exchange, &config);
        let mut setup = Self {
            program,
            exchange,
            hub,
        };
        setup.load(1);
        load(&mut setup.exchange);
        setup.settle();
        assert_eq!(setup.hub.source_states.last(), Some(&Online));
        setup
    }

    fn load(&mut self, times: usize) {
        // The position is there before the contract that gives it its name.
        self.load_positions(times, &[((1, 1), position(10, -3))]);
        let exchange = &mut self.exchange;
        exchange.open(MONEY, times);
        exchange.rows(MONEY, "part", &[((1, 1), money("749.75"))]);
        exchange.online(MONEY);
        exchange.open(CONTRACTS, times);
        let rows = [((1, 1), future(10, 7, "AAH1"))];
        exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
        exchange.online(CONTRACTS);
    }

    fn load_positions(&mut self, times: usize, rows: &[((i64, i64), Value)]) {
        let how = self.exchange.open(POSITIONS, times);
        assert_eq!(how, "mode=snapshot+online");
        self.exchange.rows(POSITIONS, "position", rows);
        self.exchange.online(POSITIONS);
    }

    /// Load the positions again, with `more` next to the usual one.
    fn load_again(&mut self, times: usize, more: &[((i64, i64), Value)]) {
        self.hub.complete = 99;
        self.exchange.clear(POSITIONS, "position", i64::MAX);
        let mut rows = vec![((1, 1), position(10, -3))];
        rows.extend_from_slice(more);
        self.load_positions(times, &rows);
        self.settle();
        assert_eq!(self.hub.source_states.last(), Some(&Online));
    }

    fn settle(&mut self) {
        self.exchange.sync();
        self.hub.pump();
    }

    fn values(&self, path: &str, keys: &[KeyId]) -> Vec<Option<i64>> {
        keys.iter().map(|key| self.hub.value(path, *key)).collect()
    }

    fn end(self) {
        self.program.stop();
        self.exchange.script.assert_clean();
    }
}

#[test]
fn money_and_positions_are_published_under_private_paths() {
    let mut setup = Setup::online("priv");
    assert!(is_private_path(CASH) && is_private_path(POSITION));
    assert_eq!(
        setup.values(
            CASH,
            &[
                KEY_CASH_OPEN,
                KEY_CASH_CURRENT,
                KEY_CASH_BLOCKED,
                KEY_CASH_AVAIL,
                KEY_CASH_COLLATERAL
            ]
        ),
        [
            Some(90_000),
            Some(-101_025),
            Some(25_050),
            Some(74_975),
            Some(1000)
        ]
    );
    assert_eq!(
        setup.values(
            POSITION,
            &[
                KEY_POS_CURRENT,
                KEY_POS_OPEN,
                KEY_POS_AVG_PRICE,
                KEY_DECIMALS
            ]
        ),
        [Some(-3), Some(4), Some(10_012_345), Some(5)]
    );
    // Nothing else, in particular nothing of the market.
    assert_eq!(holdings(&setup.hub), 3);

    setup.hub.records = 0;
    setup.exchange.begin(MONEY);
    setup.exchange.row(MONEY, "part", (1, 5), money("1.00"));
    setup.settle();
    assert_eq!(setup.hub.records, 0);
    setup.exchange.commit(MONEY);
    setup.settle();
    assert_eq!(setup.hub.value(CASH, KEY_CASH_AVAIL), Some(100));
    // The value, between the two numbers of its account.
    assert_eq!(setup.hub.records, 3);
    setup.end();
}

#[test]
fn the_limit_says_whether_it_is_set() {
    let mut setup = Setup::online("limit");
    let keys = [KEY_LIMIT_VALUE, KEY_STATUS, KEY_AMT_DECIMALS];
    // With the pledges, unlike `CASH_CURRENT`.
    assert_eq!(
        setup.values(LIMIT, &keys),
        [Some(-100_025), Some(1), Some(2)]
    );
    assert_eq!(setup.values(CASH, &[KEY_AMT_DECIMALS]), [Some(2)]);
    assert_eq!(setup.values(POSITION, &[KEY_QTY_DECIMALS]), [Some(0)]);

    // Not checked by the exchange: a number here would look like a limit.
    let mut free = money("749.75");
    free["limits_set"] = 0.into();
    setup.exchange.rows(MONEY, "part", &[((1, 5), free)]);
    setup.settle();
    assert_eq!(setup.values(LIMIT, &keys), [Some(0), Some(0), Some(2)]);
    assert_eq!(setup.hub.value(CASH, KEY_CASH_CURRENT), Some(-101_025));

    setup.exchange.clear(MONEY, "part", i64::MAX);
    setup.settle();
    assert!(setup.hub.is_stale(LIMIT));
    setup.end();
}

#[test]
fn a_closed_position_is_zero_and_missing_money_is_stale() {
    let mut setup = Setup::online("closed");
    let mut gone = position(10, -3);
    gone["replAct"] = 9.into();
    let rows = [((1, 5), gone)];
    setup.exchange.rows(POSITIONS, "position", &rows);
    setup.exchange.clear(MONEY, "part", i64::MAX);
    setup.settle();
    assert_eq!(
        setup.values(POSITION, &[KEY_POS_CURRENT, KEY_POS_OPEN]),
        [Some(0), Some(0)]
    );
    assert!(setup.hub.is_online(POSITION));
    assert!(setup.hub.is_stale(CASH));
    setup.end();
}

/// The exchange clears the table before it sends the positions again.
#[test]
fn a_cleared_position_is_stale_until_the_stream_is_loaded_again() {
    let mut setup = Setup::online("cleared");
    let mut check = |times: usize, revision: i64, in_transaction: bool| {
        if in_transaction {
            setup.exchange.begin(POSITIONS);
        }
        setup.exchange.clear(POSITIONS, "position", revision);
        if in_transaction {
            setup.exchange.commit(POSITIONS);
        }
        setup.settle();
        assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(-3));
        assert!(setup.hub.is_stale(POSITION));

        setup.load_positions(times, &[((1, 1), position(10, -3))]);
        setup.settle();
        assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(-3));
        assert!(setup.hub.is_online(POSITION) && setup.hub.is_online(CASH));
    };
    check(2, i64::MAX, false);
    check(3, i64::MAX, true);
    check(4, 2, false);

    // A clear that removes nothing changes nothing.
    setup.exchange.clear(POSITIONS, "position", 1);
    setup.settle();
    assert!(setup.hub.is_online(POSITION));

    // Now the position does not come back.
    setup.exchange.clear(POSITIONS, "position", i64::MAX);
    setup.load_positions(5, &[]);
    setup.settle();
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(0));
    assert!(setup.hub.is_online(POSITION));
    setup.end();
}

#[test]
fn a_position_closed_while_the_connection_was_lost_becomes_zero() {
    let mut setup = Setup::online("lost");
    setup.exchange.script.play("drop\n");
    setup.hub.wait("the mark", |hub| hub.is_stale(CASH));
    assert!(setup.hub.is_stale(POSITION));
    setup.exchange.open(POSITIONS, 2);
    let rows = [((1, 1), position(10, -3))];
    setup.exchange.rows(POSITIONS, "position", &rows);
    // A clear while the stream is loading does not start it again.
    setup.exchange.clear(POSITIONS, "position", i64::MAX);
    setup.exchange.online(POSITIONS);
    setup.exchange.open(MONEY, 2);
    let rows = [((1, 1), money("749.75"))];
    setup.exchange.rows(MONEY, "part", &rows);
    setup.exchange.online(MONEY);
    setup.exchange.open(CONTRACTS, 2);
    let rows = [((1, 1), future(10, 7, "AAH1"))];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup.exchange.online(CONTRACTS);
    setup.settle();
    assert!(setup.hub.is_online(CASH) && setup.hub.is_online(POSITION));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(0));
    setup.end();
}

#[test]
fn a_position_waits_for_the_code_of_its_contract() {
    let mut setup = Setup::online("unnamed");
    let rows = [((2, 5), position(11, 8))];
    setup.exchange.rows(POSITIONS, "position", &rows);
    setup.settle();
    assert_eq!(holdings(&setup.hub), 3);
    let stderr = setup.program.stderr();
    assert!(stderr.contains("contract 11 is not published"), "{stderr}");
    assert_eq!(account(&setup), [Some(account_status::INCOMPLETE), Some(3)]);

    let rows = [((2, 5), future(11, 7, "BBH1"))];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup.settle();
    let path = "PRIV.C001.MXD_1.POS_BBH1";
    assert_eq!(setup.hub.value(path, KEY_POS_CURRENT), Some(8));
    assert_eq!(account(&setup), [Some(account_status::COMPLETE), Some(4)]);
    setup.end();
}

/// Money is never vouched for: no row does not mean no money.
#[test]
fn a_load_vouches_for_the_positions_unless_one_is_missing() {
    let mut setup = Setup::online("vouch");
    assert_eq!(setup.hub.complete, complete_load::POSITIONS);

    // An open position in a contract without a code.
    let rows = [((2, 5), position(11, 8))];
    setup.load_again(2, &rows);
    assert_eq!(setup.hub.complete, 0);
    // The same without a size.
    let rows = [((2, 5), position(11, 0))];
    setup.load_again(3, &rows);
    assert_eq!(setup.hub.complete, complete_load::POSITIONS);
    // A row without an account.
    let mut unreadable = position(10, 8);
    unreadable["client_code"] = "".into();
    setup.load_again(4, &[((2, 5), unreadable)]);
    assert_eq!(setup.hub.complete, 0);
    setup.load_again(5, &[]);
    assert_eq!(setup.hub.complete, complete_load::POSITIONS);
    setup.end();
}

/// Each of these pairs had one path before, and one client saw the values of the other.
#[test]
fn codes_that_look_alike_belong_to_different_owners() {
    let mut setup = Setup::with_accounts("alike", &(ACCOUNTS.to_owned() + MORE_ACCOUNTS), "");
    let codes = ["TEST001", "TST-001", "TST_001"];
    let mut rows = Vec::new();
    let mut positions = Vec::new();
    for (code, number) in codes.iter().zip(2..) {
        rows.push(((number, 5), of(code, money(&format!("{number}.00")))));
        positions.push(((number, 5), of(code, position(10, number * 10))));
    }
    setup.exchange.rows(MONEY, "part", &rows);
    setup.exchange.rows(POSITIONS, "position", &positions);
    setup.settle();
    for (owner, number) in [("C002", 2), ("C003", 3), ("C004", 4)] {
        let value = |item, key| setup.hub.value(&format!("PRIV.{owner}.MXD_1.{item}"), key);
        assert_eq!(value("CASH_RUB", KEY_CASH_AVAIL), Some(number * 100));
        assert_eq!(value("POS_AAH1", KEY_POS_CURRENT), Some(number * 10));
    }
    assert_eq!(setup.hub.value(CASH, KEY_CASH_AVAIL), Some(74_975));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(-3));
    assert_eq!(holdings(&setup.hub), 12);
    setup.end();
}

#[test]
fn a_firm_has_money_and_no_positions() {
    let mut setup = Setup::with_accounts("firm", &(ACCOUNTS.to_owned() + MORE_ACCOUNTS), "");
    let rows = [((2, 5), of("FIRM", money("5.00")))];
    setup.exchange.rows(MONEY, "part", &rows);
    // Also in a contract without a code: nobody misses it.
    let rows = [
        ((2, 5), of("FIRM", position(10, 8))),
        ((3, 5), of("FIRM", position(11, 8))),
    ];
    setup.load_again(2, &rows);
    let cash = setup.hub.value("PRIV.FIRM.MXD_1.CASH_RUB", KEY_CASH_AVAIL);
    assert_eq!(cash, Some(500));
    assert_eq!(holdings(&setup.hub), 5);
    assert_eq!(setup.hub.complete, complete_load::POSITIONS);
    let stderr = setup.program.stderr();
    let is_quiet = !stderr.contains("not published") && !stderr.contains("not in the accounts");
    assert!(is_quiet, "{stderr}");
    setup.end();
}

#[test]
fn nothing_is_published_of_a_code_that_the_file_lacks() {
    for (name, setting, shown) in [
        ("lacks", "", "client code ***77 is not"),
        (
            "lacksfull",
            "log_full_codes = true\n",
            "client code \"XYZ9977\" is not",
        ),
    ] {
        let mut setup = Setup::with_accounts(name, ACCOUNTS, setting);
        for revision in 5..7 {
            let rows = [((2, revision), of("XYZ9977", money("5.00")))];
            setup.exchange.rows(MONEY, "part", &rows);
            let rows = [
                ((2, revision), of("XYZ9977", position(10, 8))),
                ((3, revision), of("XYZ9977", position(11, revision))),
            ];
            setup.exchange.rows(POSITIONS, "position", &rows);
        }
        setup.settle();
        assert_eq!(holdings(&setup.hub), 3);
        let stderr = setup.program.stderr();
        assert_eq!(stderr.matches("WARN").count(), 1, "{stderr}");
        assert_eq!(setup.hub.value(FEED, KEY_COUNT), Some(1));
        assert!(stderr.contains(shown), "{stderr}");
        assert_eq!(stderr.contains("XYZ9977"), !setting.is_empty(), "{stderr}");
        assert!(stderr.contains("unknown codes so far: 1"), "{stderr}");
        // The positions of the others are still complete.
        let rows = [((2, 9), of("XYZ9977", position(11, 8)))];
        setup.load_again(2, &rows);
        assert_eq!(setup.hub.complete, complete_load::POSITIONS);
        setup.end();
    }
}

/// Before, the row with the greater number won and nobody could see it.
#[test]
fn two_rows_for_one_holding_make_it_stale() {
    let mut setup = Setup::online("double");
    let mut second = position(10, 50);
    second["account_type"] = 1.into();
    let rows = [((2, 5), second.clone())];
    setup.exchange.rows(POSITIONS, "position", &rows);
    let rows = [((2, 5), money("5.00"))];
    setup.exchange.rows(MONEY, "part", &rows);
    setup.settle();
    for (path, key, before) in [
        (POSITION, KEY_POS_CURRENT, -3),
        (CASH, KEY_CASH_AVAIL, 74_975),
    ] {
        assert!(setup.hub.is_stale(path), "{path}");
        assert_eq!(setup.hub.value(path, key), Some(before));
    }
    let stderr = setup.program.stderr();
    let of_position =
        format!("{POSITION} has several rows and is stale; they differ in account_type");
    assert!(stderr.contains(&of_position), "{stderr}");
    assert!(
        stderr.contains(&format!("{CASH} has several rows and is stale\n")),
        "{stderr}"
    );
    assert!(!stderr.contains("test001"), "{stderr}");

    // One of the rows ends, so the other one counts again.
    for (stream, table, mut gone) in [
        (POSITIONS, "position", second.clone()),
        (MONEY, "part", money("5.00")),
    ] {
        gone["replAct"] = 9.into();
        setup.exchange.rows(stream, table, &[((2, 6), gone)]);
    }
    setup.settle();
    assert!(setup.hub.is_online(POSITION) && setup.hub.is_online(CASH));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(-3));

    // Such a load does not say that other positions are closed.
    setup.load_again(2, &[((2, 5), second.clone())]);
    assert!(setup.hub.is_stale(POSITION));
    assert_eq!(setup.hub.complete, 0);

    // Both rows end.
    let mut rows = [((1, 7), position(10, -3)), ((2, 7), second)];
    for (_, row) in &mut rows {
        row["replAct"] = 9.into();
    }
    setup.exchange.rows(POSITIONS, "position", &rows);
    setup.settle();
    assert!(setup.hub.is_online(POSITION));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(0));
    setup.end();
}

/// The exchange can replace a row by one with another number.
#[test]
fn a_row_replaced_within_a_transaction_is_no_second_row() {
    let mut setup = Setup::online("replaced");
    setup.exchange.begin(POSITIONS);
    let mut gone = position(10, -3);
    gone["replAct"] = 9.into();
    // The new row comes first.
    for (key, row) in [((2, 5), position(10, 7)), ((1, 6), gone)] {
        setup.exchange.row(POSITIONS, "position", key, row);
    }
    setup.exchange.commit(POSITIONS);
    setup.settle();
    assert!(setup.hub.is_online(POSITION));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(7));
    assert!(!setup.program.stderr().contains("several rows"));
    setup.end();
}

/// The program must end before it logs in.
#[test]
fn an_old_config_or_a_bad_accounts_file_ends_the_program() {
    let dir = std::env::temp_dir().join(format!("hw-plaza2-refused-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let accounts = dir.join("accounts.toml");
    let named = format!("accounts = \"{}\"\n", accounts.display());
    let twice = ACCOUNTS.replace("C001", "C002") + ACCOUNTS;
    for (settings, content, reason) in [
        (
            "entity = \"DEMO\"\n",
            ACCOUNTS,
            "`entity` is no longer used",
        ),
        ("", ACCOUNTS, "missing field `accounts`"),
        (named.as_str(), "", "has no [[account]]"),
        (named.as_str(), &twice, "lines 2 and 6: the same code twice"),
        (
            "accounts = \"/no/such/file\"\n",
            "",
            "cannot read the accounts file /no/such/file",
        ),
    ] {
        std::fs::write(&accounts, content).unwrap();
        let stream = "{ name = \"X\", scheme_file = \"none.ini\" }";
        let config = format!(
            "ring = \"/no/such/ring\"\nsource_id = {SOURCE_ID}\n{settings}\
             cgate = {{ library = \"/no/such/library\", environment = \"\", connection = \"\" }}\n\
             streams = {{ contracts = {stream}, money = {stream}, positions = {stream} }}\n"
        );
        let file = dir.join("config.toml");
        std::fs::write(&file, config).unwrap();
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_hw-adapter-moex-plaza2-priv"))
            .arg("--config")
            .arg(&file)
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            !output.status.success() && stderr.contains(reason),
            "{stderr}"
        );
        assert!(!stderr.contains("test001"), "{stderr}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The example files must stay usable.
#[test]
fn the_example_files_fit() {
    let deploy = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
    let accounts = deploy.join("moex-plaza2-priv.accounts.example.toml");
    let map = hw_accounts::AccountMap::load_clients(&accounts).unwrap();
    assert!(map.code_count() > 1);
    let config = std::fs::read_to_string(deploy.join("moex-plaza2-priv.example.toml")).unwrap();
    assert!(config.contains("\naccounts = ") && !config.contains("\nentity"));
}

#[test]
fn the_record_of_an_account_says_whether_it_is_complete() {
    let mut setup = Setup::online("record");
    let complete = [Some(account_status::COMPLETE), Some(3)];
    assert_eq!(account(&setup), complete);
    let loaded_at = setup.hub.value(ACCOUNT, KEY_LOADED_AT);
    assert!(loaded_at.is_some_and(|time| time > 0));
    assert_eq!(setup.hub.value(FEED, KEY_COUNT), Some(0));
    let status = |setup: &Setup| setup.hub.value(FEED, KEY_STATUS);
    assert_eq!(status(&setup), Some(account_status::COMPLETE));

    // A second row for the money: nobody knows which one is right.
    setup
        .exchange
        .rows(MONEY, "part", &[((2, 5), money("5.00"))]);
    setup.settle();
    assert_eq!(account(&setup), [Some(account_status::INCOMPLETE), Some(1)]);
    assert_eq!(status(&setup), Some(account_status::INCOMPLETE));
    assert_eq!(setup.hub.value(ACCOUNT, KEY_LOADED_AT), loaded_at);

    // It goes stale with the holdings, and a load brings it back.
    setup.exchange.script.play("drop\n");
    setup.hub.wait("the mark", |hub| {
        hub.is_stale(ACCOUNT) && hub.is_stale(FEED)
    });
    setup.load(2);
    setup.settle();
    assert_eq!(account(&setup), complete);
    assert!(setup.hub.value(ACCOUNT, KEY_LOADED_AT) > loaded_at);

    // A new hub gets it too.
    setup.hub.restart();
    let state = |hub: &Hub| hub.source_states.last() == Some(&Online);
    setup.hub.wait("everything", state);
    setup.settle();
    assert_eq!(account(&setup), complete);
    setup.end();
}

#[test]
fn clients_can_read_what_the_exchange_calls_a_holding() {
    let mut setup = Setup::with("names", "", |exchange| {
        let mut contract = future(11, 7, "aa-3.35");
        contract["name"] = "Demo future".into();
        exchange.rows(CONTRACTS, "fut_sess_contents", &[((2, 5), contract)]);
        exchange.rows(POSITIONS, "position", &[((2, 5), position(11, 6))]);
    });
    let names = |setup: &Setup, path: &str| {
        let id = setup.hub.registry.resolve(path).expect(path);
        setup.hub.registry.names_for(id).expect(path)
    };
    let of_position = Names {
        code: "aa-3.35".into(),
        name: "Demo future".into(),
        currency: "RUB".into(),
        unit: "contract".into(),
    };
    let of_money = Names {
        currency: "RUB".into(),
        ..Names::default()
    };
    let position = "PRIV.C001.MXD_1.POS_AA-3_35";
    for _ in 0..2 {
        assert_eq!(names(&setup, position), of_position);
        assert_eq!(names(&setup, CASH), of_money);
        assert_eq!(names(&setup, LIMIT), of_money);
        // A new hub does not know them.
        setup.hub.restart();
        let state = |hub: &Hub| hub.source_states.last() == Some(&Online);
        setup.hub.wait("everything", state);
        setup.hub.pump();
    }
    setup.end();
}

#[test]
fn a_restarted_hub_gets_everything_from_memory() {
    let mut setup = Setup::online("privhub");
    setup.exchange.life_number(MONEY, 1);
    setup.exchange.message(MONEY, "102", &[]);
    setup.hub.restart();
    let state = |hub: &Hub| hub.source_states.last() == Some(&Online);
    setup.hub.wait("everything", state);
    assert_eq!(setup.hub.value(CASH, KEY_CASH_CURRENT), Some(-101_025));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(-3));
    assert_eq!(setup.exchange.script.count("conn_new"), 1);
    setup.end();
}

#[test]
fn a_missing_field_stops_the_stream_and_leaves_the_mark() {
    let mut setup = Setup::online("privfield");
    let fields = "client_code c7, isin_id i4, xopen_qty i8, waprice d16.5";
    setup.exchange.define(POSITIONS, &[("position", fields)]);
    setup.exchange.script.play("drop\n");
    setup.hub.wait("the mark", |hub| hub.is_stale(CASH));
    setup.exchange.open(POSITIONS, 2);
    setup.exchange.open(MONEY, 2);
    setup
        .exchange
        .rows(MONEY, "part", &[((1, 1), money("2.00"))]);
    setup.exchange.online(MONEY);
    setup.exchange.open(CONTRACTS, 2);
    let rows = [((1, 1), future(10, 7, "AAH1"))];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup.exchange.online(CONTRACTS);
    setup.settle();
    let stderr = setup.program.stderr();
    assert!(stderr.contains("position has no field xpos"), "{stderr}");
    assert_eq!(setup.hub.value(CASH, KEY_CASH_AVAIL), Some(200));
    // The old position is still there to see, but marked, and so is the money.
    assert_eq!(setup.hub.value(POSITION, KEY_POS_CURRENT), Some(-3));
    assert!(setup.hub.is_stale(POSITION) && setup.hub.is_stale(CASH));
    setup.end();
}

#[test]
fn positions_have_the_variation_margin_of_a_clearing_now() {
    const MARGIN: &str = "FORTS_VM_REPL";
    let common = "isin_id i4, sess_id i4, client_code c7, vm d16.5, vm_at_settl d16.5";
    let of_future = format!("{common}, swap_rate d16.5, index_div d18.4");
    let of_option = format!("{common}, premium d26.2");
    let row = |session: i64, amount: &str| {
        json!({"isin_id": 10, "sess_id": session, "client_code": "test001", "vm": amount,
               "vm_at_settl": "7.00000", "swap_rate": "2.50400", "index_div": "0.2500"})
    };
    let config = format!("[streams.margin]\nname = \"{MARGIN}\"\nscheme_file = \"none.ini\"\n");
    let mut setup = Setup::with("margin", &config, |exchange| {
        exchange.define(MARGIN, &[("fut_vm", &of_future), ("opt_vm", &of_option)]);
        exchange.open(MARGIN, 1);
        // The row of the older day comes last and must not win.
        let rows = [((1, 1), row(7, "-100.12300")), ((2, 2), row(6, "5.00000"))];
        exchange.rows(MARGIN, "fut_vm", &rows);
        let mut option = row(7, "12.34000");
        option["isin_id"] = 20.into();
        for field in ["swap_rate", "index_div"] {
            option.as_object_mut().unwrap().remove(field);
        }
        exchange.rows(MARGIN, "opt_vm", &[((1, 3), option)]);
        exchange.online(MARGIN);
    });
    // -100.123 less a funding of 2.504, with a dividend of 0.25.
    assert_eq!(setup.hub.value(POSITION, KEY_POS_VM), Some(-10_238));

    let option = json!({"sess_id": 7, "isin_id": 20, "short_isin": "AA100BC1", "put": 1,
                        "option_series_id": 3, "strike": "100.00000", "roundto": 2});
    let rows = [((1, 9), option)];
    setup.exchange.rows(CONTRACTS, "opt_sess_contents", &rows);
    let rows = [((2, 9), position(20, 5))];
    setup.exchange.rows(POSITIONS, "position", &rows);
    let rows = [((1, 10), row(7, "1.00000"))];
    setup.exchange.rows(MARGIN, "fut_vm", &rows);
    setup.settle();
    let of_option = setup.hub.value("PRIV.C001.MXD_1.POS_AA100BC1", KEY_POS_VM);
    assert_eq!(of_option, Some(1234));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_VM), Some(-125));

    // Two margins of one session. A missing margin would be sent as 0, which is wrong too.
    let rows = [((3, 11), row(7, "9.00000"))];
    setup.exchange.rows(MARGIN, "fut_vm", &rows);
    setup.settle();
    assert!(setup.hub.is_stale(POSITION));
    assert_eq!(setup.hub.value(POSITION, KEY_POS_VM), Some(-125));
    setup.end();
}
