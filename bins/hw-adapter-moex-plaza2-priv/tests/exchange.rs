//! The whole program against a made-up exchange, through a library with CGate's interface.

#![cfg(unix)]

#[path = "../../../crates/hw-plaza2/tests/support/mod.rs"]
mod support;

use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_OPEN,
    KEY_DECIMALS, KEY_POS_AVG_PRICE, KEY_POS_CURRENT, KEY_POS_OPEN,
};
use hw_types::SourceStatus::Online;
use hw_types::{is_private_path, KeyId};
use serde_json::{json, Value};
use support::{future, Exchange, Fields, Hub, Program, CONTRACTS, CONTRACT_TABLES};

const MONEY: &str = "FORTS_PART_REPL";
const POSITIONS: &str = "FORTS_POS_REPL";
const MONEY_TABLE: Fields<'static> = (
    "part",
    "client_code c7, money_free d26.2, money_blocked d26.2, money_old d26.2, \
     money_amount d26.2, money_pledge_amount d26.2",
);
const POSITION_TABLE: Fields<'static> = (
    "position",
    "client_code c7, isin_id i4, xpos i8, xopen_qty i8, waprice d16.5",
);

const CASH: &str = "PRIV.DEMO.TEST001.CASH_RUB";
const POSITION: &str = "PRIV.DEMO.TEST001.POS_AAH1";
const SOURCE_ID: u16 = 200;

fn money(free: &str) -> Value {
    json!({"client_code": "test001", "money_free": free, "money_blocked": "250.50",
           "money_old": "900.00", "money_amount": "-1000.25", "money_pledge_amount": "10.00"})
}

fn position(isin_id: i64, current: i64) -> Value {
    json!({"client_code": "TEST001", "isin_id": isin_id, "xpos": current, "xopen_qty": 4,
           "waprice": "100.12345"})
}

struct Setup {
    // Dropped first, so that it does not outlive its files.
    program: Program,
    exchange: Exchange,
    hub: Hub,
}

impl Setup {
    /// The program, online with one future, one account and one position.
    fn online(name: &str) -> Self {
        let mut exchange = Exchange::new(name);
        exchange.define(CONTRACTS, &CONTRACT_TABLES);
        exchange.define(MONEY, &[MONEY_TABLE]);
        exchange.define(POSITIONS, &[POSITION_TABLE]);
        let ring = exchange.script.dir.join("ring");
        let hub = Hub::new(ring.clone(), SOURCE_ID);
        let stream = |key: &str, name: &str| {
            format!("[streams.{key}]\nname = \"{name}\"\nscheme_file = \"none.ini\"\n")
        };
        let config = format!(
            "ring = \"{}\"\nsource_id = {SOURCE_ID}\nentity = \"demo\"\n{}{}{}",
            ring.display(),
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
            Some(-100_025),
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
    assert_eq!(setup.hub.registry.len(), 2);

    setup.hub.records = 0;
    setup.exchange.begin(MONEY);
    setup.exchange.row(MONEY, "part", (1, 5), money("1.00"));
    setup.settle();
    assert_eq!(setup.hub.records, 0);
    setup.exchange.commit(MONEY);
    setup.settle();
    assert_eq!(setup.hub.value(CASH, KEY_CASH_AVAIL), Some(100));
    assert_eq!(setup.hub.records, 1);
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
    assert_eq!(setup.hub.registry.len(), 2);
    let stderr = setup.program.stderr();
    assert!(stderr.contains("contract 11 is not published"), "{stderr}");

    let rows = [((2, 5), future(11, 7, "BBH1"))];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup.settle();
    let path = "PRIV.DEMO.TEST001.POS_BBH1";
    assert_eq!(setup.hub.value(path, KEY_POS_CURRENT), Some(8));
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
    assert_eq!(setup.hub.value(CASH, KEY_CASH_CURRENT), Some(-100_025));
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
