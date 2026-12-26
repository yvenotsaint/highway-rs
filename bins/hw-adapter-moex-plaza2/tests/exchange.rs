//! The whole program against a made-up exchange, through a library with CGate's interface.

#![cfg(unix)]

#[path = "../../../crates/hw-plaza2/tests/support/mod.rs"]
mod support;

use hw_types::keys::{
    KEY_BID, KEY_DECIMALS, KEY_HIGHLIMIT, KEY_INITIALMARGIN, KEY_LAST, KEY_LASTTRADEDATE,
    KEY_LOTSIZE, KEY_MINSTEP, KEY_OFFER, KEY_OFFERDEPTH, KEY_OPENPOSITION, KEY_OPTIONTYPE,
    KEY_PREVSETTLEPRICE, KEY_SETTLEPRICE_CLR, KEY_STEPPRICE, KEY_STRIKE, KEY_TRADINGSTATUS,
    KEY_VALTODAY,
};
use hw_types::SourceStatus::{Gap, Online, ResyncBegin, ResyncEnd, Stale};
use serde_json::{json, Value};
use support::{future, Exchange, Fields, Hub, Program, CONTRACTS, CONTRACT_TABLES};

const STATES: &str = "FORTS_SESSIONSTATE_REPL";
const COMMON: &str = "FORTS_COMMON_REPL";
const BOOK: &str = "FORTS_AGGR50_REPL";

const STATE_TABLE: Fields<'static> = ("session_state", "sess_id i4, public_state i4");
const COMMON_FIELDS: &str = "sess_id i4, isin_id i4, best_buy d16.5, xamount_buy i8, \
    best_sell d16.5, xamount_sell i8, xorders_buy_amount i8, xorders_sell_amount i8, \
    orders_buy_qty i4, orders_sell_qty i4, open_price d16.5, close_price d16.5, price d16.5, \
    xamount i8, min_price d16.5, max_price d16.5, avr_price d16.5, xcontr_count i8, \
    capital d26.2, deal_count i4, xpos i8, mod_time_ns u8, market_price d16.5, swap_rate d16.5";
const COMMON_TABLE: Fields<'static> = ("common", COMMON_FIELDS);
const BOOK_TABLE: Fields<'static> = (
    "orders_aggr",
    "isin_id i4, price d16.5, volume i8, moment_ns u8, dir i1",
);

const FUTURE: &str = "MOEX.RFUD.AAH1";
const OPTION: &str = "MOEX.ROPT.AA100BC1";
const SOURCE_ID: u16 = 4;

fn level(isin_id: i64, side: i64, price: &str, volume: i64) -> Value {
    json!({"isin_id": isin_id, "dir": side, "price": price, "volume": volume, "moment_ns": 1})
}

fn last(isin_id: i64, price: &str) -> Value {
    json!({"sess_id": 7, "isin_id": isin_id, "price": price, "xpos": 1234,
           "capital": "5000000.75", "mod_time_ns": 99, "best_buy": "1.00000"})
}

/// Prices and quantities of the bids and asks.
fn book(hub: &Hub, path: &str) -> [Vec<(i64, i64)>; 2] {
    let id = hub.registry.resolve(path).unwrap();
    let Some(book) = hub.lvc.read_book(id) else {
        return [Vec::new(), Vec::new()];
    };
    let bids = book.bids[..usize::from(book.bid_len)].iter();
    let asks = book.asks[..usize::from(book.ask_len)].iter();
    [
        bids.map(|level| (level.price, level.qty)).collect(),
        asks.map(|level| (level.price, level.qty)).collect(),
    ]
}

struct Setup {
    // Dropped first, so that it does not outlive its files.
    program: Program,
    exchange: Exchange,
    hub: Hub,
}

impl Setup {
    /// The program with schemes defined, before anything is open.
    fn new(name: &str, book_table: Fields<'_>) -> Self {
        let mut exchange = Exchange::new(name);
        exchange.define(CONTRACTS, &CONTRACT_TABLES);
        exchange.define(STATES, &[STATE_TABLE]);
        exchange.define(COMMON, &[COMMON_TABLE]);
        exchange.define(BOOK, &[book_table]);
        let ring = exchange.script.dir.join("ring");
        let hub = Hub::new(ring.clone(), SOURCE_ID);
        let stream = |key: &str, name: &str| {
            format!("[streams.{key}]\nname = \"{name}\"\nscheme_file = \"none.ini\"\n")
        };
        let config = format!(
            "ring = \"{}\"\nsource_id = {SOURCE_ID}\n{}{}{}{}",
            ring.display(),
            stream("contracts", CONTRACTS),
            stream("session_state", STATES),
            stream("common", COMMON),
            stream("book", BOOK),
        );
        let binary = env!("CARGO_BIN_EXE_hw-adapter-moex-plaza2");
        Self {
            program: Program::start(binary, &exchange, &config),
            exchange,
            hub,
        }
    }

    /// The usual snapshot. `times` is how often each stream has been asked for by then.
    fn load(&mut self, times: usize) {
        self.load_contracts(times);
        self.load_statistics(times);
        self.load_book(times);
    }

    fn load_contracts(&mut self, times: usize) {
        let exchange = &mut self.exchange;
        exchange.open(CONTRACTS, times);
        exchange.life_number(CONTRACTS, 1);
        // The option comes before its future.
        let option = json!({
            "sess_id": 7, "isin_id": 20, "short_isin": "AA100BC1", "fut_isin_id": 10, "put": 1,
            "strike": "100.00000", "roundto": 2, "last_trade_date": "2031-03-19T18:45:00.000",
            "state": 1,
        });
        exchange.rows(CONTRACTS, "opt_sess_contents", &[((1, 1), option)]);
        // The row of the older session comes last and must not win.
        let mut old = future(10, 6, "AAH1");
        old["roundto"] = 3.into();
        let rows = [((1, 2), future(10, 7, "AAH1")), ((2, 3), old)];
        exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
        exchange.online(CONTRACTS);
    }

    fn load_statistics(&mut self, times: usize) {
        let exchange = &mut self.exchange;
        exchange.open(STATES, times);
        let state = json!({"sess_id": 7, "public_state": 1});
        exchange.rows(STATES, STATE_TABLE.0, &[((1, 1), state)]);
        exchange.online(STATES);
        exchange.open(COMMON, times);
        exchange.rows(COMMON, "common", &[((1, 1), last(10, "100.50000"))]);
        exchange.online(COMMON);
    }

    fn load_book(&mut self, times: usize) {
        let exchange = &mut self.exchange;
        exchange.open(BOOK, times);
        exchange.rows(
            BOOK,
            "orders_aggr",
            &[
                ((1, 1), level(10, 1, "100.00000", 5)),
                ((2, 2), level(10, 2, "101.00000", 6)),
                ((3, 3), level(10, 2, "101.50000", 7)),
                ((4, 4), level(10, 0, "0.00000", 0)),
            ],
        );
        exchange.online(BOOK);
    }

    fn settle(&mut self) {
        self.exchange.sync();
        self.hub.pump();
    }

    /// A program that is online with the usual snapshot.
    fn online(name: &str) -> Self {
        let mut setup = Self::new(name, BOOK_TABLE);
        setup.load(1);
        setup.settle();
        assert!(setup.hub.is_online(FUTURE), "{}", setup.program.stderr());
        setup
    }

    fn end(self) {
        self.program.stop();
        self.exchange.script.assert_clean();
        let log = self.exchange.script.log();
        assert!(log.ends_with("conn_destroy \nenv_close \n"), "{log}");
    }
}

#[test]
fn a_snapshot_is_published_once_all_streams_are_online() {
    let mut setup = Setup::new("snapshot", BOOK_TABLE);
    // Heartbeats do not wait for the exchange.
    let alive = |hub: &Hub| hub.ring.last_heartbeat_ns() > 0;
    setup.hub.wait("the start", alive);
    let first = setup.hub.ring.last_heartbeat_ns();
    let again = |hub: &Hub| hub.ring.last_heartbeat_ns() > first;
    setup.hub.wait("a heartbeat", again);
    setup.load_contracts(1);
    setup.load_statistics(1);
    setup.settle();
    // The books are still missing.
    assert_eq!(setup.hub.registry.len(), 0);
    assert_eq!(setup.hub.source_states, [ResyncBegin]);

    setup.load_book(1);
    setup.settle();
    let hub = &setup.hub;
    assert_eq!(hub.source_states, [ResyncBegin, ResyncEnd, Online]);
    let of = |path, keys: &[u16]| -> Vec<_> { keys.iter().map(|k| hub.value(path, *k)).collect() };
    assert_eq!(
        of(
            FUTURE,
            &[KEY_DECIMALS, KEY_MINSTEP, KEY_STEPPRICE, KEY_LOTSIZE]
        ),
        [Some(1), Some(5), Some(625), Some(10)]
    );
    assert_eq!(
        of(
            FUTURE,
            &[KEY_INITIALMARGIN, KEY_HIGHLIMIT, KEY_LASTTRADEDATE]
        ),
        [Some(150_025), Some(1100), Some(20_310_320)]
    );
    assert_eq!(
        of(
            FUTURE,
            &[KEY_LAST, KEY_OPENPOSITION, KEY_VALTODAY, KEY_TRADINGSTATUS]
        ),
        [Some(1005), Some(1234), Some(500_000_075), Some(1)]
    );
    // From the book, not from the statistics, which have a bid of 1.
    assert_eq!(
        of(FUTURE, &[KEY_BID, KEY_OFFER, KEY_OFFERDEPTH]),
        [Some(1000), Some(1010), Some(6)]
    );
    assert_eq!(
        book(hub, FUTURE),
        [vec![(1000, 5)], vec![(1010, 6), (1015, 7)]]
    );
    assert_eq!(
        of(
            OPTION,
            &[
                KEY_DECIMALS,
                KEY_STRIKE,
                KEY_OPTIONTYPE,
                KEY_MINSTEP,
                KEY_STEPPRICE
            ]
        ),
        [
            Some(2),
            Some(10_000),
            Some(i64::from(b'P')),
            Some(50),
            Some(625)
        ]
    );
    assert_eq!(hub.registry.len(), 2);
    setup.end();
}

#[test]
fn updates_count_only_after_the_commit() {
    let mut setup = Setup::online("commit");
    setup.hub.records = 0;
    setup.exchange.begin(BOOK);
    let changed = level(10, 1, "100.50000", 9);
    setup.exchange.row(BOOK, "orders_aggr", (1, 10), changed);
    setup.settle();
    assert_eq!(setup.hub.records, 0);
    assert_eq!(book(&setup.hub, FUTURE)[0], [(1000, 5)]);

    setup.exchange.commit(BOOK);
    let price = last(10, "102.00000");
    setup.exchange.rows(COMMON, "common", &[((1, 11), price)]);
    setup.settle();
    // The slot now holds another price; the old one is gone.
    assert_eq!(book(&setup.hub, FUTURE)[0], [(1005, 9)]);
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1020));
    // One record for the book and one for the price: nothing else has changed.
    assert_eq!(setup.hub.records, 2);
    setup.end();
}

#[test]
fn a_transaction_cut_by_a_lost_connection_leaves_nothing() {
    let mut setup = Setup::online("cut");
    setup.exchange.begin(BOOK);
    let half = level(10, 1, "555.00000", 1);
    setup.exchange.row(BOOK, "orders_aggr", (1, 10), half);
    setup
        .exchange
        .script
        .play("state FORTS_AGGR50_REPL rev=9\n");
    setup.exchange.script.play("drop\n");
    setup.hub.wait("the mark", |hub| hub.is_stale(FUTURE));
    assert!(setup.hub.is_stale(OPTION));
    assert_eq!(setup.hub.source_states.last(), Some(&Stale));

    // The state was reported within a transaction, so it is not used.
    assert_eq!(setup.exchange.open(BOOK, 2), "mode=snapshot+online");
    let rows = [((1, 12), level(10, 1, "99.00000", 3))];
    setup.exchange.rows(BOOK, "orders_aggr", &rows);
    setup.exchange.online(BOOK);
    setup.load_contracts(2);
    setup.load_statistics(2);
    setup.settle();
    assert!(setup.hub.is_online(FUTURE) && setup.hub.is_online(OPTION));
    assert_eq!(book(&setup.hub, FUTURE), [vec![(990, 3)], vec![]]);
    assert_eq!(setup.hub.value(FUTURE, KEY_OFFER), Some(0));
    setup.end();
}

#[test]
fn a_lost_connection_is_resumed_from_the_reported_state() {
    let mut setup = Setup::online("resume");
    let streams = [CONTRACTS, STATES, COMMON, BOOK];
    // The next two tries fail as well.
    let mut lines = "refuse 2\n".to_owned();
    for stream in streams {
        lines += &format!("state {stream} rev=5\n");
    }
    setup.exchange.script.play(&(lines + "drop\n"));
    setup.hub.wait("the mark", |hub| hub.is_stale(FUTURE));
    for stream in streams {
        let asked = setup.exchange.open(stream, 2);
        assert_eq!(asked, "mode=snapshot+online;replstate=rev=5", "{stream}");
        setup.exchange.life_number(stream, 1);
    }
    setup.exchange.script.wait_for("conn_new", 4);
    // Only what changed meanwhile is sent.
    let rows = [((2, 20), level(10, 2, "101.00000", 60))];
    setup.exchange.rows(BOOK, "orders_aggr", &rows);
    for stream in streams {
        setup.exchange.online(stream);
    }
    setup.settle();
    assert!(setup.hub.is_online(FUTURE) && setup.hub.is_online(OPTION));
    assert_eq!(
        book(&setup.hub, FUTURE),
        [vec![(1000, 5)], vec![(1010, 60), (1015, 7)]]
    );
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1005));
    setup.end();
}

/// Scheme 9.12 has no `settlement_price_open`.
#[test]
fn contracts_need_no_settlement_price_of_the_start_of_the_day() {
    let mut setup = Setup::online("settlement");
    let prices = [KEY_PREVSETTLEPRICE, KEY_SETTLEPRICE_CLR];
    let values = |setup: &Setup| prices.map(|key| setup.hub.value(FUTURE, key));
    assert_eq!(values(&setup), [Some(1005), None]);

    let fields = CONTRACT_TABLES
        .map(|(name, fields)| (name, fields.replace("settlement_price_open d16.5, ", "")));
    let tables: Vec<Fields<'_>> = fields.iter().map(|(name, f)| (*name, f.as_str())).collect();
    assert!(tables.iter().all(|table| !table.1.contains("_open")));
    setup.exchange.define(CONTRACTS, &tables);
    setup.exchange.life_number(CONTRACTS, 2);
    setup.exchange.open(CONTRACTS, 2);
    let mut contract = future(10, 7, "AAH1");
    contract["settlement_price"] = "101.50000".into();
    let removed = contract.as_object_mut().unwrap();
    assert!(removed.remove("settlement_price_open").is_some());
    let rows = [((1, 2), contract)];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup.exchange.online(CONTRACTS);
    setup.settle();
    assert_eq!(values(&setup), [Some(1015), Some(1015)]);
    assert!(setup.hub.is_online(FUTURE));
    setup.end();
}

#[test]
fn deleted_and_cleared_rows_disappear() {
    let mut setup = Setup::online("deleted");
    let mut gone = level(10, 1, "100.00000", 5);
    gone["replAct"] = 9.into();
    setup.exchange.rows(BOOK, "orders_aggr", &[((1, 10), gone)]);
    // Clears one ask (revision 2) and keeps the other (revision 3).
    setup.exchange.clear(BOOK, "orders_aggr", 3);
    setup.settle();
    assert_eq!(book(&setup.hub, FUTURE), [vec![], vec![(1015, 7)]]);
    assert_eq!(setup.hub.value(FUTURE, KEY_BID), Some(0));

    // Statistics that are gone are 0, since `hw-core` cannot forget a value.
    setup.exchange.clear(COMMON, "common", i64::MAX);
    setup.settle();
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(0));
    assert!(setup.hub.is_online(FUTURE));

    // Within a transaction a clear counts from the commit on.
    setup.exchange.begin(CONTRACTS);
    setup
        .exchange
        .clear(CONTRACTS, "opt_sess_contents", i64::MAX);
    setup.settle();
    assert!(setup.hub.is_online(OPTION));
    setup.exchange.commit(CONTRACTS);
    setup.settle();
    assert!(setup.hub.is_stale(OPTION));
    assert!(setup.hub.is_online(FUTURE));
    setup.end();
}

#[test]
fn a_new_life_number_loads_the_stream_again() {
    let mut setup = Setup::online("life");
    setup.exchange.life_number(CONTRACTS, 1);
    setup.settle();
    assert!(setup.hub.is_online(FUTURE));

    let state = format!("state {CONTRACTS} rev=5\n");
    setup.exchange.script.play(&state);
    setup.exchange.life_number(CONTRACTS, 2);
    setup.hub.wait("the mark", |hub| hub.is_stale(FUTURE));
    assert_eq!(setup.exchange.open(CONTRACTS, 2), "mode=snapshot+online");
    setup.exchange.life_number(CONTRACTS, 2);
    let rows = [((1, 1), future(10, 8, "AAH1"))];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup.exchange.online(CONTRACTS);
    setup.settle();
    assert!(setup.hub.is_online(FUTURE));
    // The option was not in the new image. The other streams were not touched.
    assert!(setup.hub.is_stale(OPTION));
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1005));
    assert_eq!(setup.exchange.script.count("lsn_open"), 5);
    setup.end();
}

#[test]
fn a_moved_field_is_read_where_it_is() {
    let moved = "extra c7, dir i1, volume i4, price d16.5, moment_ns u8, isin_id i8";
    let mut setup = Setup::new("moved", ("orders_aggr", moved));
    setup.load(1);
    setup.settle();
    assert_eq!(
        book(&setup.hub, FUTURE),
        [vec![(1000, 5)], vec![(1010, 6), (1015, 7)]]
    );
    setup.end();
}

#[test]
fn a_missing_or_changed_field_stops_its_stream_only() {
    let cases = [
        (
            "isin_id i4, price d16.5, moment_ns u8, dir i1",
            "no field volume",
        ),
        (
            "isin_id i4, price d16.5, volume d16.5, moment_ns u8, dir i1",
            "orders_aggr.volume has the type d16.5, not an integer",
        ),
    ];
    for (number, (fields, problem)) in cases.into_iter().enumerate() {
        let mut setup = Setup::new(&format!("missing{number}"), ("orders_aggr", fields));
        setup.load_contracts(1);
        setup.load_statistics(1);
        setup.exchange.open(BOOK, 1);
        setup.settle();
        let stderr = setup.program.stderr();
        assert!(stderr.contains(problem), "{stderr}");
        assert_eq!(setup.hub.source_states, [ResyncBegin, ResyncEnd, Gap]);
        // The rest arrives, but nobody can take it for complete.
        assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1005));
        assert_eq!(setup.hub.value(FUTURE, KEY_BID), None);
        assert!(setup.hub.is_stale(FUTURE) && setup.hub.is_stale(OPTION));
        let price = last(10, "103.00000");
        setup.exchange.rows(COMMON, "common", &[((1, 11), price)]);
        setup.settle();
        assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1030));
        assert!(setup.hub.is_stale(FUTURE));
        // It is not asked for again on this connection.
        assert_eq!(setup.exchange.script.count("lsn_open"), 4);
        setup.end();
    }
}

#[test]
fn a_restarted_hub_gets_everything_from_memory() {
    let mut setup = Setup::online("hub");
    let rows = [((1, 10), level(10, 1, "100.50000", 9))];
    setup.exchange.rows(BOOK, "orders_aggr", &rows);
    setup.settle();
    setup.hub.restart();
    let state = |hub: &Hub| hub.source_states.last() == Some(&Online);
    setup.hub.wait("everything", state);
    assert_eq!(
        book(&setup.hub, FUTURE),
        [vec![(1005, 9)], vec![(1010, 6), (1015, 7)]]
    );
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1005));
    assert_eq!(setup.hub.value(OPTION, KEY_STRIKE), Some(10_000));
    // The exchange has not noticed.
    assert_eq!(setup.exchange.script.count("conn_new"), 1);
    assert_eq!(setup.exchange.script.count("lsn_open"), 4);
    // And changes go to the new ring.
    let price = last(10, "104.00000");
    setup.exchange.rows(COMMON, "common", &[((1, 11), price)]);
    setup.settle();
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1040));
    setup.end();
}

#[test]
fn a_failed_stream_is_opened_again() {
    let mut setup = Setup::online("failed");
    setup.exchange.script.play(&format!("fail {COMMON}\n"));
    setup.hub.wait("the mark", |hub| hub.is_stale(FUTURE));
    assert_eq!(setup.exchange.open(COMMON, 2), "mode=snapshot+online");
    let mut price = last(10, "105.00000");
    price["xpos"] = Value::Null;
    setup.exchange.rows(COMMON, "common", &[((9, 1), price)]);
    setup.exchange.online(COMMON);
    setup.settle();
    assert!(setup.hub.is_online(FUTURE));
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(1050));
    // It was known before and is not any more.
    assert_eq!(setup.hub.value(FUTURE, KEY_OPENPOSITION), Some(0));
    assert_eq!(setup.exchange.script.count("conn_new"), 1);
    setup.end();
}

#[test]
fn a_reused_code_belongs_to_the_latest_contract() {
    let mut setup = Setup::online("reused");
    let rows = [((5, 20), future(11, 8, "AAH1"))];
    setup.exchange.rows(CONTRACTS, "fut_sess_contents", &rows);
    setup
        .exchange
        .rows(COMMON, "common", &[((5, 20), last(11, "7.00000"))]);
    // The old contract still sends.
    setup
        .exchange
        .rows(COMMON, "common", &[((1, 21), last(10, "8.00000"))]);
    setup.settle();
    assert_eq!(setup.hub.value(FUTURE, KEY_LAST), Some(70));
    assert_eq!(book(&setup.hub, FUTURE), [vec![], vec![]]);
    assert!(setup.hub.is_online(FUTURE));
    setup.end();
}

#[test]
fn messages_in_a_wrong_order_load_the_stream_again() {
    let mut setup = Setup::online("order");
    let state = json!({"sess_id": 7, "public_state": 2});
    let load = |setup: &mut Setup, times: usize| {
        assert_eq!(setup.exchange.open(STATES, times), "mode=snapshot+online");
        setup
            .exchange
            .rows(STATES, "session_state", &[((1, 1), state.clone())]);
        setup.exchange.online(STATES);
        setup.settle();
        assert!(setup.hub.is_online(FUTURE), "{times}");
    };
    // A transaction that is taken back changes nothing and is no fault.
    setup.exchange.begin(STATES);
    setup
        .exchange
        .row(STATES, "session_state", (1, 9), state.clone());
    setup.exchange.message(STATES, "220", &[]);
    setup.settle();
    assert_eq!(setup.hub.value(FUTURE, KEY_TRADINGSTATUS), Some(1));

    let faults: [fn(&mut Exchange); 6] = [
        |exchange| exchange.commit(STATES),
        |exchange| exchange.online(STATES),
        |exchange| {
            exchange.begin(STATES);
            exchange.begin(STATES);
        },
        |exchange| {
            exchange.begin(STATES);
            exchange.online(STATES);
        },
        |exchange| {
            let row = json!({"sess_id": 7, "public_state": 4});
            exchange.row(STATES, "session_state", (1, 9), row);
        },
        // Too short to be a life number.
        |exchange| exchange.message(STATES, "1110", &[1]),
    ];
    for (number, fault) in faults.into_iter().enumerate() {
        fault(&mut setup.exchange);
        load(&mut setup, number + 2);
        assert_eq!(setup.hub.value(FUTURE, KEY_TRADINGSTATUS), Some(2));
    }
    // The other streams went on.
    assert_eq!(setup.exchange.script.count("lsn_open"), 4 + 6);
    setup.end();
}

/// The same file is an example of the format.
#[test]
fn a_file_is_played_without_a_library() {
    let exchange = Exchange::new("replay");
    let dir = exchange.script.dir.clone();
    let ring = dir.join("ring");
    let mut hub = Hub::new(ring.clone(), SOURCE_ID);
    let example = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/moex-plaza2.example.toml"
    );
    let config = std::fs::read_to_string(example).unwrap();
    let config = config.replace("/dev/shm/hw-in-moex-plaza2.ring", ring.to_str().unwrap());
    std::fs::write(dir.join("config.toml"), config).unwrap();
    let replay = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/example.jsonl");
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_hw-adapter-moex-plaza2"))
        .arg("--config")
        .arg(dir.join("config.toml"))
        .args(["--replay", replay])
        .status();
    assert!(status.unwrap().success());
    hub.pump();
    assert_eq!(hub.source_states, [ResyncBegin, ResyncEnd, Online]);
    assert_eq!(hub.value(FUTURE, KEY_LAST), Some(1005));
    assert_eq!(hub.value(FUTURE, KEY_TRADINGSTATUS), Some(1));
    assert_eq!(book(&hub, FUTURE), [vec![(1000, 5)], vec![(1010, 6)]]);
}
