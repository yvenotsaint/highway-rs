//! What changes during the day apart from books: trading statuses, limits, the connection of the
//! exchange, sessions, and which trades count.

use hw_types::keys::{
    KEY_ACCRUEDINT, KEY_BID, KEY_DECIMALS, KEY_HIGH, KEY_HIGHLIMIT, KEY_INITIALMARGIN, KEY_LAST,
    KEY_LOTDIVIDER, KEY_LOTSIZE, KEY_LOWLIMIT, KEY_MINSTEP, KEY_OPEN, KEY_OPENPOSITION,
    KEY_PREVPRICE, KEY_QTY, KEY_QTY_DECIMALS, KEY_THEORPRICE, KEY_TIME, KEY_TRADINGSTATUS,
    KEY_VOLAT, KEY_VOLTODAY,
};
use hw_types::{InstrumentClass, KeyId, SourceId, SourceStatus};

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::fields::sending_time_ns;
use crate::mapper::Mapper;
use crate::recovery_tests::sending_time;
use crate::spectra::SpectraFastMapper;
use crate::test_support::{
    asts_definition, feed, row, spectra_definition, trade, Adapter, Row, Rows, Value, ASTS, D,
    DEFINITION, I, ORDER_LOG, S, SPECTRA, TRADE_LIST, U,
};

const INC: usize = 0;
const DEFS: usize = 1;
const STATS: usize = 2;
/// Images of the statistics.
const IMAGES: usize = 3;
const SNAP: usize = 4;

const RESET: u32 = 7;
const TRADING_STATUS: u32 = 2106;
const CONNECTION: u32 = 2107;
const STATISTICS: u32 = 2823;

const SBER: &str = "MOEX.TQBR.SBER";
const SI: &str = "MOEX.RFUD.SIH7";

fn adapter(
    name: &str,
    xml: &str,
    recovers: bool,
    mapper: impl Fn(SourceId) -> SourceId,
) -> Adapter {
    let mut feeds = vec![feed("INC"), feed("DEFS"), feed("STATS"), feed("IMAGES")];
    feeds[DEFS].replay = true;
    feeds[IMAGES].replay = true;
    if recovers {
        feeds.push(feed("SNAP"));
        feeds[SNAP].snapshot_of = Some("INC".into());
    }
    let source = mapper(SourceId::FastAstsFond);
    Adapter::new(name, xml, &feeds, |ring| match source {
        SourceId::FastSpectraFut => Mapper::Spectra(SpectraFastMapper::new(ring)),
        source => Mapper::Asts(AstsFastMapper::new(source, AstsBookMode::Olr, ring)),
    })
}

fn asts(name: &str) -> Adapter {
    adapter(name, &ASTS, false, |_| SourceId::FastAstsFond)
}

fn currency(name: &str, recovers: bool) -> Adapter {
    adapter(name, &ASTS, recovers, |_| SourceId::FastAstsCurr)
}

fn spectra(name: &str) -> Adapter {
    adapter(name, &SPECTRA, false, |_| SourceId::FastSpectraFut)
}

impl Adapter {
    fn define(&mut self, ms: u64, seq: u32, status: i64) {
        let mut definition = asts_definition("SBER", D(1, -2), &["TQBR"]);
        set_status(&mut definition, status);
        self.at(DEFS, ms, seq, DEFINITION, &definition);
    }

    fn trading_status(&mut self, ms: u64, seq: u32, status: i64) {
        let values = [
            ("Symbol", S("SBER")),
            ("TradingSessionID", S("TQBR")),
            ("SecurityTradingStatus", I(status)),
        ];
        self.at(STATS, ms, seq, TRADING_STATUS, &values);
    }

    fn connection(&mut self, feed: usize, ms: u64, seq: u32, status: i64) {
        let values = [
            ("TradSesStatus", I(status)),
            ("TradingSessionID", S("TEST")),
        ];
        self.at(feed, ms, seq, CONNECTION, &values);
    }

    fn entries(&mut self, feed: usize, ms: u64, seq: u32, template: u32, entries: Vec<Row>) {
        let name = if self.is_asts() {
            "GroupMDEntries"
        } else {
            "MDEntries"
        };
        self.at(feed, ms, seq, template, &[(name, Rows(entries))]);
    }

    fn is_stale(&self, path: &str) -> bool {
        let status = self.lvc.read(self.paths[path].0).unwrap().status;
        SourceStatus::from_u8(status) == SourceStatus::Stale
    }

    fn values<const N: usize>(&self, path: &str, keys: [KeyId; N]) -> [Option<i64>; N] {
        keys.map(|key| self.value(path, key))
    }
}

fn set_status(definition: &mut [(&'static str, Value)], status: i64) {
    let segments = definition
        .iter_mut()
        .find(|(n, _)| *n == "MarketSegmentGrp");
    let Some((_, Rows(segments))) = segments else {
        panic!("no segments")
    };
    for (_, value) in &mut segments[0].0 {
        if let Rows(sessions) = value {
            for (name, value) in &mut sessions[0].0 {
                if *name == "SecurityTradingStatus" {
                    *value = I(status);
                }
            }
        }
    }
}

// ---------------------------------------------------------------- ASTS

/// The definitions are the recovery of the status channel. A fault in an earlier version: once a
/// status had come, they never changed it, so a lost packet left a wrong status all day.
#[test]
fn a_later_cycle_of_definitions_repairs_the_trading_status() {
    let mut a = asts("repair");
    let status = |a: &Adapter| a.value(SBER, KEY_TRADINGSTATUS);
    a.define(0, 1, 17);
    assert_eq!(status(&a), Some(17));
    a.trading_status(5_000, 1, 2);
    // The rest of the cycle, and one that could have been made just before the status.
    a.define(5_100, 2, 17);
    a.define(5_500, 1, 17);
    assert_eq!(status(&a), Some(2));
    // Packet 2 of the status channel, back to 118, is lost.
    a.define(60_000, 1, 118);
    assert_eq!(status(&a), Some(118));
    // The other line still has a packet of the cycle before.
    a.define(59_900, 2, 17);
    assert_eq!(status(&a), Some(118));
    a.trading_status(61_000, 3, 18);
    a.wait_for_other_line();
    a.define(61_100, 2, 118);
    assert_eq!(status(&a), Some(18));
}

#[test]
fn a_status_from_before_the_cycle_does_not_beat_the_first_definition() {
    for (cycle_ms, want) in [(4_000, 2), (60_000, 17)] {
        let mut a = asts(&format!("held-status-{cycle_ms}"));
        a.trading_status(5_000, 1, 2);
        a.define(cycle_ms, 1, 17);
        assert_eq!(a.value(SBER, KEY_TRADINGSTATUS), Some(want));
    }
}

#[test]
fn a_lost_connection_makes_everything_stale() {
    let mut a = asts("connection");
    a.define(0, 1, 17);
    a.connection(STATS, 1_000, 1, 100);
    assert!(!a.is_stale(SBER));
    a.connection(STATS, 2_000, 2, 101);
    assert!(a.is_stale(SBER));
    assert_eq!(
        a.take_statuses(),
        [SourceStatus::Stale as u8, SourceStatus::Stale as u8]
    );

    // The packets that still come do not end it, and neither do the definitions, which are
    // repeated without a connection too.
    let order = |id| vec![currency_order("SBER", "TQBR", Some(0), id, D(5, 0))];
    a.entries(INC, 2_500, 1, ORDER_LOG, order("1"));
    a.at(IMAGES, 2_500, 1, 2108, &[]);
    let now = a.now_ns;
    a.channels.check_silence(now, u64::MAX, &mut a.mapper);
    a.define(9_000, 2, 17);
    a.read_ring();
    assert!(a.is_stale(SBER));
    a.connection(STATS, 10_000, 3, 102);
    assert!(!a.is_stale(SBER));
    // Another channel is behind.
    a.connection(INC, 2_000, 2, 101);
    assert!(!a.is_stale(SBER));

    // The message that ends it is lost, but there is data.
    a.connection(STATS, 20_000, 4, 101);
    assert!(a.is_stale(SBER));
    a.entries(INC, 21_500, 3, ORDER_LOG, order("2"));
    assert!(!a.is_stale(SBER));
}

/// A fault in an earlier version: the first precision stayed until a restart, and new prices were
/// cut off.
#[test]
fn asts_data_is_sent_again_when_the_price_precision_changes() {
    let mut a = asts("precision");
    let define = |a: &mut Adapter, ms, step| {
        let definition = asts_definition("SBER", step, &["TQBR"]);
        a.at(DEFS, ms, 1, DEFINITION, &definition);
    };
    define(&mut a, 0, D(1, -2));
    let bid = |action, id, px| {
        let mut order = currency_order("SBER", "TQBR", Some(action), id, D(5, 0));
        order.0.retain(|(name, _)| *name != "MDEntryPx");
        order.0.push(("MDEntryPx", px));
        order
    };
    // MOEX already uses the new step, but its definition comes later.
    let early = vec![bid(0, "1", D(277_255, -3)), bid(0, "2", D(277_251, -3))];
    a.entries(INC, 1, 1, ORDER_LOG, early);
    let deals = vec![trade("9001", "B", D(277_258, -3))];
    a.entries(STATS, 1, 1, TRADE_LIST, deals);
    let high = vec![statistic("SBER", "7", D(278_001, -3))];
    a.entries(STATS, 2, 2, STATISTICS, high);
    assert_eq!(a.book(SBER)[0], [(27_725, 10, 2)]);
    let keys = [KEY_DECIMALS, KEY_LAST, KEY_HIGH, KEY_MINSTEP, KEY_BID];
    let values = |values: [i64; 5]| values.map(Some);
    assert_eq!(a.values(SBER, keys), values([2, 27_725, 27_800, 1, 27_725]));

    define(&mut a, 60_000, D(5, -3));
    let new = values([3, 277_258, 278_001, 5, 277_255]);
    let bids = vec![(277_255, 5, 1), (277_251, 5, 1)];
    let is_new = |a: &Adapter| {
        assert_eq!(a.values(SBER, keys), new);
        assert_eq!(a.book(SBER), [bids.clone(), vec![]]);
        let book = a.lvc.read_book(a.paths[SBER].0).unwrap();
        assert_eq!(book.decimals, 3);
    };
    is_new(&a);
    assert_eq!(a.trades.len(), 1, "the trade is not repeated");
    // The other line still has the old definition.
    define(&mut a, 59_000, D(1, -2));
    is_new(&a);
    // So has a new hw-core.
    a.restart_hub(1_024);
    a.mapper.resend().unwrap();
    a.read_ring();
    is_new(&a);
    a.entries(INC, 60_001, 2, ORDER_LOG, vec![bid(2, "1", D(0, 0))]);
    assert_eq!(a.book(SBER)[0], [(277_251, 5, 1)]);
}

/// The feed with price levels is gone, but its books are still understood.
#[test]
fn an_aggregated_book_changes_its_scale_too() {
    let mut a = adapter("precision-levels", &ASTS, false, |s| s);
    // A new ring, because the first mapper still has the old one.
    std::fs::remove_file(&a.shm).unwrap();
    a.ring = hw_ring::ShmSpscConsumer::create(&a.shm, 1024, 1).unwrap();
    a.mapper = Mapper::Asts(AstsFastMapper::new(
        SourceId::FastAstsFond,
        AstsBookMode::Obr,
        hw_ring::ShmSpscProducer::open(&a.shm).unwrap(),
    ));
    a.define(0, 1, 17);
    let level = |side, px| {
        row(&[
            ("MDUpdateAction", U(0)),
            ("MDEntryType", S(side)),
            ("Symbol", S("SBER")),
            ("MDEntryPx", D(px, -2)),
            ("MDEntrySize", D(5, 0)),
            ("TradingSessionID", S("TQBR")),
        ])
    };
    let levels = vec![level("0", 27_725), level("1", 27_730)];
    a.entries(INC, 1, 1, 2704, levels);
    assert_eq!(a.book(SBER), [[(27_725, 5, 1)], [(27_730, 5, 1)]]);
    let definition = asts_definition("SBER", D(1, -3), &["TQBR"]);
    a.at(DEFS, 60_000, 1, DEFINITION, &definition);
    assert_eq!(a.value(SBER, KEY_DECIMALS), Some(3));
    assert_eq!(a.book(SBER), [[(277_250, 5, 1)], [(277_300, 5, 1)]]);
}

fn image_with_status(status: i64) -> Vec<(&'static str, Value)> {
    vec![
        ("LastMsgSeqNumProcessed", U(10)),
        ("RptSeq", I(4)),
        ("LastFragment", U(1)),
        ("RouteFirst", U(1)),
        ("TradSesStatus", I(status)),
        ("TradingSessionID", S("TQBR")),
        ("Symbol", S("SBER")),
        ("GroupMDEntries", Rows(vec![])),
    ]
}

/// A fault in an earlier version: the message about it comes only when the connection is lost, so
/// an adapter that started later did not notice.
#[test]
fn a_connection_that_was_lost_before_the_start_is_noticed() {
    let mut a = adapter("lost-before", &ASTS, true, |s| s);
    a.define(0, 1, 17);
    assert!(!a.is_stale(SBER));
    a.at(SNAP, 1_000, 5, 2910, &image_with_status(101));
    assert!(a.is_stale(SBER));
    a.at(SNAP, 2_000, 6, 2910, &image_with_status(100));
    assert!(!a.is_stale(SBER));
    a.at(SNAP, 3_000, 7, 2910, &image_with_status(101));
    assert!(a.is_stale(SBER));
    a.connection(STATS, 4_000, 1, 102);
    assert!(!a.is_stale(SBER));
    // Made before that message, but sent after it.
    a.at(SNAP, 4_500, 8, 2910, &image_with_status(101));
    assert!(!a.is_stale(SBER));
}

/// The trading system has not restarted once more with every image that says so.
#[test]
fn the_status_of_an_image_removes_nothing() {
    let mut a = adapter("image-103", &ASTS, true, |s| s);
    a.define(0, 1, 17);
    a.entries(STATS, 0, 1, STATISTICS, day_statistics());
    a.at(SNAP, 1_000, 5, 2910, &image_with_status(103));
    assert_eq!(a.value(SBER, KEY_HIGH), Some(27_800));
}

fn statistic(symbol: &'static str, kind: &'static str, px: Value) -> Row {
    row(&[
        ("MDEntryType", S(kind)),
        ("Symbol", S(symbol)),
        ("MDEntryPx", px),
        ("TradingSessionID", S("TQBR")),
    ])
}

fn day_statistics() -> Vec<Row> {
    let mut before = statistic("SBER", "5", D(27_600, -2));
    before.0.push(("OpenCloseSettlFlag", S("4")));
    let mut volume = statistic("SBER", "B", D(0, 0));
    volume.0.retain(|(name, _)| *name != "MDEntryPx");
    volume.0.push(("MDEntrySize", D(1_200, 0)));
    vec![
        statistic("SBER", "7", D(27_800, -2)),
        statistic("SBER", "y", D(125, -1)),
        before,
        volume,
    ]
}

const DAY: [KeyId; 4] = [KEY_HIGH, KEY_VOLTODAY, KEY_ACCRUEDINT, KEY_PREVPRICE];

/// A fault in an earlier version: the high of yesterday stayed until the first trade.
#[test]
fn statistics_end_with_the_numbering_of_their_channel() {
    let mut a = asts("statistics");
    a.define(0, 1, 17);
    a.entries(STATS, 0, 50, STATISTICS, day_statistics());
    let full = [Some(27_800), Some(1_200), Some(1_250), Some(27_600)];
    assert_eq!(a.values(SBER, DAY), full);
    // The other channels have numbers of their own.
    a.entries(INC, 0, 50, ORDER_LOG, vec![]);
    a.entries(INC, 600_000, 1, ORDER_LOG, vec![]);
    assert_eq!(a.values(SBER, DAY), full);

    let open = statistic("SBER", "4", D(27_700, -2));
    a.entries(STATS, 600_000, 1, STATISTICS, vec![open]);
    let empty = [Some(0), Some(0), Some(1_250), Some(27_600)];
    assert_eq!(a.values(SBER, DAY), empty);
    assert_eq!(a.value(SBER, KEY_OPEN), Some(27_700));
}

/// One image of the statistics of `SBER`, on the channel that repeats them.
fn statistics_image(a: &mut Adapter, ms: u64, seq: u32, rpt_seq: i64, high: i64) {
    let high = row(&[("MDEntryType", S("7")), ("MDEntryPx", D(high, -2))]);
    let values = [
        ("RptSeq", I(rpt_seq)),
        ("LastFragment", U(1)),
        ("RouteFirst", U(1)),
        ("TradSesStatus", I(100)),
        ("TradingSessionID", S("TQBR")),
        ("Symbol", S("SBER")),
        ("GroupMDEntries", Rows(vec![high])),
    ];
    a.at(IMAGES, ms, seq, 2803, &values);
}

#[test]
fn images_of_the_statistics_repair_but_never_go_back() {
    for is_early in [false, true] {
        let mut a = asts(&format!("images-{is_early}"));
        let high = |a: &Adapter| a.value(SBER, KEY_HIGH);
        let change = |a: &mut Adapter, ms, seq, rpt_seq, px| {
            let mut entry = statistic("SBER", "7", D(px, -2));
            entry.0.push(("RptSeq", I(rpt_seq)));
            a.entries(STATS, ms, seq, STATISTICS, vec![entry]);
        };
        if !is_early {
            a.define(0, 1, 17);
        }
        // A late start. The first images are from the middle of a cycle.
        statistics_image(&mut a, 0, 7, 5, 27_800);
        change(&mut a, 1, 60, 6, 27_810);
        // This image was made before the change.
        statistics_image(&mut a, 2, 8, 5, 27_800);
        if is_early {
            a.define(3, 1, 17);
        }
        assert_eq!(high(&a), Some(27_810));
        // Packet 61 is lost on both lines.
        statistics_image(&mut a, 5_000, 1, 7, 27_820);
        assert_eq!(high(&a), Some(27_820));

        // A new day. The images are still those of the last one.
        change(&mut a, 600_000, 1, 1, 27_100);
        assert_eq!(high(&a), Some(27_100));
        statistics_image(&mut a, 600_001, 2, 7, 27_820);
        assert_eq!(high(&a), Some(27_100));
        statistics_image(&mut a, 605_000, 1, 2, 27_110);
        assert_eq!(high(&a), Some(27_110));
    }
}

/// Only images had come before the new day.
#[test]
fn the_values_of_an_image_end_with_the_day_too() {
    let mut a = asts("images-day");
    a.define(0, 1, 17);
    statistics_image(&mut a, 0, 1, 5, 27_800);
    a.at(STATS, 1, 60, 2108, &[]);
    a.at(STATS, 600_000, 1, 2108, &[]);
    let open = statistic("SBER", "4", D(27_100, -2));
    a.entries(STATS, 600_100, 2, STATISTICS, vec![open]);
    assert_eq!(a.value(SBER, KEY_HIGH), Some(0));
    assert_eq!(a.value(SBER, KEY_OPEN), Some(27_100));
}

/// Entry type 3 is an index on the equities market and a fixing on the currency market.
#[test]
fn asts_indices_are_published_on_the_equities_market() {
    for (source, want) in [
        (SourceId::FastAstsFond, Some(278_512)),
        (SourceId::FastAstsCurr, None),
    ] {
        let mut a = adapter(&format!("index-{want:?}"), &ASTS, false, |_| source);
        let definition = asts_definition("TESTINDEX", D(1, -2), &["TEST"]);
        a.at(DEFS, 0, 1, DEFINITION, &definition);
        let mut value = statistic("TESTINDEX", "3", D(278_512, -2));
        value.0.retain(|(name, _)| *name != "TradingSessionID");
        value.0.push(("TradingSessionID", S("TEST")));
        a.entries(STATS, 1, 1, STATISTICS, vec![value]);
        assert_eq!(a.value("MOEX.TEST.TESTINDEX", KEY_LAST), want);
    }
}

#[test]
fn a_restart_of_the_trading_system_removes_everything() {
    let mut a = asts("restart-103");
    a.define(0, 1, 17);
    let order = |id| vec![currency_order("SBER", "TQBR", Some(0), id, D(5, 0))];
    a.entries(INC, 0, 1, ORDER_LOG, order("1"));
    a.entries(STATS, 0, 1, STATISTICS, day_statistics());
    a.connection(STATS, 1_000, 2, 101);
    a.connection(STATS, 9_000, 3, 103);
    assert!(!a.is_stale(SBER));
    assert_eq!(a.value(SBER, KEY_HIGH), Some(0));
    // Every channel says it for its own data, because the others can be behind.
    assert_eq!(a.book(SBER)[0].len(), 1);
    a.connection(INC, 9_000, 2, 103);
    assert_eq!(a.book(SBER), [vec![], vec![]]);
    a.entries(INC, 9_001, 3, ORDER_LOG, order("7"));
    a.connection(DEFS, 9_000, 3, 103);
    assert_eq!(a.book(SBER)[0].len(), 1, "the new order stays");
}

// ---------------------------------------------------------------- the currency market

const USD: &str = "MOEX.CETS.USD000TEST";

fn currency_definition(divider: Option<u64>) -> Vec<(&'static str, Value)> {
    let mut definition = asts_definition("USD000TEST", D(25, -4), &["CETS"]);
    for (name, value) in &mut definition {
        if let ("MarketSegmentGrp", Rows(segments)) = (*name, value) {
            segments[0].0[0].1 = D(1, 0);
            segments[0].0.extend(divider.map(|d| ("LotDivider", U(d))));
        }
    }
    definition
}

fn currency_order(
    symbol: &'static str,
    board: &'static str,
    action: Option<u64>,
    id: &'static str,
    size: Value,
) -> Row {
    let mut order = row(&[
        ("MDEntryType", S("0")),
        ("MDEntryID", S(id)),
        ("Symbol", S(symbol)),
        ("RptSeq", I(1)),
        ("MDEntryPx", D(925_025, -4)),
        ("MDEntrySize", size),
        ("OrderStatus", S("O")),
        ("TradingSessionID", S(board)),
    ]);
    order.0.extend(action.map(|a| ("MDUpdateAction", U(a))));
    order
}

fn currency_day(a: &mut Adapter) {
    let usd = |action, id, size| currency_order("USD000TEST", "CETS", Some(action), id, size);
    let orders = vec![
        usd(0, "1", D(12_345, -2)),
        usd(0, "2", D(1, -2)),
        usd(0, "3", D(7, 0)),
        usd(2, "3", D(7, 0)),
    ];
    a.entries(INC, 1, 1, 3710, orders);
    let mut deal = trade("9001", "B", D(925_050, -4));
    for (name, value) in &mut deal.0 {
        match *name {
            "Symbol" => *value = S("USD000TEST"),
            "TradingSessionID" => *value = S("CETS"),
            "MDEntrySize" => *value = D(150, -2),
            _ => {}
        }
    }
    a.entries(STATS, 2, 1, 3711, vec![deal]);
    let volume = row(&[
        ("MDEntryType", S("B")),
        ("Symbol", S("USD000TEST")),
        ("MDEntrySize", D(100_050, -2)),
        ("TradingSessionID", S("CETS")),
    ]);
    a.entries(STATS, 3, 2, 3813, vec![volume]);
}

/// A fault in an earlier version: 123.45 lots became 123, and an order for 0.01 vanished.
#[test]
fn parts_of_a_lot_are_not_cut_off() {
    for is_early in [false, true] {
        let mut a = currency(&format!("fractions-{is_early}"), false);
        if is_early {
            currency_day(&mut a);
        }
        a.at(DEFS, 0, 1, DEFINITION, &currency_definition(Some(100)));
        if !is_early {
            currency_day(&mut a);
        }
        assert_eq!(a.paths[USD].1, InstrumentClass::Fx);
        let keys = [KEY_DECIMALS, KEY_QTY_DECIMALS, KEY_LOTSIZE, KEY_LOTDIVIDER];
        assert_eq!(a.values(USD, keys), [Some(4), Some(2), Some(1), Some(100)]);
        assert_eq!(a.book(USD), [vec![(925_025, 12_346, 2)], vec![]]);
        let book = a.lvc.read_book(a.paths[USD].0).unwrap();
        assert_eq!((book.decimals, book.qty_decimals), (4, 2));
        assert_eq!(a.trades, [(925_050, 150, 9_001, 1, 4)]);
        assert_eq!(a.value(USD, KEY_QTY), Some(150));
        // The volume is in securities, and it has the same decimals.
        assert_eq!(a.value(USD, KEY_VOLTODAY), Some(100_050));
    }
}

#[test]
fn whole_lots_keep_their_scale() {
    for (divider, places) in [(None, None), (Some(1), None), (Some(8), Some(3))] {
        let mut a = currency(&format!("divider-{divider:?}"), false);
        a.at(DEFS, 0, 1, DEFINITION, &currency_definition(divider));
        assert_eq!(a.value(USD, KEY_QTY_DECIMALS), places);
        let divider = divider.map(u64::cast_signed);
        assert_eq!(a.value(USD, KEY_LOTDIVIDER), divider);
    }
}

#[test]
fn a_currency_book_is_recovered_with_parts_of_a_lot() {
    let mut a = currency("currency-recovery", true);
    a.at(DEFS, 0, 1, DEFINITION, &currency_definition(Some(100)));
    let order = |rpt, id| {
        let mut order = currency_order("USD000TEST", "CETS", Some(0), id, D(25, -2));
        order.0.retain(|(name, _)| *name != "RptSeq");
        order.0.push(("RptSeq", I(rpt)));
        vec![order]
    };
    a.entries(INC, 1, 11, 3710, order(5, "2"));
    let image = |size| {
        let entry = row(&[
            ("MDEntryType", S("0")),
            ("MDEntryID", S("1")),
            ("MDEntryPx", D(925_025, -4)),
            ("MDEntrySize", size),
            ("OrderStatus", S("O")),
        ]);
        vec![
            ("LastMsgSeqNumProcessed", U(10)),
            ("RptSeq", I(4)),
            ("LastFragment", U(1)),
            ("RouteFirst", U(1)),
            ("TradingSessionID", S("CETS")),
            ("Symbol", S("USD000TEST")),
            ("GroupMDEntries", Rows(vec![entry])),
        ]
    };
    a.at(SNAP, 2, 1, 3700, &image(D(150, -2)));
    assert_eq!(a.book(USD), [vec![(925_025, 175, 2)], vec![]]);

    // After a restart of the trading system the book waits for an image of a new cycle.
    a.connection(INC, 5_000, 12, 103);
    assert_eq!(a.book(USD), [vec![], vec![]]);
    a.at(SNAP, 5_001, 2, 3700, &image(D(150, -2)));
    assert_eq!(a.book(USD), [vec![], vec![]]);
    a.entries(INC, 5_002, 13, 3710, order(1, "9"));
    let mut new = image(D(3, 0));
    new[0].1 = U(13);
    new[1].1 = I(1);
    a.at(SNAP, 9_000, 1, 3700, &new);
    assert_eq!(a.book(USD), [vec![(925_025, 300, 1)], vec![]]);
}

/// The snapshots of the trades and the statistics come in a loop.
#[test]
fn snapshots_of_trades_and_statistics_do_not_count_twice() {
    let mut a = asts("loops");
    a.define(0, 1, 17);
    let head = |entries| {
        vec![
            ("RptSeq", I(9)),
            ("LastFragment", U(1)),
            ("RouteFirst", U(1)),
            ("TradingSessionID", S("TQBR")),
            ("Symbol", S("SBER")),
            ("GroupMDEntries", Rows(entries)),
        ]
    };
    let deal = row(&[
        ("MDEntryType", S("z")),
        ("MDEntryID", S("9001")),
        ("MDEntryPx", D(27_725, -2)),
        ("MDEntrySize", D(5, 0)),
    ]);
    let high = row(&[("MDEntryType", S("7")), ("MDEntryPx", D(27_800, -2))]);
    for ms in [0, 5_000] {
        a.at(STATS, ms, 1, 2803, &head(vec![high.clone()]));
        a.at(STATS, ms + 1, 2, 2811, &head(vec![deal.clone()]));
        assert_eq!(a.value(SBER, KEY_HIGH), Some(27_800));
        assert!(a.trades.is_empty());
    }
    let low = row(&[
        ("MDEntryType", S("7")),
        ("Symbol", S("SBER")),
        ("MDEntryPx", D(27_900, -2)),
        ("TradingSessionID", S("TQBR")),
    ]);
    a.entries(STATS, 5_002, 3, 2704, vec![low]);
    assert_eq!(a.value(SBER, KEY_HIGH), Some(27_900));
}

// ---------------------------------------------------------------- the time of a trade

/// A UTC time of 2026-12-23 in nanoseconds since 1970.
fn on_the_23rd(clock_us: u64) -> Option<i64> {
    let time = sending_time_ns(261_223_000_000_000_000 + clock_us).unwrap();
    Some(time.cast_signed())
}

#[test]
fn asts_trades_have_their_own_time() {
    let sent = on_the_23rd(100_005_000_000);
    for (name, date, time, micros, want) in [
        // The guide does not say whether the milliseconds are there.
        (
            "ms",
            Some(20_261_223),
            100_001_250,
            Some(250_123),
            on_the_23rd(100_001_250_123),
        ),
        (
            "s",
            Some(20_261_223),
            100_001,
            Some(250_123),
            on_the_23rd(100_001_250_123),
        ),
        (
            "no-us",
            Some(20_261_223),
            100_001_250,
            None,
            on_the_23rd(100_001_250_000),
        ),
        ("no-date", None, 100_001, None, on_the_23rd(100_001_000_000)),
        // Later than its message, for example because it is not in UTC.
        ("late", Some(20_261_223), 130_001, None, sent),
        ("nonsense", Some(20_261_399), 100_001, None, sent),
        ("nonsense-2", None, 996_001, None, sent),
    ] {
        let mut a = asts(&format!("time-{name}"));
        a.define(0, 1, 17);
        let mut deal = trade("9001", "B", D(27_725, -2));
        deal.0.push(("MDEntryTime", U(time)));
        deal.0.extend(date.map(|d| ("MDEntryDate", U(d))));
        deal.0.extend(micros.map(|us| ("OrigTime", U(us))));
        a.entries(STATS, 5_000, 1, TRADE_LIST, vec![deal]);
        assert_eq!(a.value(SBER, KEY_TIME), want, "{name}");
    }
}

#[test]
fn spectra_trades_have_their_own_time() {
    let time_of = |name: &str, sent: u64, date: Option<u64>, time: u64| {
        let mut a = spectra(&format!("time-{name}"));
        a.at(DEFS, 0, 1, 47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
        let mut deal = deal(4_001, 77, 93_015, Some(0));
        deal.0.retain(|(name, _)| *name != "MDEntryTime");
        deal.0.push(("MDEntryTime", U(time)));
        deal.0.extend(date.map(|d| ("MDEntryDate", U(d))));
        let body = a.encode(1, sent, 31, &[("MDEntries", Rows(vec![deal]))]);
        a.receive(STATS, 1, &body);
        a.value(SI, KEY_TIME).unwrap()
    };
    let sent = 20_261_223_100_005_000;
    let nanos = |us, ns: i64| on_the_23rd(us).unwrap() + ns;
    let want = nanos(100_001_123_456, 789);
    assert_eq!(time_of("today", sent, None, 100_001_123_456_789), want);
    let early = nanos(3_123_456, 789);
    let date = Some(20_261_223);
    assert_eq!(time_of("early", sent, date, 3_123_456_789), early);
    // The message comes just after midnight.
    let midnight = 20_261_224_000_000_002;
    let want = nanos(235_959_999_000, 1);
    assert_eq!(
        time_of("midnight", midnight, None, 235_959_999_000_001),
        want
    );
}

// ---------------------------------------------------------------- SPECTRA

fn deal(id: u64, number: i64, px: i64, kind: Option<i64>) -> Row {
    let mut deal = row(&[
        ("MDUpdateAction", U(0)),
        ("MDEntryType", S("2")),
        ("SecurityID", U(id)),
        ("RptSeq", U(5)),
        ("MDEntryID", I(number)),
        ("MDEntryPx", D(px, 0)),
        ("MDEntrySize", I(2)),
        ("MDEntryTime", U(100_000_000_000_000)),
        ("OrderSide", S("1")),
    ]);
    deal.0.extend(kind.map(|kind| ("TrdType", I(kind))));
    deal
}

/// A fault in an earlier version: a negotiated trade or an exercise became the last price.
#[test]
fn only_trades_of_the_order_book_count() {
    let mut a = spectra("trade-types");
    a.at(DEFS, 0, 1, 47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
    let mut deals = vec![
        deal(4_001, 1, 93_000, None),
        deal(4_001, 2, 93_010, Some(0)),
    ];
    let others = [22, 45, 1_000, 1_003, 1_004, 1_005, 2_001, 2_002];
    let mut numbers = 3..;
    deals.extend(others.map(|kind| deal(4_001, numbers.next().unwrap(), 50_000, Some(kind))));
    let mut deleted = deal(4_001, 2, 93_010, Some(0));
    deleted.0[0].1 = U(2);
    deals.push(deleted);
    a.entries(STATS, 0, 1, 31, deals);
    let numbers: Vec<_> = a.trades.iter().map(|t| t.2).collect();
    assert_eq!(numbers, [1, 2]);
    assert_eq!(a.value(SI, KEY_LAST), Some(9_301_000));
}

#[test]
fn spectra_data_is_sent_again_when_the_price_step_changes() {
    let mut a = spectra("spectra-precision");
    let define = |a: &mut Adapter, ms, seq, step| {
        let mut definition = definition_with(limits(17, 95_000));
        definition.retain(|(name, _)| *name != "MinPriceIncrement");
        definition.extend(step);
        a.at(DEFS, ms, seq, 47, &definition);
    };
    let step = |step| Some(("MinPriceIncrement", step));
    define(&mut a, 0, 1, step(D(1, 0)));
    let bid = row(&[
        ("MDUpdateAction", U(0)),
        ("MDEntryType", S("0")),
        ("SecurityID", U(4_001)),
        ("RptSeq", U(1)),
        ("MDPriceLevel", U(1)),
        ("MDEntryPx", D(930_155, -1)),
        ("MDEntrySize", I(4)),
        ("MDEntryTime", U(100_000_000_000_000)),
    ]);
    a.entries(INC, 1, 1, 31, vec![bid]);
    let mut last = deal(4_001, 1, 0, None);
    last.0.retain(|(name, _)| *name != "MDEntryPx");
    last.0.push(("MDEntryPx", D(930_165, -1)));
    a.entries(STATS, 1, 1, 31, vec![last]);
    let keys = [KEY_DECIMALS, KEY_LAST, KEY_HIGHLIMIT, KEY_MINSTEP];
    let old = [0, 93_016, 95_000, 1].map(Some);
    assert_eq!(a.values(SI, keys), old);
    assert_eq!(a.book(SI)[0], [(93_015, 4, 1)]);

    // Without a step it says nothing about the precision.
    define(&mut a, 50_000, 2, None);
    assert_eq!(a.value(SI, KEY_DECIMALS), Some(0));
    define(&mut a, 60_000, 3, step(D(5, -1)));
    assert_eq!(a.values(SI, keys), [1, 930_165, 950_000, 5].map(Some));
    assert_eq!(a.book(SI)[0], [(930_155, 4, 1)]);
}

const STATUS: [KeyId; 4] = [
    KEY_TRADINGSTATUS,
    KEY_HIGHLIMIT,
    KEY_LOWLIMIT,
    KEY_INITIALMARGIN,
];

fn limits(status: u64, high: i64) -> Vec<(&'static str, Value)> {
    vec![
        ("SecurityTradingStatus", U(status)),
        ("HighLimitPx", D(high, 0)),
        ("LowLimitPx", D(90_000, 0)),
        ("InitialMarginOnBuy", D(12_345_678, -3)),
    ]
}

fn definition_with(more: Vec<(&'static str, Value)>) -> Vec<(&'static str, Value)> {
    let mut definition = spectra_definition(4_001, "SiH7", "FXXXXX");
    definition.extend(more);
    definition
}

#[test]
fn spectra_statuses_limits_and_margins_change_during_the_day() {
    let mut a = spectra("spectra-status");
    let values = |status, high| [Some(status), Some(high), Some(9_000_000), Some(1_234_567)];
    a.at(DEFS, 0, 1, 47, &definition_with(limits(21, 95_000)));
    assert_eq!(a.values(SI, STATUS), values(21, 9_500_000));

    let change = |mut limits: Vec<_>| {
        limits.extend([("SecurityID", U(4_001)), ("Symbol", S("SiH7"))]);
        limits
    };
    a.at(STATS, 1_000, 1, 48, &change(limits(17, 96_000)));
    assert_eq!(a.values(SI, STATUS), values(17, 9_600_000));
    // What a message leaves out stays.
    let only_status = vec![("SecurityTradingStatus", U(2))];
    a.at(STATS, 2_000, 2, 48, &change(only_status));
    assert_eq!(a.values(SI, STATUS), values(2, 9_600_000));

    let of = |id, status| row(&[("SecurityID", U(id)), ("SecurityTradingStatus", U(status))]);
    let all = Rows(vec![of(5_001, 18), of(4_001, 119)]);
    a.at(
        STATS,
        3_000,
        3,
        37,
        &[("LastFragment", U(1)), ("SecMassStatGrp", all)],
    );
    assert_eq!(a.values(SI, STATUS), values(119, 9_600_000));

    // The status of a group, which MOEX sends for each instrument too.
    let group = [
        ("SecurityGroupID", I(4_001)),
        ("HaltType", I(1)),
        ("SecurityTradingStatus", U(18)),
        ("TransactTime", U(20_261_223_100_003_000)),
    ];
    a.at(STATS, 3_500, 4, 45, &group);
    assert_eq!(a.values(SI, STATUS), values(119, 9_600_000));

    // This cycle of definitions began before the changes, the next one after them.
    a.at(DEFS, 4_000, 2, 47, &definition_with(limits(21, 95_000)));
    assert_eq!(a.values(SI, STATUS), values(119, 9_600_000));
    a.at(DEFS, 9_000, 3, RESET, &[("NewSeqNo", U(1))]);
    a.at(DEFS, 9_001, 1, 47, &definition_with(limits(17, 97_000)));
    assert_eq!(a.values(SI, STATUS), values(17, 9_700_000));
}

#[test]
fn theoretical_values_can_come_before_the_definition() {
    let option = "MOEX.ROPT.SI93000BO7";
    let mut a = spectra("theoretical");
    let update = |px| {
        [
            ("SecurityID", U(5_001)),
            ("Volatility", D(1_525, -2)),
            ("TheorPrice", D(px, -1)),
        ]
    };
    a.at(STATS, 1_000, 1, 4, &update(20_715));
    let mut definition = spectra_definition(5_001, "Si93000BO7", "OPAFXS");
    definition.push(("StrikePrice", D(93_000, 0)));
    definition.push(("TheorPrice", D(1, 0)));
    a.at(DEFS, 2_000, 5, 47, &definition);
    let keys = [KEY_VOLAT, KEY_THEORPRICE];
    assert_eq!(a.values(option, keys), [Some(152_500), Some(207_150)]);
    a.at(STATS, 3_000, 2, 4, &update(20_725));
    assert_eq!(a.values(option, keys), [Some(152_500), Some(207_250)]);
}

fn spectra_image(
    head: (&'static str, Value),
    rpt_seq: u64,
    entries: Vec<Row>,
) -> Vec<(&'static str, Value)> {
    vec![
        ("RptSeq", U(rpt_seq)),
        ("TotNumReports", U(1)),
        ("LastMsgSeqNumProcessed", U(1)),
        head,
        ("MDEntries", Rows(entries)),
    ]
}

/// The snapshots of `FO-TRADES` have all trades of the day too, and `J` if there are none.
#[test]
fn spectra_images_of_the_statistics_do_not_repeat_trades() {
    let mut a = adapter("spectra-images", &SPECTRA, true, |_| {
        SourceId::FastSpectraFut
    });
    let session = |id| definition_with(vec![("ExchangeTradingSessionID", U(id))]);
    a.at(DEFS, 0, 1, 47, &session(700));
    let entry = |kind, session, px| {
        row(&[
            ("MDEntryType", S(kind)),
            ("MDEntryPx", D(px, 0)),
            ("MDEntrySize", I(2)),
            ("MDEntryTime", U(100_000_000_000_000)),
            ("ExchangeTradingSessionID", U(session)),
        ])
    };
    let of_si = || ("SecurityID", U(4_001));
    let day = |px| vec![entry("2", 700, px), entry("7", 700, px), entry("C", 700, 0)];
    let keys = [KEY_HIGH, KEY_OPENPOSITION];
    a.at(IMAGES, 1, 5, 32, &spectra_image(of_si(), 9, day(93_500)));
    assert_eq!(a.values(SI, keys), [Some(9_350_000), Some(2)]);
    assert!(a.trades.is_empty());

    let change = |px, rpt_seq| {
        let mut change = entry("7", 700, px);
        change.0.extend([
            ("MDUpdateAction", U(0)),
            ("SecurityID", U(4_001)),
            ("RptSeq", U(rpt_seq)),
        ]);
        vec![change]
    };
    a.entries(STATS, 2, 50, 31, change(93_600, 10));
    a.at(IMAGES, 3, 6, 32, &spectra_image(of_si(), 9, day(93_500)));
    assert_eq!(a.value(SI, KEY_HIGH), Some(9_360_000));
    // The images of the last session go on for a while.
    a.at(DEFS, 4, 2, 47, &session(701));
    a.at(IMAGES, 5, 7, 32, &spectra_image(of_si(), 11, day(93_700)));
    assert_eq!(a.values(SI, keys), [Some(0), Some(0)]);
    let none = vec![entry("J", 701, 0)];
    a.at(IMAGES, 6, 8, 32, &spectra_image(of_si(), 12, none));
    assert_eq!(a.take_statuses(), [SourceStatus::ResyncBegin as u8]);
}

#[test]
fn an_index_comes_from_an_image_until_it_changes() {
    let mut a = spectra("index-image");
    let entry = |px| {
        row(&[
            ("MDEntryType", S("3")),
            ("MDEntryPx", D(px, -2)),
            ("MDEntryTime", U(100_000_000_000_000)),
        ])
    };
    let path = "MOEX.IDX.TESTINDEX";
    let of_index = || ("Symbol", S("TESTINDEX"));
    let image = |px, rpt_seq| spectra_image(of_index(), rpt_seq, vec![entry(px)]);
    a.at(IMAGES, 0, 5, 32, &image(278_500, 7));
    assert_eq!(a.value(path, KEY_LAST), Some(278_500));
    let mut change = entry(278_600);
    change
        .0
        .extend([("MDUpdateAction", U(0)), ("RptSeq", U(8)), of_index()]);
    a.entries(STATS, 1, 9, 31, vec![change]);
    a.at(IMAGES, 2, 6, 32, &image(278_500, 7));
    assert_eq!(a.value(path, KEY_LAST), Some(278_600));
    a.at(IMAGES, 3, 7, RESET, &[("NewSeqNo", U(1))]);
    a.at(IMAGES, 4, 1, 32, &image(278_700, 9));
    assert_eq!(a.value(path, KEY_LAST), Some(278_700));
}

/// During the additional weekend session, options have limits of their own.
#[test]
fn weekend_limits_hold_while_they_are_there() {
    let mut a = spectra("weekend");
    let weekend = |high| {
        [
            ("HighLimitPxWeekend", D(high, 0)),
            ("LowLimitPxWeekend", D(91_000, 0)),
        ]
    };
    let mut definition = definition_with(limits(17, 95_000));
    definition.extend(weekend(94_000));
    a.at(DEFS, 0, 1, 47, &definition);
    let keys = [KEY_HIGHLIMIT, KEY_LOWLIMIT];
    assert_eq!(a.values(SI, keys), [Some(9_400_000), Some(9_100_000)]);
    let change = |more: &[(&'static str, Value)]| {
        let mut status = limits(17, 96_000);
        status.extend([("SecurityID", U(4_001)), ("Symbol", S("SiH7"))]);
        status.extend_from_slice(more);
        status
    };
    a.at(STATS, 1_000, 1, 48, &change(&weekend(93_900)));
    assert_eq!(a.values(SI, keys), [Some(9_390_000), Some(9_100_000)]);
    a.at(STATS, 2_000, 2, 48, &change(&[]));
    assert_eq!(a.values(SI, keys), [Some(9_600_000), Some(9_000_000)]);
}

/// MOEX never sends a 0, so the client sets the statistics of a new session to 0 by itself.
#[test]
fn spectra_statistics_end_with_their_session() {
    let mut a = spectra("sessions");
    let session = |id| definition_with(vec![("ExchangeTradingSessionID", U(id))]);
    a.at(DEFS, 0, 1, 47, &session(700));
    let value = |kind, session, px| {
        let mut entry = deal(4_001, 1, px, None);
        entry.0.retain(|(name, _)| *name != "MDEntryType");
        entry.0.push(("MDEntryType", S(kind)));
        entry.0.push(("ExchangeTradingSessionID", U(session)));
        entry
    };
    let keys = [KEY_HIGH, KEY_OPENPOSITION, KEY_OPEN];
    let day = vec![value("7", 700, 93_500), value("C", 700, 0)];
    a.entries(STATS, 0, 1, 31, day);
    assert_eq!(a.values(SI, keys), [Some(9_350_000), Some(2), None]);

    // The definitions of the new session.
    a.at(DEFS, 1_000, 2, 47, &session(701));
    assert_eq!(a.values(SI, keys), [Some(0), Some(0), None]);
    a.entries(STATS, 2_000, 2, 31, vec![value("7", 701, 93_100)]);
    // The other line is behind with the old ones.
    a.at(DEFS, 900, 1, 47, &session(700));
    a.at(DEFS, 2_000, 3, 47, &session(701));
    assert_eq!(a.values(SI, keys), [Some(9_310_000), Some(0), None]);

    // The first value of a new session can come before its definitions.
    let next = vec![value("7", 701, 93_200), value("4", 702, 92_000)];
    a.entries(STATS, 3_000, 3, 31, next);
    assert_eq!(a.values(SI, keys), [Some(0), Some(0), Some(9_200_000)]);
    a.at(DEFS, 4_000, 4, 47, &session(702));
    assert_eq!(a.values(SI, keys), [Some(0), Some(0), Some(9_200_000)]);
    assert_eq!(sending_time(false, 4_000), 20_261_223_100_004_000);
}
