//! What reaches `hw-core` from records of Databento.

#[path = "../tests/support/records.rs"]
mod records;
#[path = "../tests/support/store.rs"]
mod store;

use std::ffi::c_char;

use dbn::{rtype, Publisher, StatType, StatusAction, SystemCode, UNDEF_PRICE, UNDEF_STAT_QUANTITY};
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_DECIMALS, KEY_HIGH, KEY_LOTSIZE, KEY_MINSTEP, KEY_OFFER, KEY_OPEN,
    KEY_SETTLEPRICE, KEY_TRADINGSTATUS, KEY_VOLTODAY,
};
use hw_types::SourceId;

use super::*;
use records::*;
use store::Store;

const FUTURE: &str = "CME.FUT.ZZH1";
const MAYBE_BAD: u8 = 4;

fn depth(id: u32, ts: u64, action: char, levels: &[BidAskPair]) -> Mbp10Msg {
    let mut msg = Mbp10Msg {
        hd: header::<Mbp10Msg>(rtype::MBP_10, CME, id, ts),
        price: levels[0].ask_px,
        size: 2,
        action: action as c_char,
        side: 'B' as c_char,
        ts_recv: ts,
        ..Mbp10Msg::default()
    };
    msg.levels[..levels.len()].clone_from_slice(levels);
    msg
}

/// Best prices of all venues. Prices are in cents.
fn best_of_all(publisher: Publisher, id: u32, ts: u64, bid: i64, ask: i64) -> Cmbp1Msg {
    let mut msg = Cmbp1Msg::default_for_schema(dbn::Schema::Cmbp1);
    msg.hd = header::<Cmbp1Msg>(rtype::CMBP_1, publisher, id, ts);
    msg.action = 'A' as c_char;
    msg.levels[0].bid_px = bid * CENT;
    msg.levels[0].ask_px = ask * CENT;
    (msg.levels[0].bid_sz, msg.levels[0].ask_sz) = (3, 4);
    msg
}

fn statistic(publisher: Publisher, id: u32, kind: StatType, price: i64, number: i64) -> StatMsg {
    StatMsg {
        hd: header::<StatMsg>(rtype::STATISTICS, publisher, id, 5),
        stat_type: u16::from(kind),
        price,
        quantity: number,
        update_action: 1,
        ..StatMsg::default()
    }
}

struct Setup {
    feed: Feed,
    store: Store,
}

impl Setup {
    /// Before the first session.
    fn new(dataset: &str, schemas: &str, choice: Choice) -> Self {
        let plan = Plan::parse(schemas).unwrap();
        let market = Market::new(dataset, plan.is_consolidated()).unwrap();
        let mut publisher = CryptoShmPublisher::in_memory(SourceId::DatabentoGlbx);
        publisher.connection_lost(true);
        Self {
            feed: Feed::new(publisher, market, plan, choice),
            store: Store::default(),
        }
    }

    /// The future `ZZH1` has the number 7, and the session is live.
    fn live(schemas: &str) -> Self {
        let mut setup = Self::new("GLBX.MDP3", schemas, all());
        setup.feed.begin_session();
        setup.send(&definition(CME, 7, "ZZH1", 'F'));
        setup.feed.go_live(false, true);
        setup.take();
        setup
    }

    fn send<R: Record<Header = dbn::RecordHeader>>(&mut self, record: &R) -> Note {
        let note = self.feed.on_record(RecordRef::from(record));
        self.take();
        note
    }

    fn take(&mut self) {
        for slot in self.feed.publisher().take_mem_slots() {
            self.store.apply(slot);
        }
    }

    /// The connection breaks, and the next one begins.
    fn reconnect(&mut self) {
        self.feed.connection_lost();
        self.feed.begin_session();
        self.take();
    }

    fn go_live(&mut self, has_no_gap: bool) {
        self.feed.go_live(has_no_gap, true);
        self.take();
    }

    fn trade_prices(&self) -> Vec<i64> {
        self.store.trades.iter().map(|trade| trade.1).collect()
    }
}

fn all() -> Choice {
    Choice {
        patterns: Vec::new(),
        max: 100,
        depth: 20,
    }
}

#[test]
fn a_definition_makes_an_instrument() {
    let mut setup = Setup::live("mbp-1,trades");
    let value = |setup: &Setup, key| setup.store.value(FUTURE, key);
    assert_eq!(value(&setup, KEY_DECIMALS), Some(2));
    assert_eq!(value(&setup, KEY_MINSTEP), Some(25));
    // A later one changes it.
    let mut changed = definition(CME, 7, "ZZH1", 'F');
    changed.contract_multiplier = 50;
    setup.send(&changed);
    assert_eq!(value(&setup, KEY_LOTSIZE), Some(50));
    // Without prices nothing makes it live.
    assert!(!setup.store.is_online(FUTURE));
}

#[test]
fn an_instrument_that_is_new_while_the_session_runs() {
    let mut setup = Setup::live("mbo");
    setup.send(&mapping(8, "ZZ.FUT", "ZZM1"));
    setup.send(&definition(CME, 8, "ZZM1", 'F'));
    // It has never had an order, so there is no snapshot.
    setup.send(&order(8, 10, 'A', 'B', 100, 3, LAST));
    assert_eq!(setup.store.book("CME.FUT.ZZM1"), [vec![(100, 3)], vec![]]);
    assert!(setup.store.is_online("CME.FUT.ZZM1"));
}

#[test]
fn an_order_never_makes_a_book_of_an_instrument_that_may_have_others() {
    // It was new in the last session, but this one has a snapshot for it.
    let mut setup = Setup::live("mbo");
    setup.send(&definition(CME, 8, "ZZM1", 'F'));
    setup.send(&order(8, 10, 'A', 'B', 100, 3, LAST));
    setup.reconnect();
    setup.send(&mapping(80, "ZZM1", "ZZM1"));
    setup.go_live(true);
    setup.send(&order(80, 11, 'A', 'B', 50, 1, LAST));
    assert!(!setup.store.is_online("CME.FUT.ZZM1"));
    assert_eq!(setup.store.book("CME.FUT.ZZM1"), [vec![(100, 3)], vec![]]);

    // Its definition is only late, because not all of them came in time.
    let mut setup = Setup::new("GLBX.MDP3", "mbo", all());
    setup.feed.begin_session();
    setup.feed.go_live(false, false);
    setup.send(&definition(CME, 8, "ZZM1", 'F'));
    setup.send(&order(8, 10, 'A', 'B', 100, 3, LAST));
    assert!(!setup.store.is_online("CME.FUT.ZZM1"));
    assert_eq!(setup.store.book("CME.FUT.ZZM1"), [vec![], vec![]]);
}

#[test]
fn a_level_that_does_not_fit_makes_the_book_stale() {
    let mut setup = Setup::live("mbp-10");
    let levels = [pair(100, 1, 125, 2), pair(75, 3, 150, 4)];
    setup.send(&depth(7, 5, 'A', &levels));
    let mut fine = levels.clone();
    fine[0].bid_px += CENT / 10;
    setup.send(&depth(7, 6, 'A', &fine));
    // The second bid never looks like the best one.
    assert!(!setup.store.is_online(FUTURE));
    assert_eq!(setup.store.value(FUTURE, KEY_BID), Some(100));
    setup.send(&depth(7, 7, 'A', &levels[1..]));
    assert!(setup.store.is_online(FUTURE));
    assert_eq!(setup.store.value(FUTURE, KEY_BID), Some(75));
}

#[test]
fn an_instrument_that_ends_is_forgotten() {
    let mut setup = Setup::live("mbp-1");
    setup.send(&best(CME, 7, 5, 'A', pair(100, 1, 125, 1)));
    assert!(setup.store.is_online(FUTURE));
    let mut deleted = definition(CME, 7, "ZZH1", 'F');
    deleted.security_update_action = 'D' as _;
    setup.send(&deleted);
    assert!(!setup.store.is_online(FUTURE));
    assert_eq!(setup.store.value(FUTURE, KEY_TRADINGSTATUS), Some(18));
    setup.send(&best(CME, 7, 6, 'A', pair(100, 1, 150, 1)));
    assert_eq!(setup.store.value(FUTURE, KEY_OFFER), Some(125));
    // And one that ended long ago never appears.
    let mut old = definition(CME, 9, "ZZZ0", 'F');
    old.expiration = 1_000;
    setup.send(&old);
    assert!(!setup.store.has("CME.FUT.ZZZ0"));
}

#[test]
fn only_chosen_instruments_and_not_more_than_the_limit() {
    let choice = Choice {
        patterns: vec!["ZZ*".into(), "YY*".into()],
        max: 2,
        depth: 1,
    };
    let mut setup = Setup::new("GLBX.MDP3", "mbp-10", choice);
    setup.feed.begin_session();
    for (id, raw) in [(1, "ZZH1"), (2, "XXH1"), (3, "YYH1"), (4, "ZZM1")] {
        setup.send(&definition(CME, id, raw, 'F'));
    }
    setup.go_live(false);
    let has = |raw: &str| setup.store.has(&format!("CME.FUT.{raw}"));
    assert_eq!(
        ["ZZH1", "XXH1", "YYH1", "ZZM1"].map(has),
        [true, false, true, false]
    );
    // Another definition does not count twice, and the depth is limited too.
    setup.send(&definition(CME, 1, "ZZH1", 'F'));
    let levels = [pair(100, 1, 125, 1), pair(75, 1, 150, 1)];
    setup.send(&depth(1, 5, 'A', &levels));
    assert_eq!(setup.store.book(FUTURE), [vec![(100, 1)], vec![(125, 1)]]);
}

#[test]
fn a_book_of_orders_appears_only_when_it_is_whole() {
    let mut setup = Setup::live("mbo");
    let empty = [vec![], vec![]];
    // Before the snapshot, and inside it.
    setup.send(&order(7, 1, 'A', 'B', 75, 9, LAST));
    let [clear, bid, ask] = snapshot(7, 2, 100, 125);
    for record in [&clear, &bid] {
        setup.send(record);
        assert_eq!(setup.store.book(FUTURE), empty);
        assert!(!setup.store.is_online(FUTURE));
    }
    setup.send(&ask);
    assert!(setup.store.is_online(FUTURE));
    assert_eq!(setup.store.book(FUTURE), [vec![(100, 1)], vec![(125, 1)]]);
    assert_eq!(setup.store.value(FUTURE, KEY_BID), Some(100));

    // An event of two records shows only at its end.
    setup.send(&order(7, 3, 'C', 'A', 125, 1, 0));
    assert_eq!(setup.store.book(FUTURE)[1], [(125, 1)]);
    setup.send(&order(7, 3, 'A', 'A', 150, 4, LAST));
    assert_eq!(setup.store.book(FUTURE)[1], [(150, 4)]);
}

#[test]
fn a_book_of_orders_is_stale_until_the_next_session_has_loaded_it() {
    let mut setup = Setup::live("mbo");
    for record in &snapshot(7, 2, 100, 125) {
        setup.send(record);
    }
    setup.reconnect();
    assert!(!setup.store.is_online(FUTURE));
    // The number is another one now, and the snapshot comes before the definitions are over.
    setup.send(&mapping(70, "ZZH1", "ZZH1"));
    let [clear, bid, ask] = snapshot(70, 9, 50, 75);
    setup.send(&clear);
    setup.go_live(true);
    setup.send(&bid);
    assert!(!setup.store.is_online(FUTURE));
    assert_eq!(setup.store.book(FUTURE), [vec![(100, 1)], vec![(125, 1)]]);
    setup.send(&ask);
    assert!(setup.store.is_online(FUTURE));
    assert_eq!(setup.store.book(FUTURE), [vec![(50, 1)], vec![(75, 1)]]);
}

#[test]
fn a_snapshot_that_is_there_before_the_past_ends_counts() {
    let mut setup = Setup::live("mbo");
    setup.reconnect();
    setup.send(&mapping(70, "ZZH1", "ZZH1"));
    for record in &snapshot(70, 9, 50, 75) {
        setup.send(record);
    }
    assert!(!setup.store.is_online(FUTURE));
    setup.go_live(true);
    assert!(setup.store.is_online(FUTURE));
}

#[test]
fn a_book_that_lost_records_is_stale_and_asks_for_a_new_session() {
    let mut setup = Setup::live("mbo");
    for record in &snapshot(7, 2, 100, 125) {
        setup.send(record);
    }
    assert!(!setup.feed.wants_new_books());
    setup.send(&order(7, 3, 'A', 'B', 75, 1, LAST | MAYBE_BAD));
    assert!(setup.feed.wants_new_books());
    assert!(!setup.store.is_online(FUTURE));
    setup.send(&order(7, 4, 'A', 'B', 50, 1, LAST));
    assert!(!setup.store.is_online(FUTURE));
    assert_eq!(setup.store.book(FUTURE), [vec![(100, 1)], vec![(125, 1)]]);
    for record in &snapshot(7, 5, 100, 125) {
        setup.send(record);
    }
    assert!(setup.store.is_online(FUTURE));
}

#[test]
fn whole_levels_replace_the_book() {
    let mut setup = Setup::live("mbp-10");
    let levels = [pair(100, 1, 125, 2), pair(75, 3, 150, 4)];
    setup.send(&depth(7, 5, 'A', &levels));
    assert_eq!(
        setup.store.book(FUTURE),
        [vec![(100, 1), (75, 3)], vec![(125, 2), (150, 4)]]
    );
    setup.send(&depth(7, 6, 'C', &levels[1..]));
    assert_eq!(setup.store.book(FUTURE), [vec![(75, 3)], vec![(150, 4)]]);
    assert!(setup.store.is_online(FUTURE));

    // Prices that may be wrong are not shown.
    let mut doubtful = depth(7, 7, 'A', &levels);
    doubtful.flags = dbn::FlagSet::new(MAYBE_BAD);
    setup.send(&doubtful);
    assert_eq!(setup.store.book(FUTURE)[0], [(75, 3)]);
    assert!(!setup.store.is_online(FUTURE));
    setup.send(&depth(7, 8, 'A', &levels));
    assert!(setup.store.is_online(FUTURE));
}

#[test]
fn what_is_missing_or_too_fine_never_becomes_a_number() {
    let mut setup = Setup::live("mbp-1,trades,statistics");
    let mut none = pair(100, 5, 0, 0);
    none.ask_px = UNDEF_PRICE;
    setup.send(&best(CME, 7, 5, 'A', none.clone()));
    assert_eq!(setup.store.book(FUTURE), [vec![(100, 5)], vec![]]);
    assert_eq!(setup.store.value(FUTURE, KEY_OFFER), None);

    // A tenth of a cent in an instrument with two decimal places.
    let mut fine = pair(100, 5, 125, 1);
    fine.bid_px += CENT / 10;
    setup.send(&best(CME, 7, 6, 'A', fine));
    assert_eq!(setup.store.book(FUTURE), [vec![(100, 5)], vec![]]);
    assert!(!setup.store.is_online(FUTURE));
    setup.send(&best(CME, 7, 6, 'A', none));
    assert!(setup.store.is_online(FUTURE));

    let mut trades = [
        trade(CME, 7, 7, 100, 1),
        trade(CME, 7, 7, 100, 1),
        trade(CME, 7, 7, 100, 1),
    ];
    trades[0].price = UNDEF_PRICE;
    trades[1].price += CENT / 10;
    trades[2].size = u32::MAX;
    for trade in &trades {
        setup.send(trade);
    }
    assert_eq!(setup.store.trades, []);
    assert_eq!(setup.store.value(FUTURE, KEY_LAST), None);

    // A time that is missing is 0, which stands for none in all of highway.
    setup.send(&trade(CME, 7, u64::MAX, 100, 1));
    assert_eq!(setup.store.trades, [(FUTURE.to_owned(), 100, 1, 2, 0)]);
    assert_eq!(setup.store.value(FUTURE, KEY_TIME), Some(0));

    for price in [UNDEF_PRICE, 100 * CENT + 1] {
        let settle = statistic(
            CME,
            7,
            StatType::SettlementPrice,
            price,
            UNDEF_STAT_QUANTITY,
        );
        setup.send(&settle);
    }
    assert_eq!(setup.store.value(FUTURE, KEY_SETTLEPRICE), None);
}

#[test]
fn a_trade_comes_once_whatever_schemas_have_it() {
    for (schemas, in_book) in [("mbp-10,trades", 0), ("mbp-10", 1)] {
        let mut setup = Setup::live(schemas);
        setup.send(&depth(7, 5, 'T', &[pair(100, 1, 125, 1)]));
        assert_eq!(setup.store.trades.len(), in_book, "{schemas}");
    }
    let mut setup = Setup::live("mbo,trades");
    setup.send(&order(7, 5, 'T', 'B', 100, 1, 0));
    setup.send(&trade(CME, 7, 5, 100, 1));
    // The resting side of the same trade.
    setup.send(&order(7, 5, 'F', 'A', 100, 1, LAST));
    assert_eq!(setup.store.trades, [(FUTURE.to_owned(), 100, 1, 2, 5)]);

    let mut setup = Setup::live("mbo");
    setup.send(&order(7, 5, 'T', 'B', 100, 1, 0));
    setup.send(&order(7, 5, 'F', 'A', 100, 1, LAST));
    assert_eq!(setup.store.trades, [(FUTURE.to_owned(), 100, 1, 1, 5)]);
}

#[test]
fn a_replay_after_an_outage_sends_no_trade_twice() {
    let mut setup = Setup::live("mbp-1,trades");
    setup.send(&best(CME, 7, 4, 'A', pair(100, 1, 125, 1)));
    for (ts, price) in [(5, 100), (6, 101), (6, 102)] {
        setup.send(&trade(CME, 7, ts, price, 1));
    }
    setup.reconnect();
    setup.send(&mapping(70, "ZZH1", "ZZH1"));
    // The last one also has the time of the last trade before, but it is new.
    for (ts, price) in [(5, 100), (6, 101), (6, 102), (6, 103), (7, 104)] {
        setup.send(&trade(CME, 70, ts, price, 1));
    }
    assert_eq!(setup.trade_prices(), [100, 101, 102, 103, 104]);
    assert!(!setup.store.is_online(FUTURE));
    setup.go_live(true);
    // Nothing has changed since, so the best prices are still good.
    assert!(setup.store.is_online(FUTURE));
    // Now an older time is no repetition.
    setup.send(&trade(CME, 70, 6, 105, 1));
    assert_eq!(setup.trade_prices().last(), Some(&105));
}

#[test]
fn best_prices_from_before_a_gap_stay_stale() {
    let mut setup = Setup::live("mbp-1,trades");
    setup.send(&best(CME, 7, 4, 'A', pair(100, 1, 125, 1)));
    setup.reconnect();
    setup.send(&mapping(7, "ZZH1", "ZZH1"));
    setup.go_live(false);
    setup.send(&trade(CME, 7, 9, 100, 1));
    assert!(!setup.store.is_online(FUTURE));
    setup.send(&best(CME, 7, 10, 'A', pair(100, 1, 125, 1)));
    assert!(setup.store.is_online(FUTURE));
}

#[test]
fn a_number_belongs_to_another_instrument_in_the_next_session() {
    let mut setup = Setup::live("trades");
    setup.reconnect();
    setup.send(&mapping(7, "YYH1", "YYH1"));
    setup.send(&mapping(8, "ZZH1", "ZZH1"));
    // From the replay, with the number of the day before.
    setup.send(&definition(CME, 7, "ZZH1", 'F'));
    setup.send(&definition(CME, 7, "YYH1", 'F'));
    setup.go_live(true);
    setup.send(&trade(CME, 7, 5, 100, 1));
    setup.send(&trade(CME, 8, 5, 200, 1));
    let paths: Vec<_> = setup
        .store
        .trades
        .iter()
        .map(|t| (t.0.as_str(), t.1))
        .collect();
    assert_eq!(paths, [("CME.FUT.YYH1", 100), (FUTURE, 200)]);
}

#[test]
fn venues_do_not_share_a_book() {
    let (iex, nasdaq) = (Publisher::EqusSipIexg, Publisher::EqusSipXnas);
    let mut setup = Setup::new("EQUS.SIP", "mbp-1,trades", all());
    setup.feed.begin_session();
    setup.send(&definition(Publisher::EqusSipUtp, 7, "AAA", 'K'));
    setup.go_live(false);
    setup.send(&best(iex, 7, 5, 'A', pair(100, 1, 125, 1)));
    setup.send(&best(nasdaq, 7, 5, 'A', pair(101, 2, 124, 2)));
    // Shares have six decimal places.
    let cents = 10_000;
    let bids = |path| setup.store.book(path)[0].clone();
    assert_eq!(bids("US.EQ_IEXG.AAA"), [(100 * cents, 1)]);
    assert_eq!(bids("US.EQ_XNAS.AAA"), [(101 * cents, 2)]);
    assert_eq!(bids("US.EQ.AAA"), []);
    // A venue that only reports trades has no best prices to wait for.
    setup.send(&trade(Publisher::EqusSipFinn, 7, 6, 100, 1));
    assert!(setup.store.is_online("US.EQ_FINN.AAA"));
}

#[test]
fn trades_off_the_exchange_do_not_become_its_last_price() {
    let mut setup = Setup::new("IFEU.IMPACT", "mbp-1,trades", all());
    setup.feed.begin_session();
    setup.send(&definition(
        Publisher::IfeuImpactIfeu,
        7,
        "ZZZ FMH0031!",
        'F',
    ));
    setup.go_live(false);
    setup.send(&trade(Publisher::IfeuImpactIfeu, 7, 5, 100, 1));
    setup.send(&trade(Publisher::IfeuImpactXoff, 7, 6, 300, 1));
    let last = |path| setup.store.value(path, KEY_LAST);
    assert_eq!(last("IFEU.FUT.ZZZFMH0031"), Some(100));
    assert_eq!(last("IFEU.FUT_XOFF.ZZZFMH0031"), Some(300));
}

#[test]
fn options_have_one_path_for_all_venues() {
    let (all_venues, one) = (Publisher::OpraPillarOpra, Publisher::OpraPillarXcbo);
    let mut setup = Setup::new("OPRA.PILLAR", "cmbp-1,trades,statistics", all());
    setup.feed.begin_session();
    setup.send(&definition(all_venues, 7, "AAA   310117C00086000", 'C'));
    setup.go_live(false);
    let path = "US.OPT.AAA310117C00086000";
    setup.send(&best_of_all(all_venues, 7, 5, 100, 125));
    setup.send(&trade(one, 7, 6, 100, 1));
    assert!(setup.store.is_online(path));
    assert_eq!(setup.store.value(path, KEY_BIDDEPTH), Some(3));
    assert_eq!(setup.trade_prices(), [100]);
    // The open interest comes from each venue and is the same. A price is of that venue only.
    setup.send(&statistic(one, 7, StatType::OpenInterest, UNDEF_PRICE, 44));
    setup.send(&statistic(one, 7, StatType::OpeningPrice, 100 * CENT, 0));
    assert_eq!(setup.store.value(path, KEY_OPENPOSITION), Some(44));
    assert_eq!(setup.store.value(path, KEY_OPEN), None);
}

#[test]
fn the_last_trade_in_a_sample_is_no_new_trade() {
    let mut setup = Setup::live("bbo-1s");
    let mut sample = dbn::BboMsg::default_for_schema(Schema::Bbo1S);
    sample.hd = header::<dbn::BboMsg>(rtype::BBO_1S, CME, 7, 5);
    (sample.price, sample.size, sample.ts_recv) = (100 * CENT, 2, 1_000);
    sample.levels = [pair(100, 1, 125, 1)];
    setup.send(&sample);
    setup.send(&sample);
    assert_eq!(setup.store.trades, []);
    assert_eq!(setup.store.value(FUTURE, KEY_LAST), Some(100));
    assert!(setup.store.is_online(FUTURE));
    // A replay of samples goes by the time at which they were taken.
    assert_eq!(setup.feed.last_seen(), Some(1_000));
}

#[test]
fn statistics_status_and_daily_bars() {
    let mut setup = Setup::live("statistics,status,ohlcv-1d");
    setup.send(&statistic(CME, 7, StatType::SettlementPrice, 100 * CENT, 0));
    setup.send(&status(7, StatusAction::Trading));
    let mut bar = dbn::OhlcvMsg::default_for_schema(Schema::Ohlcv1D);
    bar.hd = header::<dbn::OhlcvMsg>(rtype::OHLCV_1D, CME, 7, 5);
    (bar.open, bar.high, bar.low, bar.close, bar.volume) =
        (100 * CENT, 200 * CENT, UNDEF_PRICE, 150 * CENT, 9);
    setup.send(&bar);
    let value = |key| setup.store.value(FUTURE, key);
    assert_eq!(value(KEY_SETTLEPRICE), Some(100));
    assert_eq!(value(KEY_TRADINGSTATUS), Some(17));
    assert_eq!((value(KEY_HIGH), value(KEY_VOLTODAY)), (Some(200), Some(9)));
    // Nothing else is subscribed, so this is enough to be live.
    assert!(setup.store.is_online(FUTURE));
}

#[test]
fn best_prices_that_were_skipped_are_stale_until_the_next_ones() {
    let mut setup = Setup::live("mbp-1");
    setup.send(&best(CME, 7, 5, 'A', pair(100, 1, 125, 1)));
    setup.feed.quotes_skipped();
    setup.take();
    assert!(!setup.store.is_online(FUTURE));
    setup.send(&best(CME, 7, 6, 'A', pair(100, 1, 125, 1)));
    assert!(setup.store.is_online(FUTURE));
}

#[test]
fn two_names_never_share_a_path() {
    let mut setup = Setup::live("trades");
    setup.send(&definition(CME, 8, "ZZ H1", 'F'));
    setup.send(&trade(CME, 7, 5, 100, 1));
    setup.send(&trade(CME, 8, 5, 200, 1));
    let [(first, ..), (second, ..)] = setup.store.trades.as_slice() else {
        panic!("{:?}", setup.store.trades);
    };
    assert_eq!(first, FUTURE);
    assert!(second.starts_with("CME.FUT.ZZH1_"), "{second}");
}

#[test]
fn messages_about_the_session() {
    let mut setup = Setup::live("trades");
    assert_eq!(
        setup.send(&system(9, SystemCode::Heartbeat)),
        Note::Heartbeat
    );
    assert_eq!(setup.feed.last_seen(), Some(9));
    let done = system(9, SystemCode::ReplayCompleted);
    assert_eq!(setup.send(&done), Note::ReplayCompleted);
    let limit = ErrorCode::ConnectionLimitExceeded;
    let note = Note::Error(limit, "too many".into());
    assert_eq!(setup.send(&error(limit, "too many")), note);
}

/// Records with any content, also with numbers that no definition has: no panic.
#[test]
fn any_content_is_survived() {
    for schemas in ["mbo", "mbp-10", "tbbo", "cmbp-1,trades,statistics,status"] {
        let mut setup = Setup::live(schemas);
        let mut state = 11_u64;
        for _ in 0..3_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let [a, b, c, d, ..] = state.to_be_bytes();
            let id = u32::from(a % 3) + 6;
            let price = [i64::MIN, UNDEF_PRICE, -1, 0, i64::from(b) * CENT][usize::from(c % 5)];
            let letter = char::from(d);
            let mut msgs = (
                order(id, state, letter, 'B', 1, u32::from(b), c),
                best(CME, id, state, letter, pair(1, 1, 1, 1)),
                depth(id, state, letter, &[pair(1, u32::MAX, 1, 0)]),
                trade(CME, id, state, 1, u32::from(b)),
                statistic(CME, id, StatType::OpeningPrice, price, i64::MAX),
                definition(CME, id, "ZZH1", letter),
            );
            msgs.0.price = price;
            (msgs.1.price, msgs.1.levels[0].bid_px) = (price, price);
            (msgs.2.price, msgs.2.levels[0].ask_px) = (price, price);
            msgs.3.price = price;
            msgs.4.stat_type = u16::from(b);
            (msgs.5.min_price_increment, msgs.5.strike_price) = (price, price);
            (msgs.5.expiration, msgs.5.unit_of_measure_qty) = (state, price);
            setup.send(&msgs.0);
            setup.send(&msgs.1);
            setup.send(&msgs.2);
            setup.send(&msgs.3);
            setup.send(&msgs.4);
            setup.send(&msgs.5);
        }
    }
}
