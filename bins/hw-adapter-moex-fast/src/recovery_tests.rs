//! Late starts, lost packets and new sessions, with packets encoded by the templates.

use std::collections::BTreeMap;

use hw_lvc::Lvc;
use hw_ring::{ShmSpscConsumer, ShmSpscProducer};
use hw_types::keys::KEY_TIME;
use hw_types::{SourceId, SourceStatus};

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::channel::GAP_WAIT_NS;
use crate::channels::{Channels, FeedEndpoint};
use crate::fields::sending_time_ns;
use crate::header::Header;
use crate::mapper::Mapper;
use crate::recovery::{ImageHead, Recovery, Step, MAX_QUEUED};
use crate::spectra::SpectraFastMapper;
use crate::test_support::{
    asts_definition, feed, row, spectra_definition, trade, Adapter, Row, Rows, Value, ASTS, D,
    DEFINITION, I, ORDER_LOG, ORDER_SNAPSHOT, S, SPECTRA, TRADE_LIST, U,
};

const BEGIN: u8 = SourceStatus::ResyncBegin as u8;
const END: u8 = SourceStatus::ResyncEnd as u8;
const GAP: u8 = SourceStatus::Gap as u8;

type Side = Vec<(i64, i64, u32)>;

// The feeds of both markets, in this order.
const INC_A: usize = 0;
const INC_B: usize = 1;
const SNAP_A: usize = 2;
const SNAP_B: usize = 3;
const DEFS: usize = 4;
const TRADES: usize = 5;

fn feeds() -> Vec<FeedEndpoint> {
    let mut feeds = ["INC_A", "INC_B", "SNAP_A", "SNAP_B", "DEFS", "TRADES"].map(feed);
    feeds[SNAP_A].snapshot_of = Some("INC".into());
    feeds[SNAP_B].snapshot_of = Some("INC".into());
    feeds[DEFS].replay = true;
    feeds.into()
}

fn asts(name: &str) -> Adapter {
    let mut adapter = Adapter::new(name, &ASTS, &feeds(), |ring| {
        let source = SourceId::FastAstsFond;
        Mapper::Asts(AstsFastMapper::new(source, AstsBookMode::Olr, ring))
    });
    for (seq, symbol) in (1..).zip(["SBER", "GAZP", "LKOH"]) {
        let definition = asts_definition(symbol, D(1, -2), &["TQBR"]);
        adapter.send_on(DEFS, seq, DEFINITION, &definition);
    }
    adapter
}

const SBER: &str = "MOEX.TQBR.SBER";
const GAZP: &str = "MOEX.TQBR.GAZP";

fn spectra(name: &str, depth: usize) -> Adapter {
    let mut adapter = Adapter::new(name, &SPECTRA, &feeds(), |ring| {
        Mapper::Spectra(SpectraFastMapper::new(ring).with_book_depth(depth))
    });
    for (seq, (id, symbol)) in (1..).zip([(1, "SiH7"), (2, "RIH7"), (3, "BRF7")]) {
        adapter.send_on(DEFS, seq, 47, &spectra_definition(id, symbol, "FXXXXX"));
    }
    adapter
}

const SI: &str = "MOEX.RFUD.SIH7";
const RI: &str = "MOEX.RFUD.RIH7";

/// `SendingTime` as both markets send it, `ms` after 10:00.
pub(crate) fn sending_time(is_asts: bool, ms: u64) -> u64 {
    let clock = 100_000 + ms / 60_000 * 100 + ms / 1_000 % 60;
    if is_asts {
        (261_223_000_000 + clock) * 1_000_000 + ms % 1_000 * 1_000
    } else {
        (20_261_223_000_000 + clock) * 1_000 + ms % 1_000
    }
}

impl Adapter {
    pub(crate) fn is_asts(&self) -> bool {
        matches!(self.mapper, Mapper::Asts(_))
    }

    /// Packet `seq` on one line, sent `ms` after 10:00.
    pub(crate) fn at(
        &mut self,
        feed: usize,
        ms: u64,
        seq: u32,
        template: u32,
        values: &[(&'static str, Value)],
    ) {
        let time = sending_time(self.is_asts(), ms);
        let body = self.encode(seq, time, template, values);
        self.arrive(feed, seq, &body);
    }

    fn orders(&mut self, feed: usize, ms: u64, seq: u32, orders: Vec<Row>) {
        self.at(
            feed,
            ms,
            seq,
            ORDER_LOG,
            &[("GroupMDEntries", Rows(orders))],
        );
    }

    /// The ASTS snapshot channel starts again later than `ms`. A book counts as empty only if it
    /// was missing in two whole cycles.
    fn next_cycle(&mut self, ms: u64) {
        self.at(SNAP_A, ms + 1, 1, HEARTBEAT, &[]);
    }

    fn levels(&mut self, feed: usize, ms: u64, seq: u32, entries: Vec<Row>) {
        self.at(feed, ms, seq, 31, &[("MDEntries", Rows(entries))]);
    }

    fn book_or_empty(&self, path: &str) -> [Side; 2] {
        match self.lvc.read_book(self.paths[path].0) {
            Some(_) => self.book(path),
            None => [vec![], vec![]],
        }
    }

    pub(crate) fn take_statuses(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.statuses)
    }
}

/// An order log entry: action, side, id, price in kopecks and size.
fn order(
    rpt_seq: i64,
    symbol: &'static str,
    (action, side, id, px, qty): (u64, &'static str, &'static str, i64, i64),
) -> Row {
    row(&[
        ("MDUpdateAction", U(action)),
        ("MDEntryType", S(side)),
        ("MDEntryID", S(id)),
        ("Symbol", S(symbol)),
        ("RptSeq", I(rpt_seq)),
        ("MDEntryPx", D(px, -2)),
        ("MDEntrySize", D(qty, 0)),
        ("OrderStatus", S("O")),
        ("TradingSessionID", S("TQBR")),
    ])
}

/// One message of an order book image: orders as side, id, price and size.
fn asts_image(
    symbol: &'static str,
    last_seq: u64,
    rpt_seq: i64,
    (first, last): (bool, bool),
    orders: &[(&'static str, &'static str, i64, i64)],
) -> Vec<(&'static str, Value)> {
    let orders = orders.iter().map(|&(side, id, px, qty)| {
        row(&[
            ("MDEntryType", S(side)),
            ("MDEntryID", S(id)),
            ("MDEntryPx", D(px, -2)),
            ("MDEntrySize", D(qty, 0)),
            ("OrderStatus", S("O")),
        ])
    });
    vec![
        ("LastMsgSeqNumProcessed", U(last_seq)),
        ("RptSeq", I(rpt_seq)),
        ("LastFragment", U(last.into())),
        ("RouteFirst", U(first.into())),
        ("TradingSessionID", S("TQBR")),
        ("Symbol", S(symbol)),
        ("GroupMDEntries", Rows(orders.collect())),
    ]
}

const WHOLE: (bool, bool) = (true, true);
const HEARTBEAT: u32 = 2108;

// ---------------------------------------------------------------- ASTS

#[test]
fn asts_book_is_correct_after_a_late_start() {
    let mut a = asts("late");
    assert_eq!(a.take_statuses(), [BEGIN]);
    // Order 1 was there before the start. It is changed and order 2 comes, both unknown so far.
    a.orders(
        INC_A,
        0,
        500,
        vec![order(12, "SBER", (1, "0", "1", 27_700, 7))],
    );
    a.orders(
        INC_A,
        1,
        501,
        vec![order(14, "SBER", (0, "0", "2", 27_710, 5))],
    );
    // GAZP has a new order and no image, because its book was empty.
    a.orders(
        INC_A,
        2,
        502,
        vec![order(1, "GAZP", (0, "1", "3", 12_000, 4))],
    );
    assert!(
        a.lvc.read_book(a.paths[SBER].0).is_none(),
        "nothing wrong is published"
    );

    // The adapter joins in the middle of a cycle: this image has no beginning.
    a.at(
        SNAP_A,
        3,
        77,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 501, 14, (false, true), &[("0", "9", 1, 1)]),
    );
    assert!(a.lvc.read_book(a.paths[SBER].0).is_none());
    // The next cycle. The image is from after packet 500, and has two parts.
    a.at(
        SNAP_A,
        4,
        1,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 500, 12, (true, false), &[("0", "1", 27_700, 7)]),
    );
    assert!(
        a.lvc.read_book(a.paths[SBER].0).is_none(),
        "half an image is not a book"
    );
    a.at(
        SNAP_B,
        4,
        1,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 500, 12, (true, false), &[("0", "1", 27_700, 7)]),
    );
    a.at(
        SNAP_A,
        5,
        2,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 500, 12, (false, true), &[("1", "4", 27_800, 9)]),
    );
    let expected = [vec![(27_710, 5, 1), (27_700, 7, 1)], vec![(27_800, 9, 1)]];
    assert_eq!(a.book(SBER), expected);

    // The cycle ends when the numbers start again.
    a.at(SNAP_A, 6, 3, HEARTBEAT, &[]);
    assert!(a.take_statuses().is_empty());
    // Its last images can be missing, so one cycle does not show that GAZP is empty.
    a.at(SNAP_A, 7, 1, HEARTBEAT, &[]);
    assert!(a.take_statuses().is_empty());
    assert_eq!(a.book_or_empty(GAZP), [vec![], vec![]]);
    a.next_cycle(7);
    assert_eq!(a.take_statuses(), [END]);
    assert_eq!(a.book(SBER), expected);
    assert_eq!(a.book(GAZP), [vec![], vec![(12_000, 4, 1)]]);
    assert!(!a.mapper.needs_snapshot(), "the snapshot lines can be left");

    // Live again. A delete finds the order that came with the image.
    a.orders(
        INC_A,
        8,
        503,
        vec![order(15, "SBER", (2, "1", "4", 27_800, 9))],
    );
    assert_eq!(a.book(SBER), [expected[0].clone(), vec![]]);
}

/// A fault in an earlier version: a book whose image was in the lost end of a cycle was taken for
/// empty, and published like that until the next loss.
#[test]
fn a_lost_end_of_an_asts_cycle_does_not_empty_a_book() {
    let mut a = asts("lost-end");
    a.at(INC_A, 0, 100, HEARTBEAT, &[]);
    let sber = asts_image("SBER", 100, 10, WHOLE, &[("0", "1", 27_700, 7)]);
    let gazp = asts_image("GAZP", 100, 20, WHOLE, &[("0", "2", 12_000, 3)]);
    a.at(SNAP_A, 1, 1, ORDER_SNAPSHOT, &sber);
    // A change of GAZP waits. Then the image of GAZP, packet 2, is lost on both lines.
    let new = order(21, "GAZP", (0, "0", "3", 12_010, 5));
    a.orders(INC_A, 2, 101, vec![new]);
    a.at(SNAP_A, 3, 1, ORDER_SNAPSHOT, &sber);
    assert_eq!(a.take_statuses(), [BEGIN]);
    assert!(a.lvc.read_book(a.paths[GAZP].0).is_none());
    a.at(SNAP_A, 4, 2, ORDER_SNAPSHOT, &gazp);
    let both = [(12_010, 5, 1), (12_000, 3, 1)];
    assert_eq!(a.book(GAZP)[0], both);
    // LKOH was missing twice, so it is empty.
    a.at(SNAP_A, 5, 1, ORDER_SNAPSHOT, &sber);
    assert_eq!(a.take_statuses(), [END]);
    assert_eq!(a.book(GAZP)[0], both);
}

/// Start with `SBER` and `GAZP` correct, after increment packet 100.
fn asts_synced(name: &str) -> Adapter {
    let mut a = asts(name);
    a.at(INC_A, 0, 100, HEARTBEAT, &[]);
    a.at(
        SNAP_A,
        0,
        1,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 100, 10, WHOLE, &[("0", "1", 27_700, 7)]),
    );
    a.at(
        SNAP_A,
        1,
        2,
        ORDER_SNAPSHOT,
        &asts_image("GAZP", 100, 20, WHOLE, &[("0", "2", 12_000, 3)]),
    );
    a.at(SNAP_A, 2, 1, HEARTBEAT, &[]);
    a.next_cycle(2);
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    a.channels.leave_snapshot(&mut a.mapper);
    a
}

/// The image and the increments after it wait for the price precision, also over a loss.
#[test]
fn an_instrument_without_a_price_precision_is_recovered_but_not_published() {
    let mut a = asts_synced("no-precision-recovery");
    let mut without = asts_definition("VTBR", D(1, -2), &["TQBR"]);
    without.retain(|(name, _)| !["MinPriceIncrement", "GroupInstrAttrib"].contains(name));
    a.send_on(DEFS, 4, DEFINITION, &without);
    let bid = |rpt_seq, id, px| order(rpt_seq, "VTBR", (0, "0", id, px, 5));
    a.orders(INC_A, 10, 101, vec![bid(1, "6", 9_000)]);
    // Packet 102 is lost. It deleted order 6.
    a.orders(INC_A, 11, 103, vec![bid(3, "7", 9_010)]);
    a.wait_for_other_line();
    a.orders(INC_A, 12, 104, vec![bid(4, "8", 9_020)]);
    let images = [
        asts_image("SBER", 103, 10, WHOLE, &[("0", "1", 27_700, 7)]),
        asts_image("GAZP", 103, 20, WHOLE, &[("0", "2", 12_000, 3)]),
        asts_image("VTBR", 103, 3, WHOLE, &[("0", "7", 9_010, 5)]),
    ];
    for (seq, image) in (1..).zip(&images) {
        a.at(SNAP_A, 13, seq, ORDER_SNAPSHOT, image);
    }
    a.at(SNAP_A, 14, 1, HEARTBEAT, &[]);
    a.next_cycle(14);
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    let path = "MOEX.TQBR.VTBR";
    assert!(!a.paths.contains_key(path));

    let definition = asts_definition("VTBR", D(1, -2), &["TQBR"]);
    a.send_on(DEFS, 5, DEFINITION, &definition);
    assert_eq!(a.book(path), [vec![(9_020, 5, 1), (9_010, 5, 1)], vec![]]);
}

#[test]
fn asts_book_is_correct_after_a_gap() {
    let mut a = asts_synced("gap");
    // Packet 101 is lost on both lines.
    a.orders(
        INC_A,
        10,
        102,
        vec![order(12, "SBER", (0, "0", "4", 27_720, 1))],
    );
    a.wait_for_other_line();
    assert_eq!(a.take_statuses(), [BEGIN]);
    assert_eq!(a.book(SBER), [vec![(27_700, 7, 1)], vec![]]);
    // The next number of GAZP shows that nothing of it was in the lost packet.
    a.orders(
        INC_A,
        11,
        103,
        vec![order(21, "GAZP", (0, "0", "5", 12_010, 1))],
    );
    assert_eq!(a.book(GAZP), [vec![(12_010, 1, 1), (12_000, 3, 1)], vec![]]);

    // An image from before the loss does not help.
    a.at(
        SNAP_A,
        12,
        1,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 100, 10, WHOLE, &[("0", "1", 27_700, 7)]),
    );
    assert_eq!(a.book(SBER), [vec![(27_700, 7, 1)], vec![]]);
    a.at(SNAP_A, 13, 1, HEARTBEAT, &[]);
    assert!(a.take_statuses().is_empty());
    // Order 1 was deleted in the lost packet, and order 3 came. Order 4 is in the image and
    // must not be counted twice.
    let image = asts_image(
        "SBER",
        102,
        12,
        WHOLE,
        &[("0", "3", 27_690, 2), ("0", "4", 27_720, 1)],
    );
    a.at(SNAP_A, 14, 2, ORDER_SNAPSHOT, &image);
    assert_eq!(a.book(SBER), [vec![(27_720, 1, 1), (27_690, 2, 1)], vec![]]);
    a.at(SNAP_A, 15, 1, HEARTBEAT, &[]);
    a.next_cycle(15);
    assert_eq!(a.take_statuses(), [END]);
}

impl Adapter {
    /// `hw-core` starts again with a ring of `slots`, and knows nothing.
    pub(crate) fn restart_hub(&mut self, slots: usize) {
        std::fs::remove_file(&self.shm).unwrap();
        self.ring = ShmSpscConsumer::create(&self.shm, slots, 1).unwrap();
        self.mapper
            .ring_mut()
            .attach(ShmSpscProducer::open(&self.shm).unwrap());
        self.lvc = Lvc::with_book_depth(64, 20);
        self.paths.clear();
    }

    /// The ring gets full, so no live data is written any more.
    fn stop_ring(&mut self) {
        self.restart_hub(2);
        assert!(self.mapper.resend().is_err());
        self.read_ring();
        self.take_statuses();
        self.paths.clear();
    }
}

/// Nothing is written until everything can be sent again. The recovery must go on without it.
#[test]
fn asts_books_are_recovered_while_the_ring_is_stopped() {
    let mut a = asts_synced("stopped");
    a.stop_ring();
    let late = vec![order(12, "SBER", (0, "0", "4", 27_720, 1))];
    a.orders(INC_A, 10, 102, late);
    a.wait_for_other_line();
    assert!(a.mapper.needs_snapshot());
    let queued = vec![order(13, "SBER", (0, "1", "5", 27_730, 6))];
    a.orders(INC_A, 11, 103, queued);
    let sber = asts_image("SBER", 102, 12, WHOLE, &[("0", "3", 27_690, 2)]);
    a.at(SNAP_A, 12, 1, ORDER_SNAPSHOT, &sber);
    let gazp = asts_image("GAZP", 102, 20, WHOLE, &[("0", "2", 12_000, 3)]);
    a.at(SNAP_A, 13, 2, ORDER_SNAPSHOT, &gazp);
    a.at(SNAP_A, 14, 1, HEARTBEAT, &[]);
    a.next_cycle(14);
    assert!(!a.mapper.needs_snapshot());
    assert!(a.take_statuses().is_empty() && a.paths.is_empty());

    a.restart_hub(1024);
    a.mapper.resend().unwrap();
    a.read_ring();
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    assert_eq!(a.book(SBER), [vec![(27_690, 2, 1)], vec![(27_730, 6, 1)]]);
    assert_eq!(a.book(GAZP), [vec![(12_000, 3, 1)], vec![]]);
}

#[test]
fn spectra_books_are_recovered_while_the_ring_is_stopped() {
    let mut a = spectra_synced("spectra-stopped");
    a.stop_ring();
    a.levels(INC_A, 10, 102, vec![level(12, 1, (2, "0", 1, 0, 0))]);
    a.wait_for_other_line();
    assert!(a.mapper.needs_snapshot());
    let image = spectra_image(1, 102, 12, None, &[("0", 1, 105, 5)]);
    a.at(SNAP_A, 11, 1, 32, &image);
    a.at(SNAP_A, 12, 2, RESET, &new_seq(1));
    a.levels(INC_A, 13, 103, vec![level(13, 1, (0, "0", 1, 106, 6))]);
    assert!(!a.mapper.needs_snapshot());
    assert!(a.take_statuses().is_empty() && a.paths.is_empty());

    a.restart_hub(1024);
    a.mapper.resend().unwrap();
    a.read_ring();
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    assert_eq!(a.book(SI)[0], [(10_600, 6, 1), (10_500, 5, 1)]);
    // Later increments change the levels that were sent again.
    a.levels(INC_A, 14, 104, vec![level(14, 1, (2, "0", 2, 0, 0))]);
    assert_eq!(a.book(SI)[0], [(10_600, 6, 1)]);
}

#[test]
fn an_image_with_a_lost_part_is_not_used() {
    let mut a = asts("lost-part");
    a.orders(
        INC_A,
        0,
        500,
        vec![order(12, "SBER", (0, "0", "1", 27_700, 7))],
    );
    let part =
        |first, last, id| asts_image("SBER", 500, 12, (first, last), &[("0", id, 27_700, 7)]);
    a.at(SNAP_A, 1, 1, ORDER_SNAPSHOT, &part(true, false, "1"));
    a.at(SNAP_A, 2, 3, ORDER_SNAPSHOT, &part(false, true, "3"));
    a.wait_for_other_line();
    assert!(a.lvc.read_book(a.paths[SBER].0).is_none());
    // The cycle proves nothing about the other books either.
    a.at(SNAP_A, 3, 1, HEARTBEAT, &[]);
    assert_eq!(a.take_statuses(), [BEGIN]);
}

#[test]
fn parts_of_different_images_are_not_joined() {
    let mut a = asts("mixed-parts");
    a.orders(
        INC_A,
        0,
        500,
        vec![order(12, "SBER", (0, "0", "1", 27_700, 7))],
    );
    a.at(
        SNAP_A,
        1,
        1,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 500, 12, (true, false), &[]),
    );
    let other = asts_image("GAZP", 500, 12, (false, true), &[("0", "2", 12_000, 7)]);
    a.at(SNAP_A, 2, 2, ORDER_SNAPSHOT, &other);
    a.at(SNAP_A, 3, 1, HEARTBEAT, &[]);
    assert!(a.lvc.read_book(a.paths[SBER].0).is_none());
    assert_eq!(a.take_statuses(), [BEGIN]);
}

#[test]
fn the_other_line_can_fill_a_gap() {
    let mut a = asts_synced("other-line");
    a.orders(
        INC_A,
        10,
        101,
        vec![order(11, "SBER", (0, "0", "3", 27_710, 2))],
    );
    a.orders(
        INC_A,
        12,
        103,
        vec![order(13, "SBER", (2, "0", "4", 27_720, 1))],
    );
    assert_eq!(a.book(SBER)[0].len(), 2);
    a.now_ns += GAP_WAIT_NS - 1;
    a.channels.release(a.now_ns, &mut a.decoder, &mut a.mapper);
    a.orders(
        INC_B,
        11,
        102,
        vec![order(12, "SBER", (0, "0", "4", 27_720, 1))],
    );
    a.orders(
        INC_B,
        12,
        103,
        vec![order(13, "SBER", (2, "0", "4", 27_720, 1))],
    );
    a.wait_for_other_line();
    assert_eq!(a.book(SBER), [vec![(27_710, 2, 1), (27_700, 7, 1)], vec![]]);
    assert!(a.take_statuses().is_empty());
}

#[test]
fn asts_starts_again_with_the_daily_reset() {
    let mut a = asts_synced("daily");
    // The next session starts with packet 1.
    a.orders(
        INC_A,
        600_000,
        1,
        vec![order(1, "SBER", (0, "0", "7", 30_000, 1))],
    );
    assert_eq!(a.take_statuses(), [BEGIN]);
    assert_eq!(a.book(SBER), [vec![], vec![]], "the old book is gone");
    // The slower line still has packets of the old session.
    a.orders(
        INC_B,
        20,
        101,
        vec![order(11, "SBER", (0, "0", "3", 27_710, 2))],
    );
    // So has the snapshot channel until its cycle ends. Its numbers would beat every increment.
    let old = asts_image("SBER", 100, 10, WHOLE, &[("0", "1", 27_700, 7)]);
    a.at(SNAP_A, 21, 2, ORDER_SNAPSHOT, &old);
    a.wait_for_other_line();
    assert_eq!(a.book(SBER), [vec![], vec![]]);
    let new = asts_image("SBER", 1, 1, WHOLE, &[("0", "7", 30_000, 1)]);
    a.at(SNAP_A, 600_002, 1, ORDER_SNAPSHOT, &new);
    assert_eq!(a.book(SBER), [vec![(30_000, 1, 1)], vec![]]);
    a.at(SNAP_A, 600_004, 1, HEARTBEAT, &[]);
    a.next_cycle(600_004);
    assert_eq!(a.take_statuses(), [END]);
    assert_eq!(a.book(GAZP), [vec![], vec![]]);
}

fn empty_book(symbol: Option<&'static str>, board: Option<&'static str>) -> Row {
    let mut entry = row(&[("MDUpdateAction", U(0)), ("MDEntryType", S("J"))]);
    entry.0.extend(symbol.map(|s| ("Symbol", S(s))));
    entry.0.extend(board.map(|b| ("TradingSessionID", S(b))));
    entry
}

#[test]
fn asts_empty_book_entry_empties_one_book_or_all() {
    let mut a = asts_synced("empty");
    let entries = vec![
        empty_book(Some("SBER"), Some("TQBR")),
        order(11, "SBER", (0, "1", "8", 27_900, 2)),
    ];
    a.orders(INC_A, 10, 101, entries);
    assert_eq!(a.book(SBER), [vec![], vec![(27_900, 2, 1)]]);
    assert_eq!(a.book(GAZP)[0].len(), 1);

    // No trades and no statistics say nothing about the book.
    let no_trades = vec![empty_book(Some("SBER"), Some("TQBR"))];
    a.at(
        TRADES,
        11,
        1,
        TRADE_LIST,
        &[("GroupMDEntries", Rows(no_trades))],
    );
    assert_eq!(a.book(SBER)[1].len(), 1);

    // After a loss, an empty market is as good as images of all books.
    a.at(INC_A, 12, 105, HEARTBEAT, &[]);
    a.wait_for_other_line();
    assert_eq!(a.take_statuses(), [BEGIN]);
    a.orders(INC_A, 13, 106, vec![empty_book(None, None)]);
    assert_eq!(a.take_statuses(), [END]);
    for path in [SBER, GAZP] {
        assert_eq!(a.book(path), [vec![], vec![]]);
    }
}

/// LKOH had no image, so its book is empty and `hw-core` does not have it yet.
#[test]
fn an_empty_book_entry_can_follow_the_first_orders_of_a_book() {
    for (symbol, board) in [(Some("LKOH"), Some("TQBR")), (None, None)] {
        let mut a = asts_synced("first-orders");
        let entries = vec![
            order(1, "LKOH", (0, "0", "6", 700_000, 1)),
            empty_book(symbol, board),
            order(3, "LKOH", (0, "0", "7", 699_000, 2)),
        ];
        a.orders(INC_A, 10, 101, entries);
        let lkoh = "MOEX.TQBR.LKOH";
        assert_eq!(a.book(lkoh), [vec![(699_000, 2, 1)], vec![]]);
        let delete = order(4, "LKOH", (2, "0", "7", 699_000, 2));
        a.orders(INC_A, 11, 102, vec![delete]);
        assert_eq!(a.book(lkoh), [vec![], vec![]]);
        assert!(a.take_statuses().is_empty());
    }
}

#[test]
fn an_inactive_asts_order_is_not_in_the_book() {
    let mut a = asts_synced("inactive");
    let with_status = |rpt, action, status| {
        let mut entry = order(rpt, "SBER", (action, "0", "5", 27_710, 2));
        entry.0.retain(|(name, _)| *name != "OrderStatus");
        entry.0.push(("OrderStatus", S(status)));
        vec![entry]
    };
    a.orders(INC_A, 10, 101, with_status(11, 0, "T"));
    assert_eq!(a.book(SBER)[0], [(27_700, 7, 1)]);
    a.orders(INC_A, 11, 102, with_status(12, 1, "O"));
    assert_eq!(a.book(SBER)[0], [(27_710, 2, 1), (27_700, 7, 1)]);
}

/// Tag 369 of an image is the last packet with this instrument, so it can be from long ago.
#[test]
fn a_quiet_asts_instrument_is_recovered() {
    let mut a = asts("quiet");
    a.at(INC_A, 0, 100, HEARTBEAT, &[]);
    let sber = asts_image("SBER", 40, 10, WHOLE, &[("0", "1", 27_700, 7)]);
    let gazp = asts_image("GAZP", 100, 20, WHOLE, &[("0", "2", 12_000, 3)]);
    a.at(SNAP_A, 1, 1, ORDER_SNAPSHOT, &sber);
    assert_eq!(a.book_or_empty(SBER)[0], [], "nothing proves its age");
    a.at(SNAP_A, 2, 2, ORDER_SNAPSHOT, &gazp);
    assert_eq!(a.book(GAZP)[0].len(), 1);
    // Every later image is newer than the one of GAZP.
    a.at(SNAP_A, 11, 1, ORDER_SNAPSHOT, &sber);
    assert_eq!(a.book(SBER)[0], [(27_700, 7, 1)]);
    a.at(SNAP_A, 12, 2, ORDER_SNAPSHOT, &gazp);
    assert_eq!(a.take_statuses(), [BEGIN]);
    a.at(SNAP_A, 21, 1, HEARTBEAT, &[]);
    a.next_cycle(21);
    assert_eq!(a.take_statuses(), [END]);
}

/// No instrument has an increment after the loss, so no image says that it is newer.
#[test]
fn a_quiet_asts_market_is_recovered_after_a_loss() {
    let mut a = asts_synced("quiet-market");
    let cycle = |a: &mut Adapter, ms, sber: &[_]| {
        let sber = asts_image("SBER", 101, 11, WHOLE, sber);
        let gazp = asts_image("GAZP", 60, 20, WHOLE, &[("0", "2", 12_000, 3)]);
        a.at(SNAP_A, ms, 1, ORDER_SNAPSHOT, &sber);
        a.at(SNAP_A, ms + 1, 2, ORDER_SNAPSHOT, &gazp);
    };
    // This cycle was running when packets 101 to 103 were lost.
    a.at(INC_A, 10, 104, HEARTBEAT, &[]);
    a.at(SNAP_A, 10, 1, HEARTBEAT, &[]);
    a.wait_for_other_line();
    assert_eq!(a.take_statuses(), [BEGIN]);
    let old = asts_image("SBER", 100, 10, WHOLE, &[("0", "1", 27_700, 7)]);
    a.at(SNAP_A, 11, 2, ORDER_SNAPSHOT, &old);
    assert!(a.mapper.needs_snapshot());
    // Packet 101 deleted the order. The images of the next cycle can still have waited.
    cycle(&mut a, 20, &[]);
    assert_eq!(a.book(SBER)[0], [(27_700, 7, 1)]);
    cycle(&mut a, 30, &[]);
    assert_eq!(a.book(SBER)[0], []);
    assert!(a.take_statuses().is_empty());
    cycle(&mut a, 40, &[]);
    assert!(a.take_statuses().is_empty());
    cycle(&mut a, 50, &[]);
    assert_eq!(a.take_statuses(), [END]);
    assert_eq!(a.book(GAZP)[0], [(12_000, 3, 1)]);
}

/// An order log entry with this status, without the fields in `missing`.
fn order_with(
    rpt_seq: i64,
    symbol: &'static str,
    what: (u64, &'static str, &'static str, i64, i64),
    status: &'static str,
    missing: &[&str],
) -> Row {
    let mut entry = order(rpt_seq, symbol, what);
    entry
        .0
        .retain(|(name, _)| *name != "OrderStatus" && !missing.contains(name));
    entry.0.push(("OrderStatus", S(status)));
    entry
}

const PX: &[&str] = &["MDEntryPx"];
const PX_AND_SIZE: &[&str] = &["MDEntryPx", "MDEntrySize"];

#[test]
fn an_inactive_asts_order_keeps_its_price_and_size() {
    let mut a = asts_synced("activation");
    let mut seq = 100;
    let mut send = |a: &mut Adapter, entry| {
        seq += 1;
        a.orders(INC_A, seq.into(), seq, vec![entry]);
        a.book(SBER)[0].clone()
    };
    let (both, old) = ([(27_720, 3, 1), (27_700, 7, 1)], [(27_700, 7, 1)]);
    let new = (0, "0", "5", 27_720, 3);
    let change = (1, "0", "5", 0, 3);
    assert_eq!(send(&mut a, order_with(11, "SBER", new, "T", &[])), old);
    assert_eq!(send(&mut a, order_with(12, "SBER", change, "O", PX)), both);
    // It can become inactive and active again.
    let entry = order_with(13, "SBER", change, "T", PX_AND_SIZE);
    assert_eq!(send(&mut a, entry), old);
    let entry = order_with(14, "SBER", change, "O", PX_AND_SIZE);
    assert_eq!(send(&mut a, entry), both);
    // An inactive order can be deleted.
    let entry = order_with(15, "SBER", change, "T", PX_AND_SIZE);
    assert_eq!(send(&mut a, entry), old);
    let delete = order(16, "SBER", (2, "0", "5", 27_720, 3));
    assert_eq!(send(&mut a, delete), old);
    assert!(a.take_statuses().is_empty());

    // Now the order is not known.
    let entry = order_with(17, "SBER", change, "O", PX);
    assert_eq!(send(&mut a, entry), old);
    assert_eq!(a.take_statuses(), [BEGIN]);
    let orders = [("0", "1", 27_700, 7), ("0", "5", 27_720, 3)];
    let image = asts_image("SBER", 107, 17, WHOLE, &orders);
    a.at(SNAP_A, 200, 1, ORDER_SNAPSHOT, &image);
    assert_eq!(a.book(SBER)[0], both);
    assert_eq!(a.take_statuses(), [END]);
}

/// The inactive order is in an image, once of a defined and once of an undefined instrument.
#[test]
fn an_inactive_order_of_an_image_keeps_its_price() {
    let mut a = asts("inactive-image");
    a.at(INC_A, 0, 100, HEARTBEAT, &[]);
    for (seq, symbol) in (1..).zip(["SBER", "VTBR"]) {
        let mut image = asts_image(symbol, 100, 10, WHOLE, &[]);
        let inactive = row(&[
            ("MDEntryType", S("1")),
            ("MDEntryID", S("5")),
            ("MDEntryPx", D(27_720, -2)),
            ("MDEntrySize", D(3, 0)),
            ("OrderStatus", S("T")),
        ]);
        image.retain(|(name, _)| *name != "GroupMDEntries");
        image.push(("GroupMDEntries", Rows(vec![inactive])));
        a.at(SNAP_A, 1, seq, ORDER_SNAPSHOT, &image);
    }
    a.at(SNAP_A, 2, 1, HEARTBEAT, &[]);
    a.next_cycle(2);
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    assert_eq!(a.book_or_empty(SBER), [vec![], vec![]]);
    let active = |symbol| order_with(11, symbol, (1, "1", "5", 0, 3), "O", PX_AND_SIZE);
    a.orders(INC_A, 3, 101, vec![active("SBER"), active("VTBR")]);
    let definition = asts_definition("VTBR", D(1, -2), &["TQBR"]);
    a.send_on(DEFS, 4, DEFINITION, &definition);
    for path in [SBER, "MOEX.TQBR.VTBR"] {
        assert_eq!(a.book(path), [vec![], vec![(27_720, 3, 1)]]);
    }
    assert!(a.take_statuses().is_empty());
}

/// A queued change without a price does no harm if the order is deleted after it.
#[test]
fn an_image_is_refused_if_a_queued_change_lacks_the_price() {
    for is_deleted in [false, true] {
        let mut a = asts("queued-activation");
        let change = order_with(11, "SBER", (1, "0", "5", 0, 3), "O", PX);
        a.orders(INC_A, 0, 101, vec![change]);
        if is_deleted {
            let delete = order(12, "SBER", (2, "0", "5", 27_720, 3));
            a.orders(INC_A, 1, 102, vec![delete]);
        }
        let image = asts_image("SBER", 100, 10, WHOLE, &[("0", "1", 27_700, 7)]);
        a.at(SNAP_A, 2, 1, ORDER_SNAPSHOT, &image);
        let levels = a.book_or_empty(SBER)[0].len();
        assert_eq!(levels, usize::from(is_deleted));
    }
}

/// The oldest increments are given up, and an image without them is refused.
#[test]
fn a_full_queue_needs_an_image_with_the_dropped_increments() {
    let mut recovery = Recovery::<u64, (), ()>::spectra();
    let last = MAX_QUEUED as u32 + 2;
    for seq in 1..=last {
        recovery.packet(seq);
        assert_eq!(recovery.increment(&7, seq, seq, ()), Step::Nothing);
    }
    let mut image = |seq| {
        let head = ImageHead {
            key: 7,
            last_seq: seq,
            rpt_seq: seq,
        };
        recovery.fragment(head, Some(true), true, Vec::new)
    };
    // Packets 1 and 2 are gone.
    assert!(image(1).is_none());
    assert_eq!(image(2).map(|i| i.queue.len()), Some(MAX_QUEUED));
}

#[test]
fn an_order_can_change_its_price() {
    let mut a = asts_synced("reprice");
    a.orders(
        INC_A,
        10,
        101,
        vec![order(11, "SBER", (1, "0", "1", 27_650, 4))],
    );
    assert_eq!(a.book(SBER), [vec![(27_650, 4, 1)], vec![]]);
}

#[test]
fn a_packet_that_cannot_be_decoded_counts_as_lost() {
    let mut a = asts_synced("damaged");
    let time = sending_time(true, 10);
    let entries = Rows(vec![order(11, "SBER", (2, "0", "1", 27_700, 7))]);
    let body = a.encode(101, time, ORDER_LOG, &[("GroupMDEntries", entries)]);
    a.arrive(INC_A, 101, &body[..body.len() - 3]);
    assert_eq!(a.take_statuses(), [BEGIN]);
    a.at(
        SNAP_A,
        11,
        1,
        ORDER_SNAPSHOT,
        &asts_image("SBER", 101, 11, WHOLE, &[]),
    );
    assert_eq!(a.book(SBER), [vec![], vec![]]);
}

#[test]
fn a_gap_in_the_trades_does_not_concern_the_books() {
    let mut a = asts_synced("trades-gap");
    let trades = |id| [("GroupMDEntries", Rows(vec![trade(id, "B", D(27_700, -2))]))];
    a.at(TRADES, 10, 5, TRADE_LIST, &trades("1"));
    a.at(TRADES, 11, 7, TRADE_LIST, &trades("3"));
    a.wait_for_other_line();
    assert_eq!(a.trades.len(), 2);
    assert_eq!(a.take_statuses(), [GAP]);
    // The numbers of the trades start again too, and the books stay.
    a.at(TRADES, 600_000, 1, TRADE_LIST, &trades("4"));
    assert_eq!(a.trades.len(), 3);
    assert_eq!(a.book(SBER)[0].len(), 1);
    assert!(a.take_statuses().is_empty());
}

// ---------------------------------------------------------------- SPECTRA

/// An `FO-BOOK-N` entry: action, side, level, price and size.
fn level(
    rpt_seq: u64,
    id: u64,
    (action, side, level, px, qty): (u64, &'static str, u64, i64, i64),
) -> Row {
    let mut entry = row(&[
        ("MDUpdateAction", U(action)),
        ("MDEntryType", S(side)),
        ("SecurityID", U(id)),
        ("RptSeq", U(rpt_seq)),
        ("MDPriceLevel", U(level)),
        ("MDEntryTime", U(100_000_000_000_000)),
    ]);
    if action != 2 {
        entry
            .0
            .extend([("MDEntryPx", D(px, 0)), ("MDEntrySize", I(qty))]);
    }
    entry
}

/// A message of a book image: levels as side, level, price and size.
fn spectra_image(
    id: u64,
    last_seq: u64,
    rpt_seq: u64,
    last_fragment: Option<u64>,
    levels: &[(&'static str, u64, i64, i64)],
) -> Vec<(&'static str, Value)> {
    let levels = levels.iter().map(|&(side, level, px, qty)| {
        row(&[
            ("MDEntryType", S(side)),
            ("MDPriceLevel", U(level)),
            ("MDEntryPx", D(px, 0)),
            ("MDEntrySize", I(qty)),
            ("MDEntryTime", U(100_000_000_000_000)),
        ])
    });
    let mut fields = vec![
        ("RptSeq", U(rpt_seq)),
        ("TotNumReports", U(1)),
        ("LastMsgSeqNumProcessed", U(last_seq)),
        ("SecurityID", U(id)),
        ("MDEntries", Rows(levels.collect())),
    ];
    fields.extend(last_fragment.map(|f| ("LastFragment", U(f))));
    fields
}

fn new_seq(seq: u64) -> [(&'static str, Value); 1] {
    [("NewSeqNo", U(seq))]
}

const RESET: u32 = 7;
const SPECTRA_HEARTBEAT: u32 = 6;

#[test]
fn spectra_book_is_correct_after_a_late_start() {
    let mut a = spectra("forts-late", 3);
    a.levels(INC_A, 0, 500, vec![level(8, 1, (0, "0", 1, 101, 1))]);
    a.levels(INC_A, 1, 501, vec![level(9, 1, (2, "0", 3, 0, 0))]);
    a.levels(INC_A, 2, 502, vec![level(1, 2, (0, "1", 1, 900, 5))]);

    // The tail of an image, then the end of the cycle.
    a.at(
        SNAP_A,
        3,
        70,
        32,
        &spectra_image(1, 501, 9, Some(1), &[("0", 1, 1, 1)]),
    );
    a.at(SNAP_A, 4, 71, RESET, &new_seq(1));
    assert!(a.lvc.read_book(a.paths[SI].0).is_none());

    // The image includes increment 8, not 9.
    a.at(
        SNAP_A,
        5,
        1,
        32,
        &spectra_image(1, 500, 8, Some(0), &[("0", 1, 101, 1), ("0", 2, 100, 2)]),
    );
    a.at(
        SNAP_A,
        6,
        2,
        32,
        &spectra_image(1, 500, 8, Some(1), &[("0", 3, 99, 3), ("1", 1, 105, 4)]),
    );
    let expected = [vec![(10_100, 1, 1), (10_000, 2, 1)], vec![(10_500, 4, 1)]];
    assert_eq!(a.book(SI), expected);
    assert_eq!(a.take_statuses(), [BEGIN]);
    a.at(SNAP_A, 7, 3, RESET, &new_seq(1));
    a.at(SNAP_B, 7, 3, RESET, &new_seq(1));
    assert_eq!(a.take_statuses(), [END]);
    assert_eq!(
        a.book(RI),
        [vec![], vec![(90_000, 5, 1)]],
        "its book was empty"
    );
}

/// Books of `SiH7` with 3 bids, after increment packet 100 and `RptSeq` 10.
fn spectra_synced(name: &str) -> Adapter {
    let mut a = spectra(name, 3);
    a.at(INC_A, 0, 100, SPECTRA_HEARTBEAT, &[]);
    let bids = [("0", 1, 101, 1), ("0", 2, 100, 2), ("0", 3, 99, 3)];
    a.at(SNAP_A, 0, 1, 32, &spectra_image(1, 100, 10, None, &bids));
    a.at(SNAP_A, 1, 2, RESET, &new_seq(1));
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    a.channels.leave_snapshot(&mut a.mapper);
    a
}

#[test]
fn spectra_levels_move_and_no_old_price_stays() {
    let mut a = spectra_synced("shift");
    // 99 moves beyond the depth, without a message.
    a.levels(INC_A, 10, 101, vec![level(11, 1, (0, "0", 1, 102, 9))]);
    assert_eq!(
        a.book(SI)[0],
        [(10_200, 9, 1), (10_100, 1, 1), (10_000, 2, 1)]
    );
    // The best one goes, and a level comes back at the end.
    let entries = vec![
        level(12, 1, (2, "0", 1, 0, 0)),
        level(13, 1, (0, "0", 3, 98, 4)),
    ];
    a.levels(INC_A, 11, 102, entries);
    assert_eq!(
        a.book(SI)[0],
        [(10_100, 1, 1), (10_000, 2, 1), (9_800, 4, 1)]
    );
    // A change replaces the price of a level.
    a.levels(INC_A, 12, 103, vec![level(14, 1, (1, "0", 3, 97, 6))]);
    assert_eq!(
        a.book(SI)[0],
        [(10_100, 1, 1), (10_000, 2, 1), (9_700, 6, 1)]
    );
}

impl Adapter {
    /// A part of a SPECTRA change that is split over several messages.
    fn part(&mut self, ms: u64, seq: u32, is_last: bool, entries: Vec<Row>) {
        let values = [
            ("LastFragment", U(is_last.into())),
            ("MDEntries", Rows(entries)),
        ];
        self.at(INC_A, ms, seq, 31, &values);
    }
}

/// A fault in an earlier version: each part was published by itself, and the book in between was
/// one that never existed.
#[test]
fn a_spectra_change_in_several_messages_is_published_as_one() {
    let mut a = spectra_synced("parts");
    let before = a.book(SI);
    a.part(10, 101, false, vec![level(11, 1, (2, "0", 1, 0, 0))]);
    let ri = level(1, 2, (0, "1", 1, 900, 5));
    let si = level(12, 1, (0, "0", 3, 98, 4));
    a.part(11, 102, false, vec![ri, si]);
    assert_eq!(a.book(SI), before);
    assert_eq!(a.book_or_empty(RI), [vec![], vec![]]);
    // Trades have their own channel and their own series.
    a.at(TRADES, 12, 1, 31, &[("MDEntries", Rows(vec![]))]);
    assert_eq!(a.book(SI), before);

    a.part(13, 103, true, vec![level(13, 1, (0, "1", 1, 102, 7))]);
    let bids = vec![(10_000, 2, 1), (9_900, 3, 1), (9_800, 4, 1)];
    assert_eq!(a.book(SI), [bids, vec![(10_200, 7, 1)]]);
    assert_eq!(a.book(RI), [vec![], vec![(90_000, 5, 1)]]);
    assert!(a.take_statuses().is_empty());
}

#[test]
fn a_spectra_change_whose_end_is_lost_is_not_published() {
    let mut a = spectra_synced("parts-lost");
    let before = a.book(SI);
    a.part(10, 101, false, vec![level(11, 1, (2, "0", 1, 0, 0))]);
    // Packet 102, the last part, is lost. The next change is split too.
    a.part(12, 103, false, vec![level(13, 1, (0, "0", 1, 110, 9))]);
    a.wait_for_other_line();
    assert_eq!(a.take_statuses(), [BEGIN]);
    assert_eq!(a.book(SI), before);

    // The image comes before the last part, so the book is complete only after that.
    let bids = [("0", 1, 100, 2), ("0", 2, 99, 3)];
    a.at(SNAP_A, 13, 1, 32, &spectra_image(1, 102, 12, None, &bids));
    a.at(SNAP_A, 14, 2, RESET, &new_seq(1));
    assert_eq!(a.book(SI), before);
    assert!(a.take_statuses().is_empty());
    a.part(15, 104, true, vec![level(14, 1, (1, "0", 2, 100, 8))]);
    let bids = vec![(11_000, 9, 1), (10_000, 8, 1), (9_900, 3, 1)];
    assert_eq!(a.book(SI), [bids, vec![]]);
    assert_eq!(a.take_statuses(), [END]);
}

/// `book_depth` is smaller than the depth that the entries of the channel have.
#[test]
fn a_level_of_a_deeper_channel_moves_up() {
    let mut a = Adapter::new("deeper", &SPECTRA, &[feed("TEST_A")], |ring| {
        Mapper::Spectra(SpectraFastMapper::new(ring).with_book_depth(2))
    });
    a.send(47, &spectra_definition(1, "SiH7", "FXXXXX"));
    let mut levels = |entries: Vec<Row>| {
        let deep = entries.into_iter().map(|mut e| {
            e.0.push(("MarketDepth", U(3)));
            e
        });
        a.send(31, &[("MDEntries", Rows(deep.collect()))]);
        a.book(SI)[0].clone()
    };
    let new = |rpt_seq, at, px| level(rpt_seq, 1, (0, "0", at, px, px));
    let book = levels(vec![new(1, 1, 100), new(2, 2, 99), new(3, 3, 98)]);
    assert_eq!(book, [(10_000, 100, 1), (9_900, 99, 1)]);
    let book = levels(vec![level(4, 1, (2, "0", 1, 0, 0))]);
    assert_eq!(book, [(9_900, 99, 1), (9_800, 98, 1)]);
}

#[test]
fn spectra_finds_a_loss_by_the_number_of_the_book() {
    let mut a = spectra_synced("rpt-hole");
    a.levels(INC_A, 10, 101, vec![level(12, 1, (2, "0", 1, 0, 0))]);
    assert_eq!(a.take_statuses(), [BEGIN]);
    assert_eq!(a.book(SI)[0].len(), 3);
    a.at(
        SNAP_A,
        11,
        1,
        32,
        &spectra_image(1, 101, 12, None, &[("0", 1, 100, 2)]),
    );
    assert_eq!(a.book(SI)[0], [(10_000, 2, 1)]);
    assert_eq!(a.take_statuses(), [END], "no other book was concerned");

    // So does a level that cannot exist.
    a.levels(INC_A, 12, 102, vec![level(13, 1, (2, "0", 2, 0, 0))]);
    assert_eq!(a.take_statuses(), [BEGIN]);
}

#[test]
fn spectra_empty_book_entry() {
    let mut a = spectra_synced("forts-empty");
    let empty = row(&[
        ("MDUpdateAction", U(0)),
        ("MDEntryType", S("J")),
        ("SecurityID", U(1)),
        ("RptSeq", U(11)),
        ("MDEntryTime", U(100_000_000_000_000)),
    ]);
    a.levels(
        INC_A,
        10,
        101,
        vec![empty, level(12, 1, (0, "0", 1, 90, 1))],
    );
    assert_eq!(a.book(SI)[0], [(9_000, 1, 1)]);
}

/// A fault in an earlier version: a trades snapshot without trades emptied a recovered book.
#[test]
fn no_trades_say_nothing_about_a_recovered_spectra_book() {
    let mut a = spectra_synced("forts-no-trades");
    let before = a.book(SI);
    assert_eq!(before[0].len(), 3);
    let none = row(&[
        ("MDEntryType", S("J")),
        ("MDEntryTime", U(100_000_000_000_000)),
    ]);
    for (seq, entries) in [(1, vec![none]), (2, vec![])] {
        let snapshot = [
            ("RptSeq", U(0)),
            ("TotNumReports", U(1)),
            ("LastMsgSeqNumProcessed", U(0)),
            ("SecurityID", U(1)),
            ("MDEntries", Rows(entries)),
        ];
        a.at(TRADES, 10, seq, 32, &snapshot);
        assert_eq!(a.book(SI), before);
    }
    assert_eq!(a.take_statuses(), []);
}

#[test]
fn spectra_sequence_reset_starts_a_new_session() {
    let mut a = spectra_synced("reset");
    for line in [INC_A, INC_B] {
        a.at(line, 600_000, 101, RESET, &new_seq(1));
    }
    assert_eq!(a.take_statuses(), [BEGIN]);
    assert_eq!(a.book(SI), [vec![], vec![]]);
    a.levels(INC_A, 600_001, 1, vec![level(1, 1, (0, "0", 1, 50, 1))]);
    a.levels(INC_B, 600_001, 1, vec![level(1, 1, (0, "0", 1, 50, 1))]);
    a.levels(INC_B, 600_002, 2, vec![level(2, 1, (0, "0", 1, 51, 1))]);
    a.at(
        SNAP_A,
        600_003,
        1,
        32,
        &spectra_image(1, 1, 1, None, &[("0", 1, 50, 1)]),
    );
    a.at(SNAP_A, 600_004, 2, RESET, &new_seq(1));
    assert_eq!(a.book(SI)[0], [(5_100, 1, 1), (5_000, 1, 1)]);
    assert_eq!(a.take_statuses(), [END]);

    // `FO-TRADES` goes back to 1 and then on to the number it had. Both lines send both.
    let deal = || {
        let mut deal = level(1, 1, (0, "2", 1, 50, 1));
        deal.0.retain(|(name, _)| *name != "MDPriceLevel");
        vec![deal]
    };
    a.levels(TRADES, 700_000, 900, deal());
    for _line in 0..2 {
        a.at(TRADES, 700_001, 901, RESET, &new_seq(1));
        a.at(TRADES, 700_001, 1, RESET, &new_seq(901));
    }
    a.levels(TRADES, 700_002, 901, deal());
    a.wait_for_other_line();
    assert_eq!(a.trades.len(), 2);
    assert!(a.take_statuses().is_empty());
}

/// All fields before the first entry are plain, so the presence map has only this one bit.
fn without_template_id(body: &[u8]) -> Vec<u8> {
    assert_eq!(body[0], 0xC0);
    assert_ne!(body[1] & 0x80, 0, "one byte is the whole id");
    [&[0x80], &body[2..]].concat()
}

#[test]
fn spectra_packets_without_a_template_id() {
    let mut a = spectra("no-id", 3);
    let send = |a: &mut Adapter, feed, ms, seq, template, values: &[(&'static str, Value)]| {
        let body = a.encode(seq, sending_time(false, ms), template, values);
        a.arrive(feed, seq, &without_template_id(&body));
    };
    let entries = |entry| [("MDEntries", Rows(vec![entry]))];
    // The adapter starts late, so it has never seen an id.
    send(
        &mut a,
        INC_A,
        0,
        100,
        31,
        &entries(level(5, 1, (0, "0", 1, 100, 1))),
    );
    send(
        &mut a,
        SNAP_A,
        1,
        1,
        32,
        &spectra_image(1, 100, 5, None, &[("0", 1, 100, 1)]),
    );
    a.at(SNAP_A, 2, 2, RESET, &new_seq(1));
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    send(
        &mut a,
        INC_A,
        3,
        101,
        31,
        &entries(level(6, 1, (0, "0", 1, 101, 1))),
    );
    a.at(INC_A, 4, 102, SPECTRA_HEARTBEAT, &[]);
    send(&mut a, INC_A, 5, 103, SPECTRA_HEARTBEAT, &[]);
    a.levels(INC_A, 6, 104, vec![level(7, 1, (0, "0", 1, 102, 1))]);
    send(
        &mut a,
        INC_A,
        7,
        105,
        31,
        &entries(level(8, 1, (2, "0", 2, 0, 0))),
    );
    assert_eq!(a.book(SI)[0], [(10_200, 1, 1), (10_000, 1, 1)]);
    assert!(a.take_statuses().is_empty());
}

/// The slower line sends its copy of the reset when the faster one is already further.
#[test]
fn a_late_copy_of_a_reset_changes_nothing() {
    let mut a = spectra_synced("late-reset");
    a.at(INC_A, 600_000, 101, RESET, &new_seq(1));
    a.levels(INC_A, 600_001, 1, vec![level(1, 1, (0, "0", 1, 50, 1))]);
    let image = spectra_image(1, 1, 1, None, &[("0", 1, 50, 1)]);
    a.at(SNAP_A, 600_002, 1, 32, &image);
    a.at(SNAP_A, 600_003, 2, RESET, &new_seq(1));
    assert_eq!(a.take_statuses(), [BEGIN, END]);
    a.at(INC_B, 600_000, 101, RESET, &new_seq(1));
    // Its template is that of packet 1.
    let entries = Rows(vec![level(2, 1, (0, "0", 1, 51, 1))]);
    let body = a.encode(
        2,
        sending_time(false, 600_004),
        31,
        &[("MDEntries", entries)],
    );
    a.arrive(INC_A, 2, &without_template_id(&body));
    a.wait_for_other_line();
    assert!(a.take_statuses().is_empty());
    assert_eq!(a.book(SI)[0], [(5_100, 1, 1), (5_000, 1, 1)]);
}

/// The queue is gone after a misfit, so the same image is too old the next time.
#[test]
fn an_old_image_is_not_used_after_a_misfit() {
    let mut a = spectra("misfit", 3);
    a.at(INC_A, 0, 100, SPECTRA_HEARTBEAT, &[]);
    a.levels(INC_A, 1, 101, vec![level(11, 1, (2, "0", 3, 0, 0))]);
    a.levels(INC_A, 2, 102, vec![level(12, 1, (1, "0", 1, 77, 7))]);
    // The image has one bid, so level 3 cannot be deleted.
    let image = spectra_image(1, 100, 10, None, &[("0", 1, 50, 1)]);
    for ms in [3, 5] {
        a.at(SNAP_A, ms, 1, 32, &image);
        a.at(SNAP_A, ms + 1, 2, RESET, &new_seq(1));
        assert!(a.lvc.read_book(a.paths[SI].0).is_none());
    }
    let image = spectra_image(1, 102, 12, None, &[("0", 1, 77, 7)]);
    a.at(SNAP_A, 7, 1, 32, &image);
    assert_eq!(a.book(SI)[0], [(7_700, 7, 1)]);
    a.at(SNAP_A, 8, 2, RESET, &new_seq(1));
    assert_eq!(a.take_statuses(), [BEGIN, END]);
}

// ---------------------------------------------------------------- random losses

/// A small generator, so that a failure can be repeated.
struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The exchange: its true books, and the packets that it has sent on both channels.
trait Exchange {
    /// Change some books. Returns the entries of increment packet `seq`.
    fn trade(&mut self, seq: u64, random: &mut Random) -> Vec<Row>;
    /// The messages of one book in the snapshot channel, after increment packet `last_seq`.
    fn image(&self, book: usize, last_seq: u64) -> Vec<Vec<(&'static str, Value)>>;
    fn truth(&self, book: usize) -> [Side; 2];
}

const SYMBOLS: [&str; 3] = ["SBER", "GAZP", "LKOH"];
const IDS: [&str; 40] = [
    "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "17",
    "18", "19", "20", "21", "22", "23", "24", "25", "26", "27", "28", "29", "30", "31", "32", "33",
    "34", "35", "36", "37", "38", "39", "40",
];

#[derive(Default)]
struct Asts {
    /// By number in `IDS`: side, price and size. No order twice, as at the exchange.
    orders: [BTreeMap<usize, (usize, i64, i64)>; 3],
    rpt_seq: [i64; 3],
    /// The last packet with each book, which is what its image says.
    last_seq: [u64; 3],
}

const SIDES: [&str; 2] = ["0", "1"];

impl Exchange for Asts {
    fn trade(&mut self, seq: u64, random: &mut Random) -> Vec<Row> {
        (0..1 + random.below(3))
            .map(|_| {
                // The last book is empty most of the time.
                let book = [0, 0, 0, 1, 1, 1, 2][random.below(7) as usize];
                let id = random.below(if book == 2 { 2 } else { 40 }) as usize;
                // Some numbers are used for changes that are not in this channel.
                self.rpt_seq[book] += 1 + i64::from(random.below(5) == 0);
                self.last_seq[book] = seq;
                let new = (
                    random.below(2) as usize,
                    100 + random.below(9) as i64,
                    1 + random.below(9) as i64,
                );
                let orders = &mut self.orders[book];
                let (action, state) = match orders.remove(&id) {
                    None => (0, new),
                    Some((side, px, _)) if random.below(2) == 0 => (1, (side, px, new.2)),
                    Some(old) => (2, old),
                };
                if action != 2 {
                    orders.insert(id, state);
                }
                let (side, px, qty) = state;
                order(
                    self.rpt_seq[book],
                    SYMBOLS[book],
                    (action, SIDES[side], IDS[id], px, qty),
                )
            })
            .collect()
    }

    fn image(&self, book: usize, _last_seq: u64) -> Vec<Vec<(&'static str, Value)>> {
        let last_seq = self.last_seq[book];
        let orders: Vec<_> = self.orders[book]
            .iter()
            .map(|(id, &(side, px, qty))| (SIDES[side], IDS[*id], px, qty))
            .collect();
        let parts = orders.chunks(4);
        let count = parts.len();
        parts
            .enumerate()
            .map(|(i, part)| {
                let marks = (i == 0, i + 1 == count);
                asts_image(SYMBOLS[book], last_seq, self.rpt_seq[book], marks, part)
            })
            .collect()
    }

    fn truth(&self, book: usize) -> [Side; 2] {
        [0, 1].map(|side| {
            let mut levels = BTreeMap::new();
            for (_, px, qty) in self.orders[book].values().filter(|o| o.0 == side) {
                let level: &mut (i64, u32) = levels.entry(*px).or_default();
                *level = (level.0 + qty, level.1 + 1);
            }
            let mut levels: Side = levels.iter().map(|(px, l)| (*px, l.0, l.1)).collect();
            if side == 0 {
                levels.reverse();
            }
            levels
        })
    }
}

const DEPTH: usize = 5;

/// Full books behind the 5 levels of the channel.
#[derive(Default)]
struct Spectra {
    books: [[BTreeMap<i64, i64>; 2]; 3],
    rpt_seq: [u64; 3],
}

impl Spectra {
    /// Best first.
    fn all(&self, book: usize, side: usize) -> Vec<(i64, i64)> {
        let mut levels: Vec<_> = self.books[book][side]
            .iter()
            .map(|(p, q)| (*p, *q))
            .collect();
        if side == 0 {
            levels.reverse();
        }
        levels
    }
}

impl Exchange for Spectra {
    fn trade(&mut self, _seq: u64, random: &mut Random) -> Vec<Row> {
        let mut entries = Vec::new();
        for _ in 0..1 + random.below(3) {
            let book = [0, 0, 0, 1, 1, 1, 2][random.below(7) as usize];
            let side = random.below(2) as usize;
            let px = 100 + random.below(if book == 2 { 2 } else { 12 }) as i64;
            let qty = 1 + random.below(9) as i64;
            let before = self.all(book, side);
            let action = match self.books[book][side].remove(&px) {
                None => 0,
                Some(_) if random.below(2) == 0 => 1,
                Some(_) => 2,
            };
            if action != 2 {
                self.books[book][side].insert(px, qty);
            }
            let after = self.all(book, side);
            let list = if action == 2 { &before } else { &after };
            let at = list.iter().position(|l| l.0 == px).unwrap();
            if at >= DEPTH {
                continue;
            }
            let mut push = |action, at: usize, (px, qty)| {
                self.rpt_seq[book] += 1;
                let what = (action, SIDES[side], at as u64 + 1, px, qty);
                entries.push(level(self.rpt_seq[book], book as u64 + 1, what));
            };
            push(action, at, (px, qty));
            if let (2, Some(next)) = (action, after.get(DEPTH - 1)) {
                push(0, DEPTH - 1, *next);
            }
        }
        entries
    }

    fn image(&self, book: usize, last_seq: u64) -> Vec<Vec<(&'static str, Value)>> {
        let mut levels = Vec::new();
        for (side, name) in (0..).zip(SIDES) {
            let side = self.all(book, side).into_iter().take(DEPTH);
            levels.extend((1..).zip(side).map(|(i, (px, qty))| (name, i, px, qty)));
        }
        let parts = levels.chunks(3);
        let count = parts.len();
        parts
            .enumerate()
            .map(|(i, part)| {
                let last = (count > 1).then_some(u64::from(i + 1 == count));
                spectra_image(book as u64 + 1, last_seq, self.rpt_seq[book], last, part)
            })
            .collect()
    }

    fn truth(&self, book: usize) -> [Side; 2] {
        [0, 1].map(|side| {
            let levels = self.all(book, side).into_iter().take(DEPTH);
            levels.map(|(px, qty)| (px * 100, qty, 1)).collect()
        })
    }
}

/// Send random packets, lose some on each line and compare the books with the true ones
/// whenever the adapter says that they are correct.
fn survives_random_losses(
    mut a: Adapter,
    mut exchange: impl Exchange,
    paths: [&str; 3],
    seed: u64,
) {
    let mut random = Random(seed);
    let (increments, snapshot) = if a.is_asts() {
        (ORDER_LOG, ORDER_SNAPSHOT)
    } else {
        (31, 32)
    };
    let entries_name = if a.is_asts() {
        "GroupMDEntries"
    } else {
        "MDEntries"
    };
    let is_correct = |a: &Adapter| !a.mapper.needs_snapshot();
    let mut pending: std::collections::VecDeque<(u32, Vec<(&'static str, Value)>)> =
        Default::default();
    let (mut snap_seq, mut next_book) = (1, 0);
    let (mut checks, mut resyncs) = (0, 0);
    let mut was_correct = false;
    // Before the adapter starts.
    for seq in 950..1_000 {
        exchange.trade(seq, &mut random);
    }
    for i in 0..4_000u32 {
        let (seq, ms) = (1_000 + i, u64::from(i) * 2);
        let entries = exchange.trade(seq.into(), &mut random);
        let packet = [(entries_name, Rows(entries))];
        // Each line loses packets, and the second one is late.
        let arrives = [INC_A, INC_B].map(|line| (line, random.below(100) >= 8));
        let body = a.encode(seq, sending_time(a.is_asts(), ms), increments, &packet);
        for (line, _) in arrives.iter().filter(|(_, arrives)| *arrives) {
            a.arrive(*line, seq, &body);
        }
        let is_lost = !arrives[0].1 && !arrives[1].1;

        // Now and then a message of the snapshot channel, so that images are old when they come.
        if pending.is_empty() && next_book == paths.len() {
            next_book = 0;
            if a.is_asts() {
                snap_seq = 1;
            } else {
                pending.push_back((RESET, new_seq(1).into()));
            }
        } else if pending.is_empty() {
            let messages = exchange.image(next_book, seq.into());
            pending.extend(messages.into_iter().map(|m| (snapshot, m)));
            next_book += 1;
        }
        let next = if random.below(3) > 0 {
            pending.pop_front()
        } else {
            None
        };
        if let Some((template, message)) = next {
            let body = a.encode(snap_seq, sending_time(a.is_asts(), ms), template, &message);
            for line in [SNAP_A, SNAP_B] {
                if random.below(100) >= 8 && a.mapper.needs_snapshot() {
                    a.arrive(line, snap_seq, &body);
                }
            }
            snap_seq = if template == RESET { 1 } else { snap_seq + 1 };
        }
        a.wait_for_other_line();
        if is_correct(&a) && was_correct != is_correct(&a) {
            a.channels.leave_snapshot(&mut a.mapper);
            resyncs += 1;
        }
        was_correct = is_correct(&a);
        // The adapter cannot know of a loss before the next packet.
        if was_correct && !is_lost {
            checks += 1;
            for (book, path) in paths.iter().enumerate() {
                assert_eq!(
                    a.book_or_empty(path),
                    exchange.truth(book),
                    "seed {seed}, packet {seq}, {path}"
                );
            }
        }
    }
    assert!(
        checks > 500 && resyncs > 5,
        "seed {seed}: {checks} checks, {resyncs} resyncs"
    );
}

/// One test for each seed, because they can run at the same time.
macro_rules! random_losses {
    ($($seed:literal: $asts:ident, $spectra:ident;)*) => {$(
        #[test]
        fn $asts() {
            let paths = [SBER, GAZP, "MOEX.TQBR.LKOH"];
            survives_random_losses(asts(stringify!($asts)), Asts::default(), paths, $seed);
        }

        #[test]
        fn $spectra() {
            let a = spectra(stringify!($spectra), DEPTH);
            let paths = [SI, RI, "MOEX.RFUD.BRF7"];
            survives_random_losses(a, Spectra::default(), paths, $seed);
        }
    )*};
}

random_losses! {
    1: asts_random_losses_1, spectra_random_losses_1;
    2: asts_random_losses_2, spectra_random_losses_2;
    3: asts_random_losses_3, spectra_random_losses_3;
    4: asts_random_losses_4, spectra_random_losses_4;
}

// ---------------------------------------------------------------- times and config

#[test]
fn sending_time_is_converted_to_nanoseconds_since_1970() {
    // 2026-12-23 10:15:00 UTC is 1_798_020_900 seconds after 1970.
    let whole = 1_798_020_900_000_000_000;
    assert_eq!(
        sending_time_ns(20_261_223_101_500_123),
        Some(whole + 123_000_000)
    );
    assert_eq!(
        sending_time_ns(261_223_101_500_123_456),
        Some(whole + 123_456_000)
    );
    assert_eq!(
        sending_time_ns(20_240_229_000_000_000),
        Some(1_709_164_800_000_000_000)
    );
    for bad in [
        0,
        1_234,
        20_260_229_000_000_000,
        20_261_323_101_500_123,
        20_261_200_101_500_123,
        20_261_223_241_500_123,
        20_261_223_106_000_123,
        u64::MAX,
    ] {
        assert_eq!(sending_time_ns(bad), None, "{bad}");
    }

    let mut a = asts_synced("time");
    let trades = Rows(vec![trade("1", "B", D(27_700, -2))]);
    a.at(TRADES, 1_500, 5, TRADE_LIST, &[("GroupMDEntries", trades)]);
    let ten = 1_798_020_000_000_000_000;
    assert_eq!(a.value(SBER, KEY_TIME), Some(ten + 1_500_000_000));
}

#[test]
fn the_header_is_read_without_decoding_the_message() {
    let a = spectra("header", 3);
    let time = sending_time(false, 0);
    let head = Header::read(&a.encode(300_000, time, RESET, &new_seq(77)));
    assert_eq!(
        head,
        Header {
            template: Some(RESET),
            sent_ns: sending_time_ns(time),
            new_seq: Some(77),
        }
    );
    let message = a.encode(5, time, 31, &[("MDEntries", Rows(vec![]))]);
    let head = Header::read(&without_template_id(&message));
    assert_eq!((head.template, head.new_seq), (None, None));
    assert_eq!(head.sent_ns, sending_time_ns(time));
    assert_eq!(Header::read(&[]), Header::default());
}

#[test]
fn a_wrong_recovery_config_is_refused() {
    let with = |change: fn(&mut Vec<FeedEndpoint>)| {
        let mut feeds = feeds();
        change(&mut feeds);
        Channels::new(&feeds).is_ok()
    };
    assert!(with(|_| {}));
    assert!(!with(|f| f[SNAP_A].snapshot_of = Some("OTHER".into())));
    assert!(!with(|f| f[TRADES].snapshot_of = Some("DEFS".into())));
    assert!(!with(|f| f[INC_A].replay = true));
}
