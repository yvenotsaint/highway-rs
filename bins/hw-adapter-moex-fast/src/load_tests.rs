//! How fast the adapter is with made-up packets, on this computer. The tests are left out of a
//! normal run, because the numbers mean something only in a release build:
//!
//! ```bash
//! cargo test --release -p hw-adapter-moex-fast load -- --ignored --nocapture --test-threads 1
//! ```
//!
//! The time contains the store of `hw-core`, which has a core of its own in production.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::channel::GAP_WAIT_NS;
use crate::mapper::Mapper;
use crate::recovery::MAX_QUEUED;
use crate::recovery_tests::sending_time;
use crate::spectra::SpectraFastMapper;
use crate::test_support::{
    asts_definition, feed, row, spectra_definition, Adapter, Encoder, Row, Rows, Value, ASTS, D,
    DEFINITION, I, ORDER_LOG, ORDER_SNAPSHOT, S, SPECTRA, U,
};
use hw_types::SourceId;

const INC_A: usize = 0;
const INC_B: usize = 1;
const SNAP: usize = 2;
const DEFS: usize = 3;

const INSTRUMENTS: usize = 50;
const PACKETS: usize = 50_000;
/// The speed is that of the median block, so that other programs on the computer disturb less.
const BLOCK: usize = 100;
const ENTRIES_PER_PACKET: usize = 4;
/// Packets that one line is behind the other.
const LAG: usize = 20;
/// `maxKbps` of the increments of `FO-BOOK-20` in the configuration that MOEX publishes.
const SPECTRA_MAX_KBPS: f64 = 20_480.0;

fn adapter(name: &str, xml: &str, mapper: impl Fn(hw_ring::ShmSpscProducer) -> Mapper) -> Adapter {
    let mut feeds = ["INC_A", "INC_B", "SNAP", "DEFS"].map(feed);
    feeds[SNAP].snapshot_of = Some("INC".into());
    feeds[DEFS].replay = true;
    Adapter::new(name, xml, &feeds, mapper)
}

fn text(text: String) -> &'static str {
    Box::leak(text.into_boxed_str())
}

fn symbols() -> Vec<&'static str> {
    let names = (0..INSTRUMENTS).map(|i| text(format!("TEST{i}")));
    names.collect()
}

/// A small generator, so that every run has the same packets.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    /// The first instruments change far more often than the last ones.
    fn instrument(&mut self) -> usize {
        self.below(INSTRUMENTS).min(self.below(INSTRUMENTS))
    }
}

fn message(
    a: &Adapter,
    seq: usize,
    ms: u64,
    template: u32,
    values: &[(&'static str, Value)],
) -> Vec<u8> {
    let mut values = row(values);
    values.0.push(("MsgSeqNum", U(seq as u64)));
    values
        .0
        .push(("SendingTime", U(sending_time(a.is_asts(), ms))));
    Encoder::message(a.templates.get(template).unwrap(), &values)
}

/// Prices with sizes and numbers of orders, for each instrument and side.
type Truth = Vec<[BTreeMap<i64, (i64, u32)>; 2]>;

fn best(truth: &Truth, instrument: usize) -> [Vec<(i64, i64, u32)>; 2] {
    let level = |(&px, &(qty, orders)): (&i64, &(i64, u32))| (px, qty, orders);
    let [bids, offers] = &truth[instrument];
    [
        bids.iter().rev().take(20).map(level).collect(),
        offers.iter().take(20).map(level).collect(),
    ]
}

/// An order book with up to about 2,000 orders in each instrument.
fn order_log(a: &Adapter, symbols: &[&'static str]) -> (Vec<Vec<u8>>, Truth) {
    let mut random = Random(0x9E37_79B9);
    let mut truth: Truth = vec![Default::default(); INSTRUMENTS];
    let mut orders: Vec<Vec<(&'static str, usize, i64, i64)>> = vec![Vec::new(); INSTRUMENTS];
    let mut rpt_seq = vec![0; INSTRUMENTS];
    let mut next_id = 1_000_000_000u64;
    let mut entry = || {
        let at = random.instrument();
        rpt_seq[at] += 1;
        let is_new = orders[at].len() < 20 || (orders[at].len() < 2_000 && random.below(100) < 51);
        let (action, (id, side, px, qty)) = if is_new {
            next_id += 1;
            let side = random.below(2);
            let away = 1 + (random.below(300) * random.below(300) / 300) as i64;
            let px = if side == 0 {
                20_000 - away
            } else {
                20_000 + away
            };
            let order = (
                text(next_id.to_string()),
                side,
                px,
                1 + random.below(500) as i64,
            );
            orders[at].push(order);
            (0, order)
        } else {
            let which = random.below(orders[at].len());
            (2, orders[at].swap_remove(which))
        };
        let level = truth[at][side].entry(px).or_default();
        if action == 0 {
            *level = (level.0 + qty, level.1 + 1);
        } else {
            *level = (level.0 - qty, level.1 - 1);
            if level.1 == 0 {
                truth[at][side].remove(&px);
            }
        }
        row(&[
            ("MDUpdateAction", U(action)),
            ("MDEntryType", S(["0", "1"][side])),
            ("MDEntryID", S(id)),
            ("Symbol", S(symbols[at])),
            ("RptSeq", I(rpt_seq[at])),
            ("MDEntryPx", D(px, -2)),
            ("MDEntrySize", D(qty, 0)),
            ("OrderStatus", S("O")),
            ("TradingSessionID", S("TQBR")),
        ])
    };
    let packets = (2..PACKETS + 2).map(|seq| {
        let entries: Vec<Row> = (0..ENTRIES_PER_PACKET).map(|_| entry()).collect();
        let entries = [("GroupMDEntries", Rows(entries))];
        message(a, seq, seq as u64 / 20, ORDER_LOG, &entries)
    });
    (packets.collect(), truth)
}

/// `FO-BOOK-20`, whose entries say the level that they change.
fn levels(a: &Adapter) -> (Vec<Vec<u8>>, Truth) {
    let mut random = Random(0x9E37_79B9);
    let mut truth: Truth = vec![Default::default(); INSTRUMENTS];
    let mut rpt_seq = vec![0; INSTRUMENTS];
    let mut entry = || {
        let (at, side) = (random.instrument(), random.below(2));
        rpt_seq[at] += 1;
        let away = 1 + random.below(40) as i64;
        let px = if side == 0 {
            20_000 - away
        } else {
            20_000 + away
        };
        let qty = 1 + random.below(500) as i64;
        let book = &mut truth[at][side];
        let level_of = |book: &BTreeMap<i64, (i64, u32)>| {
            let better = |other: &&i64| {
                if side == 0 {
                    **other > px
                } else {
                    **other < px
                }
            };
            book.keys().filter(better).count() as u64 + 1
        };
        let level = level_of(book);
        // Never more than 20 levels, so none falls off the end.
        let action = match book.contains_key(&px) {
            true if random.below(2) == 0 => 1,
            true => 2,
            false if book.len() < 20 => 0,
            false => {
                // Change the best one instead.
                let best = if side == 0 {
                    book.keys().next_back()
                } else {
                    book.keys().next()
                };
                let best = *best.unwrap();
                book.insert(best, (qty, 1));
                return book_entry((at, side), rpt_seq[at], (1, 1), (best, qty));
            }
        };
        if action == 2 {
            book.remove(&px);
        } else {
            book.insert(px, (qty, 1));
        }
        book_entry((at, side), rpt_seq[at], (action, level), (px, qty))
    };
    let packets = (2..PACKETS + 2).map(|seq| {
        let entries: Vec<Row> = (0..ENTRIES_PER_PACKET).map(|_| entry()).collect();
        message(a, seq, seq as u64 / 20, 31, &[("MDEntries", Rows(entries))])
    });
    (packets.collect(), truth)
}

fn book_entry(
    (at, side): (usize, usize),
    rpt_seq: u64,
    (action, level): (u64, u64),
    (px, qty): (i64, i64),
) -> Row {
    row(&[
        ("MDUpdateAction", U(action)),
        ("MDEntryType", S(["0", "1"][side])),
        ("SecurityID", U(at as u64 + 1)),
        ("RptSeq", U(rpt_seq)),
        ("MDPriceLevel", U(level)),
        ("MDEntryPx", D(px, -2)),
        ("MDEntrySize", I(qty)),
        ("MDEntryTime", U(100_000_000_000_000)),
        ("NumberOfOrders", I(1)),
    ])
}

/// Send the packets on both lines. Each line loses 1 packet in 100, never the same one, and the
/// second line is [`LAG`] packets behind. Returns the median time of a [`BLOCK`].
fn send_on_both_lines(a: &mut Adapter, packets: &[Vec<u8>]) -> Duration {
    let arrives = |line: usize, at: usize| at % 100 != line * 50;
    // The packets come faster than in production, but the clock of the adapter does not know.
    let mut blocks = Vec::new();
    let mut started = Instant::now();
    for at in 0..packets.len() + LAG {
        if at % BLOCK == 0 && at > 0 {
            blocks.push(started.elapsed());
            started = Instant::now();
        }
        for (line, at) in [(INC_A, Some(at)), (INC_B, at.checked_sub(LAG))] {
            let packet = at.and_then(|at| Some((at, packets.get(at)?)));
            if let Some((at, body)) = packet.filter(|(at, _)| arrives(line, *at)) {
                a.arrive(line, at as u32 + 2, body);
            }
        }
        a.now_ns += GAP_WAIT_NS / (LAG as u64 + 5);
        a.channels.release(a.now_ns, &mut a.decoder, &mut a.mapper);
    }
    blocks.sort();
    blocks[blocks.len() / 2]
}

fn report(name: &str, packets: &[Vec<u8>], block: Duration) -> f64 {
    let bytes: usize = packets.iter().map(|p| p.len() + 4).sum();
    let packet_bytes = bytes as f64 / packets.len() as f64;
    let per_sec = BLOCK as f64 / block.as_secs_f64();
    let kbps = packet_bytes * per_sec * 8.0 / 1_000.0;
    println!(
        "{name}: {per_sec:.0} packets/s and {:.0} entries/s with both lines, {kbps:.0} kbit/s of \
         one line, {:.1} bytes for each entry",
        per_sec * ENTRIES_PER_PACKET as f64,
        packet_bytes / ENTRIES_PER_PACKET as f64,
    );
    kbps
}

/// Every book is known to be empty, so the increments are applied from the first one on.
fn start_with_empty_books(a: &mut Adapter) {
    let empty = row(&[("MDUpdateAction", U(0)), ("MDEntryType", S("J"))]);
    let (template, name) = if a.is_asts() {
        (ORDER_LOG, "GroupMDEntries")
    } else {
        (31, "MDEntries")
    };
    let mut entry = empty;
    if !a.is_asts() {
        entry
            .0
            .extend([("RptSeq", U(0)), ("MDEntryTime", U(100_000_000_000_000))]);
    }
    let body = message(a, 1, 0, template, &[(name, Rows(vec![entry]))]);
    a.arrive(INC_A, 1, &body);
    assert!(!a.mapper.needs_snapshot());
}

#[test]
#[ignore = "a load test, for a release build"]
fn load_asts_order_log() {
    let mut a = adapter("load-asts", &ASTS, |ring| {
        let source = SourceId::FastAstsFond;
        Mapper::Asts(AstsFastMapper::new(source, AstsBookMode::Olr, ring))
    });
    let symbols = symbols();
    for (seq, symbol) in (1..).zip(&symbols) {
        let definition = asts_definition(symbol, D(1, -2), &["TQBR"]);
        a.send_on(DEFS, seq, DEFINITION, &definition);
    }
    start_with_empty_books(&mut a);
    let (packets, truth) = order_log(&a, &symbols);
    let time = send_on_both_lines(&mut a, &packets);
    report("ASTS order log", &packets, time);
    assert_eq!(a.gaps, 1, "only the one of the start");
    assert!(!a.mapper.needs_snapshot());
    for (at, symbol) in symbols.iter().enumerate() {
        let path = format!("MOEX.TQBR.{symbol}");
        assert_eq!(a.book(&path), best(&truth, at), "{symbol}");
    }
}

#[test]
#[ignore = "a load test, for a release build"]
fn load_spectra_books() {
    let mut a = adapter("load-spectra", &SPECTRA, |ring| {
        Mapper::Spectra(SpectraFastMapper::new(ring))
    });
    let symbols = symbols();
    for (seq, symbol) in (1..).zip(&symbols) {
        let definition = spectra_definition(seq.into(), symbol, "FXXXXX");
        a.send_on(DEFS, seq, 47, &definition);
    }
    start_with_empty_books(&mut a);
    let (packets, truth) = levels(&a);
    let time = send_on_both_lines(&mut a, &packets);
    let kbps = report("SPECTRA books", &packets, time);
    println!(
        "SPECTRA books: {:.1} times the highest rate of the channel",
        kbps / SPECTRA_MAX_KBPS
    );
    assert!(kbps > SPECTRA_MAX_KBPS);
    assert_eq!(a.gaps, 1, "only the one of the start");
    assert!(!a.mapper.needs_snapshot());
    for (at, symbol) in symbols.iter().enumerate() {
        let path = format!("MOEX.RFUD.{symbol}");
        assert_eq!(a.book(&path), best(&truth, at), "{symbol}");
    }
}

/// Nothing is read from the sockets while an image and the increments after it are applied.
#[test]
#[ignore = "a load test, for a release build"]
fn load_full_queue_of_one_book() {
    let mut a = adapter("load-queue", &ASTS, |ring| {
        let source = SourceId::FastAstsFond;
        Mapper::Asts(AstsFastMapper::new(source, AstsBookMode::Olr, ring))
    });
    let definition = asts_definition("TEST0", D(1, -2), &["TQBR"]);
    a.send_on(DEFS, 1, DEFINITION, &definition);
    const PER_PACKET: usize = 16;
    let count = MAX_QUEUED / PER_PACKET;
    let mut queueing = Duration::ZERO;
    for at in 0..count {
        let entries = (0..PER_PACKET).map(|i| {
            // Each order is deleted 1,000 entries later.
            let number = at * PER_PACKET + i;
            let is_delete = number % 2 == 1 && number > 1_000;
            let (action, id) = if is_delete {
                (2, number - 1_001)
            } else {
                (0, number)
            };
            row(&[
                ("MDUpdateAction", U(action)),
                ("MDEntryType", S("0")),
                ("MDEntryID", S(text((1_000_000_000 + id).to_string()))),
                ("Symbol", S("TEST0")),
                ("RptSeq", I(number as i64 + 2)),
                ("MDEntryPx", D(20_000 - (id % 500) as i64, -2)),
                ("MDEntrySize", D(5, 0)),
                ("OrderStatus", S("O")),
                ("TradingSessionID", S("TQBR")),
            ])
        });
        let entries = [("GroupMDEntries", Rows(entries.collect()))];
        let body = message(&a, at + 2, at as u64 / 20, ORDER_LOG, &entries);
        let started = Instant::now();
        a.arrive(INC_A, at as u32 + 2, &body);
        queueing += started.elapsed();
    }
    let image = [
        ("LastMsgSeqNumProcessed", U(1)),
        ("RptSeq", I(1)),
        ("LastFragment", U(1)),
        ("RouteFirst", U(1)),
        ("TradingSessionID", S("TQBR")),
        ("Symbol", S("TEST0")),
        ("GroupMDEntries", Rows(vec![])),
    ];
    let body = message(&a, 1, 60_000, ORDER_SNAPSHOT, &image);
    let started = Instant::now();
    a.arrive(SNAP, 1, &body);
    println!(
        "Queue: {MAX_QUEUED} increments of one book kept in {queueing:.0?}, applied after the \
         image in {:.0?}",
        started.elapsed()
    );
    assert_eq!(a.book("MOEX.TQBR.TEST0")[0].len(), 20);
}
