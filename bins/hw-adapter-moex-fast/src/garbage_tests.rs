//! Whatever arrives, the adapter must go on. These tests run with overflow checks.

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::mapper::Mapper;
use crate::spectra::SpectraFastMapper;
use crate::test_support::{
    asts_definition, feed, row, spectra_definition, trade, Adapter, Row, Rows, Value, ASTS, D,
    DEFINITION, I, ORDER_LOG, ORDER_SNAPSHOT, S, SPECTRA, TRADE_LIST, U,
};
use hw_types::SourceId;

/// Repeats the same numbers in every run.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit as u64) as usize
    }

    fn of<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }

    /// Numbers at the ends of their range, and ordinary ones.
    fn number(&mut self) -> i64 {
        let small = (self.next() % 2_000) as i64;
        self.of(&[
            i64::MIN,
            i64::MIN + 1,
            -1,
            0,
            1,
            i64::MAX - 1,
            i64::MAX,
            small,
        ])
    }

    fn decimal(&mut self) -> Value {
        let exponent = self.of(&[-128, -127, -63, -5, -2, 0, 1, 12, 63, 126]);
        D(self.number(), exponent)
    }
}

/// Send valid messages, valid ones with some bytes changed, and bytes without any sense.
fn survives(adapter: &mut Adapter, seed: u64, message: impl Fn(&mut Random) -> (u32, Row)) {
    let mut random = Random(seed);
    let mut seq = 1u32;
    for _ in 0..12_000 {
        let feed = random.below(4);
        let (template, values) = message(&mut random);
        let sent = random.of(&[0, 20_261_223_101_500_123, 261_223_101_500_123_456, u64::MAX]);
        let mut body = adapter.encode(seq, sent, template, &values.0);
        match random.below(4) {
            0 => {
                for _ in 0..=random.below(3) {
                    let at = random.below(body.len());
                    body[at] = random.next() as u8;
                }
            }
            1 => body.truncate(random.below(body.len())),
            2 if random.below(8) == 0 => {
                body = (0..random.below(80)).map(|_| random.next() as u8).collect();
            }
            _ => {}
        }
        seq = match random.below(40) {
            0 => 1,
            1 => u32::MAX,
            2 => random.next() as u32,
            _ => seq.wrapping_add(random.of(&[1, 1, 1, 1, 0, 2])),
        };
        adapter.arrive_unread(feed, seq, &body);
        if random.below(3) == 0 {
            adapter.release_unread();
        }
        adapter.drain();
        if !adapter.mapper.ring().in_sync() {
            let _ = adapter.mapper.resend();
            adapter.drain();
        }
    }
}

fn feeds() -> Vec<crate::channels::FeedEndpoint> {
    let mut feeds = ["INC", "SNAP", "DEFS", "OTHER"].map(feed);
    feeds[1].snapshot_of = Some("INC".into());
    feeds[2].replay = true;
    feeds.into()
}

#[test]
fn asts_survives_any_input() {
    for (seed, mode) in [(1, AstsBookMode::Olr), (2, AstsBookMode::Obr)] {
        let mut adapter = Adapter::new(&format!("garbage-{seed}"), &ASTS, &feeds(), |ring| {
            Mapper::Asts(AstsFastMapper::new(SourceId::FastAstsFond, mode, ring))
        });
        survives(&mut adapter, seed, |random| {
            let symbol = random.of(&["SBER", "GAZP", "LKOH", "VTBR"]);
            let entry = |random: &mut Random| {
                let mut fields = vec![
                    (
                        "MDUpdateAction",
                        U(random.of(&[0, 0, 0, 1, 2, 3, 255, 256])),
                    ),
                    (
                        "MDEntryType",
                        S(random.of(&["0", "1", "0", "1", "J", "z", "Q"])),
                    ),
                    ("MDEntryID", S(random.of(&["1", "2", "3", "4", "x"]))),
                    (
                        "RptSeq",
                        I(random.of(&[-1, 0, 1, 2, 3, i64::from(i32::MAX) - 1])),
                    ),
                    ("MDEntrySize", random.decimal()),
                    ("MDEntryPx", random.decimal()),
                ];
                if random.below(10) > 0 {
                    fields.extend([("Symbol", S(symbol)), ("TradingSessionID", S("TQBR"))]);
                }
                Row(fields)
            };
            match random.below(6) {
                0 => {
                    let step = random.decimal();
                    (
                        DEFINITION,
                        Row(asts_definition(symbol, step, &["TQBR", "SMAL"])),
                    )
                }
                1 => {
                    let trade = trade("9001", "B", random.decimal());
                    (TRADE_LIST, row(&[("GroupMDEntries", Rows(vec![trade]))]))
                }
                2 => {
                    let mut entries = [entry(random), entry(random)];
                    for entry in &mut entries {
                        let not_here = ["MDUpdateAction", "RptSeq", "Symbol", "TradingSessionID"];
                        entry.0.retain(|(name, _)| !not_here.contains(name));
                    }
                    let values = row(&[
                        (
                            "LastMsgSeqNumProcessed",
                            U(random.of(&[0, 5, 4_294_967_294])),
                        ),
                        ("RptSeq", I(random.of(&[-1, 0, 2, i64::from(i32::MAX)]))),
                        ("LastFragment", U(random.of(&[0, 1]))),
                        ("RouteFirst", U(random.of(&[0, 1]))),
                        ("TradingSessionID", S("TQBR")),
                        ("Symbol", S(symbol)),
                        ("GroupMDEntries", Rows(entries.into())),
                    ]);
                    (ORDER_SNAPSHOT, values)
                }
                _ => {
                    let entries = (0..random.below(5)).map(|_| entry(random)).collect();
                    (ORDER_LOG, row(&[("GroupMDEntries", Rows(entries))]))
                }
            }
        });
    }
}

#[test]
fn spectra_survives_any_input() {
    let mut adapter = Adapter::new("garbage-spectra", &SPECTRA, &feeds(), |ring| {
        Mapper::Spectra(SpectraFastMapper::new(ring))
    });
    survives(&mut adapter, 3, |random| {
        let id = random.of(&[0, 1, 2, 3, u64::MAX - 1]);
        let entry = |random: &mut Random| {
            row(&[
                (
                    "MDUpdateAction",
                    U(random.of(&[0, 0, 0, 1, 2, 3, 255, 256])),
                ),
                (
                    "MDEntryType",
                    S(random.of(&["0", "1", "0", "1", "J", "2", "3", "4", "C"])),
                ),
                ("SecurityID", U(id)),
                ("Symbol", S("IMOEX")),
                ("RptSeq", U(random.of(&[0, 1, 2, 3, 4, 4_294_967_295]))),
                ("MarketDepth", U(random.of(&[0, 1, 20, 4_294_967_294]))),
                ("MDPriceLevel", U(random.of(&[0, 1, 2, 3, 4_294_967_294]))),
                ("MDEntryPx", random.decimal()),
                ("MDEntrySize", I(random.number().min(i64::MAX - 1))),
                ("MDEntryTime", U(1)),
                ("NumberOfOrders", I(random.of(&[-1, 0, 1, 2]))),
            ])
        };
        match random.below(6) {
            0 => {
                let mut definition = spectra_definition(id, "SiH7", "FXXXXX");
                definition.retain(|(name, _)| *name != "MinPriceIncrement");
                definition.push(("MinPriceIncrement", random.decimal()));
                definition.push(("StrikePrice", random.decimal()));
                (47, Row(definition))
            }
            1 => (
                7,
                row(&[("NewSeqNo", U(random.of(&[0, 1, 5, 4_294_967_295])))]),
            ),
            2 => {
                let mut entries = [entry(random), entry(random)];
                for entry in &mut entries {
                    let not_here = ["MDUpdateAction", "RptSeq", "Symbol", "SecurityID"];
                    entry.0.retain(|(name, _)| !not_here.contains(name));
                }
                let values = row(&[
                    ("LastFragment", U(random.of(&[0, 1]))),
                    ("RptSeq", U(random.of(&[0, 1, 2, 4_294_967_295]))),
                    ("TotNumReports", U(1)),
                    (
                        "LastMsgSeqNumProcessed",
                        U(random.of(&[0, 5, 4_294_967_295])),
                    ),
                    ("SecurityID", U(id)),
                    ("MDEntries", Rows(entries.into())),
                ]);
                (32, values)
            }
            _ => {
                let entries = (0..random.below(5)).map(|_| entry(random)).collect();
                (31, row(&[("MDEntries", Rows(entries))]))
            }
        }
    });
}
