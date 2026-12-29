//! The mappers alone, and what they send again when `hw-core` restarts.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_fast::{DecodedFastMsg, FastValue};
use hw_lvc::Lvc;
use hw_ring::{ShmSpscConsumer, ShmSpscProducer};
use hw_types::keys::{
    KEY_BID, KEY_DECIMALS, KEY_LAST, KEY_OFFER, KEY_OPENPOSITION, KEY_THEORPRICE,
};
use hw_types::{KeyId, RecordKind, SourceId, SourceStatus};

use crate::asts::{AstsBookMode, AstsFastMapper};
use crate::hub_link::HubLink;
use crate::mapper::Mapper;
use crate::recovery::Origin;
use crate::spectra::SpectraFastMapper;
use crate::test_support::{feed as test_feed, spectra_definition, Adapter, SPECTRA};

fn make_msg(pairs: Vec<(&str, FastValue)>) -> DecodedFastMsg {
    let mut fields = HashMap::with_hasher(RandomState::new());
    for (k, v) in pairs {
        fields.insert(k.to_string(), v);
    }
    DecodedFastMsg {
        template_id: 1,
        template_name: "test".into(),
        fields,
    }
}

#[test]
fn asts_fast_obr_and_olr_books_secdef_and_reliable_trades_sync_into_lvc() {
    let shm = std::env::temp_dir().join(format!("hw-fast-asts-{}.ring", std::process::id()));
    let mut consumer = ShmSpscConsumer::create(&shm, 64, SourceId::FastAstsFond as u16).unwrap();
    let prod = ShmSpscProducer::open(&shm).unwrap();
    let mut mapper = AstsFastMapper::new(SourceId::FastAstsFond, AstsBookMode::Obr, prod);

    // 1. IDF SecurityDefinition (dynamic board TQBR)
    let idf = make_msg(vec![
        ("MessageType", FastValue::Str("d".into())),
        ("Symbol", FastValue::Str("SBER".into())),
        ("TradingSessionID", FastValue::Str("TQBR".into())),
        ("PricePrecision", FastValue::UInt(2)),
        ("RoundLot", FastValue::Int(10)),
    ]);
    mapper.on_message(&idf, Origin::Direct);

    // 2. OBR Book Incremental (Bid 277.25 x 50, Offer 277.26 x 30) + Trade (277.25 x 5)
    let inc = make_msg(vec![
        ("MessageType", FastValue::Str("X".into())),
        ("Symbol", FastValue::Str("SBER".into())),
        ("TradingSessionID", FastValue::Str("TQBR".into())),
        ("RptSeq", FastValue::UInt(7)),
        (
            "MDEntries",
            FastValue::Sequence(vec![
                make_msg(vec![
                    ("MDEntryType", FastValue::Str("0".into())),
                    ("MDUpdateAction", FastValue::UInt(0)),
                    (
                        "MDEntryPx",
                        FastValue::Decimal {
                            mantissa: 27725,
                            exponent: -2,
                        },
                    ),
                    ("MDEntrySize", FastValue::Int(50)),
                    ("NumberOfOrders", FastValue::UInt(3)),
                ]),
                make_msg(vec![
                    ("MDEntryType", FastValue::Str("1".into())),
                    ("MDUpdateAction", FastValue::UInt(0)),
                    (
                        "MDEntryPx",
                        FastValue::Decimal {
                            mantissa: 27726,
                            exponent: -2,
                        },
                    ),
                    ("MDEntrySize", FastValue::Int(30)),
                    ("NumberOfOrders", FastValue::UInt(2)),
                ]),
                make_msg(vec![
                    ("MDEntryType", FastValue::Str("2".into())),
                    (
                        "MDEntryPx",
                        FastValue::Decimal {
                            mantissa: 27725,
                            exponent: -2,
                        },
                    ),
                    ("MDEntrySize", FastValue::Int(5)),
                    ("MDEntryID", FastValue::UInt(9001)),
                    ("OrderSide", FastValue::Str("1".into())),
                ]),
            ]),
        ),
    ]);
    mapper.on_message(&inc, Origin::Direct);

    let lvc = Lvc::with_book_depth(64, 20);
    let mut saw_path = false;
    let mut saw_trade = false;
    let mut saw_book = false;
    let mut seq = 1u64;
    while let Some(mut slot) = consumer.pop() {
        slot.hdr.seq = seq;
        seq += 1;
        match slot.kind() {
            RecordKind::PathReg => {
                assert_eq!(
                    slot.as_path_reg().unwrap().path_str(),
                    Some("MOEX.TQBR.SBER")
                );
                saw_path = true;
            }
            RecordKind::Trade => {
                let t = slot.as_trade().unwrap();
                assert_eq!(t.price, 27725);
                assert_eq!(t.qty, 5);
                assert_eq!(t.trade_id, 9001);
                saw_trade = true;
                lvc.apply(&slot);
            }
            RecordKind::BookDelta => {
                saw_book = true;
                lvc.apply(&slot);
            }
            _ => {
                lvc.apply(&slot);
            }
        }
    }
    assert!(saw_path && saw_trade && saw_book);

    // Verify LVC has BOTH full OrderBook AND synced L1 BBO + LAST in KvRecord!
    let book = lvc.read_book(1).unwrap();
    assert_eq!(book.best_bid().unwrap().price, 27725);
    assert_eq!(book.best_ask().unwrap().price, 27726);
    let kv = lvc.read(1).unwrap();
    assert_eq!(kv.get_slot(KEY_DECIMALS), Some(2));
    assert_eq!(kv.get_slot(KEY_BID), Some(27725));
    assert_eq!(kv.get_slot(KEY_OFFER), Some(27726));
    assert_eq!(kv.get_slot(KEY_LAST), Some(27725));

    let _ = std::fs::remove_file(&shm);
}

#[test]
fn spectra_fast_maps_options_secdef_books_trades_and_stats() {
    let shm = std::env::temp_dir().join(format!("hw-fast-spectra-{}.ring", std::process::id()));
    let mut consumer = ShmSpscConsumer::create(&shm, 64, SourceId::FastSpectraFut as u16).unwrap();
    let prod = ShmSpscProducer::open(&shm).unwrap();
    let mut mapper = SpectraFastMapper::new(prod);

    let opt_idf = make_msg(vec![
        ("MessageType", FastValue::Str("d".into())),
        ("SecurityID", FastValue::UInt(5001)),
        ("Symbol", FastValue::Str("Si93000BC7".into())),
        (
            "MinPriceIncrement",
            FastValue::Decimal {
                mantissa: 1,
                exponent: -2,
            },
        ),
        (
            "StrikePrice",
            FastValue::Decimal {
                mantissa: 9300000,
                exponent: -2,
            },
        ),
        ("PutOrCall", FastValue::Int(1)),
        (
            "TheorPrice",
            FastValue::Decimal {
                mantissa: 207125,
                exponent: -2,
            },
        ),
    ]);
    mapper.on_message(&opt_idf, Origin::Direct);

    let stats = make_msg(vec![
        ("MessageType", FastValue::Str("X".into())),
        ("SecurityID", FastValue::UInt(5001)),
        (
            "MDEntries",
            FastValue::Sequence(vec![make_msg(vec![
                ("MDEntryType", FastValue::Str("C".into())),
                ("MDEntrySize", FastValue::Int(420)),
            ])]),
        ),
    ]);
    mapper.on_message(&stats, Origin::Direct);

    let lvc = Lvc::with_book_depth(64, 20);
    let mut seq = 1u64;
    while let Some(mut slot) = consumer.pop() {
        slot.hdr.seq = seq;
        seq += 1;
        if slot.kind() == RecordKind::PathReg {
            assert_eq!(
                slot.as_path_reg().unwrap().path_str(),
                Some("MOEX.ROPT.SI93000BC7")
            );
        } else {
            lvc.apply(&slot);
        }
    }
    let kv = lvc.read(1).unwrap();
    assert_eq!(kv.get_slot(KEY_THEORPRICE), Some(207125));
    assert_eq!(kv.get_slot(KEY_OPENPOSITION), Some(420));

    let _ = std::fs::remove_file(&shm);
}

/// Stands in for `hw-core`: reads a ring and keeps what the records lead to.
struct Hub {
    ring: ShmSpscConsumer,
    lvc: std::sync::Arc<Lvc>,
    paths: Vec<(u32, String)>,
    statuses: Vec<u8>,
    trades: usize,
}

impl Hub {
    fn new(ring: ShmSpscConsumer) -> Self {
        Self {
            ring,
            lvc: Lvc::with_book_depth(64, 20),
            paths: Vec::new(),
            statuses: Vec::new(),
            trades: 0,
        }
    }

    /// Read up to `limit` records. Returns how many there were. Fails on data for an id that
    /// was not registered before, which `hw-core` would give to another instrument.
    fn read(&mut self, limit: usize) -> usize {
        for count in 0..limit {
            let Some(slot) = self.ring.pop() else {
                return count;
            };
            let inst = slot.hdr.inst;
            if let Some(reg) = slot.as_path_reg() {
                let path = (inst, reg.path_str().unwrap().to_string());
                if !self.paths.contains(&path) {
                    assert!(
                        self.paths.iter().all(|(id, _)| *id != inst),
                        "id {inst} used twice"
                    );
                    self.paths.push(path);
                }
            } else if let Some(status) = slot.as_status() {
                self.statuses.push(status.status);
            } else {
                let kind = slot.kind();
                assert!(
                    self.paths.iter().any(|(id, _)| *id == inst),
                    "{kind:?} for unknown id {inst}"
                );
                self.trades += usize::from(kind == RecordKind::Trade);
                self.lvc.apply(&slot);
            }
        }
        limit
    }
}

fn assert_same(got: &Hub, want: &Hub) {
    assert_eq!(got.paths, want.paths);
    for (inst, path) in &want.paths {
        assert_eq!(values(&got.lvc, *inst), values(&want.lvc, *inst), "{path}");
        assert_eq!(levels(&got.lvc, *inst), levels(&want.lvc, *inst), "{path}");
    }
}

/// All values of an instrument but those that `hw-core` takes from the record header.
fn values(lvc: &Lvc, inst: u32) -> Vec<(KeyId, i64)> {
    use hw_types::keys::{KEY_SEQ, KEY_UPDATETIME};
    let rec = lvc.read(inst).unwrap();
    (0..128)
        .filter(|key| ![KEY_SEQ, KEY_UPDATETIME].contains(key))
        .filter_map(|key| rec.get_slot(key).map(|v| (key, v)))
        .collect()
}

type Levels = Vec<hw_lvc::PriceLevel>;

fn levels(lvc: &Lvc, inst: u32) -> Option<(Levels, Levels)> {
    let book = lvc.read_book(inst)?;
    Some((book.bid_slice().to_vec(), book.ask_slice().to_vec()))
}

/// As `hw-core` does at every start: a new file, renamed over the path.
fn restart_hub(shm: &Path, capacity: usize, source: SourceId) -> ShmSpscConsumer {
    let new_path = shm.with_extension("ring.new");
    let ring = ShmSpscConsumer::create(&new_path, capacity, source as u16).unwrap();
    std::fs::rename(&new_path, shm).unwrap();
    ring
}

fn temp_ring(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("hw-fast-{name}-{}.ring", std::process::id()))
}

fn entry(kind: &str, action: u64, px: i64, qty: i64) -> DecodedFastMsg {
    make_msg(vec![
        ("MDEntryType", FastValue::Str(kind.into())),
        ("MDUpdateAction", FastValue::UInt(action)),
        (
            "MDEntryPx",
            FastValue::Decimal {
                mantissa: px,
                exponent: -2,
            },
        ),
        ("MDEntrySize", FastValue::Int(qty)),
        ("MDEntryID", FastValue::UInt(px as u64)),
    ])
}

fn market_data(
    id: Vec<(&str, FastValue)>,
    kind: &str,
    entries: Vec<DecodedFastMsg>,
) -> DecodedFastMsg {
    let mut fields = id;
    fields.push(("MessageType", FastValue::Str(kind.into())));
    fields.push(("SendingTime", FastValue::UInt(1_234)));
    fields.push(("RptSeq", FastValue::UInt(7)));
    fields.push(("MDEntries", FastValue::Sequence(entries)));
    make_msg(fields)
}

/// Feed `before`, restart the hub, then feed `after`. The new hub must have the same
/// instruments, values and books as one that never restarted, at both points.
fn assert_recovers(
    name: &str,
    source: SourceId,
    mapper: impl Fn(ShmSpscProducer) -> Mapper,
    before: &[DecodedFastMsg],
    after: &[DecodedFastMsg],
) {
    let shm = temp_ring(name);
    let reference_shm = temp_ring(&format!("{name}-ref"));
    let mut want = Hub::new(ShmSpscConsumer::create(&reference_shm, 1024, source as u16).unwrap());
    let mut reference = mapper(ShmSpscProducer::open(&reference_shm).unwrap());
    let mut old_hub = Hub::new(ShmSpscConsumer::create(&shm, 1024, source as u16).unwrap());
    let mut adapter = mapper(ShmSpscProducer::open(&shm).unwrap());
    let mut link = HubLink::new(&shm);

    for msg in before {
        reference.on_message(msg, Origin::Direct);
        adapter.on_message(msg, Origin::Direct);
    }
    link.check(&mut adapter);
    old_hub.read(1024);
    want.read(1024);
    assert!(old_hub.statuses.is_empty(), "no resend without a restart");

    let mut got = Hub::new(restart_hub(&shm, 1024, source));
    adapter.ring().heartbeat();
    link.check(&mut adapter);
    assert_eq!(got.ring.epoch(), 1);
    assert_eq!(got.ring.adapter_pid(), std::process::id());
    got.read(1024);
    assert_same(&got, &want);
    assert_eq!(got.trades, 0, "clients would count the trade twice");
    assert_eq!(
        got.statuses,
        [
            SourceStatus::ResyncBegin as u8,
            SourceStatus::ResyncEnd as u8
        ]
    );

    // Later increments continue on the same ids, and nothing is sent a second time.
    link.check(&mut adapter);
    assert_eq!(got.read(1), 0);
    for msg in after {
        reference.on_message(msg, Origin::Direct);
        adapter.on_message(msg, Origin::Direct);
        assert_eq!(got.read(1024), want.read(1024));
    }
    assert_same(&got, &want);

    let _ = std::fs::remove_file(&shm);
    let _ = std::fs::remove_file(&reference_shm);
}

fn sber() -> Vec<(&'static str, FastValue)> {
    vec![
        ("Symbol", FastValue::Str("SBER".into())),
        ("TradingSessionID", FastValue::Str("TQBR".into())),
    ]
}

fn sber_definition() -> DecodedFastMsg {
    let mut fields = sber();
    fields.push(("MessageType", FastValue::Str("d".into())));
    fields.push(("PricePrecision", FastValue::UInt(2)));
    fields.push(("RoundLot", FastValue::Int(10)));
    make_msg(fields)
}

#[test]
fn asts_sends_everything_again_when_hw_core_restarts() {
    for (name, mode) in [
        ("asts-obr", AstsBookMode::Obr),
        ("asts-olr", AstsBookMode::Olr),
    ] {
        // Five bids, so the book needs several records; one of them is deleted again.
        let bids = (0..5).map(|i| entry("0", 0, 27_720 + i, 10 + i)).collect();
        let before = [
            sber_definition(),
            market_data(sber(), "W", bids),
            market_data(
                sber(),
                "X",
                vec![
                    entry("0", 2, 27_722, 0),
                    entry("1", 0, 27_730, 30),
                    entry("2", 0, 27_725, 5),
                    entry("7", 0, 27_800, 0),
                ],
            ),
        ];
        let after = [market_data(sber(), "X", vec![entry("1", 0, 27_729, 3)])];
        let new = |ring| Mapper::Asts(AstsFastMapper::new(SourceId::FastAstsFond, mode, ring));
        assert_recovers(name, SourceId::FastAstsFond, new, &before, &after);
    }
}

#[test]
fn spectra_sends_everything_again_when_hw_core_restarts() {
    let option = || vec![("SecurityID", FastValue::UInt(5001))];
    let index = || vec![("Symbol", FastValue::Str("IMOEX".into()))];
    let mut definition = option();
    definition.extend([
        ("MessageType", FastValue::Str("d".into())),
        ("Symbol", FastValue::Str("Si93000BC7".into())),
        (
            "MinPriceIncrement",
            FastValue::Decimal {
                mantissa: 1,
                exponent: -2,
            },
        ),
        (
            "StrikePrice",
            FastValue::Decimal {
                mantissa: 9_300_000,
                exponent: -2,
            },
        ),
    ]);
    let before = [
        make_msg(definition),
        market_data(
            option(),
            "W",
            vec![entry("0", 0, 2_050, 4), entry("1", 0, 2_090, 6)],
        ),
        market_data(
            option(),
            "X",
            vec![entry("2", 0, 2_060, 1), entry("C", 0, 0, 420)],
        ),
        market_data(index(), "X", vec![entry("3", 0, 280_015, 0)]),
    ];
    let after = [
        market_data(option(), "X", vec![entry("0", 0, 2_055, 2)]),
        market_data(index(), "X", vec![entry("3", 0, 280_015, 0)]),
    ];
    let new = |ring| Mapper::Spectra(SpectraFastMapper::new(ring));
    assert_recovers(
        "spectra-restart",
        SourceId::FastSpectraFut,
        new,
        &before,
        &after,
    );
}

fn security(symbol: &str) -> Vec<(&'static str, FastValue)> {
    vec![
        ("Symbol", FastValue::Str(symbol.into())),
        ("TradingSessionID", FastValue::Str("TQBR".into())),
    ]
}

fn definition(symbol: &str) -> DecodedFastMsg {
    let mut fields = security(symbol);
    fields.push(("MessageType", FastValue::Str("d".into())));
    fields.push(("PricePrecision", FastValue::UInt(2)));
    make_msg(fields)
}

/// Live data of three securities, over and over with other prices.
fn live(step: usize) -> DecodedFastMsg {
    let px = 10_000 + step as i64;
    let symbol = ["SBER", "GAZP", "LKOH"][step % 3];
    market_data(
        security(symbol),
        "X",
        vec![
            entry("0", 0, px, 1),
            entry("2", 0, px, 1),
            entry("7", 0, px, 0),
        ],
    )
}

/// Every way to lose records: no reader at all, a reader that stops in the middle of a
/// resend, and one that is too slow, with live data and restarts in between.
#[test]
fn a_slow_hub_never_gets_data_for_an_unknown_instrument_and_catches_up() {
    let cases: Vec<_> = (0..7)
        .map(|n| std::thread::spawn(move || slow_hub_catches_up(n)))
        .collect();
    for case in cases {
        case.join().unwrap();
    }
}

fn slow_hub_catches_up(read_per_step: usize) {
    let shm = temp_ring(&format!("slow-{read_per_step}"));
    let source = SourceId::FastAstsFond;
    let reference_shm = temp_ring(&format!("slow-ref-{read_per_step}"));
    let mut want = Hub::new(ShmSpscConsumer::create(&reference_shm, 1024, source as u16).unwrap());
    let new = |path: &Path| {
        Mapper::Asts(AstsFastMapper::new(
            source,
            AstsBookMode::Obr,
            ShmSpscProducer::open(path).unwrap(),
        ))
    };
    let mut reference = new(&reference_shm);
    let mut hub = Hub::new(ShmSpscConsumer::create(&shm, 4, source as u16).unwrap());
    let mut adapter = new(&shm);
    let mut link = HubLink::new(&shm);
    // Without a definition ASTS data is held back.
    for symbol in ["SBER", "GAZP", "LKOH"] {
        reference.on_message(&definition(symbol), Origin::Direct);
        adapter.on_message(&definition(symbol), Origin::Direct);
    }
    for step in 0..24 {
        if step == 6 || step == 8 {
            hub = Hub::new(restart_hub(&shm, 4, source));
        }
        reference.on_message(&live(step), Origin::Direct);
        want.read(1024);
        adapter.on_message(&live(step), Origin::Direct);
        hub.read(read_per_step);
        if step % 6 == 0 {
            link.check(&mut adapter);
        }
    }

    // From here on the hub reads as it should.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = std::sync::Arc::clone(&stop);
    let reader = std::thread::spawn(move || {
        loop {
            // Asked before reading: what was sent before the stop is then read in any case.
            let is_last = stopped.load(std::sync::atomic::Ordering::Acquire);
            while hub.read(1) > 0 {}
            if is_last {
                break;
            }
            std::thread::yield_now();
        }
        hub
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        std::thread::sleep(Duration::from_millis(1));
        link.check(&mut adapter);
        if adapter.ring().in_sync() || Instant::now() > deadline {
            break;
        }
    }
    assert!(adapter.ring().in_sync());
    stop.store(true, std::sync::atomic::Ordering::Release);
    let hub = reader.join().unwrap();
    assert_same(&hub, &want);
    let _ = std::fs::remove_file(&shm);
    let _ = std::fs::remove_file(&reference_shm);
}

#[test]
fn a_price_that_left_the_feed_does_not_come_back_with_a_restart() {
    // Bids 101 to 120, then 121 pushes 101 out of the feed without a message. All that the
    // feed still shows is cancelled, and the best bid is now 90.
    let mut before = vec![sber_definition()];
    before.extend((101..=121).map(|px| market_data(sber(), "X", vec![entry("0", 0, px, 5)])));
    before.extend((102..=121).map(|px| market_data(sber(), "X", vec![entry("0", 2, px, 0)])));
    before.push(market_data(sber(), "X", vec![entry("0", 0, 90, 5)]));
    let after = [market_data(sber(), "X", vec![entry("1", 0, 130, 3)])];
    let new = |ring| {
        Mapper::Asts(AstsFastMapper::new(
            SourceId::FastAstsFond,
            AstsBookMode::Obr,
            ring,
        ))
    };
    assert_recovers("depth", SourceId::FastAstsFond, new, &before, &after);
}

/// The order log goes deeper than `hw-core`, and starts before the definition here.
#[test]
fn a_deep_order_log_that_was_held_back_survives_a_restart() {
    let orders = |action, prices: std::ops::Range<i64>| {
        market_data(
            sber(),
            "X",
            prices.map(|px| entry("0", action, px, px)).collect(),
        )
    };
    let before = [
        orders(0, 100..130),
        market_data(
            sber(),
            "X",
            vec![entry("2", 0, 129, 5), entry("7", 0, 140, 0)],
        ),
        sber_definition(),
        orders(2, 125..130),
    ];
    let after = [orders(2, 115..125), orders(0, 90..95), orders(2, 100..110)];
    let new = |ring| {
        Mapper::Asts(AstsFastMapper::new(
            SourceId::FastAstsFond,
            AstsBookMode::Olr,
            ring,
        ))
    };
    assert_recovers("deep", SourceId::FastAstsFond, new, &before, &after);
}

/// Futures and options share a ring. `hw-core` knows an instrument by its source and id, and
/// marks as stale what has the source of the ring.
#[test]
fn a_resend_keeps_the_source_of_each_instrument() {
    let shm = temp_ring("sources");
    let mut ring = ShmSpscConsumer::create(&shm, 64, SourceId::FastSpectraFut as u16).unwrap();
    let mut mapper = Mapper::Spectra(SpectraFastMapper::new(ShmSpscProducer::open(&shm).unwrap()));
    for (id, symbol, cfi) in [(1, "SiH7", "FXXXXX"), (2, "Si93000BC7", "OCAFXS")] {
        mapper.on_message(
            &make_msg(vec![
                ("MessageType", FastValue::Str("d".into())),
                ("SecurityID", FastValue::UInt(id)),
                ("Symbol", FastValue::Str(symbol.into())),
                ("CFICode", FastValue::Str(cfi.into())),
            ]),
            Origin::Direct,
        );
        let security = vec![("SecurityID", FastValue::UInt(id))];
        mapper.on_message(
            &market_data(
                security,
                "X",
                vec![entry("0", 0, 100, 1), entry("2", 0, 100, 1)],
            ),
            Origin::Direct,
        );
    }
    let sources = |ring: &mut ShmSpscConsumer| {
        let mut seen = Vec::new();
        while let Some(slot) = ring.pop() {
            let kind = slot.kind();
            if kind != RecordKind::Status && kind != RecordKind::Trade {
                seen.push((slot.hdr.inst, slot.hdr.source, kind as u8));
            }
        }
        seen.sort_unstable();
        seen.dedup();
        seen
    };
    let live = sources(&mut ring);
    let mut new_ring = restart_hub(&shm, 64, SourceId::FastSpectraFut);
    HubLink::new(&shm).check(&mut mapper);
    assert_eq!(sources(&mut new_ring), live);
    for inst in [1, 2] {
        let source = SourceId::FastSpectraFut as u16;
        assert!(live.iter().filter(|r| r.0 == inst).all(|r| r.1 == source));
        assert_eq!(
            live.iter().filter(|r| r.0 == inst).count(),
            3,
            "path, values and book"
        );
    }
    let _ = std::fs::remove_file(&shm);
}

#[test]
fn an_open_gap_stays_open_after_a_restart() {
    let shm = temp_ring("gap");
    let _old_ring = ShmSpscConsumer::create(&shm, 64, 1).unwrap();
    let prod = ShmSpscProducer::open(&shm).unwrap();
    let mut mapper = Mapper::Asts(AstsFastMapper::new(
        SourceId::FastAstsFond,
        AstsBookMode::Obr,
        prod,
    ));
    mapper.on_message(&sber_definition(), Origin::Direct);
    mapper.ring_mut().push_status(SourceStatus::ResyncBegin);
    let mut hub = Hub::new(restart_hub(&shm, 64, SourceId::FastAstsFond));
    HubLink::new(&shm).check(&mut mapper);
    hub.read(64);
    assert_eq!(hub.statuses, [SourceStatus::ResyncBegin as u8]);
    let _ = std::fs::remove_file(&shm);
}

#[test]
fn a_path_that_is_too_long_sends_no_data() {
    let shm = temp_ring("long");
    let mut hub = Hub::new(ShmSpscConsumer::create(&shm, 64, 1).unwrap());
    let long = "X".repeat(60);
    let index = |sym: &str| {
        market_data(
            vec![("Symbol", FastValue::Str(sym.into()))],
            "X",
            vec![entry("3", 0, 5, 0)],
        )
    };
    let mut mapper = SpectraFastMapper::new(ShmSpscProducer::open(&shm).unwrap());
    mapper.on_message(&index(&long), Origin::Direct);
    drop(mapper);
    let mut mapper = AstsFastMapper::new(
        SourceId::FastAstsFond,
        AstsBookMode::Obr,
        ShmSpscProducer::open(&shm).unwrap(),
    );
    let data = || {
        market_data(
            security(&long),
            "X",
            vec![entry("0", 0, 5, 1), entry("2", 0, 5, 1)],
        )
    };
    mapper.on_message(&data(), Origin::Direct);
    mapper.on_message(&definition(&long), Origin::Direct);
    mapper.on_message(&data(), Origin::Direct);
    assert_eq!(hub.read(64), 0);
    let _ = std::fs::remove_file(&shm);
}

/// A fault in an earlier version: nobody noticed when the multicast stopped.
#[test]
fn a_silent_channel_makes_everything_stale() {
    const LIMIT: u64 = 75_000_000_000;
    let feeds = [
        test_feed("BOOK_A"),
        test_feed("BOOK_B"),
        test_feed("STATS_A"),
    ];
    let mut adapter = Adapter::new("silent", &SPECTRA, &feeds, |ring| {
        Mapper::Spectra(SpectraFastMapper::new(ring))
    });
    let path = "MOEX.RFUD.SIH7";
    let check = |adapter: &mut Adapter| {
        let now = adapter.now_ns;
        adapter
            .channels
            .check_silence(now, LIMIT, &mut adapter.mapper);
        adapter.read_ring();
        let known = adapter.paths.get(path);
        known.map(|(inst, _)| SourceStatus::from_u8(adapter.lvc.read(*inst).unwrap().status))
    };
    let (online, stale) = (Some(SourceStatus::Online), Some(SourceStatus::Stale));

    // One channel has never sent anything.
    assert_eq!(check(&mut adapter), None);
    adapter.send_on(0, 1, 47, &spectra_definition(4_001, "SiH7", "FXXXXX"));
    assert_eq!(check(&mut adapter), stale);
    adapter.send_on(2, 1, 6, &[]);
    assert_eq!(check(&mut adapter), online);

    // The other line and heartbeats are signs of life too.
    adapter.now_ns += LIMIT / 2;
    adapter.send_on(1, 2, 6, &[]);
    adapter.send_on(2, 2, 6, &[]);
    adapter.now_ns += LIMIT / 2 + 1;
    assert_eq!(check(&mut adapter), online);

    adapter.now_ns += LIMIT;
    adapter.send_on(2, 3, 6, &[]);
    assert_eq!(check(&mut adapter), stale);
    // Data does not end it while another channel is silent.
    adapter.send_on(2, 4, 47, &spectra_definition(5_001, "SiM7", "FXXXXX"));
    let new = adapter.paths["MOEX.RFUD.SIM7"].0;
    assert_eq!(
        adapter.lvc.read(new).unwrap().status,
        SourceStatus::Stale.as_u8()
    );
    adapter.send_on(0, 3, 6, &[]);
    assert_eq!(check(&mut adapter), online);
    assert_eq!(
        adapter.lvc.read(new).unwrap().status,
        SourceStatus::Online.as_u8()
    );
}
