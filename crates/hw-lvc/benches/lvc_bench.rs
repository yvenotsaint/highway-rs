use criterion::{black_box, criterion_group, criterion_main, Criterion};
use hw_lvc::Lvc;
use hw_types::keys::{KEY_BID, KEY_OFFER};
use hw_types::{book_action, flags, BookLevelOp, BusSlot, InstrumentClass, SourceId};

fn bench_lvc(c: &mut Criterion) {
    let lvc = Lvc::new(4096);
    let kv_slot = BusSlot::kv_update(
        SourceId::BinanceSpot,
        42,
        InstrumentClass::Spot,
        1_000,
        1_005,
        flags::LAST_IN_TXN,
        &[(KEY_BID, 9_500_000), (KEY_OFFER, 9_500_010)],
    );
    lvc.apply(&kv_slot);

    c.bench_function("lvc_apply_kv_2pairs", |b| {
        b.iter(|| black_box(lvc.apply(black_box(&kv_slot))));
    });

    c.bench_function("lvc_read_kv_record", |b| {
        b.iter(|| black_box(lvc.read(black_box(42))));
    });

    let book_slot = BusSlot::book_delta(
        SourceId::BinanceSpot,
        42,
        1_000,
        1_005,
        flags::LAST_IN_TXN,
        2,
        1,
        &[
            BookLevelOp {
                price: 9_499_990,
                qty: 120,
                num_orders: 3,
                side: 0,
                action: book_action::CHANGE,
                level: 0,
                _pad: 0,
            },
            BookLevelOp {
                price: 9_500_010,
                qty: 85,
                num_orders: 2,
                side: 1,
                action: book_action::CHANGE,
                level: 0,
                _pad: 0,
            },
        ],
    );
    lvc.apply(&book_slot);

    c.bench_function("lvc_apply_book_delta_and_bbo_sync", |b| {
        b.iter(|| black_box(lvc.apply(black_box(&book_slot))));
    });
}

criterion_group!(benches, bench_lvc);
criterion_main!(benches);
