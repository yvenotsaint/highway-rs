use criterion::{black_box, criterion_group, criterion_main, Criterion};
use hw_ring::{BroadcastRing, ReadOutcome, SeqLock};
use hw_types::keys::{KEY_BID, KEY_OFFER};
use hw_types::{flags, BusSlot, InstrumentClass, SourceId};

fn bench_seqlock(c: &mut Criterion) {
    let lock = SeqLock::new([0i64; 16]);
    c.bench_function("seqlock_write_128b", |b| {
        let mut v = 0i64;
        b.iter(|| {
            v = v.wrapping_add(1);
            lock.write(black_box([v; 16]));
        });
    });
    c.bench_function("seqlock_read_128b", |b| {
        b.iter(|| black_box(lock.read()));
    });
}

fn bench_broadcast_ring(c: &mut Criterion) {
    let ring = BroadcastRing::new(65_536);
    let mut reader = ring.reader();
    let slot = BusSlot::kv_update(
        SourceId::BinanceSpot,
        1,
        InstrumentClass::Spot,
        1_000,
        1_005,
        flags::LAST_IN_TXN,
        &[(KEY_BID, 9_500_000), (KEY_OFFER, 9_500_010)],
    );

    c.bench_function("broadcast_publish_and_read_128b", |b| {
        b.iter(|| {
            ring.publish(black_box(slot));
            match reader.try_read() {
                ReadOutcome::Record(rec) => black_box(rec.hdr.seq),
                other => panic!("unexpected outcome: {other:?}"),
            }
        });
    });
}

criterion_group!(benches, bench_seqlock, bench_broadcast_ring);
criterion_main!(benches);
