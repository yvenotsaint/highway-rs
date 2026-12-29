//! Output to a ring: a full ring, a second start, and books that change their decimals.

use std::path::PathBuf;

use hw_plaza2::publisher::{Levels, Publisher, Tick, Update};
use hw_ring::ShmSpscConsumer;
use hw_types::keys::{KEY_DECIMALS, KEY_LAST};
use hw_types::{book_action, flags, BusSlot, InstrumentClass, RecordKind, SourceStatus};

struct Ring {
    path: PathBuf,
    consumer: ShmSpscConsumer,
}

impl Ring {
    fn new(name: &str, capacity: usize) -> Self {
        let path = std::env::temp_dir().join(format!("hw-plaza2-{name}-{}", std::process::id()));
        let consumer = ShmSpscConsumer::create(&path, capacity, 4).unwrap();
        Self { path, consumer }
    }

    fn records(&mut self) -> Vec<BusSlot> {
        std::iter::from_fn(|| self.consumer.pop()).collect()
    }

    fn kinds(&mut self) -> Vec<RecordKind> {
        self.records().iter().map(BusSlot::kind).collect()
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.path));
    }
}

fn update(last: i64, decimals: i64, levels: &[(u8, i64, i64)]) -> Update {
    let levels = levels
        .iter()
        .map(|&(side, price, qty)| ((side, price), qty));
    Update {
        ts_venue: 5,
        values: vec![(KEY_DECIMALS, Some(decimals)), (KEY_LAST, Some(last))],
        book: Some(levels.collect::<Levels>()),
    }
}

/// Action, side, price and quantity of all operations, and whether the last flag is right.
fn operations(records: &[BusSlot]) -> Vec<(u8, u8, i64, i64)> {
    let deltas: Vec<_> = records.iter().filter_map(BusSlot::as_book_delta).collect();
    let books = records.iter().filter(|r| r.kind() == RecordKind::BookDelta);
    let last: Vec<_> = books
        .map(|r| r.hdr.flags & flags::LAST_IN_TXN != 0)
        .collect();
    assert_eq!(last.iter().filter(|flag| **flag).count(), 1);
    assert!(last.last().unwrap());
    let ops = deltas.iter().flat_map(|d| &d.ops[..usize::from(d.count)]);
    ops.map(|op| (op.action, op.side, op.price, op.qty))
        .collect()
}

fn wait_for_tick(out: &mut Publisher) {
    let start = std::time::Instant::now();
    while out.tick() == Tick::Fine {
        assert!(start.elapsed().as_secs() < 20);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[test]
fn only_changes_are_sent_and_books_by_level() {
    let mut ring = Ring::new("changes", 64);
    let mut out = Publisher::open(&ring.path, 4).unwrap();
    let future = out.instrument("MOEX.RFUD.AAH1", InstrumentClass::Future);
    assert_eq!(
        future,
        out.instrument("MOEX.RFUD.AAH1", InstrumentClass::Future)
    );
    let levels = [(0, 100, 1), (0, 99, 2), (1, 101, 3), (1, 102, 4)];
    out.update(future, &update(100, 1, &levels));
    let records = ring.records();
    assert_eq!(records[0].kind(), RecordKind::PathReg);
    assert_eq!(operations(&records).len(), 4);

    out.update(future, &update(100, 1, &levels));
    assert!(ring.records().is_empty());

    let changed = [(0, 100, 1), (0, 98, 2), (1, 101, 30)];
    out.update(future, &update(100, 1, &changed));
    let records = ring.records();
    assert!(records.iter().all(|r| r.kind() == RecordKind::BookDelta));
    assert_eq!(
        operations(&records),
        [
            (book_action::DELETE, 0, 99, 0),
            (book_action::DELETE, 1, 102, 0),
            (book_action::NEW, 0, 98, 2),
            (book_action::CHANGE, 1, 101, 30),
        ]
    );

    // With other decimals every level is another number.
    out.update(future, &update(1000, 2, &[(0, 1000, 1)]));
    assert_eq!(
        operations(&ring.records()),
        [
            (book_action::CLEAR_BOOK, 0, 0, 0),
            (book_action::NEW, 0, 1000, 1)
        ]
    );
}

#[test]
fn an_empty_book_is_sent_only_if_there_can_be_an_old_one() {
    let mut ring = Ring::new("empty", 64);
    let mut first = Publisher::open(&ring.path, 4).unwrap();
    let option = first.instrument("MOEX.ROPT.AA", InstrumentClass::Option);
    first.update(option, &update(1, 0, &[]));
    assert_eq!(ring.kinds(), [RecordKind::PathReg, RecordKind::KvUpdate]);
    drop(first);
    // A new adapter process cannot know what the one before has sent.
    let mut second = Publisher::open(&ring.path, 4).unwrap();
    let option = second.instrument("MOEX.ROPT.AA", InstrumentClass::Option);
    second.update(option, &update(1, 0, &[]));
    let records = ring.records();
    assert_eq!(operations(&records), [(book_action::CLEAR_BOOK, 0, 0, 0)]);
}

#[test]
fn after_a_loss_everything_is_sent_again() {
    let mut ring = Ring::new("full", 16);
    let mut out = Publisher::open(&ring.path, 4).unwrap();
    let ids: Vec<_> = ["A", "B", "C", "D", "E", "F"]
        .map(|code| out.instrument(&format!("MOEX.RFUD.{code}"), InstrumentClass::Future))
        .into();
    for id in &ids {
        // Three records each, and there is room for 16.
        out.update(*id, &update(7, 0, &[(0, 1, 1)]));
    }
    // Nothing gets through after the loss, although there is room again.
    assert_eq!(ring.records().len(), 16);
    out.update(ids[0], &update(8, 0, &[]));
    assert!(ring.records().is_empty());

    wait_for_tick(&mut out);
    out.update(ids[2], &update(7, 0, &[]));
    assert_eq!(
        ring.kinds()[..2],
        [RecordKind::PathReg, RecordKind::KvUpdate]
    );
    // The others may be in any state, so they can be marked although nothing was sent since.
    out.all_stale();
    let marks: Vec<_> = ring
        .records()
        .iter()
        .filter_map(BusSlot::as_status)
        .collect();
    let stale = SourceStatus::Stale.as_u8();
    assert!(marks.iter().all(|mark| mark.status == stale));
    assert_eq!(marks.iter().filter(|mark| mark.scope == 1).count(), 6);
}

#[test]
fn the_record_of_the_adapter_is_not_a_holding() {
    let mut ring = Ring::new("feed-record", 64);
    let mut out = Publisher::open(&ring.path, 200).unwrap();
    out.set_unknown_codes(0);
    out.end_updates();
    let paths: Vec<String> = ring
        .records()
        .iter()
        .filter_map(|slot| slot.as_path_reg()?.path_str().map(str::to_owned))
        .collect();
    assert_eq!(paths, ["PRIV.OPS.SOURCE_200.FEED"]);
}

fn values(records: &[BusSlot]) -> Vec<(u16, i64)> {
    let updates = records.iter().filter_map(BusSlot::as_kv_update);
    let pairs = updates.flat_map(|u| {
        let pairs = u.key_ids.into_iter().zip(u.values);
        pairs.take(usize::from(u.count)).collect::<Vec<_>>()
    });
    pairs.collect()
}

#[test]
fn a_value_that_is_gone_after_a_reload_becomes_zero() {
    let gone = Update {
        values: vec![(KEY_DECIMALS, Some(1)), (KEY_LAST, None)],
        ..Update::default()
    };
    let mut ring = Ring::new("gone", 64);
    let mut first = Publisher::open(&ring.path, 4).unwrap();
    let never = first.instrument("MOEX.RFUD.B", InstrumentClass::Future);
    first.update(never, &gone);
    assert_eq!(values(&ring.records()), [(KEY_DECIMALS, 1)]);

    let future = first.instrument("MOEX.RFUD.A", InstrumentClass::Future);
    first.update(future, &update(100, 1, &[]));
    first.all_stale();
    ring.records();
    first.update(future, &gone);
    assert_eq!(values(&ring.records()), [(KEY_DECIMALS, 1), (KEY_LAST, 0)]);
    drop(first);

    // The next process does not know what this one has sent.
    let mut second = Publisher::open(&ring.path, 4).unwrap();
    let future = second.instrument("MOEX.RFUD.A", InstrumentClass::Future);
    second.update(future, &gone);
    assert_eq!(values(&ring.records()), [(KEY_DECIMALS, 1), (KEY_LAST, 0)]);
}
