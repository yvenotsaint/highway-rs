//! The parts that several clients or threads share.

use std::net::{IpAddr, Ipv4Addr};

use hw_types::keys::{KEY_OFFER, KEY_SRC_STATUS};

use super::*;
use crate::accept::Places;
use crate::books::Books;
use crate::frames::Frames;

fn decoded(batch: &[u8]) -> (u8, ServerMsg) {
    let (used, _, frame_flags, _) = hw_proto::peek_frame(batch).unwrap();
    assert_eq!(used, batch.len(), "one frame");
    (frame_flags, hw_proto::decode_server_msg(batch).unwrap().1)
}

fn store() -> Store {
    let store = Store::new(LIMITS);
    store.apply(0, &path(1, "A.B"), 10).unwrap();
    store
}

#[test]
fn a_view_of_values_is_kept_until_its_instrument_changes() {
    let store = store();
    let bid = |value| store.apply(0, &values(1, &[(KEY_BID, value)]), 11).unwrap();
    let mut frames = Frames::default();
    let read = |frames: &mut Frames, keys: u128| {
        let mut batch = Vec::new();
        frames.values(&mut batch, &store, 1, keys);
        batch
    };
    let (bid_key, offer_key) = (1 << KEY_BID, 1 << KEY_OFFER);
    assert_eq!(read(&mut frames, bid_key), [], "it has no values yet");
    // Even that is only looked at again after a change.
    frames.forget(1, false);
    bid(5);
    let first = read(&mut frames, bid_key);
    assert!(
        matches!(decoded(&first).1, ServerMsg::KvBatch { pairs, .. } if pairs == [(KEY_BID, 5)])
    );
    // A key without a value makes no other view, and other keys do.
    assert_eq!(read(&mut frames, bid_key | offer_key), first);
    let status = read(&mut frames, 1 << KEY_SRC_STATUS);
    assert!(
        matches!(decoded(&status).1, ServerMsg::KvBatch { pairs, .. } if pairs == [(KEY_SRC_STATUS, 0)])
    );

    bid(6);
    assert_eq!(
        read(&mut frames, bid_key),
        first,
        "its record is still to come"
    );
    frames.forget(1, false);
    let second = read(&mut frames, bid_key);
    assert!(
        matches!(decoded(&second).1, ServerMsg::KvBatch { pairs, .. } if pairs == [(KEY_BID, 6)])
    );

    store.mark_stale(12);
    frames.clear();
    assert_eq!(
        decoded(&read(&mut frames, bid_key)).0 & flags::STALE,
        flags::STALE
    );
}

#[test]
fn a_book_is_kept_for_each_depth_and_waits_for_its_last_part() {
    let store = store();
    let mut reader = store.ring.reader();
    let mut books = Books::new(LIMITS.instruments, store.ring.latest_seq());
    let mut frames = Frames::default();
    let now = Instant::now();
    let part = |place, price| ServerMsg::BookDelta {
        inst: 1,
        seq: 1,
        rpt_seq: 1,
        decimals: 2,
        ops: vec![level(book_action::NEW, place, price)],
    };
    let mut read = |depth, now, slot_flags: Option<(u8, ServerMsg)>| {
        if let Some((slot_flags, msg)) = slot_flags {
            store.apply(slot_flags, &msg, 11).unwrap();
            while let hw_ring::ReadOutcome::Record(slot) = reader.try_read() {
                books.see(&slot.hdr, true, now);
            }
            frames.forget(1, true);
        }
        let mut batch = Vec::new();
        let is_sent = frames.book(&mut batch, (&store, &books), 1, depth, now);
        assert!(is_sent || batch.is_empty());
        is_sent.then(|| match decoded(&batch).1 {
            ServerMsg::BookSnap { bids, .. } => bids.iter().map(|l| l.0).collect::<Vec<_>>(),
            other => panic!("not a book: {other:?}"),
        })
    };
    assert_eq!(read(0, now, Some((0, part(0, 100)))), None);
    assert_eq!(read(1, now, None), None);
    let later = now + Duration::from_millis(5);
    let end = Some((flags::LAST_IN_TXN, part(1, 99)));
    assert_eq!(read(0, later, end), Some(vec![100, 99]));
    assert_eq!(read(1, later, None), Some(vec![100]));
    assert_eq!(read(0, later, None), Some(vec![100, 99]));
}

#[test]
fn clients_are_spread_over_the_threads_and_counted_by_address() {
    let places = Places::default();
    let settings = Settings {
        max_clients: 5,
        max_per_address: 3,
        ..settings()
    };
    let address = |last| IpAddr::V4(Ipv4Addr::new(192, 0, 2, last));
    let take = |last| places.take(address(last), &settings);
    assert_eq!([take(1), take(1), take(1)], [Some(0), Some(1), Some(0)]);
    assert_eq!(take(1), None, "too many from one address");
    assert_eq!([take(2), take(2)], [Some(1), Some(0)]);
    assert_eq!(take(3), None, "too many together");
    places.release(address(2), 1);
    assert_eq!((places.total(), take(1)), (4, None));
    assert_eq!(take(3), Some(1));
}

#[test]
fn only_named_users_get_short_intervals() {
    let mut settings = settings();
    let ms = |settings: &Settings, asked, user| settings.interval(asked, user).as_millis();
    for (asked, slow, fast) in [(0, 100, 100), (1, 50, 5), (7, 50, 7), (70, 70, 70)] {
        assert_eq!(ms(&settings, asked, None), slow);
        assert_eq!(ms(&settings, asked, Some("other")), slow);
        assert_eq!(ms(&settings, asked, Some("fast")), fast);
    }
    assert_eq!(ms(&settings, u32::MAX, Some("fast")), 60_000);
    settings.fast_for = vec!["*".into()];
    assert_eq!(ms(&settings, 1, None), 5);
}
