//! No client gets a book in the middle of an update.

use std::time::{SystemTime, UNIX_EPOCH};

use hw_lvc::OrderBook;

use super::*;

fn now_ns() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(since.as_nanos()).unwrap()
}

/// For parts after which the last one is waited for, however slow the computer is.
fn much_later() -> u64 {
    now_ns() + 3_600_000_000_000
}

/// A part of an update, numbered as `hw-core` does it.
fn part(gateway: &Gateway, received: u64, is_last: bool, ops: &[BookLevelOp]) -> BusSlot {
    let flags = if is_last { flags::LAST_IN_TXN } else { 0 };
    let source = SourceId::System;
    let mut slot = BusSlot::book_delta(source, gateway.inst, 1, received, flags, 2, 1, ops);
    slot.hdr.seq = gateway.ring.latest_seq() + 1;
    slot
}

impl Client {
    /// The flags of the next message, which stays.
    fn peek_flags(&mut self) -> u8 {
        loop {
            match peek_frame(&self.received) {
                Ok((_, _, flags, _)) => return flags,
                Err(ProtoError::Incomplete) => self.receive(),
                Err(e) => panic!("bad frame from the gateway: {e}"),
            }
        }
    }
}

fn bid(place: u8) -> BookLevelOp {
    level(0, book_action::NEW, place, 100 - i64::from(place))
}

fn ask_for_the_book(gateway: &Gateway, throttle_ms: u32) -> Client {
    let mut client = Client::connect(gateway);
    client.subscribe(0, stream_class::CLASS_BOOK, throttle_ms, PATH);
    client.expect_ack(1);
    client.expect_path();
    client
}

fn bids(msg: ServerMsg) -> usize {
    match msg {
        ServerMsg::BookSnap { bids, .. } => bids.len(),
        other => panic!("expected BookSnap, got {other:?}"),
    }
}

#[test]
fn a_book_in_the_middle_of_an_update_waits_for_its_last_part() {
    let gateway = Gateway::start();
    gateway.publish(part(&gateway, much_later(), false, &[bid(0)]));
    let mut client = ask_for_the_book(&gateway, 0);
    client.ping(1);
    gateway.publish(part(&gateway, much_later(), false, &[bid(1)]));
    std::thread::sleep(Duration::from_millis(20));
    client.ping(2);
    gateway.publish(part(&gateway, much_later(), true, &[bid(2)]));
    assert_eq!(bids(client.next()), 3);
    // Then it goes on in parts.
    gateway.publish(part(&gateway, much_later(), false, &[bid(3)]));
    assert!(matches!(client.next(), ServerMsg::BookDelta { .. }));
    gateway.stop();
}

#[test]
fn an_adapter_that_never_marks_the_last_part_is_waited_for_only_once() {
    let gateway = Gateway::start();
    let begun = Instant::now();
    gateway.publish(part(&gateway, now_ns(), false, &[bid(0)]));
    let mut client = ask_for_the_book(&gateway, 0);
    assert_eq!(bids(client.next()), 1);
    assert!(begun.elapsed() >= Duration::from_millis(400));
    // If this one were waited for too, the book would not come for an hour.
    gateway.publish(part(&gateway, much_later(), false, &[bid(1)]));
    assert!(matches!(client.next(), ServerMsg::BookDelta { .. }));
    let mut later = ask_for_the_book(&gateway, 0);
    assert_eq!(bids(later.next()), 2);
    gateway.stop();
}

#[test]
fn parts_that_a_sent_book_has_already_do_not_follow_it() {
    let gateway = Gateway::start();
    let first = part(&gateway, now_ns(), true, &[bid(0)]);
    let mut second = part(&gateway, now_ns(), true, &[bid(1)]);
    second.hdr.seq += 1;
    // Stored, but not yet read from the ring.
    gateway.lvc.apply(&first);
    gateway.lvc.apply(&second);
    let mut client = ask_for_the_book(&gateway, 0);
    assert_eq!(bids(client.next()), 2);
    gateway.ring.publish(first);
    gateway.ring.publish(second);
    gateway.publish(part(&gateway, now_ns(), true, &[bid(2)]));
    match client.next() {
        ServerMsg::BookDelta { seq, .. } => assert_eq!(seq, 3),
        other => panic!("expected BookDelta, got {other:?}"),
    }
    client.ping(1);
    gateway.stop();
}

/// Update number `n` replaces six levels, in parts, each with the quantity `n`.
fn replace_all(gateway: &Gateway, n: i64) {
    let new = |place| BookLevelOp {
        qty: n,
        ..bid(place)
    };
    let clear = level(0, book_action::CLEAR_BOOK, 0xFF, 0);
    let parts = [
        vec![clear, new(0), new(1)],
        vec![new(2), new(3)],
        vec![new(4), new(5)],
    ];
    for (i, ops) in parts.iter().enumerate() {
        gateway.publish(part(gateway, much_later(), i == 2, ops));
    }
}

#[test]
fn every_book_is_whole_also_for_clients_that_fall_behind() {
    // So few that the gateway loses records all the time.
    let gateway = Gateway::with_limits(16, 32);
    let clients = [0, 20].map(|throttle_ms| ask_for_the_book(&gateway, throttle_ms));
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut n = 1;
            // ORDERING: a plain stop flag.
            while !stop.load(Ordering::Relaxed) {
                replace_all(&gateway, n);
                n += 1;
                if n % 64 == 0 {
                    std::thread::sleep(Duration::from_micros(200));
                }
            }
        });
        let watch = |mut client: Client| {
            let mut book = OrderBook::with_max_depth(50);
            let (mut whole, mut wrong, mut gaps) = (0, 0, 0);
            let end = Instant::now() + Duration::from_secs(3);
            while Instant::now() < end {
                let is_last = client.peek_flags() & flags::LAST_IN_TXN != 0;
                let is_complete = match client.next() {
                    ServerMsg::BookSnap {
                        seq, bids, asks, ..
                    } => {
                        book.apply_snapshot(gateway.inst, seq, 2, &bids, &asks);
                        true
                    }
                    ServerMsg::BookDelta { seq, ops, .. } => {
                        book.apply_ops(gateway.inst, seq, 0, 2, &ops);
                        is_last
                    }
                    ServerMsg::Status { .. } => {
                        gaps += 1;
                        false
                    }
                    other => panic!("{other:?}"),
                };
                if is_complete {
                    let quantities = book.bid_slice().iter().map(|l| l.qty);
                    let quantities = quantities.collect::<Vec<_>>();
                    let is_even = quantities.windows(2).all(|two| two[0] == two[1]);
                    whole += 1;
                    wrong += usize::from(!is_even || quantities.len() != 6);
                }
            }
            (whole, wrong, gaps)
        };
        let results = clients.map(|client| scope.spawn(move || watch(client)));
        let results = results.map(|watching| watching.join());
        // ORDERING: a plain stop flag.
        stop.store(true, Ordering::Relaxed);
        for result in results {
            let (whole, wrong, gaps) = result.unwrap();
            assert!(whole > 20 && gaps > 0, "{whole} books, {gaps} gaps");
            assert_eq!(wrong, 0, "of {whole} books, {gaps} gaps");
        }
    });
    gateway.stop();
}
