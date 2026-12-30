//! What happens to data for which there is no room or no time.

use hw_proto::encode_heartbeat;
use hw_types::stream_class::{CLASS_ALL, CLASS_BOOK, CLASS_KV, CLASS_TRADE};
use tungstenite::Message;

use super::clients::Ws;
use super::faults::{crowd, open_bench, ONE};
use super::ticks::{logged_in, Bench};
use super::*;
use crate::client::{HARD_LIMIT, SOFT_LIMIT};
use crate::frames::{Frames, MAX_BYTES};

fn subscribed(bench: &mut Bench, classes: u8) -> Ws {
    bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, classes, ONE);
        ws
    })
}

fn trade(store: &Store, id: u64) {
    let trade = ServerMsg::Trade {
        inst: 1,
        seq: 1,
        ts_venue: 5,
        trade_id: id,
        price: 1,
        qty: 1,
        aggressor_side: 1,
        decimals: 2,
    };
    store.apply(0, &trade, 12).unwrap();
}

fn book(price: i64) -> ServerMsg {
    ServerMsg::BookSnap {
        inst: 1,
        seq: 1,
        decimals: 2,
        bids: vec![(price, 1, 1)],
        asks: vec![],
    }
}

/// All that the client gets until its next two heartbeats are answered. What waited is written
/// in the tick of the first answer at the latest.
fn rest(bench: &mut Bench, ws: &mut Ws) -> Vec<ServerMsg> {
    bench.during(|_| {
        let mut all = Vec::new();
        for mark in [7, 8] {
            ws.send(|b| encode_heartbeat(b, mark));
            loop {
                match ws.next() {
                    ServerMsg::Heartbeat { ts_ns } if ts_ns == mark => break,
                    ServerMsg::Heartbeat { .. } => {}
                    msg => all.push(msg),
                }
            }
        }
        all
    })
}

#[test]
fn values_and_books_wait_until_there_is_room_and_then_only_the_latest_come() {
    let mut bench = open_bench();
    let store = bench.store();
    let mut ws = subscribed(&mut bench, CLASS_KV | CLASS_BOOK);
    crowd(&mut bench, SOFT_LIMIT);
    let waiting = |bench: &mut Bench| bench.server.only_client().output.pending();
    let before = waiting(&mut bench);
    assert!(before < HARD_LIMIT);
    for change in 1..=5 {
        store
            .apply(0, &values(1, &[(KEY_LAST, change)]), 11)
            .unwrap();
        store.apply(0, &book(change), 11).unwrap();
        // Longer than the interval of the client.
        std::thread::sleep(Duration::from_millis(60));
        bench.tick();
    }
    assert!(waiting(&mut bench) <= before, "something was added");
    let all = rest(&mut bench, &mut ws);
    let lasts = all.iter().filter_map(|msg| match msg {
        ServerMsg::KvBatch { pairs, .. } => pairs.iter().find(|p| p.0 == KEY_LAST),
        _ => None,
    });
    assert_eq!(lasts.map(|p| p.1).collect::<Vec<_>>(), [5]);
    let books = all.iter().filter_map(|msg| match msg {
        ServerMsg::BookSnap { bids, .. } => Some(bids[0].0),
        _ => None,
    });
    assert_eq!(books.collect::<Vec<_>>(), [5]);
}

#[test]
fn a_thread_that_fell_behind_sends_the_values_and_books_it_missed() {
    let mut bench = open_bench();
    let store = bench.store();
    store.apply(0, &path(2, "C.D"), 10).unwrap();
    store.apply(0, &values(1, &[(KEY_BID, 5)]), 10).unwrap();
    store.apply(0, &book(5), 10).unwrap();
    let mut ws = subscribed(&mut bench, CLASS_KV | CLASS_BOOK);
    bench.during(|_| {
        ws.find(|msg| matches!(msg, ServerMsg::BookSnap { .. }).then_some(()));
    });
    // The only records of the change are gone when the thread looks again.
    store.apply(0, &book(6), 11).unwrap();
    store.apply(0, &values(1, &[(KEY_LAST, 6)]), 11).unwrap();
    for _ in 0..LIMITS.ring + 10 {
        store.apply(0, &values(2, &[(KEY_BID, 1)]), 11).unwrap();
    }
    let (last, bid) = bench.during(|_| {
        let last = ws.find(|msg| match msg {
            ServerMsg::KvBatch { inst: 1, pairs, .. } => {
                Some(pairs.iter().find(|p| p.0 == KEY_LAST).map(|p| p.1))
            }
            _ => None,
        });
        let bid = ws.find(|msg| match msg {
            ServerMsg::BookSnap { bids, .. } => Some(bids[0].0),
            _ => None,
        });
        (last, bid)
    });
    assert_eq!(bench.shared.counters.overruns.get(), 1);
    assert_eq!((last, bid), (Some(6), 6));
}

#[test]
fn a_long_input_is_read_to_its_end() {
    let mut bench = open_bench();
    let mut ws = subscribed(&mut bench, CLASS_KV);
    // More than is read in one pass, and all of it is there before the first one. Nothing
    // announces the rest.
    for _ in 0..700 {
        ws.send_message(Message::Pong(vec![0; 100]));
    }
    ws.send(|b| encode_heartbeat(b, 7));
    std::thread::sleep(Duration::from_millis(100));
    bench.during(|_| ws.find(|msg| matches!(msg, ServerMsg::Heartbeat { ts_ns: 7 }).then_some(())));
}

fn gaps(all: &[ServerMsg]) -> Vec<InstrumentId> {
    let gaps = all.iter().filter_map(|msg| match msg {
        ServerMsg::Status {
            inst,
            status: SourceStatus::Gap,
            ..
        } => Some(*inst),
        _ => None,
    });
    gaps.collect()
}

#[test]
fn trades_that_found_no_room_are_reported_even_if_no_other_comes() {
    let mut bench = open_bench();
    let store = bench.store();
    let mut ws = subscribed(&mut bench, CLASS_TRADE);
    crowd(&mut bench, HARD_LIMIT);
    trade(&store, 1);
    trade(&store, 2);
    bench.tick();
    assert_eq!(bench.shared.counters.lost_trades.get(), 2);
    let all = rest(&mut bench, &mut ws);
    assert_eq!(gaps(&all), [1]);
    assert!(!all.iter().any(|m| matches!(m, ServerMsg::Trade { .. })));
}

#[test]
fn a_gap_that_found_no_room_is_told_later() {
    let mut bench = open_bench();
    let store = bench.store();
    let mut ws = subscribed(&mut bench, CLASS_ALL);
    crowd(&mut bench, HARD_LIMIT);
    for _ in 0..LIMITS.ring + 10 {
        store.apply(0, &values(1, &[(KEY_BID, 1)]), 11).unwrap();
    }
    bench.tick();
    assert_eq!(bench.shared.counters.overruns.get(), 1);
    assert_eq!(gaps(&rest(&mut bench, &mut ws)), [0]);
}

#[test]
fn the_frames_that_are_kept_have_a_limit() {
    let store = Store::new(Limits {
        instruments: 4_096,
        ..LIMITS
    });
    let every_key: Vec<_> = (0..120).map(|key| (key, 1)).collect();
    let mut frames = Frames::default();
    let (mut batch, mut most, mut made) = (Vec::new(), 0, 0);
    for inst in 1..4_096 {
        store
            .apply(0, &path(inst, &format!("T.{inst}")), 10)
            .unwrap();
        store.apply(0, &values(inst, &every_key), 11).unwrap();
        for left_out in 100..110 {
            batch.clear();
            frames.values(&mut batch, &store, inst, !(1 << left_out));
            made += batch.len();
        }
        if inst % 64 == 0 {
            most = most.max(frames.size());
        }
    }
    assert!(made > MAX_BYTES, "too few to tell");
    assert!((MAX_BYTES / 8..=MAX_BYTES).contains(&most), "{most}");
}

#[test]
fn a_status_of_the_whole_hub_reaches_the_values() {
    let mut bench = open_bench();
    let store = bench.store();
    store.apply(0, &values(1, &[(KEY_BID, 5)]), 10).unwrap();
    let mut ws = subscribed(&mut bench, CLASS_KV);
    bench.during(|_| ws.wait_for_value(1, KEY_BID, 5));
    store.mark_stale(12);
    bench.during(|_| ws.wait_for_value(1, hw_types::keys::KEY_SRC_STATUS, 1));
}

/// A line that takes no more than some bytes at a time.
struct Line(usize);

impl std::io::Write for Line {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = bytes.len().min(self.0);
        self.0 -= count;
        match count {
            0 => Err(std::io::ErrorKind::WouldBlock.into()),
            _ => Ok(count),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn trades_that_alone_are_too_many_leave_a_part_of_the_line_to_the_values() {
    const INSTRUMENTS: u32 = 60;
    let mut bench = open_bench();
    let store = bench.store();
    let every_key: Vec<_> = (0..120).map(|key| (key, 1)).collect();
    for inst in 2..=INSTRUMENTS {
        store
            .apply(0, &path(inst, &format!("T.{inst}")), 10)
            .unwrap();
        store.apply(0, &values(inst, &every_key), 11).unwrap();
    }
    let _ws = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_KV | CLASS_TRADE, "T.*");
        ws
    });
    crowd(&mut bench, HARD_LIMIT);
    let client = bench.server.only_client();
    let mut frames = Frames::default();
    let mut source = crate::client::Source {
        store: &store,
        frames: &mut frames,
    };
    let start = Instant::now();
    let (mut turns, mut trades) = (0, 0);
    for round in 1..=2_000 {
        // Twice as many trades as the line takes, and values enough to fill it.
        for inst in (2..=INSTRUMENTS).chain(2..=INSTRUMENTS) {
            let frame = crate::client::trade_frame(inst, 1, 5, &hw_types::TradePayload::default());
            trades += usize::from(client.trade(inst, 5, &frame));
            client.subs.mark(inst, u128::MAX, false);
        }
        let queued = client.subs.queued();
        client.queue_due(&mut source, start + Duration::from_millis(100) * round);
        turns += queued - client.subs.queued();
        client.output.seal();
        client.output.write_to(&mut Line(3_000)).unwrap();
    }
    assert!(turns > 500, "{turns} turns of the values");
    // 79,000 if the client is told of the losses in every round.
    assert!(trades > 84_000, "{trades} trades");
}
