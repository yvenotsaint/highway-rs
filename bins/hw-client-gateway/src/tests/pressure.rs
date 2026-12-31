//! What happens to data for which there is no room or no time.

use hw_proto::{
    encode_heartbeat, encode_kv_batch, encode_login_ack_with_hub, encode_path_info, HubInfo,
};
use hw_types::stream_class::{CLASS_ALL, CLASS_BOOK, CLASS_KV, CLASS_TRADE};
use tungstenite::Message;

use super::clients::Ws;
use super::faults::{crowd, open_bench, ONE};
use super::ticks::{logged_in, Bench};
use super::*;
use crate::client::SOFT_LIMIT;
use crate::frames::{Frames, MAX_BYTES};
use crate::private::{HubRun, Private};
use crate::trades::HARD_LIMIT;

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

/// All that the client gets until its next three heartbeats are answered. All that waited is
/// written with the first answer, and in the tick after it there is room.
fn rest(bench: &mut Bench, ws: &mut Ws) -> Vec<ServerMsg> {
    bench.during(|_| {
        let mut all = Vec::new();
        for mark in [7, 8, 9] {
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
    // Half of the line for each. 279 turns if trades take their half of the whole queue.
    assert!(turns > 1_500, "{turns} turns of the values");
    // 44,000 if the client is told of the losses in every round.
    assert!(trades > 60_000, "{trades} trades");
}

/// A slow line in simulated time, and what the client reads from it.
#[derive(Default)]
struct SlowLine {
    room: usize,
    raw: Vec<u8>,
    frames: Vec<u8>,
}

impl std::io::Write for SlowLine {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let count = bytes.len().min(self.room);
        self.room -= count;
        self.raw.extend_from_slice(&bytes[..count]);
        match count {
            0 => Err(std::io::ErrorKind::WouldBlock.into()),
            _ => Ok(count),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SlowLine {
    /// The messages that are there as a whole.
    fn take(&mut self) -> Vec<ServerMsg> {
        while let [_, short, ..] = self.raw[..] {
            let size = match short {
                126 => 2,
                127 => 8,
                _ => 0,
            };
            let Some(digits) = self.raw.get(2..2 + size) else {
                break;
            };
            let long = digits.iter().fold(0, |n, &d| (n << 8) | usize::from(d));
            let start = 2 + size;
            let end = start + if size == 0 { usize::from(short) } else { long };
            if self.raw.len() < end {
                break;
            }
            self.frames.extend_from_slice(&self.raw[start..end]);
            self.raw.drain(..end);
        }
        let (mut all, mut used) = (Vec::new(), 0);
        while let Ok((size, msg)) = hw_proto::decode_server_msg(&self.frames[used..]) {
            all.push(msg);
            used += size;
        }
        self.frames.drain(..used);
        all
    }
}

/// What a client with a slow line got of 40 instruments with values, books and trades.
#[derive(Default)]
struct Got {
    /// The longest that a value or book of an instrument was late, in ticks of 5 ms.
    oldest: i64,
    trades: usize,
    gaps: usize,
}

/// 20 seconds in which each instrument changes every 100 ms, with `trades` in every tick, on a
/// line that takes `line` bytes in every tick.
fn on_a_slow_line(trades: usize, line: usize) -> Got {
    const INSTRUMENTS: u32 = 40;
    let mut bench = open_bench();
    let store = bench.store();
    for inst in 2..=INSTRUMENTS {
        let named = path(inst, &format!("T.{inst}"));
        store.apply(0, &named, 10).unwrap();
    }
    let _ws = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_ALL, "T.*");
        ws
    });
    let client = bench.server.only_client();
    client.output = crate::wire::Output::default();
    let mut frames = Frames::default();
    let (start, mut slow, mut got) = (Instant::now(), SlowLine::default(), Got::default());
    let mut seen = std::collections::HashMap::new();
    for tick in 1..=4_000_i64 {
        if tick % 20 == 0 {
            for inst in 2..=INSTRUMENTS {
                store
                    .apply(0, &values(inst, &[(KEY_LAST, tick)]), 11)
                    .unwrap();
                let levels: Vec<_> = (0..10).map(|level| (tick - level, 1, 1)).collect();
                let book = ServerMsg::BookSnap {
                    inst,
                    seq: 1,
                    decimals: 2,
                    bids: levels,
                    asks: vec![],
                };
                store.apply(0, &book, 11).unwrap();
                frames.forget(inst, true);
                client.subs.mark(inst, u128::MAX, true);
            }
        }
        for number in 0..trades {
            let inst = 2 + u32::try_from(number).unwrap() % (INSTRUMENTS - 1);
            let frame = crate::client::trade_frame(inst, 1, 5, &hw_types::TradePayload::default());
            client.trade(inst, 5, &frame);
        }
        let mut source = crate::client::Source {
            store: &store,
            frames: &mut frames,
        };
        let now = start + Duration::from_millis(5) * u32::try_from(tick).unwrap();
        client.queue_due(&mut source, now);
        client.output.seal();
        slow.room = line;
        client.output.write_to(&mut slow).unwrap();
        for msg in slow.take() {
            let (inst, is_book, changed) = match msg {
                ServerMsg::KvBatch { inst, pairs, .. } => {
                    let last = pairs.iter().find(|p| p.0 == KEY_LAST);
                    (inst, false, last.map_or(0, |p| p.1))
                }
                ServerMsg::BookSnap { inst, bids, .. } => (inst, true, bids[0].0),
                ServerMsg::Trade { .. } => {
                    got.trades += 1;
                    continue;
                }
                ServerMsg::Status { status, .. } => {
                    got.gaps += usize::from(status == SourceStatus::Gap);
                    continue;
                }
                _ => continue,
            };
            seen.insert((inst, is_book), changed);
        }
        // Afterwards every instrument was sent once.
        if tick > 1_000 {
            let of = |inst| [(inst, false), (inst, true)];
            let all = (2..=INSTRUMENTS).flat_map(of);
            let times = all.map(|key| seen.get(&key).copied().unwrap_or(0));
            got.oldest = got.oldest.max(tick - times.min().unwrap());
        }
    }
    got
}

#[test]
fn values_and_books_do_not_wait_behind_trades() {
    // 20,000 trades a second on a line that takes about 2,000 of them. All values and books
    // are 17 KB, so half of the line needs a third of a second for them.
    let got = on_a_slow_line(100, 550);
    assert!(got.oldest < 300, "{} ticks late", got.oldest);
    assert!(got.trades > 10_000, "{} trades", got.trades);
    assert!(
        got.gaps > 0 && got.gaps < got.trades / 5,
        "{} gaps",
        got.gaps
    );
    // Values and books alone are too many too.
    let got = on_a_slow_line(100, 150);
    assert!(got.oldest < 1_000, "{} ticks late", got.oldest);
    assert!(got.trades > 2_000, "{} trades", got.trades);
}

/// A connection for private data to a hub that has more of it than any line takes. `PRIVATE`
/// is its instrument.
fn endless_private(poll: &mio::Poll) -> Private {
    let hub = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = hub.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = hub.accept().unwrap();
        let mut frames = Vec::new();
        let info = HubInfo {
            run_id: 7,
            known_token: true,
        };
        encode_login_ack_with_hub(&mut frames, 1, 1, true, info);
        encode_path_info(&mut frames, PRIVATE, "PRIV.ALICE.A1.POS_X");
        // Until the test has ended.
        while stream.write_all(&frames).is_ok() {
            frames.clear();
            encode_kv_batch(&mut frames, PRIVATE, 5, 0, &[(KEY_LAST, 1)]);
        }
    });
    let mut private = Private::new("alice", Instant::now());
    let owner = crate::quota::Owner::User("alice".into());
    let place = crate::quota::PrivatePlaces::default().take(owner, &settings());
    let run = HubRun { address, id: 7 };
    private
        .connect(Some(run), place.ok().unwrap(), poll.registry(), 1)
        .unwrap();
    // Room for more than one turn.
    private.set_buffer(4 * SOFT_LIMIT);
    private
}

const PRIVATE: InstrumentId = 90;

#[test]
fn private_and_public_data_share_a_slow_line() {
    let mut bench = open_bench();
    let _ws = subscribed(&mut bench, CLASS_ALL);
    let store = bench.store();
    let poll = mio::Poll::new().unwrap();
    let client = bench.server.only_client();
    client.output = crate::wire::Output::default();
    client.private = Some(endless_private(&poll));
    let (mut frames, mut slow) = (Frames::default(), SlowLine::default());
    let trade = crate::client::trade_frame(1, 1, 5, &hw_types::TradePayload::default());
    let (mut private, mut public) = (0, 0);
    let mut chunk = vec![0; SOFT_LIMIT];
    let deadline = Instant::now() + Duration::from_secs(30);
    // 15 seconds in ticks of 5 ms.
    for _ in 0..3_000 {
        let is_turn = !client.owes_public && client.output.pending() < SOFT_LIMIT / 2;
        while is_turn && Instant::now() < deadline {
            // On a busy computer the hub of this test can be late, and that is no unfair share.
            if client.private.as_ref().unwrap().waiting(&mut chunk) == SOFT_LIMIT {
                break;
            }
            std::thread::sleep(Duration::from_micros(100));
        }
        client.wake_private();
        client.serve_private(Instant::now()).unwrap();
        for _ in 0..100 {
            client.trade(1, 5, &trade);
        }
        let mut source = crate::client::Source {
            store: &store,
            frames: &mut frames,
        };
        client.queue_due(&mut source, Instant::now());
        client.output.seal();
        slow.room = 400;
        client.output.write_to(&mut slow).unwrap();
        for msg in slow.take() {
            private += usize::from(matches!(msg, ServerMsg::KvBatch { inst: PRIVATE, .. }));
            public += usize::from(matches!(msg, ServerMsg::Trade { .. }));
        }
    }
    // About half of the line each, in bytes.
    let mut frame = Vec::new();
    encode_kv_batch(&mut frame, PRIVATE, 5, 0, &[(KEY_LAST, 1)]);
    let (private, public) = (private * frame.len(), public * trade.len());
    assert!(
        2 * private < 3 * public && 2 * public < 3 * private,
        "{private} bytes private and {public} public"
    );
}
