//! What clients see when the hub, a book or a connection stops in the middle.

use hw_proto::encode_heartbeat;
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::stream_class::{CLASS_BOOK, CLASS_KV};

use super::clients::Ws;
use super::ticks::{logged_in, Bench};
use super::*;
use crate::client::{Login, SOFT_LIMIT};
use crate::trades::HARD_LIMIT;

pub(super) const ONE: &str = "A.B";

pub(super) fn open_bench() -> Bench {
    let settings = Settings {
        allow_anonymous: true,
        ..settings()
    };
    let bench = Bench::new(settings, None);
    bench.store().apply(0, &path(1, ONE), 10).unwrap();
    bench
}

fn part(place: u8, price: i64) -> ServerMsg {
    ServerMsg::BookDelta {
        inst: 1,
        seq: 1,
        rpt_seq: 1,
        decimals: 2,
        ops: vec![level(book_action::NEW, place, price)],
    }
}

fn bids(msg: &ServerMsg) -> Option<Vec<i64>> {
    match msg {
        ServerMsg::BookSnap { bids, .. } => Some(bids.iter().map(|b| b.0).collect()),
        _ => None,
    }
}

/// The first book of a new client that has `patience` for it.
fn first_book(bench: &mut Bench) -> Option<Vec<i64>> {
    bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_BOOK, ONE);
        std::thread::sleep(Duration::from_millis(800));
        ws.send(|b| encode_heartbeat(b, 7));
        ws.find(|msg| match msg {
            ServerMsg::Heartbeat { ts_ns: 7 } => Some(None),
            msg => bids(msg).map(Some),
        })
    })
}

#[test]
fn a_book_that_the_lost_hub_left_in_the_middle_is_never_served_as_whole() {
    let mut bench = open_bench();
    let store = bench.store();
    store.apply(0, &part(0, 100), 11).unwrap();
    bench.tick();
    store.mark_stale(12);
    // Also not once the hub is back, as long as it has not sent this book again.
    store.books.hear(Instant::now() + Duration::from_secs(2));
    assert_eq!(first_book(&mut bench), None);
    // The hub is back and still in the same run. It sends the whole book.
    let whole = ServerMsg::BookSnap {
        inst: 1,
        seq: 2,
        decimals: 2,
        bids: vec![(101, 1, 1), (99, 1, 1)],
        asks: vec![],
    };
    store.apply(0, &whole, 13).unwrap();
    assert_eq!(first_book(&mut bench), Some(vec![101, 99]));
}

#[test]
fn a_thread_that_fell_behind_does_not_take_a_half_book_for_whole() {
    let mut bench = open_bench();
    let store = bench.store();
    let mut ws = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_BOOK, ONE);
        ws
    });
    for _ in 0..LIMITS.ring + 10 {
        store.apply(0, &values(1, &[(KEY_BID, 1)]), 11).unwrap();
    }
    store.apply(0, &part(0, 100), 12).unwrap();
    for _ in 0..20 {
        bench.tick();
    }
    assert_eq!(bench.shared.counters.overruns.get(), 1);
    store.apply(flags::LAST_IN_TXN, &part(1, 99), 13).unwrap();
    assert_eq!(bench.during(|_| ws.find(bids)), [100, 99]);
}

#[test]
fn a_thread_that_starts_in_the_middle_of_an_update_waits_for_its_end() {
    let mut bench = open_bench();
    // A new run of the hub: its first records are there before the thread looks.
    let store = bench.shared.replace_store();
    store.apply(0, &path(1, ONE), 10).unwrap();
    store.apply(0, &part(0, 100), 11).unwrap();
    bench.tick();
    let first = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_BOOK, ONE);
        std::thread::sleep(Duration::from_millis(100));
        store.apply(flags::LAST_IN_TXN, &part(1, 99), 13).unwrap();
        ws.find(bids)
    });
    assert_eq!(first, [100, 99]);
}

#[test]
fn a_closed_instrument_says_so_and_whether_it_is_stale() {
    let mut bench = open_bench();
    let store = bench.store();
    let closed = flags::DELETED | flags::LAST_IN_TXN;
    let mut first = |frame_flags| {
        store
            .apply(frame_flags, &values(1, &[(KEY_BID, 0)]), 11)
            .unwrap();
        bench.during(|address| {
            let mut ws = logged_in(address, "any");
            ws.subscribe(1, CLASS_KV, ONE);
            ws.find(|msg| match msg {
                ServerMsg::KvBatch { flags, .. } => Some(flags & (flags::STALE | flags::DELETED)),
                _ => None,
            })
        })
    };
    assert_eq!(first(0), 0);
    assert_eq!(first(closed), flags::DELETED);
    assert_eq!(first(closed | flags::STALE), flags::DELETED | flags::STALE);
    // A trade of a closed and stale instrument is stale, too.
    let mut reader = store.ring.reader();
    let trade = ServerMsg::Trade {
        inst: 1,
        seq: 1,
        ts_venue: 5,
        trade_id: 1,
        price: 1,
        qty: 1,
        aggressor_side: 1,
        decimals: 2,
    };
    store.apply(0, &trade, 12).unwrap();
    let hw_ring::ReadOutcome::Record(slot) = reader.try_read() else {
        panic!("no record");
    };
    assert_eq!(slot.hdr.flags & flags::STALE, flags::STALE);
}

#[test]
fn an_outage_of_the_hub_is_told_once() {
    let hub = Hub::start("127.0.0.1:0", &["TEST.BOARD.ONE"]);
    hub.value("TEST.BOARD.ONE", KEY_BID, 1);
    let program = Program::start(hub.addr, "public");
    wait_for("ready", || program.shared.is_ready());
    let store = program.shared.store();
    let mut reader = store.ring.reader();
    drop(hub);
    wait_for("stale values", || status_of(&store, 1) == STALE);
    // Several attempts to connect fail meanwhile.
    std::thread::sleep(Duration::from_millis(2_500));
    let mut told = 0;
    while let hw_ring::ReadOutcome::Record(slot) = reader.try_read() {
        told += u32::from(slot.as_status().is_some());
    }
    assert_eq!(told, 1);
}

#[test]
fn who_logs_in_during_an_outage_hears_of_it() {
    let mut bench = open_bench();
    bench.shared.set_connected(false);
    let status = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.send(|b| encode_heartbeat(b, 7));
        ws.find(|msg| match msg {
            ServerMsg::Status {
                inst: 0, status, ..
            } => Some(Some(*status)),
            ServerMsg::Heartbeat { ts_ns: 7 } => Some(None),
            _ => None,
        })
    });
    assert_eq!(status, Some(SourceStatus::Stale));
}

/// Fill the output of a client that does not read, until more than `limit` waits.
pub(super) fn crowd(bench: &mut Bench, limit: usize) {
    while bench.server.only_client().output.pending() < limit {
        bench.server.only_client().output.batch.extend(filler());
        bench.tick();
    }
}

fn crowded(bench: &mut Bench) -> Ws {
    let ws = bench.during(|address| {
        let mut ws = logged_in(address, "any");
        ws.subscribe(1, CLASS_BOOK, ONE);
        ws
    });
    crowd(bench, HARD_LIMIT);
    ws
}

/// Many small frames that a test can skip.
fn filler() -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() < SOFT_LIMIT {
        encode_heartbeat(&mut bytes, 1);
    }
    bytes
}

#[test]
fn a_client_with_books_only_hears_of_a_loss_that_found_no_room() {
    let mut bench = open_bench();
    let mut ws = crowded(&mut bench);
    bench.store().mark_stale(12);
    bench.tick();
    let status = bench.during(|_| {
        ws.send(|b| encode_heartbeat(b, 7));
        loop {
            match ws.next() {
                ServerMsg::Status {
                    inst: 0, status, ..
                } => return Some(status),
                // All that waited is written with the first answer. Then there is room.
                ServerMsg::Heartbeat {
                    ts_ns: mark @ 7..=8,
                } => {
                    ws.send(|b| encode_heartbeat(b, mark + 1));
                }
                ServerMsg::Heartbeat { ts_ns: 9 } => return None,
                _ => {}
            }
        }
    });
    assert_eq!(status, Some(SourceStatus::Stale));
}

/// The statuses that a crowded client gets once it reads.
fn told(bench: &mut Bench, ws: &mut Ws) -> Vec<(InstrumentId, SourceStatus)> {
    bench.during(|_| {
        ws.send(|b| encode_heartbeat(b, 7));
        let mut told = Vec::new();
        loop {
            match ws.next() {
                ServerMsg::Status { inst, status, .. } => told.push((inst, status)),
                ServerMsg::Heartbeat {
                    ts_ns: mark @ 7..=8,
                } => {
                    ws.send(|b| encode_heartbeat(b, mark + 1));
                }
                ServerMsg::Heartbeat { ts_ns: 9 } => return told,
                _ => {}
            }
        }
    })
}

#[test]
fn what_found_no_room_is_told_once_and_in_order() {
    let mut bench = open_bench();
    let mut ws = crowded(&mut bench);
    let client = bench.server.only_client();
    let (online, stale) = (SourceStatus::Online, SourceStatus::Stale);
    for (inst, status) in [(1, stale), (0, stale), (1, online)] {
        client.status(5, inst, status);
    }
    assert_eq!(told(&mut bench, &mut ws), [(0, stale), (1, online)]);
}

#[test]
fn nothing_is_told_later_of_what_the_client_may_no_longer_see() {
    let mut bench = open_bench();
    let mut ws = crowded(&mut bench);
    let client = bench.server.only_client();
    client.status(5, 1, SourceStatus::Stale);
    client.status(5, 0, SourceStatus::Stale);
    let hash = hw_access::sha256_hex(b"any");
    let rules = format!(
        "version = 1\ndefault = 'hide'\n[[user]]\nname = 'any'\ntoken_sha256 = ['{hash}']\nshow = ['OTHER.*']\n"
    );
    let token = hw_access::TokenHash::of("any");
    let policy = hw_access::AccessPolicy::from_text(&rules).unwrap();
    client.login = Some(Login {
        identity: policy.login(&token).unwrap(),
        token,
    });
    assert_eq!(client.hide_instruments().len(), 1);
    assert_eq!(told(&mut bench, &mut ws), [(0, SourceStatus::Stale)]);
}

#[test]
fn a_client_that_is_not_read_is_not_silent() {
    let mut bench = open_bench();
    let _ws = crowded(&mut bench);
    let later = Instant::now() + Duration::from_secs(61);
    let client = bench.server.only_client();
    while client.output.pending() < HARD_LIMIT {
        client.output.batch.extend(filler());
    }
    // It took some of its output all the time, so that is no reason.
    client.took_output(later);
    client.flush(later).unwrap();
    assert_eq!(client.closed_for(), None);
}

#[test]
fn values_say_stale_as_long_as_the_hub_does() {
    // The status alone changes: nothing else of the record does, and it stays closed.
    let store = Store::new(LIMITS);
    store.apply(0, &path(1, ONE), 10).unwrap();
    store
        .apply(flags::DELETED, &values(1, &[(KEY_BID, 1)]), 11)
        .unwrap();
    store.mark_stale(12);
    let record = store.lvc.read(1).unwrap();
    assert!(record.is_closed());
    assert_eq!(record.get_slot(KEY_SRC_STATUS), Some(1));
}

#[test]
fn parts_from_before_a_whole_book_do_not_change_it() {
    let store = Store::new(LIMITS);
    store.apply(0, &path(1, ONE), 10).unwrap();
    let whole = |seq, price| ServerMsg::BookSnap {
        inst: 1,
        seq,
        decimals: 2,
        bids: vec![(price, 1, 1)],
        asks: vec![],
    };
    let part = |seq, price| ServerMsg::BookDelta {
        inst: 1,
        seq,
        rpt_seq: 1,
        decimals: 2,
        ops: vec![level(book_action::NEW, 0, price)],
    };
    let bids = || levels(&store.lvc.read_book(1).unwrap()).0;
    // After a loss the hub sends its newest book, and then what it still had to send.
    store.apply(0, &whole(20, 100), 11).unwrap();
    for seq in [18, 20] {
        store.apply(flags::LAST_IN_TXN, &part(seq, 90), 12).unwrap();
        assert_eq!(bids(), [100], "{seq}");
    }
    store.apply(flags::LAST_IN_TXN, &part(21, 101), 13).unwrap();
    assert_eq!(bids(), [101, 100]);
}
