//! A running gateway, driven over TCP.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hw_gateway::{GatewayConfig, GatewayServer, RbacPolicy};
use hw_lvc::{InstrumentRegistry, Lvc};
use hw_proto::{
    decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes, MsgType,
    ProtoError, ServerMsg,
};
use hw_ring::BroadcastRing;
use hw_types::keys::{KEY_BID, KEY_LAST, KEY_OFFER};
use hw_types::{
    book_action, stream_class, BookLevelOp, BusSlot, InstrumentClass, InstrumentId, SourceId,
    SourceStatus,
};

const PATH: &str = "MOEX.TQBR.TEST";

struct Gateway {
    addr: SocketAddr,
    inst: InstrumentId,
    lvc: Arc<Lvc>,
    ring: Arc<BroadcastRing>,
    shutdown: Arc<AtomicBool>,
    worker: Option<JoinHandle<std::io::Result<()>>>,
}

impl Gateway {
    fn start() -> Self {
        Self::with_limits(16, 1024)
    }

    fn with_limits(max_sessions: usize, ring_capacity: usize) -> Self {
        let lvc = Lvc::new(64);
        let registry = InstrumentRegistry::new(64);
        let inst = registry
            .get_or_register(PATH, SourceId::System, InstrumentClass::Unknown)
            .expect("valid path");
        let ring = BroadcastRing::new(ring_capacity);
        let cfg = GatewayConfig {
            bind_addr: "127.0.0.1:0".parse().expect("address"),
            max_sessions,
            heartbeat_ms: 1000,
            rbac: RbacPolicy::open(),
        };
        let server = GatewayServer::new(cfg, Arc::clone(&lvc), registry, &ring);
        let shutdown = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&shutdown);
        let (tx, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || server.run(stop, Some(tx)));
        let addr = rx.recv().expect("gateway bound");
        Self {
            addr,
            inst,
            lvc,
            ring,
            shutdown,
            worker: Some(worker),
        }
    }

    fn publish(&self, slot: BusSlot) {
        self.lvc.apply(&slot);
        self.ring.publish(slot);
    }

    /// Stop the worker and fail if it panicked or returned an error.
    fn stop(mut self) {
        // ORDERING: a plain stop flag; `join` below synchronizes with the worker.
        self.shutdown.store(true, Ordering::Relaxed);
        let worker = self.worker.take().expect("running");
        worker.join().expect("no panic").expect("no error");
    }
}

fn limit_reads(stream: &TcpStream, limit: Duration) {
    stream.set_read_timeout(Some(limit)).expect("timeout");
    // CANCEL-SAFE: an option of a blocking socket; no future is dropped.
}

struct Client {
    stream: TcpStream,
    received: Vec<u8>,
}

impl Client {
    fn connect(gateway: &Gateway) -> Self {
        let stream = TcpStream::connect(gateway.addr).expect("connect");
        stream.set_nodelay(true).expect("nodelay");
        limit_reads(&stream, Duration::from_millis(20));
        Self {
            stream,
            received: Vec::new(),
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("send");
    }

    fn subscribe(&mut self, key_mask: u128, classes: u8, throttle_ms: u32, pattern: &str) {
        let mut buf = Vec::new();
        encode_subscribe_classes(&mut buf, 7, throttle_ms, key_mask, classes, pattern);
        self.send(&buf);
    }

    fn next(&mut self) -> ServerMsg {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match decode_server_msg(&self.received) {
                Ok((used, msg)) => {
                    self.received.drain(..used);
                    return msg;
                }
                Err(ProtoError::Incomplete) => {}
                Err(e) => panic!("bad frame from the gateway: {e}"),
            }
            assert!(Instant::now() < deadline, "no message from the gateway");
            let mut chunk = [0u8; 4096];
            match self.stream.read(&mut chunk) {
                Ok(0) => panic!("connection closed"),
                Ok(n) => self.received.extend_from_slice(&chunk[..n]),
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(e) => panic!("read failed: {e}"),
            }
        }
    }

    /// Prove that the gateway still answers and has sent nothing else before.
    fn ping(&mut self, ts_ns: u64) {
        let mut buf = Vec::new();
        encode_heartbeat(&mut buf, ts_ns);
        self.send(&buf);
        assert_eq!(self.next(), ServerMsg::Heartbeat { ts_ns });
    }

    fn expect_ack(&mut self, expected: u32) {
        match self.next() {
            ServerMsg::SubAck { resolved_count, .. } => assert_eq!(resolved_count, expected),
            other => panic!("expected SubAck, got {other:?}"),
        }
    }

    fn expect_path(&mut self) {
        assert!(matches!(self.next(), ServerMsg::PathInfo { path, .. } if path == PATH));
    }
}

fn level(side: u8, action: u8, level: u8, price: i64) -> BookLevelOp {
    BookLevelOp {
        price,
        qty: 1,
        num_orders: 1,
        side,
        action,
        level,
        _pad: 0,
    }
}

fn kv(gateway: &Gateway, pairs: &[(u16, i64)]) -> BusSlot {
    BusSlot::kv_update(
        SourceId::System,
        gateway.inst,
        InstrumentClass::Unknown,
        1,
        2,
        0,
        pairs,
    )
}

#[test]
fn patterns_with_multi_byte_characters_match_nothing() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    for pattern in [
        "\u{20ac}.X",
        "O\u{e9}5.X.*",
        "\u{1f600}\u{1f600}.*",
        "PRIV\u{20ac}.*",
        "",
    ] {
        client.subscribe(u128::MAX, stream_class::CLASS_ALL, 0, pattern);
        client.expect_ack(0);
    }
    client.ping(1);
    gateway.stop();
}

#[test]
fn malformed_frames_leave_the_session_usable() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    let truncated_login = [8, 0, 0, 0, MsgType::Login as u8, 0, 255, 255];
    let frames: [&[u8]; 5] = [
        &[0; 6],                                // a length below the header
        &[255; 6],                              // a length above the maximum
        &[6, 0, 0, 0, 0xEE, 0],                 // an unknown type
        &truncated_login,                       // a string longer than its frame
        &[6, 0, 0, 0, MsgType::Trade as u8, 0], // a message only servers send
    ];
    for (i, frame) in (0_u64..).zip(frames) {
        client.send(frame);
        // The gateway drops its whole input after a bad frame, so let it see this one alone.
        std::thread::sleep(Duration::from_millis(30));
        client.ping(i);
    }
    gateway.stop();
}

#[test]
fn frames_may_arrive_byte_by_byte() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    let mut buf = Vec::new();
    encode_login(&mut buf, "token", "client");
    encode_subscribe_classes(&mut buf, 7, 0, u128::MAX, stream_class::CLASS_KV, PATH);
    for byte in buf {
        client.send(&[byte]);
    }
    assert!(matches!(
        client.next(),
        ServerMsg::LoginAck { ok: true, .. }
    ));
    client.expect_ack(1);
    client.expect_path();
    gateway.stop();
}

#[test]
fn updates_are_filtered_by_key() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    client.subscribe(1 << KEY_BID, stream_class::CLASS_KV, 0, PATH);
    client.expect_ack(1);
    client.expect_path();
    gateway.publish(kv(&gateway, &[(KEY_OFFER, 9)]));
    gateway.publish(kv(&gateway, &[(KEY_OFFER, 9), (KEY_BID, 8)]));
    match client.next() {
        ServerMsg::KvBatch { pairs, seq, .. } => {
            assert_eq!(pairs, [(KEY_BID, 8)]);
            assert_eq!(seq, 2);
        }
        other => panic!("expected KvBatch, got {other:?}"),
    }
    client.ping(1);
    gateway.stop();
}

#[test]
fn a_throttled_session_gets_the_latest_value() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 50, PATH);
    client.expect_ack(1);
    client.expect_path();
    for value in 1..=500 {
        gateway.publish(kv(&gateway, &[(KEY_LAST, value)]));
    }
    let mut updates = 0;
    loop {
        match client.next() {
            ServerMsg::KvBatch { pairs, .. } => {
                updates += 1;
                if pairs == [(KEY_LAST, 500)] {
                    break;
                }
            }
            other => panic!("expected KvBatch, got {other:?}"),
        }
    }
    assert!(updates < 100, "{updates} updates were not conflated");
    gateway.stop();
}

#[test]
fn book_operations_are_clipped_to_the_requested_depth() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    client.subscribe(0, stream_class::CLASS_KV, 0, &format!("ob2.{PATH}"));
    client.expect_ack(1);
    client.expect_path();
    let change = book_action::CHANGE;
    let deep = [level(0, change, 2, 97), level(1, change, 5, 105)];
    let mixed = [
        level(0, change, 1, 98),
        level(0, change, 2, 96),
        level(1, book_action::CLEAR_SIDE, 9, 0),
    ];
    let keyed = [level(0, change, 0xFF, 95)];
    for ops in [&deep[..], &mixed, &keyed] {
        gateway.publish(BusSlot::book_delta(
            SourceId::System,
            gateway.inst,
            1,
            2,
            0,
            3,
            1,
            ops,
        ));
    }
    let mut seen = Vec::new();
    while seen.len() < 3 {
        match client.next() {
            // The book may have existed before the subscription was handled.
            ServerMsg::BookSnap { .. } => {}
            ServerMsg::BookDelta { ops, .. } => {
                seen.extend(ops.iter().map(|op| (op.price, op.level)))
            }
            other => panic!("expected book data, got {other:?}"),
        }
    }
    assert_eq!(seen, [(98, 1), (0, 9), (95, 0xFF)]);
    client.ping(1);
    gateway.stop();
}

#[test]
fn a_reader_that_fell_behind_is_told_and_resynced() {
    let gateway = Gateway::with_limits(16, 4);
    let mut client = Client::connect(&gateway);
    client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, PATH);
    client.expect_ack(1);
    client.expect_path();
    // The worker sleeps up to 1 ms between two polls, in which four slots are soon overwritten.
    for value in 1..=20_000 {
        gateway.publish(kv(&gateway, &[(KEY_LAST, value)]));
    }
    let mut gap = false;
    loop {
        match client.next() {
            ServerMsg::Status { status, .. } => gap |= status == SourceStatus::Gap,
            ServerMsg::KvBatch { pairs, .. } if pairs == [(KEY_LAST, 20_000)] => break,
            ServerMsg::KvBatch { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(gap, "no gap was reported");
    gateway.stop();
}

#[test]
fn a_connection_over_the_limit_is_closed() {
    let gateway = Gateway::with_limits(1, 1024);
    let mut first = Client::connect(&gateway);
    first.ping(1);
    let mut second = TcpStream::connect(gateway.addr).expect("connect");
    limit_reads(&second, Duration::from_secs(10));
    assert_eq!(second.read(&mut [0u8; 1]).expect("closed cleanly"), 0);
    // A place is free again once the first client leaves.
    drop(first);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut third = Client::connect(&gateway);
        limit_reads(&third.stream, Duration::from_secs(1));
        let mut buf = Vec::new();
        encode_heartbeat(&mut buf, 3);
        let answered = third.stream.write_all(&buf).is_ok()
            && matches!(third.stream.read(&mut [0u8; 14]), Ok(14));
        if answered {
            break;
        }
        assert!(Instant::now() < deadline, "the place was not freed");
    }
    gateway.stop();
}
