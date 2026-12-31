//! A running gateway, driven over TCP.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hw_gateway::{
    GatewayConfig, GatewayServer, RbacConfig, RbacMode, RbacPolicy, RoleConfig, Timeouts,
    TokenConfig,
};
use hw_lvc::{InstrumentRegistry, Lvc};
use hw_proto::{
    decode_hub_info, decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes,
    encode_unsubscribe, peek_frame, HubInfo, MsgType, ProtoError, ServerMsg,
};
use hw_ring::BroadcastRing;
use hw_types::keys::{KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_OFFER, KEY_OFFERDEPTH, KEY_SRC_STATUS};
use hw_types::{
    book_action, flags, stream_class, BookLevelOp, BusSlot, InstrumentClass, InstrumentId, Names,
    SourceId, SourceStatus,
};
use socket2::SockRef;

#[path = "sessions/books.rs"]
mod books;

const PATH: &str = "MOEX.TQBR.TEST";

struct Gateway {
    addr: SocketAddr,
    inst: InstrumentId,
    lvc: Arc<Lvc>,
    registry: Arc<InstrumentRegistry>,
    ring: Arc<BroadcastRing>,
    shutdown: Arc<AtomicBool>,
    worker: Option<JoinHandle<std::io::Result<()>>>,
}

impl Gateway {
    fn start() -> Self {
        Self::with_limits(16, 1024)
    }

    fn with_limits(max_sessions: usize, ring_capacity: usize) -> Self {
        Self::with_policy(max_sessions, ring_capacity, RbacPolicy::open())
    }

    fn with_policy(max_sessions: usize, ring_capacity: usize, rbac: RbacPolicy) -> Self {
        Self::with_capacity(max_sessions, ring_capacity, rbac, 64)
    }

    fn with_capacity(
        max_sessions: usize,
        ring_capacity: usize,
        rbac: RbacPolicy,
        instruments: usize,
    ) -> Self {
        let timeouts = Timeouts::default();
        Self::with_timeouts(max_sessions, ring_capacity, rbac, instruments, timeouts)
    }

    /// Give up on clients after `limit`.
    fn with_patience(max_sessions: usize, limit: Duration) -> Self {
        let timeouts = Timeouts {
            login: limit,
            unread_output: limit,
        };
        Self::with_timeouts(max_sessions, 1024, RbacPolicy::open(), 64, timeouts)
    }

    fn with_timeouts(
        max_sessions: usize,
        ring_capacity: usize,
        rbac: RbacPolicy,
        instruments: usize,
        timeouts: Timeouts,
    ) -> Self {
        let lvc = Lvc::new(instruments);
        let registry = InstrumentRegistry::new(instruments);
        let inst = registry
            .get_or_register(PATH, SourceId::System, InstrumentClass::Unknown)
            .expect("valid path");
        let ring = BroadcastRing::new(ring_capacity);
        let cfg = GatewayConfig {
            bind_addr: "127.0.0.1:0".parse().expect("address"),
            max_sessions,
            heartbeat_ms: 1000,
            rbac,
        };
        let server = GatewayServer::new(cfg, Arc::clone(&lvc), Arc::clone(&registry), &ring)
            .with_timeouts(timeouts);
        let shutdown = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&shutdown);
        let (tx, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || server.run(stop, Some(tx)));
        let addr = rx.recv().expect("gateway bound");
        Self {
            addr,
            inst,
            lvc,
            registry,
            ring,
            shutdown,
            worker: Some(worker),
        }
    }

    /// As the hub does, which numbers a record before it stores it.
    fn publish(&self, mut slot: BusSlot) {
        slot.hdr.seq = self.ring.latest_seq() + 1;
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
    /// Connect and log in.
    fn connect(gateway: &Gateway) -> Self {
        let mut client = Self::connect_only(gateway);
        client.login("token", true);
        client
    }

    fn connect_only(gateway: &Gateway) -> Self {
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

    fn login(&mut self, token: &str, accepted: bool) {
        let mut buf = Vec::new();
        encode_login(&mut buf, token, "client");
        self.send(&buf);
        assert!(matches!(self.next(), ServerMsg::LoginAck { ok, .. } if ok == accepted));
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
            self.receive();
        }
    }

    /// Read what is there, or wait a moment for it.
    fn receive(&mut self) {
        let mut chunk = [0u8; 4096];
        match self.stream.read(&mut chunk) {
            Ok(0) => panic!("connection closed"),
            Ok(n) => self.received.extend_from_slice(&chunk[..n]),
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => panic!("read failed: {e}"),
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

    /// Expect one batch with these values, in the order of their keys.
    fn expect_values(&mut self, expected: &[i64]) {
        match self.next() {
            ServerMsg::KvBatch { pairs, .. } => {
                let values: Vec<i64> = pairs.iter().map(|&(_, value)| value).collect();
                assert_eq!(values, expected);
            }
            other => panic!("expected KvBatch, got {other:?}"),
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
    let mut client = Client::connect_only(&gateway);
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
fn a_client_of_values_sees_a_side_become_empty() {
    let gateway = Gateway::start();
    let keys = [KEY_BID, KEY_OFFER, KEY_BIDDEPTH, KEY_OFFERDEPTH];
    let mask = keys.iter().fold(0, |mask, key| mask | 1 << key);
    let book = |ops: &[BookLevelOp]| {
        BusSlot::book_delta(SourceId::System, gateway.inst, 1, 2, 0, 2, 1, ops)
    };
    let new = book_action::NEW;
    gateway.publish(book(&[level(0, new, 0, 100), level(1, new, 0, 101)]));

    for throttle_ms in [0, 20] {
        gateway.publish(book(&[level(1, new, 0, 101)]));
        let mut client = Client::connect(&gateway);
        client.subscribe(mask, stream_class::CLASS_KV, throttle_ms, PATH);
        client.expect_ack(1);
        client.expect_path();
        client.expect_values(&[100, 101, 1, 1]);
        gateway.publish(book(&[level(1, book_action::DELETE, 0, 101)]));
        client.expect_values(&[100, 0, 1, 0]);

        // The same in the first values of a client that comes later.
        let mut late = Client::connect(&gateway);
        late.subscribe(mask, stream_class::CLASS_KV, throttle_ms, PATH);
        late.expect_ack(1);
        late.expect_path();
        late.expect_values(&[100, 0, 1, 0]);
    }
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

impl Client {
    /// Header flags and payload of the next frame of a type.
    fn next_raw(&mut self, wanted: MsgType) -> (u8, Vec<u8>) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            while let Ok((used, msg_type, flags, payload)) = peek_frame(&self.received) {
                let payload = payload.to_vec();
                self.received.drain(..used);
                if msg_type == wanted {
                    return (flags, payload);
                }
            }
            assert!(Instant::now() < deadline, "no {wanted:?}");
            let mut chunk = [0; 4096];
            match self.stream.read(&mut chunk) {
                Ok(count) => self.received.extend_from_slice(&chunk[..count]),
                Err(e) => assert!(matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut
                )),
            }
        }
    }
}

#[test]
fn the_end_of_a_book_update_is_marked() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    client.subscribe(0, stream_class::CLASS_BOOK, 0, PATH);
    client.expect_ack(1);
    for slot_flags in [0, flags::LAST_IN_TXN] {
        gateway.publish(BusSlot::book_delta(
            SourceId::System,
            gateway.inst,
            1,
            2,
            slot_flags,
            3,
            1,
            &[level(0, book_action::NEW, 0, 95)],
        ));
    }
    let mut next = || client.next_raw(MsgType::BookDelta).0;
    assert_eq!([next(), next()], [0, flags::LAST_IN_TXN]);
    gateway.stop();
}

#[test]
fn a_login_tells_the_run_and_whether_the_token_is_known() {
    let (gateway, _) = restricted_gateway();
    let info = |token: &str| -> HubInfo {
        let mut client = Client::connect_only(&gateway);
        let mut out = Vec::new();
        encode_login(&mut out, token, "test");
        client.send(&out);
        decode_hub_info(&client.next_raw(MsgType::LoginAck).1).expect("hub info")
    };
    let (known, unknown) = (info("desk"), info("other"));
    assert_eq!((known.known_token, unknown.known_token), (true, false));
    assert!(known.run_id > 0);
    assert_eq!(known.run_id, unknown.run_id);
    gateway.stop();
    assert!(!RbacPolicy::open().knows_token("desk"));
}

#[test]
fn a_reader_that_fell_behind_is_told_and_resynced() {
    let gateway = Gateway::with_limits(16, 4);
    let mut client = Client::connect(&gateway);
    let classes = stream_class::CLASS_KV | stream_class::CLASS_NAMES;
    client.subscribe(1 << KEY_LAST, classes, 0, PATH);
    client.expect_ack(1);
    client.expect_path();
    // The record that says so is one of those that are lost.
    let names = Names {
        code: "T.1".into(),
        ..Names::default()
    };
    assert!(gateway.registry.set_names(gateway.inst, names.clone()));
    // The worker sleeps up to 1 ms between two polls, in which four slots are soon overwritten.
    for value in 1..=20_000 {
        gateway.publish(kv(&gateway, &[(KEY_LAST, value)]));
    }
    let (mut gap, mut named) = (false, false);
    loop {
        match client.next() {
            ServerMsg::Status { status, .. } => gap |= status == SourceStatus::Gap,
            ServerMsg::NameInfo { names: got, .. } => named |= got == names,
            ServerMsg::KvBatch { pairs, .. } if pairs == [(KEY_LAST, 20_000)] => break,
            ServerMsg::KvBatch { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(gap && named, "gap: {gap}, names: {named}");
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
        let mut third = Client::connect_only(&gateway);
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

const PRIVATE_PATH: &str = "PRIV.DESK.CASH";

/// Knows the tokens `desk`, which may read `PRIV.*`, and `guest`, which may not.
fn restricted_gateway() -> (Gateway, InstrumentId) {
    let token = |name: &str, roles: Vec<String>| TokenConfig {
        token: Some(name.into()),
        token_sha256: None,
        principal: name.into(),
        roles,
    };
    let policy = RbacPolicy::from_config(&RbacConfig {
        mode: RbacMode::Enforced,
        allow_anonymous_market_data: false,
        scope_contrib_reads: true,
        access_file: None,
        roles: vec![RoleConfig {
            name: "private".into(),
            allow: vec!["PRIV.*".into()],
            deny: vec![],
        }],
        tokens: vec![
            token("desk", vec!["private".into()]),
            token("guest", vec![]),
        ],
    })
    .unwrap();
    let gateway = Gateway::with_policy(16, 1024, policy);
    let private = gateway
        .registry
        .get_or_register(PRIVATE_PATH, SourceId::System, InstrumentClass::Unknown)
        .expect("valid path");
    (gateway, private)
}

/// Publish one update per instrument and a source status, and let the worker handle them.
fn publish_to_all(gateway: &Gateway, instruments: &[InstrumentId]) {
    for &inst in instruments {
        let mut slot = kv(gateway, &[(KEY_LAST, 5)]);
        slot.hdr.inst = inst;
        gateway.publish(slot);
    }
    let online = SourceStatus::Online;
    gateway.publish(BusSlot::status(SourceId::System, 0, online, 0, 1, 2));
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn a_client_that_never_logged_in_receives_nothing() {
    // Open mode needs no valid token, but it does need a login.
    for gateway in [Gateway::start(), restricted_gateway().0] {
        let mut client = Client::connect_only(&gateway);
        for pattern in ["*", PATH, &format!("OB.{PATH}")] {
            client.subscribe(u128::MAX, stream_class::CLASS_ALL, 0, pattern);
            client.expect_ack(0);
        }
        publish_to_all(&gateway, &[gateway.inst]);
        client.ping(1);

        client.login("guest", true);
        client.subscribe(u128::MAX, stream_class::CLASS_KV, 0, PATH);
        client.expect_ack(1);
        gateway.stop();
    }
}

#[test]
fn a_rejected_client_receives_nothing() {
    let (gateway, _) = restricted_gateway();
    let mut client = Client::connect_only(&gateway);
    // Both frames at once, as the clients in this repository send them.
    let mut buf = Vec::new();
    encode_login(&mut buf, "wrong", "client");
    encode_subscribe_classes(&mut buf, 7, 0, u128::MAX, stream_class::CLASS_ALL, "*");
    client.send(&buf);
    assert!(matches!(
        client.next(),
        ServerMsg::LoginAck { ok: false, .. }
    ));
    client.expect_ack(0);
    publish_to_all(&gateway, &[gateway.inst]);
    client.ping(1);
    gateway.stop();
}

#[test]
fn a_rejected_second_login_ends_every_subscription() {
    // Throttled as well, so that an update is waiting when the login is rejected.
    for throttle_ms in [0, 1000] {
        let (gateway, private) = restricted_gateway();
        let mut client = Client::connect_only(&gateway);
        client.login("desk", true);
        client.subscribe(
            1 << KEY_LAST,
            stream_class::CLASS_KV,
            throttle_ms,
            PRIVATE_PATH,
        );
        client.expect_ack(1);
        assert!(matches!(client.next(), ServerMsg::PathInfo { .. }));
        if throttle_ms > 0 {
            let mut slot = kv(&gateway, &[(KEY_LAST, 1)]);
            slot.hdr.inst = private;
            gateway.publish(slot);
        }
        client.login("wrong", false);
        publish_to_all(&gateway, &[gateway.inst, private]);
        std::thread::sleep(Duration::from_millis(u64::from(throttle_ms)));
        client.ping(1);
        gateway.stop();
    }
}

#[test]
fn a_second_login_keeps_only_what_it_covers() {
    let (gateway, private) = restricted_gateway();
    let mut client = Client::connect_only(&gateway);
    client.login("desk", true);
    client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, "*");
    client.expect_ack(2);
    for _ in 0..2 {
        assert!(matches!(client.next(), ServerMsg::PathInfo { .. }));
    }
    client.login("guest", true);
    publish_to_all(&gateway, &[private, gateway.inst]);
    assert!(matches!(client.next(), ServerMsg::KvBatch { inst, .. } if inst == gateway.inst));
    assert!(matches!(client.next(), ServerMsg::Status { .. }));
    client.ping(1);
    gateway.stop();
}

#[test]
fn requests_wait_while_the_client_does_not_read() {
    const FRAME_LEN: usize = 14;
    // Far more than the socket buffers of both sides and the gateway's queue can hold.
    const TOO_MUCH: usize = 64 * 1024 * 1024;
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    client.stream.set_nonblocking(true).expect("nonblocking");
    let mut frames = Vec::new();
    for ts_ns in 0..4096 {
        encode_heartbeat(&mut frames, ts_ns);
    }

    let mut sent = 0;
    let mut last_progress = Instant::now();
    while last_progress.elapsed() < Duration::from_secs(1) {
        assert!(sent < TOO_MUCH, "the gateway took {sent} bytes of requests");
        match client.stream.write(&frames[sent % frames.len()..]) {
            Ok(n) => {
                sent += n;
                last_progress = Instant::now();
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("send failed: {e}"),
        }
    }

    // Every request is answered once the client reads.
    client.stream.set_nonblocking(false).expect("blocking");
    let expected = sent / FRAME_LEN * FRAME_LEN;
    let mut answers = vec![0u8; expected];
    limit_reads(&client.stream, Duration::from_secs(10));
    client.stream.read_exact(&mut answers).expect("answers");
    for chunk in answers.chunks(frames.len()) {
        assert!(chunk == &frames[..chunk.len()], "wrong answer");
    }
    gateway.stop();
}

#[test]
fn a_client_that_never_reads_is_disconnected() {
    let gateway = Gateway::with_patience(16, Duration::from_secs(2));
    let mut stuck = Client::connect(&gateway);
    stuck.subscribe(0, stream_class::CLASS_TRADE, 0, PATH);
    let mut healthy = Client::connect(&gateway);
    let mut heartbeat = Vec::new();
    encode_heartbeat(&mut heartbeat, 1);
    let deadline = Instant::now() + Duration::from_secs(60);
    // Writing fails once the gateway has closed the connection.
    while stuck.stream.write_all(&heartbeat).is_ok() {
        assert!(Instant::now() < deadline, "still connected");
        for id in 0..1000 {
            gateway.publish(BusSlot::trade(
                SourceId::System,
                gateway.inst,
                1,
                2,
                100,
                5,
                id,
                1,
                2,
            ));
        }
        // The answer also proves that the worker is keeping up.
        healthy.ping(7);
    }
    healthy.ping(8);
    gateway.stop();
}

/// Publish `count` trades of `inst` in steps that the worker, proven by `healthy`, keeps up with.
fn publish_trades(gateway: &Gateway, healthy: &mut Client, inst: InstrumentId, count: u64) {
    for id in 0..count {
        let source = SourceId::System;
        gateway.publish(BusSlot::trade(source, inst, 1, 2, 100, 5, id, 1, 2));
        if id % 500 == 499 {
            healthy.ping(id);
        }
    }
}

/// A fault in an earlier version: every lost trade added two notices to the output of a client
/// that did not read, up to 22 MB in a hub of the default size.
#[test]
fn lost_trades_are_reported_once_and_before_the_next_trade() {
    // More than the socket buffers of both sides and the queue of the gateway hold.
    const TRADES: u64 = 150_000;
    let gateway = Gateway::with_patience(16, Duration::from_secs(600));
    let mut slow = Client::connect(&gateway);
    slow.subscribe(0, stream_class::CLASS_TRADE, 0, PATH);
    slow.expect_ack(1);
    slow.expect_path();
    let mut healthy = Client::connect(&gateway);
    publish_trades(&gateway, &mut healthy, gateway.inst, TRADES);

    // It catches up, and then gets trades again. No other data tells it that there was a loss.
    limit_reads(&slow.stream, Duration::from_millis(500));
    let mut chunk = vec![0u8; 256 * 1024];
    let mut bytes = std::mem::take(&mut slow.received);
    let mut read_all = |bytes: &mut Vec<u8>| {
        while let Ok(n) = slow.stream.read(&mut chunk) {
            assert!(n > 0, "disconnected");
            bytes.extend_from_slice(&chunk[..n]);
        }
    };
    read_all(&mut bytes);
    publish_trades(&gateway, &mut healthy, gateway.inst, 1);
    read_all(&mut bytes);

    let (mut used, mut trades, mut notices) = (0, Vec::new(), Vec::new());
    while let Ok((len, msg)) = decode_server_msg(&bytes[used..]) {
        used += len;
        match msg {
            ServerMsg::Trade { trade_id, .. } => trades.push(trade_id),
            ServerMsg::Status { inst, status, .. } => {
                assert_eq!(inst, gateway.inst);
                notices.push((trades.len(), status));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    let received = trades.len();
    assert!((received as u64) < TRADES, "nothing was lost");
    // Every hole in the trades has its two notices, at its place, and there are no others.
    let holes: Vec<_> = (1..received - 1)
        .filter(|&i| trades[i] != trades[i - 1] + 1)
        .collect();
    let mut expected = holes.clone();
    if trades[received - 2] != TRADES - 1 {
        expected.push(received - 1);
    }
    let notices_expected: Vec<_> = expected
        .iter()
        .flat_map(|&at| [(at, SourceStatus::SlowConsumer), (at, SourceStatus::Gap)])
        .collect();
    assert_eq!(notices, notices_expected);
    healthy.ping(8);
    gateway.stop();
}

#[test]
fn a_connection_without_a_login_is_closed_and_frees_its_place() {
    let limit = Duration::from_millis(500);
    let gateway = Gateway::with_patience(2, limit);
    let mut logged_in = Client::connect(&gateway);
    let started = Instant::now();
    let mut silent = Client::connect_only(&gateway);
    limit_reads(&silent.stream, Duration::from_secs(10));
    assert_eq!(silent.stream.read(&mut [0u8; 1]).expect("closed"), 0);
    assert!(started.elapsed() >= limit);
    // An idle client that did log in stays, and the free place can be used.
    logged_in.ping(1);
    let mut next = Client::connect(&gateway);
    next.ping(2);
    gateway.stop();
}

#[test]
fn requests_do_not_replace_the_login() {
    let gateway = Gateway::with_patience(2, Duration::from_millis(500));
    let mut client = Client::connect_only(&gateway);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut heartbeat = Vec::new();
    encode_heartbeat(&mut heartbeat, 1);
    while client.stream.write_all(&heartbeat).is_ok() {
        assert!(Instant::now() < deadline, "still connected");
        std::thread::sleep(Duration::from_millis(20));
    }
    gateway.stop();
}

#[test]
fn a_slow_reader_gets_the_answer_to_every_large_subscribe() {
    const INSTRUMENTS: usize = 20_000;
    const SUBSCRIBES: usize = 8;
    let gateway = Gateway::with_capacity(16, 1024, RbacPolicy::open(), INSTRUMENTS + 1);
    for i in 1..INSTRUMENTS {
        gateway
            .registry
            .get_or_register(
                &format!("MOEX.TQBR.TEST{i}"),
                SourceId::System,
                InstrumentClass::Unknown,
            )
            .expect("valid path");
    }
    let mut client = Client::connect(&gateway);
    for _ in 0..SUBSCRIBES {
        client.subscribe(0, stream_class::CLASS_KV, 0, "*");
    }
    std::thread::sleep(Duration::from_millis(300));
    // Decoded from one slice: `Client::next` moves the rest forward for every message.
    limit_reads(&client.stream, Duration::from_secs(10));
    let (mut acks, mut paths) = (0, 0);
    let mut chunk = vec![0u8; 256 * 1024];
    while paths < INSTRUMENTS * SUBSCRIBES {
        let n = client.stream.read(&mut chunk).expect("answers");
        assert!(n > 0, "disconnected after {paths} paths");
        client.received.extend_from_slice(&chunk[..n]);
        let mut used = 0;
        while let Ok((len, msg)) = decode_server_msg(&client.received[used..]) {
            used += len;
            match msg {
                ServerMsg::SubAck { resolved_count, .. } => {
                    assert_eq!(resolved_count, 20_000);
                    acks += 1;
                }
                ServerMsg::PathInfo { .. } => paths += 1,
                other => panic!("unexpected {other:?}"),
            }
        }
        client.received.drain(..used);
    }
    assert_eq!(acks, SUBSCRIBES);
    client.received.clear();
    limit_reads(&client.stream, Duration::from_millis(20));
    client.ping(1);
    gateway.stop();
}

/// A fault in an earlier version: the value `SRC_STATUS` only came with a snapshot.
#[test]
fn a_change_of_the_status_reaches_subscribers_as_a_value() {
    let status = |inst, status, scope| BusSlot::status(SourceId::System, inst, status, scope, 1, 2);
    for throttle in [0, 1] {
        let gateway = Gateway::start();
        gateway.publish(kv(&gateway, &[(KEY_LAST, 5)]));
        let mut client = Client::connect(&gateway);
        let keys = 1 << KEY_SRC_STATUS;
        client.subscribe(keys, stream_class::CLASS_KV, throttle, PATH);
        for (scope, state) in [
            (1, SourceStatus::Stale),
            (1, SourceStatus::Online),
            // `hw-core` marks the instruments itself and then sends one record for all.
            (0, SourceStatus::Stale),
        ] {
            let inst = if scope == 0 { 0 } else { gateway.inst };
            if scope == 0 {
                gateway.lvc.set_instrument_status(gateway.inst, 9, 9, state);
            }
            gateway.publish(status(inst, state, scope));
            let wanted = i64::from(state.as_u8());
            // `next` fails if it does not come.
            let is_stale = loop {
                if let ServerMsg::KvBatch {
                    pairs, flags: sent, ..
                } = client.next()
                {
                    if pairs == [(KEY_SRC_STATUS, wanted)] {
                        break sent & flags::STALE != 0;
                    }
                }
            };
            assert_eq!(is_stale, state == SourceStatus::Stale);
        }
        gateway.stop();
    }
}

/// `hw-core` sends the end of a holding once, but clients may come later.
#[test]
fn a_client_that_comes_later_hears_that_an_instrument_is_closed() {
    let gateway = Gateway::start();
    let flags_of_snapshot = || {
        let mut client = Client::connect(&gateway);
        client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, PATH);
        loop {
            if let ServerMsg::KvBatch { flags: sent, .. } = client.next() {
                break sent & (flags::STALE | flags::DELETED);
            }
        }
    };
    let mut closed = kv(&gateway, &[(KEY_LAST, 0)]);
    closed.hdr.flags |= flags::DELETED;
    gateway.publish(closed);
    assert_eq!(flags_of_snapshot(), flags::DELETED);
    let stale = SourceStatus::Stale;
    let slot = BusSlot::status(SourceId::System, gateway.inst, stale, 1, 1, 2);
    gateway.publish(slot);
    assert_eq!(flags_of_snapshot(), flags::DELETED | flags::STALE);
    gateway.publish(kv(&gateway, &[(KEY_LAST, 3)]));
    assert_eq!(flags_of_snapshot(), 0);
    gateway.stop();
}

#[test]
fn unsubscribe_ends_one_request_and_leaves_the_others() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    let subscribe = |client: &mut Client, req_id: u32, key: u16| {
        let mut buf = Vec::new();
        let kv = stream_class::CLASS_KV;
        encode_subscribe_classes(&mut buf, req_id, 0, 1 << key, kv, PATH);
        client.send(&buf);
        client.expect_ack(1);
        client.expect_path();
    };
    let unsubscribe = |client: &mut Client, req_id: u32| {
        let mut buf = Vec::new();
        encode_unsubscribe(&mut buf, req_id);
        client.send(&buf);
        client.ping(u64::from(req_id));
    };
    subscribe(&mut client, 1, KEY_BID);
    subscribe(&mut client, 2, KEY_OFFER);
    gateway.publish(kv(&gateway, &[(KEY_BID, 10), (KEY_OFFER, 11)]));
    client.expect_values(&[10, 11]);

    unsubscribe(&mut client, 1);
    gateway.publish(kv(&gateway, &[(KEY_BID, 20), (KEY_OFFER, 21)]));
    client.expect_values(&[21]);

    // Unknown ids change nothing.
    unsubscribe(&mut client, 9);
    unsubscribe(&mut client, 2);
    gateway.publish(kv(&gateway, &[(KEY_BID, 30), (KEY_OFFER, 31)]));
    client.ping(77);
    gateway.stop();
}

#[test]
fn starting_values_that_find_no_room_follow_later() {
    let instruments = 64;
    let gateway = Gateway::with_capacity(4, 1024, RbacPolicy::open(), instruments);
    gateway.publish(kv(&gateway, &[(KEY_BID, 10)]));
    let mut client = Client::connect(&gateway);
    // Many answers that the client does not read yet: far more than 1 MB.
    let requests: u32 = 40_000;
    let mut writer = client.stream.try_clone().expect("clone");
    let sender = std::thread::spawn(move || {
        let mut buf = Vec::new();
        for req_id in 0..requests {
            let kv = stream_class::CLASS_KV;
            encode_subscribe_classes(&mut buf, req_id, 0, 1 << KEY_BID, kv, PATH);
        }
        writer.write_all(&buf).expect("send");
    });
    std::thread::sleep(Duration::from_millis(300));
    let mut acks = 0;
    let mut values_after_last_ack = 0;
    while acks < requests || values_after_last_ack == 0 {
        match client.next() {
            ServerMsg::SubAck { .. } => {
                acks += 1;
                values_after_last_ack = 0;
            }
            ServerMsg::KvBatch { .. } => values_after_last_ack += 1,
            _ => {}
        }
    }
    sender.join().expect("sent");
    gateway.stop();
}

/// A fault in an earlier version: the system and the hub kept megabytes for a client, all of which
/// it had to read before a new value.
#[test]
fn a_client_that_falls_behind_gets_the_latest_values_and_others_get_all() {
    const VALUES: i64 = 100_000;
    // More than the system keeps, and less than the 768 KB at which values always wait.
    const FIRST: i64 = 26_000;
    const MOST: usize = 30_000;
    let gateway = Gateway::with_patience(16, Duration::from_secs(600));
    let mut slow = Client::connect(&gateway);
    let small = SockRef::from(&slow.stream).set_recv_buffer_size(32 * 1024);
    small.expect("buffer size");
    let mut healthy = Client::connect(&gateway);
    for client in [&mut slow, &mut healthy] {
        client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, PATH);
        client.expect_ack(1);
        client.expect_path();
    }
    for last in 1..=VALUES {
        publish_last(&gateway, gateway.inst, last);
        if last % 500 == 0 {
            for expected in last - 499..=last {
                healthy.expect_values(&[expected]);
            }
        }
        if last == FIRST {
            // Long enough to count as behind.
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    let (mut newest, mut count) = (0, 0);
    while newest < VALUES {
        if let ServerMsg::KvBatch { pairs, .. } = slow.next() {
            let last = pairs.iter().find(|(key, _)| *key == KEY_LAST);
            let last = last.expect("nothing else was asked for").1;
            assert!(last > newest, "{last} after {newest}");
            newest = last;
            count += 1;
        }
    }
    assert!(count < MOST, "{count} of {VALUES} values");
    gateway.stop();
}

/// `count` instruments that the gateway knows before anybody connects.
fn many(gateway: &Gateway, count: usize) -> Vec<InstrumentId> {
    let add = |number| {
        let path = format!("MOEX.TQBR.S{number:05}");
        let (source, class) = (SourceId::System, InstrumentClass::Unknown);
        let registered = gateway.registry.get_or_register(&path, source, class);
        registered.expect("valid path")
    };
    (0..count).map(add).collect()
}

/// Values of eight keys, all of them `number`.
fn eight_values(gateway: &Gateway, inst: InstrumentId, number: i64) -> BusSlot {
    let mut slot = kv(
        gateway,
        &std::array::from_fn::<_, 8, _>(|key| (u16::try_from(key).expect("small"), number)),
    );
    slot.hdr.inst = inst;
    slot
}

/// A fault in an earlier version: more than the system takes at once counted as falling behind.
#[test]
fn a_client_that_keeps_up_gets_every_change_of_a_burst() {
    const BURSTS: i64 = 10;
    let gateway = Gateway::with_capacity(4, 16 * 1024, RbacPolicy::open(), 2_000);
    let instruments = many(&gateway, 1_500);
    let mut client = Client::connect(&gateway);
    client.subscribe(u128::MAX, stream_class::CLASS_KV, 0, "MOEX.*");
    client.expect_ack(1_501);
    for burst in 0..BURSTS {
        // Each one changes twice.
        for number in [2 * burst, 2 * burst + 1] {
            for &inst in &instruments {
                gateway.publish(eight_values(&gateway, inst, number));
            }
        }
        let mut changes = 0;
        while changes < 2 * instruments.len() {
            if let ServerMsg::KvBatch { flags, .. } = client.next() {
                assert_eq!(flags & flags::SNAPSHOT, 0, "merged after {changes} changes");
                changes += 1;
            }
        }
    }
    gateway.stop();
}

/// A fault in an earlier version: stored values keep the large numbers of the run before, and what
/// came later with small numbers was left out for good.
#[test]
fn new_values_pass_after_a_restart_of_the_hub() {
    const COUNT: usize = 8_000;
    let gateway = Gateway::with_capacity(4, 32 * 1024, RbacPolicy::open(), COUNT + 8);
    let instruments = many(&gateway, COUNT);
    for &inst in &instruments {
        let mut old = eight_values(&gateway, inst, 1);
        old.hdr.seq = 5_000_000 + u64::from(inst);
        gateway.lvc.apply(&old);
    }
    let mut client = Client::connect(&gateway);
    client.subscribe(u128::MAX, stream_class::CLASS_KV, 0, "MOEX.*");
    let mut have = std::collections::HashMap::new();
    let mut wait_for = |client: &mut Client, number| {
        let deadline = Instant::now() + Duration::from_secs(20);
        while have.values().filter(|&&value| value == number).count() < COUNT {
            assert!(Instant::now() < deadline, "old values stay");
            if let ServerMsg::KvBatch { inst, pairs, .. } = client.next() {
                let last = pairs.iter().find(|(key, _)| *key == KEY_LAST);
                have.extend(last.map(|&(_, value)| (inst, value)));
            }
        }
    };
    // More than there is room for at once.
    wait_for(&mut client, 1);
    for &inst in &instruments {
        gateway.publish(eight_values(&gateway, inst, 2));
    }
    wait_for(&mut client, 2);
    gateway.stop();
}

/// Register an instrument as `hw-core` does when an adapter names it.
fn register(gateway: &Gateway, path: &str) -> InstrumentId {
    let (source, class) = (SourceId::System, InstrumentClass::Unknown);
    let registered = gateway.registry.get_or_register(path, source, class);
    let inst = registered.expect("valid path");
    let slot = BusSlot::path_reg(source, inst, path, class, 1).expect("short path");
    gateway.ring.publish(slot);
    inst
}

/// A fault in an earlier version: values waited until there was little to send, and with more
/// trades than a client reads that is never.
#[test]
fn values_reach_a_client_that_has_more_trades_than_it_reads() {
    const ROUNDS: i64 = 2_000;
    const READS: usize = 40;
    let gateway = Gateway::with_capacity(4, 16 * 1024, RbacPolicy::open(), 64);
    let instruments = many(&gateway, 50);
    let mut client = Client::connect(&gateway);
    let small = SockRef::from(&client.stream).set_recv_buffer_size(32 * 1024);
    small.expect("buffer size");
    let classes = stream_class::CLASS_KV | stream_class::CLASS_TRADE;
    client.subscribe(1 << KEY_BID, classes, 0, "MOEX.*");
    client.expect_ack(51);
    let (mut newest, mut trade_id) = (0, 0);
    let (mut trades, mut notices) = (0, 0);
    for round in 1..=ROUNDS {
        gateway.publish(kv(&gateway, &[(KEY_BID, round)]));
        for &inst in instruments.iter().cycle().take(4 * READS) {
            trade_id += 1;
            let source = SourceId::System;
            gateway.publish(BusSlot::trade(source, inst, 1, 2, 100, 1, trade_id, 1, 2));
        }
        for _ in 0..READS {
            match client.next() {
                ServerMsg::KvBatch { pairs, .. } => {
                    let bid = pairs.iter().find(|(key, _)| *key == KEY_BID);
                    let bid = bid.expect("nothing else was asked for").1;
                    assert!(bid >= newest, "{bid} after {newest}");
                    newest = bid;
                }
                ServerMsg::Trade { .. } => trades += 1,
                ServerMsg::Status { .. } => notices += 1,
                _ => {}
            }
        }
    }
    gateway.stop();
    // The client has read 4 MB, and at most 1 MB is queued before a value.
    assert!(newest > ROUNDS / 2, "the newest is of round {newest}");
    // Another fault: the notices of lost trades took the place of the trades.
    assert!(notices < trades / 2, "{notices} notices, {trades} trades");
}

fn publish_last(gateway: &Gateway, inst: InstrumentId, last: i64) {
    let mut slot = kv(gateway, &[(KEY_LAST, last)]);
    slot.hdr.inst = inst;
    gateway.publish(slot);
}

impl Client {
    fn expect_path_of(&mut self, inst: InstrumentId, path: &str) {
        let expected = ServerMsg::PathInfo {
            inst,
            path: path.to_owned(),
        };
        assert_eq!(self.next(), expected);
    }
}

#[test]
fn a_pattern_covers_instruments_that_are_registered_later() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    // Two requests want the first one, which is announced once.
    for pattern in ["moex.ropt.*", "MOEX.ROPT.NEW1"] {
        client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, pattern);
        client.expect_ack(0);
    }
    let first = register(&gateway, "MOEX.ROPT.NEW1");
    client.expect_path_of(first, "MOEX.ROPT.NEW1");
    publish_last(&gateway, first, 5);
    client.expect_values(&[5]);

    let other = register(&gateway, "MOEX.RFUD.NEW2");
    publish_last(&gateway, other, 6);
    // An adapter that starts again names its instruments again.
    register(&gateway, "MOEX.ROPT.NEW1");
    let third = register(&gateway, "MOEX.ROPT.NEW3");
    client.expect_path_of(third, "MOEX.ROPT.NEW3");
    publish_last(&gateway, third, 7);
    client.expect_values(&[7]);

    let mut buf = Vec::new();
    encode_unsubscribe(&mut buf, 7);
    client.send(&buf);
    client.ping(1);
    register(&gateway, "MOEX.ROPT.NEW4");
    publish_last(&gateway, first, 8);
    std::thread::sleep(Duration::from_millis(50));
    client.ping(2);
    gateway.stop();
}

#[test]
fn an_order_book_pattern_covers_later_instruments_too() {
    let gateway = Gateway::start();
    let mut client = Client::connect(&gateway);
    client.subscribe(u128::MAX, stream_class::CLASS_ALL, 0, "OB1.MOEX.ROPT.*");
    client.expect_ack(0);
    let inst = register(&gateway, "MOEX.ROPT.NEW");
    client.expect_path_of(inst, "MOEX.ROPT.NEW");
    let ops = [
        level(0, book_action::NEW, 0, 10),
        level(0, book_action::NEW, 1, 9),
    ];
    let slot = BusSlot::book_delta(SourceId::System, inst, 1, 2, 0, 1, 0, &ops);
    gateway.publish(slot);
    match client.next() {
        ServerMsg::BookDelta { ops, .. } => assert_eq!(ops.len(), 1),
        other => panic!("expected BookDelta, got {other:?}"),
    }
    gateway.stop();
}

#[test]
fn later_instruments_need_the_same_rights() {
    let (gateway, _) = restricted_gateway();
    let mut clients = ["desk", "guest", "desk"].map(|token| {
        let mut client = Client::connect_only(&gateway);
        client.login(token, true);
        client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, "PRIV.DESK.N*");
        client.expect_ack(0);
        client
    });
    clients[2].login("wrong", false);
    let inst = register(&gateway, "PRIV.DESK.NEW");
    publish_last(&gateway, inst, 5);
    let [desk, others @ ..] = &mut clients;
    desk.expect_path_of(inst, "PRIV.DESK.NEW");
    desk.expect_values(&[5]);
    for client in others {
        client.ping(1);
    }
    gateway.stop();
}

#[test]
fn a_registration_lost_in_an_overrun_is_noticed() {
    let gateway = Gateway::with_limits(16, 8);
    let mut client = Client::connect(&gateway);
    client.subscribe(1 << KEY_LAST, stream_class::CLASS_KV, 0, "MOEX.ROPT.*");
    client.expect_ack(0);
    // Without its record in the ring, as if that was overwritten.
    let inst = gateway
        .registry
        .get_or_register("MOEX.ROPT.NEW", SourceId::System, InstrumentClass::Unknown)
        .expect("valid path");
    // Far more records than the ring holds, faster than the worker looks.
    for last in 1..=20_000 {
        publish_last(&gateway, inst, last);
    }
    let mut has_path = false;
    loop {
        match client.next() {
            ServerMsg::PathInfo { inst: got, .. } => {
                assert!(got == inst && !has_path);
                has_path = true;
            }
            ServerMsg::KvBatch { pairs, .. } => {
                assert!(has_path);
                if pairs == [(KEY_LAST, 20_000)] {
                    break;
                }
            }
            ServerMsg::Status { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    gateway.stop();
}
