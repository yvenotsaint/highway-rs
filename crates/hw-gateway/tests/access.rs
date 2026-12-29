//! A running gateway whose access rules change while clients are connected.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hw_access::AccessPolicy;
use hw_gateway::rbac::sha256_hex;
use hw_gateway::{
    GatewayConfig, GatewayServer, RbacConfig, RbacMode, RbacPolicy, RoleConfig, Timeouts,
    TokenConfig,
};
use hw_lvc::{InstrumentRegistry, Lvc};
use hw_proto::{
    decode_hub_info, decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes,
    peek_frame, MsgType, ProtoError, ServerMsg,
};
use hw_ring::BroadcastRing;
use hw_types::keys::{KEY_BID, KEY_LAST, KEY_SRC_STATUS};
use hw_types::{
    book_action, flags, stream_class, BookLevelOp, BusSlot, InstrumentClass, InstrumentId, Names,
    SourceId, SourceStatus,
};

const SBER: &str = "MOEX.TQBR.SBER";
const SIH7: &str = "MOEX.RFUD.SIH7";
const CASH: &str = "PRIV.C001.A1.CASH_USD";
const VALUES: u128 = 1 << KEY_LAST | 1 << KEY_BID;
const ALL: u8 = stream_class::CLASS_ALL;
const KV: u8 = stream_class::CLASS_KV;

/// Rules in which the token of user `name` is `name`, and nothing is shown that no rule names.
fn rules(users: &[(&str, &str)]) -> RbacPolicy {
    let mut text = String::from(
        "version = 1\ndefault = 'hide'\n\
         [[group]]\nname = 'equities'\nshow = ['MOEX.*']\nhide = ['MOEX.RFUD.*']\n",
    );
    for (name, settings) in users {
        let hash = sha256_hex(name.as_bytes());
        text.push_str(&format!(
            "[[user]]\nname = '{name}'\ntoken_sha256 = ['{hash}']\n{settings}\n"
        ));
    }
    let policy = AccessPolicy::from_text(&text).expect("valid rules");
    RbacPolicy::from_access(Arc::new(policy))
}

const EVERYTHING: &str = "show = ['*']";
const STOCKS: &str = "show = ['MOEX.TQBR.*']";

struct Gateway {
    addr: SocketAddr,
    lvc: Arc<Lvc>,
    registry: Arc<InstrumentRegistry>,
    ring: Arc<BroadcastRing>,
    updates: Sender<RbacPolicy>,
    shutdown: Arc<AtomicBool>,
    worker: Option<JoinHandle<std::io::Result<()>>>,
}

impl Gateway {
    fn start(policy: RbacPolicy) -> Self {
        Self::with_ring(policy, 1024)
    }

    fn with_ring(policy: RbacPolicy, ring_capacity: usize) -> Self {
        let lvc = Lvc::new(64);
        let registry = InstrumentRegistry::new(64);
        let ring = BroadcastRing::new(ring_capacity);
        let cfg = GatewayConfig {
            bind_addr: "127.0.0.1:0".parse().expect("address"),
            max_sessions: 16,
            heartbeat_ms: 1000,
            rbac: policy,
        };
        let (updates, new_rules) = mpsc::channel();
        let server = GatewayServer::new(cfg, Arc::clone(&lvc), Arc::clone(&registry), &ring)
            .with_timeouts(Timeouts {
                login: Duration::from_secs(600),
                unread_output: Duration::from_secs(600),
            })
            .with_policy_updates(new_rules);
        let shutdown = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&shutdown);
        let (bound, addr) = mpsc::channel();
        let worker = std::thread::spawn(move || server.run(stop, Some(bound)));
        Self {
            addr: addr.recv().expect("gateway bound"),
            lvc,
            registry,
            ring,
            updates,
            shutdown,
            worker: Some(worker),
        }
    }

    fn change(&self, policy: RbacPolicy) {
        self.updates.send(policy).expect("the gateway runs");
    }

    fn register(&self, path: &str, source: SourceId) -> InstrumentId {
        self.registry
            .get_or_register(path, source, InstrumentClass::Unknown)
            .expect("valid path")
    }

    fn publish(&self, slot: BusSlot) {
        self.lvc.apply(&slot);
        self.ring.publish(slot);
    }

    fn value(&self, inst: InstrumentId, value: i64) {
        let (source, class) = (SourceId::System, InstrumentClass::Unknown);
        let pairs = [(KEY_LAST, value)];
        self.publish(BusSlot::kv_update(source, inst, class, 1, 2, 0, &pairs));
    }

    /// A value, a book change and a trade.
    fn tick(&self, inst: InstrumentId, price: i64) {
        self.value(inst, price);
        let op = BookLevelOp {
            price,
            qty: 1,
            num_orders: 1,
            side: 0,
            action: book_action::NEW,
            level: 0,
            _pad: 0,
        };
        let source = SourceId::System;
        self.publish(BusSlot::book_delta(source, inst, 1, 2, 0, 2, 1, &[op]));
        self.publish(BusSlot::trade(source, inst, 1, 2, price, 5, 1, 1, 2));
    }

    fn announce(&self, inst: InstrumentId, path: &str) {
        let (source, class) = (SourceId::System, InstrumentClass::Unknown);
        let slot = BusSlot::path_reg(source, inst, path, class, 1).expect("valid path");
        self.publish(slot);
    }

    fn stop(mut self) {
        // ORDERING: a plain stop flag; `join` below synchronizes with the worker.
        self.shutdown.store(true, Ordering::Relaxed);
        let worker = self.worker.take().expect("running");
        worker.join().expect("no panic").expect("no error");
    }
}

struct Client {
    stream: TcpStream,
    received: Vec<u8>,
    pings: u64,
}

impl Client {
    fn connect_only(gateway: &Gateway) -> Self {
        let stream = TcpStream::connect(gateway.addr).expect("connect");
        stream.set_nodelay(true).expect("nodelay");
        let limit = Some(Duration::from_millis(20));
        stream.set_read_timeout(limit).expect("timeout");
        // CANCEL-SAFE: an option of a blocking socket; no future is dropped.
        Self {
            stream,
            received: Vec::new(),
            pings: 0,
        }
    }

    fn connect(gateway: &Gateway, token: &str) -> Self {
        let mut client = Self::connect_only(gateway);
        assert!(client.login(token), "{token} is refused");
        client
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("send");
    }

    fn login(&mut self, token: &str) -> bool {
        let mut out = Vec::new();
        encode_login(&mut out, token, "client");
        self.send(&out);
        match self.next() {
            ServerMsg::LoginAck { ok, .. } => ok,
            other => panic!("expected LoginAck, got {other:?}"),
        }
    }

    /// The next message, or `None` if the gateway closed the connection.
    fn receive(&mut self) -> Option<ServerMsg> {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match decode_server_msg(&self.received) {
                Ok((used, msg)) => {
                    self.received.drain(..used);
                    return Some(msg);
                }
                Err(ProtoError::Incomplete) => {}
                Err(e) => panic!("bad frame from the gateway: {e}"),
            }
            assert!(Instant::now() < deadline, "no message from the gateway");
            let mut chunk = [0u8; 65536];
            match self.stream.read(&mut chunk) {
                Ok(0) => return None,
                Ok(n) => self.received.extend_from_slice(&chunk[..n]),
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(e) if e.kind() == ErrorKind::ConnectionReset => return None,
                Err(e) => panic!("read failed: {e}"),
            }
        }
    }

    fn next(&mut self) -> ServerMsg {
        self.receive().expect("connection closed")
    }

    /// All that the gateway sends until it closes the connection.
    fn until_closed(&mut self) -> Vec<ServerMsg> {
        std::iter::from_fn(|| self.receive()).collect()
    }

    /// Everything received up to now. Two heartbeats, one after the other, so that the second
    /// is answered in a later pass of the gateway than every change and record sent before.
    fn settle(&mut self) -> Vec<ServerMsg> {
        let mut seen = Vec::new();
        for _ in 0..2 {
            self.pings += 1;
            let ts_ns = self.pings;
            let mut out = Vec::new();
            encode_heartbeat(&mut out, ts_ns);
            self.send(&out);
            loop {
                match self.next() {
                    ServerMsg::Heartbeat { ts_ns: answer } if answer == ts_ns => break,
                    other => seen.push(other),
                }
            }
        }
        seen
    }

    fn request(&mut self, key_mask: u128, classes: u8, throttle_ms: u32, pattern: &str) {
        let mut out = Vec::new();
        encode_subscribe_classes(&mut out, 7, throttle_ms, key_mask, classes, pattern);
        self.send(&out);
    }

    /// Subscribe and return what follows.
    fn subscribe(&mut self, key_mask: u128, classes: u8, pattern: &str) -> Vec<ServerMsg> {
        self.request(key_mask, classes, 0, pattern);
        self.settle()
    }
}

fn resolved(messages: &[ServerMsg]) -> u32 {
    match messages.first() {
        Some(ServerMsg::SubAck { resolved_count, .. }) => *resolved_count,
        other => panic!("expected SubAck, got {other:?}"),
    }
}

fn paths(messages: &[ServerMsg]) -> Vec<&str> {
    fn path(msg: &ServerMsg) -> Option<&str> {
        match msg {
            ServerMsg::PathInfo { path, .. } => Some(path.as_str()),
            _ => None,
        }
    }
    let mut paths: Vec<&str> = messages.iter().filter_map(path).collect();
    paths.sort_unstable();
    paths
}

fn instrument_of(message: &ServerMsg) -> Option<InstrumentId> {
    match *message {
        ServerMsg::KvBatch { inst, .. }
        | ServerMsg::PathInfo { inst, .. }
        | ServerMsg::BookSnap { inst, .. }
        | ServerMsg::BookDelta { inst, .. }
        | ServerMsg::Trade { inst, .. }
        | ServerMsg::Status { inst, .. } => Some(inst),
        _ => None,
    }
}

fn about(messages: &[ServerMsg], inst: InstrumentId) -> Vec<&ServerMsg> {
    let is_about = |msg: &&ServerMsg| instrument_of(msg) == Some(inst);
    messages.iter().filter(is_about).collect()
}

fn stale(inst: InstrumentId) -> ServerMsg {
    ServerMsg::Status {
        source: SourceId::System.as_u16(),
        inst,
        status: SourceStatus::Stale,
    }
}

fn assert_stale_value(message: &ServerMsg, expected: InstrumentId) {
    match message {
        ServerMsg::KvBatch {
            inst,
            flags: frame_flags,
            pairs,
            ..
        } => {
            assert_eq!((*inst, *frame_flags), (expected, flags::STALE));
            assert_eq!(*pairs, [(KEY_SRC_STATUS, 1)]);
        }
        other => panic!("expected the stale value, got {other:?}"),
    }
}

#[test]
fn each_user_gets_exactly_their_paths() {
    let gateway = Gateway::start(rules(&[
        ("alice", "groups = ['equities']\nshow = ['PRIV.C001.*']"),
        ("bob", "show = ['MOEX.RFUD.*']"),
        ("carol", EVERYTHING),
    ]));
    for path in [SBER, SIH7, CASH] {
        gateway.value(gateway.register(path, SourceId::System), 5);
    }
    for (user, expected) in [
        ("alice", &[SBER, CASH][..]),
        ("bob", &[SIH7][..]),
        ("carol", &[SIH7, SBER][..]),
    ] {
        let mut client = Client::connect(&gateway, user);
        let got = client.subscribe(VALUES, ALL, "*");
        assert_eq!(resolved(&got) as usize, expected.len(), "{user}");
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        assert_eq!(paths(&got), expected, "{user}");
    }
    gateway.stop();
}

#[test]
fn a_hidden_path_is_answered_like_one_that_does_not_exist() {
    let gateway = Gateway::start(rules(&[("alice", STOCKS)]));
    let visible = gateway.register(SBER, SourceId::System);
    let hidden = gateway.register(SIH7, SourceId::System);
    let private = gateway.register(CASH, SourceId::System);
    for inst in [visible, hidden, private] {
        gateway.tick(inst, 5);
    }
    for (there, missing) in [
        (SIH7, "MOEX.RFUD.NOPE"),
        ("MOEX.RFUD.*", "MOEX.ZZZZ.*"),
        ("OB10.MOEX.RFUD.SIH7", "OB10.MOEX.RFUD.NOPE"),
        (CASH, "PRIV.C001.A1.NOPE"),
    ] {
        let mut asks = Client::connect(&gateway, "alice");
        let mut other = Client::connect(&gateway, "alice");
        let answer = asks.subscribe(VALUES, ALL, there);
        assert_eq!(answer, other.subscribe(VALUES, ALL, missing), "{there}");
        assert_eq!((resolved(&answer), answer.len()), (0, 1), "{there}");
        gateway.tick(hidden, 6);
        gateway.tick(private, 6);
        assert_eq!(asks.settle(), other.settle(), "{there}");
    }
    let mut control = Client::connect(&gateway, "alice");
    assert_eq!(paths(&control.subscribe(VALUES, ALL, SBER)), [SBER]);
    gateway.tick(visible, 7);
    assert!(!about(&control.settle(), visible).is_empty());
    gateway.stop();
}

/// The code in every message with names.
fn codes(messages: &[ServerMsg]) -> Vec<&str> {
    let code = |msg| match msg {
        &ServerMsg::NameInfo { ref names, .. } => Some(names.code.as_str()),
        _ => None,
    };
    messages.iter().filter_map(code).collect()
}

/// Older clients take an unknown message for an error, so they must not get this one.
#[test]
fn names_go_only_to_those_who_ask_and_may_see_the_path() {
    const NAMES: u8 = stream_class::CLASS_NAMES;
    let gateway = Gateway::start(rules(&[
        ("alice", "show = ['PRIV.C001.*']"),
        ("bob", STOCKS),
    ]));
    let private = gateway.register(CASH, SourceId::System);
    let stock = gateway.register(SBER, SourceId::System);
    let rename = |inst, code: &str| {
        let names = Names {
            code: code.into(),
            ..Names::default()
        };
        assert!(gateway.registry.set_names(inst, names.clone()));
        let slot = BusSlot::name_info(SourceId::System, inst, &names, 1);
        gateway.publish(slot.expect("short names"));
    };
    rename(private, "RUB.1");
    rename(stock, "S.1");
    gateway.value(private, 5);

    let mut asks = Client::connect(&gateway, "alice");
    let mut old = Client::connect(&gateway, "alice");
    let mut other = Client::connect(&gateway, "bob");
    // Without values: a list of the holdings.
    let list = asks.subscribe(0, NAMES, "*");
    assert_eq!((resolved(&list), list.len()), (1, 3));
    assert_eq!((paths(&list), codes(&list)), (vec![CASH], vec!["RUB.1"]));
    assert!(codes(&old.subscribe(VALUES, ALL, "*")).is_empty());
    assert_eq!(codes(&other.subscribe(VALUES, ALL | NAMES, "*")), ["S.1"]);

    // Changes, and instruments that come later.
    rename(private, "RUB.2");
    let later = gateway.register("PRIV.C001.A1.NEW", SourceId::System);
    gateway.announce(later, "PRIV.C001.A1.NEW");
    rename(later, "NEW.1");
    let got = asks.settle();
    let mut new = codes(&got);
    // The hub may read the second name before or after it handles the registration.
    new.dedup();
    assert_eq!(new, ["RUB.2", "NEW.1"]);
    assert!(codes(&old.settle()).is_empty() && codes(&other.settle()).is_empty());
    gateway.stop();
}

#[test]
fn after_the_stale_notice_nothing_more_comes_for_a_hidden_instrument() {
    let gateway = Gateway::start(rules(&[("alice", EVERYTHING)]));
    let kept = gateway.register(SBER, SourceId::System);
    let lost = gateway.register(SIH7, SourceId::System);
    let mut with_status = Client::connect(&gateway, "alice");
    let mut plain = Client::connect(&gateway, "alice");
    with_status.subscribe(VALUES | 1 << KEY_SRC_STATUS, ALL, "*");
    plain.subscribe(VALUES, ALL, "*");
    gateway.tick(lost, 5);
    assert!(about(&with_status.settle(), lost).len() >= 3);
    assert!(about(&plain.settle(), lost).len() >= 3);

    gateway.change(rules(&[("alice", STOCKS)]));
    let notices = with_status.settle();
    assert_stale_value(&notices[0], lost);
    assert_eq!(notices[1..], [stale(lost)]);
    assert_eq!(plain.settle(), [stale(lost)]);

    gateway.tick(lost, 6);
    gateway.tick(kept, 7);
    gateway.publish(BusSlot::status(
        SourceId::System,
        lost,
        SourceStatus::Stale,
        1,
        1,
        2,
    ));
    for client in [&mut with_status, &mut plain] {
        let got = client.settle();
        assert_eq!(about(&got, lost), Vec::<&ServerMsg>::new());
        assert!(about(&got, kept).len() >= 3, "{got:?}");
    }
    gateway.stop();
}

#[test]
fn a_throttled_session_never_gets_what_waited_for_a_hidden_instrument() {
    let gateway = Gateway::start(rules(&[("alice", EVERYTHING)]));
    let kept = gateway.register(SBER, SourceId::System);
    let lost = gateway.register(SIH7, SourceId::System);
    let mut client = Client::connect(&gateway, "alice");
    let classes = KV | stream_class::CLASS_BOOK;
    client.request(VALUES, classes, 3000, "*");
    client.settle();
    let op = BookLevelOp {
        action: book_action::NEW,
        price: 5,
        qty: 1,
        ..BookLevelOp::default()
    };
    for inst in [lost, kept] {
        gateway.value(inst, 5);
        let source = SourceId::System;
        gateway.publish(BusSlot::book_delta(source, inst, 1, 2, 0, 2, 1, &[op]));
    }
    // Still waiting for the interval, so it is what the change has to remove.
    assert_eq!(client.settle(), []);
    gateway.change(rules(&[("alice", STOCKS)]));
    assert_eq!(client.settle(), [stale(lost)]);

    let mut got = vec![client.next(), client.next()];
    got.extend(client.settle());
    assert_eq!(about(&got, lost), Vec::<&ServerMsg>::new());
    assert_eq!(about(&got, kept).len(), 2, "{got:?}");
    gateway.stop();
}

#[test]
fn a_client_that_does_not_read_is_closed_without_a_notice() {
    // More than the socket buffers of both sides and the queue of the gateway hold.
    const TRADES: u64 = 200_000;
    let users = |alice| [("alice", alice), ("bob", EVERYTHING)];
    let gateway = Gateway::with_ring(rules(&users(EVERYTHING)), 1 << 18);
    let kept = gateway.register(SBER, SourceId::System);
    let lost = gateway.register(SIH7, SourceId::System);
    let mut stuck = Client::connect(&gateway, "alice");
    let mut reading = Client::connect(&gateway, "alice");
    let mut marker = Client::connect(&gateway, "bob");
    stuck.subscribe(0, stream_class::CLASS_TRADE, SIH7);
    reading.subscribe(VALUES, KV, SIH7);
    marker.subscribe(VALUES, KV, SBER);
    for id in 0..TRADES {
        let source = SourceId::System;
        gateway.publish(BusSlot::trade(source, lost, 1, 2, 100, 5, id, 1, 2));
    }
    gateway.value(kept, 5);
    // Once this arrives, every trade before it has been handled.
    while about(&[marker.next()], kept).is_empty() {}
    reading.settle();

    gateway.change(rules(&users(STOCKS)));
    assert_eq!(reading.settle(), [stale(lost)]);
    let got = stuck.until_closed();
    assert!(got.len() > 1, "nothing was waiting");
    assert!(!got.contains(&stale(lost)));
    gateway.stop();
}

#[test]
fn a_new_right_reaches_earlier_subscriptions_once() {
    let gateway = Gateway::start(rules(&[("alice", STOCKS)]));
    let sber = gateway.register(SBER, SourceId::System);
    let sih7 = gateway.register(SIH7, SourceId::System);
    let option = gateway.register("MOEX.ROPT.X1", SourceId::System);
    for inst in [sber, sih7, option] {
        gateway.value(inst, 5);
    }
    let mut wide = Client::connect(&gateway, "alice");
    assert_eq!(resolved(&wide.subscribe(VALUES, KV, "*")), 1);
    wide.subscribe(VALUES, KV, "MOEX.RFUD.*");
    wide.subscribe(VALUES, KV, SIH7);
    let mut by_alias = Client::connect(&gateway, "alice");
    assert_eq!(resolved(&by_alias.subscribe(VALUES, KV, "MOEX.ROPD.X1")), 0);
    // Registered, but the gateway has not been told: one to be gained, one already shown.
    gateway.register("MOEX.RFUD.NEW", SourceId::System);
    gateway.register("MOEX.TQBR.NEW", SourceId::System);

    gateway.change(rules(&[("alice", EVERYTHING)]));
    let got = wide.settle();
    let expected = ["MOEX.RFUD.NEW", SIH7, "MOEX.ROPT.X1", "MOEX.TQBR.NEW"];
    assert_eq!(paths(&got), expected);
    assert_eq!(about(&got, sih7).len(), 2, "path and value: {got:?}");
    assert_eq!(paths(&by_alias.settle()), ["MOEX.ROPT.X1"]);

    let new = gateway.register("MOEX.RFUD.NEW", SourceId::System);
    gateway.announce(new, "MOEX.RFUD.NEW");
    for inst in [sih7, option, new] {
        gateway.value(inst, 6);
    }
    let got = wide.settle();
    assert_eq!(got.len(), 3, "each value once, no second path: {got:?}");
    assert_eq!(about(&by_alias.settle(), option).len(), 1);
    gateway.stop();
}

#[test]
fn hidden_new_instruments_and_sources_stay_unmentioned() {
    let gateway = Gateway::start(rules(&[("alice", STOCKS), ("bob", EVERYTHING)]));
    let kept = gateway.register(SBER, SourceId::AstsEq);
    gateway.value(kept, 1);
    let mut alice = Client::connect(&gateway, "alice");
    let mut bob = Client::connect(&gateway, "bob");
    alice.subscribe(VALUES, ALL, "*");
    bob.subscribe(VALUES, ALL, "*");

    let hidden = gateway.register(SIH7, SourceId::Plaza2Fut);
    gateway.announce(hidden, SIH7);
    gateway.value(hidden, 2);
    assert_eq!(paths(&bob.settle()), [SIH7]);
    assert_eq!(alice.settle(), []);

    let of_source = |source| BusSlot::status(source, 0, SourceStatus::Stale, 0, 1, 2);
    let heard = |source: SourceId| ServerMsg::Status {
        source: source.as_u16(),
        inst: 0,
        status: SourceStatus::Stale,
    };
    gateway.publish(of_source(SourceId::Plaza2Fut));
    assert_eq!(bob.settle(), [heard(SourceId::Plaza2Fut)]);
    assert_eq!(alice.settle(), []);
    // Its own source, and the hub itself, are told.
    for source in [SourceId::AstsEq, SourceId::System] {
        gateway.publish(of_source(source));
        assert_eq!(alice.settle(), [heard(source)]);
    }

    let added = gateway.register("MOEX.TQBR.NEW", SourceId::AstsEq);
    gateway.announce(added, "MOEX.TQBR.NEW");
    assert_eq!(paths(&alice.settle()), ["MOEX.TQBR.NEW"]);
    gateway.stop();
}

#[test]
fn a_view_hears_of_a_source_that_only_its_records_name() {
    let gateway = Gateway::start(rules(&[("alice", STOCKS)]));
    // An id that the registry knows as unknown only.
    let kept = gateway.register(SBER, SourceId::Unknown);
    let class = InstrumentClass::Unknown;
    let mut slot = BusSlot::kv_update(SourceId::Unknown, kept, class, 1, 2, 0, &[(KEY_LAST, 1)]);
    slot.hdr.source = 100;
    gateway.publish(slot);
    let mut client = Client::connect(&gateway, "alice");
    client.subscribe(VALUES, KV, SBER);
    let mut status = BusSlot::status(SourceId::Unknown, 0, SourceStatus::Stale, 0, 1, 2);
    status.hdr.source = 100;
    gateway.publish(status);
    let expected = ServerMsg::Status {
        source: 100,
        inst: 0,
        status: SourceStatus::Stale,
    };
    assert_eq!(client.settle(), [expected]);
    gateway.stop();
}

#[test]
fn a_removed_or_disabled_user_is_disconnected() {
    let all = ("carol", EVERYTHING);
    let gateway = Gateway::start(rules(&[("alice", EVERYTHING), ("bob", EVERYTHING), all]));
    let inst = gateway.register(SBER, SourceId::System);
    let mut clients = ["alice", "bob", "carol"].map(|user| {
        let mut client = Client::connect(&gateway, user);
        client.subscribe(VALUES, KV, SBER);
        client
    });
    let disabled = "disabled = true\nshow = ['*']";
    gateway.change(rules(&[("bob", disabled), all]));
    let [alice, bob, carol] = &mut clients;
    assert_eq!(alice.until_closed(), []);
    assert_eq!(bob.until_closed(), []);
    // The user that stays notices nothing.
    assert_eq!(carol.settle(), []);
    gateway.value(inst, 5);
    assert_eq!(about(&carol.settle(), inst).len(), 1);
    for user in ["alice", "bob"] {
        assert!(!Client::connect_only(&gateway).login(user), "{user}");
    }
    gateway.stop();
}

#[test]
fn a_gateway_without_a_sender_keeps_its_rules() {
    let mut gateway = Gateway::start(rules(&[("alice", EVERYTHING)]));
    let (other, _) = mpsc::channel();
    drop(std::mem::replace(&mut gateway.updates, other));
    let mut client = Client::connect(&gateway, "alice");
    assert_eq!(client.settle(), []);
    gateway.stop();
}

#[test]
fn only_a_token_that_sees_all_market_data_is_known() {
    let users = [
        ("all", EVERYTHING),
        ("stocks", STOCKS),
        ("gone", "disabled = true\nshow = ['*']"),
    ];
    let policy = rules(&users);
    assert!(policy.knows_token("all"));
    for token in ["stocks", "gone", "nobody", "", "  "] {
        assert!(!policy.knows_token(token), "{token:?}");
    }
    let open_to_unknown = AccessPolicy::from_text("version = 1\ndefault = 'show'\n[anonymous]");
    let open_to_unknown = RbacPolicy::from_access(Arc::new(open_to_unknown.expect("valid")));
    assert!(!open_to_unknown.knows_token("nobody"));

    // And so says the answer to a login.
    let gateway = Gateway::start(policy);
    for (user, expected) in [("all", true), ("stocks", false)] {
        let mut client = Client::connect_only(&gateway);
        let mut out = Vec::new();
        encode_login(&mut out, user, "client");
        client.send(&out);
        let payload = loop {
            if let Ok((_, msg_type, _, payload)) = peek_frame(&client.received) {
                assert_eq!(msg_type, MsgType::LoginAck);
                break payload.to_vec();
            }
            let mut chunk = [0u8; 64];
            match client.stream.read(&mut chunk) {
                Ok(n) => client.received.extend_from_slice(&chunk[..n]),
                Err(e) => assert_eq!(e.kind(), ErrorKind::WouldBlock),
            }
        };
        let info = decode_hub_info(&payload).expect("hub info");
        assert_eq!(info.known_token, expected, "{user}");
    }
    gateway.stop();
}

fn roles(allow: &str) -> RbacPolicy {
    RbacPolicy::from_config(&RbacConfig {
        mode: RbacMode::Enforced,
        allow_anonymous_market_data: true,
        roles: vec![RoleConfig {
            name: "desk".into(),
            allow: vec![allow.into()],
            deny: vec![],
        }],
        tokens: vec![TokenConfig {
            token: Some("alice".into()),
            token_sha256: None,
            principal: "alice".into(),
            roles: vec!["desk".into()],
        }],
        ..RbacConfig::default()
    })
    .expect("valid rules")
}

#[test]
fn rules_of_any_kind_can_replace_each_other() {
    let gateway = Gateway::start(roles("PRIV.*"));
    let sber = gateway.register(SBER, SourceId::System);
    let cash = gateway.register(CASH, SourceId::System);
    let mut client = Client::connect(&gateway, "alice");
    assert_eq!(resolved(&client.subscribe(VALUES, KV, "*")), 2);

    gateway.change(roles("PRIV.C002.*"));
    assert_eq!(client.settle(), [stale(cash)]);
    gateway.change(RbacPolicy::open());
    assert_eq!(paths(&client.settle()), [CASH]);
    gateway.change(rules(&[("alice", "show = ['PRIV.*']")]));
    assert_eq!(client.settle(), [stale(sber)]);
    gateway.value(cash, 5);
    assert_eq!(about(&client.settle(), cash).len(), 1);
    gateway.stop();
}
