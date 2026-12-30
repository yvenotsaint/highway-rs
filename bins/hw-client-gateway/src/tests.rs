//! The store on its own, and the whole program against a real gateway of the hub.

mod access;
mod clients;
mod faults;
mod limits;
mod parts;
mod pressure;
mod private;
mod protocol;
mod ticks;
mod turns;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hw_access::Watcher;
use hw_gateway::{
    GatewayConfig, GatewayServer, RbacConfig, RbacMode, RbacPolicy, RoleConfig, TokenConfig,
};
use hw_lvc::{InstrumentRegistry, Lvc, OrderBook};
use hw_proto::ServerMsg;
use hw_ring::BroadcastRing;
use hw_types::keys::{KEY_BID, KEY_LAST, KEY_UPDATETIME};
use hw_types::{
    book_action, flags, BookLevelOp, BusSlot, InstrumentClass, InstrumentId, SourceId, SourceStatus,
};

use crate::feed::Feed;
use crate::server::Settings;
use crate::shared::Shared;
use crate::store::{Applied, Limits, Store, StoreError};
use crate::subs::Intervals;

const LIMITS: Limits = Limits {
    instruments: 64,
    max_books: 16,
    book_depth: 20,
    ring: 1024,
};
/// Those of the command line.
const INTERVALS: Intervals = Intervals {
    usual: Duration::from_millis(100),
    shortest: Duration::from_millis(50),
    fast: Duration::from_millis(5),
};

fn settings() -> Settings {
    Settings {
        max_clients: 100,
        max_per_address: 100,
        origins: vec!["https://desk.example".into()],
        allow_anonymous: false,
        private: false,
        max_private: 100,
        max_private_per_user: 100,
        max_failed_logins: 100,
        recheck: Duration::from_secs(60),
        threads: 2,
        intervals: INTERVALS,
        fast_for: vec!["fast".into()],
    }
}

const ONLINE: u8 = 0;
const STALE: u8 = 1;

fn path(inst: InstrumentId, path: &str) -> ServerMsg {
    ServerMsg::PathInfo {
        inst,
        path: path.into(),
    }
}

fn values(inst: InstrumentId, pairs: &[(u16, i64)]) -> ServerMsg {
    ServerMsg::KvBatch {
        inst,
        seq: 1,
        flags: 0,
        pairs: pairs.to_vec(),
    }
}

fn status_of(store: &Store, inst: InstrumentId) -> u8 {
    store.lvc.read(inst).expect("record").status
}

fn levels(book: &OrderBook) -> (Vec<i64>, Vec<i64>) {
    let prices = |side: &[hw_lvc::PriceLevel]| side.iter().map(|l| l.price).collect();
    (prices(book.bid_slice()), prices(book.ask_slice()))
}

#[test]
fn only_named_public_instruments_are_kept() {
    let store = Store::new(LIMITS);
    let apply = |msg: ServerMsg| store.apply(0, &msg, 10);
    assert_eq!(apply(values(1, &[(KEY_BID, 5)])), Ok(Applied::Unnamed));
    for private in ["PRIV.A.B", "priv.a.b", "PRIVATE.X", "private.x"] {
        assert_eq!(apply(path(2, private)), Ok(Applied::Private), "{private}");
    }
    assert_eq!(apply(values(2, &[(KEY_BID, 5)])), Ok(Applied::Unnamed));
    assert_eq!(apply(path(64, "A.B")), Ok(Applied::NoRoom));
    assert_eq!(apply(path(u32::MAX, "A.B")), Ok(Applied::NoRoom));
    assert_eq!(apply(path(3, "A.B")), Ok(Applied::Stored));
    assert_eq!(apply(path(3, "A.B")), Ok(Applied::Nothing));
    assert_eq!(apply(path(3, "A.C")), Err(StoreError::NumberReused(3)));
    assert_eq!(store.path(3).as_deref(), Some("A.B"));
    assert_eq!(store.instrument_count(), 1);
    assert!(store.path(2).is_none() && store.lvc.read(2).is_none_or(|r| r.populated_mask() == 0));
}

#[test]
fn values_keep_the_time_and_status_of_the_hub() {
    let store = Store::new(LIMITS);
    store.apply(0, &path(1, "A.B"), 10).unwrap();
    let many: Vec<_> = (0..12).map(|n| (KEY_BID + n, i64::from(n))).collect();
    let mut pairs = many.clone();
    pairs.push((KEY_UPDATETIME, 77));
    store.apply(0, &values(1, &pairs), 10).unwrap();
    let rec = store.lvc.read(1).unwrap();
    for (key, value) in many {
        if key != KEY_UPDATETIME {
            assert_eq!(rec.get_slot(key), Some(value), "key {key}");
        }
    }
    assert_eq!(rec.get_slot(KEY_UPDATETIME), Some(77));
    assert_eq!(rec.status, ONLINE);
    store.apply(flags::STALE, &values(1, &[]), 11).unwrap();
    assert_eq!(status_of(&store, 1), STALE);
    store.apply(0, &values(1, &[(KEY_LAST, 3)]), 12).unwrap();
    assert_eq!(status_of(&store, 1), ONLINE);
    store.mark_stale(13);
    assert_eq!(status_of(&store, 1), STALE);
}

#[test]
fn a_book_snapshot_replaces_the_book_and_only_its_last_part_ends_it() {
    let store = Store::new(LIMITS);
    store.apply(0, &path(1, "A.B"), 10).unwrap();
    let mut reader = store.ring.reader();
    let snap = |bids: &[(i64, i64, u32)]| ServerMsg::BookSnap {
        inst: 1,
        seq: 1,
        decimals: 2,
        bids: bids.to_vec(),
        asks: vec![(200, 1, 1), (201, 1, 1)],
    };
    let seven: Vec<_> = (0..7).map(|n| (100 - n, 1, 1)).collect();
    store.apply(0, &snap(&seven), 11).unwrap();
    let mut ends = Vec::new();
    while let hw_ring::ReadOutcome::Record(slot) = reader.try_read() {
        ends.push(slot.hdr.flags & flags::LAST_IN_TXN != 0);
    }
    assert!(ends.len() > 1);
    assert_eq!(ends.iter().filter(|end| **end).count(), 1);
    assert_eq!(ends.last(), Some(&true));
    let prices = |s: &Store| levels(&s.lvc.read_book(1).unwrap());
    assert_eq!(prices(&store), ((94..=100).rev().collect(), vec![200, 201]));
    store.apply(0, &snap(&[(50, 1, 1)]), 12).unwrap();
    assert_eq!(prices(&store), (vec![50], vec![200, 201]));
    let delta = ServerMsg::BookDelta {
        inst: 1,
        seq: 3,
        rpt_seq: 1,
        decimals: 2,
        ops: vec![level(book_action::NEW, 0, 51)],
    };
    store.apply(0, &delta, 13).unwrap();
    assert_eq!(prices(&store).0, [51, 50]);
}

#[test]
fn a_loss_at_the_hub_is_reported() {
    let store = Store::new(LIMITS);
    for (status, expected) in [
        (SourceStatus::Gap, Applied::Loss),
        (SourceStatus::SlowConsumer, Applied::Nothing),
        (SourceStatus::Online, Applied::Stored),
    ] {
        let msg = ServerMsg::Status {
            source: 1,
            inst: 0,
            status,
        };
        assert_eq!(store.apply(0, &msg, 1), Ok(expected));
    }
    // Clients hear of the loss, but not twice.
    let mut told = store.ring.reader_from(1);
    let mut next = || match told.try_read() {
        hw_ring::ReadOutcome::Record(slot) => slot.as_status().map(|s| s.status),
        _ => None,
    };
    let (gap, online) = (SourceStatus::Gap.as_u8(), SourceStatus::Online.as_u8());
    assert_eq!([next(), next(), next()], [Some(gap), Some(online), None]);
}

fn level(action: u8, level: u8, price: i64) -> BookLevelOp {
    BookLevelOp {
        price,
        qty: 1,
        num_orders: 1,
        side: 0,
        action,
        level,
        _pad: 0,
    }
}

/// The part of `hw-core` behind the adapters.
struct Hub {
    addr: SocketAddr,
    lvc: Arc<Lvc>,
    registry: Arc<InstrumentRegistry>,
    ring: Arc<BroadcastRing>,
    /// Replaces the rules, as `hw-core` does when its access file changes.
    rules: mpsc::Sender<RbacPolicy>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<std::io::Result<()>>>,
}

impl Hub {
    /// A hub with these instruments, numbered from 1 in this order.
    fn start(addr: &str, paths: &[&str]) -> Self {
        Self::with_rules(addr, paths, policy())
    }

    fn with_rules(addr: &str, paths: &[&str], rbac: RbacPolicy) -> Self {
        let lvc = Lvc::new(64);
        let registry = InstrumentRegistry::new(64);
        let ring = BroadcastRing::new(1024);
        let cfg = GatewayConfig {
            bind_addr: addr.parse().unwrap(),
            max_sessions: 8,
            heartbeat_ms: 1000,
            rbac,
        };
        let (rules, updates) = mpsc::channel();
        let server = GatewayServer::new(cfg, Arc::clone(&lvc), Arc::clone(&registry), &ring)
            .with_policy_updates(updates);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_worker = Arc::clone(&stop);
        for path in paths {
            registry
                .get_or_register(path, SourceId::System, InstrumentClass::Unknown)
                .expect("valid path");
        }
        let (tx, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || server.run(stop_worker, Some(tx)));
        Self {
            addr: rx.recv().expect("bound"),
            lvc,
            registry,
            ring,
            rules,
            stop,
            worker: Some(worker),
        }
    }

    fn publish(&self, mut slot: BusSlot) {
        // As `hw-core` does it.
        slot.hdr.seq = self.ring.latest_seq() + 1;
        self.lvc.apply(&slot);
        self.ring.publish(slot);
    }

    fn value(&self, path: &str, key: u16, value: i64) {
        let (source, class) = (SourceId::System, InstrumentClass::Unknown);
        let inst = self.registry.get_or_register(path, source, class).unwrap();
        // As an adapter does; it is what makes the hub announce a new instrument.
        self.publish(BusSlot::path_reg(source, inst, path, class, 6).unwrap());
        self.publish(BusSlot::kv_update(
            source,
            inst,
            class,
            5,
            6,
            0,
            &[(key, value)],
        ));
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        // ORDERING: a plain stop flag; `join` below synchronizes with the worker.
        self.stop.store(true, Ordering::Relaxed);
        let worker = self.worker.take().expect("running");
        worker.join().expect("no panic").expect("no error");
    }
}

/// `public` may read market data, `all` also private data. Unknown tokens are refused.
fn policy() -> RbacPolicy {
    let token = |name: &str, roles: Vec<String>| TokenConfig {
        token: Some(name.into()),
        token_sha256: None,
        principal: name.into(),
        roles,
    };
    RbacPolicy::from_config(&RbacConfig {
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
            token("public", vec![]),
            token("all", vec!["private".into()]),
        ],
    })
    .unwrap()
}

/// The program, without its command line.
struct Program {
    admin: SocketAddr,
    pub(crate) clients: SocketAddr,
    shared: Arc<Shared>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<anyhow::Result<()>>>,
}

impl Program {
    fn start(hub: SocketAddr, token: &str) -> Self {
        Self::with(hub, token, settings())
    }

    fn with(hub: SocketAddr, token: &str, settings: Settings) -> Self {
        Self::launch(hub, token, settings, None)
    }

    fn launch(hub: SocketAddr, token: &str, settings: Settings, access: Option<Watcher>) -> Self {
        let clients_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let clients = clients_listener.local_addr().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let admin = listener.local_addr().unwrap();
        let shared = Arc::new(Shared::new(LIMITS));
        let stop = Arc::new(AtomicBool::new(false));
        let feed = Feed {
            addr: hub.to_string(),
            token: token.into(),
        };
        let (its_shared, its_stop) = (Arc::clone(&shared), Arc::clone(&stop));
        let program = crate::Program {
            feed,
            admin: listener,
            clients: clients_listener,
            settings,
            access,
        };
        let thread = std::thread::spawn(move || crate::run(program, &its_shared, &its_stop));
        Self {
            admin,
            clients,
            shared,
            stop,
            thread: Some(thread),
        }
    }

    fn get(&self, page: &str) -> String {
        let mut stream = TcpStream::connect(self.admin).unwrap();
        write!(stream, "GET {page} HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        text
    }

    fn value(&self, inst: InstrumentId, key: u16) -> Option<i64> {
        self.shared.store().lvc.read(inst)?.get_slot(key)
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        // ORDERING: a plain stop flag; `join` below synchronizes with the threads.
        self.stop.store(true, Ordering::Relaxed);
        let thread = self.thread.take().expect("running");
        thread.join().expect("no panic").expect("no error");
    }
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn state_and_changes_of_the_hub_arrive() {
    let hub = Hub::start("127.0.0.1:0", &["TEST.BOARD.ONE", "PRIV.DESK.ACC.CASH"]);
    hub.value("TEST.BOARD.ONE", KEY_BID, 41);
    hub.value("PRIV.DESK.ACC.CASH", KEY_BID, 99);
    // This token gets the private data, which the gateway must drop by itself.
    let program = Program::start(hub.addr, "all");
    wait_for("ready", || program.shared.is_ready());
    assert_eq!(program.value(1, KEY_BID), Some(41));
    hub.value("TEST.BOARD.ONE", KEY_BID, 42);
    hub.value("TEST.BOARD.NEW", KEY_LAST, 7);
    wait_for("changes", || {
        program.value(1, KEY_BID) == Some(42) && program.value(3, KEY_LAST) == Some(7)
    });
    let store = program.shared.store();
    assert_eq!(store.path(3).as_deref(), Some("TEST.BOARD.NEW"));
    assert!(store.path(2).is_none());
    assert_eq!(program.value(2, KEY_BID), None);

    assert!(program.get("/healthz").starts_with("HTTP/1.1 200 "));
    assert!(program.get("/readyz").starts_with("HTTP/1.1 200 "));
    assert!(program.get("/other").starts_with("HTTP/1.1 404 "));
    let metrics = program.get("/metrics");
    for line in ["ready 1", "instruments 2", "dropped_private_paths_total 1"] {
        assert!(
            metrics.contains(&format!("\nhw_client_gateway_{line}\n")),
            "{line} not in {metrics}"
        );
    }
}

#[test]
fn a_restarted_hub_can_number_its_instruments_differently() {
    let hub = Hub::start("127.0.0.1:0", &["TEST.BOARD.ONE", "TEST.BOARD.TWO"]);
    hub.value("TEST.BOARD.ONE", KEY_BID, 1);
    let addr = hub.addr;
    let program = Program::start(addr, "public");
    wait_for("ready", || program.shared.is_ready());
    let old = program.shared.store();
    drop(hub);
    wait_for("stale values", || status_of(&old, 1) == STALE);
    assert!(program.get("/readyz").starts_with("HTTP/1.1 503 "));

    let hub = Hub::start(&addr.to_string(), &["TEST.BOARD.TWO", "TEST.BOARD.ONE"]);
    hub.value("TEST.BOARD.ONE", KEY_BID, 2);
    wait_for("ready again", || program.shared.is_ready());
    let new = program.shared.store();
    assert!(!Arc::ptr_eq(&old, &new));
    assert_eq!(new.path(2).as_deref(), Some("TEST.BOARD.ONE"));
    wait_for("new value", || program.value(2, KEY_BID) == Some(2));
}

#[test]
fn a_refused_token_never_becomes_ready() {
    let hub = Hub::start("127.0.0.1:0", &["TEST.BOARD.ONE"]);
    let program = Program::start(hub.addr, "wrong");
    std::thread::sleep(Duration::from_millis(300));
    assert!(!program.shared.is_ready());
    assert_eq!(program.shared.counters.hub_connections.get(), 0);
}
