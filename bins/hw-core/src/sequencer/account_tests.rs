//! Whether a client can tell when all holdings of an account are from one moment. The real
//! publisher, hub and gateway run at the same time, with clients that come and go.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;

use hw_gateway::{GatewayConfig, GatewayServer, RbacPolicy};
use hw_proto::{decode_server_msg, encode_login, encode_subscribe_classes, ProtoError, ServerMsg};
use hw_publisher::{Absent, Publisher};
use hw_types::account::account_status;
use hw_types::keys::{all_keys_mask, KEY_COUNT, KEY_POS_CURRENT, KEY_STATUS, KEY_UPDATE_NO};
use hw_types::stream_class;

use super::*;

const SOURCE: u16 = 201;
const HOLDINGS: usize = 40;
const RECORD: &str = "PRIV.DEMO.A1.ACCOUNT";

/// The last message about an instrument.
#[derive(Default)]
struct Seen {
    path: String,
    values: BTreeMap<u16, i64>,
    seq: u64,
    is_snapshot: bool,
}

/// What a client knows, and the rule of chapter 4 of the documentation.
#[derive(Default)]
struct View {
    snapshot_seq: u64,
    seen: BTreeMap<InstrumentId, Seen>,
}

impl View {
    /// Returns whether everything must be asked for again.
    fn take(&mut self, message: ServerMsg) -> bool {
        match message {
            ServerMsg::SubAck { snapshot_seq, .. } => self.snapshot_seq = snapshot_seq,
            ServerMsg::PathInfo { inst, path } => self.seen.entry(inst).or_default().path = path,
            ServerMsg::KvBatch {
                inst,
                seq,
                flags,
                pairs,
                ..
            } => {
                let seen = self.seen.entry(inst).or_default();
                seen.seq = seq;
                seen.is_snapshot = flags & hw_types::flags::SNAPSHOT != 0;
                seen.values.extend(pairs);
            }
            ServerMsg::Status { status, .. } => return status == SourceStatus::Gap,
            _ => {}
        }
        false
    }

    /// The sizes of all holdings, if they are certainly from one moment.
    fn one_moment(&self) -> Option<Vec<i64>> {
        let record = self.seen.values().find(|seen| seen.path == RECORD)?;
        let holdings = || self.seen.values().filter(|seen| seen.path != RECORD);
        let is_at_rest = record.values.get(&KEY_UPDATE_NO)? % 2 == 0;
        let is_last = holdings().all(|holding| holding.seq <= record.seq);
        let is_certain = !record.is_snapshot || record.seq <= self.snapshot_seq;
        let is_complete = record.values.get(&KEY_STATUS) == Some(&account_status::COMPLETE);
        let sizes: Vec<i64> = holdings()
            .filter_map(|holding| holding.values.get(&KEY_POS_CURRENT).copied())
            .collect();
        let count = i64::try_from(sizes.len()).unwrap();
        let has_all = record.values.get(&KEY_COUNT) == Some(&count);
        (is_at_rest && is_last && is_certain && is_complete && has_all).then_some(sizes)
    }
}

#[derive(Default)]
struct Found {
    /// How often the rule said that all is from one moment, and how often sizes differed when
    /// it did not say so.
    certain: usize,
    mixed: usize,
}

/// Connect, subscribe and check after every message. `pause` is how long the client reads
/// nothing after it has subscribed.
fn watch(addr: SocketAddr, messages: usize, pause: Duration, found: &mut Found) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        // CANCEL-SAFE: a blocking read; if the time is up the test fails.
        .unwrap();
    let mut out = Vec::new();
    encode_login(&mut out, "", "test");
    encode_subscribe_classes(
        &mut out,
        1,
        0,
        all_keys_mask(),
        stream_class::CLASS_KV,
        "PRIV.*",
    );
    stream.write_all(&out).unwrap();
    std::thread::sleep(pause);
    let mut view = View::default();
    let (mut input, mut chunk) = (Vec::new(), vec![0; 1 << 16]);
    let mut count = 0;
    while count < messages {
        let size = stream.read(&mut chunk).unwrap();
        assert!(size > 0, "the hub has closed the connection");
        input.extend_from_slice(&chunk[..size]);
        let mut used = 0;
        loop {
            let (size, message) = match decode_server_msg(&input[used..]) {
                Ok(decoded) => decoded,
                Err(ProtoError::Incomplete) => break,
                Err(e) => panic!("{e}"),
            };
            used += size;
            count += 1;
            if view.take(message) {
                return;
            }
            if let Some(sizes) = view.one_moment() {
                assert!(sizes.windows(2).all(|pair| pair[0] == pair[1]), "{sizes:?}");
                found.certain += 1;
            } else {
                let mut sizes = view
                    .seen
                    .values()
                    .filter_map(|s| s.values.get(&KEY_POS_CURRENT));
                let first = sizes.next();
                found.mixed += usize::from(sizes.any(|size| Some(size) != first));
            }
        }
        input.drain(..used);
    }
}

/// Every update gives all holdings the same new size.
fn update_until(stop: &AtomicBool, ring: std::path::PathBuf) {
    let mut adapter = Publisher::new(ring, SOURCE);
    let path = |n: usize| format!("PRIV.DEMO.A1.POS_H{n}");
    let all: Vec<_> = (0..HOLDINGS)
        .map(|n| {
            adapter
                .instrument(&path(n), InstrumentClass::Unknown)
                .unwrap()
        })
        .collect();
    adapter.begin_load();
    let mut size = 0;
    // ORDERING: a plain stop flag; no other data is published through it.
    while !stop.load(Ordering::Relaxed) {
        size += 1;
        for holding in &all {
            adapter.set(*holding, &[(KEY_POS_CURRENT, Some(size))]);
        }
        if size == 1 {
            adapter.end_load(Absent::StayStale);
        }
        adapter.service();
        std::thread::sleep(Duration::from_micros(300));
    }
}

fn check(name: &str, messages: usize, pause: Duration) {
    let ring = std::env::temp_dir().join(format!("hw-moment-{name}-{}", std::process::id()));
    // One update does not fit in, so the adapter sends it in parts.
    let input = ShmSpscConsumer::create(&ring, 32, SOURCE).unwrap();
    let sequencer = Sequencer {
        registry: InstrumentRegistry::new(256),
        lvc: Lvc::new(256),
        bcast: BroadcastRing::new(1 << 16),
        busy_spin: false,
    };
    let config = GatewayConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_sessions: 16,
        heartbeat_ms: 1000,
        rbac: RbacPolicy::open(),
    };
    let (lvc, registry) = (Arc::clone(&sequencer.lvc), Arc::clone(&sequencer.registry));
    let gateway = GatewayServer::new(config, lvc, registry, &sequencer.bcast);
    let stop = Arc::new(AtomicBool::new(false));
    let (bound, address) = mpsc::channel();
    let mut found = Found::default();
    std::thread::scope(|threads| {
        let stop_gateway = Arc::clone(&stop);
        threads.spawn(move || gateway.run(stop_gateway, Some(bound)).unwrap());
        threads.spawn(|| {
            let mut links = [AdapterLink::new("private".into(), SOURCE, input)];
            sequencer.run(&mut links, &stop);
        });
        threads.spawn(|| update_until(&stop, ring.clone()));
        let address = address.recv().unwrap();
        let started = Instant::now();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            while started.elapsed() < Duration::from_secs(2) {
                watch(address, messages, pause, &mut found);
            }
        }));
        // ORDERING: a plain stop flag; no other data is published through it.
        stop.store(true, Ordering::Relaxed);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
    std::fs::remove_file(&ring).unwrap();
    assert!(
        found.certain > 0 && found.mixed > 0,
        "{} {}",
        found.certain,
        found.mixed
    );
}

#[test]
fn a_client_can_tell_when_all_holdings_are_from_one_moment() {
    check("fast", 400, Duration::ZERO);
}

/// Values wait in the hub until this client reads again, and then come out of order.
#[test]
fn a_slow_client_is_never_told_so_wrongly() {
    check("slow", 200_000, Duration::from_millis(400));
}
