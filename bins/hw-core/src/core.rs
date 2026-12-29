//! Starts and stops the parts of the hub.

use std::fs::Metadata;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use hw_gateway::{GatewayConfig, GatewayServer, RbacPolicy};
use hw_lvc::{load_snapshot, save_snapshot, InstrumentRegistry, Lvc};
use hw_ring::{BroadcastRing, ShmSpscConsumer};
use log::{info, warn};

use super::access_file::{load_rules, Follower};
use super::config::{AdapterRingConfig, CoreConfig, NodeConfig};
use super::sequencer::{AdapterLink, Sequencer};

/// How often the snapshot thread looks at the clock and the stop flag.
const SNAPSHOT_TICK: Duration = Duration::from_millis(200);

/// Run the hub until `shutdown` is set. The gateway sends its bound address to `on_bound`.
pub(crate) fn run_core(
    cfg: CoreConfig,
    shutdown: Arc<AtomicBool>,
    on_bound: Option<Sender<SocketAddr>>,
) -> Result<()> {
    info!(
        "starting hw-core node={} profile={} idle={} instruments={}",
        cfg.node.name, cfg.runtime.profile, cfg.runtime.idle_strategy, cfg.node.instrument_capacity
    );
    let (rbac, watcher) = load_rules(&cfg.rbac)?;
    // Before the rings: a second hub must not take the rings of the first one, and one
    // without clients is of no use.
    let listener = TcpListener::bind(cfg.gateway.tcp)
        .with_context(|| format!("bind the client gateway to {}", cfg.gateway.tcp))?;
    let store = Store::open(&cfg.node);
    let mut adapters = cfg
        .adapters
        .iter()
        .map(open_adapter)
        .collect::<Result<Vec<_>>>()?;
    let sequencer = Sequencer {
        registry: Arc::clone(&store.registry),
        lvc: Arc::clone(&store.lvc),
        bcast: Arc::clone(&store.bcast),
        busy_spin: cfg.runtime.idle_strategy == "busy_spin",
    };

    let mut follower = Follower::start(watcher, &shutdown)?;
    let gateway = spawn_gateway(
        &cfg,
        (rbac, follower.updates.take()),
        &store,
        listener,
        Arc::clone(&shutdown),
        on_bound,
    )?;
    let snapshotter = spawn_snapshotter(cfg.node, store, Arc::clone(&shutdown))?;
    sequencer.run(&mut adapters, &shutdown);

    if snapshotter.join().is_err() {
        warn!("snapshot thread panicked");
    }
    Follower::join(follower);
    gateway
        .join()
        .map_err(|_| anyhow!("the client gateway panicked"))?
        .context("the client gateway failed")
}

/// What the threads share.
struct Store {
    registry: Arc<InstrumentRegistry>,
    lvc: Arc<Lvc>,
    bcast: Arc<BroadcastRing>,
}

impl Store {
    /// Create the store and fill it from the last snapshot, if there is one.
    fn open(node: &NodeConfig) -> Self {
        let registry = InstrumentRegistry::new(node.instrument_capacity);
        let lvc = Lvc::with_book_config(
            node.instrument_capacity,
            node.book_depth,
            node.max_books.min(node.instrument_capacity).max(1),
        );
        let bcast = BroadcastRing::new(node.broadcast_capacity);
        match load_snapshot(&node.snapshot_dir, &registry, &lvc) {
            Ok(Some(stats)) => info!(
                "restored warm-start snapshot seq={} instruments={} bytes={} (live feeds STALE, CONTRIB ONLINE)",
                stats.seq, stats.instruments_saved, stats.bytes_written
            ),
            Ok(None) => info!("no existing snapshot found; cold start"),
            Err(e) => warn!("snapshot restore failed ({e}); continuing cold"),
        }
        Self {
            registry,
            lvc,
            bcast,
        }
    }
}

/// Create a ring in a new file and move it to its path in one step.
///
/// An adapter that outlived the previous `hw-core` still writes to the old file. Its local
/// ids mean nothing to this process, so its records must not get here.
fn create_ring(adapter: &AdapterRingConfig) -> Result<ShmSpscConsumer> {
    // Replace what a symbolic link points to, not the link.
    let path = std::fs::canonicalize(&adapter.shm_path).unwrap_or(adapter.shm_path.clone());
    let mut new_path = path.clone().into_os_string();
    new_path.push(".new");
    let ring = ShmSpscConsumer::create(&new_path, adapter.capacity, adapter.source_id)?;
    if let Ok(old) = std::fs::metadata(&path) {
        keep_access(&old, Path::new(&new_path));
    }
    std::fs::rename(&new_path, &path)?;
    Ok(ring)
}

/// Give a new ring file the group and mode of the old one, so that adapters running as
/// another user can still open it.
fn keep_access(old: &Metadata, new_path: &Path) {
    #[cfg(unix)]
    let group = {
        use std::os::unix::fs::{chown, MetadataExt};
        chown(new_path, None, Some(old.gid()))
    };
    #[cfg(not(unix))]
    let group = std::io::Result::Ok(());
    if let Err(e) = group.and_then(|()| std::fs::set_permissions(new_path, old.permissions())) {
        warn!("cannot copy the permissions of the old ring: {e}");
    }
}

/// Create the ring that an adapter process writes to.
fn open_adapter(adapter: &AdapterRingConfig) -> Result<AdapterLink> {
    if let Some(parent) = adapter.shm_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let ring = create_ring(adapter)
        .with_context(|| format!("create SHM ring for adapter {}", adapter.name))?;
    info!(
        "SHM SPSC ring ready adapter={} shm={} cap={}",
        adapter.name,
        adapter.shm_path.display(),
        adapter.capacity
    );
    Ok(AdapterLink::new(
        adapter.name.clone(),
        adapter.source_id,
        ring,
    ))
}

/// Stops the hub when the thread that holds it ends.
struct StopAtEnd(Arc<AtomicBool>);

impl Drop for StopAtEnd {
    fn drop(&mut self) {
        // ORDERING: a plain stop flag; no other data is published through it.
        self.0.store(true, Ordering::Relaxed);
    }
}

fn spawn_gateway(
    cfg: &CoreConfig,
    (rbac, updates): (RbacPolicy, Option<Receiver<RbacPolicy>>),
    store: &Store,
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    on_bound: Option<Sender<SocketAddr>>,
) -> Result<JoinHandle<io::Result<()>>> {
    let gateway_cfg = GatewayConfig {
        bind_addr: cfg.gateway.tcp,
        max_sessions: cfg.gateway.max_sessions,
        heartbeat_ms: cfg.gateway.heartbeat_ms,
        rbac,
    };
    let (registry, lvc) = (Arc::clone(&store.registry), Arc::clone(&store.lvc));
    let bcast = Arc::clone(&store.bcast);
    let handle = thread::Builder::new()
        .name("gw-worker-0".into())
        .spawn(move || {
            // Also if it panics: nobody is served any more, so the hub ends.
            let _stop = StopAtEnd(Arc::clone(&shutdown));
            let mut server = GatewayServer::new(gateway_cfg, lvc, registry, &bcast);
            if let Some(updates) = updates {
                server = server.with_policy_updates(updates);
            }
            server.run_on(listener, shutdown, on_bound)
        })?;
    Ok(handle)
}

/// Save a snapshot at every interval and once more at the end.
fn spawn_snapshotter(
    node: NodeConfig,
    store: Store,
    shutdown: Arc<AtomicBool>,
) -> Result<JoinHandle<()>> {
    let save = move |when: &str| {
        let seq = store.bcast.latest_seq();
        if let Err(e) = save_snapshot(&node.snapshot_dir, &store.registry, &store.lvc, seq) {
            warn!("{when} LVC snapshot failed: {e}");
        }
    };
    let interval = Duration::from_secs(node.snapshot_interval_s.max(5));
    let handle = thread::Builder::new()
        .name("lvc-snapshotter".into())
        .spawn(move || {
            let mut last = Instant::now();
            // ORDERING: a plain stop flag; no other data is published through it.
            while !shutdown.load(Ordering::Relaxed) {
                thread::sleep(SNAPSHOT_TICK);
                if last.elapsed() >= interval {
                    save("periodic");
                    last = Instant::now();
                }
            }
            save("shutdown");
        })?;
    Ok(handle)
}

#[cfg(test)]
mod tests {
    use super::super::config::{GatewaySection, RuntimeConfig};
    use super::super::sequencer::now_ns;
    use super::*;
    use hw_gateway::RbacConfig;
    use hw_proto::{decode_server_msg, encode_login, encode_subscribe, ServerMsg};
    use hw_ring::ShmSpscProducer;
    use hw_types::flags;
    use hw_types::keys::{KEY_BID, KEY_OFFER, KEY_VOLTODAY};
    use hw_types::{BusSlot, InstrumentClass, SourceId, SourceStatus};
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::path::PathBuf;

    #[test]
    fn end_to_end_shm_adapter_to_gateway_key_mask_and_restart_persistence() {
        let tmp = std::env::temp_dir().join(format!("hw-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let shm_path = tmp.join("asts-pub.ring");
        let snap_dir = tmp.join("snapshots");

        let cfg = CoreConfig {
            node: NodeConfig {
                name: "test-vm".into(),
                instrument_capacity: 1024,
                broadcast_capacity: 1024,
                book_depth: 20,
                max_books: 1024,
                snapshot_dir: snap_dir.clone(),
                snapshot_interval_s: 60,
            },
            runtime: RuntimeConfig {
                profile: "vm".into(),
                idle_strategy: "spin_then_yield".into(),
            },
            gateway: GatewaySection {
                tcp: "127.0.0.1:0".parse().unwrap(),
                max_sessions: 32,
                heartbeat_ms: 1000,
            },
            adapters: vec![AdapterRingConfig {
                name: "asts-pub".into(),
                source_id: SourceId::AstsEq as u16,
                shm_path: shm_path.clone(),
                capacity: 256,
            }],
            rbac: RbacConfig::default(),
        };

        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let core_shutdown = Arc::clone(&shutdown);
        let cfg_clone = cfg.clone();
        let handle = thread::spawn(move || {
            run_core(cfg_clone, core_shutdown, Some(tx)).unwrap();
        });

        let addr = rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Isolated ASTS adapter attaches to SHM SPSC ring and publishes SBER.
        let mut prod = ShmSpscProducer::open(&shm_path).unwrap();
        prod.register_adapter(now_ns());
        assert!(prod.push(
            BusSlot::path_reg(
                SourceId::AstsEq,
                0,
                "MOEX.TQBR.SBER",
                InstrumentClass::Equity,
                now_ns()
            )
            .unwrap()
        ));
        // Wait briefly for sequencer to register inst id 1.
        thread::sleep(Duration::from_millis(20));

        // Publish initial quote with BID, OFFER, and VOLTODAY.
        assert!(prod.push(BusSlot::kv_update(
            SourceId::AstsEq,
            1,
            InstrumentClass::Equity,
            1000,
            now_ns(),
            flags::LAST_IN_TXN,
            &[(KEY_BID, 27725), (KEY_OFFER, 27726), (KEY_VOLTODAY, 999999)],
        )));
        thread::sleep(Duration::from_millis(20));

        // Client connects, logs in, and subscribes ONLY to BID & OFFER (not VOLTODAY).
        let mut client = TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut out = Vec::new();
        encode_login(&mut out, "dev-token", "test-client");
        let mask = (1u128 << KEY_BID) | (1u128 << KEY_OFFER);
        encode_subscribe(&mut out, 1, 0, mask, "MOEX.TQBR.SBER");
        client.write_all(&out).unwrap();

        // Read LoginAck + SubAck + initial snapshot KvBatch.
        let mut in_buf = Vec::new();
        let mut tmp_buf = [0u8; 4096];
        let mut saw_snapshot = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        while !saw_snapshot && Instant::now() < deadline {
            let n = client.read(&mut tmp_buf).unwrap();
            in_buf.extend_from_slice(&tmp_buf[..n]);
            while let Ok((consumed, msg)) = decode_server_msg(&in_buf) {
                in_buf.drain(..consumed);
                if let ServerMsg::KvBatch { inst, pairs, .. } = msg {
                    assert_eq!(inst, 1);
                    // Only BID and OFFER — VOLTODAY must be filtered out by key mask!
                    assert_eq!(pairs, vec![(KEY_BID, 27725), (KEY_OFFER, 27726)]);
                    saw_snapshot = true;
                }
            }
        }
        assert!(saw_snapshot, "did not receive filtered snapshot KvBatch");

        // Publish a live tick modifying BID and VOLTODAY; client must receive ONLY BID.
        assert!(prod.push(BusSlot::kv_update(
            SourceId::AstsEq,
            1,
            InstrumentClass::Equity,
            2000,
            now_ns(),
            flags::LAST_IN_TXN,
            &[(KEY_BID, 27730), (KEY_VOLTODAY, 1_000_005)],
        )));

        let mut saw_live = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        while !saw_live && Instant::now() < deadline {
            let n = client.read(&mut tmp_buf).unwrap();
            in_buf.extend_from_slice(&tmp_buf[..n]);
            while let Ok((consumed, msg)) = decode_server_msg(&in_buf) {
                in_buf.drain(..consumed);
                if let ServerMsg::KvBatch { inst, pairs, .. } = msg {
                    assert_eq!(inst, 1);
                    assert_eq!(pairs, vec![(KEY_BID, 27730)]);
                    saw_live = true;
                }
            }
        }
        assert!(saw_live, "did not receive live filtered KvBatch");

        // Clean shutdown writes lvc.snap + registry.snap.
        shutdown.store(true, Ordering::Relaxed);
        handle.join().unwrap();

        assert!(snap_dir.join("lvc.snap").exists());
        assert!(snap_dir.join("registry.snap").exists());

        // Verify persisted snapshot restores SBER with BID = 27730 and STALE status.
        let reg2 = InstrumentRegistry::new(1024);
        let lvc2 = Lvc::new(1024);
        let restored = load_snapshot(&snap_dir, &reg2, &lvc2).unwrap().unwrap();
        assert_eq!(restored.instruments_saved, 1);
        let sber_rec = lvc2.read(1).unwrap();
        assert_eq!(sber_rec.get_slot(KEY_BID), Some(27730));
        assert_eq!(sber_rec.status, SourceStatus::Stale as u8);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn multi_gate_private_data_rbac_visibility_and_open_market_data() {
        use hw_gateway::rbac::sha256_hex;
        use hw_gateway::{RbacMode, RoleConfig, TokenConfig};
        use hw_types::keys::{KEY_CASH_AVAIL, KEY_CASH_NET_OBLIG, KEY_POS_CURRENT};

        let tmp = std::env::temp_dir().join(format!("hw-rbac-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let shm_md = tmp.join("md.ring");
        let shm_asts_desk1 = tmp.join("asts-priv-desk1.ring");
        let shm_asts_fund2 = tmp.join("asts-priv-fund2.ring");
        let shm_p2_desk1 = tmp.join("p2-priv-desk1.ring");
        let snap_dir = tmp.join("snapshots");

        let cfg = CoreConfig {
            node: NodeConfig {
                name: "test-rbac".into(),
                instrument_capacity: 1024,
                broadcast_capacity: 1024,
                book_depth: 20,
                max_books: 1024,
                snapshot_dir: snap_dir,
                snapshot_interval_s: 60,
            },
            runtime: RuntimeConfig {
                profile: "vm".into(),
                idle_strategy: "spin_then_yield".into(),
            },
            gateway: GatewaySection {
                tcp: "127.0.0.1:0".parse().unwrap(),
                max_sessions: 32,
                heartbeat_ms: 1000,
            },
            adapters: vec![
                AdapterRingConfig {
                    name: "md-pub".into(),
                    source_id: 1,
                    shm_path: shm_md.clone(),
                    capacity: 256,
                },
                AdapterRingConfig {
                    name: "asts-priv-desk1".into(),
                    source_id: 100,
                    shm_path: shm_asts_desk1.clone(),
                    capacity: 256,
                },
                AdapterRingConfig {
                    name: "asts-priv-fund2".into(),
                    source_id: 101,
                    shm_path: shm_asts_fund2.clone(),
                    capacity: 256,
                },
                AdapterRingConfig {
                    name: "p2-priv-desk1".into(),
                    source_id: 200,
                    shm_path: shm_p2_desk1.clone(),
                    capacity: 256,
                },
            ],
            rbac: RbacConfig {
                mode: RbacMode::Enforced,
                allow_anonymous_market_data: true,
                scope_contrib_reads: false,
                access_file: None,
                roles: vec![
                    RoleConfig {
                        name: "treasury_desk1".into(),
                        allow: vec!["PRIV.DESK1.*.CASH_*".into()],
                        deny: vec![],
                    },
                    RoleConfig {
                        name: "desk_acc01".into(),
                        allow: vec!["PRIV.DESK1.ACC01.*".into()],
                        deny: vec![],
                    },
                    RoleConfig {
                        name: "risk_all".into(),
                        allow: vec!["PRIV.*".into()],
                        deny: vec![],
                    },
                ],
                tokens: vec![
                    TokenConfig {
                        token: None,
                        token_sha256: Some(sha256_hex(b"treasury-secret")),
                        principal: "treasury".into(),
                        roles: vec!["treasury_desk1".into()],
                    },
                    TokenConfig {
                        token: Some("desk-secret".into()),
                        token_sha256: None,
                        principal: "desk1".into(),
                        roles: vec!["desk_acc01".into()],
                    },
                    TokenConfig {
                        token: Some("risk-secret".into()),
                        token_sha256: None,
                        principal: "risk".into(),
                        roles: vec!["risk_all".into()],
                    },
                ],
            },
        };

        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let core_shutdown = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            run_core(cfg, core_shutdown, Some(tx)).unwrap();
        });
        let addr = rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Publish 1 public MD + 4 private instruments across 3 distinct private gates.
        let push_inst =
            |shm: &PathBuf, gate_id: u16, local_id: u32, path: &str, pairs: &[(u16, i64)]| {
                let mut p = ShmSpscProducer::open(shm).unwrap();
                p.register_adapter(now_ns());
                let mut reg = BusSlot::path_reg(
                    SourceId::AstsEq,
                    local_id,
                    path,
                    InstrumentClass::Unknown,
                    now_ns(),
                )
                .unwrap();
                reg.hdr.source = gate_id;
                assert!(p.push(reg));
                let mut kv = BusSlot::kv_update(
                    SourceId::AstsEq,
                    local_id,
                    InstrumentClass::Unknown,
                    now_ns(),
                    now_ns(),
                    flags::LAST_IN_TXN,
                    pairs,
                );
                kv.hdr.source = gate_id;
                assert!(p.push(kv));
            };

        push_inst(&shm_md, 1, 1, "MOEX.TQBR.LKOH", &[(KEY_BID, 715050)]);
        push_inst(
            &shm_asts_desk1,
            100,
            1,
            "PRIV.DESK1.ACC01.CASH_RUB_T0",
            &[(KEY_CASH_AVAIL, 5_000_000), (KEY_CASH_NET_OBLIG, -200_000)],
        );
        push_inst(
            &shm_asts_desk1,
            100,
            2,
            "PRIV.DESK1.ACC01.POS_SBER_T1",
            &[(KEY_POS_CURRENT, 150)],
        );
        push_inst(
            &shm_p2_desk1,
            200,
            1,
            "PRIV.DESK1.77001.CASH_RUB",
            &[(KEY_CASH_AVAIL, 8_000_000)],
        );
        push_inst(
            &shm_asts_fund2,
            101,
            1,
            "PRIV.FUND2.ACC01.CASH_RUB_T0",
            &[(KEY_CASH_AVAIL, 9_900_000)],
        );

        thread::sleep(Duration::from_millis(80));

        let query_count = |token: &str, pattern: &str| -> u32 {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut out = Vec::new();
            encode_login(&mut out, token, "rbac-test");
            encode_subscribe(&mut out, 1, 0, u128::MAX, pattern);
            stream.write_all(&out).unwrap();
            let mut in_buf = Vec::new();
            let mut tmp_buf = [0u8; 4096];
            loop {
                let n = stream.read(&mut tmp_buf).unwrap();
                in_buf.extend_from_slice(&tmp_buf[..n]);
                while let Ok((consumed, msg)) = decode_server_msg(&in_buf) {
                    in_buf.drain(..consumed);
                    if let ServerMsg::SubAck { resolved_count, .. } = msg {
                        return resolved_count;
                    }
                }
            }
        };

        // Anonymous token: market data OPEN (1), private data ZERO (0).
        assert_eq!(query_count("unknown-token", "MOEX.*"), 1);
        assert_eq!(query_count("unknown-token", "PRIV.*"), 0);
        assert_eq!(query_count("unknown-token", "*"), 1);

        // Treasury DESK1: market data OPEN (1) + 2 DESK1 cash paths (ASTS + Plaza2), 0 pos, 0 FUND2.
        assert_eq!(query_count("treasury-secret", "MOEX.*"), 1);
        assert_eq!(query_count("treasury-secret", "PRIV.*"), 2);

        // Desk ACC01: 2 DESK1 ACC01 paths (cash + pos), 0 Plaza2 77001, 0 FUND2.
        assert_eq!(query_count("desk-secret", "PRIV.*"), 2);

        // Risk all: all 4 private paths across DESK1 + FUND2 + all 5 with `*`.
        assert_eq!(query_count("risk-secret", "PRIV.*"), 4);
        assert_eq!(query_count("risk-secret", "*"), 5);

        shutdown.store(true, Ordering::Relaxed);
        handle.join().unwrap();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// Two adapters keep running while the hub restarts. Both use local id 1.
    #[test]
    #[cfg(unix)]
    fn an_adapter_from_before_a_restart_cannot_write_to_another_instrument() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("hw-core-restart-{}", std::process::id()));
        let config = format!(
            "runtime = {{}}\n[node]\nname = 'n'\nsnapshot_dir = '{0}/snap'\ninstrument_capacity = 8\n\
             [gateway]\ntcp = '127.0.0.1:0'\n\
             [[adapters]]\nname = 'a'\nsource_id = 1\nshm_path = '{0}/a'\ncapacity = 64\n\
             [[adapters]]\nname = 'b'\nsource_id = 2\nshm_path = '{0}/b'\ncapacity = 64\n",
            dir.display()
        );
        let run_while = |action: &mut dyn FnMut()| {
            let shutdown = Arc::new(AtomicBool::new(false));
            let (tx, rx) = std::sync::mpsc::channel();
            let cfg = toml::from_str(&config).unwrap();
            let stop = Arc::clone(&shutdown);
            let hub = thread::spawn(move || run_core(cfg, stop, Some(tx)).unwrap());
            rx.recv().unwrap();
            action();
            thread::sleep(Duration::from_millis(100));
            shutdown.store(true, Ordering::Relaxed);
            hub.join().unwrap();
        };
        let bid = |value| {
            let class = InstrumentClass::Equity;
            BusSlot::kv_update(SourceId::AstsEq, 1, class, 1, 1, 0, &[(0, value)])
        };
        let attach = |ring: &str, path: &str, value| {
            let mut producer = hw_ring::ShmSpscProducer::open(dir.join(ring)).unwrap();
            producer.register_adapter(now_ns());
            let class = InstrumentClass::Equity;
            let reg = BusSlot::path_reg(SourceId::AstsEq, 1, path, class, 1).unwrap();
            assert!(producer.push(reg) && producer.push(bid(value)));
            producer
        };
        let stored = || {
            let (registry, lvc) = (InstrumentRegistry::new(8), Lvc::new(8));
            load_snapshot(dir.join("snap"), &registry, &lvc).unwrap();
            ["TEST.MAIN.A", "TEST.MAIN.B"].map(|path| {
                let inst = registry.resolve(path)?;
                lvc.read(inst)?.get_slot(0)
            })
        };

        let mut old_b = None;
        run_while(&mut || {
            let _a = attach("a", "TEST.MAIN.A", 100);
            thread::sleep(Duration::from_millis(50));
            old_b = Some(attach("b", "TEST.MAIN.B", 200));
        });
        assert_eq!(stored(), [Some(100), Some(200)]);
        let mut old_b = old_b.unwrap();
        assert!(!old_b.ring_replaced());
        let private = std::fs::Permissions::from_mode(0o640);
        std::fs::set_permissions(dir.join("b"), private).unwrap();

        run_while(&mut || {
            assert!(old_b.push(bid(201)));
            assert!(old_b.ring_replaced());
        });
        assert_eq!(stored(), [Some(100), Some(200)]);
        let mode = std::fs::metadata(dir.join("b")).unwrap().permissions();
        assert_eq!(mode.mode() & 0o777, 0o640);

        run_while(&mut || drop(attach("b", "TEST.MAIN.B", 202)));
        assert_eq!(stored(), [Some(100), Some(202)]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
