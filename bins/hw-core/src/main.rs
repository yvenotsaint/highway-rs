#![forbid(unsafe_code)]

//! `hw-core` — single-process zero-alloc SecDef-first KV market-data hub.
//!
//! - Ingests fixed 128 B `BusSlot` records from isolated adapter processes over SHM SPSC rings
//! - Applies updates to the pre-allocated Seqlock KV LVC (`hw-lvc`)
//! - Fans out over a non-blocking Broadcast Ring to `hw-gateway` (`mio`/epoll on VM)
//! - Persists atomic `lvc.snap` + `registry.snap` periodically and on shutdown

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use hw_gateway::{GatewayConfig, GatewayServer, RbacConfig, RbacPolicy};
use hw_lvc::{load_snapshot, save_snapshot, InstrumentRegistry, Lvc};
use hw_ring::{BroadcastRing, ShmSpscConsumer};
use hw_types::{BusSlot, InstrumentClass, RecordKind, SourceId, SourceStatus};
use serde::Deserialize;
use log::{info, warn};

const SEQUENCER_BATCH_LIMIT: usize = 256;
const ADAPTER_HEARTBEAT_TIMEOUT_NS: u64 = 3_000_000_000;

#[derive(Parser, Debug)]
#[command(name = "hw-core", about = "Highway v1 core hub")]
struct Cli {
    #[arg(long, short, default_value = "deploy/highway.example.toml")]
    config: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CoreConfig {
    pub node: NodeConfig,
    pub runtime: RuntimeConfig,
    pub gateway: GatewaySection,
    #[serde(default)]
    pub adapters: Vec<AdapterRingConfig>,
    #[serde(default)]
    pub rbac: RbacConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeConfig {
    pub name: String,
    #[serde(default = "default_instrument_capacity")]
    pub instrument_capacity: usize,
    #[serde(default = "default_broadcast_capacity")]
    pub broadcast_capacity: usize,
    /// Order book depth per instrument (1..=50, default 20; configurable on restart).
    #[serde(default = "default_book_depth")]
    pub book_depth: usize,
    /// Maximum concurrent instruments with active L2 order books (default 16384).
    #[serde(default = "default_max_books")]
    pub max_books: usize,
    pub snapshot_dir: PathBuf,
    #[serde(default = "default_snapshot_interval_s")]
    pub snapshot_interval_s: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    #[serde(default = "default_profile")]
    pub profile: String,
    #[serde(default = "default_idle_strategy")]
    pub idle_strategy: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GatewaySection {
    pub tcp: SocketAddr,
    #[serde(default = "default_max_sessions")]
    pub max_sessions: usize,
    #[serde(default = "default_heartbeat_ms")]
    pub heartbeat_ms: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AdapterRingConfig {
    pub name: String,
    pub source_id: u16,
    pub shm_path: PathBuf,
    #[serde(default = "default_spsc_capacity")]
    pub capacity: usize,
}

fn default_instrument_capacity() -> usize {
    262_144
}
fn default_broadcast_capacity() -> usize {
    65_536
}
fn default_book_depth() -> usize {
    hw_lvc::DEFAULT_BOOK_DEPTH
}
fn default_max_books() -> usize {
    16_384
}
fn default_snapshot_interval_s() -> u64 {
    60
}
fn default_profile() -> String {
    "vm".into()
}
fn default_idle_strategy() -> String {
    "spin_then_yield".into()
}
fn default_max_sessions() -> usize {
    1200
}
fn default_heartbeat_ms() -> u32 {
    1000
}
fn default_spsc_capacity() -> usize {
    65_536
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

struct AdapterLink {
    name: String,
    source_id: u16,
    source: SourceId,
    ring: ShmSpscConsumer,
    marked_stale: bool,
    /// O(1) map from adapter-local `inst` ID -> canonical global `InstrumentId`.
    local_to_global: Vec<u32>,
}

pub fn run_core(
    cfg: CoreConfig,
    shutdown: Arc<AtomicBool>,
    on_bound: Option<std::sync::mpsc::Sender<SocketAddr>>,
) -> Result<()> {
    info!(
        "starting hw-core node={} profile={} idle={} instruments={}",
        cfg.node.name, cfg.runtime.profile, cfg.runtime.idle_strategy, cfg.node.instrument_capacity
    );

    let registry = InstrumentRegistry::new(cfg.node.instrument_capacity);
    let lvc = Lvc::with_book_config(
        cfg.node.instrument_capacity,
        cfg.node.book_depth,
        cfg.node.max_books.min(cfg.node.instrument_capacity).max(1),
    );
    let bcast = BroadcastRing::new(cfg.node.broadcast_capacity);

    // Warm-start from last atomic LVC + registry snapshot if present.
    match load_snapshot(&cfg.node.snapshot_dir, &registry, &lvc) {
        Ok(Some(stats)) => info!(
            "restored warm-start snapshot seq={} instruments={} bytes={} (live feeds STALE, CONTRIB ONLINE)",
            stats.seq, stats.instruments_saved, stats.bytes_written
        ),
        Ok(None) => info!("no existing snapshot found; cold start"),
        Err(e) => warn!("snapshot restore failed ({e}); continuing cold"),
    }

    // Create SHM SPSC rings for each isolated adapter process.
    let mut adapters = Vec::with_capacity(cfg.adapters.len());
    for a in &cfg.adapters {
        if let Some(parent) = a.shm_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let ring = ShmSpscConsumer::create(&a.shm_path, a.capacity, a.source_id)
            .with_context(|| format!("create SHM ring for adapter {}", a.name))?;
        info!(
            "SHM SPSC ring ready adapter={} shm={} cap={}",
            a.name,
            a.shm_path.display(),
            a.capacity
        );
        adapters.push(AdapterLink {
            name: a.name.clone(),
            source_id: a.source_id,
            source: SourceId::from_u16(a.source_id),
            ring,
            marked_stale: false,
            local_to_global: Vec::with_capacity(4096),
        });
    }

    // Spawn gateway worker thread (`mio`/epoll on VM).
    let gw_shutdown = Arc::clone(&shutdown);
    let gw_lvc = Arc::clone(&lvc);
    let gw_reg = Arc::clone(&registry);
    let gw_ring = Arc::clone(&bcast);
    let gw_cfg = GatewayConfig {
        bind_addr: cfg.gateway.tcp,
        max_sessions: cfg.gateway.max_sessions,
        heartbeat_ms: cfg.gateway.heartbeat_ms,
        rbac: RbacPolicy::from_config(&cfg.rbac),
    };
    let gw_handle = thread::Builder::new()
        .name("gw-worker-0".into())
        .spawn(move || {
            let server = GatewayServer::new(gw_cfg, gw_lvc, gw_reg, &gw_ring);
            if let Err(e) = server.run(gw_shutdown, on_bound) {
                warn!("gateway worker exited with error: {e}");
            }
        })?;

    // Spawn periodic LVC snapshotter thread (housekeeping).
    let snap_shutdown = Arc::clone(&shutdown);
    let snap_dir = cfg.node.snapshot_dir.clone();
    let snap_interval = Duration::from_secs(cfg.node.snapshot_interval_s.max(5));
    let snap_lvc = Arc::clone(&lvc);
    let snap_reg = Arc::clone(&registry);
    let snap_ring = Arc::clone(&bcast);
    let snap_handle = thread::Builder::new()
        .name("lvc-snapshotter".into())
        .spawn(move || {
            let mut last = Instant::now();
            while !snap_shutdown.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(200));
                if last.elapsed() >= snap_interval {
                    let seq = snap_ring.latest_seq();
                    if let Err(e) = save_snapshot(&snap_dir, &snap_reg, &snap_lvc, seq) {
                        warn!("periodic LVC snapshot failed: {e}");
                    }
                    last = Instant::now();
                }
            }
            // Final snapshot on clean shutdown.
            let seq = snap_ring.latest_seq();
            if let Err(e) = save_snapshot(&snap_dir, &snap_reg, &snap_lvc, seq) {
                warn!("shutdown LVC snapshot failed: {e}");
            }
        })?;

    // Sequencer hot loop (single writer for LVC + BroadcastRing).
    let busy_spin = cfg.runtime.idle_strategy == "busy_spin";
    let mut idle_spins: u32 = 0;
    let mut last_hb_check = Instant::now();

    while !shutdown.load(Ordering::Relaxed) {
        let mut processed = 0usize;

        for link in &mut adapters {
            for _ in 0..SEQUENCER_BATCH_LIMIT {
                let Some(mut slot) = link.ring.pop() else {
                    break;
                };
                processed += 1;
                link.marked_stale = false;

                if slot.kind() == RecordKind::PathReg {
                    if let Some(reg) = slot.as_path_reg() {
                        if let Some(path) = reg.path_str() {
                            let local_id = slot.hdr.inst as usize;
                            if let Some(global_id) = registry.get_or_register(
                                path,
                                SourceId::from_u16(slot.hdr.source),
                                InstrumentClass::from_u8(reg.class),
                            ) {
                                if local_id > 0 {
                                    if link.local_to_global.len() <= local_id {
                                        link.local_to_global.resize(local_id + 1, 0);
                                    }
                                    link.local_to_global[local_id] = global_id;
                                }
                                slot.hdr.inst = global_id;
                            }
                        }
                    }
                    bcast.publish(slot);
                    continue;
                }

                // Remap adapter-local ID to canonical global InstrumentId if registered.
                let local_id = slot.hdr.inst as usize;
                if local_id > 0 && local_id < link.local_to_global.len() {
                    let mapped = link.local_to_global[local_id];
                    if mapped != 0 {
                        slot.hdr.inst = mapped;
                    }
                }

                // Assign global seq via broadcast ring after applying to LVC.
                let next_seq = bcast.latest_seq().wrapping_add(1);
                slot.hdr.seq = next_seq;
                lvc.apply(&slot);
                bcast.publish(slot);
            }
        }

        // Check isolated adapter liveness every 500 ms.
        if last_hb_check.elapsed() >= Duration::from_millis(500) {
            let now = now_ns();
            for link in &mut adapters {
                let hb = link.ring.last_heartbeat_ns();
                if hb > 0
                    && !link.marked_stale
                    && now.saturating_sub(hb) > ADAPTER_HEARTBEAT_TIMEOUT_NS
                {
                    warn!("adapter={} heartbeat timeout; marking source STALE", link.name);
                    link.marked_stale = true;
                    let seq = bcast.latest_seq().wrapping_add(1);
                    let affected =
                        lvc.mark_source_status_raw(link.source_id, seq, now, SourceStatus::Stale);
                    let mut st = BusSlot::status(
                        link.source,
                        0,
                        SourceStatus::Stale,
                        0,
                        link.ring.epoch(),
                        now,
                    );
                    st.hdr.source = link.source_id;
                    bcast.publish(st);
                    info!(
                        "adapter={} marked {} source instruments STALE",
                        link.name,
                        affected.len()
                    );
                }
            }
            last_hb_check = Instant::now();
        }

        if processed == 0 {
            idle_spins = idle_spins.saturating_add(1);
            if busy_spin {
                std::hint::spin_loop();
            } else if idle_spins < 100 {
                std::hint::spin_loop();
            } else if idle_spins < 200 {
                thread::yield_now();
            } else {
                thread::sleep(Duration::from_micros(200));
            }
        } else {
            idle_spins = 0;
        }
    }

    let _ = gw_handle.join();
    let _ = snap_handle.join();
    Ok(())
}

struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }
    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!("[{}] {}: {}", record.level(), record.target(), record.args());
        }
    }
    fn flush(&self) {}
}

static LOGGER: StderrLogger = StderrLogger;

fn main() -> Result<()> {
    let _ = log::set_logger(&LOGGER);
    log::set_max_level(log::LevelFilter::Info);

    let cli = Cli::parse();
    let raw = std::fs::read_to_string(&cli.config)
        .with_context(|| format!("read config {}", cli.config.display()))?;
    let cfg: CoreConfig = toml::from_str(&raw)?;
    let shutdown = Arc::new(AtomicBool::new(false));
    run_core(cfg, shutdown, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_proto::{decode_server_msg, encode_login, encode_subscribe, ServerMsg};
    use hw_ring::ShmSpscProducer;
    use hw_types::keys::{KEY_BID, KEY_OFFER, KEY_VOLTODAY};
    use hw_types::flags;
    use std::io::{Read, Write};
    use std::net::TcpStream;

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
        let push_inst = |shm: &PathBuf, gate_id: u16, local_id: u32, path: &str, pairs: &[(u16, i64)]| {
            let mut p = ShmSpscProducer::open(shm).unwrap();
            p.register_adapter(now_ns());
            let mut reg = BusSlot::path_reg(SourceId::AstsEq, local_id, path, InstrumentClass::Unknown, now_ns()).unwrap();
            reg.hdr.source = gate_id;
            assert!(p.push(reg));
            let mut kv = BusSlot::kv_update(SourceId::AstsEq, local_id, InstrumentClass::Unknown, now_ns(), now_ns(), flags::LAST_IN_TXN, pairs);
            kv.hdr.source = gate_id;
            assert!(p.push(kv));
        };

        push_inst(&shm_md, 1, 1, "MOEX.TQBR.LKOH", &[(KEY_BID, 715050)]);
        push_inst(&shm_asts_desk1, 100, 1, "PRIV.DESK1.ACC01.CASH_RUB_T0", &[(KEY_CASH_AVAIL, 5_000_000), (KEY_CASH_NET_OBLIG, -200_000)]);
        push_inst(&shm_asts_desk1, 100, 2, "PRIV.DESK1.ACC01.POS_SBER_T1", &[(KEY_POS_CURRENT, 150)]);
        push_inst(&shm_p2_desk1, 200, 1, "PRIV.DESK1.77001.CASH_RUB", &[(KEY_CASH_AVAIL, 8_000_000)]);
        push_inst(&shm_asts_fund2, 101, 1, "PRIV.FUND2.ACC01.CASH_RUB_T0", &[(KEY_CASH_AVAIL, 9_900_000)]);

        thread::sleep(Duration::from_millis(80));

        let query_count = |token: &str, pattern: &str| -> u32 {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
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
}
