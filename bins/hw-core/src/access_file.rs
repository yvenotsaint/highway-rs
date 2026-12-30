//! The access rules of the hub, and following the access file while it runs.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use anyhow::{Context, Result};
use hw_access::{Change, Watcher, POLL_INTERVAL};
use hw_gateway::{RbacConfig, RbacPolicy};
use log::{info, warn};

/// The rules to start with, and the watcher of their file if they come from one.
pub(crate) fn load_rules(cfg: &RbacConfig) -> Result<(RbacPolicy, Option<Watcher>)> {
    const RBAC: &str = "the access rules under [rbac]";
    let Some(path) = cfg.access_file().context(RBAC)? else {
        return Ok((RbacPolicy::from_config(cfg).context(RBAC)?, None));
    };
    let watcher = Watcher::open(path.to_path_buf())
        .with_context(|| format!("the access file {}", path.display()))?;
    warn_if_exposed(&watcher);
    Ok((RbacPolicy::from_access(watcher.policy()), Some(watcher)))
}

fn warn_if_exposed(watcher: &Watcher) {
    if let Some(exposure) = watcher.exposure() {
        warn!("the access file: {exposure}");
    }
}

/// The thread that follows the access file, and the rules it sends.
#[derive(Default)]
pub(crate) struct Follower {
    pub(crate) updates: Option<Receiver<RbacPolicy>>,
    thread: Option<JoinHandle<()>>,
}

impl Follower {
    /// Follow the file of `watcher` until `shutdown` is set. Without a watcher nothing changes.
    pub(crate) fn start(watcher: Option<Watcher>, shutdown: &Arc<AtomicBool>) -> io::Result<Self> {
        let Some(watcher) = watcher else {
            return Ok(Self::default());
        };
        let (sender, updates) = mpsc::channel();
        let shutdown = Arc::clone(shutdown);
        let thread = thread::Builder::new()
            .name("access-file".into())
            .spawn(move || follow(watcher, &sender, &shutdown))?;
        Ok(Self {
            updates: Some(updates),
            thread: Some(thread),
        })
    }

    pub(crate) fn join(thread: Self) {
        if thread.thread.is_some_and(|thread| thread.join().is_err()) {
            warn!("access file thread panicked; changes of the file were no longer applied");
        }
    }
}

fn follow(mut watcher: Watcher, sender: &Sender<RbacPolicy>, shutdown: &AtomicBool) {
    // ORDERING: a plain stop flag; no other data is published through it.
    while !shutdown.load(Ordering::Relaxed) {
        thread::sleep(POLL_INTERVAL);
        match watcher.poll() {
            Change::None => {}
            Change::New(policy) => {
                info!("the access file changed; applying the new rules");
                warn_if_exposed(&watcher);
                // The gateway is gone, and the hub with it.
                if sender.send(RbacPolicy::from_access(policy)).is_err() {
                    break;
                }
            }
            Change::Broken(error) => {
                warn!("the access file is broken, the old rules stay in force, also for users it no longer has: {error}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{ErrorKind, Read, Write};
    use std::net::TcpStream;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use hw_gateway::rbac::sha256_hex;
    use hw_proto::{
        decode_server_msg, encode_heartbeat, encode_login, encode_subscribe, ServerMsg,
    };
    use hw_ring::ShmSpscProducer;
    use hw_types::keys::KEY_LAST;
    use hw_types::{BusSlot, InstrumentClass, SourceId, SourceStatus};

    use super::super::config::CoreConfig;
    use super::super::core::run_core;
    use super::super::sequencer::now_ns;
    use super::*;

    /// Write the rules of one user, in one step, as an administrator's program does.
    fn write_rules(path: &Path, hidden: &str) {
        let text = format!(
            "version = 1\ndefault = 'show'\n[[user]]\nname = 'demo'\n\
             token_sha256 = ['{}']\n{hidden}\n",
            sha256_hex(b"demo")
        );
        replace(path, &text);
    }

    fn replace(path: &Path, text: &str) {
        let new = path.with_extension("tmp");
        std::fs::write(&new, text).unwrap();
        std::fs::rename(&new, path).unwrap();
    }

    /// A hub with an access file, its one adapter, and one logged-in client.
    struct Setup {
        dir: PathBuf,
        shutdown: Arc<AtomicBool>,
        hub: JoinHandle<Result<()>>,
        adapter: ShmSpscProducer,
        client: TcpStream,
        received: Vec<u8>,
    }

    impl Setup {
        fn start() -> Self {
            let dir = std::env::temp_dir().join(format!("hw-core-access-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            write_rules(&dir.join("access.toml"), "");
            let config = format!(
                "runtime = {{}}\n[node]\nname = 'n'\nsnapshot_dir = '{0}/snap'\n\
                 instrument_capacity = 8\n[gateway]\ntcp = '127.0.0.1:0'\n\
                 [rbac]\nmode = 'enforced'\naccess_file = '{0}/access.toml'\n\
                 [[adapters]]\nname = 'a'\nsource_id = 1\nshm_path = '{0}/a'\ncapacity = 64\n",
                dir.display()
            );
            let cfg: CoreConfig = toml::from_str(&config).unwrap();
            let shutdown = Arc::new(AtomicBool::new(false));
            let (bound, addr) = mpsc::channel();
            let stop = Arc::clone(&shutdown);
            let hub = thread::spawn(move || run_core(cfg, stop, Some(bound)));
            let addr = addr.recv_timeout(Duration::from_secs(10)).unwrap();
            let adapter = ShmSpscProducer::open(dir.join("a")).unwrap();
            // A current time, or the hub soon takes the adapter for silent.
            adapter.register_adapter(now_ns());
            let client = TcpStream::connect(addr).unwrap();
            let limit = Some(Duration::from_millis(20));
            client.set_read_timeout(limit).unwrap();
            Self {
                dir,
                shutdown,
                hub,
                adapter,
                client,
                received: Vec::new(),
            }
        }

        fn register(&mut self, local_id: u32, path: &str) {
            let class = InstrumentClass::Equity;
            let slot = BusSlot::path_reg(SourceId::AstsEq, local_id, path, class, 1).unwrap();
            assert!(self.adapter.push(slot));
        }

        fn publish(&mut self, local_id: u32, value: i64) {
            let class = InstrumentClass::Equity;
            let pairs = [(KEY_LAST, value)];
            let slot = BusSlot::kv_update(SourceId::AstsEq, local_id, class, 1, 1, 0, &pairs);
            assert!(self.adapter.push(slot));
        }

        fn subscribe(&mut self, req_id: u32, pattern: &str) {
            let mut out = Vec::new();
            encode_subscribe(&mut out, req_id, 0, 1 << KEY_LAST, pattern);
            self.client.write_all(&out).unwrap();
        }

        fn next(&mut self) -> ServerMsg {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                if let Ok((used, msg)) = decode_server_msg(&self.received) {
                    self.received.drain(..used);
                    return msg;
                }
                assert!(Instant::now() < deadline, "no message from the hub");
                let mut chunk = [0u8; 4096];
                match self.client.read(&mut chunk) {
                    Ok(0) => panic!("connection closed"),
                    Ok(n) => self.received.extend_from_slice(&chunk[..n]),
                    Err(e) => assert_eq!(e.kind(), ErrorKind::WouldBlock),
                }
            }
        }

        /// Skip what comes before this value; a value may come as a snapshot and again as
        /// an update.
        fn await_value(&mut self, expected: i64) {
            loop {
                match self.next() {
                    ServerMsg::KvBatch { pairs, .. } if pairs == [(KEY_LAST, expected)] => break,
                    ServerMsg::Status { status, .. } => assert_eq!(status, SourceStatus::Online),
                    _ => {}
                }
            }
        }

        /// The stale notice of instrument 1; a repeat of its last value may come before it.
        fn await_stale(&mut self) {
            let stale = ServerMsg::Status {
                source: 1,
                inst: 1,
                status: SourceStatus::Stale,
            };
            loop {
                match self.next() {
                    ServerMsg::KvBatch { pairs, .. } => assert_eq!(pairs, [(KEY_LAST, 2)]),
                    other => return assert_eq!(other, stale),
                }
            }
        }

        /// Nothing but repeats of instrument 2 up to the answer to a heartbeat.
        fn settle(&mut self) {
            let mut out = Vec::new();
            encode_heartbeat(&mut out, 9);
            self.client.write_all(&out).unwrap();
            loop {
                match self.next() {
                    ServerMsg::Heartbeat { ts_ns: 9 } => break,
                    ServerMsg::KvBatch { inst: 2, .. } => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
        }

        fn stop(self) {
            // ORDERING: a plain stop flag; `join` below synchronizes with the hub.
            self.shutdown.store(true, Ordering::Relaxed);
            self.hub.join().unwrap().unwrap();
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }

    #[test]
    fn a_rewritten_access_file_applies_to_a_connected_client() {
        let mut setup = Setup::start();
        let file = setup.dir.join("access.toml");
        setup.register(1, "MOEX.TQBR.SBER");
        setup.publish(1, 1);
        let mut out = Vec::new();
        encode_login(&mut out, "demo", "test");
        setup.client.write_all(&out).unwrap();
        setup.subscribe(1, "MOEX.TQBR.*");
        // The pattern also covers the instrument if it is registered only now.
        setup.await_value(1);

        // A broken file changes nothing.
        replace(&file, "version = ");
        thread::sleep(POLL_INTERVAL * 3);
        setup.publish(1, 2);
        setup.await_value(2);

        write_rules(&file, "hide = ['MOEX.*']");
        setup.await_stale();

        setup.subscribe(2, "SIM.SPOT.*");
        let ack = setup.next();
        assert!(matches!(
            ack,
            ServerMsg::SubAck {
                resolved_count: 0,
                ..
            }
        ));
        // Nothing for the hidden instrument any more; the value of a shown one, published
        // after it, is the proof that it has been handled.
        setup.publish(1, 3);
        setup.register(2, "SIM.SPOT.DEMO");
        setup.publish(2, 4);
        assert!(matches!(setup.next(), ServerMsg::PathInfo { inst: 2, .. }));
        setup.await_value(4);
        setup.settle();
        setup.stop();
    }
}
