//! The hub as a program: how it starts and stops.
#![cfg(unix)]

use std::fs::File;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::thread;
use std::time::{Duration, Instant};

use nix::sys::signal::{SigSet, Signal};

const WAIT: Duration = Duration::from_secs(20);

fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hw-core-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("directory");
    dir
}

/// A hub that ends with the test, also when the test fails.
struct Hub(Child);

impl Drop for Hub {
    fn drop(&mut self) {
        // Fails if it has ended, as it should.
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

impl Hub {
    fn send(&self, signal: &str) {
        let id = self.0.id().to_string();
        let sent = Command::new("kill").args([signal, &id]).status();
        assert!(sent.expect("kill").success());
    }

    /// `None` if it is still running after [`WAIT`].
    fn end(&mut self) -> Option<ExitStatus> {
        let give_up = Instant::now() + WAIT;
        while Instant::now() < give_up {
            if let Some(status) = self.0.try_wait().expect("status") {
                return Some(status);
            }
            thread::sleep(Duration::from_millis(10));
        }
        None
    }
}

/// A hub that saves a snapshot every hour, and writes its log into `dir`.
fn start(dir: &Path, address: &str) -> Hub {
    let snapshots = dir.join("snapshots");
    let ring = dir.join("adapter.ring");
    let config = format!(
        r#"
[node]
name = "test"
instrument_capacity = 64
broadcast_capacity = 64
snapshot_dir = "{}"
snapshot_interval_s = 3600
[runtime]
profile = "vm"
idle_strategy = "spin_then_yield"
[gateway]
tcp = "{address}"
max_sessions = 4
heartbeat_ms = 1000
[[adapters]]
name = "adapter"
source_id = 1
shm_path = "{}"
capacity = 64
"#,
        snapshots.display(),
        ring.display()
    );
    let path = dir.join("hub.toml");
    std::fs::write(&path, config).expect("configuration");
    let log = File::create(dir.join("hub.log")).expect("log");
    let hub = Command::new(env!("CARGO_BIN_EXE_hw-core"))
        .arg("--config")
        .arg(path)
        .stderr(log)
        .spawn();
    Hub(hub.expect("hw-core starts"))
}

fn wait_until(what: &str, mut is_done: impl FnMut() -> bool) {
    let give_up = Instant::now() + WAIT;
    while !is_done() {
        assert!(Instant::now() < give_up, "{what}");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_signal_saves_a_snapshot_and_ends_the_hub() {
    // As if the program that starts the hub had blocked them. A test failed for that reason once.
    let stops = SigSet::from_iter([Signal::SIGINT, Signal::SIGTERM]);
    stops.thread_block().expect("blocked");
    for signal in ["-TERM", "-INT"] {
        let dir = directory(signal);
        let mut hub = start(&dir, "127.0.0.1:0");
        // The rings come after the signal handlers.
        wait_until("no ring", || dir.join("adapter.ring").exists());
        let snapshot = dir.join("snapshots/lvc.snap");
        assert!(!snapshot.exists());

        hub.send(signal);
        let Some(status) = hub.end() else {
            // A second signal tells whether the first one was lost: then the hub saves a
            // snapshot and ends with 0. If it hangs after the first, it ends with 1.
            hub.send(signal);
            let second = hub.end();
            let log = std::fs::read_to_string(dir.join("hub.log"));
            panic!("still running after {signal}; after a second one: {second:?}; log: {log:?}");
        };
        assert!(status.success());
        assert!(snapshot.exists());
        std::fs::remove_dir_all(&dir).expect("removed");
    }
}

#[test]
fn a_hub_without_its_port_ends_and_leaves_the_rings_alone() {
    let dir = directory("port");
    let ring = dir.join("adapter.ring");
    std::fs::write(&ring, "of the first hub").expect("ring");
    let other = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = other.local_addr().expect("address").to_string();
    let mut hub = start(&dir, &address);
    let status = hub.end().expect("still running");
    assert!(!status.success());
    assert_eq!(std::fs::read(&ring).expect("ring"), b"of the first hub");
    std::fs::remove_dir_all(&dir).expect("removed");
}
