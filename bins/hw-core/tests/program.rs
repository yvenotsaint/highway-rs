//! The hub as a program: how it starts and stops.
#![cfg(unix)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(20);

fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hw-core-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("directory");
    dir
}

/// A hub that saves a snapshot every hour.
fn start(dir: &Path, address: &str) -> Child {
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
    Command::new(env!("CARGO_BIN_EXE_hw-core"))
        .arg("--config")
        .arg(path)
        .stderr(Stdio::null())
        .spawn()
        .expect("hw-core starts")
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
    for signal in ["-TERM", "-INT"] {
        let dir = directory(signal);
        let mut hub = start(&dir, "127.0.0.1:0");
        // The rings come after the signal handlers.
        wait_until("no ring", || dir.join("adapter.ring").exists());
        let snapshot = dir.join("snapshots/lvc.snap");
        assert!(!snapshot.exists());

        let id = hub.id().to_string();
        let sent = Command::new("kill").args([signal, &id]).status();
        assert!(sent.expect("kill").success());
        let mut status = None;
        wait_until("still running", || {
            status = hub.try_wait().expect("status");
            status.is_some()
        });
        assert!(status.expect("ended").success());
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
    let mut status = None;
    wait_until("still running", || {
        status = hub.try_wait().expect("status");
        status.is_some()
    });
    assert!(!status.expect("ended").success());
    assert_eq!(std::fs::read(&ring).expect("ring"), b"of the first hub");
    std::fs::remove_dir_all(&dir).expect("removed");
}
