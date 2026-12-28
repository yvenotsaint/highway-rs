//! From the made-up gateway through the adapter and the real `hw-core` to `hw-tap`.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;

use dbn::SystemCode;

use crate::gateway::Gateway;
use crate::program::{directory, wait_until, Program};
use crate::records::*;

/// Build the two other programs next to the adapter, and return their directory.
fn build() -> PathBuf {
    let bin = Path::new(env!("CARGO_BIN_EXE_hw-adapter-databento"));
    let dir = bin.parent().unwrap();
    let mut cargo = Command::new(env!("CARGO"));
    cargo
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "build",
            "--offline",
            "--locked",
            "-p",
            "hw-core",
            "-p",
            "hw-tap",
        ])
        .arg("--target-dir")
        .arg(dir.parent().unwrap());
    if dir.ends_with("release") {
        cargo.arg("--release");
    }
    assert!(cargo.status().unwrap().success());
    dir.to_owned()
}

fn start_hub(programs: &Path, dir: &Path, address: &str) -> Program {
    let config = format!(
        r#"
[node]
name = "test"
instrument_capacity = 64
broadcast_capacity = 1024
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
name = "databento"
source_id = 6
shm_path = "{}"
capacity = 1024
"#,
        dir.join("snapshots").display(),
        dir.join("ring").display()
    );
    let path = dir.join("hub.toml");
    std::fs::write(&path, config).unwrap();
    let mut hub = Command::new(programs.join("hw-core"));
    Program::start(hub.arg("--config").arg(path), dir, "hub.log")
}

#[test]
fn a_client_sees_the_market() {
    let programs = build();
    let dir = directory("client");
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap().to_string();
    drop(free);
    let hub = start_hub(&programs, &dir, &address);
    wait_until("ring", || dir.join("ring").exists());

    let gateway = Gateway::new();
    let gateway_address = gateway.address();
    let arguments = [
        "--dataset",
        "GLBX.MDP3",
        "--symbols",
        "ZZH1",
        "--schemas",
        "mbo,trades",
        "--gateway",
        &gateway_address,
    ];
    let mut adapter = Program::adapter(&dir, &arguments);
    let (mut session, _) = gateway.begin();
    session.send(&definition(CME, 7, "ZZH1", 'F'));
    session.send(&system(1, SystemCode::ReplayCompleted));
    let requests = [session.request(), session.request()];
    assert_eq!(requests.map(|r| r["schema"].clone()), ["mbo", "trades"]);

    wait_until("port", || std::net::TcpStream::connect(&address).is_ok());
    let start_tap = |log| {
        let mut tap = Command::new(programs.join("hw-tap"));
        tap.args(["--addr", &address, "--pattern", "CME.*"]);
        Program::start(tap.args(["--books", "--trades"]), &dir, log)
    };
    // This client is there before the book, so the book comes as changes.
    let tap = start_tap("tap.log");
    let sees = |what: &str| {
        wait_until(what, || tap.output().contains(what));
    };
    sees("path=CME.FUT.ZZH1");
    for record in &snapshot(7, 5, 100, 125) {
        session.send(record);
    }
    sees("BOOK_DELTA");
    sees("BID=100");
    sees("OFFER=125");
    // This one comes later, and gets the book as a whole.
    let late = start_tap("late.log");
    wait_until("the whole book", || {
        let output = late.output();
        output.contains("BOOK_SNAP") && output.contains("bids=1 asks=1")
    });
    session.send(&trade(CME, 7, 6, 125, 3));
    sees("px=125 qty=3 side=2");
    session.send(&order(7, 7, 'A', 'B', 110, 2, LAST));
    sees("BID=110");

    // The end of the adapter is the end of its prices.
    adapter.stop();
    sees("status=Stale");
    drop((late, tap, hub));
    std::fs::remove_dir_all(&dir).unwrap();
}
