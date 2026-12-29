#![forbid(unsafe_code)]

//! `hw-adapter-contrib` — isolated CONTRIB ingestion & REST endpoint.
//!
//! - Stores **only the last contributed value** per path in Redis (or local file fallback).
//! - Replays all latest values into `hw-core` over `/dev/shm/hw-in-contrib.ring` on startup.
//! - Exposes lightweight HTTP endpoints:
//!   - `POST /v1/contrib` `{ "path": "ACME.CURVE.RUB_OIS", "updated_by": "desk", "values": { "VALUE": 185000 } }`
//!   - `GET  /v1/contrib`
//!   - `GET  /health`

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

mod api;
mod http;

use std::io::{self, ErrorKind};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use hw_contrib::{ContribPublisher, ContribStore, FileContribStore, RedisContribStore, Replay};
use hw_ring::ShmSpscProducer;

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Parser, Debug)]
#[command(name = "hw-adapter-contrib", about = "Highway CONTRIB adapter")]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-contrib.ring")]
    shm_path: PathBuf,
    #[arg(long, default_value = "127.0.0.1:7480")]
    http_bind: String,
    /// Redis URL (e.g. `redis://127.0.0.1:6379`). If omitted, uses `--file-store`.
    #[arg(long)]
    redis_url: Option<String>,
    #[arg(long, default_value = "/var/lib/highway/contrib-latest.json")]
    file_store: PathBuf,
}

fn run_server<S: ContribStore>(
    mut publisher: ContribPublisher<S>,
    shm_path: &Path,
    bind: &str,
) -> Result<()> {
    report(&publisher.replay_all()?);

    let listener = TcpListener::bind(bind).with_context(|| format!("bind HTTP on {bind}"))?;
    listener.set_nonblocking(true)?;
    eprintln!("[hw-adapter-contrib] listening on http://{bind}");

    let mut last_heartbeat = Instant::now();
    loop {
        if last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL {
            keep_attached(&mut publisher, shm_path)?;
            last_heartbeat = Instant::now();
        }
        match listener.accept() {
            Ok((mut stream, _)) => {
                if let Err(e) = serve(&mut stream, &mut publisher) {
                    eprintln!("[hw-adapter-contrib] client error: {e}");
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(e) => {
                eprintln!("[hw-adapter-contrib] accept error: {e}");
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// Send a heartbeat, and every stored value again if `hw-core` has restarted.
fn keep_attached<S: ContribStore>(
    publisher: &mut ContribPublisher<S>,
    shm_path: &Path,
) -> Result<()> {
    publisher.heartbeat();
    if publisher.hub_restarted() {
        eprintln!("[hw-adapter-contrib] hw-core restarted");
        report(&publisher.reattach(open_ring(shm_path)?)?);
    }
    Ok(())
}

fn report(replay: &Replay) {
    let sent = replay.sent;
    eprintln!("[hw-adapter-contrib] replayed {sent} latest contrib records into SHM");
    for path in &replay.skipped {
        eprintln!(
            "[hw-adapter-contrib] the store has the invalid or private path {path:?}; left out"
        );
    }
}

/// Answer the one request of a connection.
fn serve<S: ContribStore>(
    stream: &mut TcpStream,
    publisher: &mut ContribPublisher<S>,
) -> io::Result<()> {
    // Some systems pass the listener's mode on to its connections.
    stream.set_nonblocking(false)?;
    // `hw-core` calls an adapter stale after 3 seconds. Each of these steps may take most
    // of that, so none starts late after a heartbeat.
    publisher.heartbeat();
    let Some(request) = http::read_request(stream) else {
        return Ok(());
    };
    publisher.heartbeat();
    let response = api::handle(&request, publisher);
    publisher.heartbeat();
    response.send(stream)
}

fn open_ring(path: &Path) -> Result<ShmSpscProducer> {
    ShmSpscProducer::open(path).with_context(|| format!("open SHM ring {}", path.display()))
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let ring = open_ring(&cli.shm_path)?;

    if let Some(ref url) = cli.redis_url {
        let store = RedisContribStore::connect(url)?;
        run_server(
            ContribPublisher::new(store, ring),
            &cli.shm_path,
            &cli.http_bind,
        )
    } else {
        let store = FileContribStore::open(&cli.file_store)?;
        run_server(
            ContribPublisher::new(store, ring),
            &cli.shm_path,
            &cli.http_bind,
        )
    }
}
