#![forbid(unsafe_code)]

//! `hw-adapter-contrib` — isolated CONTRIB ingestion & REST endpoint.
//!
//! - Stores **only the last contributed value** per path in Redis (or local file fallback).
//! - Replays all latest values into `hw-core` over `/dev/shm/hw-in-contrib.ring` on startup.
//! - Exposes lightweight HTTP endpoints:
//!   - `POST /v1/contrib` `{ "path": "ACME.CURVE.RUB_OIS", "updated_by": "desk", "values": { "VALUE": 185000 } }`
//!   - `GET  /v1/contrib`
//!   - `GET  /health`

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use hw_contrib::{ContribPublisher, ContribStore, FileContribStore, RedisContribStore};
use hw_ring::ShmSpscProducer;
use hw_types::keys::lookup_key;
use hw_types::InstrumentClass;
use serde::Deserialize;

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

#[derive(Deserialize)]
struct ContribRequest {
    path: String,
    #[serde(default = "default_author")]
    updated_by: String,
    values: std::collections::BTreeMap<String, i64>,
}

fn default_author() -> String {
    "api".into()
}

fn run_server<S: ContribStore>(mut publisher: ContribPublisher<S>, shm_path: &Path, bind: &str) -> Result<()> {
    let replayed = publisher.replay_all()?;
    eprintln!("[hw-adapter-contrib] replayed {replayed} latest contrib records into SHM");

    let listener = TcpListener::bind(bind).with_context(|| format!("bind HTTP on {bind}"))?;
    listener.set_nonblocking(true)?;
    eprintln!("[hw-adapter-contrib] listening on http://{bind}");

    let mut last_hb = Instant::now();
    loop {
        if last_hb.elapsed() >= Duration::from_millis(500) {
            publisher.heartbeat();
            if publisher.hub_restarted() {
                let count = publisher.reattach(open_ring(shm_path)?)?;
                eprintln!("[hw-adapter-contrib] hw-core restarted; sent {count} records again");
            }
            last_hb = Instant::now();
        }
        match listener.accept() {
            Ok((mut stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = [0u8; 16 * 1024];
                if let Ok(n) = stream.read(&mut buf) {
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (status, body) = handle_http(&req, &mut publisher);
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => {
                eprintln!("[hw-adapter-contrib] accept error: {e}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn handle_http<S: ContribStore>(req: &str, publisher: &mut ContribPublisher<S>) -> (&'static str, String) {
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");

    match (method, path) {
        ("GET", "/health") => ("200 OK", r#"{"status":"ok"}"#.into()),
        ("GET", "/v1/contrib") => match publisher.store().list_all() {
            Ok(list) => ("200 OK", serde_json::to_string(&list).unwrap_or_default()),
            Err(e) => ("500 Internal Server Error", format!(r#"{{"error":"{e}"}}"#)),
        },
        ("GET", p) if p.starts_with("/v1/lvc?") => {
            let qs = p.trim_start_matches("/v1/lvc?");
            let mut path_param = String::new();
            let mut key_param = String::from("VALUE");
            for kv in qs.split('&') {
                if let Some((k, v)) = kv.split_once('=') {
                    if k == "path" {
                        path_param = v.to_string();
                    } else if k == "key" {
                        key_param = v.to_string();
                    }
                }
            }
            let Some(kid) = lookup_key(&key_param) else {
                return ("400 Bad Request", format!(r#"{{"error":"unknown key {key_param}"}}"#));
            };
            match publisher.store().get_latest(&path_param) {
                Ok(Some(rec)) => {
                    if let Some((_, raw)) = rec.pairs.iter().find(|(k, _)| *k == kid) {
                        // Rate keys use fixed scale 4 (e.g. 137500 -> 13.7500%)
                        let val = (*raw as f64) / 10_000.0;
                        let body = serde_json::json!({
                            "path": rec.path,
                            "key": key_param,
                            "value": val,
                            "as_of_ns": rec.as_of_ns,
                            "updated_by": rec.updated_by,
                            "stale": false
                        });
                        ("200 OK", body.to_string())
                    } else {
                        ("404 Not Found", r#"{"error":"key not present"}"#.into())
                    }
                }
                Ok(None) => ("404 Not Found", r#"{"error":"path not found"}"#.into()),
                Err(e) => ("500 Internal Server Error", format!(r#"{{"error":"{e}"}}"#)),
            }
        }
        ("POST", "/v1/contrib") => {
            let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
            let parsed: ContribRequest = match serde_json::from_str(body) {
                Ok(v) => v,
                Err(e) => return ("400 Bad Request", format!(r#"{{"error":"{e}"}}"#)),
            };
            let mut pairs = Vec::with_capacity(parsed.values.len());
            for (k, v) in parsed.values {
                let Some(kid) = lookup_key(&k) else {
                    return ("400 Bad Request", format!(r#"{{"error":"unknown key {k}"}}"#));
                };
                pairs.push((kid, v));
            }
            match publisher.contribute(&parsed.path, InstrumentClass::Curve, parsed.updated_by, pairs) {
                Ok(rec) => ("200 OK", serde_json::to_string(&rec).unwrap_or_default()),
                Err(e) => ("400 Bad Request", format!(r#"{{"error":"{e}"}}"#)),
            }
        }
        _ => ("404 Not Found", r#"{"error":"not found"}"#.into()),
    }
}

fn open_ring(path: &Path) -> Result<ShmSpscProducer> {
    ShmSpscProducer::open(path).with_context(|| format!("open SHM ring {}", path.display()))
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let ring = open_ring(&cli.shm_path)?;

    if let Some(ref url) = cli.redis_url {
        let store = RedisContribStore::connect(url)?;
        run_server(ContribPublisher::new(store, ring), &cli.shm_path, &cli.http_bind)
    } else {
        let store = FileContribStore::open(&cli.file_store)?;
        run_server(ContribPublisher::new(store, ring), &cli.shm_path, &cli.http_bind)
    }
}
