//! `/healthz`, `/readyz` and `/metrics`, for the operator only: one short request at a time.

use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use log::{debug, warn};

use crate::shared::Shared;

/// How often the stop flag is looked at.
const TICK: Duration = Duration::from_millis(50);

/// Time for a whole request, so that one client cannot hold up the others for long.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

const MAX_REQUEST_BYTES: usize = 8 * 1024;

/// Answer requests until `stop` is set.
pub(crate) fn run(listener: &TcpListener, shared: &Shared, stop: &AtomicBool) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    // ORDERING: a plain stop flag; no other data is published through it.
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                if let Err(e) = serve(stream, shared) {
                    debug!("admin request failed: {e}");
                }
            }
            Err(e) => {
                if e.kind() != io::ErrorKind::WouldBlock {
                    warn!("admin accept failed: {e}");
                }
                thread::sleep(TICK);
            }
        }
    }
    Ok(())
}

fn serve(mut stream: TcpStream, shared: &Shared) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
    // CANCEL-SAFE: an answer cut short is followed by closing the connection.
    let request = read_head(&mut stream)?;
    let (status, body) = answer(&request, shared);
    let length = body.len();
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
    )
}

/// The request line and the headers.
fn read_head(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let started = Instant::now();
    let mut head = Vec::new();
    let mut chunk = [0_u8; 1024];
    while !head.windows(4).any(|end| end == b"\r\n\r\n") {
        let left = REQUEST_TIMEOUT.saturating_sub(started.elapsed());
        // Fails for a timeout of zero, which is what ends a request that takes too long.
        stream.set_read_timeout(Some(left))?;
        // CANCEL-SAFE: the connection is closed without an answer.
        let count = stream.read(&mut chunk)?;
        if count == 0 || head.len() >= MAX_REQUEST_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        head.extend_from_slice(chunk.get(..count).unwrap_or(&chunk));
    }
    Ok(head)
}

fn answer(request: &[u8], shared: &Shared) -> (&'static str, String) {
    let is_get = |page: &str| request.starts_with(format!("GET {page} ").as_bytes());
    if is_get("/healthz") {
        ("200 OK", "ok\n".into())
    } else if is_get("/readyz") && shared.is_ready() {
        ("200 OK", "ready\n".into())
    } else if is_get("/readyz") {
        (
            "503 Service Unavailable",
            "the hub is not connected\n".into(),
        )
    } else if is_get("/metrics") {
        ("200 OK", shared.metrics())
    } else {
        ("404 Not Found", "not found\n".into())
    }
}
