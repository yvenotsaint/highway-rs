//! Keeps the cache filled from `hw-core`, reconnecting whenever the connection ends.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hw_proto::{
    decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes, ProtoError,
};
use hw_types::keys::all_keys_mask;
use hw_types::stream_class;

use crate::cache::SharedCache;

const RECONNECT_DELAY: Duration = Duration::from_secs(2);

/// After this long without a message, `hw-core` is asked for a sign of life.
const QUIET: Duration = Duration::from_secs(1);

/// After this long without a message, the connection counts as dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(5);

pub(crate) fn run(addr: &str, token: &str, cache: &SharedCache) {
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => {
                if let Err(e) = receive(stream, token, cache) {
                    eprintln!("[hw-http-gateway] connection to {addr} failed: {e}");
                }
            }
            Err(e) => eprintln!("[hw-http-gateway] connect {addr} failed: {e}"),
        }
        cache.write().connected = false;
        thread::sleep(RECONNECT_DELAY);
    }
}

/// Subscribe to everything and store it until `hw-core` closes the connection.
fn receive(mut stream: TcpStream, token: &str, cache: &SharedCache) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut out = Vec::with_capacity(256);
    encode_login(&mut out, token, "hw-http-gateway");
    encode_subscribe_classes(
        &mut out,
        1,
        100,
        all_keys_mask(),
        stream_class::CLASS_KV,
        "*",
    );
    stream.write_all(&out)?;
    stream.set_read_timeout(Some(QUIET))?;
    stream.set_write_timeout(Some(SILENCE_LIMIT))?;
    // CANCEL-SAFE: a read that times out took no bytes; a write that does ends the connection.
    let mut last_message = Instant::now();

    let mut input = Vec::with_capacity(16 * 1024);
    let mut chunk = [0_u8; 8192];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(()),
            // Always in range: a read returns at most the length of its buffer.
            Ok(count) => {
                input.extend_from_slice(chunk.get(..count).unwrap_or(&chunk));
                last_message = Instant::now();
                cache.write().connected = true;
            }
            Err(e) if nothing_came(&e) && last_message.elapsed() < SILENCE_LIMIT => {
                out.clear();
                encode_heartbeat(&mut out, now_ns());
                stream.write_all(&out)?;
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
        apply_frames(&mut input, cache);
    }
}

/// Systems differ in what a read reports that found nothing in time.
fn nothing_came(error: &io::Error) -> bool {
    let kind = error.kind();
    kind == io::ErrorKind::WouldBlock || kind == io::ErrorKind::TimedOut
}

fn now_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| u64::try_from(now.as_nanos()).unwrap_or(u64::MAX))
}

/// Store every complete frame in `input` and remove it.
fn apply_frames(input: &mut Vec<u8>, cache: &SharedCache) {
    loop {
        match decode_server_msg(input) {
            Ok((consumed, msg)) => {
                input.drain(..consumed);
                cache.write().apply(msg);
            }
            Err(ProtoError::Incomplete) => break,
            Err(_) => {
                input.clear();
                break;
            }
        }
    }
}
