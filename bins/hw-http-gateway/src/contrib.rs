//! Forwards contributed values to `hw-adapter-contrib`.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hw_access::Identity;
use hw_types::keys::KEY_CONTRIB_ASOF;
use hw_types::{InstrumentPath, KeyId};
use serde::Deserialize;
use serde_json::Value;

use crate::cache::SharedCache;
use crate::http::Response;

const TIMEOUT: Duration = Duration::from_secs(3);

/// Largest answer read from the adapter.
const MAX_ANSWER_BYTES: u64 = 1024 * 1024;

/// The path of a contribution, read as `hw-adapter-contrib` reads it: the same reader, which
/// also refuses a second `path`.
#[derive(Deserialize)]
struct Target {
    path: String,
}

/// Why `user` may not send `body` to the adapter, or `None` if they may.
pub(crate) fn refusal(user: &Identity, body: &str) -> Option<Response> {
    // One answer for a missing right and a hidden path, whether the path exists or not.
    let forbidden = || Response::error("403 Forbidden", "not allowed to contribute this value");
    if !user.can_contribute {
        return Some(forbidden());
    }
    let Ok(target) = serde_json::from_str::<Target>(body) else {
        let message = "expected a JSON object with a path";
        return Some(Response::error("400 Bad Request", message));
    };
    let Ok(path) = InstrumentPath::parse(&target.path) else {
        return Some(Response::error("400 Bad Request", "invalid path"));
    };
    (!user.view.shows(path.as_str())).then(forbidden)
}

/// Send `body` to the adapter, and store what it replies.
pub(crate) fn forward(contrib_addr: &str, body: &str, cache: &SharedCache) -> Response {
    let Ok(mut stream) = connect(contrib_addr) else {
        return Response::error("502 Bad Gateway", "hw-adapter-contrib unreachable");
    };
    let request = format!(
        "POST /v1/contrib HTTP/1.1\r\nHost: {contrib_addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    if stream.write_all(request.as_bytes()).is_err() {
        return Response::error("502 Bad Gateway", "contrib write failed");
    }
    let mut answer = Vec::new();
    if let Err(e) = stream.take(MAX_ANSWER_BYTES).read_to_end(&mut answer) {
        // What did arrive may still be a whole answer.
        eprintln!("[hw-http-gateway] contrib answer cut short: {e}");
    }
    let answer = String::from_utf8_lossy(&answer);
    let reply = answer.split_once("\r\n\r\n").map_or("{}", |(_, rest)| rest);
    if !answer.starts_with("HTTP/1.1 200") {
        return Response::json("400 Bad Request", reply.to_string());
    }
    if let Ok(record) = serde_json::from_str(reply) {
        store(&record, cache);
    }
    Response::json("200 OK", reply.to_string())
}

fn connect(addr: &str) -> io::Result<TcpStream> {
    let mut last_error = io::Error::from(io::ErrorKind::AddrNotAvailable);
    for candidate in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&candidate, TIMEOUT) {
            // CANCEL-SAFE: a connection that takes too long is closed before anything is sent.
            Ok(stream) => {
                stream.set_read_timeout(Some(TIMEOUT))?;
                stream.set_write_timeout(Some(TIMEOUT))?;
                // CANCEL-SAFE: a timeout ends this request and closes its connection.
                return Ok(stream);
            }
            Err(e) => last_error = e,
        }
    }
    Err(last_error)
}

/// Store an reply record: `{"path": ..., "as_of_ns": ..., "pairs": [[key id, value], ...]}`.
fn store(record: &Value, cache: &SharedCache) {
    let path = record.get("path").and_then(Value::as_str);
    let pairs = record.get("pairs").and_then(Value::as_array);
    if let (Some(path), Some(pairs)) = (path, pairs) {
        // `hw-core` sends the time of entry as a value too, so an earlier one may be stored.
        let as_of = record.get("as_of_ns").and_then(Value::as_i64);
        let pairs = pairs.iter().filter_map(key_and_value);
        cache
            .write()
            .contribute(path, pairs.chain(as_of.map(|ns| (KEY_CONTRIB_ASOF, ns))));
    }
}

fn key_and_value(pair: &Value) -> Option<(KeyId, i64)> {
    let key = KeyId::try_from(pair.get(0)?.as_u64()?).ok()?;
    Some((key, pair.get(1)?.as_i64()?))
}
