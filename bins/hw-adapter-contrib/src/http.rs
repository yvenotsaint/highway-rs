//! Just enough HTTP/1.1: one request per connection, with a limit on its size and time.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use serde_json::json;

/// Largest request, head and body together. More than `hw-http-gateway` forwards.
const MAX_REQUEST_BYTES: usize = 64 * 1024;

/// Time a client has to send its whole request, and again to take the response. No
/// heartbeat is sent meanwhile, so it must stay well below the 3 seconds after which
/// `hw-core` calls an adapter stale.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Response {
    pub(crate) status: &'static str,
    pub(crate) body: String,
}

impl Response {
    pub(crate) fn ok(body: String) -> Self {
        Self {
            status: "200 OK",
            body,
        }
    }

    pub(crate) fn error(status: &'static str, message: &str) -> Self {
        Self {
            status,
            body: json!({ "error": message }).to_string(),
        }
    }

    pub(crate) fn send(&self, stream: &mut TcpStream) -> io::Result<()> {
        let Self { status, body } = self;
        let text = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        write_within(stream, text.as_bytes(), client_deadline())
    }
}

/// Like `write_all`, for a client that may take the bytes slowly.
fn write_within(stream: &mut TcpStream, mut bytes: &[u8], deadline: Instant) -> io::Result<()> {
    while !bytes.is_empty() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        stream.set_write_timeout(Some(left))?;
        // CANCEL-SAFE: a response cut short is followed by closing the connection.
        match stream.write(bytes) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(count) => bytes = bytes.get(count..).unwrap_or_default(),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Request {
    /// The request line and the headers.
    pub(crate) head: String,
    pub(crate) body: String,
}

/// Read one request, however many pieces it arrives in.
///
/// If the client stops early, the request is what did arrive. `None` if that is nothing.
pub(crate) fn read_request(stream: &mut TcpStream) -> Option<Request> {
    let deadline = client_deadline();
    let mut bytes = Vec::with_capacity(4096);
    while !is_complete(&bytes) && bytes.len() < MAX_REQUEST_BYTES {
        if !read_more(stream, &mut bytes, deadline) {
            break;
        }
    }
    if bytes.is_empty() {
        return None;
    }
    let (head, body) = bytes.split_at_checked(head_len(&bytes).unwrap_or(bytes.len()))?;
    let head = String::from_utf8_lossy(head).into_owned();
    let body = content_length(&head)
        .and_then(|len| body.get(..len))
        .unwrap_or(body);
    Some(Request {
        body: String::from_utf8_lossy(body).into_owned(),
        head,
    })
}

/// Append what arrives next. `false` once nothing more will.
fn read_more(stream: &mut TcpStream, bytes: &mut Vec<u8>, deadline: Instant) -> bool {
    let mut chunk = [0_u8; 4096];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        // A timeout of zero is an error.
        if stream.set_read_timeout(Some(left)).is_err() {
            // CANCEL-SAFE: a read that times out took no bytes.
            return false;
        }
        match stream.read(&mut chunk) {
            Ok(0) => return false,
            Ok(count) => {
                // Always in range: a read returns at most the length of its buffer.
                bytes.extend_from_slice(chunk.get(..count).unwrap_or(&chunk));
                return true;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
}

fn is_complete(bytes: &[u8]) -> bool {
    let Some(head_len) = head_len(bytes) else {
        return false;
    };
    let head = String::from_utf8_lossy(bytes.get(..head_len).unwrap_or(bytes));
    let body_len = content_length(&head).unwrap_or(0);
    bytes.len() >= head_len.saturating_add(body_len)
}

/// Length of the head including the empty line that ends it.
fn head_len(bytes: &[u8]) -> Option<usize> {
    let end = |mark: &[u8]| {
        let at = bytes.windows(mark.len()).position(|w| w == mark)?;
        Some(at.saturating_add(mark.len()))
    };
    // Some clients end lines without a carriage return.
    end(b"\r\n\r\n").into_iter().chain(end(b"\n\n")).min()
}

fn content_length(head: &str) -> Option<usize> {
    head.lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse().ok())
}

fn client_deadline() -> Instant {
    let now = Instant::now();
    now.checked_add(CLIENT_TIMEOUT).unwrap_or(now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Shutdown, TcpListener};
    use std::thread;

    /// What `read_request` makes of `pieces`, sent one after the other.
    fn receive(pieces: &'static [&'static str]) -> Option<Request> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_nodelay(true).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let sender = thread::spawn(move || {
            for piece in pieces {
                client.write_all(piece.as_bytes()).unwrap();
                thread::sleep(Duration::from_millis(30));
            }
            client.shutdown(Shutdown::Write).unwrap();
        });
        let request = read_request(&mut server);
        sender.join().unwrap();
        request
    }

    #[test]
    fn reads_a_request_sent_in_pieces() {
        let request = receive(&[
            "POST /v1/contrib HTTP/1.1\r\ncontent-LENGTH: 6\r\n",
            "\r\n",
            "{\"a\"",
            ":1 and more",
        ])
        .unwrap();
        assert!(request.head.starts_with("POST /v1/contrib "));
        assert_eq!(request.body, "{\"a\":1");
    }

    #[test]
    fn keeps_what_arrived_when_the_client_stops() {
        assert_eq!(receive(&[]), None);
        assert_eq!(receive(&["GET /health"]).unwrap().head, "GET /health");
        let cut = receive(&["POST / HTTP/1.1\r\nContent-Length: 9\r\n\r\n{\"a\""]).unwrap();
        assert_eq!(cut.body, "{\"a\"");
        let no_length = receive(&["POST / HTTP/1.1\r\n\r\n{}"]).unwrap();
        assert_eq!(no_length.body, "{}");
    }

    #[test]
    fn a_client_that_does_not_read_is_given_up() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let bytes = vec![b'x'; 32 * 1024 * 1024];
        let deadline = Instant::now() + Duration::from_millis(100);
        assert!(write_within(&mut server, &bytes, deadline).is_err());
        drop(client);
    }

    #[test]
    fn errors_are_valid_json() {
        let response = Response::error("400 Bad Request", "unknown key a\"b");
        assert_eq!(response.body, r#"{"error":"unknown key a\"b"}"#);
        let plain = Response::error("404 Not Found", "not found");
        assert_eq!(plain.body, r#"{"error":"not found"}"#);
    }
}
