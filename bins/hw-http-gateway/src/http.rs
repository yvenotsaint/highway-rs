//! Just enough HTTP/1.1: one request per connection, with a limit on its size and time.

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::{Duration, Instant};

use serde_json::json;

/// Largest request, head and body together.
const MAX_REQUEST_BYTES: usize = 32 * 1024;

/// Time a client has to send its whole request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Time a client has to take the whole response.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Time to keep discarding the input of a refused request.
const DISCARD_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) struct Response {
    pub(crate) status: &'static str,
    pub(crate) content_type: &'static str,
    pub(crate) body: String,
    /// More header lines, each ending in `\r\n`.
    pub(crate) headers: String,
}

impl Response {
    pub(crate) fn json(status: &'static str, body: String) -> Self {
        Self {
            status,
            content_type: "application/json",
            body,
            headers: String::new(),
        }
    }

    pub(crate) fn error(status: &'static str, message: &str) -> Self {
        Self::json(status, json!({ "error": message }).to_string())
    }

    /// `allow_origin` is the web page that may read the answer from another address.
    pub(crate) fn send(
        &self,
        stream: &mut TcpStream,
        allow_origin: Option<&str>,
    ) -> io::Result<()> {
        let Self {
            status,
            content_type,
            body,
            headers,
        } = self;
        let cors = allow_origin.map_or(String::new(), |origin| {
            format!("Access-Control-Allow-Origin: {origin}\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Authorization, Content-Type\r\n")
        });
        let text = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{headers}{cors}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        write_within(stream, text.as_bytes(), deadline_in(RESPONSE_TIMEOUT))
    }
}

/// Like `write_all`, for a client that may take the bytes slowly.
fn write_within(stream: &mut TcpStream, mut bytes: &[u8], deadline: Instant) -> io::Result<()> {
    while !bytes.is_empty() {
        let left = deadline.saturating_duration_since(Instant::now());
        // Fails for a timeout of zero, which is what ends a response that takes too long.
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

impl Request {
    /// The trimmed values of the header `name`.
    pub(crate) fn header<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        headers(&self.head, name)
    }
}

fn headers<'a>(head: &'a str, name: &'a str) -> impl Iterator<Item = &'a str> {
    head.lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .filter(move |(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

/// Why a request was not read to its end.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Nothing was sent, or the connection broke: nobody waits for an answer.
    Gone,
    Incomplete,
    TimedOut,
    TooLarge,
    BadLength,
    LengthRequired,
}

impl Refusal {
    pub(crate) fn response(&self) -> Option<Response> {
        let (status, message) = match self {
            Self::Gone => return None,
            Self::Incomplete => ("400 Bad Request", "incomplete request"),
            Self::TimedOut => ("408 Request Timeout", "request took too long"),
            Self::TooLarge => ("413 Content Too Large", "request too large"),
            Self::BadLength => ("400 Bad Request", "invalid Content-Length"),
            Self::LengthRequired => ("411 Length Required", "missing Content-Length"),
        };
        Some(Response::error(status, message))
    }
}

/// Read one request, however many pieces it arrives in.
pub(crate) fn read_request(stream: &mut TcpStream) -> Result<Request, Refusal> {
    let mut input = Input {
        stream,
        bytes: Vec::with_capacity(4096),
        deadline: deadline_in(REQUEST_TIMEOUT),
    };
    let mut searched = 0_usize;
    let head_len = loop {
        if let Some(len) = head_len(&input.bytes, searched) {
            break len;
        }
        // The end of the head may lie across two reads.
        searched = input.bytes.len().saturating_sub(3);
        input.read_more()?;
    };
    let head = lossy(input.bytes.get(..head_len));
    let total = head_len.saturating_add(body_len(&head)?);
    if total > MAX_REQUEST_BYTES {
        return Err(Refusal::TooLarge);
    }
    while input.bytes.len() < total {
        input.read_more()?;
    }
    let body = lossy(input.bytes.get(head_len..total));
    Ok(Request { head, body })
}

/// Let a refused client finish sending: closing while its input is unread would reset the
/// connection, and the client could lose the answer.
pub(crate) fn discard_rest(stream: &mut TcpStream) {
    if stream.shutdown(Shutdown::Write).is_err() {
        return;
    }
    let mut input = Input {
        stream,
        bytes: Vec::new(),
        deadline: deadline_in(DISCARD_TIMEOUT),
    };
    while input.read_more().is_ok() {
        input.bytes.clear();
    }
}

fn deadline_in(time: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(time).unwrap_or(now)
}

fn lossy(bytes: Option<&[u8]>) -> String {
    String::from_utf8_lossy(bytes.unwrap_or_default()).into_owned()
}

/// Length of the head including the empty line that ends it, if it lies after `from`.
fn head_len(bytes: &[u8], from: usize) -> Option<usize> {
    let rest = bytes.get(from..)?;
    let end = |mark: &[u8]| {
        let at = rest.windows(mark.len()).position(|w| w == mark)?;
        Some(from.saturating_add(at).saturating_add(mark.len()))
    };
    // Some clients end lines without a carriage return.
    end(b"\r\n\r\n").into_iter().chain(end(b"\n\n")).min()
}

fn body_len(head: &str) -> Result<usize, Refusal> {
    let chunked = headers(head, "transfer-encoding").next().is_some();
    match headers(head, "content-length").next() {
        Some(len) if !chunked => len.parse().map_err(|_| Refusal::BadLength),
        _ if head.starts_with("POST ") => Err(Refusal::LengthRequired),
        _ => Ok(0),
    }
}

struct Input<'a> {
    stream: &'a mut TcpStream,
    bytes: Vec<u8>,
    deadline: Instant,
}

impl Input<'_> {
    fn read_more(&mut self) -> Result<(), Refusal> {
        if self.bytes.len() >= MAX_REQUEST_BYTES {
            return Err(Refusal::TooLarge);
        }
        let mut chunk = [0_u8; 4096];
        let count = loop {
            let left = self.deadline.saturating_duration_since(Instant::now());
            // A timeout of zero is an error, and `None` would wait without end.
            if left.is_zero() || self.stream.set_read_timeout(Some(left)).is_err() {
                // CANCEL-SAFE: a read that times out took no bytes, and the request is refused.
                return Err(self.unless_idle(Refusal::TimedOut));
            }
            match self.stream.read(&mut chunk) {
                Ok(0) => return Err(self.unless_idle(Refusal::Incomplete)),
                Ok(count) => break count,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    return Err(self.unless_idle(Refusal::TimedOut));
                }
                Err(_) => return Err(Refusal::Gone),
            }
        };
        // Always in range: a read returns at most the length of its buffer.
        self.bytes
            .extend_from_slice(chunk.get(..count).unwrap_or(&chunk));
        Ok(())
    }

    /// `refusal`, or `Gone` if the client has sent nothing at all.
    fn unless_idle(&self, refusal: Refusal) -> Refusal {
        if self.bytes.is_empty() {
            Refusal::Gone
        } else {
            refusal
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_end_of_the_head() {
        for (text, len) in [
            ("GET / HTTP/1.1\r\n\r\n", Some(18)),
            ("GET / HTTP/1.1\r\n\r\nbody\r\n\r\n", Some(18)),
            ("GET /\n\nbody\r\n\r\n", Some(7)),
            ("GET / HTTP/1.1\r\n", None),
            ("", None),
        ] {
            assert_eq!(head_len(text.as_bytes(), 0), len, "{text:?}");
        }
    }

    #[test]
    fn requires_a_usable_body_length() {
        for (head, len) in [
            ("GET / HTTP/1.1\r\n\r\n", Ok(0)),
            ("POST / HTTP/1.1\r\ncontent-LENGTH:  12 \r\n\r\n", Ok(12)),
            ("POST / HTTP/1.1\r\n\r\n", Err(Refusal::LengthRequired)),
            (
                "POST / HTTP/1.1\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n",
                Err(Refusal::LengthRequired),
            ),
            (
                "POST / HTTP/1.1\r\nContent-Length: -1\r\n\r\n",
                Err(Refusal::BadLength),
            ),
            (
                "POST / HTTP/1.1\r\nContent-Length: 99999999999999999999999\r\n\r\n",
                Err(Refusal::BadLength),
            ),
        ] {
            assert_eq!(body_len(head), len, "{head:?}");
        }
    }
}
