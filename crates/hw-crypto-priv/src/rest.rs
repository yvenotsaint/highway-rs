//! Requests to the exchange. They can only read.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::build_private_rest_client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use reqwest::{Client, Url};
use thiserror::Error;
use tokio::time::Instant;

use crate::budget::{Budget, TooHeavy};
use crate::clock::ClockError;

const TIMEOUT_SECONDS: u64 = 10;
/// The longest lists, such as all options of an exchange, have some megabytes.
const LONGEST_BODY: usize = 32 * 1024 * 1024;
const TOO_MANY_REQUESTS: u16 = 429;

/// One interface of the exchange that the adapter uses. A constant in its source, so that a
/// setting or an answer can never lead to another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Call {
    /// From the first `/`, without a query.
    pub path: &'static str,
    /// What it counts for in the limit of the exchange.
    pub weight: u32,
}

/// A host of the exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Host {
    /// Its name, without anything else. A constant in the source of the adapter.
    Exchange(&'static str),
    /// A stand-in for tests on this computer, without TLS.
    Loopback(SocketAddr),
}

impl Host {
    fn base(self) -> Result<String, RestError> {
        let is_allowed = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-';
        match self {
            Self::Exchange(name) if !name.is_empty() && name.bytes().all(is_allowed) => {
                Ok(format!("https://{name}"))
            }
            Self::Loopback(address) if address.ip().is_loopback() => {
                Ok(format!("http://{address}"))
            }
            Self::Exchange(_) | Self::Loopback(_) => Err(RestError::BadHost),
        }
    }
}

/// A status by which an exchange says that this address sends too much.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refusal {
    /// The HTTP status.
    pub status: u16,
    /// How long to wait at least, if the answer does not demand more.
    pub least: Duration,
}

/// Why there is no answer. No text contains a query or a header.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RestError {
    /// The host is not a plain name, or a test host is not on this computer.
    #[error("the host is not allowed")]
    BadHost,
    /// TLS cannot be set up, or no answer came, or not all of it.
    #[error("the request failed")]
    Failed(#[source] reqwest::Error),
    /// The address would change on its way, and then the signature would be wrong.
    #[error("{path}: the path or the query has characters that must be percent-encoded")]
    BadAddress {
        /// The path without the query.
        path: &'static str,
    },
    /// A header has characters that cannot be sent.
    #[error("the header {name} cannot be sent")]
    BadHeader {
        /// Its name.
        name: &'static str,
    },
    /// The answer is too long.
    #[error("{path}: the answer has more than {LONGEST_BODY} bytes")]
    TooLong {
        /// The path without the query.
        path: &'static str,
    },
    /// The call is heavier than the limit.
    #[error(transparent)]
    TooHeavy(#[from] TooHeavy),
    /// Without the time of the exchange nothing can be signed.
    #[error(transparent)]
    Clock(#[from] ClockError),
}

/// What is sent: the query and the headers, both signed or public.
#[derive(Default)]
pub struct Request {
    query: String,
    headers: HeaderMap,
}

impl Request {
    /// With a query as it was signed: percent-encoded, without the `?`, or empty.
    #[must_use]
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            headers: HeaderMap::new(),
        }
    }

    /// Add a header. Its value never gets into a log.
    ///
    /// # Errors
    /// If it cannot be sent.
    pub fn header(mut self, name: &'static str, value: &str) -> Result<Self, RestError> {
        let bad = || RestError::BadHeader { name };
        let key = HeaderName::from_bytes(name.as_bytes()).map_err(|_| bad())?;
        let mut content = HeaderValue::from_str(value).map_err(|_| bad())?;
        content.set_sensitive(true);
        self.headers.insert(key, content);
        Ok(self)
    }
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Request(***)")
    }
}

/// What the exchange has answered, whatever the status is. Many exchanges report errors with
/// status 200, so look into the body too.
pub struct Answer {
    /// The HTTP status.
    pub status: u16,
    /// Not checked in any way.
    pub body: Vec<u8>,
    /// When the request was sent, without the wait before.
    pub sent: Instant,
    /// When the answer began.
    pub received: Instant,
    headers: HeaderMap,
}

impl Answer {
    /// A header, such as the rest of a limit. `None` also if it is not plain text.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)?.to_str().ok()
    }

    /// The wait that the answer demands. A date instead of seconds counts as none.
    fn retry_after(&self) -> Option<Duration> {
        let seconds = self.header(RETRY_AFTER.as_str())?.trim().parse().ok()?;
        Some(Duration::from_secs(seconds))
    }
}

/// Without the body, which has amounts and can have names.
impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answer")
            .field("status", &self.status)
            .field("bytes", &self.body.len())
            .finish_non_exhaustive()
    }
}

/// Sends requests to one host. All clones and all logins share the connections and the limit.
#[derive(Clone)]
pub struct Rest {
    client: Client,
    base: String,
    budget: Arc<Budget>,
    refusals: &'static [Refusal],
}

impl fmt::Debug for Rest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rest")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl Rest {
    /// For `host`. Status 429 always counts as a refusal, and those in `refusals` too. A
    /// refusal stops all requests from `budget`.
    ///
    /// # Errors
    /// If the host is not allowed or TLS cannot be set up.
    pub fn new(
        host: Host,
        budget: Arc<Budget>,
        refusals: &'static [Refusal],
    ) -> Result<Self, RestError> {
        let client = build_private_rest_client(TIMEOUT_SECONDS).map_err(RestError::Failed)?;
        Ok(Self {
            client,
            base: host.base()?,
            budget,
            refusals,
        })
    }

    /// The limit, for refusals that only the body of an answer tells.
    #[must_use]
    pub fn budget(&self) -> &Budget {
        &self.budget
    }

    /// Read `call`. `sign` makes the request after the wait for the limit, because a signature is
    /// valid for some seconds only.
    ///
    /// The wait can be long, see [`Budget::take`]. It can be given up at any time.
    ///
    /// # Errors
    /// If the request cannot be made or no whole answer came. An answer with an error status is
    /// an [`Answer`].
    pub async fn get(
        &self,
        call: &Call,
        sign: impl FnOnce() -> Result<Request, RestError>,
    ) -> Result<Answer, RestError> {
        self.budget.take(call.weight).await?;
        let request = sign()?;
        let url = self.address(call.path, &request.query)?;
        let sent = Instant::now();
        let response = self.client.get(url).headers(request.headers).send().await;
        let mut response = response.map_err(failed)?;
        let mut answer = Answer {
            status: response.status().as_u16(),
            body: Vec::new(),
            sent,
            received: Instant::now(),
            headers: std::mem::take(response.headers_mut()),
        };
        // Before the body, which can fail to come.
        self.heed(&answer);
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if answer.body.len().saturating_add(chunk.len()) > LONGEST_BODY {
                return Err(RestError::TooLong { path: call.path });
            }
            answer.body.extend_from_slice(&chunk);
        }
        Ok(answer)
    }

    /// The whole address. It must be sent exactly as it was signed.
    fn address(&self, path: &'static str, query: &str) -> Result<Url, RestError> {
        let bad = || RestError::BadAddress { path };
        let mark = if query.is_empty() { "" } else { "?" };
        let url = Url::parse(&format!("{}{path}{mark}{query}", self.base)).map_err(|_| bad())?;
        let is_same = path.starts_with('/')
            && url.path() == path
            && url.query().unwrap_or_default() == query
            && url.fragment().is_none();
        is_same.then_some(url).ok_or_else(bad)
    }

    /// Stop all requests if this answer is a refusal.
    fn heed(&self, answer: &Answer) {
        let mut refusals = self.refusals.iter();
        let refusal = refusals.find(|refusal| refusal.status == answer.status);
        let least = match refusal {
            Some(refusal) => refusal.least,
            None if answer.status == TOO_MANY_REQUESTS => Duration::ZERO,
            None => return,
        };
        let demanded = answer.retry_after().unwrap_or_default();
        self.budget.pause(answer.sent, least.max(demanded));
    }
}

/// The address in an error can contain a signature.
fn failed(error: reqwest::Error) -> RestError {
    RestError::Failed(error.without_url())
}

#[cfg(test)]
mod tests;
