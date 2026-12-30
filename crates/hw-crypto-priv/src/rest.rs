//! Requests to the exchange: they read, and keep the key of a stream alive.
//!
//! The method of a request is fixed by the function that sends it, and each function takes its
//! own type of call. No function takes a method or a body, and none sends `DELETE`.
//! What an exchange does with a path this module cannot know. That every path only reads, or only
//! serves a listen key, is for the constants of each adapter to keep.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::build_private_rest_client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_LENGTH, RETRY_AFTER};
use reqwest::{Client, Method, Url};
use thiserror::Error;
use tokio::time::Instant;
use zeroize::Zeroizing;

use crate::budget::{Budget, TooHeavy};
use crate::clock::ClockError;
use crate::secret::Secret;

const TIMEOUT_SECONDS: u64 = 10;
/// The longest lists, such as all options of an exchange, have some megabytes.
const LONGEST_BODY: usize = 32 * 1024 * 1024;
const TOO_MANY_REQUESTS: u16 = 429;
/// The listen keys of exchanges have some 60 characters.
const LONGEST_LISTEN_KEY: usize = 256;

/// One interface of the exchange that the adapter uses. A constant in its source, so that a
/// setting or an answer can never lead to another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Call {
    /// From the first `/`, without a query.
    pub path: &'static str,
    /// What it counts for in the limit of the exchange.
    pub weight: u32,
}

/// An interface that only reads although the exchange wants `POST` for it. A constant in the
/// source of the adapter.
///
/// Only for a path that changes nothing: with a signed query, `POST` is also how exchanges take
/// orders and withdrawals. List all of them in a test of the adapter.
///
/// A [`Call`] is not one of these:
///
/// ```compile_fail,E0308
/// # use hw_crypto_priv::{Call, Request, Rest};
/// # async fn f(rest: &Rest) {
/// let call = Call { path: "/api/v3/order", weight: 1 };
/// let _ = rest.post_read(&call, || Ok(Request::default())).await;
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadingPost {
    /// From the first `/`, without a query.
    pub path: &'static str,
    /// What it counts for in the limit of the exchange.
    pub weight: u32,
}

/// The interface that makes and renews the listen key of a stream. A constant in the source of
/// the adapter, and never used for anything else.
///
/// ```compile_fail,E0308
/// # use hw_crypto_priv::{ListenKeyCall, Request, Rest};
/// # async fn f(rest: &Rest) {
/// let call = ListenKeyCall { path: "/fapi/v1/listenKey", weight: 1 };
/// let _ = rest.post_read(&call, || Ok(Request::default())).await;
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListenKeyCall {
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
    /// The listen key is empty, too long, or has other characters than letters and digits.
    #[error("{path}: the listen key cannot be sent")]
    BadListenKey {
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
        self.send(Method::GET, call.path, call.weight, sign).await
    }

    /// Read `call` with `POST`, without a body. Otherwise like [`Rest::get`].
    ///
    /// # Errors
    /// As [`Rest::get`].
    pub async fn post_read(
        &self,
        call: &ReadingPost,
        sign: impl FnOnce() -> Result<Request, RestError>,
    ) -> Result<Answer, RestError> {
        self.send(Method::POST, call.path, call.weight, sign).await
    }

    /// Ask for a listen key with `POST`, without a body. Otherwise like [`Rest::get`].
    ///
    /// The body of the answer has the key. Whoever has it can follow the account: put it into a
    /// [`Secret`] at once, and never log the answer.
    ///
    /// # Errors
    /// As [`Rest::get`].
    pub async fn create_listen_key(
        &self,
        call: &ListenKeyCall,
        sign: impl FnOnce() -> Result<Request, RestError>,
    ) -> Result<Answer, RestError> {
        self.send(Method::POST, call.path, call.weight, sign).await
    }

    /// Keep `key` alive with `PUT`, without a body. Otherwise like [`Rest::get`].
    ///
    /// `sign` gets the parameter `listenKey=...`, to put it into the query before it signs.
    /// Some exchanges know the key from the API key alone; then `sign` leaves it out.
    ///
    /// # Errors
    /// As [`Rest::get`], and if the key is not one of letters and digits. Then nothing is sent.
    pub async fn renew_listen_key(
        &self,
        call: &ListenKeyCall,
        key: &Secret,
        sign: impl FnOnce(&str) -> Result<Request, RestError>,
    ) -> Result<Answer, RestError> {
        let key = key.expose();
        let is_plain = key.bytes().all(|byte| byte.is_ascii_alphanumeric());
        if key.is_empty() || key.len() > LONGEST_LISTEN_KEY || !is_plain {
            return Err(RestError::BadListenKey { path: call.path });
        }
        let parameter = Zeroizing::new(format!("listenKey={key}"));
        let sign = || sign(&parameter);
        self.send(Method::PUT, call.path, call.weight, sign).await
    }

    /// Only the functions above choose the method.
    async fn send(
        &self,
        method: Method,
        path: &'static str,
        weight: u32,
        sign: impl FnOnce() -> Result<Request, RestError>,
    ) -> Result<Answer, RestError> {
        self.budget.take(weight).await?;
        let mut request = sign()?;
        let url = self.address(path, &request.query)?;
        if method != Method::GET {
            // Some servers refuse a POST or PUT that does not tell its length.
            let empty = HeaderValue::from_static("0");
            request.headers.insert(CONTENT_LENGTH, empty);
        }
        let sent = Instant::now();
        let request = self.client.request(method, url).headers(request.headers);
        let response = request.send().await;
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
                return Err(RestError::TooLong { path });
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
