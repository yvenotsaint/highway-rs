//! Listen keys: what a stream of the futures, the options, margin or portfolio margin needs. They
//! are the only `POST` and `PUT` of this program besides a request that reads.
//!
//! A listen key alone opens the stream of an account, so it is a secret: it goes into a `Secret`
//! at once, and no error has any text of an answer.

use std::sync::atomic::Ordering;

use hw_crypto_priv::{Answer, ListenKeyCall, Request, RestError, Secret};
use serde::Deserialize;
use serde_json::Value;

use super::{Api, ApiError, Venue};

/// What has a stream with a listen key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Product {
    Usdm,
    Coinm,
    Options,
    Margin,
    Portfolio,
}

pub(crate) const PRODUCTS: [Product; 5] = [
    Product::Usdm,
    Product::Coinm,
    Product::Options,
    Product::Margin,
    Product::Portfolio,
];

const fn key_call(path: &'static str) -> ListenKeyCall {
    ListenKeyCall { path, weight: 1 }
}

impl Product {
    /// Its place in a set of products.
    fn bit(self) -> u32 {
        match self {
            Self::Usdm => 1,
            Self::Coinm => 2,
            Self::Options => 4,
            Self::Margin => 8,
            Self::Portfolio => 16,
        }
    }

    pub(crate) fn venue(self) -> Venue {
        match self {
            Self::Usdm => Venue::Usdm,
            Self::Coinm => Venue::Coinm,
            Self::Options => Venue::Options,
            Self::Margin => Venue::Sapi,
            Self::Portfolio => Venue::Portfolio,
        }
    }

    pub(crate) fn call(self) -> ListenKeyCall {
        key_call(match self {
            Self::Usdm => "/fapi/v1/listenKey",
            Self::Coinm => "/dapi/v1/listenKey",
            Self::Options => "/eapi/v1/listenKey",
            Self::Margin => "/sapi/v2/margin/listen-key",
            Self::Portfolio => "/papi/v1/listenKey",
        })
    }

    /// Whether a renewal names the key. No document says it for any of these: only margin is
    /// taken to want it, as the older keys of this kind did.
    fn names_key(self) -> bool {
        self == Self::Margin
    }

    /// Where the streams are. `None` if there is none on demo. The demo streams of USD-M,
    /// COIN-M and options have been seen to connect at these addresses.
    pub(crate) fn stream_host(self, is_demo: bool) -> Option<&'static str> {
        Some(match (self, is_demo) {
            (Self::Usdm, true) => "wss://demo-fstream.binance.com",
            (Self::Coinm, true) => "wss://demo-dstream.binance.com",
            (Self::Coinm, false) => "wss://dstream.binance.com",
            (Self::Usdm | Self::Options | Self::Margin | Self::Portfolio, false) => {
                "wss://fstream.binance.com"
            }
            (Self::Options, true) => "wss://fstream.binancefuture.com",
            (Self::Margin | Self::Portfolio, true) => return None,
        })
    }

    /// The whole address of the stream of `key`.
    pub(crate) fn address(self, host: &str, key: &str) -> String {
        match self {
            // With the events named, orders are left out at the exchange.
            Self::Usdm => format!(
                "{host}/private/ws?listenKey={key}&events=ACCOUNT_UPDATE/ACCOUNT_CONFIG_UPDATE"
            ),
            Self::Coinm => format!("{host}/ws/{key}"),
            Self::Options | Self::Margin => format!("{host}/private/ws/{key}"),
            Self::Portfolio => format!("{host}/pm/ws/{key}"),
        }
    }
}

#[derive(Deserialize)]
struct Made {
    #[serde(rename = "listenKey")]
    listen_key: Secret,
}

/// Letters and digits only, so that it cannot change the address around it.
fn is_plain(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

/// Binance says that a parameter is missing, and names the signature.
// ASSUMED: code -1102 with the word in its text.
fn wants_signature(body: &[u8]) -> bool {
    // A body that is no JSON asks for nothing; the caller reads it again and reports it.
    let body: Option<Value> = serde_json::from_slice(body).ok();
    body.is_some_and(|body| {
        let code = body.get("code").and_then(Value::as_i64);
        let text = body.get("msg").and_then(Value::as_str);
        code == Some(-1102) && text.is_some_and(|text| text.contains("signature"))
    })
}

impl Api {
    /// Portfolio margin asks for a signature on its page; the others only once Binance has.
    fn signs(&self, product: Product) -> bool {
        // ORDERING: a plain flag; no other data is published through it.
        let asked = self.signed_keys.load(Ordering::Relaxed);
        product == Product::Portfolio || asked & product.bit() != 0
    }

    /// Whether this answer makes the calls of `product` signed from now on.
    fn learns_to_sign(&self, product: Product, is_signed: bool, body: &[u8]) -> bool {
        let is_new = !is_signed && wants_signature(body);
        if is_new {
            // ORDERING: as in `signs`.
            self.signed_keys.fetch_or(product.bit(), Ordering::Relaxed);
        }
        is_new
    }

    fn key_request(&self, parameter: &str, is_signed: bool) -> Result<Request, RestError> {
        let query = if is_signed {
            let mark = if parameter.is_empty() { "" } else { "&" };
            let now = self.shared.clock.time.now_ms()?;
            self.signed_query(&format!("{parameter}{mark}"), now)
        } else {
            parameter.to_string()
        };
        Request::new(query).header("X-MBX-APIKEY", self.credentials.key().expose())
    }

    /// The body of an answer that is no listen key, as an error.
    async fn key_answer(&self, product: Product, answer: &Answer) -> Result<(), ApiError> {
        let pool = product.venue().pool();
        let result = self.shared.read(pool, product.call().path, answer);
        if matches!(result, Err(ApiError::Time { .. })) {
            self.shared.distrust_time().await;
        }
        result.map(drop)
    }

    pub(crate) async fn create_listen_key(&self, product: Product) -> Result<Secret, ApiError> {
        let (venue, call) = (product.venue(), product.call());
        let rest = self.shared.rest(venue)?;
        loop {
            let is_signed = self.signs(product);
            if is_signed {
                self.shared.measure().await?;
            }
            let sign = || self.key_request("", is_signed);
            let answer = rest.create_listen_key(&call, sign).await?;
            let status = answer.status;
            if status == 200 {
                // The error of the parser is dropped: it could quote the key.
                let made = serde_json::from_slice::<Made>(&answer.body).ok();
                let key = made.map(|made| made.listen_key);
                if let Some(key) = key.filter(|key| is_plain(key.expose())) {
                    return Ok(key);
                }
            }
            // At most once: after it, the call is signed.
            if !self.learns_to_sign(product, is_signed, &answer.body) {
                // An error, which has no key in it. Its code stops requests if it has to.
                self.key_answer(product, &answer).await?;
                let path = call.path;
                return Err(ApiError::Unreadable { path, status });
            }
        }
    }

    pub(crate) async fn renew_listen_key(
        &self,
        product: Product,
        key: &Secret,
    ) -> Result<(), ApiError> {
        let (venue, call) = (product.venue(), product.call());
        let rest = self.shared.rest(venue)?;
        loop {
            let is_signed = self.signs(product);
            if is_signed {
                self.shared.measure().await?;
            }
            let sign = |parameter: &str| {
                let named = if product.names_key() { parameter } else { "" };
                self.key_request(named, is_signed)
            };
            let answer = rest.renew_listen_key(&call, key, sign).await?;
            if !self.learns_to_sign(product, is_signed, &answer.body) {
                return self.key_answer(product, &answer).await;
            }
        }
    }
}
