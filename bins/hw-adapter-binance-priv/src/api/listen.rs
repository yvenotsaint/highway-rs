//! Listen keys: what a stream of the futures, the options, margin or portfolio margin needs. They
//! are the only `POST` and `PUT` of this program besides a request that reads.
//!
//! A listen key alone opens the stream of an account, so it is a secret: it goes into a `Secret`
//! at once, and no error has any text of an answer.

use hw_crypto_priv::{ListenKeyCall, Request, RestError, Secret};
use serde::Deserialize;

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

    /// Where the streams are. `None` if no document names a demo address.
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

impl Api {
    fn key_header(&self, query: &str) -> Result<Request, RestError> {
        Request::new(query).header("X-MBX-APIKEY", self.credentials.key().expose())
    }

    pub(crate) async fn create_listen_key(&self, product: Product) -> Result<Secret, ApiError> {
        let (venue, call) = (product.venue(), product.call());
        let rest = self.shared.rest(venue)?;
        let answer = rest
            .create_listen_key(&call, || self.key_header(""))
            .await?;
        let path = call.path;
        let status = answer.status;
        if status == 200 {
            // The error of the parser is dropped: it could quote the key.
            let made = serde_json::from_slice::<Made>(&answer.body).ok();
            let key = made.map(|made| made.listen_key);
            if let Some(key) = key.filter(|key| is_plain(key.expose())) {
                return Ok(key);
            }
        }
        // An error, which has no key in it. Its code stops requests if it has to.
        self.shared.read(venue.pool(), path, &answer)?;
        Err(ApiError::Unreadable { path, status })
    }

    pub(crate) async fn renew_listen_key(
        &self,
        product: Product,
        key: &Secret,
    ) -> Result<(), ApiError> {
        let (venue, call) = (product.venue(), product.call());
        let rest = self.shared.rest(venue)?;
        let sign =
            |parameter: &str| self.key_header(if product.names_key() { parameter } else { "" });
        let answer = rest.renew_listen_key(&call, key, sign).await?;
        self.shared.read(venue.pool(), call.path, &answer)?;
        Ok(())
    }
}
