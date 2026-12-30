//! What the program asks Binance, how it signs it, and what an error of the answer means.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use hw_crypto::ws::ConnectPace;
use hw_crypto::Network;
use hw_crypto_priv::{
    Answer, Budget, Call, ClockError, Credentials, Directory, Exchange, ExchangeClock, Host,
    KeyKind, Login, ReadingPost, Refusal, Request, Rest, RestError, Settings,
};
use log::warn;
use serde_json::Value;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::time::Instant;

pub(crate) mod listen;

pub(crate) const EXCHANGE: Exchange = Exchange {
    name: "binance",
    account_mark: "BN_",
    regions: &["global"],
    has_passphrase: false,
    has_ed25519: true,
};

/// A host of Binance with its interfaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Venue {
    /// `/api`
    Spot,
    /// `/sapi`, on the same host.
    Sapi,
    /// USD-M futures, `/fapi`.
    Usdm,
    /// COIN-M futures, `/dapi`.
    Coinm,
    /// Options, `/eapi`. Demo has none.
    Options,
    /// Portfolio margin, `/papi`. Demo has none.
    Portfolio,
}

pub(crate) const VENUES: [Venue; 6] = [
    Venue::Spot,
    Venue::Sapi,
    Venue::Usdm,
    Venue::Coinm,
    Venue::Options,
    Venue::Portfolio,
];

/// What Binance counts together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PoolName {
    Api,
    Sapi,
    Futures,
    Options,
    Portfolio,
}

const POOLS: [PoolName; 5] = [
    PoolName::Api,
    PoolName::Sapi,
    PoolName::Futures,
    PoolName::Options,
    PoolName::Portfolio,
];

impl PoolName {
    /// The limit of Binance in a minute.
    pub(crate) fn limit(self) -> u32 {
        match self {
            Self::Api => 6_000,
            Self::Sapi => 12_000,
            Self::Futures => 2_400,
            Self::Options => 400,
            Self::Portfolio => 6_000,
        }
    }

    /// What this program spends of it at most. Others, such as the adapter for public data, use
    /// the same address.
    fn share(self) -> u32 {
        match self {
            Self::Api => 3_000,
            Self::Sapi => 6_000,
            Self::Futures => 1_400,
            Self::Options => 240,
            Self::Portfolio => 3_000,
        }
    }
}

impl Venue {
    pub(crate) fn pool(self) -> PoolName {
        match self {
            Self::Spot => PoolName::Api,
            Self::Sapi => PoolName::Sapi,
            Self::Usdm | Self::Coinm => PoolName::Futures,
            Self::Options => PoolName::Options,
            Self::Portfolio => PoolName::Portfolio,
        }
    }

    /// The only hosts that the program asks. Demo has hosts of its own.
    fn host(self, is_demo: bool) -> Option<Host> {
        Some(Host::Exchange(match (self, is_demo) {
            (Self::Spot | Self::Sapi, false) => "api.binance.com",
            (Self::Spot | Self::Sapi, true) => "demo-api.binance.com",
            (Self::Usdm, false) => "fapi.binance.com",
            (Self::Usdm, true) => "demo-fapi.binance.com",
            (Self::Coinm, false) => "dapi.binance.com",
            (Self::Coinm, true) => "demo-dapi.binance.com",
            (Self::Options, false) => "eapi.binance.com",
            // The options testnet; a demo key works there.
            (Self::Options, true) => "testnet.binancefuture.com",
            (Self::Portfolio, false) => "papi.binance.com",
            (Self::Portfolio, true) => return None,
        }))
    }
}

/// Hosts that trade no real money. Only for keys of these can the check of the rights be left
/// out.
const DEMO_HOSTS: [&str; 4] = [
    "demo-api.binance.com",
    "demo-fapi.binance.com",
    "demo-dapi.binance.com",
    "testnet.binancefuture.com",
];

/// Where the stream of the spot wallet is.
fn stream_url(is_demo: bool) -> &'static str {
    if is_demo {
        "wss://demo-ws-api.binance.com/ws-api/v3"
    } else {
        "wss://ws-api.binance.com:443/ws-api/v3"
    }
}

/// Binance takes 300 new connections in 5 minutes from one address.
const CONNECT_GAP: Duration = Duration::from_secs(1);
/// The events that are asked for. Orders and fills are left out at the exchange.
const FILTER: &str = r#"{"e":["balanceUpdate","externalLockUpdate","outboundAccountPosition"]}"#;
const SUBSCRIBE: &str = "userDataStream.subscribe.signature";

/// Only the demo network, and only its hosts, can do without the check. A host on this computer
/// is a stand-in of a test.
fn can_skip_rights(network: Network, hosts: impl IntoIterator<Item = Host>) -> bool {
    let is_demo = |host| match host {
        Host::Exchange(name) => DEMO_HOSTS.contains(&name),
        Host::Loopback(_) => true,
    };
    network == Network::Demo && hosts.into_iter().all(is_demo)
}

/// One interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub(crate) venue: Venue,
    pub(crate) call: Call,
}

const fn at(venue: Venue, path: &'static str, weight: u32) -> Endpoint {
    let call = Call { path, weight };
    Endpoint { venue, call }
}

const TIME: Endpoint = at(Venue::Spot, "/api/v3/time", 1);
pub(crate) const PERMISSIONS: Endpoint = at(Venue::Sapi, "/sapi/v1/account/apiRestrictions", 1);
pub(crate) const INFO: Endpoint = at(Venue::Sapi, "/sapi/v1/account/info", 1);
pub(crate) const PORTFOLIO: Endpoint = at(Venue::Sapi, "/sapi/v1/portfolio/account", 5);
pub(crate) const SPOT: Endpoint = at(Venue::Spot, "/api/v3/account", 20);
pub(crate) const UM_ACCOUNT: Endpoint = at(Venue::Usdm, "/fapi/v3/account", 5);
pub(crate) const UM_POSITIONS: Endpoint = at(Venue::Usdm, "/fapi/v3/positionRisk", 5);
pub(crate) const UM_SYMBOLS: Endpoint = at(Venue::Usdm, "/fapi/v1/symbolConfig", 5);
pub(crate) const UM_CONFIG: Endpoint = at(Venue::Usdm, "/fapi/v1/accountConfig", 5);
pub(crate) const CM_ACCOUNT: Endpoint = at(Venue::Coinm, "/dapi/v1/account", 5);
pub(crate) const CM_RISK: Endpoint = at(Venue::Coinm, "/dapi/v1/positionRisk", 1);
pub(crate) const CM_CONTRACTS: Endpoint = at(Venue::Coinm, "/dapi/v1/exchangeInfo", 1);
pub(crate) const CROSS: Endpoint = at(Venue::Sapi, "/sapi/v1/margin/account", 10);
pub(crate) const ISOLATED: Endpoint = at(Venue::Sapi, "/sapi/v1/margin/isolated/account", 10);
pub(crate) const OPT_ACCOUNT: Endpoint = at(Venue::Options, "/eapi/v1/marginAccount", 3);
pub(crate) const OPT_POSITIONS: Endpoint = at(Venue::Options, "/eapi/v1/position", 5);
pub(crate) const PM_ACCOUNT: Endpoint = at(Venue::Portfolio, "/papi/v1/account", 20);
pub(crate) const PM_BALANCE: Endpoint = at(Venue::Portfolio, "/papi/v1/balance", 20);
pub(crate) const PM_UM_RISK: Endpoint = at(Venue::Portfolio, "/papi/v1/um/positionRisk", 5);
pub(crate) const PM_CM_RISK: Endpoint = at(Venue::Portfolio, "/papi/v1/cm/positionRisk", 1);
pub(crate) const PM_UM_ACCOUNT: Endpoint = at(Venue::Portfolio, "/papi/v2/um/account", 5);
pub(crate) const PM_CM_ACCOUNT: Endpoint = at(Venue::Portfolio, "/papi/v1/cm/account", 5);
pub(crate) const PM_UM_CONFIG: Endpoint = at(Venue::Portfolio, "/papi/v1/um/accountConfig", 5);
/// Public: the coin of the margin of each USD-M contract.
pub(crate) const UM_INFO: Endpoint = at(Venue::Usdm, "/fapi/v1/exchangeInfo", 1);

pub(crate) const EARN_FLEXIBLE: Endpoint =
    at(Venue::Sapi, "/sapi/v1/simple-earn/flexible/position", 150);
pub(crate) const EARN_LOCKED: Endpoint =
    at(Venue::Sapi, "/sapi/v1/simple-earn/locked/position", 150);
/// The funding wallet. It only reads, although Binance wants `POST` for it.
pub(crate) const FUNDING: ReadingPost = ReadingPost {
    path: "/sapi/v1/asset/get-funding-asset",
    weight: 1,
};

/// Every request that reads with `POST`.
#[cfg(test)]
pub(crate) const READING_POSTS: [ReadingPost; 1] = [FUNDING];
/// Rows of one page. More than the documents show.
const PAGE_SIZE: u32 = 100;

/// New on 2026-12-31; before that, Binance may not have it.
pub(crate) const P2P: Endpoint = at(Venue::Sapi, "/sapi/v1/asset/get-p2p-asset", 1);

/// What each wallet of the account holds, of which only the names are used.
pub(crate) const OVERVIEW: Endpoint = at(Venue::Sapi, "/sapi/v1/asset/wallet/balance", 60);

/// Everything that the program can ask. All of it only reads.
#[cfg(test)]
pub(crate) const CALLS: [Endpoint; 28] = [
    TIME,
    PERMISSIONS,
    INFO,
    PORTFOLIO,
    SPOT,
    UM_ACCOUNT,
    UM_POSITIONS,
    UM_SYMBOLS,
    UM_CONFIG,
    CM_ACCOUNT,
    CM_RISK,
    CM_CONTRACTS,
    CROSS,
    ISOLATED,
    OPT_ACCOUNT,
    OPT_POSITIONS,
    PM_ACCOUNT,
    PM_BALANCE,
    PM_UM_RISK,
    PM_CM_RISK,
    PM_UM_ACCOUNT,
    PM_CM_ACCOUNT,
    PM_UM_CONFIG,
    UM_INFO,
    EARN_FLEXIBLE,
    EARN_LOCKED,
    P2P,
    OVERVIEW,
];

const WINDOW: Duration = Duration::from_secs(60);
/// After a refusal without a time to wait: until the next full minute at the latest.
const REFUSALS: &[Refusal] = &[
    Refusal {
        status: 429,
        least: Duration::from_secs(60),
    },
    // The firewall.
    Refusal {
        status: 403,
        least: Duration::from_secs(300),
    },
    // The address is banned.
    Refusal {
        status: 418,
        least: Duration::from_secs(120),
    },
];
/// How long ago the time that Binance accepts a request can be.
const RECV_WINDOW_MS: u64 = 5_000;
const MEASURE_INTERVAL: Duration = Duration::from_secs(300);
/// After a failure, and also if the exchange does not accept the time.
const MEASURE_RETRY: Duration = Duration::from_secs(10);
/// Binance refuses a request that is 1 s ahead of its time.
const NOTABLE_MS: u64 = 1_000;

/// Why there is no data. No text has anything that the exchange wrote, except its code.
#[derive(Debug, Error)]
pub(crate) enum ApiError {
    #[error(transparent)]
    Rest(#[from] RestError),
    #[error("the time of the exchange is not known: {0}")]
    Clock(#[from] ClockError),
    /// The key, the address or a right of the key.
    #[error("{path}: Binance does not accept this key here, code {code}")]
    Key { path: &'static str, code: i64 },
    #[error("{path}: Binance does not accept the signature, code {code}")]
    Signature { path: &'static str, code: i64 },
    #[error("{path}: Binance does not accept the time of the request, code {code}")]
    Time { path: &'static str, code: i64 },
    #[error("{path}: too many requests, code {code}")]
    TooMany { path: &'static str, code: i64 },
    /// The account has no such wallet.
    #[error("{path}: the account does not have this, code {code}")]
    NoProduct { path: &'static str, code: i64 },
    #[error("{path}: not a portfolio margin account")]
    NotPortfolio { path: &'static str },
    #[error("{path}: failed with status {status} and code {code}")]
    Failed {
        path: &'static str,
        status: u16,
        code: i64,
    },
    #[error("{path}: the answer with status {status} is not understood")]
    Unreadable { path: &'static str, status: u16 },
}

/// A good answer.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) body: Value,
    /// When it was asked for.
    pub(crate) asked: Instant,
}

/// The requests of one pool of weight.
struct Pool {
    budget: Arc<Budget>,
    /// What Binance says is used of its limit, in percent.
    reported: AtomicU32,
}

/// Answers that change seldom, with the time when they came.
#[derive(Default)]
struct Cache(Mutex<BTreeMap<&'static str, (Instant, Arc<Value>)>>);

impl Cache {
    async fn get(&self, endpoint: &Endpoint, oldest: Duration) -> Option<Arc<Value>> {
        let known = self.0.lock().await;
        let entry = known.get(endpoint.call.path);
        let fresh = entry.filter(|(at, _)| at.elapsed() < oldest);
        fresh.map(|(_, value)| Arc::clone(value))
    }

    async fn put(&self, endpoint: &Endpoint, value: Value) -> Arc<Value> {
        let value = Arc::new(value);
        let entry = (Instant::now(), Arc::clone(&value));
        self.0.lock().await.insert(endpoint.call.path, entry);
        value
    }
}

/// What all logins have together.
pub(crate) struct Shared {
    pub(crate) settings: Settings,
    pub(crate) directory: Directory,
    pools: BTreeMap<PoolName, Pool>,
    rests: BTreeMap<Venue, Rest>,
    hosts: BTreeMap<Venue, Host>,
    clock: Clock,
    public: Cache,
    pub(crate) stream_url: String,
    /// The host of the streams of each product that has one.
    pub(crate) key_streams: BTreeMap<listen::Product, String>,
    /// Keeps the starts of all streams apart.
    pub(crate) connects: ConnectPace,
}

impl Shared {
    pub(crate) fn new(settings: Settings, directory: Directory) -> Result<Self> {
        if settings.network == Network::Testnet {
            bail!("the testnet of Binance is not supported; use network = \"demo\"");
        }
        let is_demo = settings.network == Network::Demo;
        let host = |venue: Venue| Some((venue, venue.host(is_demo)?));
        let hosts = VENUES.into_iter().filter_map(host).collect();
        let mut shared = Self::with_hosts(settings, directory, hosts)?;
        shared.stream_url = stream_url(is_demo).to_string();
        let stream =
            |product: listen::Product| Some((product, product.stream_host(is_demo)?.to_string()));
        shared.key_streams = listen::PRODUCTS.into_iter().filter_map(stream).collect();
        Ok(shared)
    }

    fn with_hosts(
        settings: Settings,
        directory: Directory,
        hosts: BTreeMap<Venue, Host>,
    ) -> Result<Self> {
        let pool = |name: PoolName| {
            let share = NonZeroU32::new(name.share()).unwrap_or(NonZeroU32::MIN);
            let pool = Pool {
                budget: Arc::new(Budget::new(share, WINDOW)),
                reported: AtomicU32::new(0),
            };
            (name, pool)
        };
        let pools: BTreeMap<PoolName, Pool> = POOLS.map(pool).into();
        let mut rests = BTreeMap::new();
        for (venue, host) in &hosts {
            let Some(limit) = pools.get(&venue.pool()) else {
                bail!("a venue without a limit");
            };
            let rest = Rest::new(*host, Arc::clone(&limit.budget), REFUSALS)?;
            rests.insert(*venue, rest);
        }
        Ok(Self {
            settings,
            directory,
            pools,
            rests,
            hosts,
            clock: Clock::default(),
            public: Cache::default(),
            stream_url: String::new(),
            key_streams: BTreeMap::new(),
            connects: ConnectPace::new(CONNECT_GAP),
        })
    }

    /// With all venues at one stand-in.
    #[cfg(test)]
    pub(crate) fn at(
        settings: Settings,
        directory: Directory,
        host: Host,
        stream: std::net::SocketAddr,
    ) -> Result<Self> {
        let hosts = VENUES.map(|venue| (venue, host));
        let mut shared = Self::with_hosts(settings, directory, hosts.into())?;
        shared.stream_url = format!("ws://{stream}/ws-api/v3");
        // Without a stand-in of its own for these, there are none.
        shared.key_streams = BTreeMap::new();
        shared.connects = ConnectPace::new(Duration::ZERO);
        Ok(shared)
    }

    /// Point the streams with a listen key to a stand-in.
    #[cfg(test)]
    pub(crate) fn with_key_streams(mut self, address: std::net::SocketAddr) -> Self {
        let is_demo = self.is_demo();
        let has_one = |product: &listen::Product| product.stream_host(is_demo).is_some();
        let host = |product| (product, format!("ws://{address}"));
        let products = listen::PRODUCTS.into_iter().filter(has_one);
        self.key_streams = products.map(host).collect();
        self
    }

    pub(crate) fn is_demo(&self) -> bool {
        self.settings.network == Network::Demo
    }

    /// Whether the rights of a key are asked for. Always, except with demo keys, for which
    /// Binance has no such call.
    pub(crate) fn checks_rights(&self) -> bool {
        !can_skip_rights(self.settings.network, self.hosts.values().copied())
    }

    /// The share of a limit that is used, in percent: what this program has spent of its own
    /// share, or what Binance says of its limit.
    pub(crate) fn used_percent(&self, pool: PoolName) -> u32 {
        self.pools.get(&pool).map_or(0, |pool| {
            // ORDERING: only a number for the pace of the loads.
            let reported = pool.reported.load(Ordering::Relaxed);
            pool.budget.used_percent().max(reported)
        })
    }

    /// The address is banned or blocked: nothing goes out, in no pool.
    fn stop_all(&self, sent: Instant, least: Duration) {
        for pool in self.pools.values() {
            pool.budget.pause(sent, least);
        }
    }

    fn pause(&self, pool: PoolName, sent: Instant, least: Duration) {
        if let Some(pool) = self.pools.get(&pool) {
            pool.budget.pause(sent, least);
        }
    }

    fn note_weight(&self, name: PoolName, answer: &Answer) {
        let headers = [
            "x-mbx-used-weight-1m",
            "x-sapi-used-ip-weight-1m",
            "x-sapi-used-uid-weight-1m",
        ];
        let used = headers
            .iter()
            .filter_map(|header| answer.header(header)?.parse::<u32>().ok())
            .max();
        let (Some(used), Some(pool)) = (used, self.pools.get(&name)) else {
            return;
        };
        let percent = used.saturating_mul(100).checked_div(name.limit());
        let percent = percent.unwrap_or(100);
        // ORDERING: only a number for the pace of the loads.
        pool.reported.store(percent, Ordering::Relaxed);
    }

    /// Ask for the time if that is due. It is known afterwards.
    async fn measure(&self) -> Result<(), ApiError> {
        // The other logins wait for the same answer.
        let mut plan = self.clock.plan.lock().await;
        let now = Instant::now();
        let is_known = self.clock.time.now_ms().is_ok();
        if plan.due.is_some_and(|due| due > now) && is_known {
            return Ok(());
        }
        plan.asked = Some(now);
        plan.due = Some(later(now, MEASURE_RETRY));
        match self.ask_time().await {
            Ok(()) => plan.due = Some(later(now, MEASURE_INTERVAL)),
            // The last measurement is still good enough.
            Err(problem) if is_known => warn!("[binance-priv] cannot ask for the time: {problem}"),
            Err(problem) => return Err(problem),
        }
        Ok(())
    }

    async fn ask_time(&self) -> Result<(), ApiError> {
        let (path, pool) = (TIME.call.path, TIME.venue.pool());
        let answer = self
            .rest(TIME.venue)?
            .get(&TIME.call, || Ok(Request::default()))
            .await?;
        let status = answer.status;
        let body = self.read(pool, path, &answer)?;
        let time = body.get("serverTime").and_then(Value::as_u64);
        let time = time.ok_or(ApiError::Unreadable { path, status })?;
        let ahead = self.clock.time.set(time, answer.sent, answer.received)?;
        if ahead.unsigned_abs() > NOTABLE_MS {
            warn!("[binance-priv] the clock of this computer is {ahead} ms ahead; it is not used");
        }
        Ok(())
    }

    /// Binance has refused a time. Ask for it again, but not for every refusal.
    pub(crate) async fn distrust_time(&self) {
        let mut plan = self.clock.plan.lock().await;
        let now = Instant::now();
        let earliest = plan.asked.map_or(now, |asked| later(asked, MEASURE_RETRY));
        plan.due = plan.due.map(|due| due.min(earliest));
    }

    fn rest(&self, venue: Venue) -> Result<&Rest, ApiError> {
        let rest = self.rests.get(&venue);
        rest.ok_or(ApiError::Rest(RestError::BadHost))
    }

    /// The body of a good answer. Errors of the limit stop requests.
    fn read(&self, pool: PoolName, path: &'static str, answer: &Answer) -> Result<Value, ApiError> {
        self.note_weight(pool, answer);
        let result = read(path, answer.status, &answer.body);
        if matches!(answer.status, 418 | 403) {
            let wait = answer.header("retry-after").and_then(|s| s.parse().ok());
            let demanded = Duration::from_secs(wait.unwrap_or(0));
            let least = REFUSALS.iter().find(|r| r.status == answer.status);
            let least = least.map_or(demanded, |r| r.least.max(demanded));
            self.stop_all(answer.sent, least);
        }
        if matches!(result, Err(ApiError::TooMany { .. })) {
            self.pause(pool, answer.sent, Duration::from_secs(60));
        }
        result
    }
}

/// Binance puts a negative code into the body of an error.
fn read(path: &'static str, status: u16, body: &[u8]) -> Result<Value, ApiError> {
    let body: Option<Value> = serde_json::from_slice(body).ok();
    let code = body.as_ref().and_then(|body| body.get("code")?.as_i64());
    let code = code.filter(|code| *code < 0);
    match (status, code, body) {
        (200, None, Some(body)) => Ok(body),
        (200, None, None) => Err(ApiError::Unreadable { path, status }),
        _ => Err(refusal(path, status, code.unwrap_or(0))),
    }
}

pub(crate) fn refusal(path: &'static str, status: u16, code: i64) -> ApiError {
    match (code, status) {
        (-1021, _) => ApiError::Time { path, code },
        (-1022, _) => ApiError::Signature { path, code },
        (-2014 | -2015 | -2017, _) => ApiError::Key { path, code },
        (-1003, _) | (_, 429 | 418) => ApiError::TooMany { path, code },
        (-3003 | -4109, _) => ApiError::NoProduct { path, code },
        (-21001, _) => ApiError::NotPortfolio { path },
        (_, 401) => ApiError::Key { path, code },
        _ => ApiError::Failed { path, status, code },
    }
}

/// The requests of one login.
pub(crate) struct Api {
    pub(crate) name: String,
    pub(crate) shared: Arc<Shared>,
    credentials: Credentials,
    private: Cache,
    /// Whether the last check of the key has succeeded. Without that, nothing is sent with
    /// `POST`.
    may_post: AtomicBool,
    /// The products whose listen key calls Binance wants signed.
    signed_keys: AtomicU32,
}

impl Api {
    pub(crate) fn new(shared: Arc<Shared>, login: &Login, credentials: Credentials) -> Self {
        Self {
            name: login.name.clone(),
            shared,
            credentials,
            private: Cache::default(),
            may_post: AtomicBool::new(false),
            signed_keys: AtomicU32::new(0),
        }
    }

    /// Ask for something of the account, with a signature.
    pub(crate) async fn ask(&self, endpoint: &Endpoint) -> Result<Reply, ApiError> {
        self.ask_with(endpoint, "").await
    }

    pub(crate) fn may_post(&self) -> bool {
        // ORDERING: a plain flag; no other data is published through it.
        self.may_post.load(Ordering::Relaxed)
    }

    pub(crate) fn allow_post(&self, is_allowed: bool) {
        // ORDERING: as in `may_post`.
        self.may_post.store(is_allowed, Ordering::Relaxed);
    }

    /// Read what Binance lets read only with `POST`, with a signature.
    pub(crate) async fn post_read(&self, call: &ReadingPost) -> Result<Reply, ApiError> {
        self.shared.measure().await?;
        let clock = &self.shared.clock.time;
        let sign = || {
            // The wait for the limit can have been long.
            if !self.may_post() {
                return Err(RestError::BadHeader {
                    name: "X-MBX-APIKEY",
                });
            }
            let query = self.signed_query("", clock.now_ms()?);
            Request::new(query).header("X-MBX-APIKEY", self.credentials.key().expose())
        };
        let answer = self.shared.rest(Venue::Sapi)?.post_read(call, sign).await?;
        let result = self.shared.read(PoolName::Sapi, call.path, &answer);
        if matches!(result, Err(ApiError::Time { .. })) {
            self.shared.distrust_time().await;
        }
        result.map(|body| Reply {
            body,
            asked: answer.sent,
        })
    }

    /// One page of a list, counted from 1.
    pub(crate) async fn ask_page(&self, endpoint: &Endpoint, page: u32) -> Result<Reply, ApiError> {
        let parameters = format!("current={page}&size={PAGE_SIZE}&");
        self.ask_with(endpoint, &parameters).await
    }

    async fn ask_with(&self, endpoint: &Endpoint, parameters: &str) -> Result<Reply, ApiError> {
        self.shared.measure().await?;
        let clock = &self.shared.clock.time;
        let sign = || {
            let query = self.signed_query(parameters, clock.now_ms()?);
            Request::new(query).header("X-MBX-APIKEY", self.credentials.key().expose())
        };
        let rest = self.shared.rest(endpoint.venue)?;
        let answer = rest.get(&endpoint.call, sign).await?;
        let pool = endpoint.venue.pool();
        let result = self.shared.read(pool, endpoint.call.path, &answer);
        if matches!(result, Err(ApiError::Time { .. })) {
            self.shared.distrust_time().await;
        }
        result.map(|body| Reply {
            body,
            asked: answer.sent,
        })
    }

    /// Like [`Api::ask`], and keeps the answer for [`Api::ask_seldom`].
    pub(crate) async fn ask_anew(&self, endpoint: &Endpoint) -> Result<Arc<Value>, ApiError> {
        let reply = self.ask(endpoint).await?;
        Ok(self.private.put(endpoint, reply.body).await)
    }

    /// Like [`Api::ask`], but an answer that is not older than `oldest` is used again.
    pub(crate) async fn ask_seldom(
        &self,
        endpoint: &Endpoint,
        oldest: Duration,
    ) -> Result<Arc<Value>, ApiError> {
        if let Some(value) = self.private.get(endpoint, oldest).await {
            return Ok(value);
        }
        let reply = self.ask(endpoint).await?;
        Ok(self.private.put(endpoint, reply.body).await)
    }

    /// Ask for something that everybody can see, once for all logins.
    pub(crate) async fn ask_public(
        &self,
        endpoint: &Endpoint,
        oldest: Duration,
    ) -> Result<Arc<Value>, ApiError> {
        let shared = &self.shared;
        if let Some(value) = shared.public.get(endpoint, oldest).await {
            return Ok(value);
        }
        let rest = shared.rest(endpoint.venue)?;
        let answer = rest.get(&endpoint.call, || Ok(Request::default())).await?;
        let body = shared.read(endpoint.venue.pool(), endpoint.call.path, &answer)?;
        Ok(shared.public.put(endpoint, body).await)
    }

    /// The time of the exchange in milliseconds when `asked`.
    pub(crate) fn exchange_ms(&self, asked: Instant) -> Result<u64, ApiError> {
        let now = self.shared.clock.time.now_ms()?;
        let since = u64::try_from(asked.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(now.saturating_sub(since))
    }

    /// The message that asks for the events of the spot wallet, signed now. Its signature is
    /// over all parameters, sorted by name.
    pub(crate) async fn subscription(&self, with_filter: bool) -> Result<String, ApiError> {
        self.shared.measure().await?;
        let time = self.shared.clock.time.now_ms()?;
        let key = self.credentials.key().expose();
        let filter = if with_filter {
            format!("&filter={FILTER}")
        } else {
            String::new()
        };
        let text = format!("apiKey={key}{filter}&recvWindow={RECV_WINDOW_MS}&timestamp={time}");
        let signature = self.signature(&text, false);
        // Written by hand so that the key stays in no structure of another crate.
        let member = if with_filter {
            format!(r#""filter":{FILTER},"#)
        } else {
            String::new()
        };
        let key = Value::from(key).to_string();
        let signature = Value::from(signature).to_string();
        let request = format!(
            r#"{{"id":"1","method":"{SUBSCRIBE}","params":{{"apiKey":{key},{member}"recvWindow":{RECV_WINDOW_MS},"timestamp":{time},"signature":{signature}}}}}"#
        );
        Ok(request.to_string())
    }

    /// The query of a signed request. The signature comes last.
    fn signed_query(&self, parameters: &str, now_ms: u64) -> String {
        let query = format!("{parameters}recvWindow={RECV_WINDOW_MS}&timestamp={now_ms}");
        format!("{query}&signature={}", self.signature(&query, true))
    }

    /// Hexadecimal for a secret, base64 for a private key; in a query that is percent-encoded.
    fn signature(&self, text: &str, is_in_query: bool) -> String {
        let signer = self.credentials.signer();
        let signature = signer.sign(text);
        match signer.kind() {
            KeyKind::HmacSha256 => signature.to_hex(),
            KeyKind::Ed25519 if is_in_query => percent_encoded(&signature.to_base64()),
            KeyKind::Ed25519 => signature.to_base64(),
        }
    }
}

/// Of base64, only these three have a meaning in a query.
fn percent_encoded(base64: &str) -> String {
    base64
        .replace('+', "%2B")
        .replace('/', "%2F")
        .replace('=', "%3D")
}

/// The time of the exchange, for all logins.
#[derive(Default)]
struct Clock {
    time: ExchangeClock,
    plan: Mutex<Plan>,
}

#[derive(Default)]
struct Plan {
    asked: Option<Instant>,
    due: Option<Instant>,
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests;
