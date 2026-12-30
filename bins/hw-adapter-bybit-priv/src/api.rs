//! What the program asks Bybit, and what the answers say.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use anyhow::bail;
use hw_crypto::ws::ConnectPace;
use hw_crypto::Network;
pub(crate) use hw_crypto_priv::Call;
use hw_crypto_priv::{
    Answer, Budget, ClockError, Credentials, Directory, Exchange, ExchangeClock, Host, Login,
    Refusal, Request, Rest, RestError, Settings,
};
use log::warn;
use serde::Deserialize;
use serde_json::{json, Value};
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::contracts::Contracts;
use crate::rows::Lookup;

pub(crate) const EXCHANGE: Exchange = Exchange {
    name: "bybit",
    account_mark: "BY_",
    regions: &["global", "tr", "kz", "ge", "ae", "eu", "id", "jp", "hk"],
    has_passphrase: false,
    has_ed25519: false,
};

const fn call(path: &'static str) -> Call {
    Call { path, weight: 1 }
}

const TIME: Call = call("/v5/market/time");
pub(crate) const CONTRACTS: Call = call("/v5/market/instruments-info");
pub(crate) const KEY: Call = call("/v5/user/query-api");
pub(crate) const ACCOUNT: Call = call("/v5/account/info");
pub(crate) const POSITIONS: Call = call("/v5/position/list");
pub(crate) const UNIFIED: Call = call("/v5/account/wallet-balance");
pub(crate) const FUNDING: Call = call("/v5/asset/transfer/query-account-coins-balance");

/// Everything that the program can ask. All of it only reads.
#[cfg(test)]
pub(crate) const CALLS: [Call; 7] = [TIME, CONTRACTS, KEY, ACCOUNT, POSITIONS, UNIFIED, FUNDING];

/// Bybit allows 600 requests in 5 seconds from one address, for everything together. Half of them
/// are left to other programs, such as the one for public data.
const REQUESTS: NonZeroU32 = match NonZeroU32::new(300) {
    Some(count) => count,
    None => NonZeroU32::MIN,
};
const WINDOW: Duration = Duration::from_secs(5);
/// Bybit blocks the whole address for this long.
const BLOCKED: Duration = Duration::from_secs(600);
const REFUSALS: &[Refusal] = &[Refusal {
    status: 403,
    least: BLOCKED,
}];

/// The longest way of a request, in milliseconds. A request can also be at most 1 s early.
const RECEIVE_WINDOW: &str = "5000";
const MEASURE_INTERVAL: Duration = Duration::from_secs(300);
/// After a failure, and also if the exchange does not accept the time.
const MEASURE_RETRY: Duration = Duration::from_secs(10);
const NOTABLE_MS: u64 = 1_000;

/// Bybit allows 500 new streams in 5 minutes from one address.
const CONNECT_GAP: Duration = Duration::from_secs(1);
/// How long the login of a stream can be on its way.
const LOGIN_WINDOW_MS: u64 = 10_000;

/// A request that the key may not send, or that makes no sense, is not sent again for so long.
const HOLD: Duration = Duration::from_secs(600);
/// Refused requests that are remembered.
const MAX_HELD: usize = 1_000;

/// More would be more holdings than the table takes.
const MAX_PAGES: usize = 100;

/// Why there is no data. No text has anything that the exchange wrote, except its code.
#[derive(Debug, Error)]
pub(crate) enum ApiError {
    #[error(transparent)]
    Rest(#[from] RestError),
    #[error("the time of the exchange is not known: {0}")]
    Clock(#[from] ClockError),
    /// Asking again soon is of no use.
    #[error("{path}: Bybit does not accept this key here, code {code}")]
    Key { path: &'static str, code: i64 },
    /// The key is good, but this call is not for it.
    #[error("{path}: Bybit refuses this request, code {code}")]
    Refused { path: &'static str, code: i64 },
    #[error("{path}: Bybit does not accept the time of the request, code {code}")]
    Time { path: &'static str, code: i64 },
    /// For all logins.
    #[error("{path}: Bybit blocks this address, code {code}; nothing is asked for 10 minutes")]
    Blocked { path: &'static str, code: i64 },
    #[error("{path}: failed with status {status} and code {code}")]
    Failed {
        path: &'static str,
        status: u16,
        code: i64,
    },
    #[error("{path}: the answer with status {status} is not understood")]
    Unreadable { path: &'static str, status: u16 },
}

/// The data of a good answer.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) result: Value,
    pub(crate) asked: Instant,
    /// The same in the time of the exchange, in milliseconds since 1970.
    pub(crate) asked_ms: u64,
}

/// A list from all its pages.
#[derive(Debug)]
pub(crate) struct List {
    /// The rows of each page. They are not all of one moment.
    pub(crate) pages: Vec<Vec<Value>>,
    /// When the first page was asked for.
    pub(crate) asked: Instant,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope {
    ret_code: i64,
    result: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    category: String,
    list: Vec<Value>,
    next_page_cursor: String,
}

/// What all logins have together.
pub(crate) struct Shared {
    pub(crate) settings: Settings,
    pub(crate) directory: Directory,
    pub(crate) contracts: Contracts,
    clock: Clock,
    /// Bybit counts all requests of our address, for every site and every account.
    budget: Arc<Budget>,
    /// Keeps the starts of all streams apart.
    pub(crate) connects: ConnectPace,
    /// Instead of the hosts of the exchange, for tests.
    host: Option<Host>,
    stream_url: Option<String>,
}

impl Shared {
    pub(crate) fn new(settings: Settings, directory: Directory) -> anyhow::Result<Self> {
        for login in &settings.logins {
            if host_of(settings.network, login.region).is_none() {
                let (name, region) = (&login.name, login.region);
                bail!("login {name}: Bybit has no such network in the region {region}");
            }
        }
        Ok(Self {
            settings,
            directory,
            contracts: Contracts::default(),
            clock: Clock::new(),
            budget: Arc::new(Budget::new(REQUESTS, WINDOW)),
            connects: ConnectPace::new(CONNECT_GAP),
            host: None,
            stream_url: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn at(mut self, host: Host, stream: std::net::SocketAddr) -> Self {
        self.host = Some(host);
        self.stream_url = Some(format!("ws://{stream}/v5/private"));
        self.connects = ConnectPace::new(Duration::ZERO);
        self
    }

    /// Whether the money is not real.
    pub(crate) fn is_sandbox(&self) -> bool {
        self.settings.network.is_sandbox()
    }

    /// The demo has no funding wallet that a key could read.
    pub(crate) fn has_funding(&self) -> bool {
        self.settings.network != Network::Demo
    }
}

/// The host for a key that was made on the site of `region`. It knows no other key.
fn host_of(network: Network, region: &str) -> Option<&'static str> {
    match (network, region) {
        (Network::Mainnet, "global") => Some("api.bybit.com"),
        (Network::Mainnet, "tr") => Some("api.bybit.tr"),
        (Network::Mainnet, "kz") => Some("api.bybit.kz"),
        (Network::Mainnet, "ge") => Some("api.bybitgeorgia.ge"),
        (Network::Mainnet, "ae") => Some("api.bybit.ae"),
        (Network::Mainnet, "eu") => Some("api.bybit.eu"),
        (Network::Mainnet, "id") => Some("api.bybit.id"),
        (Network::Mainnet, "jp") => Some("api.manepa.jp"),
        (Network::Mainnet, "hk") => Some("api.spark-fintech.com"),
        (Network::Testnet, "global") => Some("api-testnet.bybit.com"),
        (Network::Testnet, "jp") => Some("api-testnet.manepa.jp"),
        (Network::Testnet, "hk") => Some("api-testnet.spark-fintech.com"),
        (Network::Demo, "global") => Some("api-demo.bybit.com"),
        _ => None,
    }
}

/// The host of the private stream. For the other sites Bybit names none.
fn stream_host_of(network: Network, region: &str) -> Option<&'static str> {
    match (network, region) {
        (Network::Mainnet, "global") => Some("stream.bybit.com"),
        (Network::Mainnet, "tr") => Some("stream.bybit.tr"),
        (Network::Mainnet, "kz") => Some("stream.bybit.kz"),
        (Network::Mainnet, "ge") => Some("stream.bybitgeorgia.ge"),
        (Network::Mainnet, "id") => Some("stream.bybit.id"),
        (Network::Mainnet, "jp") => Some("stream.manepa.jp"),
        (Network::Mainnet, "hk") => Some("stream.spark-fintech.com"),
        (Network::Testnet, "global") => Some("stream-testnet.bybit.com"),
        (Network::Demo, "global") => Some("stream-demo.bybit.com"),
        _ => None,
    }
}

/// The host for what everybody can see. The demo has the contracts of the real exchange.
fn public_host_of(network: Network, region: &str) -> Option<&'static str> {
    match network {
        Network::Demo => host_of(Network::Mainnet, region),
        Network::Mainnet | Network::Testnet => host_of(network, region),
    }
}

/// A path and its query.
type Question = (&'static str, String);

/// The requests of one login.
pub(crate) struct Api {
    pub(crate) name: String,
    pub(crate) region: &'static str,
    pub(crate) shared: Arc<Shared>,
    credentials: Credentials,
    private: Rest,
    public: Rest,
    /// The requests that were refused, with the code, and when they may be sent again.
    held: std::sync::Mutex<BTreeMap<Question, (i64, Instant)>>,
}

impl Api {
    pub(crate) fn new(
        shared: Arc<Shared>,
        login: &Login,
        credentials: Credentials,
    ) -> Result<Self, RestError> {
        let network = shared.settings.network;
        let rest = |name: Option<&'static str>| {
            let host = shared.host.or(name.map(Host::Exchange));
            let host = host.ok_or(RestError::BadHost)?;
            Rest::new(host, Arc::clone(&shared.budget), REFUSALS)
        };
        Ok(Self {
            name: login.name.clone(),
            region: login.region,
            credentials,
            private: rest(host_of(network, login.region))?,
            public: rest(public_host_of(network, login.region))?,
            held: std::sync::Mutex::default(),
            shared,
        })
    }

    /// Bring the list of contracts up to date if that is due.
    pub(crate) async fn learn_contracts(&self) {
        let contracts = &self.shared.contracts;
        contracts.learn(self.region, &self.public).await;
    }

    pub(crate) fn lookup<T>(&self, work: impl FnOnce(&Lookup<'_>) -> T) -> T {
        work(&Lookup {
            price_places: &|symbol| self.shared.contracts.price_places(self.region, symbol),
            places: &|coin| self.shared.settings.places(coin),
            settle: &|symbol| self.shared.contracts.settle(self.region, symbol),
        })
    }

    /// `None` if this site of Bybit has no private stream.
    pub(crate) fn stream_url(&self) -> Option<String> {
        let host = stream_host_of(self.shared.settings.network, self.region);
        let url = host.map(|host| format!("wss://{host}/v5/private"));
        self.shared.stream_url.clone().or(url)
    }

    /// The arguments of the login on the stream.
    pub(crate) async fn stream_login(&self) -> Result<Value, ApiError> {
        self.shared.clock.measure(&self.public).await?;
        let now_ms = self.shared.clock.time.now_ms()?;
        let expires = now_ms.saturating_add(LOGIN_WINDOW_MS);
        let signer = self.credentials.signer();
        let signature = signer.sign(&stream_text_to_sign(expires)).to_hex();
        let key = self.credentials.key().expose();
        Ok(json!([key, expires, signature]))
    }

    /// The time of the exchange, if it is known.
    pub(crate) fn now_ms(&self) -> Option<u64> {
        self.shared.clock.time.now_ms().ok()
    }

    pub(crate) async fn distrust_time(&self) {
        self.shared.clock.distrust().await;
    }

    /// How much of the limit is used.
    pub(crate) fn used_percent(&self) -> u32 {
        self.shared.budget.used_percent()
    }

    /// Ask for something of the account, unless it was refused lately. The query is sent as it is.
    pub(crate) async fn ask(&self, call: &Call, query: &str) -> Result<Reply, ApiError> {
        self.check_held(call.path, query)?;
        let reply = self.send(call, query).await;
        self.hold_refused(query, &reply);
        reply
    }

    fn check_held(&self, path: &'static str, query: &str) -> Result<(), ApiError> {
        let now = Instant::now();
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.retain(|_, (_, until)| *until > now);
        match held.get(&(path, query.to_string())) {
            Some((code, _)) => Err(ApiError::Refused { path, code: *code }),
            None => Ok(()),
        }
    }

    /// Whatever asks for it again, be it a message or the next load, gets the same answer.
    fn hold_refused<T>(&self, query: &str, answer: &Result<T, ApiError>) {
        let Err(ApiError::Refused { path, code }) = answer else {
            return;
        };
        let until = later(Instant::now(), HOLD);
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if held.len() < MAX_HELD {
            held.insert((path, query.to_string()), (*code, until));
        }
    }

    async fn send(&self, call: &Call, query: &str) -> Result<Reply, ApiError> {
        self.shared.clock.measure(&self.public).await?;
        let mut asked_ms = 0;
        let sign = || {
            asked_ms = self.shared.clock.time.now_ms()?;
            self.sign(query, asked_ms)
        };
        let answer = self.private.get(call, sign).await?;
        let result = read(call.path, &answer);
        heed(&self.private, &answer, &result);
        if matches!(result, Err(ApiError::Time { .. })) {
            self.shared.clock.distrust().await;
        }
        Ok(Reply {
            result: result?,
            asked: answer.sent,
            asked_ms,
        })
    }

    /// Ask for all pages of the positions in `category`, unless one was refused lately.
    pub(crate) async fn list(&self, category: &str, query: &str) -> Result<List, ApiError> {
        // The later pages have other queries.
        let name = format!("category={category}&{query}");
        self.check_held(POSITIONS.path, &name)?;
        let list = self.pages(category, query).await;
        self.hold_refused(&name, &list);
        list
    }

    async fn pages(&self, category: &str, query: &str) -> Result<List, ApiError> {
        let path = POSITIONS.path;
        let mut pages = Pages::new(path, category);
        let mut first = None;
        while let Some(query) = pages.next_query(query)? {
            let reply = self.send(&POSITIONS, &query).await?;
            first.get_or_insert(reply.asked);
            pages.add(reply.result)?;
        }
        let asked = first.ok_or(ApiError::Unreadable { path, status: 200 })?;
        let pages = pages.rows;
        Ok(List { pages, asked })
    }

    fn sign(&self, query: &str, now_ms: u64) -> Result<Request, RestError> {
        let key = self.credentials.key().expose();
        let time = now_ms.to_string();
        let signature = self
            .credentials
            .signer()
            .sign(&text_to_sign(&time, key, query));
        Request::new(query)
            .header("X-BAPI-API-KEY", key)?
            .header("X-BAPI-TIMESTAMP", &time)?
            .header("X-BAPI-RECV-WINDOW", RECEIVE_WINDOW)?
            .header("X-BAPI-SIGN", &signature.to_hex())
    }
}

fn text_to_sign(time: &str, key: &str, query: &str) -> String {
    format!("{time}{key}{RECEIVE_WINDOW}{query}")
}

fn stream_text_to_sign(expires: u64) -> String {
    format!("GET/realtime{expires}")
}

/// Ask for all pages of the contracts in `category`, which everybody can see.
pub(crate) async fn contracts(public: &Rest, category: &str) -> Result<Vec<Vec<Value>>, ApiError> {
    let mut pages = Pages::new(CONTRACTS.path, category);
    while let Some(query) = pages.next_query("limit=1000")? {
        let request = || Ok(Request::new(query));
        let answer = public.get(&CONTRACTS, request).await?;
        let result = read(CONTRACTS.path, &answer);
        heed(public, &answer, &result);
        pages.add(result?)?;
    }
    Ok(pages.rows)
}

/// The pages of a list. Without the last one, it is no list.
struct Pages<'a> {
    path: &'static str,
    category: &'a str,
    rows: Vec<Vec<Value>>,
    /// Where the next page begins. `None` before the first.
    cursor: Option<String>,
}

impl<'a> Pages<'a> {
    fn new(path: &'static str, category: &'a str) -> Self {
        Self {
            path,
            category,
            rows: Vec::new(),
            cursor: None,
        }
    }

    /// `None` after the last page.
    fn next_query(&self, more: &str) -> Result<Option<String>, ApiError> {
        let category = self.category;
        let Some(cursor) = &self.cursor else {
            return Ok(Some(format!("category={category}&{more}")));
        };
        if cursor.is_empty() {
            return Ok(None);
        }
        if self.rows.len() >= MAX_PAGES {
            return Err(self.unreadable());
        }
        // It comes percent-encoded.
        Ok(Some(format!("category={category}&{more}&cursor={cursor}")))
    }

    fn add(&mut self, result: Value) -> Result<(), ApiError> {
        let page: Page = serde_json::from_value(result).map_err(|_| self.unreadable())?;
        let cursor = page.next_page_cursor;
        // With the same one again, it would be the same page.
        let is_new = cursor.is_empty() || self.cursor.as_ref() != Some(&cursor);
        let is_plain = cursor.bytes().all(|b| b.is_ascii_graphic() && b != b'&');
        if page.category != self.category || !is_new || !is_plain {
            return Err(self.unreadable());
        }
        self.rows.push(page.list);
        self.cursor = Some(cursor);
        Ok(())
    }

    fn unreadable(&self) -> ApiError {
        ApiError::Unreadable {
            path: self.path,
            status: 200,
        }
    }
}

/// Refusals come with status 200 too, so the code in the body decides.
fn read(path: &'static str, answer: &Answer) -> Result<Value, ApiError> {
    let status = answer.status;
    let code = i64::from(status);
    match status {
        401 => return Err(ApiError::Key { path, code }),
        403 => return Err(ApiError::Blocked { path, code }),
        _ => {}
    }
    let Ok(Envelope { ret_code, result }) = serde_json::from_slice(&answer.body) else {
        return Err(ApiError::Unreadable { path, status });
    };
    if status == 200 && ret_code == 0 {
        return result.ok_or(ApiError::Unreadable { path, status });
    }
    Err(refusal(path, status, ret_code))
}

fn refusal(path: &'static str, status: u16, code: i64) -> ApiError {
    match code {
        -1 | 10_002 => ApiError::Time { path, code },
        // A wrong parameter, no permission for this, or a contract that is gone.
        10_001 | 10_005 | 10_029 | 110_023 => ApiError::Refused { path, code },
        10_018 => ApiError::Blocked { path, code },
        // Also if the account is not of the kind for which the paths are.
        -2_015 | 10_003 | 10_004 | 10_007..=10_010 | 10_017 | 10_024 | 10_027 | 10_028 | 33_004 => {
            ApiError::Key { path, code }
        }
        _ => ApiError::Failed { path, status, code },
    }
}

/// Status 403 stops everything by itself, but the same can come as a code.
fn heed(rest: &Rest, answer: &Answer, result: &Result<Value, ApiError>) {
    if matches!(result, Err(ApiError::Blocked { .. })) {
        rest.budget().pause(answer.sent, BLOCKED);
    }
}

/// The time of the exchange, for all logins.
struct Clock {
    time: ExchangeClock,
    /// When it was asked last, and when to ask again.
    plan: Mutex<Plan>,
}

#[derive(Clone, Copy)]
struct Plan {
    asked: Option<Instant>,
    due: Instant,
}

impl Clock {
    fn new() -> Self {
        let due = Instant::now();
        Self {
            time: ExchangeClock::default(),
            plan: Mutex::new(Plan { asked: None, due }),
        }
    }

    /// Ask for the time if that is due. The time is known afterwards.
    async fn measure(&self, public: &Rest) -> Result<(), ApiError> {
        // The other logins wait for the same answer.
        let mut plan = self.plan.lock().await;
        let now = Instant::now();
        if plan.due > now && self.time.now_ms().is_ok() {
            return Ok(());
        }
        plan.asked = Some(now);
        plan.due = later(now, MEASURE_RETRY);
        match self.ask(public).await {
            Ok(()) => plan.due = later(now, MEASURE_INTERVAL),
            // The last measurement is still good enough.
            Err(problem) if self.time.now_ms().is_ok() => {
                warn!("[bybit-priv] cannot ask for the time: {problem}");
            }
            Err(problem) => return Err(problem),
        }
        Ok(())
    }

    async fn ask(&self, public: &Rest) -> Result<(), ApiError> {
        let answer = public.get(&TIME, || Ok(Request::default())).await?;
        let (path, status) = (TIME.path, answer.status);
        let result = read(path, &answer);
        heed(public, &answer, &result);
        let result = result?;
        let micros = result.get("timeMicro").and_then(Value::as_str);
        let micros = micros.and_then(|micros| micros.parse::<u64>().ok());
        let time = micros.and_then(|micros| micros.checked_div(1_000));
        let time = time.ok_or(ApiError::Unreadable { path, status })?;
        let ahead = self.time.set(time, answer.sent, answer.received)?;
        if ahead.unsigned_abs() > NOTABLE_MS {
            warn!("[bybit-priv] the clock of this computer is {ahead} ms ahead; it is not used");
        }
        Ok(())
    }

    /// The exchange has refused a time. Ask for it again, but not for every refusal.
    async fn distrust(&self) {
        let mut plan = self.plan.lock().await;
        let now = Instant::now();
        let earliest = plan.asked.map_or(now, |asked| later(asked, MEASURE_RETRY));
        plan.due = plan.due.min(earliest);
    }
}

pub(crate) fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use hw_crypto_priv::{Secret, Signer};

    use super::*;

    #[test]
    fn the_program_only_reads() {
        // Exactly the paths of the specification.
        assert_eq!(
            CALLS.map(|call| call.path),
            [
                "/v5/market/time",
                "/v5/market/instruments-info",
                "/v5/user/query-api",
                "/v5/account/info",
                "/v5/position/list",
                "/v5/account/wallet-balance",
                "/v5/asset/transfer/query-account-coins-balance",
            ]
        );
    }

    #[test]
    fn a_signature_is_that_of_the_documentation() {
        // The key and the secret are invented. The result was computed with another program.
        let text = text_to_sign("1798550000000", "INVENTEDkey000001", "accountType=UNIFIED");
        assert_eq!(
            text,
            "1798550000000INVENTEDkey0000015000accountType=UNIFIED"
        );
        let signer = Signer::hmac_sha256(&Secret::from(
            "INVENTEDsecret0000000000000000000001".to_string(),
        ));
        assert_eq!(
            signer.sign(&text).to_hex(),
            "823d0e4351ee687fa46aff06e308100f52ee152d576044b4fa2912c83c5ca42f"
        );
        let text = stream_text_to_sign(1_798_550_010_000);
        assert_eq!(
            signer.sign(&text).to_hex(),
            "55abff6df6025039f6f3551ff6fbd8195724b688927fe48e3a98f1bf41bc6766"
        );
    }

    #[test]
    fn every_region_and_network_has_a_host_of_its_own() {
        let networks = [Network::Mainnet, Network::Testnet, Network::Demo];
        let of = |network| EXCHANGE.regions.iter().map(move |r| host_of(network, r));
        let hosts: Vec<_> = networks.into_iter().flat_map(of).flatten().collect();
        assert_eq!(hosts.len(), 9 + 3 + 1);
        assert_eq!(hosts.iter().collect::<BTreeSet<_>>().len(), hosts.len());
        assert_eq!(
            of(Network::Mainnet).flatten().collect::<Vec<_>>(),
            [
                "api.bybit.com",
                "api.bybit.tr",
                "api.bybit.kz",
                "api.bybitgeorgia.ge",
                "api.bybit.ae",
                "api.bybit.eu",
                "api.bybit.id",
                "api.manepa.jp",
                "api.spark-fintech.com",
            ]
        );
        // Half of what Bybit allows.
        assert_eq!((REQUESTS.get(), WINDOW.as_secs()), (300, 5));
        // No key goes there.
        assert_eq!(
            public_host_of(Network::Demo, "global"),
            Some("api.bybit.com")
        );
        assert_eq!(host_of(Network::Mainnet, "nl"), None);
        let of = |network| {
            let regions = EXCHANGE.regions.iter();
            regions.filter_map(move |region| stream_host_of(network, region))
        };
        assert_eq!(
            networks.into_iter().flat_map(of).collect::<Vec<_>>(),
            [
                "stream.bybit.com",
                "stream.bybit.tr",
                "stream.bybit.kz",
                "stream.bybitgeorgia.ge",
                "stream.bybit.id",
                "stream.manepa.jp",
                "stream.spark-fintech.com",
                "stream-testnet.bybit.com",
                "stream-demo.bybit.com",
            ]
        );
        assert_eq!(stream_host_of(Network::Mainnet, "eu"), None);
    }

    #[test]
    fn codes_are_sorted_by_what_helps() {
        let of = |code| refusal("/x", 200, code);
        let keys = [
            -2_015, 10_003, 10_004, 10_007, 10_008, 10_009, 10_010, 10_017, 10_024, 10_027, 10_028,
            33_004,
        ];
        for key in keys {
            assert!(matches!(of(key), ApiError::Key { .. }), "{key}");
        }
        assert!(matches!(of(10_002), ApiError::Time { .. }));
        for refused in [10_001, 10_005, 10_029, 110_023] {
            assert!(matches!(of(refused), ApiError::Refused { .. }), "{refused}");
        }
        assert!(matches!(of(10_018), ApiError::Blocked { .. }));
        for busy in [10_000, 10_006, 10_016, 99_999] {
            assert!(matches!(of(busy), ApiError::Failed { .. }), "{busy}");
        }
    }

    #[test]
    fn a_list_ends_with_an_empty_cursor() {
        let page = |category: &str, cursor: &str| json!({"category": category, "nextPageCursor": cursor, "list": [{}]});
        let mut pages = Pages::new("/x", "linear");
        let query = |pages: &Pages<'_>| pages.next_query("limit=200").unwrap();
        assert_eq!(query(&pages).unwrap(), "category=linear&limit=200");
        pages.add(page("linear", "A%2C1%2C0")).unwrap();
        assert_eq!(
            query(&pages).unwrap(),
            "category=linear&limit=200&cursor=A%2C1%2C0"
        );
        for wrong in [
            page("linear", "A%2C1%2C0"),
            page("inverse", ""),
            page("linear", "A&B"),
            page("linear", "A B"),
            json!({"category": "linear", "list": []}),
            json!({}),
        ] {
            assert!(pages.add(wrong).is_err());
        }
        pages.add(page("linear", "")).unwrap();
        assert_eq!((query(&pages), pages.rows.len()), (None, 2));
    }

    #[test]
    fn a_list_without_an_end_is_no_list() {
        let mut pages = Pages::new("/x", "linear");
        for number in 0..MAX_PAGES {
            pages.next_query("").unwrap().unwrap();
            let cursor = number.to_string();
            pages
                .add(json!({"category": "linear", "nextPageCursor": cursor, "list": []}))
                .unwrap();
        }
        assert!(pages.next_query("").is_err());
    }
}
