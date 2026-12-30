//! What the program asks Bitget, and what the answers say.

use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::bail;
use hw_crypto::ws::ConnectPace;
use hw_crypto::Network;
use hw_crypto_priv::{
    Answer, Budget, Call, ClockError, Credentials, Directory, Exchange, ExchangeClock, Host, Login,
    Refusal, Request, Rest, RestError, Secret, Settings,
};
use log::{log, warn, Level};
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;
use tokio::time::Instant;

use crate::holding::Category;
use crate::instruments::Instruments;
use crate::rows::Lookup;

pub(crate) const EXCHANGE: Exchange = Exchange {
    name: "bitget",
    account_mark: "BG_",
    regions: &["global"],
    has_passphrase: true,
    has_ed25519: false,
};

const fn call(path: &'static str) -> Call {
    Call { path, weight: 1 }
}

const TIME: Call = call("/api/v3/market/time");
pub(crate) const INSTRUMENTS: Call = call("/api/v3/market/instruments");
pub(crate) const INFO: Call = call("/api/v3/account/info");
pub(crate) const SETTINGS: Call = call("/api/v3/account/settings");
pub(crate) const POSITIONS: Call = call("/api/v3/position/current-position");
pub(crate) const ASSETS: Call = call("/api/v3/account/assets");
pub(crate) const FUNDING: Call = call("/api/v3/account/funding-assets");
pub(crate) const LOANS: Call = call("/api/v3/trade/loan-data");

/// Everything that the program can ask. All of it only reads.
#[cfg(test)]
pub(crate) const CALLS: [Call; 8] = [
    TIME,
    INSTRUMENTS,
    INFO,
    SETTINGS,
    POSITIONS,
    ASSETS,
    FUNDING,
    LOANS,
];

/// The exchange takes 8000 requests in a minute from one address; other programs use it too.
const REQUESTS: NonZeroU32 = match NonZeroU32::new(5_600) {
    Some(count) => count,
    None => NonZeroU32::MIN,
};
const WINDOW: Duration = Duration::from_secs(60);
/// The first pause after "too many requests"; each further one doubles it.
const FIRST_PAUSE: Duration = Duration::from_secs(30);
const LONGEST_PAUSE: Duration = Duration::from_secs(300);
/// After so long without a refusal the pauses begin again with the first.
const CALM: Duration = Duration::from_secs(600);
const REFUSALS: &[Refusal] = &[Refusal {
    status: 429,
    least: FIRST_PAUSE,
}];

const MEASURE_INTERVAL: Duration = Duration::from_secs(300);
/// After a failure, and also if the exchange does not accept the time.
const MEASURE_RETRY: Duration = Duration::from_secs(10);
/// The exchange refuses a request whose time is 30 s off.
const NOTABLE_MS: u64 = 1_000;
const ALARMING_MS: u64 = 10_000;

/// At one every 2 s, 80 streams stay below 300 new connections in 5 minutes.
const CONNECT_GAP: Duration = Duration::from_secs(2);

/// Why there is no data. No text has anything that the exchange wrote, except its code.
#[derive(Debug, Error)]
pub(crate) enum ApiError {
    #[error(transparent)]
    Rest(#[from] RestError),
    #[error("the time of the exchange is not known: {0}")]
    Clock(#[from] ClockError),
    /// Asking again soon is of no use.
    #[error("{path}: Bitget does not accept this key, account or address, code {code}")]
    Key { path: &'static str, code: String },
    #[error("{path}: this call is not allowed for this key, code {code}")]
    Denied { path: &'static str, code: String },
    #[error("{path}: the account is being moved to another kind, code {code}")]
    Moving { path: &'static str, code: String },
    #[error("{path}: Bitget does not know the symbol, code {code}")]
    NoSymbol { path: &'static str, code: String },
    #[error("{path}: Bitget does not accept the time of the request, code {code}")]
    Time { path: &'static str, code: String },
    #[error("{path}: too many requests, code {code}")]
    TooMany { path: &'static str, code: String },
    #[error("{path}: failed with status {status} and code {code}")]
    Failed {
        path: &'static str,
        status: u16,
        code: String,
    },
    #[error("{path}: the answer with status {status} is not understood")]
    Unreadable { path: &'static str, status: u16 },
}

/// The data of a good answer.
pub(crate) struct Reply {
    pub(crate) data: Value,
    pub(crate) asked: Instant,
    /// The same in the time of the exchange, in milliseconds since 1970.
    pub(crate) asked_ms: u64,
}

#[derive(Deserialize)]
struct Envelope {
    code: String,
    data: Option<Value>,
}

/// Which of the two networks. Demo and real money share the host of the requests; only a header
/// tells them apart, so it is set in [`Net::request`] and nowhere else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Net {
    Mainnet,
    Demo,
}

impl Net {
    fn of(network: Network) -> anyhow::Result<Self> {
        match network {
            Network::Mainnet => Ok(Self::Mainnet),
            Network::Demo => Ok(Self::Demo),
            Network::Testnet => bail!("Bitget has no testnet; use network = \"demo\""),
        }
    }

    /// Every request of the program starts here.
    fn request(self, query: &str) -> Result<Request, RestError> {
        let request = Request::new(query)
            .header("Content-Type", "application/json")?
            .header("locale", "en-US")?;
        match self {
            Self::Mainnet => Ok(request),
            Self::Demo => request.header("paptrading", "1"),
        }
    }

    pub(crate) fn stream_url(self) -> &'static str {
        match self {
            Self::Mainnet => "wss://ws.bitget.com/v3/ws/private",
            Self::Demo => "wss://wspap.bitget.com/v3/ws/private",
        }
    }
}

const HOST: Host = Host::Exchange("api.bitget.com");

/// The pauses after "too many requests".
#[derive(Debug, Default)]
struct Throttle(Mutex<Option<(Instant, u32)>>);

impl Throttle {
    /// A request that was `sent` then was refused. Returns how long to pause at least.
    fn refused(&self, sent: Instant) -> Duration {
        let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let step = match *last {
            None => 0,
            // One of several that were on their way together.
            Some((at, step)) if sent <= at => step,
            Some((at, step)) if at.elapsed() < CALM => step.saturating_add(1),
            Some(_) => 0,
        };
        *last = Some((Instant::now(), step));
        let factor = 1_u32.checked_shl(step.min(8)).unwrap_or(1);
        FIRST_PAUSE.saturating_mul(factor).min(LONGEST_PAUSE)
    }
}

/// What all logins have together.
pub(crate) struct Shared {
    pub(crate) settings: Settings,
    pub(crate) directory: Directory,
    pub(crate) instruments: Instruments,
    pub(crate) net: Net,
    /// Keeps the starts of all streams apart.
    pub(crate) connects: ConnectPace,
    clock: Clock,
    /// One limit and one set of connections for the whole process.
    rest: Rest,
    throttle: Throttle,
    stream_url: String,
}

impl Shared {
    pub(crate) fn new(settings: Settings, directory: Directory) -> anyhow::Result<Self> {
        let net = Net::of(settings.network)?;
        Ok(Self {
            settings,
            directory,
            instruments: Instruments::default(),
            net,
            connects: ConnectPace::new(CONNECT_GAP),
            clock: Clock::default(),
            rest: rest_for(HOST)?,
            throttle: Throttle::default(),
            stream_url: net.stream_url().to_string(),
        })
    }

    /// At an exchange for tests.
    #[cfg(test)]
    pub(crate) fn at(mut self, host: Host, stream: std::net::SocketAddr) -> anyhow::Result<Self> {
        self.rest = rest_for(host)?;
        self.stream_url = format!("ws://{stream}/v3/ws/private");
        self.connects = ConnectPace::new(Duration::ZERO);
        Ok(self)
    }
}

fn rest_for(host: Host) -> Result<Rest, RestError> {
    Rest::new(host, Arc::new(Budget::new(REQUESTS, WINDOW)), REFUSALS)
}

/// The requests of one login.
pub(crate) struct Api {
    pub(crate) name: String,
    pub(crate) shared: Arc<Shared>,
    credentials: Credentials,
}

impl Api {
    pub(crate) fn new(shared: Arc<Shared>, login: &Login, credentials: Credentials) -> Self {
        Self {
            name: login.name.clone(),
            shared,
            credentials,
        }
    }

    pub(crate) fn stream_url(&self) -> &str {
        &self.shared.stream_url
    }

    /// For the login of the stream.
    pub(crate) fn credentials(&self) -> &Credentials {
        &self.credentials
    }

    /// The time of the exchange in milliseconds since 1970.
    pub(crate) async fn time(&self) -> Result<u64, ApiError> {
        self.measure().await?;
        Ok(self.shared.clock.time.now_ms()?)
    }

    /// The exchange has refused it.
    pub(crate) async fn distrust_time(&self) {
        self.shared.clock.distrust().await;
    }

    /// The exchange has said that there were too many requests: nothing goes out for so long.
    pub(crate) fn pause(&self, wait: Duration) {
        let budget = self.shared.rest.budget();
        budget.pause(Instant::now(), wait);
    }

    async fn measure(&self) -> Result<(), ApiError> {
        let shared = &self.shared;
        shared.clock.measure(&shared.rest, shared.net).await
    }

    /// Get what [`Api::lookup`] needs for these contracts.
    pub(crate) async fn learn(&self, needed: &BTreeSet<(Category, String)>) {
        let shared = &self.shared;
        shared
            .instruments
            .learn(&shared.rest, shared.net, needed)
            .await;
    }

    pub(crate) fn lookup<T>(&self, work: impl FnOnce(&Lookup<'_>) -> T) -> T {
        let instruments = &self.shared.instruments;
        work(&Lookup {
            price_places: &|category, symbol| instruments.places(category, symbol),
            category: &|symbol| instruments.category(symbol),
            places: &|coin| self.shared.settings.places(coin),
        })
    }

    /// How much of the limit is used.
    pub(crate) fn used_percent(&self) -> u32 {
        self.shared.rest.budget().used_percent()
    }

    /// Ask for something of the account. `query` is already as it is signed.
    pub(crate) async fn ask(&self, call: &Call, query: &str) -> Result<Reply, ApiError> {
        self.measure().await?;
        let mut asked_ms = 0;
        let sign = || {
            asked_ms = self.shared.clock.time.now_ms().unwrap_or(0);
            self.sign(call, query, asked_ms)
        };
        let answer = self.shared.rest.get(call, sign).await?;
        let result = read(call.path, &answer).map(|data| Reply {
            data,
            asked: answer.sent,
            asked_ms,
        });
        heed(&self.shared, &answer, &result).await;
        result
    }

    fn sign(&self, call: &Call, query: &str, now: u64) -> Result<Request, RestError> {
        let time = now.to_string();
        let signed = text_to_sign(&time, call.path, query);
        let signature = self.credentials.signer().sign(&signed);
        let passphrase = self.credentials.passphrase().map_or("", Secret::expose);
        self.shared
            .net
            .request(query)?
            .header("ACCESS-KEY", self.credentials.key().expose())?
            .header("ACCESS-PASSPHRASE", passphrase)?
            .header("ACCESS-TIMESTAMP", &time)?
            .header("ACCESS-SIGN", &signature.to_base64())
    }
}

/// What a refusal means for everybody.
async fn heed<T>(shared: &Shared, answer: &Answer, result: &Result<T, ApiError>) {
    match result {
        Err(ApiError::TooMany { .. }) => {
            let wait = shared.throttle.refused(answer.sent);
            shared.rest.budget().pause(answer.sent, wait);
        }
        Err(ApiError::Time { .. }) => shared.clock.distrust().await,
        Ok(_) | Err(_) => {}
    }
}

/// Ask for something that everybody can see.
pub(crate) async fn ask_public(
    rest: &Rest,
    net: Net,
    call: &Call,
    query: &str,
) -> Result<Value, ApiError> {
    let answer = rest.get(call, || net.request(query)).await?;
    read(call.path, &answer)
}

fn text_to_sign(time: &str, path: &str, query: &str) -> String {
    let mark = if query.is_empty() { "" } else { "?" };
    format!("{time}GET{path}{mark}{query}")
}

/// Refusals can come with status 200, so the code in the body decides.
fn read(path: &'static str, answer: &Answer) -> Result<Value, ApiError> {
    let status = answer.status;
    let Ok(Envelope { code, data }) = serde_json::from_slice(&answer.body) else {
        return Err(match status {
            // From something before the program that answers requests.
            401 | 403 => ApiError::Key {
                path,
                code: status.to_string(),
            },
            429 => ApiError::TooMany {
                path,
                code: status.to_string(),
            },
            _ => ApiError::Unreadable { path, status },
        });
    };
    if status == 200 && code == "00000" {
        return data
            .filter(|data| !data.is_null())
            .ok_or(ApiError::Unreadable { path, status });
    }
    Err(refusal(path, status, &code))
}

fn refusal(path: &'static str, status: u16, code: &str) -> ApiError {
    // It goes into the log.
    let is_code = code.len() <= 8 && code.bytes().all(|byte| byte.is_ascii_digit());
    let code = if is_code { code } else { "unknown" }.to_string();
    match code.as_str() {
        "40005" | "40008" | "40911" => ApiError::Time { path, code },
        "429" | "30006" => ApiError::TooMany { path, code },
        "25245" | "40000" | "40001" | "40002" | "40003" | "40006" | "40009" | "40011" | "40012"
        | "40018" | "40022" | "40023" | "40024" | "40036" | "40037" | "40038" | "40041"
        | "40092" | "40103" | "40104" | "40111" | "40710" | "49003" | "22010" | "50064" => {
            ApiError::Key { path, code }
        }
        "40014" | "40025" | "40040" | "25620" | "22030" | "40110" => {
            ApiError::Denied { path, code }
        }
        "40115" => ApiError::Moving { path, code },
        "25100" => ApiError::NoSymbol { path, code },
        _ if status == 429 => ApiError::TooMany { path, code },
        _ => ApiError::Failed { path, status, code },
    }
}

/// The time of the exchange, for all logins.
#[derive(Default)]
struct Clock {
    time: ExchangeClock,
    /// When it was asked last, and when to ask again.
    plan: tokio::sync::Mutex<Option<(Instant, Instant)>>,
}

impl Clock {
    /// Ask for the time if that is due. The time is known afterwards.
    async fn measure(&self, rest: &Rest, net: Net) -> Result<(), ApiError> {
        // The other logins wait for the same answer.
        let mut plan = self.plan.lock().await;
        let now = Instant::now();
        if plan.is_some_and(|(_, due)| due > now) && self.time.now_ms().is_ok() {
            return Ok(());
        }
        *plan = Some((now, later(now, MEASURE_RETRY)));
        match self.ask(rest, net).await {
            Ok(()) => *plan = Some((now, later(now, MEASURE_INTERVAL))),
            // The last measurement is still good enough.
            Err(problem) if self.time.now_ms().is_ok() => {
                warn!("[bitget-priv] cannot ask for the time: {problem}");
            }
            Err(problem) => return Err(problem),
        }
        Ok(())
    }

    async fn ask(&self, rest: &Rest, net: Net) -> Result<(), ApiError> {
        let answer = rest.get(&TIME, || net.request("")).await?;
        let (path, status) = (TIME.path, answer.status);
        let data = read(path, &answer)?;
        let time = data.get("serverTime").and_then(Value::as_str);
        let time = time.and_then(|time| time.parse().ok());
        let time = time.ok_or(ApiError::Unreadable { path, status })?;
        let ahead = self.time.set(time, answer.sent, answer.received)?;
        let off = ahead.unsigned_abs();
        if off > NOTABLE_MS {
            let level = if off > ALARMING_MS {
                Level::Error
            } else {
                Level::Warn
            };
            log!(
                level,
                "[bitget-priv] the clock of this computer is {ahead} ms ahead; it is not used"
            );
        }
        Ok(())
    }

    /// The exchange has refused a time. Ask for it again, but not for every refusal.
    async fn distrust(&self) {
        let mut plan = self.plan.lock().await;
        if let Some((asked, due)) = plan.as_mut() {
            *due = (*due).min(later(*asked, MEASURE_RETRY));
        }
    }
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use hw_crypto_priv::test_support::{FakeExchange, Reply};
    use hw_crypto_priv::Signer;

    use super::*;

    #[tokio::test]
    async fn the_time_is_asked_again_after_five_minutes() {
        let count = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        let server = FakeExchange::start(move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
            let now = hw_crypto::now_ns() / 1_000_000;
            Reply {
                status: 200,
                body: format!(r#"{{"code":"00000","data":{{"serverTime":"{now}"}}}}"#),
            }
        })
        .await
        .unwrap();
        let rest = rest_for(server.host()).unwrap();
        let clock = Clock::default();
        for (later, expected) in [(0, 1), (0, 1), (290, 1), (20, 2)] {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(later)).await;
            tokio::time::resume();
            clock.measure(&rest, Net::Mainnet).await.unwrap();
            assert_eq!(count.load(Ordering::SeqCst), expected, "{later}");
        }
    }

    #[test]
    fn the_program_only_reads() {
        // Exactly the paths of the specification.
        assert_eq!(
            CALLS.map(|call| call.path),
            [
                "/api/v3/market/time",
                "/api/v3/market/instruments",
                "/api/v3/account/info",
                "/api/v3/account/settings",
                "/api/v3/position/current-position",
                "/api/v3/account/assets",
                "/api/v3/account/funding-assets",
                "/api/v3/trade/loan-data",
            ]
        );
    }

    #[test]
    fn requests_are_signed_like_in_the_specification() {
        let secret = Secret::from("INVENTEDsecret0000000000000000000001".to_string());
        let signer = Signer::hmac_sha256(&secret);
        for (path, query, expected) in [
            (
                POSITIONS.path,
                "category=USDT-FUTURES",
                "OTWFEjSbJ41xSQrjEOndw0UPeWwUKVZlIymqF9S5v+s=",
            ),
            (
                ASSETS.path,
                "",
                "NqvpVLAdooflc+szxRfoHE1o6Gu7yra6ld8TVjxpkr4=",
            ),
        ] {
            let text = text_to_sign("1798550000000", path, query);
            assert_eq!(signer.sign(&text).to_base64(), expected);
        }
    }

    #[test]
    fn codes_are_sorted_by_what_helps() {
        let of = |code| refusal("/x", 200, code);
        assert!(matches!(of("40009"), ApiError::Key { .. }));
        assert!(matches!(of("25245"), ApiError::Key { .. }));
        assert!(matches!(of("40008"), ApiError::Time { .. }));
        assert!(matches!(of("30006"), ApiError::TooMany { .. }));
        assert!(matches!(of("40014"), ApiError::Denied { .. }));
        assert!(matches!(of("40115"), ApiError::Moving { .. }));
        assert!(matches!(of("25100"), ApiError::NoSymbol { .. }));
        assert!(matches!(of("45001"), ApiError::Failed { .. }));
        assert!(matches!(refusal("/x", 429, "1"), ApiError::TooMany { .. }));
        let odd = of("HIDDEN 7000000001").to_string();
        assert!(odd.ends_with("code unknown"), "{odd}");
    }

    #[test]
    fn only_the_demo_has_the_header_and_a_host_of_its_own() {
        assert_eq!(Net::of(Network::Mainnet).unwrap(), Net::Mainnet);
        assert!(Net::of(Network::Testnet).is_err());
        assert!(Net::Demo.stream_url().contains("wspap."));
        assert!(!Net::Mainnet.stream_url().contains("pap"));
    }

    #[tokio::test(start_paused = true)]
    async fn the_pauses_grow_and_start_again_after_calm() {
        let throttle = Throttle::default();
        for seconds in [30, 60, 120, 240, 300, 300] {
            tokio::time::advance(Duration::from_millis(1)).await;
            let sent = Instant::now();
            tokio::time::advance(Duration::from_secs(1)).await;
            assert_eq!(throttle.refused(sent).as_secs(), seconds);
            // Another one that was on its way counts with it.
            assert_eq!(throttle.refused(sent).as_secs(), seconds);
        }
        tokio::time::advance(CALM).await;
        assert_eq!(throttle.refused(Instant::now()).as_secs(), 30);
    }
}
