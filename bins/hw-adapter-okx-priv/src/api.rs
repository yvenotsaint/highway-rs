//! What the program asks OKX, and what the answers say.

use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::bail;
use hw_crypto::ws::ConnectPace;
use hw_crypto::Network;
use hw_crypto_priv::{
    Answer, Budget, Call, ClockError, Credentials, Directory, Exchange, ExchangeClock, Host, Login,
    Request, Rest, RestError, Secret, Settings,
};
use log::warn;
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;
use time::OffsetDateTime;
use tokio::time::Instant;

use crate::instruments::{InstrumentId, Instruments};
use crate::rows::Lookup;

pub(crate) const EXCHANGE: Exchange = Exchange {
    name: "okx",
    account_mark: "OK_",
    regions: &["global", "eea", "us"],
    has_passphrase: true,
    has_ed25519: false,
};

const fn call(path: &'static str) -> Call {
    Call { path, weight: 1 }
}

const TIME: Call = call("/api/v5/public/time");
pub(crate) const INSTRUMENTS: Call = call("/api/v5/public/instruments");
pub(crate) const CONFIG: Call = call("/api/v5/account/config");
pub(crate) const POSITIONS: Call = call("/api/v5/account/positions");
pub(crate) const BALANCE: Call = call("/api/v5/account/balance");
pub(crate) const FUNDING: Call = call("/api/v5/asset/balances");

/// Everything that the program can ask. All of it only reads.
#[cfg(test)]
pub(crate) const CALLS: [Call; 6] = [TIME, INSTRUMENTS, CONFIG, POSITIONS, BALANCE, FUNDING];

/// The limits of OKX are higher, and separate for each call: 5 requests in 2 seconds are the
/// fewest. The private ones hold for each account, the public ones for our address.
const REQUESTS: NonZeroU32 = match NonZeroU32::new(20) {
    Some(count) => count,
    None => NonZeroU32::MIN,
};
const WINDOW: Duration = Duration::from_secs(10);
/// After the exchange has said that there were too many.
const LEAST_PAUSE: Duration = Duration::from_secs(2);

const MEASURE_INTERVAL: Duration = Duration::from_secs(300);
/// After a failure, and also if the exchange does not accept the time.
const MEASURE_RETRY: Duration = Duration::from_secs(10);
/// OKX refuses a request whose time is 30 s off.
const NOTABLE_MS: u64 = 5_000;

/// Nothing goes out for so long after the address was banned, or longer if the answer says so.
const BAN_PAUSE: Duration = Duration::from_secs(60);

/// OKX takes 3 new connections in a second from one address, also those for public data.
const CONNECT_GAP: Duration = Duration::from_millis(500);

/// Why there is no data. No text has anything that the exchange wrote, except its code.
#[derive(Debug, Error)]
pub(crate) enum ApiError {
    #[error(transparent)]
    Rest(#[from] RestError),
    #[error("the time of the exchange is not known: {0}")]
    Clock(#[from] ClockError),
    /// Asking again soon is of no use.
    #[error("{path}: OKX does not accept this key here, code {code}")]
    Key { path: &'static str, code: String },
    /// The key is known, but may not use this call.
    #[error("{path}: the key has no right for this call, code {code}")]
    Denied { path: &'static str, code: String },
    /// Not an answer of OKX itself, and about our address, not about a key.
    #[error("{path}: this address is refused with status 403")]
    Banned { path: &'static str },
    #[error("{path}: OKX does not accept the time of the request, code {code}")]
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
    pub(crate) data: Vec<Value>,
    pub(crate) asked: Instant,
    /// The same in the time of the exchange, in milliseconds since 1970.
    pub(crate) asked_ms: u64,
}

#[derive(Deserialize)]
struct Envelope {
    code: String,
    data: Option<Vec<Value>>,
}

/// What all logins have together.
pub(crate) struct Shared {
    pub(crate) settings: Settings,
    pub(crate) directory: Directory,
    pub(crate) instruments: Instruments,
    /// Known to all logins, unlike the limits of an account.
    ban: Ban,
    /// Keeps the starts of all streams apart.
    pub(crate) connects: ConnectPace,
    clock: Clock,
    /// Instead of the hosts of the exchange, for tests.
    host: Option<Host>,
    stream_url: Option<String>,
}

impl Shared {
    pub(crate) fn new(settings: Settings, directory: Directory) -> anyhow::Result<Self> {
        if settings.network == Network::Testnet {
            bail!("OKX has no testnet; use network = \"demo\"");
        }
        Ok(Self {
            settings,
            directory,
            instruments: Instruments::default(),
            connects: ConnectPace::new(CONNECT_GAP),
            ban: Ban::default(),
            clock: Clock::new(),
            host: None,
            stream_url: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn at(mut self, host: Host, stream: std::net::SocketAddr) -> Self {
        self.host = Some(host);
        self.stream_url = Some(format!("ws://{stream}/ws/v5/private"));
        self.connects = ConnectPace::new(Duration::ZERO);
        self
    }

    pub(crate) fn is_demo(&self) -> bool {
        self.settings.network.is_sandbox()
    }
}

/// The host for a key that was made on the site of `region`. It knows no other key.
fn host_of(region: &str) -> Host {
    Host::Exchange(match region {
        "eea" => "eea.okx.com",
        "us" => "us.okx.com",
        _ => "openapi.okx.com",
    })
}

/// Where the stream is. The demo has hosts of its own.
fn stream_url_of(region: &str, is_demo: bool) -> String {
    let host = match (region, is_demo) {
        ("eea", false) => "wseea.okx.com",
        ("eea", true) => "wseeapap.okx.com",
        ("us", false) => "wsus.okx.com",
        ("us", true) => "wsuspap.okx.com",
        (_, false) => "ws.okx.com",
        (_, true) => "wspap.okx.com",
    };
    // Without a port: OKX ends 8443.
    format!("wss://{host}/ws/v5/private")
}

/// The requests of one login.
pub(crate) struct Api {
    pub(crate) name: String,
    pub(crate) shared: Arc<Shared>,
    credentials: Credentials,
    stream_url: String,
    private: Rest,
    public: Rest,
}

impl Api {
    pub(crate) fn new(
        shared: Arc<Shared>,
        login: &Login,
        credentials: Credentials,
    ) -> Result<Self, RestError> {
        let host = shared.host.unwrap_or_else(|| host_of(login.region));
        let rest = |budget| Rest::new(host, budget, &[]);
        let stream_url = shared.stream_url.clone();
        let stream_url =
            stream_url.unwrap_or_else(|| stream_url_of(login.region, shared.is_demo()));
        Ok(Self {
            name: login.name.clone(),
            credentials,
            stream_url,
            private: rest(Arc::new(Budget::new(REQUESTS, WINDOW)))?,
            public: rest(Arc::clone(&shared.clock.budget))?,
            shared,
        })
    }

    pub(crate) fn stream_url(&self) -> &str {
        &self.stream_url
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
    pub(crate) fn distrust_time(&self) {
        self.shared.clock.distrust();
    }

    async fn measure(&self) -> Result<(), ApiError> {
        let shared = &self.shared;
        shared.clock.measure(&self.public, &shared.ban).await
    }

    /// Get what [`Api::lookup`] needs for these instruments.
    pub(crate) async fn learn(&self, needed: &BTreeSet<InstrumentId>) {
        let shared = &self.shared;
        let instruments = &shared.instruments;
        instruments.learn(&self.public, &shared.ban, needed).await;
    }

    pub(crate) fn lookup<T>(&self, work: impl FnOnce(&Lookup<'_>) -> T) -> T {
        work(&Lookup {
            instrument: &|id| self.shared.instruments.get(id),
            places: &|coin| self.shared.settings.places(coin),
        })
    }

    /// How much of the limit is used.
    pub(crate) fn used_percent(&self) -> u32 {
        self.private.budget().used_percent()
    }

    /// Ask for something of the account.
    pub(crate) async fn ask(&self, call: &Call) -> Result<Reply, ApiError> {
        self.shared.ban.wait().await;
        self.measure().await?;
        let mut asked_ms = 0;
        let sign = || {
            asked_ms = self.shared.clock.time.now_ms().unwrap_or(0);
            self.sign(call, asked_ms)
        };
        let answer = self.private.get(call, sign).await?;
        let result = read(call.path, &answer).map(|data| Reply {
            data,
            asked: answer.sent,
            asked_ms,
        });
        match &result {
            Err(ApiError::TooMany { .. }) => {
                self.private.budget().pause(answer.sent, LEAST_PAUSE);
            }
            Err(ApiError::Time { .. }) => self.shared.clock.distrust(),
            Err(ApiError::Banned { .. }) => self.shared.ban.hit(&answer),
            Ok(_) | Err(_) => {}
        }
        result
    }

    fn sign(&self, call: &Call, now: u64) -> Result<Request, RestError> {
        let time = iso_time(now);
        let signature = self.credentials.signer().sign(&text_to_sign(&time, call));
        let passphrase = self.credentials.passphrase().map_or("", Secret::expose);
        let request = Request::default()
            .header("OK-ACCESS-KEY", self.credentials.key().expose())?
            .header("OK-ACCESS-PASSPHRASE", passphrase)?
            .header("OK-ACCESS-TIMESTAMP", &time)?
            .header("OK-ACCESS-SIGN", &signature.to_base64())?;
        if self.shared.is_demo() {
            return request.header("x-simulated-trading", "1");
        }
        Ok(request)
    }
}

/// Ask for something that everybody can see.
pub(crate) async fn ask_public(
    rest: &Rest,
    ban: &Ban,
    call: &Call,
    query: &str,
) -> Result<Vec<Value>, ApiError> {
    ban.wait().await;
    let answer = rest.get(call, || Ok(Request::new(query))).await?;
    let result = read(call.path, &answer);
    if matches!(result, Err(ApiError::Banned { .. })) {
        ban.hit(&answer);
    }
    if matches!(result, Err(ApiError::TooMany { .. })) {
        rest.budget().pause(answer.sent, LEAST_PAUSE);
    }
    result
}

fn text_to_sign(time: &str, call: &Call) -> String {
    format!("{time}GET{}", call.path)
}

/// Such as `2026-12-29T12:00:00.000Z`.
fn iso_time(ms: u64) -> String {
    let since_1970 = Duration::from_millis(ms);
    let time = OffsetDateTime::UNIX_EPOCH
        .checked_add(time::Duration::try_from(since_1970).unwrap_or_default())
        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
    let (year, month, day) = time.to_calendar_date();
    let (hour, minute, second, milli) = time.to_hms_milli();
    let month = u8::from(month);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milli:03}Z")
}

/// Refusals come with status 200 too, so the code in the body decides.
fn read(path: &'static str, answer: &Answer) -> Result<Vec<Value>, ApiError> {
    let status = answer.status;
    let Ok(Envelope { code, data }) = serde_json::from_slice(&answer.body) else {
        return Err(match status {
            // Not from the program that answers requests, but from something before it.
            403 => ApiError::Banned { path },
            401 => ApiError::Key {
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
    if status == 200 && code == "0" {
        return data.ok_or(ApiError::Unreadable { path, status });
    }
    Err(refusal(path, status, &code))
}

fn refusal(path: &'static str, status: u16, code: &str) -> ApiError {
    // It goes into the log.
    let is_code = code.len() <= 8 && code.bytes().all(|byte| byte.is_ascii_digit());
    let code = if is_code { code } else { "unknown" }.to_string();
    match code.as_str() {
        "50102" | "50112" => ApiError::Time { path, code },
        "50011" | "50040" => ApiError::TooMany { path, code },
        "50030" | "50035" | "50041" | "50114" | "50120" => ApiError::Denied { path, code },
        "50007" | "50008" | "50012" | "50100" | "50101" | "50105" | "50110" | "50111" | "50113"
        | "50119" | "50121" | "51024" => ApiError::Key { path, code },
        _ => ApiError::Failed { path, status, code },
    }
}

/// An address that is refused is refused for every key.
#[derive(Default)]
pub(crate) struct Ban {
    until: Mutex<Option<Instant>>,
}

impl Ban {
    fn until(&self) -> Option<Instant> {
        *self.until.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_active(&self) -> bool {
        self.until().is_some_and(|until| until > Instant::now())
    }

    /// It can be given up at any time.
    async fn wait(&self) {
        while let Some(until) = self.until().filter(|until| *until > Instant::now()) {
            // It can be extended in the meantime.
            tokio::time::sleep_until(until).await;
        }
    }

    fn hit(&self, answer: &Answer) {
        let demanded = answer.header("retry-after");
        let demanded = demanded.and_then(|seconds| seconds.trim().parse().ok());
        let pause = demanded
            .map_or(BAN_PAUSE, Duration::from_secs)
            .max(BAN_PAUSE);
        let until = later(Instant::now(), pause);
        let mut last = self.until.lock().unwrap_or_else(PoisonError::into_inner);
        if last.is_none_or(|last| last <= Instant::now()) {
            warn!("[okx-priv] this address is refused; all logins wait");
        }
        *last = (*last).max(Some(until));
    }
}

/// The time of the exchange, for all logins.
struct Clock {
    time: ExchangeClock,
    /// Held by the one login that asks for the time.
    turn: tokio::sync::Mutex<()>,
    /// When it was asked last, and when to ask again.
    plan: Mutex<Plan>,
    /// Of all public requests.
    budget: Arc<Budget>,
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
            turn: tokio::sync::Mutex::default(),
            plan: Mutex::new(Plan { asked: None, due }),
            budget: Arc::new(Budget::new(REQUESTS, WINDOW)),
        }
    }

    fn plan(&self) -> MutexGuard<'_, Plan> {
        self.plan.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ask for the time if that is due. The time is known afterwards. Only before the first
    /// measurement do the logins wait for each other: later the last one is good enough, and a
    /// pause of the call holds nobody.
    async fn measure(&self, public: &Rest, ban: &Ban) -> Result<(), ApiError> {
        let _turn = if self.time.now_ms().is_ok() {
            if public.budget().paused_for().is_some() || ban.is_active() {
                return Ok(());
            }
            let Ok(turn) = self.turn.try_lock() else {
                return Ok(());
            };
            turn
        } else {
            self.turn.lock().await
        };
        let now = Instant::now();
        if self.plan().due > now && self.time.now_ms().is_ok() {
            return Ok(());
        }
        *self.plan() = Plan {
            asked: Some(now),
            due: later(now, MEASURE_RETRY),
        };
        match self.ask(public, ban).await {
            Ok(()) => self.plan().due = later(now, MEASURE_INTERVAL),
            // The last measurement is still good enough.
            Err(problem) if self.time.now_ms().is_ok() => {
                warn!("[okx-priv] cannot ask for the time: {problem}");
            }
            Err(problem) => return Err(problem),
        }
        Ok(())
    }

    async fn ask(&self, public: &Rest, ban: &Ban) -> Result<(), ApiError> {
        ban.wait().await;
        let answer = public.get(&TIME, || Ok(Request::default())).await?;
        let (path, status) = (TIME.path, answer.status);
        let data = read(path, &answer).inspect_err(|problem| {
            if matches!(problem, ApiError::Banned { .. }) {
                ban.hit(&answer);
            }
        })?;
        let time = data.first().and_then(|row| row.get("ts")?.as_str());
        let time = time.and_then(|time| time.parse().ok());
        let time = time.ok_or(ApiError::Unreadable { path, status })?;
        let ahead = self.time.set(time, answer.sent, answer.received)?;
        if ahead.unsigned_abs() > NOTABLE_MS {
            warn!("[okx-priv] the clock of this computer is {ahead} ms ahead; it is not used");
        }
        Ok(())
    }

    /// The exchange has refused a time. Ask for it again, but not for every refusal.
    fn distrust(&self) {
        let mut plan = self.plan();
        let now = Instant::now();
        let earliest = plan.asked.map_or(now, |asked| later(asked, MEASURE_RETRY));
        plan.due = plan.due.min(earliest);
    }
}

fn later(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

#[cfg(test)]
impl Clock {
    /// The next request asks for the time again.
    fn expire(&self) {
        self.plan().due = Instant::now();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::World;

    /// The two logins of one program.
    fn logins(world: &World) -> Vec<Api> {
        let shared = Arc::new(world.shared("mainnet", [true, true]));
        let api = |login: &Login| {
            let credentials = Credentials::load(&login.key, &EXCHANGE).unwrap();
            Api::new(Arc::clone(&shared), login, credentials).unwrap()
        };
        shared.settings.logins.iter().map(api).collect()
    }

    const SOON: Duration = Duration::from_secs(5);

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pause_of_the_time_call_does_not_hold_the_other_logins() {
        let world = World::new().await;
        let apis = logins(&world);
        let [first, second] = [&apis[0], &apis[1]];
        first.ask(&CONFIG).await.unwrap();
        first.public.budget().pause(Instant::now(), 6 * SOON);
        first.shared.clock.expire();
        let both = async {
            tokio::select! {
                _ = first.ask(&CONFIG) => second.ask(&CONFIG).await,
                reply = async {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    second.ask(&CONFIG).await
                } => reply,
            }
        };
        assert!(tokio::time::timeout(SOON, both).await.unwrap().is_ok());
    }

    /// ASSUMED: a 403 without the usual body comes from a protection before OKX, and holds for
    /// the address.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_ban_of_the_address_is_known_to_all_logins() {
        let world = World::new().await;
        let apis = logins(&world);
        apis[1].ask(&CONFIG).await.unwrap();
        let banned = banned_reply();
        world.change(|okx| okx.instead = Some((CONFIG.path, 0, banned)));
        assert!(apis[0].ask(&CONFIG).await.is_err());
        let asked = world.asked(&CONFIG);
        let other = tokio::time::timeout(Duration::from_millis(300), apis[1].ask(&CONFIG));
        assert!(other.await.is_err());
        assert_eq!(world.asked(&CONFIG), asked);
    }

    fn banned_reply() -> hw_crypto_priv::test_support::Reply {
        hw_crypto_priv::test_support::Reply {
            status: 403,
            body: "<html>".to_string(),
        }
    }

    /// An answer says nothing about what has happened after its question.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_time_of_an_answer_is_that_of_its_question() {
        const DELAY: Duration = Duration::from_millis(300);
        let world = World::new().await;
        let apis = logins(&world);
        apis[0].ask(&CONFIG).await.unwrap();
        world.change(|okx| okx.delay = DELAY);
        let reply = apis[0].ask(&CONFIG).await.unwrap();
        assert!(reply.asked.elapsed() >= DELAY);
    }

    #[test]
    fn the_program_only_reads() {
        // Exactly the paths of the specification.
        assert_eq!(
            CALLS.map(|call| call.path),
            [
                "/api/v5/public/time",
                "/api/v5/public/instruments",
                "/api/v5/account/config",
                "/api/v5/account/positions",
                "/api/v5/account/balance",
                "/api/v5/asset/balances",
            ]
        );
    }

    #[test]
    fn times_and_signed_texts_have_the_form_of_the_exchange() {
        assert_eq!(iso_time(1_798_545_600_000), "2026-12-29T12:00:00.000Z");
        assert_eq!(iso_time(1_709_164_800_007), "2024-02-29T00:00:00.007Z");
        let text = text_to_sign("2026-12-29T12:00:00.000Z", &CONFIG);
        assert_eq!(text, "2026-12-29T12:00:00.000ZGET/api/v5/account/config");
    }

    #[test]
    fn every_region_has_hosts_of_its_own() {
        let mut urls = BTreeSet::new();
        for region in EXCHANGE.regions {
            for is_demo in [false, true] {
                let url = stream_url_of(region, is_demo);
                assert_eq!(url.contains("pap.okx.com"), is_demo, "{url}");
                assert!(!url.contains(":8443"));
                urls.insert(url);
            }
        }
        assert_eq!(urls.len(), 6);
    }

    /// A right that is missing for a call, against a key that is not accepted at all.
    #[test]
    fn a_missing_right_is_told_from_a_wrong_key() {
        let of = |code| refusal("/x", 200, code);
        for code in ["50030", "50035", "50041", "50114", "50120"] {
            assert!(matches!(of(code), ApiError::Denied { .. }), "{code}");
        }
        for code in ["50101", "50105", "50110", "50111", "50113", "50119"] {
            assert!(matches!(of(code), ApiError::Key { .. }), "{code}");
        }
    }

    #[test]
    fn codes_are_sorted_by_what_helps() {
        let of = |code| refusal("/x", 200, code);
        assert!(matches!(of("50111"), ApiError::Key { .. }));
        assert!(matches!(of("50102"), ApiError::Time { .. }));
        assert!(matches!(of("50011"), ApiError::TooMany { .. }));
        assert!(matches!(of("50001"), ApiError::Failed { .. }));
        let odd = of("HIDDEN 700000000000000001").to_string();
        assert!(odd.ends_with("code unknown"), "{odd}");
    }
}
