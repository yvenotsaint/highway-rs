//! A new connection: the time, the login, the proof that the key can only read, and whose
//! account it is. Nothing of the account is published before all of it has passed.

use std::sync::Arc;
use std::time::Duration;

use hw_accounts::Account;
use hw_crypto_priv::{Budget, Credentials};
use log::warn;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::access::{check_account, check_keys, check_login, Refused};
use crate::api::{Method, Shared, HEARTBEAT_SECONDS};
use crate::client::{end_of, lost, Answer, Conn, End};

/// Above this difference to the exchange's clock, say so once per login.
const NOTABLE_MS: u64 = 1_000;

/// One login of the settings.
pub(crate) struct Api {
    pub(crate) name: String,
    pub(crate) shared: Arc<Shared>,
    pub(crate) credentials: Credentials,
    /// Of all calls of this login over its websocket.
    pub(crate) budget: Budget,
}

impl Api {
    /// A key must be bound to addresses, except on the testnet and where the settings say so.
    pub(crate) fn needs_address(&self) -> bool {
        !self.shared.is_testnet() && !self.shared.settings.allows_unbound_key
    }

    /// Whether the key is still unable to change anything.
    pub(crate) fn check_keys(&self, result: &RawValue) -> Result<(), Refused> {
        let now = self.shared.clock.now_ms().unwrap_or(0);
        let id = self.credentials.key().expose();
        if check_keys(result, id, self.needs_address(), now)? {
            warn!("[{}] the key expires within 30 days", self.name);
        }
        Ok(())
    }

    /// Take the time of the exchange from the answer of `public/get_time`.
    pub(crate) fn set_time(&self, result: &RawValue, sent: Instant) -> Result<(), End> {
        let time = result.get().parse().ok();
        let time = time.ok_or_else(|| lost("public/get_time: no time"))?;
        let ahead = self.shared.clock.set(time, sent, Instant::now());
        let ahead = ahead.map_err(|problem| End::Lost(problem.to_string()))?;
        if ahead.unsigned_abs() > NOTABLE_MS {
            let name = &self.name;
            warn!("[{name}] the clock of this computer is {ahead} ms ahead; it is not used");
        }
        Ok(())
    }
}

/// A connection that has passed every check.
pub(crate) struct Ready {
    pub(crate) conn: Conn,
    pub(crate) account: Account,
    /// The number of the account, as digits.
    pub(crate) uid: String,
    pub(crate) is_main: bool,
    /// How long the token lives.
    pub(crate) lifetime: Duration,
}

/// The calls of a login, one after the other.
struct Dial<'a> {
    api: &'a Api,
    conn: Conn,
    id: u64,
    patience: Duration,
}

impl Dial<'_> {
    async fn call(
        &mut self,
        method: Method,
        params: Value,
    ) -> Result<(Box<RawValue>, Answer, Instant), End> {
        self.id = self.id.saturating_add(1);
        let call = self
            .conn
            .call(&self.api.budget, self.id, method, params, self.patience);
        let (answer, sent) = call.await?;
        match &answer.result {
            Ok(result) => Ok((result.clone(), answer, sent)),
            Err(error) => Err(end_of(method, error).unwrap_or_else(|| {
                End::Lost(format!("{} failed with code {}", method.name(), error.code))
            })),
        }
    }

    /// Log in and prove that the key can only read.
    async fn prove(&mut self) -> Result<Duration, End> {
        let (time, _, sent) = self.call(Method::GetTime, json!({})).await?;
        self.api.set_time(&time, sent)?;
        let now = self.api.shared.clock.now_ms();
        let now = now.map_err(|problem| End::Lost(problem.to_string()))?;
        let params = self.api.shared.auth(&self.api.credentials, now);
        let (auth, ..) = self.call(Method::Auth, params).await?;
        let login = check_login(&auth).map_err(refused)?;
        let (keys, ..) = self.call(Method::ListApiKeys, json!({})).await?;
        self.api.check_keys(&keys).map_err(refused)?;
        Ok(login.lifetime)
    }
}

fn refused(problem: Refused) -> End {
    End::Refused(problem.to_string())
}

/// Connect, log in and check. `patience` is for each answer.
pub(crate) async fn dial(api: Arc<Api>, patience: Duration) -> Result<Ready, End> {
    // Without room for the calls of a login, a new connection would only sit there.
    while let Some(wait) = api.budget.paused_for() {
        tokio::time::sleep(wait).await;
    }
    api.shared.connect_turn().await;
    let conn = Conn::open(api.shared.url()).await?;
    let mut dial = Dial {
        api: &api,
        conn,
        id: 0,
        patience,
    };
    let lifetime = dial.prove().await?;
    let params = json!({"extended": true});
    let (who, answer, _) = dial.call(Method::GetAccountSummaries, params).await?;
    let is_testnet = api.shared.is_testnet();
    let who = check_account(&who, answer.testnet, is_testnet).map_err(refused)?;
    let claimed = api.shared.directory.claim(&api.name, &who.uid);
    let account = claimed.map_err(|problem| End::Refused(problem.to_string()))?;
    let account = account.clone();
    let beat = json!({"interval": HEARTBEAT_SECONDS});
    dial.call(Method::SetHeartbeat, beat).await?;
    let ready = dial.conn;
    load_instruments(&api).await?;
    Ok(Ready {
        conn: ready,
        account,
        uid: who.uid,
        is_main: who.is_main,
        lifetime,
    })
}

/// Without the list no position can be read.
async fn load_instruments(api: &Api) -> Result<(), End> {
    let shared = &api.shared;
    if let Err(problem) = shared.instruments.refresh(&shared.lists).await {
        warn!("[{}] {problem}", api.name);
    }
    let has_list = shared.instruments.is_loaded();
    has_list
        .then_some(())
        .ok_or_else(|| lost("there is no list of instruments yet"))
}
