//! What the program asks Deribit, and what all logins share.
//!
//! Everything about an account goes over one websocket as JSON-RPC. [`Method`] is the whole list
//! of what can be sent there, and there is no way to send another name. All of it reads; only
//! the login, the heartbeat and the subscription change something about the connection itself.

use std::hash::{BuildHasher, RandomState};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::bail;
use hw_crypto::Network;
use hw_crypto_priv::{
    Budget, Credentials, Directory, Exchange, ExchangeClock, Host, KeyKind, Rest, RestError,
    Settings,
};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::instruments::Instruments;

pub(crate) const EXCHANGE: Exchange = Exchange {
    name: "deribit",
    account_mark: "DB_",
    regions: &["global"],
    has_passphrase: false,
    has_ed25519: true,
};

/// Every group is named, because a group that is not asked for comes with the rights of the key.
pub(crate) const SCOPE: &str =
    "connection account:read trade:read wallet:none block_trade:none block_rfq:none";
/// In seconds. The server ends a connection that says nothing for twice as long.
pub(crate) const HEARTBEAT_SECONDS: u32 = 30;

/// Everything that can be sent over the websocket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    GetTime,
    Auth,
    SetHeartbeat,
    Test,
    ListApiKeys,
    GetAccountSummaries,
    GetAccountSummary,
    GetPositions,
    GetUserLocks,
    Subscribe,
}

impl Method {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::GetTime => "public/get_time",
            Self::Auth => "public/auth",
            Self::SetHeartbeat => "public/set_heartbeat",
            Self::Test => "public/test",
            Self::ListApiKeys => "private/list_api_keys",
            Self::GetAccountSummaries => "private/get_account_summaries",
            Self::GetAccountSummary => "private/get_account_summary",
            Self::GetPositions => "private/get_positions",
            Self::GetUserLocks => "private/get_user_locks",
            Self::Subscribe => "private/subscribe",
        }
    }
}

/// Credits: every call here costs 500, and an account gets 10,000 in a second.
pub(crate) const CALL_WEIGHT: u32 = 500;
/// 20 calls in a second for each login: the exchange counts them for each (sub)account.
const CREDITS: NonZeroU32 = match NonZeroU32::new(100_000) {
    Some(count) => count,
    None => NonZeroU32::MIN,
};
pub(crate) const WINDOW: Duration = Duration::from_secs(10);
/// The list of instruments has limits of its own.
const LISTS: NonZeroU32 = match NonZeroU32::new(4) {
    Some(count) => count,
    None => NonZeroU32::MIN,
};
/// Deribit takes 32 connections from one address. They are opened one after another.
const CONNECT_GAP: Duration = Duration::from_millis(500);

/// Deribit takes 32 connections from one address, and a new token needs one more for a moment.
const MOST_LOGINS: usize = 31;

/// `Some` if so many logins cannot all keep their connections.
pub(crate) fn connection_warning(logins: usize) -> Option<String> {
    (logins > MOST_LOGINS).then(|| {
        format!(
            "{logins} logins: Deribit takes 32 connections from one address, and a renewal \
             needs one more; at most {MOST_LOGINS} logins can do that"
        )
    })
}

/// What all logins have together.
pub(crate) struct Shared {
    pub(crate) settings: Settings,
    pub(crate) directory: Directory,
    pub(crate) clock: ExchangeClock,
    /// The request limit of each login.
    pub(crate) credits: NonZeroU32,
    pub(crate) instruments: Instruments,
    pub(crate) lists: Rest,
    url: String,
    connect_turn: tokio::sync::Mutex<Instant>,
    connect_gap: Duration,
    nonces: AtomicU64,
}

impl Shared {
    pub(crate) fn new(settings: Settings, directory: Directory) -> anyhow::Result<Self> {
        let (url, host) = match settings.network {
            Network::Mainnet => (
                "wss://www.deribit.com/ws/api/v2",
                Host::Exchange("www.deribit.com"),
            ),
            Network::Testnet => (
                "wss://test.deribit.com/ws/api/v2",
                Host::Exchange("test.deribit.com"),
            ),
            Network::Demo => bail!("Deribit has no demo network; use network = \"testnet\""),
        };
        Ok(Self {
            settings,
            directory,
            clock: ExchangeClock::default(),
            credits: CREDITS,
            instruments: Instruments::default(),
            lists: list_client(host)?,
            url: url.to_string(),
            connect_turn: tokio::sync::Mutex::new(Instant::now()),
            connect_gap: CONNECT_GAP,
            nonces: AtomicU64::new(0),
        })
    }

    #[cfg(test)]
    pub(crate) fn at(mut self, lists: Host, socket: std::net::SocketAddr) -> Self {
        self.lists = list_client(lists).unwrap();
        self.url = format!("ws://{socket}/ws/api/v2");
        self.connect_gap = Duration::ZERO;
        // Tests ask far more often than the program does.
        self.credits = NonZeroU32::MAX;
        self
    }

    /// A limit for the calls of one login.
    pub(crate) fn login_budget(&self) -> Budget {
        Budget::new(self.credits, WINDOW)
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn is_testnet(&self) -> bool {
        self.settings.network == Network::Testnet
    }

    /// Wait for the turn of a new connection.
    pub(crate) async fn connect_turn(&self) {
        let mut next = self.connect_turn.lock().await;
        let at = (*next).max(Instant::now());
        *next = at.checked_add(self.connect_gap).unwrap_or(at);
        drop(next);
        tokio::time::sleep_until(at).await;
    }

    /// A text that has not been used before, also not by another run of the program.
    fn nonce(&self) -> String {
        // ORDERING: only the number has to be a new one.
        let number = self.nonces.fetch_add(1, Ordering::Relaxed);
        let random = RandomState::new().hash_one(number);
        format!("{random:016x}{number:x}")
    }

    /// The parameters of `public/auth`, signed at `time_ms` of the exchange.
    pub(crate) fn auth(&self, credentials: &Credentials, time_ms: u64) -> Value {
        auth_params(credentials, time_ms, &self.nonce())
    }
}

fn list_client(host: Host) -> Result<Rest, RestError> {
    let budget = Arc::new(Budget::new(LISTS, WINDOW));
    Rest::new(host, budget, &[])
}

/// The login by signature, so that the secret is never sent.
fn auth_params(credentials: &Credentials, time_ms: u64, nonce: &str) -> Value {
    let signature = credentials.signer().sign(&text_to_sign(time_ms, nonce));
    let signature = match credentials.signer().kind() {
        KeyKind::HmacSha256 => signature.to_hex(),
        KeyKind::Ed25519 => signature.to_base64_url(),
    };
    json!({
        "grant_type": "client_signature",
        "client_id": credentials.key().expose(),
        "timestamp": time_ms,
        "nonce": nonce,
        "data": "",
        "signature": signature,
        "scope": SCOPE,
    })
}

/// Time, nonce and empty data, each followed by a line feed except the last.
fn text_to_sign(time_ms: u64, nonce: &str) -> String {
    format!("{time_ms}\n{nonce}\n")
}

/// What an error code asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Try again with the next regular call.
    Count,
    /// The connection is not logged in any more.
    Reconnect,
    /// The key is wrong. Asking again soon is of no use.
    Refused,
    /// The clock, the nonce or the address: one new login, then as [`Action::Refused`].
    Unauthorized,
    /// The key may have fewer or other rights now: check them again.
    Rights,
    Maintenance,
    MethodOff,
    Locked,
    TooMany,
    /// A mistake of this program.
    OurFault,
}

pub(crate) fn action(code: i64) -> Action {
    match code {
        10000 => Action::Reconnect,
        13004 | 14071 => Action::Refused,
        13009 => Action::Unauthorized,
        13021 | 13403 | 11042 => Action::Rights,
        11051 => Action::Maintenance,
        13025 | 13503 => Action::MethodOff,
        11098 => Action::Locked,
        10028 | 10066 => Action::TooMany,
        -32602 | 13020 | 14049 => Action::OurFault,
        _ => Action::Count,
    }
}

#[cfg(test)]
mod tests {
    use hw_crypto_priv::{KeySource, Signer};

    use super::*;

    #[test]
    fn more_than_31_logins_are_too_many_to_renew() {
        assert_eq!(connection_warning(31), None);
        let warning = connection_warning(32).unwrap();
        assert!(warning.contains("32 logins") && warning.contains("31"));
        let example = include_str!("../../../deploy/hw-adapter-deribit-priv.example.toml");
        assert!(example.contains("31"));
    }

    #[test]
    fn the_program_only_reads() {
        // Exactly the methods of the specification.
        let all = [
            Method::GetTime,
            Method::Auth,
            Method::SetHeartbeat,
            Method::Test,
            Method::ListApiKeys,
            Method::GetAccountSummaries,
            Method::GetAccountSummary,
            Method::GetPositions,
            Method::GetUserLocks,
            Method::Subscribe,
        ];
        assert_eq!(
            all.map(Method::name),
            [
                "public/get_time",
                "public/auth",
                "public/set_heartbeat",
                "public/test",
                "private/list_api_keys",
                "private/get_account_summaries",
                "private/get_account_summary",
                "private/get_positions",
                "private/get_user_locks",
                "private/subscribe",
            ]
        );
        assert_eq!(
            crate::instruments::INSTRUMENTS.path,
            "/api/v2/public/get_instruments"
        );
    }

    #[test]
    fn a_login_is_signed_like_in_the_specification() {
        let secret = hw_crypto_priv::Secret::from("INVENTED-SECRET-0001".to_string());
        let text = text_to_sign(1_798_560_000_000, "k3v9q2xw");
        assert_eq!(text, "1798560000000\nk3v9q2xw\n");
        assert_eq!(
            Signer::hmac_sha256(&secret).sign(&text).to_hex(),
            "b03cdfd29bc3683664270833f8f32491878d7eac1387c059bd8ff1597c02c3d8"
        );
    }

    #[test]
    fn the_login_sends_no_secret() {
        let folder = crate::tests::Folder::new();
        let source = KeySource::File(folder.write(
            "key.toml",
            "key = \"HIDDEN-ID\"\nsecret = \"INVENTED-SECRET-0001\"\n",
        ));
        let credentials = Credentials::load(&source, &EXCHANGE).unwrap();
        let params = auth_params(&credentials, 1_798_560_000_000, "k3v9q2xw");
        assert_eq!(params["grant_type"], "client_signature");
        assert_eq!(
            params["signature"],
            "b03cdfd29bc3683664270833f8f32491878d7eac1387c059bd8ff1597c02c3d8"
        );
        assert_eq!(params["scope"], SCOPE);
        assert!(!params.to_string().contains("INVENTED-SECRET"));
    }

    #[test]
    fn codes_are_sorted_by_what_helps() {
        for (code, expected) in [
            (10000, Action::Reconnect),
            (13004, Action::Refused),
            (14071, Action::Refused),
            (13009, Action::Unauthorized),
            (13403, Action::Rights),
            (11051, Action::Maintenance),
            (13503, Action::MethodOff),
            (11098, Action::Locked),
            (10028, Action::TooMany),
            (-32602, Action::OurFault),
            (10041, Action::Count),
            (10040, Action::Count),
            (11094, Action::Count),
            (99999, Action::Count),
        ] {
            assert_eq!(action(code), expected, "{code}");
        }
    }
}
