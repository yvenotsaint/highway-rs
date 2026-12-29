//! What the exchange says about the key and its account, before anything else is read.
//!
//! The scope of the login is only what was asked for. What the key may do at all is its
//! `max_scope`. Both must prove that nothing but reading is possible.

use std::net::IpAddr;
use std::time::Duration;

use serde::Deserialize;
use serde_json::value::RawValue;
use thiserror::Error;

/// Why a login may not start, or must stop.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum Refused {
    #[error("{0} is missing or cannot be read")]
    Unreadable(&'static str),
    #[error("the key must have account:read and trade:read, and no right to change anything")]
    Rights,
    #[error("the key is not in the list of keys, or is not enabled")]
    NoKey,
    #[error("the key has expired")]
    Expired,
    #[error("the key is valid from every address; bind it to ours, or set allow_unbound_key")]
    Unbound,
    #[error("an entry of the list of addresses is not understood")]
    Address,
    #[error("the account is neither a main account nor a subaccount")]
    AccountType,
    #[error("the exchange is not the network of the settings")]
    Network,
}

/// Words that a scope may have besides `expires:` and `ip:`.
const ALLOWED: [&str; 11] = [
    "connection",
    "mainaccount",
    "account:read",
    "trade:read",
    "wallet:read",
    "wallet:none",
    "block_trade:read",
    "block_trade:none",
    "block_rfq:read",
    "block_rfq:none",
    "custody:read",
];
const NEEDED: [&str; 2] = ["account:read", "trade:read"];
/// Warn so long before a key expires.
const WARN_BEFORE: Duration = Duration::from_secs(30 * 86_400);

fn is_allowed(word: &str) -> bool {
    let value = |start| {
        word.strip_prefix(start)
            .filter(|value: &&str| !value.is_empty())
    };
    let is_expiry = value("expires:").is_some_and(|v| v.bytes().all(|b| b.is_ascii_digit()));
    let is_address = value("ip:").is_some_and(|v| v.parse::<IpAddr>().is_ok());
    ALLOWED.contains(&word) || is_expiry || is_address
}

/// Both needed rights as whole words, and no unknown word. A right to write is unknown.
fn check_words(scope: &str) -> Result<(), Refused> {
    let has = |needed| scope.split_whitespace().any(|word| word == needed);
    let is_right = NEEDED.into_iter().all(has) && scope.split_whitespace().all(is_allowed);
    is_right.then_some(()).ok_or(Refused::Rights)
}

/// What a login has been given.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Login {
    /// How long the token lives.
    pub(crate) lifetime: Duration,
}

#[derive(Deserialize)]
struct Auth {
    scope: String,
    expires_in: u64,
}

/// The answer of `public/auth`.
pub(crate) fn check_login(result: &RawValue) -> Result<Login, Refused> {
    let auth: Auth = serde_json::from_str(result.get())
        .map_err(|_| Refused::Unreadable("public/auth: scope or expires_in"))?;
    check_words(&auth.scope)?;
    Ok(Login {
        lifetime: Duration::from_secs(auth.expires_in),
    })
}

#[derive(Deserialize)]
struct Key {
    client_id: String,
    enabled: Option<bool>,
    max_scope: Option<String>,
    ip_whitelist: Option<Vec<String>>,
    expired: Option<bool>,
    expiration_timestamp: Option<u64>,
}

/// The answer of `private/list_api_keys`. It lists all keys of the account; only ours is read.
/// `now_ms` is the time of the exchange. Returns whether the key expires soon.
pub(crate) fn check_keys(
    result: &RawValue,
    client_id: &str,
    needs_address: bool,
    now_ms: u64,
) -> Result<bool, Refused> {
    let unreadable = |_| Refused::Unreadable("private/list_api_keys");
    let rows: Vec<&RawValue> = serde_json::from_str(result.get()).map_err(unreadable)?;
    let ours = |raw: &&RawValue| {
        #[derive(Deserialize)]
        struct Id {
            client_id: String,
        }
        serde_json::from_str::<Id>(raw.get()).is_ok_and(|id| id.client_id == client_id)
    };
    let mut mine = rows.into_iter().filter(ours);
    let (Some(row), None) = (mine.next(), mine.next()) else {
        return Err(Refused::NoKey);
    };
    let key: Key = serde_json::from_str(row.get()).map_err(unreadable)?;
    check_key(&key, needs_address, now_ms)
}

fn check_key(key: &Key, needs_address: bool, now_ms: u64) -> Result<bool, Refused> {
    debug_assert!(!key.client_id.is_empty());
    if key.enabled != Some(true) {
        return Err(Refused::NoKey);
    }
    let scope = key.max_scope.as_deref();
    // ASSUMED: a group of rights that `max_scope` does not name is a group the key lacks.
    check_words(scope.ok_or(Refused::Unreadable("max_scope"))?)?;
    let addresses = key.ip_whitelist.as_deref().unwrap_or_default();
    if needs_address {
        check_addresses(addresses)?;
    }
    // 0 means that it never expires.
    let end = key.expiration_timestamp.filter(|end| *end > 0);
    if key.expired == Some(true) || end.is_some_and(|end| end <= now_ms) {
        return Err(Refused::Expired);
    }
    Ok(end.is_some_and(|end| u128::from(end.saturating_sub(now_ms)) < WARN_BEFORE.as_millis()))
}

/// At least one, and none that allows every address.
fn check_addresses(addresses: &[String]) -> Result<(), Refused> {
    if addresses.is_empty() {
        return Err(Refused::Unbound);
    }
    for entry in addresses {
        let (address, prefix) = entry.split_once('/').map_or((entry.as_str(), None), |it| {
            let (address, prefix) = it;
            (address, Some(prefix))
        });
        if entry == "*" {
            return Err(Refused::Unbound);
        }
        let address: IpAddr = address.parse().map_err(|_| Refused::Address)?;
        let prefix: Option<u8> = prefix
            .map(str::parse)
            .transpose()
            .map_err(|_| Refused::Address)?;
        if prefix == Some(0) || address.is_unspecified() {
            return Err(Refused::Unbound);
        }
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Account {
    /// The account's own number, as digits. Not for the log.
    pub(crate) uid: String,
    /// Only a main account can hear of positions that are isolated in a subaccount.
    pub(crate) is_main: bool,
}

#[derive(Deserialize)]
struct Who<'a> {
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(rename = "type")]
    kind: Option<String>,
}

/// The answer of `private/get_account_summaries` with `extended`. It has a name and an e-mail
/// address, so none of it gets into a log.
// ASSUMED: every answer says in `testnet` which network it is, so a missing one is refused.
pub(crate) fn check_account(
    result: &RawValue,
    testnet: Option<bool>,
    expects_testnet: bool,
) -> Result<Account, Refused> {
    if testnet != Some(expects_testnet) {
        return Err(Refused::Network);
    }
    let unreadable = Refused::Unreadable("private/get_account_summaries: id or type");
    let who: Who<'_> = serde_json::from_str(result.get()).map_err(|_| unreadable.clone())?;
    let is_main = match who.kind.as_deref() {
        Some("main") => true,
        Some("subaccount") => false,
        _ => return Err(Refused::AccountType),
    };
    let uid = who.id.map(RawValue::get).unwrap_or_default();
    if uid.is_empty() || !uid.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(unreadable);
    }
    Ok(Account {
        uid: uid.to_string(),
        is_main,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;

    const NOW: u64 = 1_798_560_000_000;
    const READ: &str =
        "connection account:read trade:read wallet:none block_trade:none block_rfq:none";

    fn raw(value: &Value) -> Box<RawValue> {
        RawValue::from_string(value.to_string()).unwrap()
    }

    fn login(scope: &str) -> Result<Login, Refused> {
        check_login(&raw(
            &json!({"scope": scope, "expires_in": 900, "access_token": "x"}),
        ))
    }

    fn key() -> Value {
        json!({"id": 1, "client_id": "INVENT01", "enabled": true, "max_scope": "account:read trade:read",
            "ip_whitelist": ["192.0.2.10"], "new_field": {}})
    }

    fn keys(ours: Value) -> Result<bool, Refused> {
        let other =
            json!({"client_id": "OTHER002", "enabled": true, "max_scope": "trade:read_write"});
        check_keys(&raw(&json!([other, ours])), "INVENT01", true, NOW)
    }

    fn with(name: &str, value: Value) -> Result<bool, Refused> {
        let mut ours = key();
        ours[name] = value;
        keys(ours)
    }

    #[test]
    fn only_a_scope_that_can_only_read_passes() {
        assert_eq!(login(READ).unwrap().lifetime.as_secs(), 900);
        let more = format!("{READ} mainaccount wallet:read custody:read expires:100 ip:192.0.2.1");
        assert!(login(&more).is_ok());
        for word in [
            "trade:read_write",
            "account:read_write",
            "wallet:read_write",
            "block_trade:read_write",
            "custody:read_write",
            "block_rfq:read_write",
            "something:new",
            "session:name",
            "custody:none",
            "expires:",
            "ip:*",
        ] {
            assert_eq!(
                login(&format!("{READ} {word}")),
                Err(Refused::Rights),
                "{word}"
            );
        }
        assert_eq!(login("trade:read"), Err(Refused::Rights));
        assert_eq!(login("account:read"), Err(Refused::Rights));
        assert_eq!(login("account:readx trade:read"), Err(Refused::Rights));
        assert!(check_login(&raw(&json!({"expires_in": 1}))).is_err());
    }

    #[test]
    fn the_key_itself_must_be_unable_to_change_anything() {
        assert_eq!(keys(key()), Ok(false));
        for scope in [
            "account:read trade:read_write",
            "account:read trade:read something:new",
            "account:read",
        ] {
            assert_eq!(
                with("max_scope", json!(scope)),
                Err(Refused::Rights),
                "{scope}"
            );
        }
        assert!(matches!(
            with("max_scope", Value::Null),
            Err(Refused::Unreadable(_))
        ));
        assert_eq!(with("enabled", json!(false)), Err(Refused::NoKey));
        assert_eq!(with("enabled", Value::Null), Err(Refused::NoKey));
        assert_eq!(with("client_id", json!("OTHER003")), Err(Refused::NoKey));
        let twice = raw(&json!([key(), key()]));
        assert_eq!(
            check_keys(&twice, "INVENT01", true, NOW),
            Err(Refused::NoKey)
        );
    }

    #[test]
    fn a_key_must_be_bound_to_an_address() {
        for list in [json!([]), Value::Null, json!(["*"]), json!(["0.0.0.0/0"])] {
            assert_eq!(
                with("ip_whitelist", list.clone()),
                Err(Refused::Unbound),
                "{list}"
            );
        }
        for list in [json!(["::/0"]), json!(["192.0.2.1", "0.0.0.0"])] {
            assert_eq!(
                with("ip_whitelist", list.clone()),
                Err(Refused::Unbound),
                "{list}"
            );
        }
        assert_eq!(with("ip_whitelist", json!(["any"])), Err(Refused::Address));
        assert_eq!(
            with("ip_whitelist", json!(["192.0.2.0/24", "2001:db8::1"])),
            Ok(false)
        );
        let mut unbound = key();
        unbound["ip_whitelist"] = json!([]);
        assert_eq!(
            check_keys(&raw(&json!([unbound])), "INVENT01", false, NOW),
            Ok(false)
        );
    }

    #[test]
    fn an_expiry_is_heeded() {
        assert_eq!(with("expired", json!(true)), Err(Refused::Expired));
        assert_eq!(
            with("expiration_timestamp", json!(NOW - 1)),
            Err(Refused::Expired)
        );
        assert_eq!(with("expiration_timestamp", json!(0)), Ok(false));
        assert_eq!(
            with("expiration_timestamp", json!(NOW + 86_400_000)),
            Ok(true)
        );
        assert_eq!(
            with("expiration_timestamp", json!(NOW + 40 * 86_400_000)),
            Ok(false)
        );
    }

    #[test]
    fn the_account_is_the_one_that_the_exchange_names() {
        let who = |value: Value| check_account(&raw(&value), Some(false), false);
        let found = who(json!({"id": 700001, "type": "subaccount", "email": "HIDDEN"})).unwrap();
        assert_eq!((found.uid.as_str(), found.is_main), ("700001", false));
        assert!(who(json!({"id": 1, "type": "main"})).unwrap().is_main);
        assert_eq!(
            who(json!({"id": 1, "type": "vault"})),
            Err(Refused::AccountType)
        );
        for id in [json!("700001"), json!(7.5), json!(-1), Value::Null] {
            assert!(who(json!({"id": id, "type": "main"})).is_err(), "{id}");
        }
        let fine = raw(&json!({"id": 1, "type": "main"}));
        assert_eq!(
            check_account(&fine, Some(true), false),
            Err(Refused::Network)
        );
        assert_eq!(check_account(&fine, None, false), Err(Refused::Network));
        assert!(check_account(&fine, Some(true), true).is_ok());
    }
}
