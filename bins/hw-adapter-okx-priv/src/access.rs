//! What the exchange says about the key and its account, before anything else is read.

use serde_json::Value;
use thiserror::Error;

/// Why a login may not start, or must stop.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum Refused {
    #[error("account/config: {0} is missing or unknown")]
    Unreadable(&'static str),
    #[error("the key must have the permission Read, and no other")]
    Rights,
    #[error("the key is valid from every address; bind it to ours, or set allow_unbound_key")]
    Unbound,
    #[error("managed and custody accounts are not supported")]
    AccountType,
    #[error("the delta neutral strategy is not supported")]
    Strategy,
}

/// The settings of the account that decide what its rows mean.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Modes {
    account: AccountMode,
    positions: PositionMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccountMode {
    Spot,
    Futures,
    MultiCurrency,
    Portfolio,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PositionMode {
    Net,
    LongShort,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Access {
    /// The account's own number. Not for the log.
    pub(crate) uid: String,
    pub(crate) modes: Modes,
    /// It copies or leads other traders, and those positions are not in the usual answers.
    pub(crate) copies_trades: bool,
}

/// Read the answer of `account/config`. Only a key that can do nothing but read passes.
pub(crate) fn check(data: &[Value], needs_address: bool) -> Result<Access, Refused> {
    let [config] = data else {
        return Err(Refused::Unreadable("data"));
    };
    let field = |name| {
        let text = config.get(name).and_then(Value::as_str);
        text.ok_or(Refused::Unreadable(name))
    };
    if field("perm")? != "read_only" {
        return Err(Refused::Rights);
    }
    if needs_address && field("ip")?.is_empty() {
        return Err(Refused::Unbound);
    }
    let account = match field("acctLv")? {
        "1" => AccountMode::Spot,
        "2" => AccountMode::Futures,
        "3" => AccountMode::MultiCurrency,
        "4" => AccountMode::Portfolio,
        _ => return Err(Refused::Unreadable("acctLv")),
    };
    let positions = match field("posMode")? {
        "net_mode" => PositionMode::Net,
        "long_short_mode" => PositionMode::LongShort,
        _ => return Err(Refused::Unreadable("posMode")),
    };
    // The main account, or a usual sub-account.
    if !matches!(field("type")?, "0" | "1") {
        return Err(Refused::AccountType);
    }
    if field("stgyType")? != "0" {
        return Err(Refused::Strategy);
    }
    let uid = field("uid")?;
    if uid.is_empty() {
        return Err(Refused::Unreadable("uid"));
    }
    let is_plain = |name| field(name).is_ok_and(|role| role == "0");
    Ok(Access {
        uid: uid.to_string(),
        modes: Modes { account, positions },
        copies_trades: !is_plain("roleType") || !is_plain("spotRoleType"),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn config() -> Value {
        json!({
            "uid": "700000000000000001", "mainUid": "700000000000000000", "acctLv": "2",
            "posMode": "long_short_mode", "perm": "read_only", "ip": "192.0.2.10", "type": "1",
            "stgyType": "0", "roleType": "0", "spotRoleType": "0", "newField": {},
        })
    }

    fn with(name: &str, value: Value) -> Result<Access, Refused> {
        let mut config = config();
        config[name] = value;
        check(&[config], true)
    }

    #[test]
    fn only_a_key_that_can_only_read_passes() {
        let access = check(&[config()], true).unwrap();
        assert_eq!(access.uid, "700000000000000001");
        assert!(!access.copies_trades);
        for perm in [
            "read_only,trade",
            "trade",
            "withdraw",
            "",
            "read_only,",
            "read",
            " read_only",
            "read_only,something_new",
        ] {
            assert_eq!(with("perm", json!(perm)), Err(Refused::Rights), "{perm}");
        }
        assert_eq!(with("perm", Value::Null), Err(Refused::Unreadable("perm")));
        assert_eq!(check(&[], true), Err(Refused::Unreadable("data")));
        assert!(check(&[config(), config()], true).is_err());
    }

    #[test]
    fn a_key_must_be_bound_to_an_address() {
        assert_eq!(with("ip", json!("")), Err(Refused::Unbound));
        let mut unbound = config();
        unbound["ip"] = json!("");
        assert!(check(&[unbound], false).is_ok());
    }

    #[test]
    fn unknown_kinds_of_accounts_are_refused() {
        for (name, value) in [
            ("acctLv", "5"),
            ("posMode", "both"),
            ("type", "2"),
            ("type", "12"),
            ("stgyType", "1"),
            ("uid", ""),
        ] {
            assert!(with(name, json!(value)).is_err(), "{name} {value}");
        }
        assert!(with("roleType", json!("2")).unwrap().copies_trades);
        assert_ne!(
            with("acctLv", json!("3")).unwrap().modes,
            with("uid", json!("1")).unwrap().modes
        );
    }
}
