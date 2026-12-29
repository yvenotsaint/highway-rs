//! What the exchange says about the key and its account, before anything else is read.

use serde_json::Value;
use thiserror::Error;

/// The areas that a key may name. The list names areas only; `permType` says what may be done
/// in them.
const NEEDED: [&str; 2] = ["uta_mgt", "uta_trade"];
const HARMLESS: &str = "copy_futures_position";

/// Why a login may not start, or must stop.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum Refused {
    #[error("{0} is missing or not understood")]
    Unreadable(&'static str),
    #[error("the key must be read-only")]
    Rights,
    #[error("the key may only have the areas uta_mgt, uta_trade and copy_futures_position")]
    Areas,
    #[error("the key is valid from every address; bind it to ours, or set allow_unbound_key")]
    Unbound,
    #[error("only unified accounts are supported")]
    Mode,
    #[error("this account level is not supported")]
    Level,
    #[error("the position mode is not known")]
    HoldMode,
    #[error("the settings are of another account than the key")]
    OtherAccount,
}

/// The settings of the account that decide what its rows mean.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Modes {
    pub(crate) level: Level,
    positions: HoldMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Level {
    Basic,
    Advanced,
    /// Spot and isolated margin. Nobody has seen what its totals contain.
    Isolated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldMode {
    OneWay,
    Hedge,
}

/// The answer of `account/info`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Key {
    /// The account's own number. Not for the log.
    pub(crate) uid: String,
    /// It leads copy trading, and those positions may be missing.
    pub(crate) is_trader: bool,
}

/// What `account/settings` says about the kind of account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Unified(Modes),
    /// It is being moved to or from the unified kind.
    Moving,
}

fn text<'a>(row: &'a Value, name: &'static str) -> Result<&'a str, Refused> {
    let text = row.get(name).and_then(Value::as_str);
    text.ok_or(Refused::Unreadable(name))
}

/// Only a key that can do nothing but read passes.
pub(crate) fn key_of(info: &Value, needs_address: bool) -> Result<Key, Refused> {
    if text(info, "permType")? != "read-only" {
        return Err(Refused::Rights);
    }
    let areas = info.get("permissions").and_then(Value::as_array);
    let areas = areas.ok_or(Refused::Unreadable("permissions"))?;
    let names: Vec<&str> = areas.iter().filter_map(Value::as_str).collect();
    let is_known = |name: &&str| NEEDED.contains(name) || *name == HARMLESS;
    let is_complete = NEEDED.iter().all(|needed| names.contains(needed));
    if names.len() != areas.len() || !names.iter().all(is_known) || !is_complete {
        return Err(Refused::Areas);
    }
    if text(info, "ips")?.trim().is_empty() && needs_address {
        return Err(Refused::Unbound);
    }
    let uid = text(info, "userId")?;
    if uid.is_empty() {
        return Err(Refused::Unreadable("userId"));
    }
    Ok(Key {
        uid: uid.to_string(),
        is_trader: text(info, "traderType").is_ok_and(|kind| kind == "trader"),
    })
}

/// `uid` is that of the key.
pub(crate) fn kind_of(settings: &Value, uid: &str) -> Result<Kind, Refused> {
    if text(settings, "uid")? != uid {
        return Err(Refused::OtherAccount);
    }
    match text(settings, "accountMode")? {
        "unified" => {}
        "upgrading" | "switching" => return Ok(Kind::Moving),
        _ => return Err(Refused::Mode),
    }
    let level = match text(settings, "accountLevel")? {
        "basic" => Level::Basic,
        "advanced" => Level::Advanced,
        "isolated" => Level::Isolated,
        _ => return Err(Refused::Level),
    };
    let positions = match text(settings, "holdMode")? {
        "one_way_mode" => HoldMode::OneWay,
        "hedge_mode" => HoldMode::Hedge,
        _ => return Err(Refused::HoldMode),
    };
    Ok(Kind::Unified(Modes { level, positions }))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const UID: &str = "7000000001";

    fn info() -> Value {
        json!({
            "userId": UID, "parentId": "", "ips": "203.0.113.7", "permType": "read-only",
            "permissions": ["uta_mgt", "uta_trade"], "traderType": "not_trader", "newField": 1,
        })
    }

    fn settings() -> Value {
        json!({
            "uid": UID, "accountMode": "unified", "accountLevel": "advanced",
            "assetMode": "multi_assets", "holdMode": "hedge_mode",
        })
    }

    fn info_with(name: &str, value: Value) -> Result<Key, Refused> {
        let mut info = info();
        info[name] = value;
        key_of(&info, true)
    }

    fn settings_with(name: &str, value: Value) -> Result<Kind, Refused> {
        let mut settings = settings();
        settings[name] = value;
        kind_of(&settings, UID)
    }

    #[test]
    fn only_a_key_that_can_only_read_passes() {
        let key = key_of(&info(), true).unwrap();
        assert_eq!((key.uid.as_str(), key.is_trader), (UID, false));
        for kind in ["read-and-write", "readonly", "read_only", "", "read-only "] {
            assert_eq!(info_with("permType", json!(kind)), Err(Refused::Rights));
        }
        for missing in ["permType", "permissions", "ips", "userId"] {
            assert!(info_with(missing, Value::Null).is_err(), "{missing}");
        }
        for areas in [
            json!(["uta_mgt", "uta_trade", "withdraw"]),
            json!(["uta_mgt", "uta_trade", "copy_futures_order"]),
            json!(["uta_mgt", "uta_trade", "something_new"]),
            json!(["uta_mgt", "uta_trade", 5]),
            json!(["uta_mgt"]),
            json!(["uta_trade"]),
            json!([]),
        ] {
            assert_eq!(
                info_with("permissions", areas.clone()),
                Err(Refused::Areas),
                "{areas}"
            );
        }
        let with_copy = json!(["uta_mgt", "uta_trade", "copy_futures_position"]);
        assert!(info_with("permissions", with_copy).is_ok());
        assert!(info_with("traderType", json!("trader")).unwrap().is_trader);
    }

    #[test]
    fn a_key_must_be_bound_to_an_address() {
        assert_eq!(info_with("ips", json!("")), Err(Refused::Unbound));
        let mut unbound = info();
        unbound["ips"] = json!("");
        assert!(key_of(&unbound, false).is_ok());
    }

    #[test]
    fn only_a_unified_account_of_a_known_kind_passes() {
        assert!(matches!(kind_of(&settings(), UID), Ok(Kind::Unified(_))));
        for mode in ["upgrading", "switching"] {
            assert_eq!(settings_with("accountMode", json!(mode)), Ok(Kind::Moving));
        }
        for (name, value) in [
            ("accountMode", "hybrid"),
            ("accountMode", "classic"),
            ("accountLevel", "delta"),
            ("accountLevel", "spot"),
            ("holdMode", "both"),
        ] {
            assert!(settings_with(name, json!(value)).is_err(), "{name} {value}");
        }
        assert_eq!(settings_with("uid", json!("1")), Err(Refused::OtherAccount));
        assert_ne!(
            settings_with("holdMode", json!("one_way_mode")),
            kind_of(&settings(), UID)
        );
    }
}
