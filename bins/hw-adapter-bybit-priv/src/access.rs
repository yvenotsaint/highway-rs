//! What the exchange says about the key and its account, before anything else is read.

use serde_json::Value;
use thiserror::Error;

/// Why a login may not start, or must stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum Refused {
    #[error("the exchange does not say {0}, or something unknown")]
    Unreadable(&'static str),
    #[error("the key must be read-only")]
    CanWrite,
    #[error("the key must not have the permission {0}")]
    Permission(&'static str),
    #[error("the key has a permission that this program does not know")]
    UnknownPermission,
    #[error("the key is valid from every address; bind it to ours, or set allow_unbound_key")]
    Unbound,
    #[error("only unified accounts of version 2.0 are supported")]
    AccountType,
}

/// The settings of the account that decide what its rows mean.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Modes {
    /// Bybit changes the rows while it upgrades an account.
    is_pro: bool,
    margin: MarginMode,
}

impl Modes {
    /// Every position has a margin of its own. There are no options, and no totals.
    pub(crate) fn is_isolated(self) -> bool {
        self.margin == MarginMode::Isolated
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarginMode {
    Isolated,
    Cross,
    Portfolio,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Access {
    /// The account's own number. Not for the log.
    pub(crate) uid: String,
    pub(crate) modes: Modes,
    /// Others copy its trades, and those positions are not in the usual answers.
    pub(crate) leads_trades: bool,
    /// The key ends soon. Only keys without an address do.
    pub(crate) ends_soon: bool,
}

/// What a key that can only read may have, although it is not all needed. Bybit names a permission
/// here also if the key cannot use it to write.
const HARMLESS: [(&str, &[&str]); 7] = [
    ("ContractTrade", &["Order", "Position"]),
    ("Derivatives", &["DerivativesTrade"]),
    ("Earn", &["Earn"]),
    ("Exchange", &["ExchangeHistory"]),
    ("Options", &["OptionsTrade"]),
    ("Spot", &["SpotTrade"]),
    (
        "Wallet",
        &[
            "AccountTransfer",
            "SubMemberTransfer",
            "SubMemberTransferList",
        ],
    ),
];
/// Bybit gives some of these only to keys that are read-only.
const REFUSED: [&str; 9] = [
    "Affiliate",
    "BitCard",
    "BlockTrade",
    "ByXPost",
    "Compliance",
    "FiatBitPay",
    "FiatBybitPay",
    "FiatConvertBroker",
    "FiatP2P",
];
const NOTABLE_DAYS: i64 = 14;

/// Read the answers of `user/query-api` and `account/info`. Only a key that can do nothing but
/// read passes.
pub(crate) fn check(key: &Value, account: &Value, needs_address: bool) -> Result<Access, Refused> {
    let number = |from: &Value, name: &'static str| {
        let number = from.get(name).and_then(Value::as_i64);
        number.ok_or(Refused::Unreadable(name))
    };
    if number(key, "readOnly")? != 1 {
        return Err(Refused::CanWrite);
    }
    match key.get("isFixApi") {
        // A real answer does not have it, although the documentation names it.
        None | Some(Value::Bool(false)) => {}
        Some(_) => return Err(Refused::Permission("FIX")),
    }
    check_permissions(key.get("permissions"))?;
    let is_bound = is_bound(key.get("ips"))?;
    if needs_address && !is_bound {
        return Err(Refused::Unbound);
    }
    if number(key, "uta")? != 1 {
        return Err(Refused::AccountType);
    }
    let is_pro = match number(account, "unifiedMarginStatus")? {
        5 => false,
        6 => true,
        _ => return Err(Refused::AccountType),
    };
    let margin = match account.get("marginMode").and_then(Value::as_str) {
        Some("ISOLATED_MARGIN") => MarginMode::Isolated,
        Some("REGULAR_MARGIN") => MarginMode::Cross,
        Some("PORTFOLIO_MARGIN") => MarginMode::Portfolio,
        _ => return Err(Refused::Unreadable("marginMode")),
    };
    let uid = key.get("userID").and_then(Value::as_u64);
    let uid = uid.filter(|uid| *uid != 0);
    Ok(Access {
        uid: uid.ok_or(Refused::Unreadable("userID"))?.to_string(),
        modes: Modes { is_pro, margin },
        leads_trades: account.get("isMasterTrader").and_then(Value::as_bool) == Some(true),
        ends_soon: !is_bound && number(key, "deadlineDay")? <= NOTABLE_DAYS,
    })
}

fn check_permissions(permissions: Option<&Value>) -> Result<(), Refused> {
    let unreadable = Refused::Unreadable("permissions");
    let areas = permissions.and_then(Value::as_object).ok_or(unreadable)?;
    for (area, rights) in areas {
        let rights = rights.as_array().ok_or(unreadable)?;
        if rights.is_empty() {
            continue;
        }
        if let Some(refused) = REFUSED.into_iter().find(|refused| refused == area) {
            return Err(Refused::Permission(refused));
        }
        let harmless = HARMLESS.into_iter().find(|(name, _)| name == area);
        let (_, known) = harmless.ok_or(Refused::UnknownPermission)?;
        for right in rights {
            match right.as_str() {
                Some("Withdraw") => return Err(Refused::Permission("Withdraw")),
                Some(right) if known.contains(&right) => {}
                Some(_) | None => return Err(Refused::UnknownPermission),
            }
        }
    }
    Ok(())
}

/// Whether the key works only from some addresses. Bybit does not say how it shows one that works
/// from everywhere, so every sign of it counts.
fn is_bound(addresses: Option<&Value>) -> Result<bool, Refused> {
    let unreadable = Refused::Unreadable("ips");
    let addresses = addresses.and_then(Value::as_array).ok_or(unreadable)?;
    let mut is_bound = !addresses.is_empty();
    for address in addresses {
        let address = address.as_str().ok_or(unreadable)?.trim();
        is_bound &= !address.is_empty() && !address.contains('*') && !address.ends_with("/0");
    }
    Ok(is_bound)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn key() -> Value {
        json!({
            "readOnly": 1, "userID": 70_000_001, "isMaster": false, "parentUid": "70000000",
            "uta": 1, "type": 1, "ips": ["203.0.113.7"], "deadlineDay": -2,
            "expiredAt": "1970-01-01T00:00:00Z", "newField": {},
            // The areas of a real answer, and a new one.
            "permissions": {
                "ContractTrade": ["Order", "Position"], "Spot": ["SpotTrade"],
                "Wallet": ["AccountTransfer"], "Options": ["OptionsTrade"],
                "Derivatives": ["DerivativesTrade"], "Exchange": ["ExchangeHistory"],
                "CopyTrading": [], "BlockTrade": [], "NFT": [], "Affiliate": [],
                "SomethingNew": [],
            },
        })
    }

    fn account() -> Value {
        json!({"unifiedMarginStatus": 5, "marginMode": "REGULAR_MARGIN", "isMasterTrader": false})
    }

    fn with(name: &str, value: Value) -> Result<Access, Refused> {
        let mut key = key();
        key[name] = value;
        check(&key, &account(), true)
    }

    fn permission(area: &str, right: &str) -> Result<Access, Refused> {
        let mut key = key();
        key["permissions"][area] = json!([right]);
        check(&key, &account(), true)
    }

    #[test]
    fn only_a_key_that_can_only_read_passes() {
        let access = check(&key(), &account(), true).unwrap();
        assert_eq!(access.uid, "70000001");
        assert!(!access.leads_trades && !access.ends_soon && !access.modes.is_isolated());
        for wrong in [json!(0), json!(2)] {
            assert_eq!(with("readOnly", wrong), Err(Refused::CanWrite));
        }
        for unknown in [json!(true), json!("1"), Value::Null] {
            let expected = Err(Refused::Unreadable("readOnly"));
            assert_eq!(with("readOnly", unknown), expected);
        }
        for is_fix in [json!(true), json!("false"), json!(0), Value::Null] {
            assert_eq!(with("isFixApi", is_fix), Err(Refused::Permission("FIX")));
        }
        assert!(with("isFixApi", json!(false)).is_ok());
    }

    #[test]
    fn a_read_only_key_with_an_unneeded_permission_is_refused() {
        for area in REFUSED {
            assert_eq!(permission(area, "x"), Err(Refused::Permission(area)));
        }
        let withdraw = permission("Wallet", "Withdraw");
        assert_eq!(withdraw, Err(Refused::Permission("Withdraw")));
        for (area, right) in [("SomethingNew", "Read"), ("Spot", "SpotNew"), ("NFT", "x")] {
            assert_eq!(permission(area, right), Err(Refused::UnknownPermission));
        }
        for (area, rights) in HARMLESS {
            assert!(rights.iter().all(|right| permission(area, right).is_ok()));
        }
        for wrong in [Value::Null, json!([]), json!({"Spot": "SpotTrade"})] {
            let expected = Err(Refused::Unreadable("permissions"));
            assert_eq!(with("permissions", wrong), expected);
        }
    }

    #[test]
    fn a_key_must_be_bound_to_an_address() {
        for unbound in [
            json!([]),
            json!(["*"]),
            json!([""]),
            json!(["203.0.113.7", "*"]),
            json!(["0.0.0.0/0"]),
        ] {
            assert_eq!(with("ips", unbound.clone()), Err(Refused::Unbound));
            for (days, ends_soon) in [(14, true), (15, false)] {
                let mut key = key();
                key["ips"] = unbound.clone();
                key["deadlineDay"] = json!(days);
                let access = check(&key, &account(), false).unwrap();
                assert_eq!(access.ends_soon, ends_soon, "{days}");
            }
        }
        assert_eq!(with("ips", json!("*")), Err(Refused::Unreadable("ips")));
    }

    #[test]
    fn only_known_kinds_of_accounts_pass() {
        let of = |status: Value, margin: &str| {
            let account = json!({"unifiedMarginStatus": status, "marginMode": margin});
            check(&key(), &account, true).map(|access| access.modes)
        };
        for old in [1, 3, 4, 7] {
            let refused = of(json!(old), "REGULAR_MARGIN");
            assert_eq!(refused, Err(Refused::AccountType), "{old}");
        }
        assert!(of(json!("5"), "REGULAR_MARGIN").is_err());
        assert!(of(json!(5), "NEW_MARGIN").is_err());
        assert!(of(json!(5), "ISOLATED_MARGIN").unwrap().is_isolated());
        let cross = of(json!(5), "REGULAR_MARGIN").unwrap();
        assert_ne!(cross, of(json!(6), "REGULAR_MARGIN").unwrap());
        assert_ne!(cross, of(json!(5), "PORTFOLIO_MARGIN").unwrap());
        assert_eq!(with("uta", json!(0)), Err(Refused::AccountType));
        for uid in [json!(0), json!("70000001"), json!(-1)] {
            assert_eq!(with("userID", uid), Err(Refused::Unreadable("userID")));
        }
    }
}
