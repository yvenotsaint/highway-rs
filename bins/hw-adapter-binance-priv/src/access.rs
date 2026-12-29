//! What Binance says about the key and the account, before anything else is read.

use serde_json::Value;
use thiserror::Error;

/// Rights that a key must not have. Each must be listed, and be false.
const MUST_BE_OFF: [&str; 9] = [
    "enableWithdrawals",
    "enableInternalTransfer",
    "permitsUniversalTransfer",
    "enableSpotAndMarginTrading",
    "enableMargin",
    "enableFutures",
    "enableVanillaOptions",
    "enablePortfolioMarginTrading",
    "enableFixApiTrade",
];
/// Rights that only read.
const MAY_BE_ON: [&str; 2] = ["enableReading", "enableFixReadOnly"];

/// Why a login may not start, or must stop.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum Refused {
    #[error("{0} is missing or unknown in the answer about the key or the account")]
    Unreadable(&'static str),
    #[error("the key must have the right to read, and no other")]
    Rights,
    #[error("the key is valid from every address; bind it to ours, or set allow_unbound_key")]
    Unbound,
    #[error("this kind of portfolio margin account is not supported")]
    AccountKind,
}

/// The wallets that an account has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Products {
    pub(crate) margin: bool,
    pub(crate) futures: bool,
    pub(crate) options: bool,
    /// Portfolio margin, which has calls of its own.
    pub(crate) portfolio: bool,
}

/// The settings of the futures wallets that decide what their rows mean.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Modes {
    /// Two positions per symbol, long and short.
    pub(crate) hedge: bool,
    /// USD-M counts every coin as margin, and its totals are in USD.
    pub(crate) multi_assets: bool,
}

fn flag(body: &Value, name: &'static str) -> Result<bool, Refused> {
    let value = body.get(name).and_then(Value::as_bool);
    value.ok_or(Refused::Unreadable(name))
}

/// Read the answer of `apiRestrictions`. Only a key that can do nothing but read passes.
pub(crate) fn rights(body: &Value, needs_address: bool) -> Result<(), Refused> {
    if !flag(body, "enableReading")? {
        return Err(Refused::Rights);
    }
    for name in MUST_BE_OFF {
        if flag(body, name)? {
            return Err(Refused::Rights);
        }
    }
    flag(body, "enableFixReadOnly")?;
    let fields = body.as_object().ok_or(Refused::Unreadable("body"))?;
    let is_right = |name: &str| name.starts_with("enable") || name.starts_with("permits");
    // A right that this program does not know must be off too.
    let has_unknown = fields.iter().any(|(name, value)| {
        is_right(name) && !MAY_BE_ON.contains(&name.as_str()) && value != &Value::Bool(false)
    });
    if has_unknown {
        return Err(Refused::Rights);
    }
    if body.get("createTime").and_then(Value::as_u64).is_none() {
        return Err(Refused::Unreadable("createTime"));
    }
    if !flag(body, "ipRestrict")? && needs_address {
        return Err(Refused::Unbound);
    }
    Ok(())
}

/// Read the answer of `account/info`.
pub(crate) fn products(body: &Value) -> Result<Products, Refused> {
    Ok(Products {
        margin: flag(body, "isMarginEnabled")?,
        futures: flag(body, "isFutureEnabled")?,
        options: flag(body, "isOptionsEnabled")?,
        portfolio: flag(body, "isPortfolioMarginRetailEnabled")?,
    })
}

/// Which calls an account needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AccountKind {
    Classic,
    /// Portfolio margin, `PM_2`.
    Portfolio,
}

/// Which kind of account it is. `portfolio` is the answer of `portfolio/account`, or `None` if
/// Binance has said that it is not a portfolio margin account. Only a classic account and a
/// `PM_2` account are read; PM Pro, SPAN and every contradiction are refused.
pub(crate) fn account_kind(
    products: Products,
    portfolio: Option<&Value>,
) -> Result<AccountKind, Refused> {
    let kind = match portfolio {
        None => None,
        Some(body) => {
            let kind = body.get("accountType").and_then(Value::as_str);
            Some(kind.ok_or(Refused::Unreadable("accountType"))?)
        }
    };
    match (products.portfolio, kind) {
        (false, None) => Ok(AccountKind::Classic),
        (true, Some("PM_2")) => Ok(AccountKind::Portfolio),
        _ => Err(Refused::AccountKind),
    }
}

/// Read the position mode of portfolio margin, which has no mode of margin assets.
pub(crate) fn portfolio_modes(body: &Value) -> Result<Modes, Refused> {
    Ok(Modes {
        hedge: flag(body, "dualSidePosition")?,
        multi_assets: false,
    })
}

/// Read the answer of `accountConfig` of the futures.
pub(crate) fn modes(body: &Value) -> Result<Modes, Refused> {
    Ok(Modes {
        hedge: flag(body, "dualSidePosition")?,
        multi_assets: flag(body, "multiAssetsMargin")?,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::json;

    use super::*;

    /// The answer for a key that can only read. All values are invented.
    pub(crate) fn read_only() -> Value {
        json!({
            "ipRestrict": true, "createTime": 1_790_000_000_000_u64, "enableReading": true,
            "enableWithdrawals": false, "enableInternalTransfer": false, "enableMargin": false,
            "enableFutures": false, "permitsUniversalTransfer": false,
            "enableVanillaOptions": false, "enableFixApiTrade": false, "enableFixReadOnly": false,
            "enableSpotAndMarginTrading": false, "enablePortfolioMarginTrading": false,
        })
    }

    fn with(name: &str, value: Value) -> Result<(), Refused> {
        let mut body = read_only();
        body[name] = value;
        rights(&body, true)
    }

    #[test]
    fn each_single_further_right_refuses_the_key() {
        assert_eq!(rights(&read_only(), true), Ok(()));
        for name in MUST_BE_OFF {
            assert_eq!(with(name, json!(true)), Err(Refused::Rights), "{name}");
        }
        for name in ["enableSomethingNew", "permitsSomethingNew"] {
            assert_eq!(with(name, json!(true)), Err(Refused::Rights), "{name}");
            assert_eq!(with(name, json!("false")), Err(Refused::Rights), "{name}");
            assert_eq!(with(name, json!(false)), Ok(()), "{name}");
        }
        assert_eq!(with("enableReading", json!(false)), Err(Refused::Rights));
        // Not a right.
        assert_eq!(with("somethingElse", json!(true)), Ok(()));
        assert_eq!(with("enableFixReadOnly", json!(true)), Ok(()));
    }

    #[test]
    fn a_missing_field_refuses_the_key() {
        let body = read_only();
        for name in body.as_object().unwrap().keys() {
            let mut missing = body.clone();
            missing.as_object_mut().unwrap().remove(name);
            assert!(rights(&missing, true).is_err(), "{name}");
        }
        assert!(rights(&json!([]), true).is_err());
    }

    #[test]
    fn a_key_must_be_bound_to_an_address() {
        assert_eq!(with("ipRestrict", json!(false)), Err(Refused::Unbound));
        let mut unbound = read_only();
        unbound["ipRestrict"] = json!(false);
        assert_eq!(rights(&unbound, false), Ok(()));
    }
}
