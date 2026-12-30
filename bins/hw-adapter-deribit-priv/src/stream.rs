//! The channels of the stream and what their messages are. Everything here is pure.
//!
//! The stream only makes things faster. Positions come only with a trade, nothing has a number,
//! and the regular loads are the truth.

use hw_accounts::Scope;
use serde::Deserialize;
use serde_json::value::RawValue;

const PORTFOLIO: &str = "user.portfolio.any";
const CHANGES: &str = "user.changes.any.any.100ms";
const LOCK: &str = "user.lock";
const LIQUIDATION: &str = "user.liquidation";
/// Only a main account has it: positions that the program cannot see.
const ISOLATED: &str = "user.isolated.liquidation";
const PLATFORM: &str = "platform_state";

/// What to subscribe to. Without positions in the scope of the account, their channel is left
/// out.
// ASSUMED: no channel promises a message at any interval, so silence on a channel is never a
// fault. Only the answers and the heartbeat show that the connection is alive.
pub(crate) fn channels(scope: Scope, is_main: bool) -> Vec<&'static str> {
    let mut all = vec![PORTFOLIO, LOCK, LIQUIDATION, PLATFORM];
    if scope == Scope::Full {
        all.push(CHANGES);
    }
    if is_main {
        all.push(ISOLATED);
    }
    all
}

/// What a message means.
#[derive(Debug)]
pub(crate) enum News<'a> {
    /// The positions of `user.changes`. Its orders and trades are not read.
    Positions(Vec<&'a RawValue>),
    /// The balances of one currency.
    Portfolio(&'a RawValue),
    /// Something has happened that only a load can tell.
    LoadAgain,
    /// Positions that are not visible here.
    Hidden,
    Maintenance,
    Nothing,
}

/// Every other field of `user.changes` is skipped without being looked at.
#[derive(Deserialize)]
struct Changes<'a> {
    #[serde(borrow)]
    positions: Option<Vec<&'a RawValue>>,
}

#[derive(Deserialize)]
struct Platform {
    maintenance: Option<bool>,
}

/// `None` if it is not understood.
pub(crate) fn news<'a>(channel: &str, data: &'a RawValue) -> Option<News<'a>> {
    Some(match channel {
        CHANGES => {
            let changes: Changes<'a> = serde_json::from_str(data.get()).ok()?;
            match changes.positions {
                Some(positions) if !positions.is_empty() => News::Positions(positions),
                Some(_) | None => News::Nothing,
            }
        }
        PORTFOLIO => News::Portfolio(data),
        LOCK | LIQUIDATION => News::LoadAgain,
        ISOLATED => News::Hidden,
        PLATFORM => {
            let state: Platform = serde_json::from_str(data.get()).ok()?;
            if state.maintenance == Some(true) {
                News::Maintenance
            } else {
                News::Nothing
            }
        }
        _ => News::Nothing,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(text: &str) -> Box<RawValue> {
        RawValue::from_string(text.to_string()).unwrap()
    }

    #[test]
    fn channels_depend_on_the_account() {
        let few = channels(Scope::Limits, false);
        assert_eq!(few, [PORTFOLIO, LOCK, LIQUIDATION, PLATFORM]);
        let all = channels(Scope::Full, true);
        assert!(all.contains(&CHANGES) && all.contains(&ISOLATED));
    }

    #[test]
    fn only_positions_are_read_from_the_changes() {
        // Orders and trades of any form do not matter.
        let data = raw(r#"{"orders":"HIDDEN","trades":{"x":1},"positions":[{"a":1}]}"#);
        assert!(matches!(news(CHANGES, &data), Some(News::Positions(p)) if p.len() == 1));
        for data in [r#"{"orders":[{}]}"#, r#"{"positions":[]}"#] {
            let data = raw(data);
            assert!(matches!(news(CHANGES, &data), Some(News::Nothing)));
        }
        assert!(news(CHANGES, &raw("7")).is_none());
    }

    #[test]
    fn the_other_channels() {
        let maintenance = raw(r#"{"maintenance":true}"#);
        assert!(matches!(
            news(PLATFORM, &maintenance),
            Some(News::Maintenance)
        ));
        let index = raw(r#"{"price_index":"btc_usd","locked":true}"#);
        assert!(matches!(news(PLATFORM, &index), Some(News::Nothing)));
        let any = raw("{}");
        assert!(matches!(news(LOCK, &any), Some(News::LoadAgain)));
        assert!(matches!(news(LIQUIDATION, &any), Some(News::LoadAgain)));
        assert!(matches!(news(ISOLATED, &any), Some(News::Hidden)));
        assert!(matches!(news("something.new", &any), Some(News::Nothing)));
    }
}
