//! The spot wallet. Binance lists every coin, also those without anything.

use hw_crypto_priv::{BadNumber, State};
use hw_types::keys::{KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_CURRENT};
use serde_json::Value;

use super::{code, list, need, open, Listed, Places, Unproven};
use crate::holding::{Holding, Part};

/// The coin that is published even with nothing in it, so that an empty account is not
/// mistaken for one that no program reads.
pub(crate) const CASH_COIN: &str = "USDT";

fn coin(coin: &str) -> Holding {
    let (part, coin) = (Part::Spot, coin.to_string());
    Holding::Coin { part, coin }
}

/// The free and locked amounts of a coin, under the names of the answer or of the stream.
pub(crate) fn balance(row: &Value, name: &str, fields: [&str; 2], places: u8) -> State {
    let [free_name, locked_name] = fields;
    let read = || -> Result<(i64, i64, i64), BadNumber> {
        let free = need(row, free_name, places)?;
        let locked = need(row, locked_name, places)?;
        Ok((free, locked, free.checked_add(locked).ok_or(BadNumber)?))
    };
    match read() {
        Err(BadNumber) => State::Unclear,
        Ok((0, 0, _)) if name != CASH_COIN => State::Closed,
        Ok((free, locked, all)) => open(
            places,
            vec![
                (KEY_CASH_CURRENT, Ok(Some(all))),
                (KEY_CASH_AVAIL, Ok(Some(free))),
                (KEY_CASH_BLOCKED, Ok(Some(locked))),
            ],
        ),
    }
}

/// An answer can lack what happened this long before it was asked for, and no longer.
const LONGEST_LAG_MS: u64 = 10_000;

/// Whether this is the coin that stands for the cash of the spot wallet.
pub(crate) fn is_cash(holding: &Holding) -> bool {
    matches!(holding, Holding::Coin { part: Part::Spot, coin } if coin == CASH_COIN)
}

/// The order mark of a change that the exchange dates with `u`.
pub(crate) fn event_mark(row: &Value) -> Option<u64> {
    row.get("u")?.as_u64()
}

/// The answer of `/api/v3/account`, which was asked for at `asked_ms` of the exchange. It
/// speaks for the account up to its time of the last change.
pub(crate) fn account(body: &Value, asked_ms: u64, places: Places<'_>) -> Listed {
    let Some(balances) = list(body, Some("balances")) else {
        return Listed::unreadable(Part::Spot, "spot: the answer has no balances".to_string());
    };
    let mut listed = Listed::new(Part::Spot);
    listed.unproven = Unproven::All;
    let updated = body.get("updateTime").and_then(Value::as_u64);
    let settled = asked_ms.saturating_sub(LONGEST_LAG_MS);
    let mark = updated.unwrap_or(0).max(settled);
    listed.mark = Some(mark);
    for row in balances {
        let Some(name) = code(row, "asset") else {
            listed.gap("spot: a balance of an unknown coin");
            continue;
        };
        let state = balance(row, name, ["free", "locked"], places(name));
        listed.push(coin(name), state);
    }
    let has_cash = listed.rows.iter().any(|row| row.holding == coin(CASH_COIN));
    if !has_cash && listed.is_whole {
        let zeros = serde_json::json!({"free": "0", "locked": "0"});
        let state = balance(&zeros, CASH_COIN, ["free", "locked"], places(CASH_COIN));
        listed.push(coin(CASH_COIN), state);
        listed.is_cash_filled = true;
    }
    listed.rows.iter_mut().for_each(|row| row.mark = Some(mark));
    listed
}

/// The coins of an event `outboundAccountPosition`. `None` if it is not of the known form.
pub(crate) fn event(body: &Value, places: Places<'_>) -> Option<Listed> {
    let mark = event_mark(body)?;
    let mut listed = Listed::new(Part::Spot);
    for row in list(body, Some("B"))? {
        let Some(name) = code(row, "a") else {
            listed.gap("spot: an event names an unknown coin");
            continue;
        };
        let state = balance(row, name, ["f", "l"], places(name));
        listed.push(coin(name), state);
    }
    listed.rows.iter_mut().for_each(|row| row.mark = Some(mark));
    Some(listed)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const UNIT: i64 = 100_000_000;

    fn values(state: &State) -> Vec<Option<i64>> {
        let State::Open(values) = state else {
            panic!("{state:?}");
        };
        let keys = [KEY_CASH_CURRENT, KEY_CASH_AVAIL, KEY_CASH_BLOCKED];
        let of = |key| values.iter().find(|(k, _)| *k == key).and_then(|(_, v)| *v);
        keys.map(of).to_vec()
    }

    #[test]
    fn a_coin_has_the_sum_of_free_and_locked() {
        let body = json!({"uid": 100_200_300, "canTrade": true, "balances": [
            {"asset": "BTC", "free": "1.35000000", "locked": "0.05000000"},
            {"asset": "LDBTC", "free": "1", "locked": "0"},
            {"asset": "LDO", "free": "0", "locked": "0"},
        ]});
        let listed = account(&body, 0, &|_| 8);
        assert!(listed.is_whole);
        assert_eq!(listed.rows.len(), 4);
        assert_eq!(
            values(&listed.rows[0].state),
            [
                Some(14 * UNIT / 10),
                Some(135 * UNIT / 100),
                Some(5 * UNIT / 100)
            ]
        );
        assert_eq!(listed.rows[2].state, State::Closed);
        // The fixed item, although Binance has not listed it.
        assert_eq!(listed.rows[3].holding, coin("USDT"));
        assert_eq!(values(&listed.rows[3].state), [Some(0); 3]);
    }

    #[test]
    fn an_answer_is_as_new_as_its_account_and_never_older_than_ten_seconds() {
        let body = json!({"updateTime": 5_000_000, "balances": []});
        assert_eq!(account(&body, 5_001_000, &|_| 8).mark, Some(5_000_000));
        assert_eq!(account(&body, 5_100_000, &|_| 8).mark, Some(5_090_000));
    }

    #[test]
    fn an_event_has_the_new_values_of_its_coins() {
        let body = json!({"e": "outboundAccountPosition", "u": 7, "B": [
            {"a": "BTC", "f": "1.25", "l": "0.05"}, {"a": "ETH", "f": "0", "l": "0"},
        ]});
        let listed = event(&body, &|_| 8).unwrap();
        assert_eq!(listed.rows[0].mark, Some(7));
        assert_eq!(
            values(&listed.rows[0].state),
            [
                Some(13 * UNIT / 10),
                Some(125 * UNIT / 100),
                Some(5 * UNIT / 100)
            ]
        );
        assert_eq!(listed.rows[1].state, State::Closed);
        assert!(event(&json!({"B": []}), &|_| 8).is_none());
    }

    #[test]
    fn bad_texts_make_a_coin_stale_and_not_zero() {
        for free in ["", "1,5", "NaN", "92233720369", "x"] {
            let row = json!({"free": free, "locked": "0"});
            let state = balance(&row, "BTC", ["free", "locked"], 8);
            assert_eq!(state, State::Unclear, "{free}");
        }
        // With fewer places the amount fits.
        let row = json!({"free": "92233720369.000000001", "locked": "0"});
        assert_eq!(balance(&row, "PEPE", ["free", "locked"], 8), State::Unclear);
        assert_ne!(balance(&row, "PEPE", ["free", "locked"], 2), State::Unclear);
    }

    #[test]
    fn an_answer_without_balances_closes_nothing() {
        for body in [json!({}), json!([]), json!({"balances": null})] {
            let listed = account(&body, 0, &|_| 8);
            assert!(!listed.is_whole && listed.rows.is_empty(), "{body}");
        }
        let listed = account(&json!({"balances": [{"free": "1"}]}), 0, &|_| 8);
        assert!(!listed.is_whole && listed.rows.is_empty());
    }
}
