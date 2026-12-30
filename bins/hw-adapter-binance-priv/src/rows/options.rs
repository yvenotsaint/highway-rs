//! Options. Sizes are contracts, money is in USDT. Binance does not say what a missing row
//! means, so it proves nothing.

use hw_crypto_priv::{BadNumber, Slot, State, PLACES};
use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_MARK_PRICE, KEY_POS_AVG_PRICE,
    KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_MM, KEY_POS_VM,
};
use serde_json::Value;
use time::{Date, Month};

use super::{code, exact, field, list, need, open, text, Listed, Places};
use crate::holding::{Holding, Label, Part};

/// The coin in which options are settled.
const MONEY: &str = "USDT";

/// The answers of `marginAccount` and `position`.
pub(crate) fn read(
    account: &Value,
    positions: &Value,
    now_ms: u64,
    places: Places<'_>,
) -> Vec<Listed> {
    let mut held = held(positions, places);
    // Only an answer that was understood whole says what is missing.
    held.lapses_at = held.notes.is_empty().then_some(now_ms);
    vec![coins(account, places), held]
}

/// Whether the holding is an option whose day of expiry is over. The symbol has that day, as in
/// `BTC-270326-100000-C`.
pub(crate) fn has_expired(holding: &Holding, now_ms: u64) -> bool {
    let Holding::Position {
        part: Part::OptionPositions,
        symbol,
        ..
    } = holding
    else {
        return false;
    };
    expiry_day_end(symbol).is_some_and(|end| end <= now_ms / 1_000)
}

/// The first second after the day of expiry, in UTC.
fn expiry_day_end(symbol: &str) -> Option<u64> {
    let digits = symbol.split('-').nth(1)?;
    if digits.len() != 6 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let number = |from, to| digits.get(from..to)?.parse::<u8>().ok();
    let year = 2_000_i32.checked_add(i32::from(number(0, 2)?))?;
    let month = Month::try_from(number(2, 4)?).ok()?;
    let day = Date::from_calendar_date(year, month, number(4, 6)?).ok()?;
    let start = day.next_day()?.midnight().assume_utc().unix_timestamp();
    u64::try_from(start).ok()
}

fn coins(body: &Value, places: Places<'_>) -> Listed {
    let part = Part::OptionCoins;
    let Some(assets) = list(body, Some("asset")) else {
        return Listed::unreadable(part, "options: the account has no list of coins".into());
    };
    let mut listed = Listed::new(part);
    listed.is_whole = false;
    for row in assets {
        let Some(name) = code(row, "asset") else {
            listed.gap("options: a balance of an unknown coin");
            continue;
        };
        let money = places(name);
        let is_empty = |tag| need(row, tag, money) == Ok(0);
        let state = if is_empty("marginBalance") && is_empty("available") {
            State::Closed
        } else {
            let fields = vec![
                (KEY_CASH_CURRENT, field(row, "marginBalance", money)),
                (KEY_CASH_AVAIL, field(row, "available", money)),
            ];
            open(money, fields)
        };
        let coin = name.to_string();
        listed.push(Holding::Coin { part, coin }, state);
        if name == MONEY {
            total(&mut listed, row, money);
        } else {
            let note = "options: a coin other than USDT has no totals here";
            listed.notes.push(note.to_string());
        }
    }
    listed
}

/// Equity is shown as Binance sends it, never computed.
fn total(listed: &mut Listed, row: &Value, money: u8) {
    let fields = vec![
        (KEY_CASH_EQUITY, field(row, "equity", money)),
        (KEY_POS_VM, field(row, "unrealizedPNL", money)),
        (KEY_POS_IM, field(row, "initialMargin", money)),
        (KEY_POS_MM, field(row, "maintMargin", money)),
    ];
    let holding = Holding::Total {
        part: Part::OptionCoins,
        unit: MONEY.to_string(),
    };
    listed.push(holding, open(money, fields));
}

fn held(body: &Value, places: Places<'_>) -> Listed {
    let part = Part::OptionPositions;
    let Some(rows) = list(body, None) else {
        return Listed::unreadable(part, "options: the positions are not a list".into());
    };
    let mut listed = Listed::new(part);
    listed.is_whole = false;
    for row in rows {
        let Some(symbol) = code(row, "symbol") else {
            listed.gap("options: a position of an unknown symbol");
            continue;
        };
        let holding = Holding::Position {
            part,
            symbol: symbol.to_string(),
            slot: Slot::Net,
            currency: Label(MONEY.to_string()),
        };
        listed.push(holding, position(row, places(MONEY)));
    }
    listed
}

/// The side that Binance names must agree with the sign of the size.
fn size(row: &Value) -> Result<i64, BadNumber> {
    let size = exact(row, "quantity")?;
    match text(row, "side") {
        Some("LONG") if size >= 0 => Ok(size),
        Some("SHORT") if size <= 0 => Ok(size),
        _ => Err(BadNumber),
    }
}

fn position(row: &Value, money: u8) -> State {
    let size = match size(row) {
        Ok(0) => return State::Closed,
        Ok(size) => size,
        Err(BadNumber) => return State::Unclear,
    };
    let fields = vec![
        (KEY_POS_CURRENT, Ok(Some(size))),
        (KEY_POS_AVG_PRICE, field(row, "entryPrice", PLACES)),
        (KEY_POS_VM, field(row, "unrealizedPNL", money)),
        (KEY_MARK_PRICE, field(row, "markPrice", PLACES)),
    ];
    open(money, fields)
}

#[cfg(test)]
mod tests {
    use hw_types::KeyId;
    use serde_json::json;

    use super::*;

    // ASSUMED: a short position has a negative quantity, and money is in USDT.
    const UNIT: i64 = 100_000_000;

    fn get(state: &State, key: KeyId) -> Option<i64> {
        let State::Open(values) = state else {
            panic!("{state:?}");
        };
        values.iter().find(|(k, _)| *k == key).and_then(|(_, v)| *v)
    }

    fn row(side: &str, quantity: &str) -> Value {
        json!({"symbol": "BTC-270326-100000-C", "side": side, "quantity": quantity,
               "entryPrice": "1500", "markPrice": "1600", "unrealizedPNL": "-10"})
    }

    #[test]
    fn every_field_of_the_account_and_a_position() {
        let account = json!({"asset": [{
            "asset": "USDT", "marginBalance": "10000", "equity": "10010", "available": "9000",
            "initialMargin": "300", "maintMargin": "80", "unrealizedPNL": "10",
        }]});
        let all = read(&account, &json!([row("SHORT", "-0.10")]), 0, &|_| 8);
        assert!(all.iter().all(|listed| !listed.is_whole));
        let coin = &all[0].rows[0].state;
        assert_eq!(get(coin, KEY_CASH_CURRENT), Some(10_000 * UNIT));
        assert_eq!(get(coin, KEY_CASH_AVAIL), Some(9_000 * UNIT));
        let total = &all[0].rows[1].state;
        assert_eq!(get(total, KEY_CASH_EQUITY), Some(10_010 * UNIT));
        assert_eq!(get(total, KEY_POS_VM), Some(10 * UNIT));
        assert_eq!(get(total, KEY_POS_IM), Some(300 * UNIT));
        assert_eq!(get(total, KEY_POS_MM), Some(80 * UNIT));
        let held = &all[1].rows[0].state;
        assert_eq!(get(held, KEY_POS_CURRENT), Some(-UNIT / 10));
        assert_eq!(get(held, KEY_POS_AVG_PRICE), Some(1_500 * UNIT));
        assert_eq!(get(held, KEY_MARK_PRICE), Some(1_600 * UNIT));
        assert_eq!(get(held, KEY_POS_VM), Some(-10 * UNIT));
    }

    #[test]
    fn a_side_that_does_not_fit_the_size_is_an_error() {
        for (side, quantity) in [("LONG", "-1"), ("SHORT", "1"), ("BOTH", "1"), ("LONG", "")] {
            assert_eq!(position(&row(side, quantity), 8), State::Unclear, "{side}");
        }
        assert_eq!(position(&row("LONG", "0"), 8), State::Closed);
    }

    #[test]
    fn an_option_has_not_expired_during_its_expiry_day() {
        let holding = Holding::Position {
            part: Part::OptionPositions,
            symbol: "BTC-270326-100000-C".to_string(),
            slot: hw_crypto_priv::Slot::Net,
            currency: crate::holding::Label::default(),
        };
        // The first second of 27 March 2027, UTC.
        let next_day = 1_806_105_600_000;
        assert!(!has_expired(&holding, next_day - 86_400_000));
        assert!(!has_expired(&holding, next_day - 1));
        assert!(has_expired(&holding, next_day));
    }
}
