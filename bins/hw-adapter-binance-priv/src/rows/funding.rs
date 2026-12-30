//! The funding wallet: one row for each coin. Shares are listed like coins, as `EQ_AAPL`, in the
//! unit of shares.

use hw_crypto_priv::{balance_item, BadNumber, State};
use hw_types::keys::{KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_CURRENT};
use serde_json::Value;

use super::{code, list, need, open, Listed, Places};
use crate::holding::{Holding, Part};

/// The four amounts of a row: the first is free, the others cannot be moved.
const AMOUNTS: [&str; 4] = ["free", "locked", "freeze", "withdrawing"];

pub(crate) fn read(part: Part, body: &Value, places: Places<'_>) -> Listed {
    let mut listed = Listed::new(part);
    let wallet = part.wallet();
    let Some(rows) = list(body, None) else {
        return Listed::unreadable(part, format!("{wallet}: the answer is not a list"));
    };
    for row in rows {
        let Some(coin) = code(row, "asset") else {
            listed.gap(format!("{wallet}: a row of an unknown coin"));
            continue;
        };
        // A changed name could be that of another coin.
        if balance_item(wallet, coin) != format!("CASH_{wallet}_{coin}") {
            let shown: String = coin.escape_default().take(40).collect();
            listed.gap(format!(
                "{wallet}: no item name can carry {shown}; not shown"
            ));
            continue;
        }
        let holding = Holding::Coin {
            part,
            coin: coin.to_string(),
        };
        listed.push(holding, state(row, places(coin)));
    }
    listed
}

fn state(row: &Value, money: u8) -> State {
    let Ok([free, locked, freeze, withdrawing]) = amounts(row, money) else {
        return State::Unclear;
    };
    let blocked = locked
        .checked_add(freeze)
        .and_then(|sum| sum.checked_add(withdrawing));
    let current = blocked.and_then(|blocked| blocked.checked_add(free));
    if current == Some(0) {
        return State::Closed;
    }
    let fields = vec![
        (KEY_CASH_CURRENT, current.map(Some).ok_or(BadNumber)),
        (KEY_CASH_AVAIL, Ok(Some(free))),
        (KEY_CASH_BLOCKED, blocked.map(Some).ok_or(BadNumber)),
    ];
    open(money, fields)
}

fn amounts(row: &Value, money: u8) -> Result<[i64; 4], BadNumber> {
    let mut read = [0; 4];
    for (value, name) in read.iter_mut().zip(AMOUNTS) {
        *value = need(row, name, money)?;
    }
    Ok(read)
}
