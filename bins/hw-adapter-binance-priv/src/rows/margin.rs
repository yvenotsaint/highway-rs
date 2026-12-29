//! Cross and isolated margin. Binance does not say which coins and pairs an answer lists, so a
//! missing one proves nothing.

use hw_crypto_priv::{BadNumber, State};
use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_DEBT,
    KEY_CASH_EQUITY,
};
use serde_json::Value;

use super::{code, field, list, need, open, Listed, Places};
use crate::holding::{Holding, Part};

/// The amounts of a coin with what is owed.
struct Coin {
    free: i64,
    locked: i64,
    borrowed: i64,
    interest: i64,
    net: i64,
}

impl Coin {
    fn read(row: &Value, money: u8) -> Result<Self, BadNumber> {
        Ok(Self {
            free: need(row, "free", money)?,
            locked: need(row, "locked", money)?,
            borrowed: need(row, "borrowed", money)?,
            interest: need(row, "interest", money)?,
            net: need(row, "netAsset", money)?,
        })
    }

    fn state(&self, money: u8) -> State {
        let all = self.free.checked_add(self.locked).ok_or(BadNumber);
        let debt = self.borrowed.checked_add(self.interest).ok_or(BadNumber);
        if [self.free, self.locked, self.borrowed, self.interest] == [0; 4] {
            return State::Closed;
        }
        let fields = vec![
            (KEY_CASH_CURRENT, all.map(Some)),
            (KEY_CASH_AVAIL, Ok(Some(self.free))),
            (KEY_CASH_BLOCKED, Ok(Some(self.locked))),
            (KEY_CASH_DEBT, debt.map(Some)),
            (KEY_CASH_EQUITY, Ok(Some(self.net))),
        ];
        open(money, fields)
    }

    /// Whether the net amount is what one would compute. Binance does not say how it does.
    fn adds_up(&self) -> bool {
        let computed = self
            .free
            .checked_add(self.locked)
            .and_then(|all| all.checked_sub(self.borrowed))
            .and_then(|rest| rest.checked_sub(self.interest));
        computed == Some(self.net)
    }
}

/// Add the coin of `row`, which belongs to `holding`.
fn add(listed: &mut Listed, holding: Holding, row: &Value, money: u8) {
    match Coin::read(row, money) {
        Ok(coin) => {
            if !coin.adds_up() {
                let item = hw_crypto_priv::Holding::item(&holding);
                listed.notes.push(format!(
                    "{item}: the net amount is not free, locked and debt"
                ));
            }
            listed.push(holding, coin.state(money));
        }
        Err(BadNumber) => listed.push(holding, State::Unclear),
    }
}

/// The answer of `margin/account`.
pub(crate) fn cross(body: &Value, places: Places<'_>) -> Listed {
    let Some(assets) = list(body, Some("userAssets")) else {
        return Listed::unreadable(Part::Cross, "cross margin: no list of coins".to_string());
    };
    let mut listed = Listed::new(Part::Cross);
    listed.is_whole = false;
    for row in assets {
        let Some(name) = code(row, "asset") else {
            listed.gap("cross margin: a balance of an unknown coin");
            continue;
        };
        let (part, coin) = (Part::Cross, name.to_string());
        add(&mut listed, Holding::Coin { part, coin }, row, places(name));
    }
    let total = |unit: &str| Holding::Total {
        part: Part::Cross,
        unit: unit.to_string(),
    };
    let btc = places("BTC");
    let in_btc = vec![
        (KEY_CASH_EQUITY, field(body, "totalNetAssetOfBtc", btc)),
        (KEY_CASH_DEBT, field(body, "totalLiabilityOfBtc", btc)),
    ];
    listed.push(total("BTC"), open(btc, in_btc));
    let usdt = places("USDT");
    let collateral = field(body, "TotalCollateralValueInUSDT", usdt);
    listed.push(
        total("USDT"),
        open(usdt, vec![(KEY_CASH_COLLATERAL, collateral)]),
    );
    listed
}

/// The answer of `margin/isolated/account`.
pub(crate) fn isolated(body: &Value, places: Places<'_>) -> Listed {
    let Some(pairs) = list(body, Some("assets")) else {
        return Listed::unreadable(Part::Isolated, "isolated margin: no list of pairs".into());
    };
    let mut listed = Listed::new(Part::Isolated);
    listed.is_whole = false;
    for pair in pairs {
        for side in ["baseAsset", "quoteAsset"] {
            let row = pair.get(side);
            let names = code(pair, "symbol").zip(row.and_then(|row| code(row, "asset")));
            let (Some(row), Some((symbol, coin))) = (row, names) else {
                listed.gap("isolated margin: a balance of an unknown pair or coin");
                continue;
            };
            let holding = Holding::Isolated {
                symbol: symbol.to_string(),
                coin: coin.to_string(),
            };
            add(&mut listed, holding, row, places(coin));
        }
    }
    listed
}

#[cfg(test)]
mod tests;
