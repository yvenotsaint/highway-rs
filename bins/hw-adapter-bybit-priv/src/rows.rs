//! The answers of the exchange as holdings.
//!
//! All numbers are texts. An empty one means that the value does not apply, and is not zero.

use std::collections::BTreeSet;

use hw_crypto_priv::{amount, size, BadNumber, Holding as _, Row, Slot, State, Values, PLACES};
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT,
    KEY_CASH_DEBT, KEY_CASH_EQUITY, KEY_DECIMALS, KEY_MARK_PRICE, KEY_POS_AVG_PRICE,
    KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_LEVERAGE, KEY_POS_LIQ_PRICE, KEY_POS_MM, KEY_POS_VM,
    KEY_QTY_DECIMALS,
};
use hw_types::KeyId;
use serde_json::Value;

use crate::holding::{inverse_settle, option_settle, Category, Holding};

/// What an answer lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Listed {
    pub(crate) rows: Vec<Row<Holding>>,
    /// Not if there is a row and nobody knows which holding it is.
    pub(crate) is_whole: bool,
    /// Problems for the log, without amounts.
    pub(crate) notes: Vec<String>,
    /// Symbols of linear contracts that nobody knows, from a message.
    pub(crate) unknown: Vec<String>,
}

impl Listed {
    /// Certainly nothing.
    pub(crate) fn empty() -> Self {
        Self {
            rows: Vec::new(),
            is_whole: true,
            notes: Vec::new(),
            unknown: Vec::new(),
        }
    }

    /// Something is not known.
    pub(crate) fn lack(&mut self, note: impl Into<String>) {
        self.is_whole = false;
        self.notes.push(note.into());
    }

    /// Add what was read a little later. A row can move there from an earlier page, and then the
    /// newer one counts.
    pub(crate) fn add(&mut self, later: Self) {
        let mut replaced = BTreeSet::new();
        let mut new = Vec::new();
        for row in later.rows {
            let is_same = |old: &&Row<Holding>| old.holding == row.holding;
            match self.rows.iter().find(is_same) {
                Some(old) if row.mark < old.mark => {}
                Some(_) => {
                    replaced.insert(row.holding.clone());
                    new.push(row);
                }
                None => new.push(row),
            }
        }
        self.rows.retain(|row| !replaced.contains(&row.holding));
        self.rows.extend(new);
        self.is_whole &= later.is_whole;
        self.notes.extend(later.notes);
        self.unknown.extend(later.unknown);
    }
}

/// How the numbers become whole ones.
pub(crate) struct Lookup<'a> {
    /// The decimal places for the prices of a linear contract.
    pub(crate) price_places: &'a dyn Fn(&str) -> u8,
    /// The decimal places of amounts in a coin.
    pub(crate) places: &'a dyn Fn(&str) -> u8,
    /// The currency of a linear contract, if the contract is known.
    pub(crate) settle: &'a dyn Fn(&str) -> Option<String>,
}

fn text<'a>(row: &'a Value, name: &str) -> Option<&'a str> {
    row.get(name)?.as_str()
}

/// A name of the exchange that can be part of a path.
fn code<'a>(row: &'a Value, name: &str) -> Option<&'a str> {
    text(row, name).filter(|code| !code.trim().is_empty())
}

fn optional(row: &Value, name: &str, places: u8) -> Result<Option<i64>, BadNumber> {
    match row.get(name) {
        None => Ok(None),
        Some(value) => amount(value.as_str().ok_or(BadNumber)?, places),
    }
}

fn required(row: &Value, name: &str, places: u8) -> Result<i64, BadNumber> {
    optional(row, name, places)?.ok_or(BadNumber)
}

fn decimals(price: u8, quantity: u8, money: u8) -> Values {
    let places = [
        (KEY_DECIMALS, price),
        (KEY_QTY_DECIMALS, quantity),
        (KEY_AMT_DECIMALS, money),
    ];
    places.map(|(key, count)| (key, Some(count.into()))).into()
}

/// A number that is not understood makes only its own holding stale.
fn state_of(values: Result<State, BadNumber>) -> State {
    values.unwrap_or(State::Unclear)
}

/// A page of `position/list`. `settle` is the currency that was asked for, for linear contracts.
pub(crate) fn positions(
    category: Category,
    settle: &str,
    page: &[Value],
    lookup: &Lookup<'_>,
) -> Listed {
    let mut listed = Listed::empty();
    for row in page {
        let Some((holding, slot)) = position(category, settle, row) else {
            listed.lack("a position without a symbol or of an unknown side; none can be closed");
            continue;
        };
        let state = state_of(position_state(row, &holding, slot, lookup));
        let status = text(row, "positionStatus");
        if matches!(status, Some("Liq" | "Adl")) {
            let item = holding.item();
            let note = format!("{item}: the exchange is closing this position by force");
            listed.notes.push(note);
        }
        listed.rows.push(Row {
            holding,
            mark: text(row, "updatedTime").and_then(|time| time.parse().ok()),
            state,
        });
    }
    listed
}

/// The rows of a message about positions. They are those that have changed, so it is whole if
/// each of them is known.
pub(crate) fn changed_positions(rows: &[Value], lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::empty();
    for row in rows {
        let category = text(row, "category").and_then(Category::of);
        let settle = match category {
            Some(Category::Linear) => code(row, "symbol").and_then(lookup.settle),
            Some(Category::Inverse | Category::Option) => Some(String::new()),
            None => None,
        };
        let Some((category, settle)) = category.zip(settle) else {
            listed
                .unknown
                .extend(code(row, "symbol").map(str::to_string));
            listed.lack("a message about a contract that is not known; loading the positions");
            continue;
        };
        let page = std::slice::from_ref(row);
        // The last row about a position is the newest.
        listed.add(positions(category, &settle, page, lookup));
    }
    listed
}

/// Which position it is. `None` if that is not certain.
fn position(category: Category, settle: &str, row: &Value) -> Option<(Holding, Slot)> {
    let symbol = code(row, "symbol")?;
    let settle = match category {
        Category::Linear => settle,
        Category::Inverse => inverse_settle(symbol),
        Category::Option => option_settle(symbol),
    };
    let slot = match row.get("positionIdx")?.as_u64()? {
        0 => Slot::Net,
        1 => Slot::Long,
        2 => Slot::Short,
        _ => return None,
    };
    let holding = Holding::Contract {
        category,
        symbol: symbol.to_string(),
        settle: settle.to_string(),
        slot,
    };
    Some((holding, slot))
}

fn position_state(
    row: &Value,
    holding: &Holding,
    slot: Slot,
    lookup: &Lookup<'_>,
) -> Result<State, BadNumber> {
    let Holding::Contract {
        category,
        symbol,
        settle,
        ..
    } = holding
    else {
        return Err(BadNumber);
    };
    let size = signed_size(row, slot)?;
    if size == 0 {
        // It has no status then.
        return Ok(State::Closed);
    }
    if !matches!(text(row, "positionStatus"), Some("Normal" | "Liq" | "Adl")) {
        return Err(BadNumber);
    }
    let price = match category {
        Category::Linear => (lookup.price_places)(symbol),
        Category::Inverse | Category::Option => PLACES,
    };
    let money = (lookup.places)(settle);
    // Its name in the stream, and in the answers.
    let names = ["entryPrice", "avgPrice"];
    let average = names.into_iter().find(|name| row.get(name).is_some());
    let average = average.ok_or(BadNumber)?;
    let mut values = decimals(price, PLACES, money);
    let sent = |key, name, places| Ok((key, optional(row, name, places)?));
    values.extend([
        (KEY_POS_CURRENT, Some(size)),
        (KEY_POS_AVG_PRICE, Some(required(row, average, price)?)),
        sent(KEY_MARK_PRICE, "markPrice", price)?,
        sent(KEY_POS_LIQ_PRICE, "liqPrice", price)?,
        sent(KEY_POS_LEVERAGE, "leverage", PLACES)?,
        sent(KEY_POS_VM, "unrealisedPnl", money)?,
        sent(KEY_POS_IM, "positionIM", money)?,
        sent(KEY_POS_MM, "positionMM", money)?,
    ]);
    Ok(State::Open(values))
}

/// Negative if short. In the coin, or in dollars for inverse contracts. It must be exact.
fn signed_size(row: &Value, slot: Slot) -> Result<i64, BadNumber> {
    let sent = size(text(row, "size").ok_or(BadNumber)?, PLACES)?.ok_or(BadNumber)?;
    match (text(row, "side"), slot) {
        _ if sent < 0 => Err(BadNumber),
        (Some("" | "Buy" | "Sell"), _) if sent == 0 => Ok(0),
        (Some("Buy"), Slot::Net | Slot::Long) => Ok(sent),
        (Some("Sell"), Slot::Net | Slot::Short) => sent.checked_neg().ok_or(BadNumber),
        _ => Err(BadNumber),
    }
}

/// The answer of `account/wallet-balance`. Its rows have no time, so `asked_ms` is when it was
/// asked for.
pub(crate) fn unified(
    result: &Value,
    is_isolated: bool,
    asked_ms: u64,
    lookup: &Lookup<'_>,
) -> Listed {
    let accounts = result.get("list").and_then(Value::as_array);
    let accounts = accounts.map_or(&[][..], Vec::as_slice);
    let mut listed = balances(accounts, is_isolated, asked_ms, lookup);
    if is_isolated {
        keep_dollars(&mut listed, asked_ms, lookup);
    }
    listed
}

/// The rows of a message about the unified account. It is not documented whether it has all
/// coins, so nothing follows from a coin that it lacks.
pub(crate) fn changed_balances(
    accounts: &[Value],
    is_isolated: bool,
    created_ms: u64,
    lookup: &Lookup<'_>,
) -> Listed {
    let mut listed = balances(accounts, is_isolated, created_ms, lookup);
    // Nor whether it has all totals.
    listed
        .rows
        .retain(|row| row.holding != Holding::Total || is_filled(&row.state));
    if is_isolated {
        keep_dollars(&mut listed, created_ms, lookup);
    }
    listed
}

fn is_filled(state: &State) -> bool {
    match state {
        State::Open(values) => values.iter().all(|(_, value)| value.is_some()),
        State::Unclear | State::Closed => false,
    }
}

fn balances(accounts: &[Value], is_isolated: bool, time_ms: u64, lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::empty();
    let account = match accounts {
        [account] if text(account, "accountType") == Some("UNIFIED") => Some(account),
        _ => None,
    };
    let coins = account.and_then(|account| account.get("coin")?.as_array());
    let Some((account, coins)) = account.zip(coins) else {
        listed.lack("a balance is not that of one unified account");
        return listed;
    };
    let mark = Some(time_ms);
    let row = |holding, state| Row {
        holding,
        mark,
        state,
    };
    if !is_isolated {
        let state = state_of(total(account));
        listed.rows.push(row(Holding::Total, state));
    }
    for coin in coins {
        let Some(name) = code(coin, "coin") else {
            listed.lack("a balance without a coin; none can be closed");
            continue;
        };
        let values = unified_coin(coin, is_isolated, (lookup.places)(name));
        let state = match state_of(values) {
            State::Open(values) if !is_empty(&values) => State::Open(values),
            State::Open(_) => State::Closed,
            other @ (State::Unclear | State::Closed) => other,
        };
        listed.rows.push(row(Holding::Unified(name.into()), state));
    }
    listed
}

const DOLLARS: &str = "USDT";

/// `hw-core` closes old holdings only if the account has something, and an isolated account has no
/// total. So its dollars stay, also if there are none.
pub(crate) fn no_dollars(asked_ms: u64, lookup: &Lookup<'_>) -> Row<Holding> {
    let places = (lookup.places)(DOLLARS);
    let mut values = decimals(PLACES, places, places);
    values.push((KEY_CASH_CURRENT, Some(0)));
    Row {
        holding: Holding::Unified(DOLLARS.into()),
        mark: Some(asked_ms),
        state: State::Open(values),
    }
}

fn keep_dollars(listed: &mut Listed, time_ms: u64, lookup: &Lookup<'_>) {
    let kept = no_dollars(time_ms, lookup);
    let mut same = listed.rows.iter_mut();
    let same = same.find(|row| row.holding == kept.holding);
    if let Some(row) = same.filter(|row| row.state == State::Closed) {
        *row = kept;
    }
}

/// What the exchange last said about the dollars. A list that lacks them does not say that there
/// are none.
#[derive(Debug, Default)]
pub(crate) struct Dollars {
    /// When that was, and whether there were any.
    last: Option<(u64, bool)>,
}

impl Dollars {
    pub(crate) fn note(&mut self, row: &Row<Holding>, lookup: &Lookup<'_>) {
        let nothing = no_dollars(0, lookup);
        let Some(mark) = row.mark.filter(|_| row.holding == nothing.holding) else {
            return;
        };
        if self.last.is_none_or(|(last, _)| last <= mark) {
            let is_empty = row.state == State::Closed || row.state == nothing.state;
            self.last = Some((mark, !is_empty));
        }
    }

    pub(crate) fn are_there(&self) -> bool {
        self.last.is_some_and(|(_, are_there)| are_there)
    }

    /// The answers have lacked them for long enough.
    pub(crate) fn forget(&mut self) {
        self.last = None;
    }
}

/// Whether a coin has nothing and owes nothing.
fn is_empty(values: &Values) -> bool {
    let has = |key| {
        let value = values.iter().find(|(name, _)| *name == key);
        value.and_then(|(_, value)| *value)
    };
    let must_be_zero = [KEY_CASH_CURRENT, KEY_CASH_EQUITY, KEY_CASH_DEBT];
    let may_lack = [KEY_CASH_BLOCKED, KEY_POS_IM, KEY_POS_MM];
    must_be_zero.into_iter().all(|key| has(key) == Some(0))
        && may_lack
            .into_iter()
            .all(|key| matches!(has(key), None | Some(0)))
}

/// The answer to a question for one coin has a row also if the account does not have the coin. All
/// its amounts are empty then. In any other answer an empty amount says nothing.
pub(crate) fn drop_empty_coins(result: &mut Value) {
    let is_of_wallet = result.get("balance").is_some();
    let place = if is_of_wallet {
        "/balance"
    } else {
        "/list/0/coin"
    };
    if let Some(coins) = result.pointer_mut(place).and_then(Value::as_array_mut) {
        coins.retain(|row| !has_only_empty_amounts(row, is_of_wallet));
    }
}

fn has_only_empty_amounts(row: &Value, is_of_wallet: bool) -> bool {
    let empty: &[&str] = if is_of_wallet {
        &["walletBalance", "transferBalance"]
    } else {
        &["walletBalance", "equity", "borrowAmount", "locked"]
    };
    // Some of them can be 0 all the same.
    let nothing = [
        "accruedInterest",
        "bonus",
        "spotBorrow",
        "totalOrderIM",
        "totalPositionIM",
        "totalPositionMM",
        "unrealisedPnl",
        "usdValue",
    ];
    empty.iter().all(|name| text(row, name) == Some(""))
        && nothing
            .iter()
            .all(|name| matches!(optional(row, name, PLACES), Ok(None | Some(0))))
}

/// `names` of the exchange for the keys, all with the same places.
fn money_values(row: &Value, places: u8, names: &[(KeyId, &str)]) -> Result<Values, BadNumber> {
    let mut values = decimals(PLACES, places, places);
    for (key, name) in names {
        values.push((*key, optional(row, name, places)?));
    }
    Ok(values)
}

/// Coins that were borrowed for spot are in the balance, other debts are not. So the equity is the
/// only honest sum.
fn unified_coin(row: &Value, is_isolated: bool, places: u8) -> Result<State, BadNumber> {
    let current = required(row, "walletBalance", places)?;
    let of_positions = optional(row, "totalPositionIM", places)?;
    let of_orders = optional(row, "totalOrderIM", places)?;
    let margin = match (of_positions, of_orders) {
        (Some(positions), Some(orders)) => Some(positions.checked_add(orders).ok_or(BadNumber)?),
        // In portfolio margin no coin has a margin of its own.
        (None, None) => None,
        (Some(_), None) | (None, Some(_)) => return Err(BadNumber),
    };
    let debt = optional(row, "borrowAmount", places)?;
    if debt.is_some_and(|debt| debt < 0) {
        return Err(BadNumber);
    }
    let names = [
        (KEY_CASH_EQUITY, "equity"),
        (KEY_CASH_BLOCKED, "locked"),
        (KEY_POS_MM, "totalPositionMM"),
    ];
    let mut values = money_values(row, places, &names)?;
    values.extend([
        (KEY_CASH_CURRENT, Some(current)),
        (KEY_CASH_DEBT, debt),
        (KEY_POS_IM, margin),
    ]);
    // Otherwise the coins of an account are free only together.
    let used = [
        margin,
        optional(row, "locked", places)?,
        optional(row, "bonus", places)?,
    ];
    let free = used.into_iter().try_fold(current, |free, used| {
        // Without one of them there is no sum.
        free.checked_sub(used?)
    });
    values.push((KEY_CASH_AVAIL, free.filter(|_| is_isolated)));
    Ok(State::Open(values))
}

fn total(account: &Value) -> Result<State, BadNumber> {
    required(account, "totalEquity", PLACES)?;
    let names = [
        (KEY_CASH_CURRENT, "totalWalletBalance"),
        (KEY_CASH_EQUITY, "totalEquity"),
        (KEY_CASH_COLLATERAL, "totalMarginBalance"),
        (KEY_CASH_AVAIL, "totalAvailableBalance"),
        (KEY_POS_IM, "totalInitialMargin"),
        (KEY_POS_MM, "totalMaintenanceMargin"),
        (KEY_POS_VM, "totalPerpUPL"),
    ];
    money_values(account, PLACES, &names).map(State::Open)
}

/// The answer about the funding wallet of the account `uid`.
pub(crate) fn funding(result: &Value, uid: &str, asked_ms: u64, lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::empty();
    let is_ours =
        text(result, "accountType") == Some("FUND") && text(result, "memberId") == Some(uid);
    let coins = result.get("balance").and_then(Value::as_array);
    let Some(coins) = coins.filter(|_| is_ours) else {
        listed.lack("the answer is not about the funding wallet of this account; it is stale");
        return listed;
    };
    for coin in coins {
        let Some(name) = code(coin, "coin") else {
            listed.lack("a funding balance without a coin; none can be closed");
            continue;
        };
        listed.rows.push(Row {
            holding: Holding::Funding(name.to_string()),
            mark: Some(asked_ms),
            state: state_of(funding_coin(coin, (lookup.places)(name))),
        });
    }
    listed
}

fn funding_coin(row: &Value, places: u8) -> Result<State, BadNumber> {
    if required(row, "walletBalance", places)? == 0 {
        return Ok(State::Closed);
    }
    let names = [
        (KEY_CASH_CURRENT, "walletBalance"),
        (KEY_CASH_AVAIL, "transferBalance"),
    ];
    money_values(row, places, &names).map(State::Open)
}

#[cfg(test)]
mod tests;
