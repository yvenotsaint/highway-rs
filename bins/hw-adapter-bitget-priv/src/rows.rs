//! The answers of the exchange as holdings.
//!
//! All numbers are texts. An empty one means that the value does not apply, and is not zero.

use hw_crypto_priv::{amount, size, BadNumber, Margin, Row, Slot, State, Values, PLACES};
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT,
    KEY_CASH_DEBT, KEY_CASH_EQUITY, KEY_DECIMALS, KEY_MARK_PRICE, KEY_POS_AVG_PRICE,
    KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_LEVERAGE, KEY_POS_LIQ_PRICE, KEY_POS_MM, KEY_POS_VM,
    KEY_QTY_DECIMALS,
};
use hw_types::KeyId;
use serde_json::Value;

use crate::access::Level;
use crate::holding::{Category, Holding};

/// Rounding each of three numbers can move their sum by so much.
const ROUNDING: i64 = 2;
/// One dollar, and the thousandth part: what the coins may differ from the total.
const DOLLAR: i64 = 100_000_000;
const PARTS_OF_A_THOUSAND: i64 = 1_000;

/// What an answer lists.
#[derive(Debug, Default)]
pub(crate) struct Listed {
    pub(crate) rows: Vec<Row<Holding>>,
    /// Not if there is a row and nobody knows which holding it is, or if something is hidden.
    pub(crate) is_whole: bool,
    /// Problems for the log, without amounts.
    pub(crate) notes: Vec<String>,
    /// Coins of the trading account, and whether they may owe something.
    pub(crate) loans: Vec<(Holding, bool)>,
}

impl Listed {
    pub(crate) fn new() -> Self {
        Self {
            is_whole: true,
            ..Self::default()
        }
    }

    fn doubt_all(&mut self, note: &str) {
        self.is_whole = false;
        self.notes.push(note.to_string());
    }

    fn add(&mut self, holding: Holding, mark: Option<u64>, state: Result<State, BadNumber>) {
        // A number that is not understood makes only its own holding stale.
        let state = state.unwrap_or(State::Unclear);
        self.rows.push(Row {
            holding,
            mark,
            state,
        });
    }
}

/// How the numbers become whole ones.
pub(crate) struct Lookup<'a> {
    pub(crate) price_places: &'a dyn Fn(Category, &str) -> Option<u8>,
    /// The category of a symbol, if exactly one list has it.
    pub(crate) category: &'a dyn Fn(&str) -> Option<Category>,
    /// The decimal places of amounts in a coin.
    pub(crate) places: &'a dyn Fn(&str) -> u8,
}

/// Where rows of positions come from. The names of some fields differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// A list of one category.
    Load(Category),
    Stream,
}

impl Source {
    fn size_name(self) -> &'static str {
        match self {
            Self::Load(_) => "total",
            Self::Stream => "size",
        }
    }

    fn liquidation_name(self) -> &'static str {
        match self {
            Self::Load(_) => "liquidationPrice",
            Self::Stream => "liqPrice",
        }
    }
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

/// An amount that cannot be negative.
fn positive(row: &Value, name: &str, places: u8) -> Result<Option<i64>, BadNumber> {
    let value = optional(row, name, places)?;
    match value {
        Some(value) if value < 0 => Err(BadNumber),
        Some(_) | None => Ok(value),
    }
}

/// A size of a contract, which must be exact.
fn exact(row: &Value, name: &str) -> Result<i64, BadNumber> {
    let value = size(text(row, name).ok_or(BadNumber)?, PLACES)?.ok_or(BadNumber)?;
    (value >= 0).then_some(value).ok_or(BadNumber)
}

fn decimals(price: u8, quantity: u8, money: u8) -> Values {
    let places = [
        (KEY_DECIMALS, price),
        (KEY_QTY_DECIMALS, quantity),
        (KEY_AMT_DECIMALS, money),
    ];
    places.map(|(key, count)| (key, Some(count.into()))).into()
}

/// The symbols of a list of positions, for the lists of contracts.
pub(crate) fn symbols_of(rows: &[Value]) -> impl Iterator<Item = &str> {
    rows.iter().filter_map(|row| code(row, "symbol"))
}

/// Rows of positions, from a list or from the stream.
pub(crate) fn positions(rows: &[Value], source: Source, lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::new();
    for row in rows {
        add_position(row, source, lookup, &mut listed);
    }
    listed
}

fn add_position(row: &Value, source: Source, lookup: &Lookup<'_>, listed: &mut Listed) {
    let category = match source {
        Source::Load(asked) => (text(row, "category") == Some(asked.name())).then_some(asked),
        Source::Stream => code(row, "symbol").and_then(lookup.category),
    };
    let Some(holding) = category.and_then(|category| position(category, row)) else {
        listed.doubt_all(
            "a position of an unknown contract, side or margin mode; none can be closed",
        );
        return;
    };
    let mark = text(row, "updatedTime").and_then(|time| time.parse().ok());
    let state = position_state(row, source, &holding, lookup, &mut listed.notes);
    let state = match mark {
        Some(_) => state,
        None => Ok(State::Unclear),
    };
    listed.add(holding, mark, state);
}

/// Which position it is. `None` if that is not certain.
fn position(category: Category, row: &Value) -> Option<Holding> {
    let symbol = code(row, "symbol")?.to_string();
    let margin = match text(row, "marginMode")? {
        "crossed" => Margin::Cross,
        "isolated" => Margin::Isolated,
        _ => return None,
    };
    let slot = match text(row, "holdMode")? {
        "one_way_mode" => Slot::Net,
        "hedge_mode" => match text(row, "posSide")? {
            "long" => Slot::Long,
            "short" => Slot::Short,
            _ => return None,
        },
        _ => return None,
    };
    Some(Holding::Contract {
        category,
        symbol,
        slot,
        margin,
    })
}

/// Whether the size of a position is in order with its parts and its status.
fn position_size(row: &Value, source: Source) -> Result<(i64, bool), BadNumber> {
    let total = exact(row, source.size_name())?;
    let status = text(row, "positionStatus").ok_or(BadNumber)?;
    let is_ended = match (source, status) {
        (Source::Load(_), "normal") | (Source::Stream, "opening") => false,
        (Source::Stream, "ended") => true,
        _ => return Err(BadNumber),
    };
    // A closed position ends, and only a closed one.
    if source == Source::Stream && is_ended != (total == 0) {
        return Err(BadNumber);
    }
    let parts = exact(row, "available")?.checked_add(exact(row, "frozen")?);
    (parts == Some(total))
        .then_some((total, is_ended))
        .ok_or(BadNumber)
}

fn position_state(
    row: &Value,
    source: Source,
    holding: &Holding,
    lookup: &Lookup<'_>,
    notes: &mut Vec<String>,
) -> Result<State, BadNumber> {
    let Holding::Contract {
        category,
        symbol,
        margin,
        ..
    } = holding
    else {
        return Err(BadNumber);
    };
    let (total, is_ended) = position_size(row, source)?;
    if total == 0 {
        // Margin can be left in an isolated position without a size. Then it is still there.
        let has_margin = *margin == Margin::Isolated
            && !is_ended
            && optional(row, "positionBalance", PLACES)?.is_some_and(|left| left != 0);
        if !has_margin {
            return Ok(State::Closed);
        }
    }
    let Some(coin) = category.margin_coin() else {
        notes.push(format!(
            "{symbol}: the unit of coin-margined sizes is not known; it is stale"
        ));
        return Ok(State::Unclear);
    };
    if text(row, "marginCoin") != Some(coin) {
        notes.push(format!("{symbol}: another margin coin than expected"));
        return Ok(State::Unclear);
    }
    let Some(price) = (lookup.price_places)(*category, symbol) else {
        notes.push(format!(
            "{symbol} is not in the list of contracts; it is stale"
        ));
        return Ok(State::Unclear);
    };
    let size = signed(row, total)?;
    let places = (price, (lookup.places)(coin));
    position_values(row, source, size, places).map(State::Open)
}

/// Negative if short, also in one-way mode.
fn signed(row: &Value, total: i64) -> Result<i64, BadNumber> {
    match text(row, "posSide") {
        Some("long") => Ok(total),
        Some("short") => total.checked_neg().ok_or(BadNumber),
        _ => Err(BadNumber),
    }
}

fn position_values(
    row: &Value,
    source: Source,
    size: i64,
    (price, money): (u8, u8),
) -> Result<Values, BadNumber> {
    let mut values = decimals(price, PLACES, money);
    let sent = |key, name, places| Ok((key, optional(row, name, places)?));
    values.extend([
        (KEY_POS_CURRENT, Some(size)),
        sent(KEY_POS_AVG_PRICE, "avgPrice", price)?,
        sent(KEY_MARK_PRICE, "markPrice", price)?,
        sent(KEY_POS_LEVERAGE, "leverage", PLACES)?,
        sent(KEY_POS_VM, "unrealisedPnl", money)?,
    ]);
    let liquidation = source.liquidation_name();
    let given = optional(row, liquidation, price)?.map(|price| price.max(0));
    // In the stream an empty text means that there is none.
    let is_none = source == Source::Stream && text(row, liquidation) == Some("");
    values.push((KEY_POS_LIQ_PRICE, given.or(is_none.then_some(0))));
    // The stream computes the margin in another way than the list.
    if source != Source::Stream {
        values.push(sent(KEY_POS_IM, "positionBalance", money)?);
    }
    Ok(values)
}

/// The fields of the totals, in the list and in the stream.
struct Totals {
    equity: &'static str,
    profit: &'static str,
}

const LOADED: Totals = Totals {
    equity: "accountEquity",
    profit: "unrealisedPnl",
};
const STREAMED: Totals = Totals {
    equity: "totalEquity",
    profit: "unrealisedPnL",
};

fn total_row(account: &Value, names: &Totals, level: Level) -> Result<State, BadNumber> {
    let equity = required(account, names.equity, PLACES)?;
    let mut values = decimals(PLACES, PLACES, PLACES);
    values.push((KEY_CASH_EQUITY, Some(equity)));
    // What the other totals of this level contain is not known.
    if level != Level::Isolated {
        for (key, name) in [
            (KEY_CASH_COLLATERAL, "effEquity"),
            (KEY_POS_VM, names.profit),
            (KEY_POS_IM, "imr"),
            (KEY_POS_MM, "mmr"),
        ] {
            values.push((key, optional(account, name, PLACES)?));
        }
    }
    Ok(State::Open(values))
}

/// The answer of `account/assets`. `mark` is when it was asked for. `None` if it is not an
/// account.
pub(crate) fn account(
    account: &Value,
    level: Level,
    mark: u64,
    lookup: &Lookup<'_>,
) -> Option<Listed> {
    let coins = account.get("assets")?.as_array()?;
    let mut listed = Listed::new();
    let total = total_row(account, &LOADED, level);
    listed.add(Holding::Total, Some(mark), total);
    for row in coins {
        add_coin(row, Some(mark), "loan", lookup, &mut listed);
    }
    if !adds_up(account, coins) {
        listed.doubt_all("the coins do not add up to the total; a coin may be missing");
    }
    Some(listed)
}

/// One account of a message of the stream. Its debts are only taken from the lists.
pub(crate) fn streamed_account(
    account: &Value,
    level: Level,
    mark: u64,
    lookup: &Lookup<'_>,
) -> Option<Listed> {
    let coins = account.get("coin")?.as_array()?;
    let mut listed = Listed::new();
    if account.get(STREAMED.equity).is_some() {
        let total = total_row(account, &STREAMED, level);
        listed.add(Holding::Total, Some(mark), total);
    }
    for row in coins {
        add_coin(row, Some(mark), "borrow", lookup, &mut listed);
    }
    Some(listed)
}

/// Whether the coins are worth the total, so that none is missing.
fn adds_up(account: &Value, coins: &[Value]) -> bool {
    let Ok(total) = required(account, LOADED.equity, PLACES) else {
        return false;
    };
    let sum = coins.iter().try_fold(0_i64, |sum, row| {
        sum.checked_add(required(row, "usdValue", PLACES).ok()?)
    });
    let part = total
        .checked_abs()
        .and_then(|t| t.checked_div(PARTS_OF_A_THOUSAND));
    let allowed = part.unwrap_or(0).max(DOLLAR);
    sum.is_some_and(|sum| sum.abs_diff(total) <= allowed.unsigned_abs())
}

/// `loan` is the name of the borrowed amount.
fn add_coin(row: &Value, mark: Option<u64>, loan: &str, lookup: &Lookup<'_>, listed: &mut Listed) {
    let Some(coin) = code(row, "coin") else {
        listed.doubt_all("a balance without a coin; none can be closed");
        return;
    };
    let holding = Holding::Trading(coin.to_string());
    let places = (lookup.places)(coin);
    let owes = positive(row, loan, places).ok().flatten() != Some(0);
    listed.loans.push((holding.clone(), owes));
    let state = coin_state(row, coin, loan, places, &mut listed.notes);
    listed.add(holding, mark, state);
}

fn coin_state(
    row: &Value,
    coin: &str,
    loan_name: &str,
    places: u8,
    notes: &mut Vec<String>,
) -> Result<State, BadNumber> {
    let current = required(row, "balanceOriginal", places)?;
    let equity = optional(row, "equity", places)?;
    let available = optional(row, "available", places)?;
    let locked = positive(row, "locked", places)?;
    let loan = positive(row, loan_name, places)?;
    let is_empty = current == 0
        && equity == Some(0)
        && loan == Some(0)
        && [available, locked].iter().all(|v| v.unwrap_or(0) == 0);
    if is_empty {
        return Ok(State::Closed);
    }
    let mut values = decimals(PLACES, places, places);
    values.extend([
        (KEY_CASH_CURRENT, Some(current)),
        (KEY_CASH_AVAIL, available),
        (KEY_CASH_BLOCKED, locked),
        (KEY_CASH_EQUITY, equity),
    ]);
    if loan_name == "loan" {
        values.push((KEY_CASH_DEBT, debt(current, equity, loan)));
        if loan.is_some() && values.last().is_some_and(|(_, debt)| debt.is_none()) {
            notes.push(format!(
                "{coin}: more may be owed than the loans; CASH_DEBT is not published"
            ));
        }
        check_balance(row, coin, places, (current, loan), notes)?;
    }
    Ok(State::Open(values))
}

/// The borrowed amount, unless more can be owed than that.
fn debt(current: i64, equity: Option<i64>, loan: Option<i64>) -> Option<i64> {
    let (equity, loan) = equity.zip(loan)?;
    (current >= 0 && equity.saturating_add(loan) >= 0).then_some(loan)
}

/// `balance` is what is left of `balanceOriginal` after the loans.
fn check_balance(
    row: &Value,
    coin: &str,
    places: u8,
    (current, loan): (i64, Option<i64>),
    notes: &mut Vec<String>,
) -> Result<(), BadNumber> {
    let balance = optional(row, "balance", places)?;
    let expected = loan.and_then(|loan| current.checked_sub(loan));
    let differs = balance
        .zip(expected)
        .is_some_and(|(balance, expected)| balance.abs_diff(expected) > ROUNDING.unsigned_abs());
    if differs {
        notes.push(format!(
            "{coin}: balance is not balanceOriginal less the loans"
        ));
    }
    Ok(())
}

/// The answer of `account/funding-assets`. It has no time, so `mark` is when it was asked for.
pub(crate) fn funding(rows: &[Value], mark: u64, lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::new();
    for row in rows {
        let Some(coin) = code(row, "coin") else {
            listed.doubt_all("a funding balance without a coin; none can be closed");
            continue;
        };
        let state = funding_coin(row, (lookup.places)(coin));
        listed.add(Holding::Funding(coin.to_string()), Some(mark), state);
    }
    listed
}

fn funding_coin(row: &Value, places: u8) -> Result<State, BadNumber> {
    let current = positive(row, "balance", places)?.ok_or(BadNumber)?;
    let available = positive(row, "available", places)?;
    let frozen = positive(row, "frozen", places)?;
    if current == 0 && frozen.unwrap_or(0) == 0 {
        return Ok(State::Closed);
    }
    let mut values = decimals(PLACES, places, places);
    let sent: [(KeyId, Option<i64>); 3] = [
        (KEY_CASH_CURRENT, Some(current)),
        (KEY_CASH_AVAIL, available),
        (KEY_CASH_BLOCKED, frozen),
    ];
    values.extend(sent);
    Ok(State::Open(values))
}

#[cfg(test)]
mod tests;
