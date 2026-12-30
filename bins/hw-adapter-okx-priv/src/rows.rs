//! The answers of the exchange as holdings.
//!
//! All numbers are texts. An empty one means that the value does not apply, and is not zero.

use std::collections::BTreeSet;

use hw_crypto_priv::{amount, size, BadNumber, Margin, Row, Slot, State, Values, PLACES};
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT,
    KEY_CASH_DEBT, KEY_CASH_EQUITY, KEY_DECIMALS, KEY_MARK_PRICE, KEY_POS_AVG_PRICE,
    KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_LEVERAGE, KEY_POS_LIQ_PRICE, KEY_POS_MM, KEY_POS_VM,
    KEY_QTY_DECIMALS,
};
use hw_types::KeyId;
use serde_json::Value;

use crate::holding::Holding;
use crate::instruments::{Instrument, InstrumentId, InstrumentType};

/// What an answer lists.
pub(crate) struct Listed {
    pub(crate) rows: Vec<Row<Holding>>,
    /// Not if there is a row and nobody knows which holding it is.
    pub(crate) is_whole: bool,
    /// Problems for the log, without amounts.
    pub(crate) notes: Vec<String>,
}

impl Listed {
    pub(crate) fn new() -> Self {
        Self {
            rows: Vec::new(),
            is_whole: true,
            notes: Vec::new(),
        }
    }
}

/// Where an answer about the account comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// An answer to a question. What it does not have, the account does not have.
    Load,
    /// The first page of a snapshot of the stream. It has the totals.
    FirstPage,
    /// A further page or a change. It may lack the totals.
    Message,
}

/// How the numbers become whole ones.
pub(crate) struct Lookup<'a> {
    pub(crate) instrument: &'a dyn Fn(&InstrumentId) -> Option<Instrument>,
    /// The decimal places of amounts in a coin.
    pub(crate) places: &'a dyn Fn(&str) -> u8,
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

fn mark(row: &Value) -> Option<u64> {
    text(row, "uTime")?.parse().ok()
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

/// The instruments whose list the positions need.
pub(crate) fn instruments_of(data: &[Value]) -> BTreeSet<InstrumentId> {
    let id = |row| {
        let kind = InstrumentType::parse(text(row, "instType")?)?;
        Some((kind, code(row, "instId")?.to_string()))
    };
    data.iter().filter_map(id).collect()
}

/// The answer of `account/positions`. It has all positions.
pub(crate) fn positions(data: &[Value], lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::new();
    for row in data {
        let type_name = text(row, "instType").unwrap_or_default();
        if type_name == "EVENTS" {
            // Nothing of them was ever published.
            let note = "positions in event contracts are not supported and not shown";
            listed.notes.push(note.to_string());
            continue;
        }
        let known = InstrumentType::parse(type_name);
        let Some((kind, holding)) = known.zip(known.and_then(|kind| position(kind, row))) else {
            listed.is_whole = false;
            let note = "a position of an unknown kind, side or margin mode; none can be closed";
            listed.notes.push(note.to_string());
            continue;
        };
        let state = position_state(kind, row, &holding, lookup, &mut listed.notes);
        listed.rows.push(Row {
            holding,
            mark: mark(row),
            state,
        });
    }
    listed
}

/// Which position it is. `None` if that is not certain.
fn position(kind: InstrumentType, row: &Value) -> Option<Holding> {
    let id = code(row, "instId")?.to_string();
    let currency = code(row, "ccy")?.to_string();
    let margin = match text(row, "mgnMode")? {
        "cross" => Margin::Cross,
        "isolated" => Margin::Isolated,
        _ => return None,
    };
    let slot = match text(row, "posSide")? {
        "net" => Slot::Net,
        "long" => Slot::Long,
        "short" => Slot::Short,
        _ => return None,
    };
    match kind {
        InstrumentType::Swap | InstrumentType::Futures | InstrumentType::Option => {
            Some(Holding::Contract {
                instrument: id,
                currency,
                slot,
                margin,
            })
        }
        // Its side is in the currency of the position.
        InstrumentType::Margin => (slot == Slot::Net).then_some(Holding::SpotMargin {
            pair: id,
            currency,
            margin,
        }),
    }
}

fn position_state(
    kind: InstrumentType,
    row: &Value,
    holding: &Holding,
    lookup: &Lookup<'_>,
    notes: &mut Vec<String>,
) -> State {
    let id = text(row, "instId").unwrap_or_default().to_string();
    let Some(instrument) = (lookup.instrument)(&(kind, id.clone())) else {
        notes.push(format!("{id} is not in the exchange's list; it is stale"));
        return State::Unclear;
    };
    let (size, places) = match holding {
        Holding::Contract { slot, .. } => (contract_size(row, *slot), PLACES),
        Holding::SpotMargin { .. } => {
            if text(row, "posCcy") == Some(&instrument.quote) && !is_zero(row, "pos") {
                notes.push(format!(
                    "{id}: OKX does not say in what a short is counted; it is stale"
                ));
                return State::Unclear;
            }
            let places = (lookup.places)(&instrument.base);
            (margin_size(row, &instrument.base, places), places)
        }
        Holding::Trading(_) | Holding::Funding(_) | Holding::Total | Holding::CurrencyTotal(_) => {
            return State::Unclear
        }
    };
    let money = (lookup.places)(text(row, "ccy").unwrap_or_default());
    let decimals = decimals(instrument.places, places, money);
    state_of(size.and_then(|size| position_values(row, size, instrument.places, money, decimals)))
}

/// In contracts, negative if short. It must be exact.
fn contract_size(row: &Value, slot: Slot) -> Result<i64, BadNumber> {
    let sent = size(text(row, "pos").ok_or(BadNumber)?, PLACES)?.ok_or(BadNumber)?;
    match slot {
        Slot::Net => Ok(sent),
        Slot::Long | Slot::Short if sent < 0 => Err(BadNumber),
        Slot::Long => Ok(sent),
        Slot::Short => sent.checked_neg().ok_or(BadNumber),
    }
}

/// Whether the text is a zero, not only one after rounding.
fn is_zero(row: &Value, name: &str) -> bool {
    let text = text(row, name).unwrap_or_default();
    text.contains('0') && text.bytes().all(|byte| byte == b'0' || byte == b'.')
}

/// In coins. It has more places than any order, because fees are taken from it. Without a size
/// it has no side.
fn margin_size(row: &Value, base: &str, places: u8) -> Result<i64, BadNumber> {
    let is_long = !base.is_empty() && text(row, "posCcy") == Some(base);
    let sent = required(row, "pos", places)?;
    let is_known = is_zero(row, "pos") || (is_long && sent >= 0);
    is_known.then_some(sent).ok_or(BadNumber)
}

/// The margins of a single position are left out: OKX contradicts itself about their unit.
fn position_values(
    row: &Value,
    size: i64,
    price: u8,
    money: u8,
    mut values: Values,
) -> Result<State, BadNumber> {
    // Margin can be left in an isolated position without a size. Then it is still there.
    let has_margin = optional(row, "margin", PLACES)?.is_some_and(|margin| margin != 0);
    if size == 0 && !has_margin {
        return Ok(State::Closed);
    }
    let sent = |key, name, places| Ok((key, optional(row, name, places)?));
    values.extend([
        (KEY_POS_CURRENT, Some(size)),
        sent(KEY_POS_AVG_PRICE, "avgPx", price)?,
        sent(KEY_MARK_PRICE, "markPx", price)?,
        sent(KEY_POS_LIQ_PRICE, "liqPx", price)?,
        sent(KEY_POS_LEVERAGE, "lever", PLACES)?,
        sent(KEY_POS_VM, "upl", money)?,
    ]);
    Ok(State::Open(values))
}

/// The answer of `account/balance`, or a message about the account. `None` if it is not about one
/// account. A load or first page without a total makes it stale; after another message it stays
/// as it was.
pub(crate) fn balance(data: &[Value], source: Source, lookup: &Lookup<'_>) -> Option<Listed> {
    let [account] = data else {
        return None;
    };
    let coins = account.get("details")?.as_array()?;
    let mut listed = Listed::new();
    if source != Source::Message || code(account, "totalEq").is_some() {
        listed.rows.push(Row {
            holding: Holding::Total,
            mark: mark(account),
            state: state_of(total(account, source)),
        });
    }
    for row in coins {
        let Some(coin) = code(row, "ccy") else {
            listed.is_whole = false;
            let note = "a balance without a currency; none can be closed";
            listed.notes.push(note.to_string());
            continue;
        };
        let places = (lookup.places)(coin);
        listed.rows.push(Row {
            holding: Holding::Trading(coin.to_string()),
            mark: mark(row),
            state: state_of(trading_coin(row, places)),
        });
        let has_margin = |name| text(row, name).is_some_and(|text| !text.is_empty());
        // Only where each currency has a margin of its own.
        if has_margin("imr") || has_margin("mmr") {
            listed.rows.push(Row {
                holding: Holding::CurrencyTotal(coin.to_string()),
                mark: mark(row),
                state: state_of(currency_total(row, places)),
            });
        }
        note_hidden_money(row, coin, &mut listed.notes);
    }
    Some(listed)
}

fn note_hidden_money(row: &Value, coin: &str, notes: &mut Vec<String>) {
    let is_used = |name| !matches!(optional(row, name, PLACES), Ok(None | Some(0)));
    if is_used("stgyEq") {
        notes.push(format!(
            "{coin}: money in trading bots is only in CASH_EQUITY"
        ));
    }
    if ["spotIsoBal", "smtSyncEq", "spotCopyTradingEq"]
        .into_iter()
        .any(is_used)
    {
        notes.push(format!("{coin}: money in copy trading is not shown"));
    }
}

/// `names` of the exchange for the keys, all with the same places.
fn money_values(row: &Value, places: u8, names: &[(KeyId, &str)]) -> Result<Values, BadNumber> {
    let mut values = decimals(PLACES, places, places);
    for (key, name) in names {
        values.push((*key, optional(row, name, places)?));
    }
    Ok(values)
}

fn trading_coin(row: &Value, places: u8) -> Result<State, BadNumber> {
    let current = required(row, "cashBal", places)?;
    let equity = optional(row, "eq", places)?;
    let (loan, interest) = (
        optional(row, "liab", places)?,
        optional(row, "interest", places)?,
    );
    let debt = match loan.zip(interest) {
        // Together they are the negative equity, so neither contains the other.
        Some((loan, interest)) if loan >= 0 && interest >= 0 => {
            Some(loan.checked_add(interest).ok_or(BadNumber)?)
        }
        Some(_) => return Err(BadNumber),
        None => None,
    };
    if current == 0 && equity == Some(0) && debt.unwrap_or(0) == 0 {
        return Ok(State::Closed);
    }
    let names = [
        (KEY_CASH_CURRENT, "cashBal"),
        (KEY_CASH_AVAIL, "availBal"),
        (KEY_CASH_BLOCKED, "frozenBal"),
        (KEY_CASH_EQUITY, "eq"),
    ];
    let mut values = money_values(row, places, &names)?;
    values.push((KEY_CASH_DEBT, debt));
    Ok(State::Open(values))
}

/// In a message a field that is not there keeps its value. Only a load takes it away.
fn total(account: &Value, source: Source) -> Result<State, BadNumber> {
    required(account, "totalEq", PLACES)?;
    let names = [
        (KEY_CASH_EQUITY, "totalEq"),
        (KEY_CASH_COLLATERAL, "adjEq"),
        (KEY_CASH_AVAIL, "availEq"),
        (KEY_POS_IM, "imr"),
        (KEY_POS_MM, "mmr"),
        (KEY_POS_VM, "upl"),
    ];
    let mut values = money_values(account, PLACES, &names)?;
    if source != Source::Load {
        values.retain(|(_, value)| value.is_some());
    }
    Ok(State::Open(values))
}

fn currency_total(row: &Value, places: u8) -> Result<State, BadNumber> {
    let names = [
        (KEY_CASH_EQUITY, "eq"),
        (KEY_CASH_AVAIL, "availEq"),
        (KEY_POS_IM, "imr"),
        (KEY_POS_MM, "mmr"),
        (KEY_POS_VM, "upl"),
    ];
    money_values(row, places, &names).map(State::Open)
}

/// The answer of `asset/balances`. It has no time, so `asked` is when it was asked for.
pub(crate) fn funding(data: &[Value], asked: u64, lookup: &Lookup<'_>) -> Listed {
    let mut listed = Listed::new();
    for row in data {
        let Some(coin) = code(row, "ccy") else {
            listed.is_whole = false;
            let note = "a funding balance without a currency; none can be closed";
            listed.notes.push(note.to_string());
            continue;
        };
        listed.rows.push(Row {
            holding: Holding::Funding(coin.to_string()),
            mark: Some(asked),
            state: state_of(funding_coin(row, (lookup.places)(coin))),
        });
    }
    listed
}

fn funding_coin(row: &Value, places: u8) -> Result<State, BadNumber> {
    if required(row, "bal", places)? == 0 && optional(row, "frozenBal", places)?.unwrap_or(0) == 0 {
        return Ok(State::Closed);
    }
    let names = [
        (KEY_CASH_CURRENT, "bal"),
        (KEY_CASH_AVAIL, "availBal"),
        (KEY_CASH_BLOCKED, "frozenBal"),
    ];
    money_values(row, places, &names).map(State::Open)
}

#[cfg(test)]
mod tests;
