//! Rows of `private/get_positions` and of the positions in `user.changes`.

use hw_crypto_priv::{BadNumber, Values, PLACES};
use hw_types::keys::{
    KEY_MARK_PRICE, KEY_POS_AVG_PRICE, KEY_POS_CURRENT, KEY_POS_IM, KEY_POS_MM, KEY_POS_VM,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::{decimals, exact, number, Lookup};
use crate::holding::Contract;
use crate::instruments::{Contracts, Instrument};

/// What a row says about its position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Found {
    Open(Values),
    /// The size is 0. The values are the zeros that are true then.
    Flat(Values),
    /// A value of it was not understood.
    Unclear,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Position {
    pub(crate) contract: Contract,
    pub(crate) found: Found,
}

/// What a list of positions says.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Positions {
    pub(crate) rows: Vec<Position>,
    /// Not if there is a row and nobody knows which position it is.
    pub(crate) is_partial: bool,
    /// Problems for the log, without amounts.
    pub(crate) notes: Vec<String>,
    /// A name is not in the list of instruments.
    pub(crate) has_unknown: bool,
    /// A row of spot, which is a balance.
    pub(crate) has_spot: bool,
}

/// A row is about another account than the key's. Nothing of the message may be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Foreign;

#[derive(Deserialize)]
struct Row<'a> {
    instrument_name: Option<String>,
    kind: Option<String>,
    direction: Option<String>,
    #[serde(borrow)]
    user_id: Option<&'a RawValue>,
    #[serde(borrow)]
    size: Option<&'a RawValue>,
    #[serde(borrow)]
    size_currency: Option<&'a RawValue>,
    #[serde(borrow)]
    average_price: Option<&'a RawValue>,
    #[serde(borrow)]
    mark_price: Option<&'a RawValue>,
    #[serde(borrow)]
    floating_profit_loss: Option<&'a RawValue>,
    #[serde(borrow)]
    total_profit_loss: Option<&'a RawValue>,
    #[serde(borrow)]
    initial_margin: Option<&'a RawValue>,
    #[serde(borrow)]
    maintenance_margin: Option<&'a RawValue>,
}

/// `uid` is the account of the key, as the digits of its number.
// ASSUMED: a row with size 0 is a closed position. A message has the same fields as a load.
pub(crate) fn positions(
    rows: &[&RawValue],
    uid: &str,
    lookup: &Lookup<'_>,
) -> Result<Positions, Foreign> {
    let mut all = Positions::default();
    for raw in rows {
        let Ok(row) = serde_json::from_str::<Row<'_>>(raw.get()) else {
            all.unnamed("a position that cannot be read; none can be closed");
            continue;
        };
        if row.user_id.map(RawValue::get) != Some(uid) {
            return Err(Foreign);
        }
        all.take(&row, lookup);
    }
    Ok(all)
}

impl Positions {
    fn unnamed(&mut self, note: &str) {
        self.is_partial = true;
        self.notes.push(note.to_string());
    }

    fn take(&mut self, row: &Row<'_>, lookup: &Lookup<'_>) {
        if row.kind.as_deref() == Some("spot") {
            self.has_spot = true;
            return;
        }
        let name = row.instrument_name.as_deref();
        let Some(name) = name.filter(|name| !name.trim().is_empty()) else {
            self.unnamed("a position without an instrument; none can be closed");
            return;
        };
        let instrument = (lookup.instrument)(name);
        let contract = contract(name, instrument.as_ref());
        let found = match instrument {
            None => {
                self.has_unknown = true;
                let note = format!("{name} is not in the exchange's list; it is stale");
                self.notes.push(note);
                Found::Unclear
            }
            Some(instrument) => found(row, &instrument, lookup).unwrap_or_else(|problem| {
                self.notes.push(format!("{name}: {problem}; it is stale"));
                Found::Unclear
            }),
        };
        self.rows.push(Position { contract, found });
    }
}

fn contract(name: &str, instrument: Option<&Instrument>) -> Contract {
    let (currency, unit) = instrument.map_or(("", ""), |it| {
        let is_inverse_future = it.kind == Contracts::Future && !it.is_linear;
        let unit = if is_inverse_future { "USD" } else { &it.base };
        (it.settlement.as_str(), unit)
    });
    Contract {
        name: name.to_string(),
        currency: currency.to_string(),
        unit: unit.to_string(),
    }
}

/// Why a row is not understood. The texts have no value of the row.
type Problem = &'static str;

fn found(row: &Row<'_>, instrument: &Instrument, lookup: &Lookup<'_>) -> Result<Found, Problem> {
    let kind = match row.kind.as_deref() {
        Some("future") => Contracts::Future,
        Some("option") => Contracts::Option,
        Some("future_combo" | "option_combo") => return Err("combinations are not supported"),
        _ => return Err("unknown kind"),
    };
    if kind != instrument.kind {
        return Err("another kind than in the list");
    }
    let size = exact(row.size).ok().flatten();
    let size = size.ok_or("the size cannot be read exactly")?;
    match (row.direction.as_deref(), size.signum()) {
        (Some("buy" | "sell" | "zero"), 0) | (Some("buy"), 1) | (Some("sell"), -1) => {}
        _ => return Err("the direction does not fit the size"),
    }
    let money = (lookup.places)(&instrument.settlement);
    let mut values = decimals(instrument.price_places, PLACES, money);
    values.push((KEY_POS_CURRENT, Some(size)));
    if size == 0 {
        let zeros = [KEY_POS_VM, KEY_POS_IM, KEY_POS_MM];
        values.extend(zeros.map(|key| (key, Some(0))));
        return Ok(Found::Flat(values));
    }
    let is_linear_future = kind == Contracts::Future && instrument.is_linear;
    if is_linear_future && !agrees(row, size, instrument.min_trade) {
        return Err("the size and the size in the base coin differ");
    }
    add_values(row, instrument, money, values).map_err(|BadNumber| "a number cannot be read")
}

/// The size of a linear future is in the base coin, so both sizes must be the same within the
/// smallest trade.
fn agrees(row: &Row<'_>, size: i64, min_trade: i64) -> bool {
    let in_base = number(row.size_currency, PLACES).ok().flatten();
    in_base.is_some_and(|base| size.abs_diff(base) <= min_trade.unsigned_abs())
}

fn add_values(
    row: &Row<'_>,
    instrument: &Instrument,
    money: u8,
    mut values: Values,
) -> Result<Found, BadNumber> {
    let price = instrument.price_places;
    // Futures settle every day, so the older profit is in the balance already. Options do not.
    let profit = match instrument.kind {
        Contracts::Future => row.floating_profit_loss,
        Contracts::Option => row.total_profit_loss,
    };
    values.extend([
        (KEY_POS_AVG_PRICE, number(row.average_price, price)?),
        (KEY_MARK_PRICE, number(row.mark_price, price)?),
        (KEY_POS_VM, number(profit, money)?),
        (KEY_POS_IM, number(row.initial_margin, money)?),
        (KEY_POS_MM, number(row.maintenance_margin, money)?),
    ]);
    Ok(Found::Open(values))
}
