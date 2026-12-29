//! Rows of `private/get_account_summaries`, of `private/get_account_summary` and of
//! `user.portfolio`.

use hw_crypto_priv::{BadNumber, Values, PLACES};
use hw_types::keys::{
    KEY_CASH_AVAIL, KEY_CASH_BLOCKED, KEY_CASH_COLLATERAL, KEY_CASH_CURRENT, KEY_CASH_EQUITY,
    KEY_POS_IM, KEY_POS_MM,
};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::{decimals, is_currency, number, Lookup};

/// Which totals there are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Family {
    /// Each currency is a margin account of its own.
    Segregated,
    /// The whole account, counted in dollars.
    Cross,
}

/// One row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Coin {
    pub(crate) name: String,
    /// The balances. `None` if a number of them is not understood.
    pub(crate) values: Option<Values>,
    /// All of them are 0 or missing.
    pub(crate) is_nothing: bool,
    /// The balance and the equity are both 0.
    pub(crate) is_empty: bool,
    /// `CASH_BLOCKED` alone. Only answers have it.
    pub(crate) blocked: Option<i64>,
    /// The margin model, if the row has one that is known and agrees with its flags.
    pub(crate) family: Option<Family>,
    /// The row has no `margin_model` at all.
    pub(crate) is_model_absent: bool,
    /// `cross_collateral_enabled`, if the row has it.
    pub(crate) cross_flag: Option<bool>,
    /// The margin account of this currency, in segregated models. `None` inside if it is not
    /// understood.
    pub(crate) own_total: Option<Values>,
    /// The margin account of everything, in cross models.
    cross: Option<Cross>,
}

/// The four amounts in dollars, and whether they are understood.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Cross {
    /// The decimal places of the amounts.
    places: u8,
    amounts: Option<[Option<i64>; 4]>,
}

/// What a list of rows says.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Summaries {
    pub(crate) coins: Vec<Coin>,
    /// Not if there is a row and nobody knows which currency it is.
    pub(crate) is_partial: bool,
    /// Problems for the log, without amounts.
    pub(crate) notes: Vec<String>,
}

#[derive(Deserialize)]
struct Row<'a> {
    currency: Option<String>,
    margin_model: Option<String>,
    cross_collateral_enabled: Option<bool>,
    portfolio_margining_enabled: Option<bool>,
    has_non_block_chain_equity: Option<bool>,
    #[serde(borrow)]
    balance: Option<&'a RawValue>,
    #[serde(borrow)]
    equity: Option<&'a RawValue>,
    #[serde(borrow)]
    available_withdrawal_funds: Option<&'a RawValue>,
    #[serde(borrow)]
    locked_balance: Option<&'a RawValue>,
    #[serde(borrow)]
    spot_reserve: Option<&'a RawValue>,
    #[serde(borrow)]
    additional_reserve: Option<&'a RawValue>,
    #[serde(borrow)]
    margin_balance: Option<&'a RawValue>,
    #[serde(borrow)]
    available_funds: Option<&'a RawValue>,
    #[serde(borrow)]
    initial_margin: Option<&'a RawValue>,
    #[serde(borrow)]
    maintenance_margin: Option<&'a RawValue>,
    #[serde(borrow)]
    total_equity_usd: Option<&'a RawValue>,
    #[serde(borrow)]
    total_margin_balance_usd: Option<&'a RawValue>,
    #[serde(borrow)]
    total_initial_margin_usd: Option<&'a RawValue>,
    #[serde(borrow)]
    total_maintenance_margin_usd: Option<&'a RawValue>,
}

pub(crate) fn summaries(rows: &[&RawValue], lookup: &Lookup<'_>) -> Summaries {
    let mut all = Summaries::default();
    for raw in rows {
        let Some(coin) = summary(raw, lookup) else {
            all.is_partial = true;
            let note = "a balance that cannot be read or has no plain currency";
            all.notes.push(note.to_string());
            continue;
        };
        if coin.values.is_none() {
            let note = format!("{}: a number cannot be read; it is stale", coin.name);
            all.notes.push(note);
        }
        all.coins.push(coin);
    }
    note_models(&mut all);
    note_elsewhere(rows, &mut all.notes);
    all
}

fn note_models(all: &mut Summaries) {
    if all.coins.iter().any(|coin| coin.family.is_none()) {
        let note = "a margin model is missing, unknown or does not fit; its totals are stale";
        all.notes.push(note.to_string());
    }
}

fn note_elsewhere(rows: &[&RawValue], notes: &mut Vec<String>) {
    let has_elsewhere = rows.iter().any(|raw| {
        let row = serde_json::from_str::<Row<'_>>(raw.get());
        row.is_ok_and(|row| row.has_non_block_chain_equity == Some(true))
    });
    if has_elsewhere {
        let note = "a part of the equity is held elsewhere, is credit or a pending loan";
        notes.push(note.to_string());
    }
}

/// One row. `None` if it is not clear which currency it is.
pub(crate) fn summary(raw: &RawValue, lookup: &Lookup<'_>) -> Option<Coin> {
    let row: Row<'_> = serde_json::from_str(raw.get()).ok()?;
    let name = row.currency.clone().filter(|name| is_currency(name))?;
    let places = (lookup.places)(&name);
    let family = family(&row);
    let balances = balances(&row, places).ok();
    let is_zero = |values: &Values| values.iter().all(|(_, v)| matches!(v, None | Some(0)));
    let is_nothing = balances.as_ref().is_some_and(|(values, _)| is_zero(values));
    let is_empty = balances.as_ref().is_some_and(|(values, _)| {
        let is_nil = |key| values.iter().any(|(k, v)| *k == key && *v == Some(0));
        is_nil(KEY_CASH_CURRENT) && is_nil(KEY_CASH_EQUITY)
    });
    let blocked = balances.as_ref().and_then(|(_, blocked)| *blocked);
    let values = balances.map(|(mut values, _)| {
        values.extend(decimals(PLACES, places, places));
        values
    });
    let is_segregated = family == Some(Family::Segregated);
    let own_total = is_segregated.then(|| own_total(&row, places).ok());
    let usd = (lookup.places)("USD");
    let cross = (family == Some(Family::Cross)).then(|| Cross {
        places: usd,
        amounts: cross_amounts(&row, usd).ok(),
    });
    Some(Coin {
        name,
        values,
        is_nothing,
        is_empty,
        blocked,
        family,
        is_model_absent: row.margin_model.is_none(),
        cross_flag: row.cross_collateral_enabled,
        own_total: own_total.flatten(),
        cross,
    })
}

fn family(row: &Row<'_>) -> Option<Family> {
    let (family, is_portfolio) = match row.margin_model.as_deref()? {
        "segregated_sm" => (Family::Segregated, false),
        "segregated_pm" => (Family::Segregated, true),
        "cross_sm" => (Family::Cross, false),
        "cross_pm" => (Family::Cross, true),
        _ => return None,
    };
    let fits = |sent: Option<bool>, expected| sent.is_none_or(|sent| sent == expected);
    let is_cross = family == Family::Cross;
    let is_right = fits(row.cross_collateral_enabled, is_cross)
        && fits(row.portfolio_margining_enabled, is_portfolio);
    is_right.then_some(family)
}

/// The balances without their places, and `CASH_BLOCKED` alone.
fn balances(row: &Row<'_>, places: u8) -> Result<(Values, Option<i64>), BadNumber> {
    let current = number(row.balance, places)?.ok_or(BadNumber)?;
    let mut values = vec![
        (KEY_CASH_CURRENT, Some(current)),
        (KEY_CASH_EQUITY, number(row.equity, places)?),
        (
            KEY_CASH_AVAIL,
            number(row.available_withdrawal_funds, places)?,
        ),
    ];
    // Only the sum of all three says how much is blocked. The stream does not have them all.
    let parts = [
        number(row.locked_balance, places)?,
        number(row.spot_reserve, places)?,
        number(row.additional_reserve, places)?,
    ];
    let blocked = match parts {
        [Some(a), Some(b), Some(c)] => {
            let sum = a.checked_add(b).and_then(|sum| sum.checked_add(c));
            Some(sum.ok_or(BadNumber)?)
        }
        _ => None,
    };
    if let Some(blocked) = blocked {
        values.push((KEY_CASH_BLOCKED, Some(blocked)));
    }
    Ok((values, blocked))
}

fn own_total(row: &Row<'_>, places: u8) -> Result<Values, BadNumber> {
    let equity = number(row.equity, places)?.ok_or(BadNumber)?;
    let mut values = decimals(PLACES, places, places);
    values.extend([
        (KEY_CASH_EQUITY, Some(equity)),
        (KEY_CASH_COLLATERAL, number(row.margin_balance, places)?),
        (KEY_CASH_AVAIL, number(row.available_funds, places)?),
        (KEY_POS_IM, number(row.initial_margin, places)?),
        (KEY_POS_MM, number(row.maintenance_margin, places)?),
    ]);
    Ok(values)
}

fn cross_amounts(row: &Row<'_>, places: u8) -> Result<[Option<i64>; 4], BadNumber> {
    let equity = number(row.total_equity_usd, places)?.ok_or(BadNumber)?;
    Ok([
        Some(equity),
        number(row.total_margin_balance_usd, places)?,
        number(row.total_initial_margin_usd, places)?,
        number(row.total_maintenance_margin_usd, places)?,
    ])
}

/// The one total of a cross account: from the row of USDC, else from the first by name. It is
/// the same whole amount in every row, so it is never added up. `None` if no row has it;
/// `Some(None)` if that row is not understood. Also whether the rows differ by more than 0.01 %.
// ASSUMED: the totals in dollars are the same in every row. A row without the two flags of
// the margin model does not contradict its name. The three parts of what is blocked do not
// overlap.
pub(crate) fn cross_total(coins: &[Coin]) -> Option<(Option<Values>, bool)> {
    let with_total = coins.iter().filter(|coin| coin.cross.is_some());
    let chosen = with_total
        .clone()
        .find(|coin| coin.name == "USDC")
        .or_else(|| with_total.clone().min_by(|a, b| a.name.cmp(&b.name)))?;
    let Cross { places, amounts } = *chosen.cross.as_ref()?;
    let differs = amounts.is_some_and(|published| {
        let mut all = with_total.filter_map(|coin| coin.cross.as_ref()?.amounts);
        all.any(|other| published.iter().zip(&other).any(|(a, b)| differs(*a, *b)))
    });
    let values = amounts.map(|[equity, collateral, initial, maintenance]| {
        let mut values = decimals(PLACES, places, places);
        values.extend([
            (KEY_CASH_EQUITY, equity),
            (KEY_CASH_COLLATERAL, collateral),
            (KEY_POS_IM, initial),
            (KEY_POS_MM, maintenance),
        ]);
        values
    });
    Some((values, differs))
}

/// By more than 0.01 %.
fn differs(a: Option<i64>, b: Option<i64>) -> bool {
    const PARTS: u128 = 10_000;
    a.zip(b).is_some_and(|(a, b)| {
        let gap = u128::from(a.abs_diff(b)).saturating_mul(PARTS);
        gap > u128::from(a.unsigned_abs())
    })
}
