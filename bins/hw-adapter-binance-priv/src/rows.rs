//! The answers of the exchange as holdings. Nothing here asks anything or knows the time.
//!
//! Amounts and sizes are texts. An empty one means that the value is not given, and is not zero.
//! A missing field means that the form of the answer has changed.

pub(crate) mod earn;
pub(crate) mod funding;
pub(crate) mod futures;
pub(crate) mod margin;
pub(crate) mod options;
pub(crate) mod overview;
pub(crate) mod pm;
pub(crate) mod spot;

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{amount, size, BadNumber, Row, Slot, State, PLACES};
use hw_types::keys::{KEY_AMT_DECIMALS, KEY_DECIMALS, KEY_QTY_DECIMALS};
use hw_types::KeyId;
use serde_json::Value;

use crate::holding::{Holding, Part};

/// What a missing row of a whole answer means, beyond what the table does with it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum Unproven {
    /// It is closed, after as many answers as the part demands.
    #[default]
    Nothing,
    /// Nothing says which holdings an answer lists, so none of them is closed by it.
    All,
    /// A symbol that is listed without the row of this side proves nothing. With `hedge` the
    /// sides are long and short, else there is one.
    SidesOf {
        symbols: BTreeSet<String>,
        hedge: bool,
    },
}

impl Unproven {
    /// Whether the missing `holding` must stay, as one that nobody knows about.
    pub(crate) fn keeps(&self, holding: &Holding) -> bool {
        match self {
            Self::Nothing => false,
            Self::All => true,
            Self::SidesOf { symbols, hedge } => match holding {
                // A side that the account no longer has is gone like any other.
                Holding::Position { symbol, slot, .. } => {
                    symbols.contains(symbol) && (*slot != Slot::Net) == *hedge
                }
                Holding::Limit { .. }
                | Holding::Coin { .. }
                | Holding::Isolated { .. }
                | Holding::Total { .. } => false,
            },
        }
    }
}

/// What one part of an answer lists.
#[derive(Debug)]
pub(crate) struct Listed {
    pub(crate) part: Part,
    pub(crate) rows: Vec<Row<Holding>>,
    /// Not if there is a row and nobody knows which holding it is.
    pub(crate) is_whole: bool,
    /// The pages of the answer do not fit together: nothing of it is used, and it is asked
    /// for again soon.
    pub(crate) is_torn: bool,
    pub(crate) unproven: Unproven,
    /// The order mark of the answer if its rows carry times of the exchange. Else the session
    /// numbers them.
    pub(crate) mark: Option<u64>,
    /// Problems for the log, without amounts.
    pub(crate) notes: Vec<String>,
    /// The zero of the cash coin of spot was added, because the answer does not list it.
    pub(crate) is_cash_filled: bool,
    /// The time of the exchange, if options that have expired by then and are missing may be
    /// counted as gone.
    pub(crate) lapses_at: Option<u64>,
}

impl Listed {
    pub(crate) fn new(part: Part) -> Self {
        Self {
            part,
            rows: Vec::new(),
            is_whole: true,
            is_torn: false,
            unproven: Unproven::Nothing,
            mark: None,
            notes: Vec::new(),
            is_cash_filled: false,
            lapses_at: None,
        }
    }

    /// An answer of which nothing can be used. It closes nothing.
    pub(crate) fn unreadable(part: Part, note: String) -> Self {
        let mut listed = Self::new(part);
        listed.gap(note);
        listed
    }

    /// Something is there, and nobody knows which holding it is.
    pub(crate) fn gap(&mut self, note: impl Into<String>) {
        self.is_whole = false;
        self.notes.push(note.into());
    }

    pub(crate) fn push(&mut self, holding: Holding, state: State) {
        if state == State::Unclear {
            let item = hw_crypto_priv::Holding::item(&holding);
            self.notes
                .push(format!("{item}: a value is not understood; it is stale"));
        }
        let mark = Some(0);
        self.rows.push(Row {
            holding,
            mark,
            state,
        });
    }
}

/// The decimal places of amounts in each coin.
pub(crate) type Places<'a> = &'a dyn Fn(&str) -> u8;

pub(crate) fn text<'a>(row: &'a Value, name: &str) -> Option<&'a str> {
    row.get(name)?.as_str()
}

/// A name of the exchange that can be part of a path.
pub(crate) fn code<'a>(row: &'a Value, name: &str) -> Option<&'a str> {
    text(row, name).filter(|code| !code.trim().is_empty())
}

/// A list, either the whole answer or a field of it.
pub(crate) fn list<'a>(body: &'a Value, field: Option<&str>) -> Option<&'a Vec<Value>> {
    let list = match field {
        Some(field) => body.get(field)?,
        None => body,
    };
    list.as_array()
}

/// The largest number of 64 bits, at 8 places. Binance writes it where it means that there is
/// no end; it is no amount.
const ENDLESS: &str = "92233720368.54775807";

/// An amount or a price. `None` if it is not given: an empty field, or an endless one.
pub(crate) fn field(row: &Value, name: &str, places: u8) -> Result<Option<i64>, BadNumber> {
    let text = text(row, name).ok_or(BadNumber)?;
    if text == ENDLESS {
        return Ok(None);
    }
    amount(text, places)
}

/// An amount that must be given.
pub(crate) fn need(row: &Value, name: &str, places: u8) -> Result<i64, BadNumber> {
    field(row, name, places)?.ok_or(BadNumber)
}

/// A size of a position, which must be exact.
pub(crate) fn exact(row: &Value, name: &str) -> Result<i64, BadNumber> {
    size(text(row, name).ok_or(BadNumber)?, PLACES)?.ok_or(BadNumber)
}

/// A whole number such as a leverage, sent as a number or a text.
pub(crate) fn whole(row: &Value, name: &str) -> Result<i64, BadNumber> {
    let value = row.get(name).ok_or(BadNumber)?;
    let number = match value.as_str() {
        Some(text) => text.parse().ok(),
        None => value.as_i64(),
    };
    number.ok_or(BadNumber)
}

/// One value of a holding, or why it cannot be read.
pub(crate) type Field = (KeyId, Result<Option<i64>, BadNumber>);

/// The values of a holding, with its decimal places. One that is not understood makes the whole
/// holding stale.
pub(crate) fn open(money: u8, fields: Vec<Field>) -> State {
    let places = [
        (KEY_DECIMALS, PLACES),
        (KEY_QTY_DECIMALS, PLACES),
        (KEY_AMT_DECIMALS, money),
    ];
    let mut values: BTreeMap<KeyId, Option<i64>> = places
        .map(|(key, count)| (key, Some(count.into())))
        .into_iter()
        .collect();
    for (key, value) in fields {
        let Ok(value) = value else {
            return State::Unclear;
        };
        values.insert(key, value);
    }
    State::Open(values.into_iter().collect())
}
