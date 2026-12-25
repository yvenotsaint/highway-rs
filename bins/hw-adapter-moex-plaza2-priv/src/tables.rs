//! The tables of money and positions, and what is used of their rows.

use hw_cgate::{Decimal, Row};
use hw_plaza2::columns::{Binder, DecimalColumn, IntColumn, SchemeError, TextColumn};
use hw_plaza2::contracts::path_code;
use hw_plaza2::replica::Columns;

/// `part`: the money of a client or firm.
pub(crate) struct MoneyColumns {
    account: TextColumn,
    opening: DecimalColumn,
    current: DecimalColumn,
    free: DecimalColumn,
    blocked: DecimalColumn,
    pledged: DecimalColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Money {
    pub(crate) account: String,
    pub(crate) opening: Option<Decimal>,
    pub(crate) current: Option<Decimal>,
    pub(crate) free: Option<Decimal>,
    pub(crate) blocked: Option<Decimal>,
    pub(crate) pledged: Option<Decimal>,
}

pub(crate) fn bind_money(binder: &Binder<'_>) -> Result<MoneyColumns, SchemeError> {
    Ok(MoneyColumns {
        account: binder.text("client_code")?,
        opening: binder.decimal("money_old")?,
        current: binder.decimal("money_amount")?,
        free: binder.decimal("money_free")?,
        blocked: binder.decimal("money_blocked")?,
        pledged: binder.decimal("money_pledge_amount")?,
    })
}

impl Columns for MoneyColumns {
    type Record = Money;

    fn decode(&self, row: &Row<'_>) -> Option<Money> {
        Some(Money {
            account: path_code(self.account.get(row)?)?,
            opening: self.opening.get(row),
            current: self.current.get(row),
            free: self.free.get(row),
            blocked: self.blocked.get(row),
            pledged: self.pledged.get(row),
        })
    }
}

/// `position`: what a client or firm holds of one contract.
pub(crate) struct PositionColumns {
    account: TextColumn,
    isin_id: IntColumn,
    current: IntColumn,
    opening: IntColumn,
    average_price: DecimalColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Position {
    pub(crate) account: String,
    pub(crate) isin_id: i64,
    /// Negative if short.
    pub(crate) current: i64,
    pub(crate) opening: i64,
    pub(crate) average_price: Option<Decimal>,
}

pub(crate) fn bind_position(binder: &Binder<'_>) -> Result<PositionColumns, SchemeError> {
    Ok(PositionColumns {
        account: binder.text("client_code")?,
        isin_id: binder.int("isin_id")?,
        current: binder.int("xpos")?,
        opening: binder.int("xopen_qty")?,
        average_price: binder.decimal("waprice")?,
    })
}

impl Columns for PositionColumns {
    type Record = Position;

    fn decode(&self, row: &Row<'_>) -> Option<Position> {
        Some(Position {
            account: path_code(self.account.get(row)?)?,
            isin_id: self.isin_id.get(row)?,
            current: self.current.get(row)?,
            opening: self.opening.get(row)?,
            average_price: self.average_price.get(row),
        })
    }
}
