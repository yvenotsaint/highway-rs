//! The tables of money and positions, and what is used of their rows.

use hw_cgate::{Decimal, Row};
use hw_plaza2::columns::{Binder, DecimalColumn, IntColumn, SchemeError, TextColumn};
use hw_plaza2::contracts::path_code;
use hw_plaza2::replica::Columns;
use hw_plaza2::scale;

/// `part`: the money of a client or firm.
pub(crate) struct MoneyColumns {
    account: TextColumn,
    opening: DecimalColumn,
    limit: DecimalColumn,
    free: DecimalColumn,
    blocked: DecimalColumn,
    pledged: DecimalColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Money {
    pub(crate) account: String,
    /// Money and pledges at the end of the day before.
    pub(crate) opening: Option<Decimal>,
    /// All that counts for trading: money and pledges.
    pub(crate) limit: Option<Decimal>,
    pub(crate) free: Option<Decimal>,
    pub(crate) blocked: Option<Decimal>,
    pub(crate) pledged: Option<Decimal>,
}

pub(crate) fn bind_money(binder: &Binder<'_>) -> Result<MoneyColumns, SchemeError> {
    Ok(MoneyColumns {
        account: binder.text("client_code")?,
        opening: binder.decimal("money_old")?,
        limit: binder.decimal("money_amount")?,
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
            limit: self.limit.get(row),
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

/// Places of the margins, enough for each of their parts.
const MARGIN_PLACES: u8 = 5;

/// `fut_vm` or `opt_vm`: what a position has gained or lost today.
pub(crate) struct MarginColumns {
    account: TextColumn,
    isin_id: IntColumn,
    session: IntColumn,
    amount: DecimalColumn,
    perpetual: Option<PerpetualColumns>,
}

/// What perpetual futures have in addition.
struct PerpetualColumns {
    funding: DecimalColumn,
    dividend: DecimalColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Margin {
    pub(crate) account: String,
    pub(crate) isin_id: i64,
    pub(crate) session: i64,
    amount: Option<Decimal>,
    funding: Option<Decimal>,
    dividend: Option<Decimal>,
}

impl Margin {
    /// The variation margin if the clearing were now.
    pub(crate) fn at_clearing(&self) -> Option<Decimal> {
        let part = |value: Option<Decimal>| {
            value.map_or(Some(0), |value| scale::fixed(value, MARGIN_PLACES))
        };
        let amount = scale::fixed(self.amount?, MARGIN_PLACES)?;
        let mantissa = amount
            .checked_sub(part(self.funding)?)?
            .checked_add(part(self.dividend)?)?;
        Some(Decimal {
            mantissa,
            scale: MARGIN_PLACES,
        })
    }
}

pub(crate) fn bind_future_margin(binder: &Binder<'_>) -> Result<MarginColumns, SchemeError> {
    let perpetual = PerpetualColumns {
        funding: binder.decimal("swap_rate")?,
        dividend: binder.decimal("index_div")?,
    };
    Ok(MarginColumns {
        perpetual: Some(perpetual),
        ..bind_option_margin(binder)?
    })
}

pub(crate) fn bind_option_margin(binder: &Binder<'_>) -> Result<MarginColumns, SchemeError> {
    Ok(MarginColumns {
        account: binder.text("client_code")?,
        isin_id: binder.int("isin_id")?,
        session: binder.int("sess_id")?,
        amount: binder.decimal("vm")?,
        perpetual: None,
    })
}

impl Columns for MarginColumns {
    type Record = Margin;

    fn decode(&self, row: &Row<'_>) -> Option<Margin> {
        let perpetual = self.perpetual.as_ref();
        Some(Margin {
            account: path_code(self.account.get(row)?)?,
            isin_id: self.isin_id.get(row)?,
            session: self.session.get(row)?,
            amount: self.amount.get(row),
            funding: perpetual.and_then(|columns| columns.funding.get(row)),
            dividend: perpetual.and_then(|columns| columns.dividend.get(row)),
        })
    }
}
