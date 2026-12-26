//! The tables besides the contracts, and what is used of their rows.

use hw_cgate::{Decimal, Row};
use hw_plaza2::columns::{Binder, DecimalColumn, IntColumn, SchemeError, TextColumn};
use hw_plaza2::contracts::path_code;
use hw_plaza2::replica::Columns;
use hw_plaza2::scale;

/// `session_state`: whether a trading session is running.
pub(crate) struct SessionStateColumns {
    session: IntColumn,
    state: IntColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SessionState {
    pub(crate) session: i64,
    /// The code of the exchange: 2 is suspended, 4 is over.
    pub(crate) state: i64,
}

pub(crate) fn bind_session_state(binder: &Binder<'_>) -> Result<SessionStateColumns, SchemeError> {
    Ok(SessionStateColumns {
        session: binder.int("sess_id")?,
        state: binder.int("public_state")?,
    })
}

impl Columns for SessionStateColumns {
    type Record = SessionState;

    fn decode(&self, row: &Row<'_>) -> Option<SessionState> {
        Some(SessionState {
            session: self.session.get(row)?,
            state: self.state.get(row)?,
        })
    }
}

/// `common`: the statistics of a contract in one session.
pub(crate) struct CommonColumns {
    session: IntColumn,
    isin_id: IntColumn,
    time_ns: IntColumn,
    trade_time_ns: Option<IntColumn>,
    prices: PriceColumns,
    amounts: AmountColumns,
}

struct PriceColumns {
    bid: DecimalColumn,
    offer: DecimalColumn,
    last: DecimalColumn,
    open: DecimalColumn,
    high: DecimalColumn,
    low: DecimalColumn,
    average: DecimalColumn,
    close: DecimalColumn,
    market: DecimalColumn,
    swap_rate: DecimalColumn,
    turnover: DecimalColumn,
}

struct AmountColumns {
    bid: IntColumn,
    offer: IntColumn,
    all_bids: IntColumn,
    all_offers: IntColumn,
    bid_orders: IntColumn,
    offer_orders: IntColumn,
    last: IntColumn,
    volume: IntColumn,
    trades: IntColumn,
    open_interest: IntColumn,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Common {
    pub(crate) session: i64,
    pub(crate) isin_id: i64,
    pub(crate) time_ns: u64,
    /// The time of the last trade, or 0 if it is not known.
    pub(crate) trade_time_ns: u64,
    pub(crate) prices: Prices,
    pub(crate) amounts: Amounts,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Prices {
    pub(crate) bid: Option<Decimal>,
    pub(crate) offer: Option<Decimal>,
    pub(crate) last: Option<Decimal>,
    pub(crate) open: Option<Decimal>,
    pub(crate) high: Option<Decimal>,
    pub(crate) low: Option<Decimal>,
    pub(crate) average: Option<Decimal>,
    pub(crate) close: Option<Decimal>,
    pub(crate) market: Option<Decimal>,
    pub(crate) swap_rate: Option<Decimal>,
    pub(crate) turnover: Option<Decimal>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Amounts {
    pub(crate) bid: Option<i64>,
    pub(crate) offer: Option<i64>,
    pub(crate) all_bids: Option<i64>,
    pub(crate) all_offers: Option<i64>,
    pub(crate) bid_orders: Option<i64>,
    pub(crate) offer_orders: Option<i64>,
    pub(crate) last: Option<i64>,
    pub(crate) volume: Option<i64>,
    pub(crate) trades: Option<i64>,
    pub(crate) open_interest: Option<i64>,
}

pub(crate) fn bind_common(binder: &Binder<'_>) -> Result<CommonColumns, SchemeError> {
    Ok(CommonColumns {
        session: binder.int("sess_id")?,
        isin_id: binder.int("isin_id")?,
        time_ns: binder.int("mod_time_ns")?,
        trade_time_ns: binder.int_if_present("deal_time_ns")?,
        prices: PriceColumns {
            bid: binder.decimal("best_buy")?,
            offer: binder.decimal("best_sell")?,
            last: binder.decimal("price")?,
            open: binder.decimal("open_price")?,
            high: binder.decimal("max_price")?,
            low: binder.decimal("min_price")?,
            average: binder.decimal("avr_price")?,
            close: binder.decimal("close_price")?,
            market: binder.decimal("market_price")?,
            swap_rate: binder.decimal("swap_rate")?,
            turnover: binder.decimal("capital")?,
        },
        amounts: AmountColumns {
            bid: binder.int("xamount_buy")?,
            offer: binder.int("xamount_sell")?,
            all_bids: binder.int("xorders_buy_amount")?,
            all_offers: binder.int("xorders_sell_amount")?,
            bid_orders: binder.int("orders_buy_qty")?,
            offer_orders: binder.int("orders_sell_qty")?,
            last: binder.int("xamount")?,
            volume: binder.int("xcontr_count")?,
            trades: binder.int("deal_count")?,
            open_interest: binder.int("xpos")?,
        },
    })
}

impl PriceColumns {
    fn get(&self, row: &Row<'_>) -> Prices {
        Prices {
            bid: self.bid.get(row),
            offer: self.offer.get(row),
            last: self.last.get(row),
            open: self.open.get(row),
            high: self.high.get(row),
            low: self.low.get(row),
            average: self.average.get(row),
            close: self.close.get(row),
            market: self.market.get(row),
            swap_rate: self.swap_rate.get(row),
            turnover: self.turnover.get(row),
        }
    }
}

impl AmountColumns {
    fn get(&self, row: &Row<'_>) -> Amounts {
        Amounts {
            bid: self.bid.get(row),
            offer: self.offer.get(row),
            all_bids: self.all_bids.get(row),
            all_offers: self.all_offers.get(row),
            bid_orders: self.bid_orders.get(row),
            offer_orders: self.offer_orders.get(row),
            last: self.last.get(row),
            volume: self.volume.get(row),
            trades: self.trades.get(row),
            open_interest: self.open_interest.get(row),
        }
    }
}

impl Columns for CommonColumns {
    type Record = Common;

    fn decode(&self, row: &Row<'_>) -> Option<Common> {
        Some(Common {
            session: self.session.get(row)?,
            isin_id: self.isin_id.get(row)?,
            time_ns: nanoseconds(&self.time_ns, row),
            trade_time_ns: match &self.trade_time_ns {
                Some(column) => nanoseconds(column, row),
                None => 0,
            },
            prices: self.prices.get(row),
            amounts: self.amounts.get(row),
        })
    }
}

/// `orders_aggr`: one slot of a book. The exchange writes a new level into any free slot, so
/// a row says nothing about the row that was there before.
pub(crate) struct LevelColumns {
    isin_id: IntColumn,
    price: DecimalColumn,
    volume: IntColumn,
    direction: IntColumn,
    time_ns: IntColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Level {
    pub(crate) isin_id: i64,
    pub(crate) price: Decimal,
    /// 0 in an empty slot.
    pub(crate) volume: i64,
    /// 0 for bids and 1 for asks.
    pub(crate) side: u8,
    pub(crate) time_ns: u64,
}

pub(crate) fn bind_level(binder: &Binder<'_>) -> Result<LevelColumns, SchemeError> {
    Ok(LevelColumns {
        isin_id: binder.int("isin_id")?,
        price: binder.decimal("price")?,
        volume: binder.int("volume")?,
        direction: binder.int("dir")?,
        time_ns: binder.int("moment_ns")?,
    })
}

impl Columns for LevelColumns {
    type Record = Level;

    fn decode(&self, row: &Row<'_>) -> Option<Level> {
        let volume = self.volume.get(row)?;
        let side = match self.direction.get(row)? {
            1 => 0,
            2 => 1,
            // An empty slot need not have a side.
            _ if volume <= 0 => 0,
            _ => return None,
        };
        Some(Level {
            isin_id: self.isin_id.get(row)?,
            price: self.price.get(row)?,
            volume,
            side,
            time_ns: nanoseconds(&self.time_ns, row),
        })
    }
}

/// The bits of a trade's status, one status for each side.
const NOT_IN_QUOTES: i64 = 0x4;
const ACTIVE_SIDE: i64 = 0x200_0000_0000;

/// `deal`: one trade.
pub(crate) struct TradeColumns {
    session: IntColumn,
    isin_id: IntColumn,
    id: IntColumn,
    price: DecimalColumn,
    quantity: IntColumn,
    time_ns: IntColumn,
    off_system: IntColumn,
    buyer: IntColumn,
    seller: IntColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Deal {
    pub(crate) session: i64,
    pub(crate) isin_id: i64,
    pub(crate) id: u64,
    pub(crate) price: Decimal,
    pub(crate) quantity: i64,
    pub(crate) time_ns: u64,
    /// Whether it was made in the open market. Negotiated trades, exercises, expirations and
    /// the legs of spreads were not.
    pub(crate) in_market: bool,
    /// As in a trade record: 1 if the buyer came last, 2 if the seller did.
    pub(crate) aggressor: u8,
}

pub(crate) fn bind_trade(binder: &Binder<'_>) -> Result<TradeColumns, SchemeError> {
    Ok(TradeColumns {
        session: binder.int("sess_id")?,
        isin_id: binder.int("isin_id")?,
        id: binder.int("id_deal")?,
        price: binder.decimal("price")?,
        quantity: binder.int("xamount")?,
        time_ns: binder.int("moment_ns")?,
        off_system: binder.int("nosystem")?,
        buyer: binder.int("xstatus_buy")?,
        seller: binder.int("xstatus_sell")?,
    })
}

impl Columns for TradeColumns {
    type Record = Deal;

    fn decode(&self, row: &Row<'_>) -> Option<Deal> {
        let buyer = self.buyer.get(row).unwrap_or(0);
        let seller = self.seller.get(row).unwrap_or(0);
        let is_active = |status: i64| status & ACTIVE_SIDE != 0;
        Some(Deal {
            session: self.session.get(row)?,
            isin_id: self.isin_id.get(row)?,
            id: u64::try_from(self.id.get(row)?).ok()?,
            price: self.price.get(row)?,
            quantity: self.quantity.get(row)?,
            time_ns: nanoseconds(&self.time_ns, row),
            in_market: self.off_system.get(row)? == 0 && (buyer | seller) & NOT_IN_QUOTES == 0,
            aggressor: match (is_active(buyer), is_active(seller)) {
                (true, false) => 1,
                (false, true) => 2,
                _ => 0,
            },
        })
    }
}

/// `volat`: what the exchange calculates for an option.
pub(crate) struct TheoryColumns {
    session: IntColumn,
    isin_id: IntColumn,
    volatility: DecimalColumn,
    price: DecimalColumn,
    limits: PairColumns,
    weekend_limits: Option<PairColumns>,
}

struct PairColumns {
    up: DecimalColumn,
    down: DecimalColumn,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Theory {
    pub(crate) session: i64,
    pub(crate) isin_id: i64,
    pub(crate) volatility: Option<Decimal>,
    pub(crate) price: Option<Decimal>,
    /// Those that apply now.
    pub(crate) limit_up: Option<Decimal>,
    pub(crate) limit_down: Option<Decimal>,
}

pub(crate) fn bind_theory(binder: &Binder<'_>) -> Result<TheoryColumns, SchemeError> {
    let weekend = (
        binder.decimal_if_present("up_prem_weekend")?,
        binder.decimal_if_present("down_prem_weekend")?,
    );
    Ok(TheoryColumns {
        session: binder.int("sess_id")?,
        isin_id: binder.int("isin_id")?,
        volatility: binder.decimal("volat")?,
        price: binder.decimal("theor_price")?,
        limits: PairColumns {
            up: binder.decimal("up_prem")?,
            down: binder.decimal("down_prem")?,
        },
        weekend_limits: match weekend {
            (Some(up), Some(down)) => Some(PairColumns { up, down }),
            _ => None,
        },
    })
}

impl PairColumns {
    fn get(&self, row: &Row<'_>) -> (Option<Decimal>, Option<Decimal>) {
        (self.up.get(row), self.down.get(row))
    }
}

impl Columns for TheoryColumns {
    type Record = Theory;

    fn decode(&self, row: &Row<'_>) -> Option<Theory> {
        // Both are -1 except in a trading session at the weekend. One alone can be a price,
        // because some options have prices below zero.
        let unused = |value: Option<Decimal>| {
            value.is_none_or(|value| scale::fixed(value, 5) == Some(-100_000))
        };
        let weekend = self.weekend_limits.as_ref().map(|limits| limits.get(row));
        let weekend = weekend.filter(|(up, down)| !(unused(*up) && unused(*down)));
        let (limit_up, limit_down) = weekend.unwrap_or_else(|| self.limits.get(row));
        Some(Theory {
            session: self.session.get(row)?,
            isin_id: self.isin_id.get(row)?,
            volatility: self.volatility.get(row),
            price: self.price.get(row),
            limit_up,
            limit_down,
        })
    }
}

/// `rts_index`: an index of the stock market.
pub(crate) struct IndexColumns {
    name: TextColumn,
    value: DecimalColumn,
    open: DecimalColumn,
    high: DecimalColumn,
    low: DecimalColumn,
    previous: DecimalColumn,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IndexValue {
    /// In the form used in paths.
    pub(crate) name: String,
    pub(crate) value: Option<Decimal>,
    pub(crate) open: Option<Decimal>,
    pub(crate) high: Option<Decimal>,
    pub(crate) low: Option<Decimal>,
    /// The value at the end of the day before.
    pub(crate) previous: Option<Decimal>,
}

pub(crate) fn bind_index(binder: &Binder<'_>) -> Result<IndexColumns, SchemeError> {
    Ok(IndexColumns {
        name: binder.text("name")?,
        value: binder.decimal("value_highprec")?,
        open: binder.decimal("open_value_highprec")?,
        high: binder.decimal("max_value_highprec")?,
        low: binder.decimal("min_value_highprec")?,
        previous: binder.decimal("prev_close_value_highprec")?,
    })
}

impl Columns for IndexColumns {
    type Record = IndexValue;

    fn decode(&self, row: &Row<'_>) -> Option<IndexValue> {
        Some(IndexValue {
            name: path_code(self.name.get(row)?)?,
            value: self.value.get(row),
            open: self.open.get(row),
            high: self.high.get(row),
            low: self.low.get(row),
            previous: self.previous.get(row),
        })
    }
}

fn nanoseconds(column: &IntColumn, row: &Row<'_>) -> u64 {
    let time = column.get(row).and_then(|time| u64::try_from(time).ok());
    time.unwrap_or(0)
}
