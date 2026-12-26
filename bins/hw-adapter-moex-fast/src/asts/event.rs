//! What the entries of ASTS market data mean. Values of the fields are those of the Market Data
//! Multicast User Guide 5.1.1.

use hw_fast::DecodedFastMsg;
use hw_types::keys::{
    KEY_ACCRUEDINT, KEY_CLOSEPRICE, KEY_DURATION, KEY_HIGH, KEY_LOW, KEY_MARKETPRICE, KEY_OPEN,
    KEY_PREVPRICE, KEY_VALTODAY, KEY_VOLTODAY, KEY_WAPRICE, KEY_YIELD,
};
use hw_types::{BookLevelOp, KeyId};

use super::order_log::{OrderChange, OrderState};
use super::AstsBookMode;
use crate::book::{Side, BY_PRICE};
use crate::fields::{asts_clock, identifier, order_count, scaled, text, trade_time, Decimal};
use crate::hub::{aggressor, Decimals, TradeRecord};
use crate::published::UpdateKind;
use crate::stat::{Scale, Stat};

/// Statistics that end with the trading day. The others describe the instrument or the day before.
pub(super) const SESSION_STATISTICS: [KeyId; 9] = [
    KEY_OPEN,
    KEY_CLOSEPRICE,
    KEY_HIGH,
    KEY_LOW,
    KEY_WAPRICE,
    KEY_MARKETPRICE,
    KEY_YIELD,
    KEY_VOLTODAY,
    KEY_VALTODAY,
];

/// An aggregated price level.
pub(super) struct Level {
    action: u8,
    side: Side,
    px: Option<Decimal>,
    qty: Decimal,
    orders: u32,
    level: u8,
}

impl Level {
    pub(super) fn op(&self, decimals: Decimals) -> BookLevelOp {
        let price = self.px.and_then(|px| scaled(px, decimals.price));
        BookLevelOp {
            price: price.unwrap_or(0),
            qty: scaled(self.qty, decimals.qty).unwrap_or(0),
            num_orders: self.orders,
            side: self.side.code(),
            action: self.action,
            level: self.level,
            _pad: 0,
        }
    }
}

/// A trade before its price and size are scaled.
pub(super) struct Trade {
    px: Decimal,
    qty: Decimal,
    id: u64,
    aggressor: u8,
    ts_venue: u64,
}

impl Trade {
    pub(super) fn scaled(&self, decimals: Decimals) -> Option<TradeRecord> {
        Some(TradeRecord {
            price: scaled(self.px, decimals.price)?,
            qty: scaled(self.qty, decimals.qty).unwrap_or(0),
            id: self.id,
            aggressor: self.aggressor,
            ts_venue: self.ts_venue,
        })
    }
}

/// One change of an order.
pub(super) struct OrderEvent {
    pub(super) id: String,
    pub(super) change: OrderChange<Decimal>,
}

/// One `GroupMDEntries` item that is of interest, before its price is scaled.
pub(super) enum Event {
    Order(OrderEvent),
    Level(Level),
    Trade(Trade),
    Stats(Vec<Stat>),
}

/// The feed that a message belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Feed {
    Books,
    TradeList,
    Statistics,
}

impl Feed {
    /// By the name of the template.
    pub(super) fn of_template(name: &str) -> Self {
        if name.starts_with("X-MSR") || name.ends_with("-Generic") {
            Self::Statistics
        } else if name.contains("-TL") {
            Self::TradeList
        } else {
            Self::Books
        }
    }
}

/// What a message as a whole says about its entries.
pub(super) struct Context {
    pub(super) ts_venue: u64,
    pub(super) kind: UpdateKind,
    pub(super) feed: Feed,
    pub(super) book_mode: AstsBookMode,
}

impl Event {
    pub(super) fn parse(e: &DecodedFastMsg, ctx: &Context) -> Option<Self> {
        let entry_type = e.get_str("MDEntryType")?;
        if let Some(side) = Side::of_entry(entry_type) {
            return match ctx.book_mode {
                AstsBookMode::Olr => OrderEvent::parse(e, side).map(Self::Order),
                AstsBookMode::Obr => Some(Self::Level(parse_level(e, side))),
            };
        }
        match entry_type {
            // A snapshot repeats all trades of the day again and again.
            "z" if ctx.feed != Feed::Statistics && ctx.kind == UpdateKind::Snapshot => None,
            // Trades are 'z' in the trade list. '2' is the last trade in the statistics: it is
            // in the trade list too, and must not be counted twice.
            "z" | "2" if ctx.feed != Feed::Statistics => parse_trade(e, ctx).map(Self::Trade),
            _ => parse_statistics(e, entry_type).map(Self::Stats),
        }
    }
}

impl OrderEvent {
    pub(super) fn parse(e: &DecodedFastMsg, side: Side) -> Option<Self> {
        Some(Self {
            id: identifier(e, "MDEntryID")?,
            change: OrderChange {
                action: action(e),
                side,
                px: e.get_decimal("MDEntryPx"),
                qty: e.get_decimal("MDEntrySize"),
                state: if text(e, "OrderStatus") == Some("T") {
                    OrderState::Inactive
                } else {
                    OrderState::Active
                },
            },
        })
    }
}

/// `MDUpdateAction`, which is 0 (new) if it is absent.
fn action(e: &DecodedFastMsg) -> u8 {
    e.get_uint("MDUpdateAction")
        .map_or(0, |action| u8::try_from(action).unwrap_or(u8::MAX))
}

fn parse_level(e: &DecodedFastMsg, side: Side) -> Level {
    // Counts from 1 in the message and from 0 in the record, where 255 has another meaning.
    let level = |l: u64| u8::try_from(l.saturating_sub(1).min(254)).unwrap_or(BY_PRICE);
    Level {
        action: action(e),
        side,
        px: e.get_decimal("MDEntryPx"),
        qty: e.get_decimal("MDEntrySize").unwrap_or((0, 0)),
        orders: order_count(e),
        level: e.get_uint("MDPriceLevel").map_or(BY_PRICE, level),
    }
}

fn parse_trade(e: &DecodedFastMsg, ctx: &Context) -> Option<Trade> {
    Some(Trade {
        px: e.get_decimal("MDEntryPx")?,
        qty: e.get_decimal("MDEntrySize").unwrap_or((0, 0)),
        id: identifier(e, "MDEntryID")
            .and_then(|id| id.parse().ok())
            .unwrap_or(0),
        aggressor: aggressor(e.get_str("OrderSide")),
        ts_venue: trade_time(e, ctx.ts_venue, asts_clock),
    })
}

/// Statistics (`MSR`/`MSS`) that become values of the instrument.
fn parse_statistics(e: &DecodedFastMsg, entry_type: &str) -> Option<Vec<Stat>> {
    let px = e.get_decimal("MDEntryPx");
    let stat = |key, value: Option<Decimal>, scale| {
        let value = value?;
        Some(vec![Stat { key, value, scale }])
    };
    let price = |key| stat(key, px, Scale::Price);
    // '4' marks a value of the previous day and '5' a theoretical one.
    let flag = e.get_str("OpenCloseSettlFlag");
    if flag.is_some_and(|f| f.contains(['4', '5'])) {
        return match (entry_type, flag) {
            ("5", Some("4")) => price(KEY_PREVPRICE),
            _ => None,
        };
    }
    match entry_type {
        "2" => stat(KEY_YIELD, e.get_decimal("Yield"), Scale::Fixed(4)),
        "4" => price(KEY_OPEN),
        "5" => price(KEY_CLOSEPRICE),
        "7" => price(KEY_HIGH),
        "8" => price(KEY_LOW),
        "9" => price(KEY_WAPRICE),
        "m" => price(KEY_MARKETPRICE),
        "u" => stat(KEY_DURATION, px, Scale::Fixed(0)),
        "y" => stat(KEY_ACCRUEDINT, px, Scale::Fixed(2)),
        "B" => {
            // In securities, with a fraction where lots have one.
            let volume = stat(KEY_VOLTODAY, e.get_decimal("MDEntrySize"), Scale::Size);
            let value = stat(KEY_VALTODAY, e.get_decimal("TradeValue"), Scale::Fixed(2));
            Some(volume.into_iter().chain(value).flatten().collect())
        }
        _ => None,
    }
}
