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
use crate::fields::{identifier, order_count, scaled, text, whole, Decimal};
use crate::hub::{aggressor, TradeRecord};
use crate::published::UpdateKind;

/// How a statistics value is scaled.
#[derive(Clone, Copy)]
pub(super) enum Scale {
    Price,
    Fixed(u8),
}

/// A statistics value as it was sent.
#[derive(Clone, Copy)]
pub(super) struct Stat {
    pub(super) key: KeyId,
    pub(super) value: Decimal,
    pub(super) scale: Scale,
}

impl Stat {
    pub(super) fn scaled(self, price_decimals: u8) -> Option<(KeyId, i64)> {
        let decimals = match self.scale {
            Scale::Price => price_decimals,
            Scale::Fixed(decimals) => decimals,
        };
        Some((self.key, scaled(self.value, decimals)?))
    }
}

/// An aggregated price level.
pub(super) struct Level {
    action: u8,
    side: Side,
    px: Option<Decimal>,
    qty: i64,
    orders: u32,
    level: u8,
}

impl Level {
    pub(super) fn op(&self, decimals: u8) -> BookLevelOp {
        BookLevelOp {
            price: self.px.and_then(|px| scaled(px, decimals)).unwrap_or(0),
            qty: self.qty,
            num_orders: self.orders,
            side: self.side.code(),
            action: self.action,
            level: self.level,
            _pad: 0,
        }
    }
}

/// A trade before its price is scaled.
pub(super) struct Trade {
    px: Decimal,
    qty: i64,
    id: u64,
    aggressor: u8,
    ts_venue: u64,
}

impl Trade {
    pub(super) fn scaled(&self, decimals: u8) -> Option<TradeRecord> {
        Some(TradeRecord {
            price: scaled(self.px, decimals)?,
            qty: self.qty,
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
                qty: whole(e, "MDEntrySize"),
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
        qty: whole(e, "MDEntrySize").unwrap_or(0),
        orders: order_count(e),
        level: e.get_uint("MDPriceLevel").map_or(BY_PRICE, level),
    }
}

fn parse_trade(e: &DecodedFastMsg, ctx: &Context) -> Option<Trade> {
    Some(Trade {
        px: e.get_decimal("MDEntryPx")?,
        qty: whole(e, "MDEntrySize").unwrap_or(0),
        id: identifier(e, "MDEntryID")
            .and_then(|id| id.parse().ok())
            .unwrap_or(0),
        aggressor: aggressor(e.get_str("OrderSide")),
        ts_venue: ctx.ts_venue,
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
            let volume = stat(KEY_VOLTODAY, e.get_decimal("MDEntrySize"), Scale::Fixed(0));
            let value = stat(KEY_VALTODAY, e.get_decimal("TradeValue"), Scale::Fixed(2));
            Some(volume.into_iter().chain(value).flatten().collect())
        }
        _ => None,
    }
}
