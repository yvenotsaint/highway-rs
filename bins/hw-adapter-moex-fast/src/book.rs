//! What both markets need to describe a change of an order book.

use hw_types::{book_action, BookLevelOp};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Side {
    Bid,
    Offer,
}

impl Side {
    pub(crate) const BOTH: [Self; 2] = [Self::Bid, Self::Offer];

    /// The side of a book entry, `None` for any other `MDEntryType`.
    pub(crate) fn of_entry(entry_type: &str) -> Option<Self> {
        match entry_type {
            "0" => Some(Self::Bid),
            "1" => Some(Self::Offer),
            _ => None,
        }
    }

    /// As in the records for `hw-core`.
    pub(crate) fn code(self) -> u8 {
        match self {
            Self::Bid => 0,
            Self::Offer => 1,
        }
    }

    /// Whether `a` is a better price than `b`.
    pub(crate) fn is_better<P: PartialOrd>(self, a: &P, b: &P) -> bool {
        match self {
            Self::Bid => a > b,
            Self::Offer => a < b,
        }
    }
}

/// A price level as `hw-core` keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PriceLevel {
    pub(crate) price: i64,
    pub(crate) qty: i64,
    pub(crate) num_orders: u32,
}

/// `BookLevelOp::level` of a level that is found by its price.
pub(crate) const BY_PRICE: u8 = 0xFF;

impl PriceLevel {
    /// The operation that gives `hw-core` this level.
    pub(crate) fn op(self, side: Side, action: u8) -> BookLevelOp {
        BookLevelOp {
            price: self.price,
            qty: self.qty,
            num_orders: self.num_orders,
            side: side.code(),
            action,
            level: BY_PRICE,
            _pad: 0,
        }
    }

    /// The operation that takes the level away.
    pub(crate) fn delete_op(self, side: Side) -> BookLevelOp {
        Self { qty: 0, ..self }.op(side, book_action::DELETE)
    }
}

/// Empties the book.
pub(crate) const CLEAR: BookLevelOp = BookLevelOp {
    price: 0,
    qty: 0,
    num_orders: 0,
    side: 0,
    action: book_action::CLEAR_BOOK,
    level: 0,
    _pad: 0,
};

/// A change of one book, or all of it.
#[derive(Clone, Copy)]
pub(crate) struct BookUpdate<'a> {
    pub(crate) ts_venue: u64,
    /// 0 if the exchange sent none.
    pub(crate) rpt_seq: u32,
    pub(crate) ops: &'a [BookLevelOp],
}
