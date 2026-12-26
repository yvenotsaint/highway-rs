//! Single orders of the order log, and the price levels that they add up to.

use std::collections::BTreeMap;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_types::{book_action, BookLevelOp};

use crate::book::{PriceLevel, Side};
use crate::fields::{scaled, Decimal};
use crate::hub::Decimals;

/// Whether an order that exists is in the book. A change can make an inactive order active
/// without repeating its price.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OrderState {
    Active,
    Inactive,
}

/// An order of the order log. `N` is the type of its price and size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Order<N> {
    side: Side,
    px: N,
    qty: N,
    state: OrderState,
}

/// What an entry of the order log says about one order.
pub(super) struct OrderChange<N> {
    pub(super) action: u8,
    pub(super) side: Side,
    pub(super) px: Option<N>,
    pub(super) qty: Option<N>,
    pub(super) state: OrderState,
}

impl Order<Decimal> {
    /// `None` if the price or the size does not fit in the scale.
    pub(super) fn scaled(self, decimals: Decimals) -> Option<Order<i64>> {
        Some(Order {
            side: self.side,
            px: scaled(self.px, decimals.price)?,
            qty: scaled(self.qty, decimals.qty)?,
            state: self.state,
        })
    }
}

impl OrderChange<Decimal> {
    pub(super) fn scaled(&self, decimals: Decimals) -> OrderChange<i64> {
        OrderChange {
            action: self.action,
            side: self.side,
            px: self.px.and_then(|px| scaled(px, decimals.price)),
            qty: self.qty.and_then(|qty| scaled(qty, decimals.qty)),
            state: self.state,
        }
    }
}

/// The order must be in the book, but its price or size is not known.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Incomplete;

impl<N: Copy> OrderChange<N> {
    /// The order after this change of `known`. `None` if it is gone.
    pub(super) fn result(&self, known: Option<Order<N>>) -> Result<Option<Order<N>>, Incomplete> {
        // Only a change can leave out what stays the same.
        let known = known.filter(|_| self.action == book_action::CHANGE);
        // Never invent a price: without one the order cannot be in the book.
        let px = self.px.or(known.map(|o| o.px));
        let qty = self.qty.or(known.map(|o| o.qty));
        match (self.action, px, qty) {
            (book_action::DELETE, ..) => Ok(None),
            (book_action::NEW | book_action::CHANGE, Some(px), Some(qty)) => Ok(Some(Order {
                side: self.side,
                px,
                qty,
                state: self.state,
            })),
            _ if self.state == OrderState::Active => Err(Incomplete),
            _ => Ok(None),
        }
    }
}

/// The active orders at one price. The sum of all sizes fits, however large each of them is.
#[derive(Debug, Clone, Copy, Default)]
struct Total {
    qty: i128,
    num_orders: u32,
}

impl Total {
    fn at(self, price: i64) -> PriceLevel {
        PriceLevel {
            price,
            qty: i64::try_from(self.qty.max(0)).unwrap_or(i64::MAX),
            num_orders: self.num_orders,
        }
    }
}

#[derive(Default)]
pub(super) struct OrderLog {
    /// By `MDEntryID`.
    orders: HashMap<String, Order<i64>, RandomState>,
    levels: BTreeMap<(Side, i64), Total>,
}

impl OrderLog {
    pub(super) fn clear(&mut self) {
        self.orders.clear();
        self.levels.clear();
    }

    /// The levels of one side as they are now.
    fn best_first(&self, side: Side) -> impl Iterator<Item = PriceLevel> + '_ {
        let mut levels = self.levels.range((side, i64::MIN)..=(side, i64::MAX));
        std::iter::from_fn(move || match side {
            Side::Bid => levels.next_back(),
            Side::Offer => levels.next(),
        })
        .map(|(&(_, price), total)| total.at(price))
    }

    /// The best levels of both sides.
    pub(super) fn best_levels(&self, depth: usize) -> Vec<BookLevelOp> {
        let sides = Side::BOTH.into_iter();
        sides
            .flat_map(|side| {
                let levels = self.best_first(side).take(depth);
                levels.map(move |level| level.op(side, book_action::CHANGE))
            })
            .collect()
    }

    /// Apply one change of an order. Returns the changed price levels, for a `hw-core` that
    /// keeps the best `depth` levels of each side.
    pub(super) fn apply(
        &mut self,
        order_id: &str,
        change: &OrderChange<i64>,
        depth: usize,
    ) -> Result<Vec<BookLevelOp>, Incomplete> {
        let touched = self.change_order(order_id, change)?;
        let mut ops: Vec<_> = touched
            .iter()
            .map(|&(side, price)| self.level_op(side, price))
            .collect();
        let gone = touched
            .iter()
            .filter(|level| !self.levels.contains_key(*level));
        ops.extend(gone.filter_map(|&(side, price)| self.level_that_moves_up(side, price, depth)));
        Ok(ops)
    }

    /// Apply one change of an order that is not to be published by itself.
    pub(super) fn apply_silently(
        &mut self,
        order_id: &str,
        change: &OrderChange<i64>,
    ) -> Result<(), Incomplete> {
        for (side, price) in self.change_order(order_id, change)? {
            self.level_op(side, price);
        }
        Ok(())
    }

    /// Add an order that is not to be published by itself.
    pub(super) fn insert(&mut self, order_id: &str, order: Order<i64>) {
        for (side, price) in self.set_order(order_id, Some(order)) {
            self.level_op(side, price);
        }
    }

    fn change_order(
        &mut self,
        order_id: &str,
        change: &OrderChange<i64>,
    ) -> Result<Vec<(Side, i64)>, Incomplete> {
        let order = change.result(self.orders.get(order_id).copied())?;
        Ok(self.set_order(order_id, order))
    }

    /// Replace an order. Returns the price levels that it has left or joined.
    fn set_order(&mut self, order_id: &str, order: Option<Order<i64>>) -> Vec<(Side, i64)> {
        let old = match order {
            Some(order) => self.orders.insert(order_id.to_string(), order),
            None => self.orders.remove(order_id),
        };
        let mut touched = Vec::with_capacity(2);
        let is_active = |o: &Order<i64>| o.state == OrderState::Active;
        if let Some(old) = old.filter(is_active) {
            let total = self.levels.entry((old.side, old.px)).or_default();
            total.qty = total.qty.saturating_sub(i128::from(old.qty));
            total.num_orders = total.num_orders.saturating_sub(1);
            touched.push((old.side, old.px));
        }
        if let Some(new) = order.filter(is_active) {
            let total = self.levels.entry((new.side, new.px)).or_default();
            total.qty = total.qty.saturating_add(i128::from(new.qty));
            total.num_orders = total.num_orders.saturating_add(1);
            touched.push((new.side, new.px));
        }
        touched.dedup();
        touched
    }

    /// The current state of a price level. Forgets the level if nothing is left.
    fn level_op(&mut self, side: Side, price: i64) -> BookLevelOp {
        let total = self.levels.get(&(side, price)).copied().unwrap_or_default();
        if total.qty > 0 {
            total.at(price).op(side, book_action::CHANGE)
        } else {
            self.levels.remove(&(side, price));
            total.at(price).delete_op(side)
        }
    }

    /// `hw-core` keeps the best `depth` levels only. When one of them is gone, this is the level
    /// that moves up, which `hw-core` had dropped or never kept.
    fn level_that_moves_up(&self, side: Side, gone: i64, depth: usize) -> Option<BookLevelOp> {
        let next = self.best_first(side).nth(depth.checked_sub(1)?)?;
        let was_visible = side.is_better(&gone, &next.price);
        was_visible.then(|| next.op(side, book_action::CHANGE))
    }
}
