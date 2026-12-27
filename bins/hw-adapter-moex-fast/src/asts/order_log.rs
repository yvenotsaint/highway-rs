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

/// An order of the order log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Order {
    side: Side,
    px: Decimal,
    qty: Decimal,
    state: OrderState,
}

/// What an entry of the order log says about one order.
pub(super) struct OrderChange {
    pub(super) action: u8,
    pub(super) side: Side,
    pub(super) px: Option<Decimal>,
    pub(super) qty: Option<Decimal>,
    pub(super) state: OrderState,
}

impl Order {
    /// Price and size. `None` if one of them does not fit in the scale.
    fn scaled(&self, decimals: Decimals) -> Option<(i64, i64)> {
        let price = scaled(self.px, decimals.price)?;
        Some((price, scaled(self.qty, decimals.qty)?))
    }

    pub(super) fn fits(&self, decimals: Decimals) -> bool {
        self.scaled(decimals).is_some()
    }
}

/// The order must be in the book, but its price or size is not known.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Incomplete;

impl OrderChange {
    /// The order after this change of `known`. `None` if it is gone.
    pub(super) fn result(&self, known: Option<Order>) -> Result<Option<Order>, Incomplete> {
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

pub(super) struct OrderLog {
    decimals: Decimals,
    /// By `MDEntryID`, with prices and sizes as they were sent. The scale can change.
    orders: HashMap<String, Order, RandomState>,
    /// By scaled price.
    levels: BTreeMap<(Side, i64), Total>,
}

impl OrderLog {
    pub(super) fn new(decimals: Decimals) -> Self {
        Self {
            decimals,
            orders: HashMap::default(),
            levels: BTreeMap::new(),
        }
    }

    /// Add all orders up again in another scale.
    pub(super) fn rescale(&mut self, decimals: Decimals) {
        let orders = std::mem::replace(self, Self::new(decimals)).orders;
        for (id, order) in orders {
            self.insert(&id, order);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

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
        change: &OrderChange,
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
        change: &OrderChange,
    ) -> Result<(), Incomplete> {
        for (side, price) in self.change_order(order_id, change)? {
            self.level_op(side, price);
        }
        Ok(())
    }

    /// Add an order that is not to be published by itself. An order that does not fit in the scale
    /// is left out, as in every other record.
    pub(super) fn insert(&mut self, order_id: &str, order: Order) {
        if !order.fits(self.decimals) {
            return;
        }
        for (side, price) in self.set_order(order_id, Some(order)) {
            self.level_op(side, price);
        }
    }

    fn change_order(
        &mut self,
        order_id: &str,
        change: &OrderChange,
    ) -> Result<Vec<(Side, i64)>, Incomplete> {
        let order = change.result(self.orders.get(order_id).copied())?;
        let fits = |o: &Order| o.fits(self.decimals);
        if order.is_some_and(|o| o.state == OrderState::Active && !fits(&o)) {
            return Err(Incomplete);
        }
        Ok(self.set_order(order_id, order.filter(fits)))
    }

    /// Replace an order. Returns the price levels that it has left or joined.
    fn set_order(&mut self, order_id: &str, order: Option<Order>) -> Vec<(Side, i64)> {
        let old = match order {
            Some(order) => self.orders.insert(order_id.to_string(), order),
            None => self.orders.remove(order_id),
        };
        let mut touched = Vec::with_capacity(2);
        let decimals = self.decimals;
        let in_book = |any: Option<Order>| {
            let active = any.filter(|o| o.state == OrderState::Active)?;
            let (price, qty) = active.scaled(decimals)?;
            Some(((active.side, price), i128::from(qty)))
        };
        if let Some((level, qty)) = in_book(old) {
            let total = self.levels.entry(level).or_default();
            total.qty = total.qty.saturating_sub(qty);
            total.num_orders = total.num_orders.saturating_sub(1);
            touched.push(level);
        }
        if let Some((level, qty)) = in_book(order) {
            let total = self.levels.entry(level).or_default();
            total.qty = total.qty.saturating_add(qty);
            total.num_orders = total.num_orders.saturating_add(1);
            touched.push(level);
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
