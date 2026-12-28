#![forbid(unsafe_code)]

//! Order books: built from single orders, and the difference to what `hw-core` has.

use std::collections::BTreeMap;

use ahash::RandomState;
use dbn::{Action, FlagSet, MboMsg, MboRec, Side};
use hashbrown::HashMap;
use hw_types::{book_action, BookLevelOp};

use crate::price::defined;

/// Tells `hw-core` to find a level by its price.
const BY_PRICE: u8 = 0xFF;

/// Price, size and number of orders, the best level first.
pub(crate) type Level = (i64, i64, u32);

/// The levels of the bids and the asks.
pub(crate) type Levels = [Vec<Level>; 2];

/// What turns the book `old` into `new`. Deletions come first, because `hw-core` keeps only so
/// many levels.
pub(crate) fn changes(old: &Levels, new: &Levels) -> Vec<BookLevelOp> {
    let [old_bids, old_asks] = old;
    let [new_bids, new_asks] = new;
    let sides = [(0, old_bids, new_bids), (1, old_asks, new_asks)];
    let mut ops = Vec::new();
    for (side, before, after) in sides {
        let is_gone = |level: &&Level| !has_price(after, level.0);
        let gone = before.iter().filter(is_gone);
        ops.extend(gone.map(|(price, ..)| op(side, book_action::DELETE, (*price, 0, 0))));
    }
    for (side, before, after) in sides {
        for level in after.iter().filter(|level| !before.contains(level)) {
            let action = if has_price(before, level.0) {
                book_action::CHANGE
            } else {
                book_action::NEW
            };
            ops.push(op(side, action, *level));
        }
    }
    ops
}

fn has_price(levels: &[Level], price: i64) -> bool {
    levels.iter().any(|level| level.0 == price)
}

fn op(side: u8, action: u8, (price, qty, num_orders): Level) -> BookLevelOp {
    BookLevelOp {
        price,
        qty,
        num_orders,
        side,
        action,
        level: BY_PRICE,
        _pad: 0,
    }
}

/// What a record did to an [`OrderBook`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// More records of the same event follow, or the book is not loaded yet.
    Wait,
    /// The event is over, and the book is whole.
    Whole,
    /// Databento lost records. The book is empty until it is loaded again.
    Broken,
}

/// A single order, or a whole price level if the venue does not send orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Order(u64),
    Level(bool, i64),
}

#[derive(Debug, Clone, Copy)]
struct Order {
    is_bid: bool,
    price: i64,
    size: u32,
}

#[derive(Debug, Clone, Copy, Default)]
struct Total {
    size: i64,
    orders: u32,
}

/// The book of one instrument on one venue, built from its orders.
#[derive(Debug, Default)]
pub(crate) struct OrderBook {
    orders: HashMap<Key, Order, RandomState>,
    bids: BTreeMap<i64, Total>,
    asks: BTreeMap<i64, Total>,
    /// The record that empties the book has come, so all orders after it are known.
    has_begun: bool,
}

impl OrderBook {
    /// The book of an instrument that has just been listed. It has no orders yet.
    pub(crate) fn of_new_instrument() -> Self {
        Self {
            has_begun: true,
            ..Self::default()
        }
    }

    pub(crate) fn apply(&mut self, msg: &MboMsg) -> Step {
        let flags = msg.flags;
        if flags.is_maybe_bad_book() {
            *self = Self::default();
            return Step::Broken;
        }
        let action = msg.action();
        if matches!(action, Ok(Action::Clear)) {
            *self = Self::of_new_instrument();
        }
        if !self.has_begun {
            return Step::Wait;
        }
        if let (Ok(action), Ok(side)) = (action, msg.side()) {
            self.change(msg, action, side, flags);
        }
        if flags.is_last() {
            Step::Whole
        } else {
            Step::Wait
        }
    }

    fn change(&mut self, msg: &MboMsg, action: Action, side: Side, flags: FlagSet) {
        let is_bid = match side {
            Side::Bid => true,
            Side::Ask => false,
            Side::None => return,
        };
        let key = if flags.is_mbp() || flags.is_tob() {
            Key::Level(is_bid, msg.price)
        } else {
            Key::Order(msg.order_id)
        };
        let order = Order {
            is_bid,
            price: msg.price,
            size: msg.size,
        };
        match action {
            Action::Add | Action::Modify => {
                if flags.is_tob() {
                    self.clear_side(is_bid);
                }
                self.remove(key);
                self.insert(key, order);
            }
            Action::Cancel => self.cancel(key, msg.size),
            // Neither changes the book: what they take from it comes as a cancellation.
            Action::Trade | Action::Fill | Action::Clear | Action::None => {}
        }
    }

    fn clear_side(&mut self, is_bid: bool) {
        self.orders.retain(|_, order| order.is_bid != is_bid);
        self.side(is_bid).clear();
    }

    fn side(&mut self, is_bid: bool) -> &mut BTreeMap<i64, Total> {
        if is_bid {
            &mut self.bids
        } else {
            &mut self.asks
        }
    }

    fn insert(&mut self, key: Key, order: Order) {
        if order.size == 0 || defined(order.price).is_none() {
            return;
        }
        self.orders.insert(key, order);
        let total = self.side(order.is_bid).entry(order.price).or_default();
        total.size = total.size.saturating_add(i64::from(order.size));
        total.orders = total.orders.saturating_add(1);
    }

    fn remove(&mut self, key: Key) -> Option<Order> {
        let order = self.orders.remove(&key)?;
        let side = self.side(order.is_bid);
        if let Some(total) = side.get_mut(&order.price) {
            total.size = total.size.saturating_sub(i64::from(order.size));
            total.orders = total.orders.saturating_sub(1);
            if total.orders == 0 {
                side.remove(&order.price);
            }
        }
        Some(order)
    }

    /// Take `size` from an order. A price level always goes as a whole.
    fn cancel(&mut self, key: Key, size: u32) {
        let Some(mut order) = self.remove(key) else {
            return;
        };
        if matches!(key, Key::Order(_)) {
            order.size = order.size.saturating_sub(size);
            self.insert(key, order);
        }
    }

    /// The best `depth` levels of each side, with Databento's prices.
    pub(crate) fn levels(&self, depth: usize) -> Levels {
        let level = |(price, total): (&i64, &Total)| (*price, total.size, total.orders);
        [
            self.bids.iter().rev().take(depth).map(level).collect(),
            self.asks.iter().take(depth).map(level).collect(),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbn::{RecordHeader, UNDEF_PRICE};

    const LAST: u8 = 128;
    const TOB: u8 = 64;
    const SNAPSHOT: u8 = 32;
    const MBP: u8 = 16;
    const BAD: u8 = 4;

    fn msg(action: char, side: char, order_id: u64, price: i64, size: u32, flags: u8) -> MboMsg {
        MboMsg {
            hd: RecordHeader::default::<MboMsg>(dbn::rtype::MBO),
            order_id,
            price,
            size,
            flags: FlagSet::new(flags),
            action: action as _,
            side: side as _,
            ..MboMsg::default()
        }
    }

    fn whole() -> OrderBook {
        let mut book = OrderBook::default();
        let clear = msg('R', 'N', 0, UNDEF_PRICE, 0, SNAPSHOT);
        assert_eq!(book.apply(&clear), Step::Wait);
        assert_eq!(book.apply(&msg('A', 'B', 1, 100, 5, SNAPSHOT)), Step::Wait);
        assert_eq!(book.apply(&msg('A', 'B', 2, 100, 3, SNAPSHOT)), Step::Wait);
        assert_eq!(book.apply(&msg('A', 'B', 3, 99, 1, SNAPSHOT)), Step::Wait);
        let last = msg('A', 'A', 4, 101, 7, SNAPSHOT | LAST);
        assert_eq!(book.apply(&last), Step::Whole);
        book
    }

    #[test]
    fn a_snapshot_makes_the_book() {
        let book = whole();
        assert_eq!(
            book.levels(9),
            [vec![(100, 8, 2), (99, 1, 1)], vec![(101, 7, 1)]]
        );
        assert_eq!(book.levels(1)[0], [(100, 8, 2)]);
    }

    #[test]
    fn nothing_counts_before_the_book_is_cleared() {
        let mut book = OrderBook::default();
        assert_eq!(book.apply(&msg('A', 'B', 1, 100, 5, LAST)), Step::Wait);
        assert_eq!(book.levels(9), [vec![], vec![]]);
        // An empty book is a single record.
        let empty = msg('R', 'N', 0, UNDEF_PRICE, 0, SNAPSHOT | LAST);
        assert_eq!(book.apply(&empty), Step::Whole);
    }

    #[test]
    fn a_snapshot_may_end_in_the_middle_of_an_event() {
        let mut book = OrderBook::default();
        book.apply(&msg('R', 'N', 0, UNDEF_PRICE, 0, SNAPSHOT));
        assert_eq!(book.apply(&msg('A', 'B', 1, 100, 5, SNAPSHOT)), Step::Wait);
        assert_eq!(
            book.apply(&msg('N', 'N', 0, UNDEF_PRICE, 0, LAST)),
            Step::Whole
        );
    }

    #[test]
    fn orders_change_and_go() {
        let mut book = whole();
        book.apply(&msg('C', 'B', 1, 100, 2, 0));
        assert_eq!(book.levels(9)[0], [(100, 6, 2), (99, 1, 1)]);
        book.apply(&msg('C', 'B', 1, 100, 3, 0));
        assert_eq!(book.levels(9)[0], [(100, 3, 1), (99, 1, 1)]);
        // To another price, and then to another side.
        book.apply(&msg('M', 'B', 2, 98, 4, 0));
        assert_eq!(book.levels(9)[0], [(99, 1, 1), (98, 4, 1)]);
        book.apply(&msg('M', 'A', 2, 102, 4, 0));
        assert_eq!(
            book.levels(9),
            [vec![(99, 1, 1)], vec![(101, 7, 1), (102, 4, 1)]]
        );
        // Unknown orders: one that goes does nothing, one that changes is new.
        book.apply(&msg('C', 'B', 77, 99, 1, 0));
        book.apply(&msg('M', 'B', 78, 97, 1, 0));
        assert_eq!(book.levels(9)[0], [(99, 1, 1), (97, 1, 1)]);
    }

    #[test]
    fn trades_do_not_change_the_book() {
        let mut book = whole();
        let before = book.levels(9);
        for action in ['T', 'F', 'N'] {
            book.apply(&msg(action, 'B', 1, 100, 5, LAST));
        }
        assert_eq!(book.levels(9), before);
    }

    #[test]
    fn a_doubtful_book_is_dropped_until_it_is_cleared() {
        let mut book = whole();
        assert_eq!(
            book.apply(&msg('A', 'B', 9, 100, 1, LAST | BAD)),
            Step::Broken
        );
        assert_eq!(book.levels(9), [vec![], vec![]]);
        assert_eq!(book.apply(&msg('A', 'B', 9, 100, 1, LAST)), Step::Wait);
        assert_eq!(
            book.apply(&msg('R', 'N', 0, UNDEF_PRICE, 0, LAST)),
            Step::Whole
        );
    }

    #[test]
    fn best_prices_replace_the_whole_side() {
        let mut book = whole();
        book.apply(&msg('A', 'B', 0, 98, 2, TOB));
        assert_eq!(book.levels(9), [vec![(98, 2, 1)], vec![(101, 7, 1)]]);
        book.apply(&msg('A', 'A', 0, UNDEF_PRICE, 0, TOB | LAST));
        assert_eq!(book.levels(9), [vec![(98, 2, 1)], vec![]]);
    }

    #[test]
    fn levels_of_a_venue_without_orders() {
        let mut book = OrderBook::of_new_instrument();
        book.apply(&msg('A', 'B', 0, 100, 5, MBP));
        book.apply(&msg('A', 'B', 0, 99, 5, MBP));
        book.apply(&msg('M', 'B', 0, 100, 8, MBP));
        assert_eq!(book.levels(9)[0], [(100, 8, 1), (99, 5, 1)]);
        book.apply(&msg('C', 'B', 0, 100, 0, MBP));
        assert_eq!(book.levels(9)[0], [(99, 5, 1)]);
    }

    #[test]
    fn only_differences_are_sent_and_deletions_first() {
        let old = [vec![(100, 8, 2), (99, 1, 1)], vec![(101, 7, 1)]];
        let new = [vec![(100, 6, 2), (98, 4, 1)], vec![(101, 7, 1)]];
        let sent: Vec<_> = changes(&old, &new)
            .iter()
            .map(|op| (op.action, op.side, op.price, op.qty))
            .collect();
        assert_eq!(
            sent,
            [
                (book_action::DELETE, 0, 99, 0),
                (book_action::CHANGE, 0, 100, 6),
                (book_action::NEW, 0, 98, 4),
            ]
        );
        assert!(changes(&new, &new).is_empty());
    }

    /// Any records: no panic, and the levels are always the sum of the orders.
    #[test]
    fn any_records_leave_a_consistent_book() {
        let mut book = OrderBook::of_new_instrument();
        let mut state = 7_u64;
        for _ in 0..50_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let [a, b, c, d, e, f, ..] = state.to_be_bytes();
            let action = ['A', 'M', 'C', 'T', 'R', 'X', 'A', 'A'][usize::from(a % 8)];
            let action = if action == 'R' && b != 0 { 'A' } else { action };
            let side = ['A', 'B', 'N', 'B'][usize::from(b % 4)];
            let price = if c == 0 {
                UNDEF_PRICE
            } else {
                i64::from(c % 16)
            };
            book.apply(&msg(action, side, u64::from(d), price, u32::from(e), f));
            let mut sums = [BTreeMap::new(), BTreeMap::new()];
            for order in book.orders.values() {
                let sum = &mut sums[usize::from(!order.is_bid)];
                let (size, count) = sum.entry(order.price).or_insert((0_i64, 0_u32));
                *size += i64::from(order.size);
                *count += 1;
            }
            let level = |(price, (size, count)): (&i64, &(i64, u32))| (*price, *size, *count);
            let bids: Vec<_> = sums[0].iter().rev().map(level).collect();
            let asks: Vec<_> = sums[1].iter().map(level).collect();
            assert_eq!(book.levels(usize::MAX), [bids, asks]);
        }
    }
}
