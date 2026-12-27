#![forbid(unsafe_code)]

//! Exact L2 local orderbook synchronizer with sequence & CRC32 checksum support.
//!
//! Stores both fixed-point `(px: i64, qty: i64)` and raw exchange `(px_str, sz_str)`
//! so OKX v5 and BitGet v3 CRC32 checksums can be verified bit-for-bit against
//! the exchange's un-normalized string formatting.

use std::collections::BTreeMap;

use hw_types::{book_action, BookLevelOp};

use crate::crc32::okx_bitget_book_checksum;
use crate::decimal::parse_fixed_decimal;

const BID: u8 = 0;
const ASK: u8 = 1;

/// Level hint of an operation that the hub matches by price.
const BY_PRICE: u8 = 0xFF;

#[derive(Debug, Clone)]
pub struct BookLevelRaw {
    pub px_str: String,
    pub sz_str: String,
    pub num_orders: u32,
}

impl BookLevelRaw {
    pub fn new(px: impl Into<String>, sz: impl Into<String>, num_orders: u32) -> Self {
        Self {
            px_str: px.into(),
            sz_str: sz.into(),
            num_orders,
        }
    }
}

#[derive(Debug, Clone)]
struct StoredLevel {
    qty: i64,
    num_orders: u32,
    px_str: String,
    sz_str: String,
}

/// Price levels of one side, by price ascending.
type Levels = BTreeMap<i64, StoredLevel>;

impl StoredLevel {
    fn new(qty: i64, raw: &BookLevelRaw) -> Self {
        Self {
            qty,
            num_orders: raw.num_orders,
            px_str: raw.px_str.clone(),
            sz_str: raw.sz_str.clone(),
        }
    }

    fn op(&self, price: i64, side: u8, action: u8, level: u8) -> BookLevelOp {
        BookLevelOp {
            price,
            qty: self.qty,
            num_orders: self.num_orders,
            side,
            action,
            level,
            _pad: 0,
        }
    }
}

/// Per-instrument L2 orderbook maintained inside an isolated crypto adapter.
#[derive(Debug, Clone)]
pub struct LocalOrderBook {
    pub px_decimals: u8,
    pub qty_decimals: u8,
    pub max_depth: usize,
    pub synced: bool,
    pub last_seq: u64,
    /// Bids keyed by price ascending (iterate `.rev()` for best bid first).
    bids: Levels,
    /// Asks keyed by price ascending (iterate forward for best ask first).
    asks: Levels,
}

impl LocalOrderBook {
    pub fn new(px_decimals: u8, qty_decimals: u8, max_depth: usize) -> Self {
        Self {
            px_decimals,
            qty_decimals,
            max_depth: max_depth.clamp(1, 50),
            synced: false,
            last_seq: 0,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.synced = false;
        self.last_seq = 0;
    }

    #[inline]
    pub fn best_bid(&self) -> Option<(i64, i64)> {
        self.bids.iter().next_back().map(|(&p, l)| (p, l.qty))
    }

    #[inline]
    pub fn best_ask(&self) -> Option<(i64, i64)> {
        self.asks.iter().next().map(|(&p, l)| (p, l.qty))
    }

    #[inline]
    /// The prices of the `n`-th best bid and ask. `None` for a side with fewer levels.
    #[must_use]
    pub fn nth_prices(&self, n: usize) -> (Option<i64>, Option<i64>) {
        let skipped = n.saturating_sub(1);
        (
            self.bids.keys().rev().nth(skipped).copied(),
            self.asks.keys().nth(skipped).copied(),
        )
    }

    /// The lowest bid and the highest ask.
    #[must_use]
    pub fn worst_prices(&self) -> (Option<i64>, Option<i64>) {
        (
            self.bids.keys().next().copied(),
            self.asks.keys().next_back().copied(),
        )
    }

    pub fn is_crossed(&self) -> bool {
        match (self.best_bid(), self.best_ask()) {
            (Some((b, _)), Some((a, _))) => b >= a,
            _ => false,
        }
    }

    /// Replace the entire local book from a full snapshot and return `BookLevelOp`s
    /// (`CLEAR_BOOK` followed by top `max_depth` bids and asks).
    pub fn apply_snapshot(
        &mut self,
        seq: u64,
        bids: &[BookLevelRaw],
        asks: &[BookLevelRaw],
    ) -> Vec<BookLevelOp> {
        self.bids = self.parse_side(bids);
        self.asks = self.parse_side(asks);
        self.synced = true;
        self.last_seq = seq;
        self.build_full_snapshot_ops()
    }

    /// Take over the best levels of an exchange that sends them all again after every change.
    /// Returns the whole book the first time, and later only what has changed.
    pub fn replace(
        &mut self,
        seq: u64,
        bids: &[BookLevelRaw],
        asks: &[BookLevelRaw],
    ) -> Vec<BookLevelOp> {
        let visible = |side: &[BookLevelRaw]| {
            let best = side.iter().take(self.max_depth);
            best.cloned().collect::<Vec<_>>()
        };
        let (bids, asks) = (visible(bids), visible(asks));
        if !self.synced {
            return self.apply_snapshot(seq, &bids, &asks);
        }
        let (new_bids, new_asks) = (self.parse_side(&bids), self.parse_side(&asks));
        let mut ops = changed_levels(&self.bids, &new_bids, BID);
        ops.extend(changed_levels(&self.asks, &new_asks, ASK));
        self.bids = new_bids;
        self.asks = new_asks;
        self.last_seq = seq;
        ops
    }

    /// Price and quantity of a level. `None` if either is not a number.
    fn parse_level(&self, raw: &BookLevelRaw) -> Option<(i64, i64)> {
        let price = parse_fixed_decimal(&raw.px_str, self.px_decimals)?;
        let qty = parse_fixed_decimal(&raw.sz_str, self.qty_decimals)?;
        Some((price, qty))
    }

    fn parse_side(&self, raw: &[BookLevelRaw]) -> Levels {
        raw.iter()
            .filter_map(|raw| {
                let (price, qty) = self.parse_level(raw)?;
                (qty > 0).then(|| (price, StoredLevel::new(qty, raw)))
            })
            .collect()
    }

    /// Apply incremental level deltas (`qty == 0` deletes level) and return `BookLevelOp`s
    /// for Highway's `OrderBook` slab.
    pub fn apply_deltas(
        &mut self,
        seq: u64,
        bids: &[BookLevelRaw],
        asks: &[BookLevelRaw],
    ) -> Vec<BookLevelOp> {
        let mut ops = Vec::with_capacity(bids.len().saturating_add(asks.len()));
        for raw in bids {
            if let Some((price, qty)) = self.parse_level(raw) {
                ops.extend(apply_level(&mut self.bids, BID, price, qty, raw));
            }
        }
        for raw in asks {
            if let Some((price, qty)) = self.parse_level(raw) {
                ops.extend(apply_level(&mut self.asks, ASK, price, qty, raw));
            }
        }
        // Highway keeps only the best levels, so it does not have those that moved up.
        let bids_up = exposed(&ops, BID, self.bids.iter().rev(), self.max_depth, |a, b| {
            a > b
        });
        let asks_up = exposed(&ops, ASK, self.asks.iter(), self.max_depth, |a, b| a < b);
        ops.extend(bids_up);
        ops.extend(asks_up);

        if seq > 0 {
            self.last_seq = seq;
        }
        ops
    }

    /// Verify OKX v5 / BitGet v3 CRC32 checksum against top-25 bid/ask raw strings.
    pub fn verify_okx_bitget_crc32(&self, expected: i32) -> bool {
        let got = okx_bitget_book_checksum(
            self.bids
                .iter()
                .rev()
                .take(25)
                .map(|(_, l)| (l.px_str.as_str(), l.sz_str.as_str())),
            self.asks
                .iter()
                .take(25)
                .map(|(_, l)| (l.px_str.as_str(), l.sz_str.as_str())),
        );
        got == expected
    }

    fn build_full_snapshot_ops(&self) -> Vec<BookLevelOp> {
        let clear = BookLevelOp {
            action: book_action::CLEAR_BOOK,
            ..BookLevelOp::default()
        };
        let mut ops = Vec::with_capacity(self.max_depth.saturating_mul(2).saturating_add(1));
        ops.push(clear);
        let snapshot = |side| {
            move |(rank, (&price, level)): (usize, (&i64, &StoredLevel))| {
                let rank = u8::try_from(rank).unwrap_or(BY_PRICE);
                level.op(price, side, book_action::NEW, rank)
            }
        };
        let bids = self.bids.iter().rev().take(self.max_depth).enumerate();
        let asks = self.asks.iter().take(self.max_depth).enumerate();
        ops.extend(bids.map(snapshot(BID)));
        ops.extend(asks.map(snapshot(ASK)));
        ops
    }
}

/// The operations that turn the side `before` into `after`. The deletes come first, because
/// Highway has no room for more than the best levels.
fn changed_levels(before: &Levels, after: &Levels, side: u8) -> Vec<BookLevelOp> {
    let gone = before.keys().filter(|&price| !after.contains_key(price));
    let mut ops: Vec<BookLevelOp> = gone.map(|&price| delete(price, side)).collect();
    for (&price, level) in after {
        let action = match before.get(&price) {
            None => book_action::NEW,
            Some(old) if (old.qty, old.num_orders) != (level.qty, level.num_orders) => {
                book_action::CHANGE
            }
            Some(_) => continue,
        };
        ops.push(level.op(price, side, action, BY_PRICE));
    }
    ops
}

fn delete(price: i64, side: u8) -> BookLevelOp {
    BookLevelOp {
        price,
        side,
        action: book_action::DELETE,
        level: BY_PRICE,
        ..BookLevelOp::default()
    }
}

/// Set or delete one level. `None` if there was nothing to delete.
fn apply_level(
    levels: &mut Levels,
    side: u8,
    price: i64,
    qty: i64,
    raw: &BookLevelRaw,
) -> Option<BookLevelOp> {
    if qty <= 0 {
        levels.remove(&price)?;
        return Some(delete(price, side));
    }
    let level = StoredLevel::new(qty, raw);
    let mut op = level.op(price, side, book_action::NEW, BY_PRICE);
    if levels.insert(price, level).is_some() {
        op.action = book_action::CHANGE;
    }
    Some(op)
}

/// Operations that add the levels which the deletes in `ops` may have moved into the best
/// `depth` ones. `best_first` is the side after `ops`.
fn exposed<'a>(
    ops: &[BookLevelOp],
    side: u8,
    best_first: impl Iterator<Item = (&'a i64, &'a StoredLevel)> + Clone,
    depth: usize,
    is_better: fn(i64, i64) -> bool,
) -> Vec<BookLevelOp> {
    let deleted = ops
        .iter()
        .filter(|op| op.side == side && op.action == book_action::DELETE);
    if deleted.clone().next().is_none() {
        return Vec::new();
    }
    // A delete behind the last visible level moves nothing into view. That level is sent
    // again after every delete anyway.
    let last_visible = best_first
        .clone()
        .nth(depth.saturating_sub(1))
        .map(|(&price, _)| price);
    let count = deleted
        .filter(|op| last_visible.is_none_or(|last| is_better(op.price, last)))
        .count()
        .clamp(1, depth.max(1));
    best_first
        .take(depth)
        .skip(depth.saturating_sub(count))
        .map(|(&price, level)| level.op(price, side, book_action::NEW, BY_PRICE))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_book_that_is_sent_again_gives_only_its_changes() {
        let raw = |levels: &[(&str, &str)]| -> Vec<BookLevelRaw> {
            let of = |(px, qty): &(&str, &str)| BookLevelRaw::new(*px, *qty, 0);
            levels.iter().map(of).collect()
        };
        let mut book = LocalOrderBook::new(0, 0, 2);
        // The third level is not visible.
        let bids = raw(&[("10", "1"), ("9", "2"), ("8", "3")]);
        let asks = raw(&[("11", "1")]);
        let ops = book.replace(5, &bids, &asks);
        assert_eq!((ops.len(), ops[0].action), (4, book_action::CLEAR_BOOK));
        assert!(book.replace(6, &bids, &asks).is_empty());

        // The best bid is gone, one quantity is new, and one level has moved up.
        let ops = book.replace(7, &raw(&[("9", "4"), ("8", "3")]), &asks);
        let told: Vec<_> = ops.iter().map(|op| (op.action, op.price, op.qty)).collect();
        let expected = [
            (book_action::DELETE, 10, 0),
            (book_action::NEW, 8, 3),
            (book_action::CHANGE, 9, 4),
        ];
        assert_eq!(told, expected);
        assert_eq!((book.last_seq, book.best_bid()), (7, Some((9, 4))));

        // A side can become empty.
        let ops = book.replace(8, &raw(&[("9", "4"), ("8", "3")]), &[]);
        assert_eq!(
            (ops.len(), ops[0].action, ops[0].side),
            (1, book_action::DELETE, ASK)
        );
    }

    #[test]
    fn snapshot_delta_delete_and_crc32_verification() {
        let mut book = LocalOrderBook::new(1, 4, 20);
        let ops = book.apply_snapshot(
            100,
            &[
                BookLevelRaw::new("3366.1", "7", 1),
                BookLevelRaw::new("3366", "6", 1),
            ],
            &[
                BookLevelRaw::new("3366.8", "9", 1),
                BookLevelRaw::new("3368", "8", 1),
            ],
        );
        assert_eq!(ops.len(), 5); // CLEAR_BOOK + 2 bids + 2 asks
        assert!(!book.is_crossed());
        assert_eq!(book.best_bid(), Some((33661, 70_000)));
        assert_eq!(book.best_ask(), Some((33668, 90_000)));

        let expected = okx_bitget_book_checksum(
            [("3366.1", "7"), ("3366", "6")],
            [("3366.8", "9"), ("3368", "8")],
        );
        assert!(book.verify_okx_bitget_crc32(expected));
        assert!(!book.verify_okx_bitget_crc32(expected.wrapping_add(1)));

        // Delete top bid via qty=0 delta.
        let dops = book.apply_deltas(
            101,
            &[BookLevelRaw::new("3366.1", "0", 0)],
            &[BookLevelRaw::new("3366.8", "12.5", 2)],
        );
        assert_eq!(dops.len(), 2);
        assert_eq!(dops[0].action, book_action::DELETE);
        assert_eq!(dops[1].action, book_action::CHANGE);
        assert_eq!(book.best_bid(), Some((33660, 60_000)));
        assert_eq!(book.best_ask(), Some((33668, 125_000)));
    }

    /// What `hw-core` makes of the operations: it keeps the best `depth` levels of a side.
    struct Hub {
        depth: usize,
        sides: [BTreeMap<i64, i64>; 2],
    }

    impl Hub {
        fn apply(&mut self, ops: &[BookLevelOp]) {
            for op in ops {
                if op.action == book_action::CLEAR_BOOK {
                    self.sides = Default::default();
                    continue;
                }
                // Asks are kept under the negated price, so the best level is always last.
                let side = &mut self.sides[usize::from(op.side)];
                let key = if op.side == BID { op.price } else { -op.price };
                if op.action == book_action::DELETE {
                    side.remove(&key);
                } else {
                    side.insert(key, op.qty);
                }
                if side.len() > self.depth {
                    side.pop_first();
                }
            }
        }

        fn matches(&self, book: &LocalOrderBook) -> bool {
            let bids = book.bids.iter().rev().map(|(p, l)| (*p, l.qty));
            let asks = book.asks.iter().map(|(p, l)| (-*p, l.qty));
            let [hub_bids, hub_asks] = &self.sides;
            bids.take(self.depth)
                .eq(hub_bids.iter().rev().map(|(p, q)| (*p, *q)))
                && asks
                    .take(self.depth)
                    .eq(hub_asks.iter().rev().map(|(p, q)| (*p, *q)))
        }
    }

    fn levels(raw: &[(i64, i64)]) -> Vec<BookLevelRaw> {
        raw.iter()
            .map(|(px, qty)| BookLevelRaw::new(px.to_string(), qty.to_string(), 1))
            .collect()
    }

    #[test]
    fn deleting_several_levels_exposes_as_many() {
        let mut book = LocalOrderBook::new(0, 0, 3);
        let mut hub = Hub {
            depth: 3,
            sides: Default::default(),
        };
        let bids: Vec<_> = (1..=7).map(|px| (px, 10)).collect();
        hub.apply(&book.apply_snapshot(1, &levels(&bids), &[]));
        hub.apply(&book.apply_deltas(2, &levels(&[(7, 0), (6, 0)]), &[]));
        assert!(hub.matches(&book));
        // Fewer levels remain than the hub keeps.
        hub.apply(&book.apply_deltas(3, &levels(&[(5, 0), (4, 0), (3, 0)]), &[]));
        assert_eq!(hub.sides[0].len(), 2);
        assert!(hub.matches(&book));
    }

    #[test]
    fn the_hub_always_has_the_best_levels() {
        for depth in [1, 3, 5] {
            let mut book = LocalOrderBook::new(0, 0, depth);
            let mut hub = Hub {
                depth,
                sides: Default::default(),
            };
            hub.apply(&book.apply_snapshot(1, &[], &[]));
            let mut state = 88_172_645_463_325_252u64;
            let mut random = |limit: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                i64::try_from(state % limit).unwrap()
            };
            for seq in 0..3_000 {
                let mut side = |base| -> Vec<_> {
                    let count = random(6);
                    (0..count).map(|_| (base + random(12), random(3))).collect()
                };
                let (bids, asks) = (side(100), side(200));
                hub.apply(&book.apply_deltas(seq, &levels(&bids), &levels(&asks)));
                assert!(hub.matches(&book), "depth {depth}, update {seq}");
            }
        }
    }

    #[test]
    fn a_depth_of_zero_does_not_panic() {
        let mut book = LocalOrderBook::new(0, 0, 3);
        book.max_depth = 0;
        assert_eq!(book.apply_snapshot(1, &levels(&[(5, 1)]), &[]).len(), 1);
        assert_eq!(book.apply_deltas(2, &levels(&[(5, 0)]), &[]).len(), 1);
    }
}
