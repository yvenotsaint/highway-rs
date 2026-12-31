#![forbid(unsafe_code)]

//! Fixed-layout, zero-allocation aggregated `OrderBook` supporting configurable
//! depth up to `MAX_BOOK_DEPTH = 50` (default 20).

use bytemuck::{Pod, Zeroable};
use hw_types::{book_action, flags, BookDeltaPayload, BookLevelOp, InstrumentId, Seq, Ts};

/// Maximum compile-time book depth (runtime `max_depth` is configurable at startup up to 50).
pub const MAX_BOOK_DEPTH: usize = 50;
pub const DEFAULT_BOOK_DEPTH: usize = 20;

/// The two depths above, as the type `OrderBook` stores them in.
const MAX_DEPTH: u8 = 50;
const DEFAULT_DEPTH: u8 = 20;
/// Not every adapter marks the last part of an update. After this long, a book counts as whole
/// without the mark, so such an adapter is waited for only once. In nanoseconds.
const PATIENCE: Ts = 500_000_000;

const _: () = assert!(MAX_BOOK_DEPTH == 50 && DEFAULT_BOOK_DEPTH == 20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct PriceLevel {
    pub price: i64,
    pub qty: i64,
    pub num_orders: u32,
    pub _pad: u32,
}

#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct OrderBook {
    pub seq: Seq,
    pub ts_recv: Ts,
    /// When the first part of an update came that has not had its last part. 0: none is open.
    pub open_since: Ts,
    pub inst: InstrumentId,
    pub rpt_seq: u32,
    pub bid_len: u8,
    pub ask_len: u8,
    pub decimals: u8,
    pub max_depth: u8,
    pub qty_decimals: u8,
    pub _pad: [u8; 3],
    pub bids: [PriceLevel; MAX_BOOK_DEPTH],
    pub asks: [PriceLevel; MAX_BOOK_DEPTH],
}

impl Default for OrderBook {
    fn default() -> Self {
        let mut b = Self::zeroed();
        b.max_depth = DEFAULT_DEPTH;
        b
    }
}

impl OrderBook {
    pub fn with_max_depth(max_depth: usize) -> Self {
        let mut b = Self::zeroed();
        b.max_depth = u8::try_from(max_depth)
            .unwrap_or(u8::MAX)
            .clamp(1, MAX_DEPTH);
        b
    }

    #[inline]
    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bid_slice().first().copied()
    }

    #[inline]
    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.ask_slice().first().copied()
    }

    #[inline]
    pub fn bid_slice(&self) -> &[PriceLevel] {
        self.bids
            .get(..usize::from(self.bid_len))
            .unwrap_or(&self.bids)
    }

    #[inline]
    pub fn ask_slice(&self) -> &[PriceLevel] {
        self.asks
            .get(..usize::from(self.ask_len))
            .unwrap_or(&self.asks)
    }

    /// Whether no part of an update is still to come, as far as that is known at the time `now`.
    /// In between, a book can lack levels or have some twice.
    #[inline]
    #[must_use]
    pub fn is_whole(&self, now: Ts) -> bool {
        self.open_since == 0 || now.saturating_sub(self.open_since) >= PATIENCE
    }

    /// Note that a part of an update with these flags of its record came at `ts_recv`.
    #[inline]
    pub(crate) fn note_part(&mut self, record_flags: u8, ts_recv: Ts) {
        if record_flags & flags::LAST_IN_TXN != 0 {
            self.open_since = 0;
        } else if self.open_since == 0 {
            // A record without a time counts as old.
            self.open_since = ts_recv.max(1);
        } else {
            // It belongs to the update that is open.
        }
    }

    /// Levels this book keeps per side.
    #[inline]
    fn depth_limit(&self) -> u8 {
        self.max_depth.clamp(1, MAX_DEPTH)
    }

    /// Apply a full `BookSnap` (sorted `(price, qty, num_orders)` slices) in place.
    pub fn apply_snapshot(
        &mut self,
        inst: InstrumentId,
        seq: Seq,
        decimals: u8,
        bids: &[(i64, i64, u32)],
        asks: &[(i64, i64, u32)],
    ) {
        self.inst = inst;
        self.seq = seq;
        self.decimals = decimals;
        self.open_since = 0;
        let limit = self.depth_limit();
        self.bid_len = fill_levels(&mut self.bids, bids, limit);
        self.ask_len = fill_levels(&mut self.asks, asks, limit);
    }

    /// Apply a slice of `BookLevelOp`s (e.g. from `ServerMsg::BookDelta`) in place.
    pub fn apply_ops(
        &mut self,
        inst: InstrumentId,
        seq: Seq,
        rpt_seq: u32,
        decimals: u8,
        ops: &[BookLevelOp],
    ) {
        self.inst = inst;
        self.seq = seq;
        self.decimals = decimals;
        if rpt_seq > 0 {
            self.rpt_seq = rpt_seq;
        }
        let limit = self.depth_limit();
        for &op in ops {
            self.apply_op(op, limit);
        }
    }

    /// Resolve a level-addressed field name such as `"BID_PX_1"`, `"BID_QTY_1"`,
    /// `"BID_CNT_1"`, `"ASK_PX_1"` / `"OFFER_PX_1"`, `"ASK_QTY_1"`, `"ASK_CNT_1"`,
    /// `"DECIMALS"`, `"BID_LEVELS"`, `"ASK_LEVELS"`, `"SEQ"`, `"RPT_SEQ"`.
    /// Level indices are 1-based (`1..=50`).
    pub fn get_field(&self, field: &str) -> Option<i64> {
        let field = field.trim();
        self.book_field(field).or_else(|| self.level_field(field))
    }

    /// Fields of the book as a whole.
    fn book_field(&self, field: &str) -> Option<i64> {
        let is = |names| is_any(field, names);
        if is(&["DECIMALS"]) {
            Some(i64::from(self.decimals))
        } else if is(&["QTY_DECIMALS"]) {
            Some(i64::from(self.qty_decimals))
        } else if is(&["BID_LEVELS"]) {
            Some(i64::from(self.bid_len))
        } else if is(&["ASK_LEVELS", "OFFER_LEVELS"]) {
            Some(i64::from(self.ask_len))
        } else if is(&["SEQ"]) {
            Some(self.seq.cast_signed())
        } else if is(&["RPT_SEQ"]) {
            Some(i64::from(self.rpt_seq))
        } else {
            None
        }
    }

    /// Fields of one price level, `<NAME>_<1-based level>`.
    fn level_field(&self, field: &str) -> Option<i64> {
        let (name, level) = field.rsplit_once('_')?;
        let index = level.parse::<usize>().ok()?.checked_sub(1)?;
        let bid = || self.bid_slice().get(index);
        let ask = || self.ask_slice().get(index);
        let is = |names| is_any(name, names);
        if is(&["BID_PX", "BID"]) {
            bid().map(|l| l.price)
        } else if is(&["BID_QTY", "BID_SIZE", "BIDDEPTH"]) {
            bid().map(|l| l.qty)
        } else if is(&["BID_CNT", "BID_ORDERS"]) {
            bid().map(|l| i64::from(l.num_orders))
        } else if is(&["ASK_PX", "OFFER_PX", "ASK", "OFFER"]) {
            ask().map(|l| l.price)
        } else if is(&["ASK_QTY", "OFFER_QTY", "ASK_SIZE", "OFFERDEPTH"]) {
            ask().map(|l| l.qty)
        } else if is(&["ASK_CNT", "OFFER_CNT", "ASK_ORDERS"]) {
            ask().map(|l| i64::from(l.num_orders))
        } else {
            None
        }
    }

    /// Apply a `BookDeltaPayload` (up to 3 operations) in place with zero heap allocations.
    pub fn apply_delta(&mut self, inst: InstrumentId, seq: Seq, ts_recv: Ts, d: &BookDeltaPayload) {
        self.inst = inst;
        self.seq = seq;
        self.ts_recv = ts_recv;
        self.decimals = d.decimals;
        self.qty_decimals = d.qty_decimals;
        if d.rpt_seq > 0 {
            self.rpt_seq = d.rpt_seq;
        }
        let limit = self.depth_limit();
        for &op in d.ops.iter().take(usize::from(d.count)) {
            self.apply_op(op, limit);
        }
    }

    fn apply_op(&mut self, op: BookLevelOp, limit: u8) {
        let is_bid = op.side == 0;
        let (levels, len) = if is_bid {
            (&mut self.bids, &mut self.bid_len)
        } else {
            (&mut self.asks, &mut self.ask_len)
        };
        match op.action {
            book_action::CLEAR_BOOK => {
                self.bid_len = 0;
                self.ask_len = 0;
            }
            book_action::CLEAR_SIDE => *len = 0,
            book_action::DELETE => delete_level(levels, len, op.price),
            book_action::NEW | book_action::CHANGE if op.qty <= 0 => {
                delete_level(levels, len, op.price);
            }
            book_action::NEW | book_action::CHANGE => {
                let level = PriceLevel {
                    price: op.price,
                    qty: op.qty,
                    num_orders: op.num_orders,
                    _pad: 0,
                };
                // Index 0 is the best level: the highest bid, the lowest ask.
                if is_bid {
                    upsert_level(levels, len, level, limit, |new, old| new > old);
                } else {
                    upsert_level(levels, len, level, limit, |new, old| new < old);
                }
            }
            _ => {}
        }
    }
}

fn is_any(text: &str, names: &[&str]) -> bool {
    names.iter().any(|name| text.eq_ignore_ascii_case(name))
}

/// Overwrite `levels` from the start with up to `limit` rows. Returns how many.
fn fill_levels(levels: &mut [PriceLevel], rows: &[(i64, i64, u32)], limit: u8) -> u8 {
    let count = u8::try_from(rows.len()).unwrap_or(u8::MAX).min(limit);
    let targets = levels.iter_mut().take(usize::from(count));
    for (level, &(price, qty, num_orders)) in targets.zip(rows) {
        *level = PriceLevel {
            price,
            qty,
            num_orders,
            _pad: 0,
        };
    }
    count
}

fn delete_level(levels: &mut [PriceLevel; MAX_BOOK_DEPTH], len: &mut u8, price: i64) {
    let count = (*len).min(MAX_DEPTH);
    let live = levels.get_mut(..usize::from(count)).unwrap_or_default();
    if let Some(position) = live.iter().position(|l| l.price == price) {
        // Close the gap. In bounds: `position` is below the length.
        live.copy_within(position.saturating_add(1).., position);
        *len = count.saturating_sub(1);
    }
}

/// Replace the level at the same price, or insert `level` before the first one it
/// `is_better` than. The worst level drops out of a full book.
#[inline]
fn upsert_level(
    levels: &mut [PriceLevel; MAX_BOOK_DEPTH],
    len: &mut u8,
    level: PriceLevel,
    limit: u8,
    is_better: impl Fn(i64, i64) -> bool,
) {
    let count = (*len).min(limit);
    // At most `limit`, so the slice never falls back to the whole array.
    let live = levels.get(..usize::from(count)).unwrap_or(levels);
    if let Some(position) = live.iter().position(|l| l.price == level.price) {
        if let Some(same_price) = levels.get_mut(position) {
            *same_price = level;
        }
        return;
    }
    let position = live
        .iter()
        .position(|l| is_better(level.price, l.price))
        .unwrap_or(live.len());
    let new_count = count.saturating_add(1).min(limit);
    let tail = levels
        .get_mut(position..usize::from(new_count))
        .unwrap_or_default();
    // Empty when the book is full of better levels.
    let Some(last) = tail.len().checked_sub(1) else {
        return;
    };
    // Make room. In bounds: `last` is the last index.
    tail.copy_within(..last, 1);
    if let Some(slot) = tail.first_mut() {
        *slot = level;
        *len = new_count;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_book_maintains_sorted_depth_and_deletes() {
        let mut book = OrderBook::with_max_depth(3);
        let d = BookDeltaPayload {
            count: 3,
            decimals: 2,
            qty_decimals: 0,
            _pad0: 0,
            rpt_seq: 10,
            _pad1: [0; 2],
            ops: [
                BookLevelOp {
                    price: 27700,
                    qty: 10,
                    num_orders: 1,
                    side: 0,
                    action: book_action::NEW,
                    level: 0,
                    _pad: 0,
                },
                BookLevelOp {
                    price: 27725,
                    qty: 50,
                    num_orders: 3,
                    side: 0,
                    action: book_action::NEW,
                    level: 0,
                    _pad: 0,
                },
                BookLevelOp {
                    price: 27730,
                    qty: 20,
                    num_orders: 2,
                    side: 1,
                    action: book_action::NEW,
                    level: 0,
                    _pad: 0,
                },
            ],
        };
        book.apply_delta(1, 1, 1000, &d);
        assert_eq!(book.best_bid().unwrap().price, 27725);
        assert_eq!(book.best_ask().unwrap().price, 27730);
        assert_eq!(book.bid_slice().len(), 2);

        // Delete top bid -> 27700 becomes best bid.
        let d2 = BookDeltaPayload {
            count: 1,
            decimals: 2,
            qty_decimals: 0,
            _pad0: 0,
            rpt_seq: 11,
            _pad1: [0; 2],
            ops: [
                BookLevelOp {
                    price: 27725,
                    qty: 0,
                    num_orders: 0,
                    side: 0,
                    action: book_action::DELETE,
                    level: 0,
                    _pad: 0,
                },
                BookLevelOp::default(),
                BookLevelOp::default(),
            ],
        };
        book.apply_delta(1, 2, 1001, &d2);
        assert_eq!(book.best_bid().unwrap().price, 27700);
        assert_eq!(book.bid_slice().len(), 1);
        assert_eq!(book.get_field("BID_PX_1"), Some(27700));
        assert_eq!(book.get_field("BID_QTY_1"), Some(10));
        assert_eq!(book.get_field("BID_CNT_1"), Some(1));
        assert_eq!(book.get_field("ASK_PX_1"), Some(27730));
        assert_eq!(book.get_field("OFFER_QTY_1"), Some(20));
        assert_eq!(book.get_field("BID_PX_2"), None);
    }

    /// Random operations against a sorted list that is cut to the depth limit.
    #[test]
    fn books_match_a_simple_model() {
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        let mut random = move |below: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            i64::try_from(x % below).unwrap()
        };
        for depth in [1, 2, 5, 50] {
            let mut book = OrderBook::with_max_depth(depth);
            let mut model: [Vec<(i64, i64)>; 2] = Default::default();
            for step in 0..5_000 {
                let (price, qty) = (random(80), random(6));
                let action = [
                    book_action::NEW,
                    book_action::CHANGE,
                    book_action::DELETE,
                    if random(40) == 0 {
                        book_action::CLEAR_SIDE
                    } else {
                        9
                    },
                ][usize::try_from(random(4)).unwrap()];
                let side = usize::from(random(2) == 1);
                let levels = &mut model[side];
                match action {
                    book_action::CLEAR_SIDE => levels.clear(),
                    9 => {}
                    _ => {
                        let known = levels.iter().any(|l| l.0 == price);
                        levels.retain(|l| l.0 != price);
                        if action != book_action::DELETE && qty > 0 {
                            levels.push((price, qty));
                            levels.sort_by_key(|l| if side == 0 { -l.0 } else { l.0 });
                            levels.truncate(depth);
                            assert!(!known || levels.iter().any(|l| l.0 == price));
                        }
                    }
                }
                let op = BookLevelOp {
                    price,
                    qty,
                    side: u8::try_from(side).unwrap(),
                    action,
                    ..BookLevelOp::default()
                };
                book.apply_ops(1, 2, 3, 4, &[op]);
                let flat =
                    |s: &[PriceLevel]| s.iter().map(|l| (l.price, l.qty)).collect::<Vec<_>>();
                assert_eq!(
                    flat(book.bid_slice()),
                    model[0],
                    "depth {depth}, step {step}"
                );
                assert_eq!(
                    flat(book.ask_slice()),
                    model[1],
                    "depth {depth}, step {step}"
                );
            }
        }
    }

    #[test]
    fn snapshots_are_cut_to_the_depth_and_bad_lengths_stay_in_bounds() {
        let rows: Vec<(i64, i64, u32)> = (0..60).map(|i| (i, 1, 1)).collect();
        for (depth, kept) in [(0, 1), (3, 3), (50, 50), (300, 50)] {
            let mut book = OrderBook::with_max_depth(depth);
            book.apply_snapshot(1, 2, 3, &rows, &rows[..2]);
            assert_eq!(book.bid_slice().len(), kept);
            assert_eq!(book.ask_slice().len(), kept.min(2));
        }
        let mut book = OrderBook::with_max_depth(50);
        book.bid_len = 255;
        assert_eq!(book.bid_slice().len(), MAX_BOOK_DEPTH);
        assert_eq!(book.get_field("BID_PX_51"), None);
        assert_eq!(book.get_field("BID_PX_0"), None);
    }
}
