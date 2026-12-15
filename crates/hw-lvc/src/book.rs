#![forbid(unsafe_code)]

//! Fixed-layout, zero-allocation aggregated `OrderBook` supporting configurable
//! depth up to `MAX_BOOK_DEPTH = 50` (default 20).

use bytemuck::{Pod, Zeroable};
use hw_types::{book_action, BookDeltaPayload, BookLevelOp, InstrumentId, Seq, Ts};

/// Maximum compile-time book depth (runtime `max_depth` is configurable at startup up to 50).
pub const MAX_BOOK_DEPTH: usize = 50;
pub const DEFAULT_BOOK_DEPTH: usize = 20;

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
        b.max_depth = DEFAULT_BOOK_DEPTH as u8;
        b
    }
}

impl OrderBook {
    pub fn with_max_depth(max_depth: usize) -> Self {
        let mut b = Self::zeroed();
        b.max_depth = max_depth.clamp(1, MAX_BOOK_DEPTH) as u8;
        b
    }

    #[inline]
    pub fn best_bid(&self) -> Option<PriceLevel> {
        if self.bid_len > 0 {
            Some(self.bids[0])
        } else {
            None
        }
    }

    #[inline]
    pub fn best_ask(&self) -> Option<PriceLevel> {
        if self.ask_len > 0 {
            Some(self.asks[0])
        } else {
            None
        }
    }

    #[inline]
    pub fn bid_slice(&self) -> &[PriceLevel] {
        &self.bids[..(self.bid_len as usize).min(MAX_BOOK_DEPTH)]
    }

    #[inline]
    pub fn ask_slice(&self) -> &[PriceLevel] {
        &self.asks[..(self.ask_len as usize).min(MAX_BOOK_DEPTH)]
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
        let limit = (self.max_depth as usize).clamp(1, MAX_BOOK_DEPTH);
        let nb = bids.len().min(limit);
        for (i, &(price, qty, num_orders)) in bids[..nb].iter().enumerate() {
            self.bids[i] = PriceLevel {
                price,
                qty,
                num_orders,
                _pad: 0,
            };
        }
        self.bid_len = nb as u8;
        let na = asks.len().min(limit);
        for (i, &(price, qty, num_orders)) in asks[..na].iter().enumerate() {
            self.asks[i] = PriceLevel {
                price,
                qty,
                num_orders,
                _pad: 0,
            };
        }
        self.ask_len = na as u8;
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
        let limit = (self.max_depth as usize).clamp(1, MAX_BOOK_DEPTH);
        for &op in ops {
            self.apply_op(op, limit);
        }
    }

    /// Resolve a level-addressed field name such as `"BID_PX_1"`, `"BID_QTY_1"`,
    /// `"BID_CNT_1"`, `"ASK_PX_1"` / `"OFFER_PX_1"`, `"ASK_QTY_1"`, `"ASK_CNT_1"`,
    /// `"DECIMALS"`, `"BID_LEVELS"`, `"ASK_LEVELS"`, `"SEQ"`, `"RPT_SEQ"`.
    /// Level indices are 1-based (`1..=50`).
    pub fn get_field(&self, field: &str) -> Option<i64> {
        let f = field.trim();
        if f.eq_ignore_ascii_case("DECIMALS") {
            return Some(self.decimals as i64);
        }
        if f.eq_ignore_ascii_case("QTY_DECIMALS") {
            return Some(self.qty_decimals as i64);
        }
        if f.eq_ignore_ascii_case("BID_LEVELS") {
            return Some(self.bid_len as i64);
        }
        if f.eq_ignore_ascii_case("ASK_LEVELS") || f.eq_ignore_ascii_case("OFFER_LEVELS") {
            return Some(self.ask_len as i64);
        }
        if f.eq_ignore_ascii_case("SEQ") {
            return Some(self.seq as i64);
        }
        if f.eq_ignore_ascii_case("RPT_SEQ") {
            return Some(self.rpt_seq as i64);
        }

        let (prefix, idx_str) = f.rsplit_once('_')?;
        let level_1based: usize = idx_str.parse().ok()?;
        if level_1based == 0 || level_1based > MAX_BOOK_DEPTH {
            return None;
        }
        let idx = level_1based - 1;

        if prefix.eq_ignore_ascii_case("BID_PX") || prefix.eq_ignore_ascii_case("BID") {
            self.bid_slice().get(idx).map(|l| l.price)
        } else if prefix.eq_ignore_ascii_case("BID_QTY")
            || prefix.eq_ignore_ascii_case("BID_SIZE")
            || prefix.eq_ignore_ascii_case("BIDDEPTH")
        {
            self.bid_slice().get(idx).map(|l| l.qty)
        } else if prefix.eq_ignore_ascii_case("BID_CNT")
            || prefix.eq_ignore_ascii_case("BID_ORDERS")
        {
            self.bid_slice().get(idx).map(|l| l.num_orders as i64)
        } else if prefix.eq_ignore_ascii_case("ASK_PX")
            || prefix.eq_ignore_ascii_case("OFFER_PX")
            || prefix.eq_ignore_ascii_case("ASK")
            || prefix.eq_ignore_ascii_case("OFFER")
        {
            self.ask_slice().get(idx).map(|l| l.price)
        } else if prefix.eq_ignore_ascii_case("ASK_QTY")
            || prefix.eq_ignore_ascii_case("OFFER_QTY")
            || prefix.eq_ignore_ascii_case("ASK_SIZE")
            || prefix.eq_ignore_ascii_case("OFFERDEPTH")
        {
            self.ask_slice().get(idx).map(|l| l.qty)
        } else if prefix.eq_ignore_ascii_case("ASK_CNT")
            || prefix.eq_ignore_ascii_case("OFFER_CNT")
            || prefix.eq_ignore_ascii_case("ASK_ORDERS")
        {
            self.ask_slice().get(idx).map(|l| l.num_orders as i64)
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
        let limit = (self.max_depth as usize).clamp(1, MAX_BOOK_DEPTH);
        let count = (d.count as usize).min(hw_types::MAX_BOOK_OPS_PER_SLOT);
        for i in 0..count {
            self.apply_op(d.ops[i], limit);
        }
    }

    fn apply_op(&mut self, op: BookLevelOp, limit: usize) {
        match op.action {
            book_action::CLEAR_BOOK => {
                self.bid_len = 0;
                self.ask_len = 0;
            }
            book_action::CLEAR_SIDE => {
                if op.side == 0 {
                    self.bid_len = 0;
                } else {
                    self.ask_len = 0;
                }
            }
            book_action::DELETE => {
                if op.side == 0 {
                    delete_level(&mut self.bids, &mut self.bid_len, op.price);
                } else {
                    delete_level(&mut self.asks, &mut self.ask_len, op.price);
                }
            }
            book_action::NEW | book_action::CHANGE => {
                if op.qty <= 0 {
                    if op.side == 0 {
                        delete_level(&mut self.bids, &mut self.bid_len, op.price);
                    } else {
                        delete_level(&mut self.asks, &mut self.ask_len, op.price);
                    }
                    return;
                }
                let lvl = PriceLevel {
                    price: op.price,
                    qty: op.qty,
                    num_orders: op.num_orders,
                    _pad: 0,
                };
                if op.side == 0 {
                    upsert_bid(&mut self.bids, &mut self.bid_len, lvl, limit);
                } else {
                    upsert_ask(&mut self.asks, &mut self.ask_len, lvl, limit);
                }
            }
            _ => {}
        }
    }
}

fn delete_level(levels: &mut [PriceLevel; MAX_BOOK_DEPTH], len: &mut u8, price: i64) {
    let n = (*len as usize).min(MAX_BOOK_DEPTH);
    if let Some(pos) = levels[..n].iter().position(|l| l.price == price) {
        for i in pos..n.saturating_sub(1) {
            levels[i] = levels[i + 1];
        }
        *len = (n - 1) as u8;
    }
}

/// Bids are sorted descending by price (index 0 = highest bid).
fn upsert_bid(levels: &mut [PriceLevel; MAX_BOOK_DEPTH], len: &mut u8, lvl: PriceLevel, limit: usize) {
    let n = (*len as usize).min(limit);
    // Update existing price level if present.
    if let Some(pos) = levels[..n].iter().position(|l| l.price == lvl.price) {
        levels[pos] = lvl;
        return;
    }
    // Find insertion index (descending).
    let pos = levels[..n]
        .iter()
        .position(|l| lvl.price > l.price)
        .unwrap_or(n);
    if pos >= limit {
        return;
    }
    let new_len = (n + 1).min(limit);
    for i in (pos + 1..new_len).rev() {
        levels[i] = levels[i - 1];
    }
    levels[pos] = lvl;
    *len = new_len as u8;
}

/// Asks are sorted ascending by price (index 0 = lowest ask).
fn upsert_ask(levels: &mut [PriceLevel; MAX_BOOK_DEPTH], len: &mut u8, lvl: PriceLevel, limit: usize) {
    let n = (*len as usize).min(limit);
    if let Some(pos) = levels[..n].iter().position(|l| l.price == lvl.price) {
        levels[pos] = lvl;
        return;
    }
    let pos = levels[..n]
        .iter()
        .position(|l| lvl.price < l.price)
        .unwrap_or(n);
    if pos >= limit {
        return;
    }
    let new_len = (n + 1).min(limit);
    for i in (pos + 1..new_len).rev() {
        levels[i] = levels[i - 1];
    }
    levels[pos] = lvl;
    *len = new_len as u8;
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
                BookLevelOp { price: 27700, qty: 10, num_orders: 1, side: 0, action: book_action::NEW, level: 0, _pad: 0 },
                BookLevelOp { price: 27725, qty: 50, num_orders: 3, side: 0, action: book_action::NEW, level: 0, _pad: 0 },
                BookLevelOp { price: 27730, qty: 20, num_orders: 2, side: 1, action: book_action::NEW, level: 0, _pad: 0 },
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
                BookLevelOp { price: 27725, qty: 0, num_orders: 0, side: 0, action: book_action::DELETE, level: 0, _pad: 0 },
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
}
