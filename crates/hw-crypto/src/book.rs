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

/// Per-instrument L2 orderbook maintained inside an isolated crypto adapter.
#[derive(Debug, Clone)]
pub struct LocalOrderBook {
    pub px_decimals: u8,
    pub qty_decimals: u8,
    pub max_depth: usize,
    pub synced: bool,
    pub last_seq: u64,
    /// Bids keyed by price ascending (iterate `.rev()` for best bid first).
    bids: BTreeMap<i64, StoredLevel>,
    /// Asks keyed by price ascending (iterate forward for best ask first).
    asks: BTreeMap<i64, StoredLevel>,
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
        self.bids.clear();
        self.asks.clear();
        for b in bids {
            if let (Some(px), Some(qty)) = (
                parse_fixed_decimal(&b.px_str, self.px_decimals),
                parse_fixed_decimal(&b.sz_str, self.qty_decimals),
            ) {
                if qty > 0 {
                    self.bids.insert(
                        px,
                        StoredLevel {
                            qty,
                            num_orders: b.num_orders,
                            px_str: b.px_str.clone(),
                            sz_str: b.sz_str.clone(),
                        },
                    );
                }
            }
        }
        for a in asks {
            if let (Some(px), Some(qty)) = (
                parse_fixed_decimal(&a.px_str, self.px_decimals),
                parse_fixed_decimal(&a.sz_str, self.qty_decimals),
            ) {
                if qty > 0 {
                    self.asks.insert(
                        px,
                        StoredLevel {
                            qty,
                            num_orders: a.num_orders,
                            px_str: a.px_str.clone(),
                            sz_str: a.sz_str.clone(),
                        },
                    );
                }
            }
        }
        self.synced = true;
        self.last_seq = seq;
        self.build_full_snapshot_ops()
    }

    /// Apply incremental level deltas (`qty == 0` deletes level) and return `BookLevelOp`s
    /// for Highway's `OrderBook` slab.
    pub fn apply_deltas(
        &mut self,
        seq: u64,
        bids: &[BookLevelRaw],
        asks: &[BookLevelRaw],
    ) -> Vec<BookLevelOp> {
        let mut ops = Vec::with_capacity(bids.len() + asks.len());

        for b in bids {
            let Some(px) = parse_fixed_decimal(&b.px_str, self.px_decimals) else {
                continue;
            };
            let Some(qty) = parse_fixed_decimal(&b.sz_str, self.qty_decimals) else {
                continue;
            };
            if qty <= 0 {
                if self.bids.remove(&px).is_some() {
                    ops.push(BookLevelOp {
                        price: px,
                        qty: 0,
                        num_orders: 0,
                        side: 0,
                        action: book_action::DELETE,
                        level: 0xFF,
                        _pad: 0,
                    });
                }
            } else {
                let existed = self.bids.contains_key(&px);
                self.bids.insert(
                    px,
                    StoredLevel {
                        qty,
                        num_orders: b.num_orders,
                        px_str: b.px_str.clone(),
                        sz_str: b.sz_str.clone(),
                    },
                );
                ops.push(BookLevelOp {
                    price: px,
                    qty,
                    num_orders: b.num_orders,
                    side: 0,
                    action: if existed { book_action::CHANGE } else { book_action::NEW },
                    level: 0xFF,
                    _pad: 0,
                });
            }
        }

        for a in asks {
            let Some(px) = parse_fixed_decimal(&a.px_str, self.px_decimals) else {
                continue;
            };
            let Some(qty) = parse_fixed_decimal(&a.sz_str, self.qty_decimals) else {
                continue;
            };
            if qty <= 0 {
                if self.asks.remove(&px).is_some() {
                    ops.push(BookLevelOp {
                        price: px,
                        qty: 0,
                        num_orders: 0,
                        side: 1,
                        action: book_action::DELETE,
                        level: 0xFF,
                        _pad: 0,
                    });
                }
            } else {
                let existed = self.asks.contains_key(&px);
                self.asks.insert(
                    px,
                    StoredLevel {
                        qty,
                        num_orders: a.num_orders,
                        px_str: a.px_str.clone(),
                        sz_str: a.sz_str.clone(),
                    },
                );
                ops.push(BookLevelOp {
                    price: px,
                    qty,
                    num_orders: a.num_orders,
                    side: 1,
                    action: if existed { book_action::CHANGE } else { book_action::NEW },
                    level: 0xFF,
                    _pad: 0,
                });
            }
        }

        // If a delete inside top-N exposed a deeper level that Highway's truncated OrderBook
        // might not hold, ensure top-max_depth is consistent by appending any newly exposed
        // boundary levels on deletes.
        let had_bid_del = ops.iter().any(|o| o.side == 0 && o.action == book_action::DELETE);
        let had_ask_del = ops.iter().any(|o| o.side == 1 && o.action == book_action::DELETE);
        if had_bid_del && self.bids.len() >= self.max_depth {
            if let Some((&px, lvl)) = self.bids.iter().rev().nth(self.max_depth - 1) {
                ops.push(BookLevelOp {
                    price: px,
                    qty: lvl.qty,
                    num_orders: lvl.num_orders,
                    side: 0,
                    action: book_action::NEW,
                    level: 0xFF,
                    _pad: 0,
                });
            }
        }
        if had_ask_del && self.asks.len() >= self.max_depth {
            if let Some((&px, lvl)) = self.asks.iter().nth(self.max_depth - 1) {
                ops.push(BookLevelOp {
                    price: px,
                    qty: lvl.qty,
                    num_orders: lvl.num_orders,
                    side: 1,
                    action: book_action::NEW,
                    level: 0xFF,
                    _pad: 0,
                });
            }
        }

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
        let mut ops = Vec::with_capacity(1 + self.max_depth * 2);
        ops.push(BookLevelOp {
            price: 0,
            qty: 0,
            num_orders: 0,
            side: 0,
            action: book_action::CLEAR_BOOK,
            level: 0,
            _pad: 0,
        });
        for (i, (&px, lvl)) in self.bids.iter().rev().take(self.max_depth).enumerate() {
            ops.push(BookLevelOp {
                price: px,
                qty: lvl.qty,
                num_orders: lvl.num_orders,
                side: 0,
                action: book_action::NEW,
                level: i as u8,
                _pad: 0,
            });
        }
        for (i, (&px, lvl)) in self.asks.iter().take(self.max_depth).enumerate() {
            ops.push(BookLevelOp {
                price: px,
                qty: lvl.qty,
                num_orders: lvl.num_orders,
                side: 1,
                action: book_action::NEW,
                level: i as u8,
                _pad: 0,
            });
        }
        ops
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
