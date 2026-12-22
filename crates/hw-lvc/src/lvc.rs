#![forbid(unsafe_code)]

//! Pre-allocated dense Last-Value Cache indexed by `InstrumentId`.

use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use bytemuck::{Pod, Zeroable};
use hw_ring::SeqLock;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_DECIMALS, KEY_LAST, KEY_OFFER, KEY_OFFERDEPTH, KEY_QTY,
    KEY_QTY_DECIMALS, KEY_SEQ, KEY_SRC_STATUS, KEY_TIME, KEY_UPDATETIME,
};
use hw_types::{
    BookDeltaPayload, BusSlot, Hdr, InstrumentClass, InstrumentId, KeyId, KvUpdatePayload,
    RecordKind, Seq, SourceId, SourceStatus, TradePayload, Ts, MAX_SLOTS,
};

use crate::book::{OrderBook, DEFAULT_BOOK_DEPTH, MAX_BOOK_DEPTH};
use crate::table_index;

/// Mask bit of a key constant.
const fn key_bit(key: KeyId) -> u128 {
    1 << key
}

/// Keys every KV mutation sets from the slot header.
const HEADER_KEYS: u128 = key_bit(KEY_UPDATETIME) | key_bit(KEY_SEQ) | key_bit(KEY_SRC_STATUS);

/// Fixed-layout value record for one instrument (128 `i64` key slots).
///
/// Hot LIVE keys (0..31) occupy the first slots; `populated_lo`/`populated_hi`
/// track which keys have ever been written so snapshots only emit populated keys.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
pub struct KvRecord {
    pub seq: Seq,
    pub ts_recv: Ts,
    pub populated_lo: u64,
    pub populated_hi: u64,
    pub inst: InstrumentId,
    pub source: u16,
    pub class: u8,
    pub status: u8,
    pub slots: [i64; MAX_SLOTS],
}

impl Default for KvRecord {
    fn default() -> Self {
        Self::zeroed()
    }
}

impl KvRecord {
    #[inline]
    pub fn populated_mask(&self) -> u128 {
        u128::from(self.populated_lo) | (u128::from(self.populated_hi) << 64)
    }

    #[inline]
    pub fn set_populated(&mut self, key: KeyId) {
        match key {
            0..=63 => self.populated_lo |= 1 << key,
            64..=127 => self.populated_hi |= 1 << (key & 63),
            _ => {}
        }
    }

    #[inline]
    pub fn set_slot(&mut self, key: KeyId, value: i64) {
        if let Some(slot) = self.slots.get_mut(usize::from(key)) {
            *slot = value;
            self.set_populated(key);
        }
    }

    #[inline]
    pub fn get_slot(&self, key: KeyId) -> Option<i64> {
        let value = self.slots.get(usize::from(key))?;
        (self.populated_mask() & key_bit(key) != 0).then_some(*value)
    }

    /// Take over what a slot header says about this record. It wins over the slot's own
    /// pairs, so it comes after them.
    #[inline]
    fn apply_header(&mut self, hdr: &Hdr) {
        self.inst = hdr.inst;
        self.seq = hdr.seq;
        self.ts_recv = hdr.ts_recv;
        if hdr.source != 0 {
            self.source = hdr.source;
        }
        let online = SourceStatus::Online.as_u8();
        self.status = online;
        self.set_slot(KEY_UPDATETIME, hdr.ts_recv.cast_signed());
        self.set_slot(KEY_SEQ, hdr.seq.cast_signed());
        self.set_slot(KEY_SRC_STATUS, i64::from(online));
    }

    #[inline]
    fn set_decimals(&mut self, decimals: u8, qty_decimals: u8) {
        self.set_slot(KEY_DECIMALS, i64::from(decimals));
        if qty_decimals > 0 {
            self.set_slot(KEY_QTY_DECIMALS, i64::from(qty_decimals));
        }
    }
}

// `set_populated` and `populated_mask` cover exactly these slots.
const _: () = assert!(MAX_SLOTS == 128);

const NO_BOOK_SLOT: u32 = u32::MAX;
pub const DEFAULT_MAX_BOOKS: usize = 4096;

/// Pre-allocated array of seqlock-protected `KvRecord`s plus a lazy, bounded
/// `OrderBook` slab (`book_index` indirection table -> `book_slab`) so instruments
/// without order books consume only 4 bytes of RAM.
pub struct Lvc {
    records: Box<[SeqLock<KvRecord>]>,
    book_index: Box<[AtomicU32]>,
    book_slab: Box<[OnceLock<Box<SeqLock<OrderBook>>>]>,
    next_book_slot: AtomicU32,
    active_books: AtomicUsize,
    book_depth: usize,
}

impl Lvc {
    /// Allocate `capacity` zeroed `KvRecord` slots up front with default depth 20.
    pub fn new(capacity: usize) -> Arc<Self> {
        Self::with_book_depth(capacity, DEFAULT_BOOK_DEPTH)
    }

    /// Allocate `capacity` slots with configurable `book_depth` (1..=50).
    pub fn with_book_depth(capacity: usize, book_depth: usize) -> Arc<Self> {
        Self::with_book_config(capacity, book_depth, capacity.clamp(1, DEFAULT_MAX_BOOKS))
    }

    /// Allocate `capacity` KV slots and a bounded lazy slab of at most `max_books` books.
    pub fn with_book_config(capacity: usize, book_depth: usize, max_books: usize) -> Arc<Self> {
        let mut vec = Vec::with_capacity(capacity);
        let mut book_index = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            vec.push(SeqLock::new(KvRecord::default()));
            book_index.push(AtomicU32::new(NO_BOOK_SLOT));
        }
        let slab_cap = max_books.max(1);
        let mut book_slab = Vec::with_capacity(slab_cap);
        for _ in 0..slab_cap {
            book_slab.push(OnceLock::new());
        }
        Arc::new(Self {
            records: vec.into_boxed_slice(),
            book_index: book_index.into_boxed_slice(),
            book_slab: book_slab.into_boxed_slice(),
            next_book_slot: AtomicU32::new(0),
            active_books: AtomicUsize::new(0),
            book_depth: book_depth.clamp(1, MAX_BOOK_DEPTH),
        })
    }

    #[inline]
    pub fn book_depth(&self) -> usize {
        self.book_depth
    }

    #[inline]
    pub fn active_book_count(&self) -> usize {
        // ORDERING: a statistic that guards no other data.
        self.active_books.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.records.len()
    }

    /// Lock-free optimistic read of the latest `KvRecord` for `inst`.
    #[inline]
    pub fn read(&self, inst: InstrumentId) -> Option<KvRecord> {
        self.records.get(table_index(inst)).map(SeqLock::read)
    }

    /// Lock-free optimistic read of the latest `OrderBook` for `inst`, if any book data exists.
    #[inline]
    pub fn read_book(&self, inst: InstrumentId) -> Option<OrderBook> {
        let slot = self
            .book_index
            .get(table_index(inst))?
            .load(Ordering::Acquire);
        // `NO_BOOK_SLOT` is beyond the slab.
        self.book_slab
            .get(table_index(slot))
            .and_then(OnceLock::get)
            .map(|b| b.read())
    }

    /// Directly overwrite a record (used during snapshot restore on startup).
    pub fn restore_record(&self, inst: InstrumentId, rec: KvRecord) {
        if let Some(cell) = self.records.get(table_index(inst)) {
            cell.write(rec);
        }
    }

    /// Single-writer apply from the sequencer thread. Returns the `u128` mask of
    /// keys modified by this slot (0 if the slot did not mutate KV state).
    #[inline]
    pub fn apply(&self, slot: &BusSlot) -> u128 {
        match slot.kind() {
            RecordKind::KvUpdate => {
                let Some(kv) = slot.as_kv_update() else {
                    return 0;
                };
                self.apply_kv(&slot.hdr, &kv)
            }
            RecordKind::Status => {
                let Some(st) = slot.as_status() else {
                    return 0;
                };
                if st.scope == 1 {
                    self.set_instrument_status(
                        slot.hdr.inst,
                        slot.hdr.seq,
                        slot.hdr.ts_recv,
                        SourceStatus::from_u8(st.status),
                    )
                } else {
                    0
                }
            }
            RecordKind::Trade => {
                let Some(tr) = slot.as_trade() else {
                    return 0;
                };
                self.apply_trade(&slot.hdr, &tr)
            }
            RecordKind::BookDelta => {
                let Some(bd) = slot.as_book_delta() else {
                    return 0;
                };
                self.apply_book_delta(&slot.hdr, &bd)
            }
            RecordKind::PathReg | RecordKind::Empty => 0,
        }
    }

    fn apply_trade(&self, hdr: &Hdr, trade: &TradePayload) -> u128 {
        let Some(cell) = self.records.get(table_index(hdr.inst)) else {
            return 0;
        };
        cell.write_with(|rec| {
            rec.set_slot(KEY_LAST, trade.price);
            rec.set_slot(KEY_QTY, trade.qty);
            rec.set_slot(KEY_TIME, hdr.ts_venue.cast_signed());
            rec.set_decimals(trade.decimals, trade.qty_decimals);
            rec.apply_header(hdr);
        });
        const { key_bit(KEY_LAST) | key_bit(KEY_QTY) | key_bit(KEY_TIME) | HEADER_KEYS }
    }

    /// The order book of `inst`, taken from the slab on first use. `None` once the slab is full.
    #[inline]
    fn book_cell(&self, inst: InstrumentId) -> Option<&SeqLock<OrderBook>> {
        let index = self.book_index.get(table_index(inst))?;
        let slot = index.load(Ordering::Acquire);
        if slot == NO_BOOK_SLOT {
            return self.allocate_book(index);
        }
        let book = self.book_slab.get(table_index(slot))?.get()?;
        Some(book.as_ref())
    }

    fn allocate_book(&self, index: &AtomicU32) -> Option<&SeqLock<OrderBook>> {
        // The counter stops at the slab's size. If it kept counting rejected books it would
        // wrap in time and hand out slots that belong to other instruments.
        let slot = self
            .next_book_slot
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |next| {
                let is_free = table_index(next) < self.book_slab.len();
                is_free.then_some(next.saturating_add(1))
            })
            .ok()?;
        let book = self
            .book_slab
            .get(table_index(slot))?
            .get_or_init(|| Box::new(SeqLock::new(OrderBook::with_max_depth(self.book_depth))));
        index.store(slot, Ordering::Release);
        // ORDERING: a statistic that guards no other data.
        self.active_books.fetch_add(1, Ordering::Relaxed);
        Some(book.as_ref())
    }

    fn apply_book_delta(&self, hdr: &Hdr, delta: &BookDeltaPayload) -> u128 {
        let Some(book_cell) = self.book_cell(hdr.inst) else {
            return 0;
        };
        let mut best_bid = None;
        let mut best_ask = None;
        book_cell.write_with(|book| {
            book.apply_delta(hdr.inst, hdr.seq, hdr.ts_recv, delta);
            best_bid = book.best_bid();
            best_ask = book.best_ask();
        });

        // Automatically sync L1 BBO into KvRecord so KV-only clients get live FAST BBO.
        let Some(cell) = self.records.get(table_index(hdr.inst)) else {
            return 0;
        };
        let mut mask = HEADER_KEYS;
        cell.write_with(|rec| {
            rec.set_decimals(delta.decimals, delta.qty_decimals);
            if let Some(bid) = best_bid {
                rec.set_slot(KEY_BID, bid.price);
                rec.set_slot(KEY_BIDDEPTH, bid.qty);
                mask |= key_bit(KEY_BID) | key_bit(KEY_BIDDEPTH);
            }
            if let Some(ask) = best_ask {
                rec.set_slot(KEY_OFFER, ask.price);
                rec.set_slot(KEY_OFFERDEPTH, ask.qty);
                mask |= key_bit(KEY_OFFER) | key_bit(KEY_OFFERDEPTH);
            }
            rec.apply_header(hdr);
        });
        mask
    }

    #[inline]
    fn apply_kv(&self, hdr: &Hdr, kv: &KvUpdatePayload) -> u128 {
        let Some(cell) = self.records.get(table_index(hdr.inst)) else {
            return 0;
        };
        let mut changed_mask = HEADER_KEYS;
        cell.write_with(|rec| {
            if kv.class != InstrumentClass::Unknown.as_u8() {
                rec.class = kv.class;
            }
            let pairs = kv.key_ids.iter().zip(&kv.values);
            for (&key, &value) in pairs.take(usize::from(kv.count)) {
                if usize::from(key) < MAX_SLOTS {
                    rec.set_slot(key, value);
                    changed_mask |= key_bit(key);
                }
            }
            rec.apply_header(hdr);
        });
        changed_mask
    }

    /// Update status for a single instrument (e.g. `STALE` on source timeout).
    #[inline]
    pub fn set_instrument_status(
        &self,
        inst: InstrumentId,
        seq: Seq,
        ts_recv: Ts,
        status: SourceStatus,
    ) -> u128 {
        let Some(cell) = self.records.get(table_index(inst)) else {
            return 0;
        };
        cell.write_with(|rec| {
            rec.seq = seq;
            rec.ts_recv = ts_recv;
            rec.status = status.as_u8();
            rec.set_slot(KEY_SRC_STATUS, i64::from(status.as_u8()));
            rec.set_slot(KEY_SEQ, seq.cast_signed());
        });
        const { key_bit(KEY_SRC_STATUS) | key_bit(KEY_SEQ) }
    }

    /// Mark every populated instrument belonging to `source` as `status`
    /// (used on adapter heartbeat timeout or cold restart).
    pub fn mark_source_status(
        &self,
        source: SourceId,
        seq: Seq,
        ts_recv: Ts,
        status: SourceStatus,
    ) -> Vec<InstrumentId> {
        self.mark_source_status_raw(source.as_u16(), seq, ts_recv, status)
    }

    /// Mark every populated instrument belonging to a raw per-gate `source_id: u16` as `status`.
    pub fn mark_source_status_raw(
        &self,
        source_id: u16,
        seq: Seq,
        ts_recv: Ts,
        status: SourceStatus,
    ) -> Vec<InstrumentId> {
        let mut affected = Vec::new();
        for (inst, cell) in (0..).zip(&self.records) {
            let cur = cell.read();
            if cur.populated_mask() != 0 && cur.source == source_id {
                self.set_instrument_status(inst, seq, ts_recv, status);
                affected.push(inst);
            }
        }
        affected
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::{book_action, BookLevelOp};

    fn delta(inst: InstrumentId, price: i64) -> BusSlot {
        let op = BookLevelOp {
            price,
            qty: 7,
            action: book_action::NEW,
            ..BookLevelOp::default()
        };
        BusSlot::book_delta_scaled(SourceId::OkxSpot, inst, 1, 2, 0, 2, 3, 1, &[op])
    }

    #[test]
    fn a_full_book_slab_never_hands_out_a_used_slot() {
        let lvc = Lvc::with_book_config(8, 20, 2);
        for inst in [1, 2] {
            assert_ne!(lvc.apply(&delta(inst, 100 * i64::from(inst))), 0);
        }
        for _ in 0..3 {
            assert_eq!(lvc.apply(&delta(3, 300)), 0);
        }
        // Counting on from here would reach a used slot again after 2^32 rejected books.
        assert_eq!(lvc.next_book_slot.load(Ordering::Acquire), 2);
        assert_eq!(lvc.active_book_count(), 2);
        assert!(lvc.read_book(3).is_none());
        for inst in [1, 2] {
            let best = lvc.read_book(inst).unwrap().best_bid().unwrap();
            assert_eq!(best.price, 100 * i64::from(inst));
        }
    }

    #[test]
    fn key_slots_and_the_populated_mask_agree() {
        let mut rec = KvRecord::default();
        for key in [0, 63, 64, 127] {
            assert_eq!(rec.get_slot(key), None);
            rec.set_slot(key, i64::from(key) + 1);
            assert_eq!(rec.get_slot(key), Some(i64::from(key) + 1));
        }
        let mask = rec.populated_mask();
        assert_eq!(mask, 1 | 1 << 63 | 1 << 64 | 1 << 127);
        for key in [128, 200, u16::MAX] {
            rec.set_slot(key, 1);
            assert_eq!(rec.get_slot(key), None);
        }
        assert_eq!(rec.populated_mask(), mask);
    }

    #[test]
    fn unknown_instruments_and_keys_change_nothing() {
        let lvc = Lvc::new(4);
        assert_eq!(lvc.apply(&delta(4, 1)), 0);
        let class = InstrumentClass::Spot;
        let kv =
            |inst, key| BusSlot::kv_update(SourceId::OkxSpot, inst, class, 1, 2, 0, &[(key, 5)]);
        assert_eq!(lvc.apply(&kv(4, KEY_BID)), 0);
        assert_eq!(lvc.apply(&kv(u32::MAX, KEY_BID)), 0);
        assert_eq!(lvc.apply(&kv(1, 128)), HEADER_KEYS);
        assert_eq!(lvc.apply(&kv(1, KEY_BID)), HEADER_KEYS | key_bit(KEY_BID));
        // The header wins over a pair for the same key.
        lvc.apply(&kv(1, KEY_UPDATETIME));
        assert_eq!(lvc.read(1).unwrap().get_slot(KEY_UPDATETIME), Some(2));
    }
}
