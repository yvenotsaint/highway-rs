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
    BookDeltaPayload, BusSlot, InstrumentClass, InstrumentId, KeyId, KvUpdatePayload, RecordKind,
    Seq, SourceId, SourceStatus, TradePayload, Ts, MAX_SLOTS,
};

use crate::book::{OrderBook, DEFAULT_BOOK_DEPTH, MAX_BOOK_DEPTH};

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
        (self.populated_lo as u128) | ((self.populated_hi as u128) << 64)
    }

    #[inline]
    pub fn set_populated(&mut self, key: KeyId) {
        let bit = key as usize;
        if bit < 64 {
            self.populated_lo |= 1u64 << bit;
        } else if bit < MAX_SLOTS {
            self.populated_hi |= 1u64 << (bit - 64);
        }
    }

    #[inline]
    pub fn set_slot(&mut self, key: KeyId, value: i64) {
        let idx = key as usize;
        if idx < MAX_SLOTS {
            self.slots[idx] = value;
            self.set_populated(key);
        }
    }

    #[inline]
    pub fn get_slot(&self, key: KeyId) -> Option<i64> {
        let idx = key as usize;
        if idx < MAX_SLOTS && (self.populated_mask() & (1u128 << idx)) != 0 {
            Some(self.slots[idx])
        } else {
            None
        }
    }
}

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
        Self::with_book_config(capacity, book_depth, capacity.min(DEFAULT_MAX_BOOKS).max(1))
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
        self.active_books.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.records.len()
    }

    /// Lock-free optimistic read of the latest `KvRecord` for `inst`.
    #[inline]
    pub fn read(&self, inst: InstrumentId) -> Option<KvRecord> {
        self.records.get(inst as usize).map(SeqLock::read)
    }

    /// Lock-free optimistic read of the latest `OrderBook` for `inst`, if any book data exists.
    #[inline]
    pub fn read_book(&self, inst: InstrumentId) -> Option<OrderBook> {
        let slot = self.book_index.get(inst as usize)?.load(Ordering::Acquire);
        if slot == NO_BOOK_SLOT {
            return None;
        }
        self.book_slab
            .get(slot as usize)
            .and_then(OnceLock::get)
            .map(|b| b.read())
    }

    /// Directly overwrite a record (used during snapshot restore on startup).
    pub fn restore_record(&self, inst: InstrumentId, rec: KvRecord) {
        if let Some(cell) = self.records.get(inst as usize) {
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
                self.apply_kv(slot.hdr.inst, slot.hdr.seq, slot.hdr.ts_recv, slot.hdr.source, &kv)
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
                self.apply_trade(slot.hdr.inst, slot.hdr.seq, slot.hdr.ts_venue, slot.hdr.ts_recv, slot.hdr.source, &tr)
            }
            RecordKind::BookDelta => {
                let Some(bd) = slot.as_book_delta() else {
                    return 0;
                };
                self.apply_book_delta(slot.hdr.inst, slot.hdr.seq, slot.hdr.ts_recv, slot.hdr.source, &bd)
            }
            RecordKind::PathReg | RecordKind::Empty => 0,
        }
    }

    fn apply_trade(
        &self,
        inst: InstrumentId,
        seq: Seq,
        ts_venue: Ts,
        ts_recv: Ts,
        source: u16,
        tr: &TradePayload,
    ) -> u128 {
        let Some(cell) = self.records.get(inst as usize) else {
            return 0;
        };
        cell.write_with(|rec| {
            rec.inst = inst;
            rec.seq = seq;
            rec.ts_recv = ts_recv;
            if source != 0 {
                rec.source = source;
            }
            rec.status = SourceStatus::Online as u8;
            rec.set_slot(KEY_LAST, tr.price);
            rec.set_slot(KEY_QTY, tr.qty);
            rec.set_slot(KEY_TIME, ts_venue as i64);
            rec.set_slot(KEY_DECIMALS, tr.decimals as i64);
            if tr.qty_decimals > 0 {
                rec.set_slot(KEY_QTY_DECIMALS, tr.qty_decimals as i64);
            }
            rec.set_slot(KEY_UPDATETIME, ts_recv as i64);
            rec.set_slot(KEY_SEQ, seq as i64);
            rec.set_slot(KEY_SRC_STATUS, SourceStatus::Online as i64);
        });
        (1u128 << KEY_LAST)
            | (1u128 << KEY_QTY)
            | (1u128 << KEY_TIME)
            | (1u128 << KEY_UPDATETIME)
            | (1u128 << KEY_SEQ)
            | (1u128 << KEY_SRC_STATUS)
    }

    fn apply_book_delta(
        &self,
        inst: InstrumentId,
        seq: Seq,
        ts_recv: Ts,
        source: u16,
        bd: &BookDeltaPayload,
    ) -> u128 {
        let Some(idx_cell) = self.book_index.get(inst as usize) else {
            return 0;
        };
        let mut slot = idx_cell.load(Ordering::Acquire);
        if slot == NO_BOOK_SLOT {
            let new_slot = self.next_book_slot.fetch_add(1, Ordering::AcqRel);
            if (new_slot as usize) >= self.book_slab.len() {
                return 0;
            }
            let depth = self.book_depth;
            let _ = self.book_slab[new_slot as usize]
                .set(Box::new(SeqLock::new(OrderBook::with_max_depth(depth))));
            idx_cell.store(new_slot, Ordering::Release);
            self.active_books.fetch_add(1, Ordering::Relaxed);
            slot = new_slot;
        }
        let Some(book_cell) = self.book_slab.get(slot as usize).and_then(OnceLock::get) else {
            return 0;
        };
        let mut best_bid = None;
        let mut best_ask = None;
        book_cell.write_with(|b| {
            b.apply_delta(inst, seq, ts_recv, bd);
            best_bid = b.best_bid();
            best_ask = b.best_ask();
        });

        // Automatically sync L1 BBO into KvRecord so KV-only clients get live FAST BBO.
        let Some(cell) = self.records.get(inst as usize) else {
            return 0;
        };
        let mut mask = (1u128 << KEY_UPDATETIME) | (1u128 << KEY_SEQ) | (1u128 << KEY_SRC_STATUS);
        cell.write_with(|rec| {
            rec.inst = inst;
            rec.seq = seq;
            rec.ts_recv = ts_recv;
            if source != 0 {
                rec.source = source;
            }
            rec.status = SourceStatus::Online as u8;
            rec.set_slot(KEY_DECIMALS, bd.decimals as i64);
            if bd.qty_decimals > 0 {
                rec.set_slot(KEY_QTY_DECIMALS, bd.qty_decimals as i64);
            }
            if let Some(bb) = best_bid {
                rec.set_slot(KEY_BID, bb.price);
                rec.set_slot(KEY_BIDDEPTH, bb.qty);
                mask |= (1u128 << KEY_BID) | (1u128 << KEY_BIDDEPTH);
            }
            if let Some(ba) = best_ask {
                rec.set_slot(KEY_OFFER, ba.price);
                rec.set_slot(KEY_OFFERDEPTH, ba.qty);
                mask |= (1u128 << KEY_OFFER) | (1u128 << KEY_OFFERDEPTH);
            }
            rec.set_slot(KEY_UPDATETIME, ts_recv as i64);
            rec.set_slot(KEY_SEQ, seq as i64);
            rec.set_slot(KEY_SRC_STATUS, SourceStatus::Online as i64);
        });
        mask
    }

    #[inline]
    fn apply_kv(
        &self,
        inst: InstrumentId,
        seq: Seq,
        ts_recv: Ts,
        source: u16,
        kv: &KvUpdatePayload,
    ) -> u128 {
        let Some(cell) = self.records.get(inst as usize) else {
            return 0;
        };
        let mut changed_mask = 0u128;
        let count = (kv.count as usize).min(hw_types::MAX_KV_PAIRS_PER_SLOT);
        cell.write_with(|rec| {
            rec.inst = inst;
            rec.seq = seq;
            rec.ts_recv = ts_recv;
            if source != 0 {
                rec.source = source;
            }
            if kv.class != InstrumentClass::Unknown as u8 {
                rec.class = kv.class;
            }
            rec.status = SourceStatus::Online as u8;
            for i in 0..count {
                let k = kv.key_ids[i];
                let v = kv.values[i];
                if (k as usize) < MAX_SLOTS {
                    rec.set_slot(k, v);
                    changed_mask |= 1u128 << k;
                }
            }
            rec.set_slot(KEY_UPDATETIME, ts_recv as i64);
            rec.set_slot(KEY_SEQ, seq as i64);
            rec.set_slot(KEY_SRC_STATUS, SourceStatus::Online as i64);
            changed_mask |=
                (1u128 << KEY_UPDATETIME) | (1u128 << KEY_SEQ) | (1u128 << KEY_SRC_STATUS);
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
        let Some(cell) = self.records.get(inst as usize) else {
            return 0;
        };
        cell.write_with(|rec| {
            rec.seq = seq;
            rec.ts_recv = ts_recv;
            rec.status = status as u8;
            rec.set_slot(KEY_SRC_STATUS, status as i64);
            rec.set_slot(KEY_SEQ, seq as i64);
        });
        (1u128 << KEY_SRC_STATUS) | (1u128 << KEY_SEQ)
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
        self.mark_source_status_raw(source as u16, seq, ts_recv, status)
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
        for (idx, cell) in self.records.iter().enumerate() {
            let cur = cell.read();
            if cur.populated_mask() != 0 && cur.source == source_id {
                self.set_instrument_status(idx as InstrumentId, seq, ts_recv, status);
                affected.push(idx as InstrumentId);
            }
        }
        affected
    }
}
