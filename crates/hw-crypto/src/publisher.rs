#![forbid(unsafe_code)]

//! Diffed SHM SPSC publisher for Highway crypto adapters.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{KEY_DECIMALS, KEY_QTY_DECIMALS};
use hw_types::{
    flags, BookLevelOp, BusSlot, InstrumentClass, KeyId, SourceId, SourceStatus,
    MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT, MAX_SLOTS,
};

use crate::now_ns;

enum Sink {
    Shm(ShmSpscProducer),
    Mem(Vec<BusSlot>),
}

impl Sink {
    #[inline]
    fn push(&mut self, slot: BusSlot) -> bool {
        match self {
            Sink::Shm(p) => p.push(slot),
            Sink::Mem(v) => {
                v.push(slot);
                true
            }
        }
    }

    #[inline]
    fn heartbeat(&self, ts_ns: u64) {
        if let Sink::Shm(p) = self {
            p.heartbeat(ts_ns);
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstMeta {
    pub local_id: u32,
    pub path: String,
    pub source: SourceId,
    pub class: InstrumentClass,
    pub px_decimals: u8,
    pub qty_decimals: u8,
    last: [Option<i64>; MAX_SLOTS],
}

/// Manages instrument registration, per-key diffing, and chunked `BusSlot` emission.
pub struct CryptoShmPublisher {
    sink: Sink,
    default_source: SourceId,
    epoch: u64,
    next_local_id: u32,
    by_local_id: HashMap<u32, InstMeta, RandomState>,
    by_path: HashMap<String, u32, RandomState>,
}

impl CryptoShmPublisher {
    pub fn from_shm(ring: ShmSpscProducer, default_source: SourceId) -> Self {
        let epoch = ring.register_adapter(now_ns());
        Self {
            sink: Sink::Shm(ring),
            default_source,
            epoch,
            next_local_id: 1,
            by_local_id: HashMap::with_hasher(RandomState::new()),
            by_path: HashMap::with_hasher(RandomState::new()),
        }
    }

    /// In-memory publisher for unit tests and offline verification.
    pub fn in_memory(default_source: SourceId) -> Self {
        Self {
            sink: Sink::Mem(Vec::new()),
            default_source,
            epoch: 1,
            next_local_id: 1,
            by_local_id: HashMap::with_hasher(RandomState::new()),
            by_path: HashMap::with_hasher(RandomState::new()),
        }
    }

    pub fn take_mem_slots(&mut self) -> Vec<BusSlot> {
        match &mut self.sink {
            Sink::Mem(v) => std::mem::take(v),
            Sink::Shm(_) => Vec::new(),
        }
    }

    #[inline]
    pub fn heartbeat(&self) {
        self.sink.heartbeat(now_ns());
    }

    /// Whether `hw-core` has restarted. Start over with a new publisher then: this one's
    /// records no longer arrive.
    #[must_use]
    pub fn hub_restarted(&self) -> bool {
        match &self.sink {
            Sink::Shm(p) => p.ring_replaced(),
            Sink::Mem(_) => false,
        }
    }

    pub fn emit_status(&mut self, status: SourceStatus) {
        let slot = BusSlot::status(self.default_source, 0, status, 0, self.epoch, now_ns());
        let _ = self.sink.push(slot);
    }

    pub fn meta(&self, local_id: u32) -> Option<&InstMeta> {
        self.by_local_id.get(&local_id)
    }

    pub fn local_id_for_path(&self, path: &str) -> Option<u32> {
        self.by_path.get(path).copied()
    }

    /// Register an instrument path (idempotent) and emit `PathReg` + initial REF metadata.
    pub fn register_instrument(
        &mut self,
        path: &str,
        source: SourceId,
        class: InstrumentClass,
        px_decimals: u8,
        qty_decimals: u8,
        ref_pairs: &[(KeyId, i64)],
    ) -> u32 {
        if let Some(&existing) = self.by_path.get(path) {
            if !ref_pairs.is_empty() {
                self.emit_kv_diffed(existing, now_ns(), ref_pairs);
            }
            return existing;
        }
        let local_id = self.next_local_id;
        self.next_local_id += 1;
        let ts = now_ns();
        if let Some(reg) = BusSlot::path_reg(source, local_id, path, class, ts) {
            let _ = self.sink.push(reg);
        }
        self.by_path.insert(path.to_string(), local_id);
        self.by_local_id.insert(
            local_id,
            InstMeta {
                local_id,
                path: path.to_string(),
                source,
                class,
                px_decimals,
                qty_decimals,
                last: [None; MAX_SLOTS],
            },
        );

        let mut init_pairs = Vec::with_capacity(2 + ref_pairs.len());
        init_pairs.push((KEY_DECIMALS, px_decimals as i64));
        init_pairs.push((KEY_QTY_DECIMALS, qty_decimals as i64));
        init_pairs.extend_from_slice(ref_pairs);
        self.emit_kv_diffed(local_id, ts, &init_pairs);
        local_id
    }

    /// Emit only changed `(KeyId, i64)` pairs, chunked into 128 B `KvUpdate` slots.
    pub fn emit_kv_diffed(&mut self, local_id: u32, ts_venue: u64, pairs: &[(KeyId, i64)]) -> usize {
        let Some(meta) = self.by_local_id.get_mut(&local_id) else {
            return 0;
        };
        let mut changed = Vec::with_capacity(pairs.len());
        for &(k, v) in pairs {
            let idx = k as usize;
            if idx < MAX_SLOTS && meta.last[idx] != Some(v) {
                meta.last[idx] = Some(v);
                changed.push((k, v));
            }
        }
        if changed.is_empty() {
            return 0;
        }
        let ts_recv = now_ns();
        let (source, class) = (meta.source, meta.class);
        let chunks = changed.chunks(MAX_KV_PAIRS_PER_SLOT);
        let total = chunks.len();
        for (i, chunk) in chunks.enumerate() {
            let slot_flags = if i + 1 == total { flags::LAST_IN_TXN } else { 0 };
            let _ = self.sink.push(BusSlot::kv_update(
                source,
                local_id,
                class,
                ts_venue,
                ts_recv,
                slot_flags,
                chunk,
            ));
        }
        changed.len()
    }

    /// Emit a slice of `BookLevelOp`s chunked into 3-op `BookDelta` slots with `qty_decimals`.
    pub fn emit_book_ops(
        &mut self,
        local_id: u32,
        ts_venue: u64,
        rpt_seq: u32,
        ops: &[BookLevelOp],
    ) {
        if ops.is_empty() {
            return;
        }
        let Some(meta) = self.by_local_id.get(&local_id) else {
            return;
        };
        let (source, px_dec, qty_dec) = (meta.source, meta.px_decimals, meta.qty_decimals);
        let ts_recv = now_ns();
        let chunks = ops.chunks(MAX_BOOK_OPS_PER_SLOT);
        let total = chunks.len();
        for (i, chunk) in chunks.enumerate() {
            let slot_flags = if i + 1 == total { flags::LAST_IN_TXN } else { 0 };
            let _ = self.sink.push(BusSlot::book_delta_scaled(
                source,
                local_id,
                ts_venue,
                ts_recv,
                slot_flags,
                px_dec,
                qty_dec,
                rpt_seq,
                chunk,
            ));
        }
    }

    /// Emit an unconflated reliable `Trade` slot with `qty_decimals`.
    pub fn emit_trade(
        &mut self,
        local_id: u32,
        ts_venue: u64,
        price: i64,
        qty: i64,
        trade_id: u64,
        aggressor_side: u8,
    ) {
        let Some(meta) = self.by_local_id.get(&local_id) else {
            return;
        };
        let slot = BusSlot::trade_scaled(
            meta.source,
            local_id,
            ts_venue,
            now_ns(),
            price,
            qty,
            trade_id,
            aggressor_side,
            meta.px_decimals,
            meta.qty_decimals,
        );
        let _ = self.sink.push(slot);
    }
}
