#![forbid(unsafe_code)]

//! Diffed SHM SPSC publisher for Highway crypto adapters.

use std::collections::BTreeSet;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{KEY_DECIMALS, KEY_QTY_DECIMALS};
use hw_types::{
    flags, BookLevelOp, BusSlot, InstrumentClass, KeyId, SourceId, SourceStatus,
    MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT, MAX_SLOTS,
};
use log::warn;

use crate::now_ns;

enum Sink {
    /// The flag says that the last record did not fit.
    Shm(ShmSpscProducer, bool),
    Mem(Vec<BusSlot>),
}

impl Sink {
    #[inline]
    fn push(&mut self, slot: BusSlot) -> bool {
        match self {
            Sink::Shm(ring, full) => {
                let pushed = ring.push(slot);
                if !pushed && !*full {
                    warn!("the ring to hw-core is full; records are lost");
                }
                *full = !pushed;
                pushed
            }
            Sink::Mem(v) => {
                v.push(slot);
                true
            }
        }
    }

    #[inline]
    fn heartbeat(&self, ts_ns: u64) {
        if let Sink::Shm(p, _) = self {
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
    /// Whether `hw-core` got the path of `local_id`. Without it, it would take the id for
    /// another instrument, so nothing else may be sent before.
    registered: bool,
    /// Bit `k` is set while `hw-core` still needs `last[k]`, because the ring was full.
    unsent: u128,
}

/// The bit of `key` in [`InstMeta::unsent`].
fn key_bit(key: KeyId) -> u128 {
    1u128.checked_shl(u32::from(key)).unwrap_or(0)
}

impl InstMeta {
    /// Send what did not fit earlier. Returns whether records may be sent now.
    #[inline]
    fn prepare(&mut self, sink: &mut Sink) -> bool {
        if self.registered && self.unsent == 0 {
            return true;
        }
        self.catch_up(sink)
    }

    #[cold]
    fn catch_up(&mut self, sink: &mut Sink) -> bool {
        let ts = now_ns();
        if !self.registered {
            let reg = BusSlot::path_reg(self.source, self.local_id, &self.path, self.class, ts);
            self.registered = reg.is_some_and(|reg| sink.push(reg));
        }
        if self.registered && self.unsent != 0 {
            let values: Vec<_> = (0..)
                .zip(&self.last)
                .filter(|(key, _)| self.unsent & key_bit(*key) != 0)
                .filter_map(|(key, value)| Some((key, (*value)?)))
                .collect();
            self.unsent = 0;
            self.send_values(sink, ts, &values);
        }
        self.registered
    }

    fn send_values(&mut self, sink: &mut Sink, ts_venue: u64, values: &[(KeyId, i64)]) {
        let ts_recv = now_ns();
        let mut chunks = values.chunks(MAX_KV_PAIRS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            let pushed = sink.push(BusSlot::kv_update(
                self.source,
                self.local_id,
                self.class,
                ts_venue,
                ts_recv,
                last_flag(chunks.peek().is_none()),
                chunk,
            ));
            if !pushed {
                self.unsent |= chunk.iter().fold(0, |bits, (key, _)| bits | key_bit(*key));
            }
        }
    }
}

/// Flags of a record that may be the last one of its update.
fn last_flag(is_last: bool) -> u8 {
    if is_last {
        flags::LAST_IN_TXN
    } else {
        0
    }
}

/// Manages instrument registration, per-key diffing, and chunked `BusSlot` emission.
pub struct CryptoShmPublisher {
    sink: Sink,
    default_source: SourceId,
    epoch: u64,
    next_local_id: u32,
    by_local_id: HashMap<u32, InstMeta, RandomState>,
    by_path: HashMap<String, u32, RandomState>,
    /// Instruments whose book has a gap and is loaded again.
    resyncing: BTreeSet<u32>,
}

impl CryptoShmPublisher {
    pub fn from_shm(ring: ShmSpscProducer, default_source: SourceId) -> Self {
        let epoch = ring.register_adapter(now_ns());
        Self {
            sink: Sink::Shm(ring, false),
            default_source,
            epoch,
            next_local_id: 1,
            by_local_id: HashMap::with_hasher(RandomState::new()),
            by_path: HashMap::with_hasher(RandomState::new()),
            resyncing: BTreeSet::new(),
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
            resyncing: BTreeSet::new(),
        }
    }

    pub fn take_mem_slots(&mut self) -> Vec<BusSlot> {
        match &mut self.sink {
            Sink::Mem(v) => std::mem::take(v),
            Sink::Shm(..) => Vec::new(),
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
            Sink::Shm(p, _) => p.ring_replaced(),
            Sink::Mem(_) => false,
        }
    }

    pub fn emit_status(&mut self, status: SourceStatus) {
        let slot = BusSlot::status(self.default_source, 0, status, 0, self.epoch, now_ns());
        // The next status replaces a lost one.
        self.sink.push(slot);
    }

    /// The book of `local_id` has a gap and is loaded again.
    pub fn begin_resync(&mut self, local_id: u32) {
        self.resyncing.insert(local_id);
        self.emit_status(SourceStatus::ResyncBegin);
    }

    /// The book of `local_id` is whole. Ends the resync if it was the last one with a gap.
    pub fn book_loaded(&mut self, local_id: u32) {
        if self.resyncing.remove(&local_id) && self.resyncing.is_empty() {
            self.emit_status(SourceStatus::ResyncEnd);
            self.emit_status(SourceStatus::Online);
        }
    }

    /// Every book is loaded again, with status marks of its own.
    pub fn forget_resyncs(&mut self) {
        self.resyncing.clear();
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
        self.next_local_id = local_id.saturating_add(1);
        let ts = now_ns();
        if BusSlot::path_reg(source, local_id, path, class, ts).is_none() {
            warn!("the path {path:?} is empty or too long; nothing is sent for it");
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
                registered: false,
                unsent: 0,
            },
        );

        let mut init_pairs = vec![
            (KEY_DECIMALS, i64::from(px_decimals)),
            (KEY_QTY_DECIMALS, i64::from(qty_decimals)),
        ];
        init_pairs.extend_from_slice(ref_pairs);
        self.emit_kv_diffed(local_id, ts, &init_pairs);
        local_id
    }

    /// Emit only changed `(KeyId, i64)` pairs, chunked into 128 B `KvUpdate` slots.
    /// Returns how many changed. Values that find the ring full are sent again with the next
    /// record of the instrument.
    pub fn emit_kv_diffed(
        &mut self,
        local_id: u32,
        ts_venue: u64,
        pairs: &[(KeyId, i64)],
    ) -> usize {
        let Some(meta) = self.by_local_id.get_mut(&local_id) else {
            return 0;
        };
        let ready = meta.prepare(&mut self.sink);
        let mut changed = Vec::with_capacity(pairs.len());
        for &(key, value) in pairs {
            if let Some(last) = meta.last.get_mut(usize::from(key)) {
                if *last != Some(value) {
                    *last = Some(value);
                    changed.push((key, value));
                }
            }
        }
        if ready {
            meta.send_values(&mut self.sink, ts_venue, &changed);
        } else {
            meta.unsent |= changed
                .iter()
                .fold(0, |bits, (key, _)| bits | key_bit(*key));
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
        let Some(meta) = self.by_local_id.get_mut(&local_id) else {
            return;
        };
        if !meta.prepare(&mut self.sink) {
            return;
        }
        let ts_recv = now_ns();
        let mut chunks = ops.chunks(MAX_BOOK_OPS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            self.sink.push(BusSlot::book_delta_scaled(
                meta.source,
                local_id,
                ts_venue,
                ts_recv,
                last_flag(chunks.peek().is_none()),
                meta.px_decimals,
                meta.qty_decimals,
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
        let Some(meta) = self.by_local_id.get_mut(&local_id) else {
            return;
        };
        if !meta.prepare(&mut self.sink) {
            return;
        }
        self.sink.push(BusSlot::trade_scaled(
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
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use hw_ring::ShmSpscConsumer;
    use hw_types::RecordKind;

    const SOURCE: SourceId = SourceId::OkxSpot;

    /// A publisher on a ring with room for 4 records.
    fn small_ring(name: &str) -> (CryptoShmPublisher, ShmSpscConsumer) {
        let path = std::env::temp_dir().join(format!("hw-crypto-{name}-{}", std::process::id()));
        let hub = ShmSpscConsumer::create(&path, 4, SOURCE.as_u16()).unwrap();
        let ring = ShmSpscProducer::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        (CryptoShmPublisher::from_shm(ring, SOURCE), hub)
    }

    type Sent = (RecordKind, u32, Vec<(KeyId, i64)>);

    /// Kind, instrument and values of every record in the ring.
    fn drain(hub: &mut ShmSpscConsumer) -> Vec<Sent> {
        std::iter::from_fn(|| hub.pop())
            .map(|slot| {
                let values = slot.as_kv_update().map_or(Vec::new(), |kv| {
                    let pairs = kv.key_ids.into_iter().zip(kv.values);
                    pairs.take(usize::from(kv.count)).collect()
                });
                (slot.kind(), slot.hdr.inst, values)
            })
            .collect()
    }

    fn register(publisher: &mut CryptoShmPublisher, path: &str) -> u32 {
        publisher.register_instrument(path, SOURCE, InstrumentClass::Spot, 2, 3, &[])
    }

    const DECIMALS: [(KeyId, i64); 2] = [(KEY_DECIMALS, 2), (KEY_QTY_DECIMALS, 3)];

    #[test]
    fn a_registration_that_did_not_fit_is_sent_before_anything_else() {
        let (mut publisher, mut hub) = small_ring("register");
        let a = register(&mut publisher, "OKX.SPOT.A");
        let b = register(&mut publisher, "OKX.SPOT.B");
        let c = register(&mut publisher, "OKX.SPOT.C");
        assert_eq!(drain(&mut hub).len(), 4);
        assert_eq!((a, b, c), (1, 2, 3));

        publisher.emit_trade(c, 1, 100, 1, 7, 1);
        let (reg, kv, trade) = (RecordKind::PathReg, RecordKind::KvUpdate, RecordKind::Trade);
        let expected = [
            (reg, c, vec![]),
            (kv, c, DECIMALS.to_vec()),
            (trade, c, vec![]),
        ];
        assert_eq!(drain(&mut hub), expected);
        publisher.emit_trade(c, 1, 100, 1, 8, 1);
        assert_eq!(drain(&mut hub), [(trade, c, vec![])]);
    }

    #[test]
    fn values_that_did_not_fit_are_sent_again() {
        let (mut publisher, mut hub) = small_ring("values");
        let a = register(&mut publisher, "OKX.SPOT.A");
        assert_eq!(publisher.emit_kv_diffed(a, 1, &[(0, 10)]), 1);
        assert_eq!(publisher.emit_kv_diffed(a, 1, &[(1, 20)]), 1);
        // The ring is full now.
        assert_eq!(
            publisher.emit_kv_diffed(a, 1, &[(0, 11), (127, 5), (500, 1)]),
            2
        );
        assert_eq!(publisher.emit_kv_diffed(a, 1, &[(0, 12)]), 1);
        assert_eq!(drain(&mut hub).len(), 4);

        // Nothing changed, but the hub still lacks two values.
        assert_eq!(publisher.emit_kv_diffed(a, 1, &[(0, 12)]), 0);
        let expected = [(RecordKind::KvUpdate, a, vec![(0, 12), (127, 5)])];
        assert_eq!(drain(&mut hub), expected);
        assert_eq!(publisher.emit_kv_diffed(a, 1, &[(0, 12)]), 0);
        assert!(drain(&mut hub).is_empty());
    }

    #[test]
    fn nothing_is_sent_for_a_path_that_cannot_be_registered() {
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        for path in ["", &"X".repeat(65)] {
            let id = register(&mut publisher, path);
            publisher.emit_kv_diffed(id, 1, &[(0, 1)]);
            publisher.emit_trade(id, 1, 1, 1, 1, 1);
            publisher.emit_book_ops(id, 1, 1, &[BookLevelOp::default()]);
        }
        assert!(publisher.take_mem_slots().is_empty());
    }

    #[test]
    fn a_resync_ends_with_the_last_book() {
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        publisher.book_loaded(1);
        publisher.begin_resync(1);
        publisher.begin_resync(2);
        publisher.book_loaded(1);
        publisher.book_loaded(1);
        publisher.book_loaded(2);
        publisher.begin_resync(1);
        publisher.forget_resyncs();
        publisher.book_loaded(1);
        let sent: Vec<_> = publisher
            .take_mem_slots()
            .iter()
            .map(|slot| SourceStatus::from_u8(slot.as_status().unwrap().status))
            .collect();
        use SourceStatus::{Online, ResyncBegin, ResyncEnd};
        assert_eq!(
            sent,
            [ResyncBegin, ResyncBegin, ResyncEnd, Online, ResyncBegin]
        );
    }
}
