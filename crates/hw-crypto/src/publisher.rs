#![forbid(unsafe_code)]

//! Diffed SHM SPSC publisher for Highway crypto adapters.

use std::collections::{BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{KEY_DECIMALS, KEY_QTY_DECIMALS};
use hw_types::{
    flags, BookLevelOp, BusSlot, InstrumentClass, KeyId, SourceId, SourceStatus,
    MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT, MAX_SLOTS,
};
use log::warn;

use crate::{now_ns, ListedStatuses, TradingStatus};

/// Records that may wait for a hub that is slow for a moment. They take 8 MB.
const MAX_BACKLOG: usize = 65_536;

/// The ring to `hw-core`, with the records that did not fit yet.
struct HubRing {
    ring: ShmSpscProducer,
    backlog: VecDeque<BusSlot>,
    max_backlog: usize,
    /// A record found no room in the backlog either.
    overflowed: bool,
}

impl HubRing {
    fn new(ring: ShmSpscProducer) -> Self {
        Self {
            ring,
            backlog: VecDeque::new(),
            max_backlog: MAX_BACKLOG,
            overflowed: false,
        }
    }

    /// Returns `false` if the record is lost.
    #[inline]
    fn push(&mut self, slot: BusSlot) -> bool {
        if (self.backlog.is_empty() || self.send_backlog()) && self.ring.has_room() {
            return self.ring.push(slot);
        }
        self.keep(slot)
    }

    #[cold]
    fn keep(&mut self, slot: BusSlot) -> bool {
        let has_room = self.backlog.len() < self.max_backlog;
        if has_room {
            if self.backlog.is_empty() {
                warn!("the ring to hw-core is full; records wait");
            }
            self.backlog.push_back(slot);
        } else {
            if !self.overflowed {
                warn!("hw-core does not read its ring; records are lost");
            }
            self.overflowed = true;
        }
        has_room
    }

    /// Send what waits, in order. Returns whether nothing waits any more.
    #[cold]
    fn send_backlog(&mut self) -> bool {
        while self.ring.has_room() {
            let Some(slot) = self.backlog.pop_front() else {
                return true;
            };
            self.ring.push(slot);
        }
        self.backlog.is_empty()
    }
}

enum Sink {
    Shm(HubRing),
    Mem(Vec<BusSlot>),
}

impl Sink {
    #[inline]
    fn push(&mut self, slot: BusSlot) -> bool {
        match self {
            Sink::Shm(hub) => hub.push(slot),
            Sink::Mem(v) => {
                v.push(slot);
                true
            }
        }
    }

    #[inline]
    fn heartbeat(&mut self, ts_ns: u64) {
        if let Sink::Shm(hub) = self {
            hub.ring.heartbeat(ts_ns);
            hub.send_backlog();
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
    /// Whether all its connections to the exchange work.
    connected: bool,
    /// The values are from before an outage. All records say so.
    stale: bool,
    /// The book is from before an outage, so the instrument stays stale until it comes.
    needs_book: bool,
    /// `hw-core` still has to be told `stale`, because the ring was full.
    mark_unsent: bool,
    /// An outage may have hidden a change of the trading status, so the next list decides.
    status_unsure: bool,
}

/// The bit of `key` in [`InstMeta::unsent`].
fn key_bit(key: KeyId) -> u128 {
    1u128.checked_shl(u32::from(key)).unwrap_or(0)
}

impl InstMeta {
    /// Send a record, which says whether the instrument is stale.
    #[inline]
    fn push(&self, sink: &mut Sink, mut slot: BusSlot) -> bool {
        if self.stale {
            slot.hdr.flags |= flags::STALE;
        }
        sink.push(slot)
    }

    /// Tell `hw-core` that the instrument is stale, or that it no longer is. It learns it from
    /// the first record if it does not know the instrument yet.
    fn send_mark(&mut self, sink: &mut Sink, epoch: u64) {
        let status = if self.stale {
            SourceStatus::Stale
        } else {
            SourceStatus::Online
        };
        let slot = BusSlot::status(self.source, self.local_id, status, 1, epoch, now_ns());
        self.mark_unsent = self.registered && !sink.push(slot);
    }

    /// Returns whether it was live before.
    fn lose_connection(&mut self, books_lost: bool) -> bool {
        self.connected = false;
        self.needs_book |= books_lost;
        self.status_unsure = true;
        !std::mem::replace(&mut self.stale, true)
    }

    /// New data has come over a working connection. Returns whether that made it live again.
    #[inline]
    fn refresh(&mut self) -> bool {
        let is_live_again = self.stale && !self.needs_book;
        if is_live_again {
            self.stale = false;
        }
        is_live_again
    }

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

    /// Send the values that differ from the last ones. Returns how many do.
    fn send_changed(&mut self, sink: &mut Sink, ts_venue: u64, pairs: &[(KeyId, i64)]) -> usize {
        let ready = self.prepare(sink);
        let mut changed = Vec::with_capacity(pairs.len());
        for &(key, value) in pairs {
            if let Some(last) = self.last.get_mut(usize::from(key)) {
                if *last != Some(value) {
                    *last = Some(value);
                    changed.push((key, value));
                }
            }
        }
        if ready {
            self.send_values(sink, ts_venue, &changed);
        } else {
            self.unsent |= changed
                .iter()
                .fold(0, |bits, (key, _)| bits | key_bit(*key));
        }
        changed.len()
    }

    fn send_values(&mut self, sink: &mut Sink, ts_venue: u64, values: &[(KeyId, i64)]) {
        let ts_recv = now_ns();
        let mut chunks = values.chunks(MAX_KV_PAIRS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            let slot = BusSlot::kv_update(
                self.source,
                self.local_id,
                self.class,
                ts_venue,
                ts_recv,
                last_flag(chunks.peek().is_none()),
                chunk,
            );
            let pushed = self.push(sink, slot);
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
    /// Whether all connections to the exchange work.
    connected: bool,
    /// Whether they have worked before. An instrument that comes later is stale until its book
    /// is there, like the first ones.
    was_connected: bool,
    /// Some instrument has `mark_unsent`.
    marks_unsent: bool,
}

impl CryptoShmPublisher {
    /// Everything is stale until [`CryptoShmPublisher::connected`].
    pub fn from_shm(ring: ShmSpscProducer, default_source: SourceId) -> Self {
        let epoch = ring.register_adapter(now_ns());
        Self {
            sink: Sink::Shm(HubRing::new(ring)),
            default_source,
            epoch,
            next_local_id: 1,
            by_local_id: HashMap::with_hasher(RandomState::new()),
            by_path: HashMap::with_hasher(RandomState::new()),
            resyncing: BTreeSet::new(),
            connected: false,
            was_connected: false,
            marks_unsent: false,
        }
    }

    /// In-memory publisher for unit tests and offline verification. It counts as connected.
    pub fn in_memory(default_source: SourceId) -> Self {
        Self {
            sink: Sink::Mem(Vec::new()),
            default_source,
            epoch: 1,
            next_local_id: 1,
            by_local_id: HashMap::with_hasher(RandomState::new()),
            by_path: HashMap::with_hasher(RandomState::new()),
            resyncing: BTreeSet::new(),
            connected: true,
            was_connected: false,
            marks_unsent: false,
        }
    }

    pub fn take_mem_slots(&mut self) -> Vec<BusSlot> {
        match &mut self.sink {
            Sink::Mem(v) => std::mem::take(v),
            Sink::Shm(_) => Vec::new(),
        }
    }

    pub fn heartbeat(&mut self) {
        self.sink.heartbeat(now_ns());
        if self.marks_unsent {
            self.mark_all(|meta| meta.mark_unsent);
        }
    }

    /// All connections to the exchange work. Each instrument stays stale until its data comes:
    /// the book, if that was lost, or else anything.
    pub fn connected(&mut self) {
        self.connected = true;
        self.was_connected = true;
        self.mark_all(|meta| {
            meta.connected = true;
            meta.mark_unsent
        });
    }

    /// Like [`CryptoShmPublisher::connected`], if these instruments have connections of their
    /// own.
    pub fn connected_for(&mut self, local_ids: &[u32]) {
        for local_id in local_ids {
            if let Some(meta) = self.by_local_id.get_mut(local_id) {
                meta.connected = true;
            }
        }
    }

    /// Like [`CryptoShmPublisher::connection_lost`], for these instruments only. Says nothing
    /// about the source as a whole.
    pub fn connection_lost_for(&mut self, local_ids: &[u32], books_lost: bool) {
        self.mark_all(|meta| {
            if !local_ids.contains(&meta.local_id) {
                return meta.mark_unsent;
            }
            meta.lose_connection(books_lost) || meta.mark_unsent
        });
    }

    /// A connection to the exchange is lost: mark every instrument stale. `books_lost` says
    /// whether it was the one with the books, which then come again.
    pub fn connection_lost(&mut self, books_lost: bool) {
        self.connected = false;
        self.emit_status(SourceStatus::Stale);
        self.mark_all(|meta| meta.lose_connection(books_lost));
    }

    /// The data comes from a file, so it does not wait for a connection.
    pub fn offline(&mut self) {
        self.connected = true;
        self.mark_all(|meta| {
            meta.connected = true;
            meta.needs_book = false;
            std::mem::replace(&mut meta.stale, false)
        });
    }

    /// Change every instrument, and send the mark of those for which `change` returns true.
    fn mark_all(&mut self, change: impl Fn(&mut InstMeta) -> bool) {
        self.marks_unsent = false;
        for local_id in 1..self.next_local_id {
            let Some(meta) = self.by_local_id.get_mut(&local_id) else {
                continue;
            };
            if change(meta) {
                meta.send_mark(&mut self.sink, self.epoch);
            }
            self.marks_unsent |= meta.mark_unsent;
        }
    }

    /// Whether to start over with a new publisher, which sends everything again: `hw-core` has
    /// restarted and this publisher's records no longer arrive, or it did not read for so long
    /// that records were lost, and reads again.
    #[must_use]
    pub fn must_start_over(&self) -> bool {
        match &self.sink {
            Sink::Shm(hub) => {
                hub.ring.ring_replaced() || (hub.overflowed && hub.backlog.is_empty())
            }
            Sink::Mem(_) => false,
        }
    }

    /// Wait up to `limit` for `hw-core` to make room for every record that waits. For data from
    /// a file, which comes faster than any exchange sends.
    pub fn flush(&mut self, limit: Duration) {
        let started = Instant::now();
        while let Sink::Shm(hub) = &mut self.sink {
            if hub.backlog.is_empty() || hub.send_backlog() || started.elapsed() >= limit {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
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
            if let Some(meta) = self.by_local_id.get_mut(&existing) {
                meta.send_changed(&mut self.sink, now_ns(), ref_pairs);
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
        let awaits_book = !self.connected || self.was_connected;
        let mut meta = InstMeta {
            local_id,
            path: path.to_string(),
            source,
            class,
            px_decimals,
            qty_decimals,
            last: [None; MAX_SLOTS],
            registered: false,
            unsent: 0,
            connected: self.connected,
            stale: awaits_book,
            needs_book: awaits_book,
            mark_unsent: false,
            status_unsure: false,
        };

        // These do not come over the websocket, so they do not end an outage.
        let mut init_pairs = vec![
            (KEY_DECIMALS, i64::from(px_decimals)),
            (KEY_QTY_DECIMALS, i64::from(qty_decimals)),
        ];
        init_pairs.extend_from_slice(ref_pairs);
        meta.send_changed(&mut self.sink, ts, &init_pairs);
        self.by_local_id.insert(local_id, meta);
        local_id
    }

    /// The exchange no longer lists `local_id`: say so, mark it stale and forget it. If the path
    /// is registered again, it gets a new number.
    pub fn retire(&mut self, local_id: u32) {
        self.emit_listed(local_id, &[TradingStatus::Closed.pair()]);
        let Some(mut meta) = self.by_local_id.remove(&local_id) else {
            return;
        };
        if meta.lose_connection(true) {
            meta.send_mark(&mut self.sink, self.epoch);
        }
        self.by_path.remove(&meta.path);
        // Its book does not come any more.
        self.book_loaded(local_id);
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
        let refreshed = meta.connected && meta.refresh();
        let changed = meta.send_changed(&mut self.sink, ts_venue, pairs);
        if refreshed && changed == 0 {
            // No record says that the values are good again.
            meta.send_mark(&mut self.sink, self.epoch);
            self.marks_unsent |= meta.mark_unsent;
        }
        changed
    }

    /// Send the values that differ, like [`CryptoShmPublisher::emit_kv_diffed`]. They come from
    /// the list of the exchange and not over its websocket, so they do not end an outage.
    pub fn emit_listed(&mut self, local_id: u32, pairs: &[(KeyId, i64)]) {
        if let Some(meta) = self.by_local_id.get_mut(&local_id) {
            meta.send_changed(&mut self.sink, now_ns(), pairs);
        }
    }

    /// Publish an answer of [`crate::watch_statuses`]: what is new in it, and after an outage
    /// everything.
    pub fn emit_statuses(&mut self, answer: &ListedStatuses) {
        for listed in answer {
            let Some(meta) = self.by_local_id.get_mut(&listed.local_id) else {
                continue;
            };
            if listed.is_new || meta.status_unsure {
                meta.status_unsure &= !meta.connected;
                meta.send_changed(&mut self.sink, now_ns(), &[listed.status.pair()]);
            }
        }
    }

    /// Emit a slice of `BookLevelOp`s chunked into 3-op `BookDelta` slots with `qty_decimals`.
    pub fn emit_book_ops(
        &mut self,
        local_id: u32,
        ts_venue: u64,
        rpt_seq: u32,
        ops: &[BookLevelOp],
    ) {
        let Some(meta) = self.by_local_id.get_mut(&local_id) else {
            return;
        };
        meta.needs_book &= !meta.connected;
        let refreshed = meta.connected && meta.refresh();
        if ops.is_empty() {
            if refreshed {
                meta.send_mark(&mut self.sink, self.epoch);
                self.marks_unsent |= meta.mark_unsent;
            }
            return;
        }
        if !meta.prepare(&mut self.sink) {
            return;
        }
        let ts_recv = now_ns();
        let mut chunks = ops.chunks(MAX_BOOK_OPS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            let slot = BusSlot::book_delta_scaled(
                meta.source,
                local_id,
                ts_venue,
                ts_recv,
                last_flag(chunks.peek().is_none()),
                meta.px_decimals,
                meta.qty_decimals,
                rpt_seq,
                chunk,
            );
            meta.push(&mut self.sink, slot);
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
        if meta.connected {
            meta.refresh();
        }
        if !meta.prepare(&mut self.sink) {
            return;
        }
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
        meta.push(&mut self.sink, slot);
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
        let mut publisher = CryptoShmPublisher::from_shm(ring, SOURCE);
        set_max_backlog(&mut publisher, 0);
        (publisher, hub)
    }

    fn set_max_backlog(publisher: &mut CryptoShmPublisher, max: usize) {
        if let Sink::Shm(hub) = &mut publisher.sink {
            hub.max_backlog = max;
        }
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

    /// The values of all records with values.
    fn status_sent(publisher: &mut CryptoShmPublisher) -> Vec<i64> {
        let slots = publisher.take_mem_slots();
        let updates = slots.iter().filter_map(BusSlot::as_kv_update);
        updates.map(|kv| kv.values[0]).collect()
    }

    #[test]
    fn a_retired_instrument_can_come_back() {
        use crate::TradingStatus::{Closed, Trading};
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        publisher.connected();
        let first = register(&mut publisher, "OKX.SPOT.A");
        let is_stale = |slots: &[BusSlot]| slots.last().unwrap().hdr.flags & flags::STALE != 0;
        // It is stale until its book is there, also if that is empty.
        assert!(is_stale(&publisher.take_mem_slots()));
        publisher.emit_kv_diffed(first, 0, &[Trading.pair()]);
        assert!(is_stale(&publisher.take_mem_slots()));
        publisher.emit_book_ops(first, 0, 1, &[]);
        publisher.take_mem_slots();

        publisher.retire(first);
        assert_eq!(status_sent(&mut publisher), [Closed.code()]);
        publisher.emit_kv_diffed(first, 0, &[Trading.pair()]);
        publisher.connection_lost(true);
        publisher.connected();
        let about_it = publisher.take_mem_slots();
        assert!(about_it.iter().all(|slot| slot.hdr.inst != first));

        let second = register(&mut publisher, "OKX.SPOT.A");
        assert_ne!(first, second);
        let slots = publisher.take_mem_slots();
        assert_eq!(slots[0].kind(), RecordKind::PathReg);
        assert!(is_stale(&slots));
    }

    #[test]
    fn an_old_answer_counts_only_after_an_outage() {
        use crate::ListedStatus;
        use crate::TradingStatus::{Halted, Trading};
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        let id = register(&mut publisher, "OKX.SPOT.A");
        publisher.connected();
        let unchanged = vec![ListedStatus {
            local_id: id,
            status: Trading,
            is_new: false,
        }];
        // The websocket said that it is halted, and the list does not know it yet.
        publisher.emit_kv_diffed(id, 0, &[Halted.pair()]);
        publisher.take_mem_slots();
        publisher.emit_statuses(&unchanged);
        assert!(publisher.take_mem_slots().is_empty());

        // Trading goes on during an outage. Only answers after it are sure to show that.
        publisher.connection_lost(true);
        publisher.emit_statuses(&unchanged);
        assert_eq!(status_sent(&mut publisher), [Trading.code()]);
        publisher.emit_kv_diffed(id, 0, &[Halted.pair()]);
        publisher.connected();
        publisher.take_mem_slots();
        publisher.emit_statuses(&unchanged);
        assert_eq!(status_sent(&mut publisher), [Trading.code()]);
        publisher.emit_kv_diffed(id, 0, &[Halted.pair()]);
        publisher.take_mem_slots();
        publisher.emit_statuses(&unchanged);
        assert!(publisher.take_mem_slots().is_empty());
    }

    #[test]
    fn a_listed_status_does_not_end_an_outage() {
        use crate::ListedStatus;
        use crate::TradingStatus::{Closed, Trading};
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        let id = register(&mut publisher, "OKX.SPOT.A");
        publisher.connection_lost(false);
        publisher.connected();
        publisher.take_mem_slots();
        let new = |(local_id, status)| ListedStatus {
            local_id,
            status,
            is_new: true,
        };
        let answer = [(id, Trading), (id, Trading), (id, Closed), (99, Closed)];
        publisher.emit_statuses(&answer.map(new).to_vec());
        let slots = publisher.take_mem_slots();
        let is_stale = |slot: &BusSlot| slot.hdr.flags & flags::STALE != 0;
        assert_eq!(slots.iter().map(is_stale).collect::<Vec<_>>(), [true; 2]);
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

    /// What `hw-core` makes of the records: the status after each of them.
    fn statuses(publisher: &mut CryptoShmPublisher) -> Vec<(RecordKind, SourceStatus)> {
        let slots = publisher.take_mem_slots();
        let status = |slot: &BusSlot| match slot.as_status() {
            Some(payload) => SourceStatus::from_u8(payload.status),
            None if slot.hdr.flags & flags::STALE != 0 => SourceStatus::Stale,
            None => SourceStatus::Online,
        };
        slots.iter().map(|s| (s.kind(), status(s))).collect()
    }

    const LEVEL: [BookLevelOp; 1] = [BookLevelOp {
        price: 1,
        qty: 1,
        num_orders: 0,
        side: 0,
        action: 0,
        level: 0,
        _pad: 0,
    }];

    /// A fault in an earlier version: only the source was marked, which changed no instrument.
    #[test]
    fn an_outage_makes_instruments_stale_until_their_book_comes() {
        use RecordKind::{BookDelta, KvUpdate, Status, Trade};
        use SourceStatus::{Online, Stale};
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        let a = register(&mut publisher, "OKX.SPOT.A");
        let b = register(&mut publisher, "OKX.SPOT.B");
        statuses(&mut publisher);

        publisher.connection_lost(true);
        let marks: Vec<_> = publisher
            .take_mem_slots()
            .iter()
            .map(|slot| (slot.hdr.inst, slot.as_status().unwrap().scope))
            .collect();
        assert_eq!(marks, [(0, 0), (a, 1), (b, 1)]);

        // Still without a connection, for example from another one.
        publisher.emit_book_ops(a, 1, 1, &LEVEL);
        assert_eq!(statuses(&mut publisher), [(BookDelta, Stale)]);
        publisher.connected();
        publisher.emit_trade(a, 1, 1, 1, 1, 1);
        publisher.emit_kv_diffed(a, 1, &[(0, 5)]);
        assert_eq!(
            statuses(&mut publisher),
            [(Trade, Stale), (KvUpdate, Stale)]
        );
        publisher.emit_book_ops(a, 1, 1, &LEVEL);
        publisher.emit_trade(a, 1, 1, 1, 1, 1);
        assert_eq!(
            statuses(&mut publisher),
            [(BookDelta, Online), (Trade, Online)]
        );
        // An empty book is one too, and only a mark can say so.
        publisher.emit_book_ops(b, 1, 1, &[]);
        assert_eq!(statuses(&mut publisher), [(Status, Online)]);
    }

    #[test]
    fn without_the_loss_of_books_any_data_ends_the_outage() {
        use RecordKind::Status;
        use SourceStatus::{Online, Stale};
        let mut publisher = CryptoShmPublisher::in_memory(SOURCE);
        let a = register(&mut publisher, "OKX.SPOT.A");
        publisher.emit_kv_diffed(a, 1, &[(0, 5)]);
        statuses(&mut publisher);
        publisher.connection_lost(false);
        assert_eq!(statuses(&mut publisher), [(Status, Stale), (Status, Stale)]);
        publisher.connected();
        // The same value again.
        publisher.emit_kv_diffed(a, 1, &[(0, 5)]);
        publisher.emit_kv_diffed(a, 1, &[(0, 5)]);
        assert_eq!(statuses(&mut publisher), [(Status, Online)]);
    }

    #[test]
    fn a_new_adapter_is_stale_until_it_is_connected() {
        let (mut publisher, mut hub) = small_ring("start");
        let a = register(&mut publisher, "OKX.SPOT.A");
        publisher.connected();
        publisher.emit_book_ops(a, 1, 1, &LEVEL);
        let stale = std::iter::from_fn(|| hub.pop()).map(|s| s.hdr.flags & flags::STALE != 0);
        assert_eq!(stale.collect::<Vec<_>>(), [false, true, false]);
    }

    #[test]
    fn a_mark_that_did_not_fit_comes_with_a_heartbeat() {
        let (mut publisher, mut hub) = small_ring("marks");
        publisher.offline();
        for name in ["A", "B", "C", "D"] {
            register(&mut publisher, &format!("OKX.SPOT.{name}"));
            drain(&mut hub);
        }
        publisher.connection_lost(true);
        let marked = |sent: Vec<Sent>| sent.iter().map(|s| s.1).collect::<Vec<_>>();
        assert_eq!(marked(drain(&mut hub)), [0, 1, 2, 3]);
        publisher.heartbeat();
        publisher.heartbeat();
        assert_eq!(marked(drain(&mut hub)), [4]);
    }

    /// Ids of the trades in the ring, in order.
    fn ids(hub: &mut ShmSpscConsumer) -> Vec<u64> {
        std::iter::from_fn(|| hub.pop())
            .filter_map(|slot| Some(slot.as_trade()?.trade_id))
            .collect()
    }

    #[test]
    fn records_wait_in_order_while_the_ring_is_full() {
        let (mut publisher, mut hub) = small_ring("backlog");
        set_max_backlog(&mut publisher, 100);
        let a = register(&mut publisher, "OKX.SPOT.A");
        for id in 1..=12 {
            publisher.emit_trade(a, 1, 1, 1, id, 1);
        }
        assert_eq!(ids(&mut hub), [1, 2]);
        // A new record goes behind the waiting ones, and a heartbeat sends the rest.
        publisher.emit_trade(a, 1, 1, 1, 13, 1);
        assert_eq!(ids(&mut hub), [3, 4, 5, 6]);
        publisher.heartbeat();
        assert_eq!(ids(&mut hub), [7, 8, 9, 10]);
        publisher.flush(Duration::ZERO);
        assert_eq!(ids(&mut hub), [11, 12, 13]);
        assert!(!publisher.must_start_over());
    }

    #[test]
    fn after_a_loss_it_starts_over_once_the_hub_reads_again() {
        let (mut publisher, mut hub) = small_ring("overflow");
        set_max_backlog(&mut publisher, 2);
        let a = register(&mut publisher, "OKX.SPOT.A");
        for id in 1..=4 {
            publisher.emit_trade(a, 1, 1, 1, id, 1);
        }
        assert!(!publisher.must_start_over());
        publisher.emit_book_ops(a, 1, 1, &LEVEL);
        // The hub still hangs: starting over would lose the same again.
        publisher.heartbeat();
        assert!(!publisher.must_start_over());
        assert_eq!(ids(&mut hub), [1, 2]);
        publisher.heartbeat();
        assert_eq!(ids(&mut hub), [3, 4]);
        // Its ring file is gone, which does not count as a new ring.
        assert!(publisher.must_start_over());
    }
}
