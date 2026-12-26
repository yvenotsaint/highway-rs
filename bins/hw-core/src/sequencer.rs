//! The hot loop: the only writer of the last-value store and the broadcast ring.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hw_lvc::{InstrumentRegistry, Lvc};
use hw_ring::{BroadcastRing, ShmSpscConsumer};
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::{flags, BusSlot, InstrumentClass, InstrumentId, RecordKind, SourceId, SourceStatus};
use log::{info, warn};

const SEQUENCER_BATCH_LIMIT: usize = 256;
const ADAPTER_HEARTBEAT_TIMEOUT_NS: u64 = 3_000_000_000;
const HEARTBEAT_CHECK_INTERVAL: Duration = Duration::from_millis(500);

/// Adapter-local ids must be below this. The id table grows to the largest id, so one absurd
/// id would otherwise take all memory.
const LOCAL_ID_LIMIT: usize = 1 << 24;

/// In the id table: the adapter has not registered this id, so it counts as a global id.
const UNREGISTERED: InstrumentId = 0;

/// In the id table: the registry refused this id's path. Its records are dropped, because the
/// global instrument with the same number is a different one.
const REFUSED: InstrumentId = InstrumentId::MAX;

/// In the mask of changed keys: the instrument went stale, or is no longer.
const STATUS_CHANGED: u128 = 1 << KEY_SRC_STATUS;

pub(crate) fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Position of an adapter-local id in the id table.
#[inline]
fn table_index(local_id: InstrumentId) -> usize {
    usize::try_from(local_id).unwrap_or(usize::MAX)
}

/// One adapter process and its ring.
pub(crate) struct AdapterLink {
    name: String,
    source_id: u16,
    ring: ShmSpscConsumer,
    marked_stale: bool,
    /// O(1) map from adapter-local `inst` ID -> canonical global `InstrumentId`.
    local_to_global: Vec<InstrumentId>,
}

impl AdapterLink {
    pub(crate) fn new(name: String, source_id: u16, ring: ShmSpscConsumer) -> Self {
        Self {
            name,
            source_id,
            ring,
            marked_stale: false,
            local_to_global: Vec::with_capacity(4096),
        }
    }

    /// The global id for the `inst` field of a record. `None` if the record must be dropped.
    #[inline]
    fn global_id(&self, inst: InstrumentId) -> Option<InstrumentId> {
        let index = table_index(inst);
        match self.local_to_global.get(index).copied() {
            None if index >= LOCAL_ID_LIMIT => None,
            None | Some(UNREGISTERED) => Some(inst),
            Some(REFUSED) => None,
            mapped => mapped,
        }
    }

    /// Remember `global_id` for `local_id`. Id 0 means that the adapter has no id of its own.
    fn map_id(&mut self, local_id: InstrumentId, global_id: InstrumentId) {
        let index = table_index(local_id);
        if local_id == 0 || index >= LOCAL_ID_LIMIT {
            return;
        }
        if self.local_to_global.len() <= index {
            self.local_to_global
                .resize(index.saturating_add(1), UNREGISTERED);
        }
        if let Some(entry) = self.local_to_global.get_mut(index) {
            *entry = global_id;
        }
    }

    /// The global ids of the instruments that this adapter has registered.
    fn instruments(&self) -> impl Iterator<Item = InstrumentId> + '_ {
        let is_known = |id: &InstrumentId| *id != UNREGISTERED && *id != REFUSED;
        self.local_to_global.iter().copied().filter(is_known)
    }

    /// Whether the adapter has just stopped sending heartbeats.
    fn has_gone_silent(&self, now: u64) -> bool {
        let heartbeat = self.ring.last_heartbeat_ns();
        heartbeat > 0
            && !self.marked_stale
            && now.saturating_sub(heartbeat) > ADAPTER_HEARTBEAT_TIMEOUT_NS
    }
}

/// What to do while no adapter has records.
struct Idle {
    busy_spin: bool,
    rounds: u32,
}

impl Idle {
    #[inline]
    fn wait(&mut self) {
        self.rounds = self.rounds.saturating_add(1);
        if self.busy_spin || self.rounds < 100 {
            std::hint::spin_loop();
        } else if self.rounds < 200 {
            thread::yield_now();
        } else {
            thread::sleep(Duration::from_micros(200));
        }
    }
}

pub(crate) struct Sequencer {
    pub(crate) registry: Arc<InstrumentRegistry>,
    pub(crate) lvc: Arc<Lvc>,
    pub(crate) bcast: Arc<BroadcastRing>,
    pub(crate) busy_spin: bool,
}

impl Sequencer {
    /// Move records from the adapters to the clients until `shutdown` is set.
    pub(crate) fn run(&self, adapters: &mut [AdapterLink], shutdown: &AtomicBool) {
        let mut idle = Idle {
            busy_spin: self.busy_spin,
            rounds: 0,
        };
        let mut last_check = Instant::now();
        // ORDERING: a plain stop flag; no other data is published through it.
        while !shutdown.load(Ordering::Relaxed) {
            let mut idle_round = true;
            for link in &mut *adapters {
                if self.drain(link) {
                    idle_round = false;
                }
            }
            if last_check.elapsed() >= HEARTBEAT_CHECK_INTERVAL {
                self.check_heartbeats(adapters, now_ns());
                last_check = Instant::now();
            }
            if idle_round {
                idle.wait();
            } else {
                idle.rounds = 0;
            }
        }
    }

    /// Process one batch from an adapter. Returns whether there was anything.
    #[inline]
    fn drain(&self, link: &mut AdapterLink) -> bool {
        let mut any = false;
        for _ in 0..SEQUENCER_BATCH_LIMIT {
            let Some(slot) = link.ring.pop() else {
                break;
            };
            any = true;
            link.marked_stale = false;
            if slot.kind() == RecordKind::PathReg {
                self.register(link, slot);
            } else {
                self.apply(link, slot);
            }
        }
        any
    }

    fn register(&self, link: &mut AdapterLink, mut slot: BusSlot) {
        let local_id = slot.hdr.inst;
        let global_id = slot.as_path_reg().and_then(|reg| {
            self.registry.get_or_register(
                reg.path_str()?,
                SourceId::from_u16(slot.hdr.source),
                InstrumentClass::from_u8(reg.class),
            )
        });
        let problem = if table_index(local_id) >= LOCAL_ID_LIMIT {
            Some("the id is too large")
        } else if global_id.is_none() {
            Some("its path is invalid or the registry is full")
        } else {
            None
        };
        if let Some(problem) = problem {
            warn!(
                "adapter={} ignoring instrument id {local_id}: {problem}",
                link.name
            );
        }
        link.map_id(local_id, global_id.unwrap_or(REFUSED));
        slot.hdr.inst = global_id.unwrap_or(local_id);
        self.bcast.publish(slot);
    }

    #[inline]
    fn apply(&self, link: &AdapterLink, mut slot: BusSlot) {
        let Some(inst) = link.global_id(slot.hdr.inst) else {
            return;
        };
        slot.hdr.inst = inst;
        // Assign global seq via broadcast ring after applying to LVC.
        slot.hdr.seq = self.next_seq();
        let changed = self.lvc.apply(&slot);
        self.bcast.publish(slot);
        if changed & STATUS_CHANGED != 0 && slot.kind() != RecordKind::Status {
            self.announce_status(link, &slot);
        }
    }

    /// The data in `slot` has made its instrument stale, or has ended that. The record does not
    /// say so to the clients, so they get a record of its own.
    #[cold]
    fn announce_status(&self, link: &AdapterLink, slot: &BusSlot) {
        let status = if slot.hdr.flags & flags::STALE == 0 {
            SourceStatus::Online
        } else {
            SourceStatus::Stale
        };
        let source = SourceId::from_u16(slot.hdr.source);
        let epoch = link.ring.epoch();
        let mut mark = BusSlot::status(source, slot.hdr.inst, status, 1, epoch, slot.hdr.ts_recv);
        mark.hdr.source = slot.hdr.source;
        self.bcast.publish(mark);
    }

    #[inline]
    fn next_seq(&self) -> u64 {
        self.bcast.latest_seq().wrapping_add(1)
    }

    /// Mark the instruments of every adapter that has gone silent as stale.
    fn check_heartbeats(&self, adapters: &mut [AdapterLink], now: u64) {
        for link in adapters {
            if link.has_gone_silent(now) {
                link.marked_stale = true;
                self.mark_stale(link, now);
            }
        }
    }

    fn mark_stale(&self, link: &AdapterLink, now: u64) {
        warn!(
            "adapter={} heartbeat timeout; marking source STALE",
            link.name
        );
        let (seq, stale) = (self.next_seq(), SourceStatus::Stale);
        let mut affected = self
            .lvc
            .mark_source_status_raw(link.source_id, seq, now, stale);
        // An adapter can also send records with other source ids than that of its ring.
        for inst in link.instruments() {
            let record = self.lvc.read(inst);
            if record.is_some_and(|r| r.populated_mask() != 0 && r.status != stale.as_u8()) {
                self.lvc.set_instrument_status(inst, seq, now, stale);
                affected.push(inst);
            }
        }
        let mut status = BusSlot::status(
            SourceId::from_u16(link.source_id),
            0,
            SourceStatus::Stale,
            0,
            link.ring.epoch(),
            now,
        );
        status.hdr.source = link.source_id;
        self.bcast.publish(status);
        info!(
            "adapter={} marked {} source instruments STALE",
            link.name,
            affected.len()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_ring::{BroadcastReader, ReadOutcome, ShmSpscProducer};
    use hw_types::keys::KEY_BID;

    const SOURCE: SourceId = SourceId::AstsEq;

    struct Hub {
        sequencer: Sequencer,
        output: BroadcastReader,
        dir: std::path::PathBuf,
    }

    impl Hub {
        /// Room for `instruments` instruments.
        fn new(name: &str, instruments: usize) -> Self {
            let dir = std::env::temp_dir().join(format!("hw-seq-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            // Id 0 is never used.
            let capacity = instruments + 1;
            let bcast = BroadcastRing::new(1024);
            Self {
                output: bcast.reader(),
                sequencer: Sequencer {
                    registry: InstrumentRegistry::new(capacity),
                    lvc: Lvc::new(capacity),
                    bcast,
                    busy_spin: false,
                },
                dir,
            }
        }

        fn adapter(&self, name: &str) -> (AdapterLink, ShmSpscProducer) {
            let path = self.dir.join(name);
            let ring = ShmSpscConsumer::create(&path, 1024, SOURCE.as_u16()).unwrap();
            let link = AdapterLink::new(name.into(), SOURCE.as_u16(), ring);
            (link, ShmSpscProducer::open(&path).unwrap())
        }

        fn bid(&self, path: &str) -> Option<i64> {
            let inst = self.sequencer.registry.resolve(path)?;
            self.sequencer.lvc.read(inst)?.get_slot(KEY_BID)
        }

        /// Kinds and instruments of the records sent on since the last call.
        fn sent(&mut self) -> Vec<(RecordKind, InstrumentId)> {
            std::iter::from_fn(|| match self.output.try_read() {
                ReadOutcome::Record(slot) => Some((slot.kind(), slot.hdr.inst)),
                _ => None,
            })
            .collect()
        }
    }

    impl Drop for Hub {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.dir));
        }
    }

    fn register(id: InstrumentId, path: &str) -> BusSlot {
        BusSlot::path_reg(SOURCE, id, path, InstrumentClass::Equity, 1).unwrap()
    }

    fn quote(id: InstrumentId, bid: i64) -> BusSlot {
        BusSlot::kv_update(
            SOURCE,
            id,
            InstrumentClass::Equity,
            1,
            1,
            0,
            &[(KEY_BID, bid)],
        )
    }

    #[test]
    fn each_adapter_has_its_own_ids() {
        let mut hub = Hub::new("ids", 8);
        let (mut a, mut a_ring) = hub.adapter("a");
        let (mut b, mut b_ring) = hub.adapter("b");
        for slot in [register(1, "TEST.MAIN.A"), quote(1, 10)] {
            assert!(a_ring.push(slot));
        }
        for slot in [
            register(1, "TEST.MAIN.B"),
            register(7, "TEST.MAIN.A"),
            quote(1, 20),
            quote(7, 11),
        ] {
            assert!(b_ring.push(slot));
        }
        assert!(hub.sequencer.drain(&mut a));
        assert!(hub.sequencer.drain(&mut b));
        assert!(!hub.sequencer.drain(&mut b));
        assert_eq!(
            (hub.bid("TEST.MAIN.A"), hub.bid("TEST.MAIN.B")),
            (Some(11), Some(20))
        );
        let (reg, kv) = (RecordKind::PathReg, RecordKind::KvUpdate);
        assert_eq!(
            hub.sent(),
            [(reg, 1), (kv, 1), (reg, 2), (reg, 1), (kv, 2), (kv, 1)]
        );
    }

    #[test]
    fn a_refused_instrument_does_not_overwrite_another() {
        let mut hub = Hub::new("refused", 2);
        let (mut a, mut a_ring) = hub.adapter("a");
        let (mut b, mut b_ring) = hub.adapter("b");
        for slot in [
            register(1, "TEST.MAIN.A"),
            register(2, "TEST.MAIN.B"),
            quote(1, 10),
            quote(2, 20),
        ] {
            assert!(a_ring.push(slot));
        }
        // Id 1: the registry is full. Id 2: not a path.
        for slot in [
            register(1, "TEST.MAIN.C"),
            register(2, "nonsense"),
            quote(1, 98),
            quote(2, 99),
        ] {
            assert!(b_ring.push(slot));
        }
        hub.sequencer.drain(&mut a);
        hub.sent();
        hub.sequencer.drain(&mut b);
        assert_eq!(
            (hub.bid("TEST.MAIN.A"), hub.bid("TEST.MAIN.B")),
            (Some(10), Some(20))
        );
        assert!(hub
            .sent()
            .iter()
            .all(|(kind, _)| *kind == RecordKind::PathReg));

        // The id works once it is registered under a known path.
        assert!(b_ring.push(register(1, "TEST.MAIN.B")));
        assert!(b_ring.push(quote(1, 21)));
        hub.sequencer.drain(&mut b);
        assert_eq!(hub.bid("TEST.MAIN.B"), Some(21));
    }

    #[test]
    fn a_huge_id_does_not_grow_the_table() {
        let hub = Hub::new("huge", 8);
        let (mut link, mut ring) = hub.adapter("a");
        let limit = InstrumentId::try_from(LOCAL_ID_LIMIT).unwrap();
        for id in [limit, InstrumentId::MAX] {
            assert!(ring.push(register(id, "TEST.MAIN.A")));
            assert!(ring.push(quote(id, 10)));
        }
        hub.sequencer.drain(&mut link);
        assert!(link.local_to_global.is_empty());
        assert_eq!(hub.bid("TEST.MAIN.A"), None);
        assert!(ring.push(register(limit - 1, "TEST.MAIN.A")));
        assert!(ring.push(quote(limit - 1, 10)));
        hub.sequencer.drain(&mut link);
        assert_eq!(hub.bid("TEST.MAIN.A"), Some(10));
    }

    #[test]
    fn a_silent_adapter_is_marked_stale_once() {
        let mut hub = Hub::new("silent", 8);
        let (link, mut ring) = hub.adapter("a");
        let mut links = [link];
        let start = 1_000;
        assert!(!links[0].has_gone_silent(u64::MAX), "never attached");
        ring.register_adapter(start);
        for slot in [register(1, "TEST.MAIN.A"), quote(1, 10)] {
            assert!(ring.push(slot));
        }
        hub.sequencer.drain(&mut links[0]);
        hub.sent();

        let timeout = start + ADAPTER_HEARTBEAT_TIMEOUT_NS;
        for (now, records) in [(timeout, 0), (timeout + 1, 1), (timeout + 2, 0)] {
            hub.sequencer.check_heartbeats(&mut links, now);
            assert_eq!(hub.sent().len(), records, "at {now}");
        }
        assert_eq!(
            hub.sequencer.lvc.read(1).unwrap().status,
            SourceStatus::Stale.as_u8()
        );

        // New data ends the silence.
        assert!(ring.push(quote(1, 11)));
        hub.sequencer.drain(&mut links[0]);
        assert!(!links[0].marked_stale);
    }

    /// A fault in an earlier version: clients never heard that an instrument was live again.
    #[test]
    fn clients_hear_of_every_change_of_the_status() {
        let mut hub = Hub::new("status", 8);
        let (mut link, mut ring) = hub.adapter("a");
        let stale = |bid| {
            let mut slot = quote(1, bid);
            slot.hdr.flags |= flags::STALE;
            slot
        };
        let slots = [
            register(1, "TEST.MAIN.A"),
            quote(1, 10),
            stale(11),
            stale(12),
            quote(1, 13),
            quote(1, 14),
        ];
        for slot in slots {
            assert!(ring.push(slot));
        }
        hub.sequencer.drain(&mut link);
        let (reg, kv, status) = (
            RecordKind::PathReg,
            RecordKind::KvUpdate,
            RecordKind::Status,
        );
        let kinds: Vec<_> = hub.sent().into_iter().map(|(kind, _)| kind).collect();
        assert_eq!(kinds, [reg, kv, kv, status, kv, kv, status, kv]);
        let record = hub.sequencer.lvc.read(1).unwrap();
        assert_eq!(record.status, SourceStatus::Online.as_u8());
    }

    /// A fault in an earlier version: only instruments with the source id of the ring were
    /// marked. Deribit spot has another one than Deribit futures, on the same ring.
    #[test]
    fn a_silent_adapter_makes_all_its_instruments_stale() {
        let hub = Hub::new("sources", 8);
        let (mut link, mut ring) = hub.adapter("a");
        ring.register_adapter(1_000);
        let mut other = quote(2, 20);
        other.hdr.source = SourceId::DeribitSpot.as_u16();
        for slot in [
            register(1, "TEST.MAIN.A"),
            register(2, "TEST.MAIN.B"),
            quote(1, 10),
            other,
        ] {
            assert!(ring.push(slot));
        }
        hub.sequencer.drain(&mut link);
        hub.sequencer.check_heartbeats(&mut [link], u64::MAX);
        for inst in [1, 2] {
            let record = hub.sequencer.lvc.read(inst).unwrap();
            assert_eq!(record.status, SourceStatus::Stale.as_u8(), "{inst}");
        }
    }
}
