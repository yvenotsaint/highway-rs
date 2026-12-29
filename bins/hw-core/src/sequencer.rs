//! The hot loop: the only writer of the last-value store and the broadcast ring.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hw_lvc::{InstrumentRegistry, Lvc};
use hw_ring::{BroadcastRing, ShmSpscConsumer};
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::{
    flags, BusSlot, InstrumentClass, InstrumentId, RecordKind, SourceId, SourceStatus,
    MAX_KV_PAIRS_PER_SLOT,
};
use log::{info, warn};

use super::holdings::{cleared_values, Holdings};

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
    holdings: Holdings,
    /// Another ring has the same source id, so nobody can tell whose holdings are whose.
    shares_source: bool,
}

impl AdapterLink {
    pub(crate) fn new(name: String, source_id: u16, ring: ShmSpscConsumer) -> Self {
        Self {
            name,
            source_id,
            ring,
            marked_stale: false,
            local_to_global: Vec::with_capacity(4096),
            holdings: Holdings::default(),
            shares_source: false,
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

/// Note which adapters have the source id of another one.
fn find_shared_sources(adapters: &mut [AdapterLink]) {
    let ids: Vec<u16> = adapters.iter().map(|link| link.source_id).collect();
    for link in adapters {
        let same = ids.iter().filter(|id| **id == link.source_id);
        link.shares_source = same.count() > 1;
    }
}

/// One text for each source id that several adapters have.
fn shared_source_warnings(adapters: &[AdapterLink]) -> Vec<String> {
    let mut by_id: BTreeMap<u16, Vec<&str>> = BTreeMap::new();
    for link in adapters {
        by_id.entry(link.source_id).or_default().push(&link.name);
    }
    let shared = by_id.into_iter().filter(|(_, names)| names.len() > 1);
    shared
        .map(|(id, names)| {
            format!(
                "the adapters {} have the same source_id {id}: when one stops, the instruments of \
                 all of them become STALE. Give each adapter for account data its own",
                names.join(", ")
            )
        })
        .collect()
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
        find_shared_sources(adapters);
        for warning in shared_source_warnings(adapters) {
            warn!("{warning}");
        }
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
            match slot.kind() {
                RecordKind::PathReg => self.register(link, slot),
                RecordKind::NameInfo => self.name(link, slot),
                RecordKind::Status => self.on_status(link, slot),
                RecordKind::Empty
                | RecordKind::KvUpdate
                | RecordKind::Trade
                | RecordKind::BookDelta => self.apply(link, slot),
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
        let registration = slot.as_path_reg();
        let path = registration.as_ref().and_then(|reg| reg.path_str());
        if let Some((id, path)) = global_id.zip(path) {
            link.holdings.registered(id, path);
        }
        slot.hdr.inst = global_id.unwrap_or(local_id);
        self.bcast.publish(slot);
    }

    /// What the exchange calls an instrument. Clients hear of it only if it is new.
    #[cold]
    fn name(&self, link: &AdapterLink, mut slot: BusSlot) {
        let Some((inst, names)) = link.global_id(slot.hdr.inst).zip(slot.as_names()) else {
            return;
        };
        if self.registry.set_names(inst, names) {
            slot.hdr.inst = inst;
            self.bcast.publish(slot);
        }
    }

    #[inline]
    fn apply(&self, link: &AdapterLink, mut slot: BusSlot) {
        let Some(inst) = link.global_id(slot.hdr.inst) else {
            return;
        };
        slot.hdr.inst = inst;
        self.store(link, slot);
    }

    /// Store and send on a record that has the global id of its instrument.
    // Always, because a call would copy the record once more.
    #[inline(always)]
    fn store(&self, link: &AdapterLink, mut slot: BusSlot) {
        // Assign global seq via broadcast ring after applying to LVC.
        slot.hdr.seq = self.next_seq();
        let changed = self.lvc.apply(&slot);
        self.bcast.publish(slot);
        if changed & STATUS_CHANGED != 0 && slot.kind() != RecordKind::Status {
            self.announce_status(link, &slot);
        }
    }

    /// A status can begin a new run of the adapter, or end a load.
    #[cold]
    fn on_status(&self, link: &mut AdapterLink, slot: BusSlot) {
        let of_source = slot.as_status().filter(|status| status.scope == 0);
        if let Some(status) = of_source.filter(|_| !link.shares_source) {
            if link.holdings.is_new_run(status.epoch) {
                self.begin_run(link, status.epoch, slot.hdr.ts_recv);
            }
            if status.status == SourceStatus::ResyncEnd.as_u8() && status.detail != 0 {
                self.close_gone(link, status.detail, slot.hdr.ts_recv);
            }
        }
        self.apply(link, slot);
    }

    /// The adapter has started again. What it sent before is not known to be true any more,
    /// however short the pause was.
    fn begin_run(&self, link: &mut AdapterLink, run: u64, now: u64) {
        let left_over: BTreeSet<InstrumentId> = self
            .registry
            .match_pattern("PRIV.*")
            .into_iter()
            .filter(|id| {
                let record = self.lvc.read(*id);
                record.is_some_and(|r| r.populated_mask() != 0 && r.source == link.source_id)
            })
            .collect();
        let (seq, stale) = (self.next_seq(), SourceStatus::Stale);
        for id in &left_over {
            self.lvc.set_instrument_status(*id, seq, now, stale);
        }
        if !left_over.is_empty() {
            info!(
                "adapter={} has started again; {} holdings are STALE until it has loaded",
                link.name,
                left_over.len()
            );
            self.publish_source_stale(link, now);
        }
        link.holdings.begin_run(run, left_over);
    }

    /// A load without gaps has ended. What it did not mention is closed.
    fn close_gone(&self, link: &mut AdapterLink, complete: u64, now: u64) {
        let mut closed: usize = 0;
        for id in link.holdings.take_gone(complete, &self.registry) {
            // One that is not stale has got a value in this run.
            let record = self.lvc.read(id);
            let Some(record) = record.filter(|r| r.source_status() == SourceStatus::Stale) else {
                continue;
            };
            let class = InstrumentClass::from_u8(record.class);
            let values = cleared_values(&record);
            let mut chunks = values.chunks(MAX_KV_PAIRS_PER_SLOT).peekable();
            while let Some(chunk) = chunks.next() {
                let last = if chunks.peek().is_none() {
                    flags::LAST_IN_TXN
                } else {
                    0
                };
                let flags = flags::DELETED | last;
                let source = SourceId::Unknown;
                let mut slot = BusSlot::kv_update(source, id, class, now, now, flags, chunk);
                slot.hdr.source = link.source_id;
                self.store(link, slot);
            }
            closed = closed.saturating_add(1);
        }
        if closed > 0 {
            info!(
                "adapter={} no longer has {closed} holdings; they are closed",
                link.name
            );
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
            if record.is_some_and(|r| r.populated_mask() != 0 && r.source_status() != stale) {
                self.lvc.set_instrument_status(inst, seq, now, stale);
                affected.push(inst);
            }
        }
        self.publish_source_stale(link, now);
        info!(
            "adapter={} marked {} source instruments STALE",
            link.name,
            affected.len()
        );
    }

    /// Tell the clients to look up which instruments of the adapter are stale now.
    fn publish_source_stale(&self, link: &AdapterLink, now: u64) {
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
    }
}

#[cfg(test)]
mod account_tests;
#[cfg(test)]
mod restart_tests;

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
    fn names_go_to_the_instrument_of_the_path_and_are_sent_on_once() {
        let mut hub = Hub::new("names", 8);
        let (mut a, mut a_ring) = hub.adapter("a");
        let (mut b, mut b_ring) = hub.adapter("b");
        assert!(a_ring.push(register(1, "TEST.MAIN.A")));
        let code = |code: &str| hw_types::Names {
            code: code.into(),
            ..hw_types::Names::default()
        };
        let named = |text: &str| BusSlot::name_info(SOURCE, 1, &code(text), 1).unwrap();
        // The second path is refused, so its name must not go to another instrument.
        let slots = [register(1, "TEST.MAIN.B"), named("b."), named("b.")];
        for slot in slots
            .into_iter()
            .chain([register(1, "nonsense"), named("x")])
        {
            assert!(b_ring.push(slot));
        }
        hub.sequencer.drain(&mut a);
        hub.sequencer.drain(&mut b);
        let registry = &hub.sequencer.registry;
        assert_eq!(registry.names_for(1), None);
        assert_eq!(registry.names_for(2), Some(code("b.")));
        let sent = hub.sent();
        let names = sent
            .iter()
            .filter(|(kind, _)| *kind == RecordKind::NameInfo);
        assert_eq!(names.collect::<Vec<_>>(), [&(RecordKind::NameInfo, 2)]);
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
