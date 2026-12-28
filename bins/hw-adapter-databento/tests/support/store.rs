//! What `hw-core` makes of the records of the adapter, with its real store.

use std::collections::BTreeMap;
use std::sync::Arc;

use hw_lvc::{InstrumentRegistry, Lvc};
use hw_types::{flags, BusSlot, InstrumentClass, KeyId, SourceId, SourceStatus};

/// Path, price, size, side of the aggressor, time.
pub(crate) type Trade = (String, i64, i64, u8, u64);

pub(crate) struct Store {
    ids: BTreeMap<u32, u32>,
    pub(crate) registry: Arc<InstrumentRegistry>,
    pub(crate) lvc: Arc<Lvc>,
    pub(crate) trades: Vec<Trade>,
    /// Records that were marked stale.
    pub(crate) stale_records: usize,
}

impl Default for Store {
    fn default() -> Self {
        Self {
            ids: BTreeMap::new(),
            registry: InstrumentRegistry::new(1000),
            lvc: Lvc::new(1000),
            trades: Vec::new(),
            stale_records: 0,
        }
    }
}

impl Store {
    pub(crate) fn apply(&mut self, mut slot: BusSlot) {
        if let Some(registration) = slot.as_path_reg() {
            let path = registration.path_str().unwrap();
            let class = InstrumentClass::from_u8(registration.class);
            let source = SourceId::from_u16(slot.hdr.source);
            let id = self.registry.get_or_register(path, source, class);
            self.ids.insert(slot.hdr.inst, id.expect(path));
            return;
        }
        if slot.as_status().is_some_and(|status| status.scope == 0) {
            return;
        }
        slot.hdr.inst = self.ids[&slot.hdr.inst];
        self.stale_records += usize::from(slot.hdr.flags & flags::STALE != 0);
        if let Some(trade) = slot.as_trade() {
            let path = self
                .registry
                .meta_for(slot.hdr.inst)
                .unwrap()
                .path
                .to_string();
            let side = trade.aggressor_side;
            let ts = slot.hdr.ts_venue;
            self.trades.push((path, trade.price, trade.qty, side, ts));
        }
        self.lvc.apply(&slot);
    }

    pub(crate) fn has(&self, path: &str) -> bool {
        self.registry.resolve(path).is_some()
    }

    pub(crate) fn value(&self, path: &str, key: KeyId) -> Option<i64> {
        self.lvc.read(self.registry.resolve(path)?)?.get_slot(key)
    }

    pub(crate) fn is_online(&self, path: &str) -> bool {
        self.status(path) == Some(SourceStatus::Online)
    }

    /// `None` if nothing is known about `path`.
    pub(crate) fn status(&self, path: &str) -> Option<SourceStatus> {
        let record = self.lvc.read(self.registry.resolve(path)?)?;
        Some(SourceStatus::from_u8(record.status))
    }

    /// Prices and sizes of the bids and asks.
    pub(crate) fn book(&self, path: &str) -> [Vec<(i64, i64)>; 2] {
        let id = self.registry.resolve(path).expect(path);
        let Some(book) = self.lvc.read_book(id) else {
            return [Vec::new(), Vec::new()];
        };
        [book.bid_slice(), book.ask_slice()]
            .map(|side| side.iter().map(|level| (level.price, level.qty)).collect())
    }
}
