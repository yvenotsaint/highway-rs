#![forbid(unsafe_code)]

//! From Databento's records to records for `hw-core`.

use std::time::{SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_DECIMALS, KEY_LAST, KEY_MINSTEP, KEY_OFFER, KEY_OFFERDEPTH,
    KEY_OPENPOSITION, KEY_QTY, KEY_SETTLEPRICE, KEY_TIME,
};
use hw_types::{
    flags, pow10, BusSlot, InstrumentClass, KeyId, SourceId, MAX_KV_PAIRS_PER_SLOT, MAX_SLOTS,
};
use serde::Deserialize;

/// Decimal places of the prices of Databento.
const DBN_DECIMALS: u8 = 9;

/// Databento record representation (`definition` / `mbp-1` / `trades` / `statistics`).
#[derive(Debug, Deserialize)]
#[serde(tag = "schema")]
pub(crate) enum DbnEvent {
    #[serde(rename = "definition")]
    Definition {
        instrument_id: u32,
        /// e.g. `"GLBX.MDP3"` or `"XNAS.ITCH"`
        dataset: String,
        raw_symbol: String,
        decimals: u8,
        #[serde(default)]
        min_price_increment_1e9: Option<i64>,
    },
    #[serde(rename = "mbp-1")]
    Mbp1 {
        instrument_id: u32,
        ts_event: u64,
        bid_px_1e9: i64,
        bid_sz: i64,
        ask_px_1e9: i64,
        ask_sz: i64,
    },
    #[serde(rename = "trades")]
    Trade {
        instrument_id: u32,
        ts_event: u64,
        price_1e9: i64,
        size: i64,
    },
    #[serde(rename = "statistics")]
    Stat {
        instrument_id: u32,
        ts_event: u64,
        #[serde(default)]
        settle_px_1e9: Option<i64>,
        #[serde(default)]
        open_interest: Option<i64>,
    },
}

/// A price of Databento with `decimals` places. The places after them are cut off.
fn scale_1e9(px_1e9: i64, decimals: u8) -> i64 {
    let divisor = pow10(DBN_DECIMALS.saturating_sub(decimals));
    px_1e9.checked_div(divisor).unwrap_or(px_1e9)
}

fn now_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| u64::try_from(now.as_nanos()).unwrap_or(u64::MAX))
}

struct Instrument {
    local_id: u32,
    source: SourceId,
    class: InstrumentClass,
    decimals: u8,
    /// The last value of each key.
    last: [Option<i64>; MAX_SLOTS],
}

pub(crate) struct DatabentoMapper {
    ring: ShmSpscProducer,
    by_dbn_id: HashMap<u32, Instrument, RandomState>,
    next_local_id: u32,
}

impl DatabentoMapper {
    pub(crate) fn new(ring: ShmSpscProducer) -> Self {
        ring.register_adapter(now_ns());
        Self {
            ring,
            by_dbn_id: HashMap::with_hasher(RandomState::new()),
            next_local_id: 1,
        }
    }

    pub(crate) fn heartbeat(&self) {
        self.ring.heartbeat(now_ns());
    }

    pub(crate) fn on_event(&mut self, event: DbnEvent) {
        match event {
            DbnEvent::Definition {
                instrument_id,
                dataset,
                raw_symbol,
                decimals,
                min_price_increment_1e9,
            } => {
                self.register(instrument_id, &dataset, &raw_symbol, decimals);
                let step = min_price_increment_1e9.map(|step| scale_1e9(step, decimals));
                let values = [(KEY_DECIMALS, Some(decimals.into())), (KEY_MINSTEP, step)];
                self.publish(instrument_id, 0, |_| values);
            }
            DbnEvent::Mbp1 {
                instrument_id,
                ts_event,
                bid_px_1e9,
                bid_sz,
                ask_px_1e9,
                ask_sz,
            } => self.publish(instrument_id, ts_event, |decimals| {
                [
                    (KEY_BID, Some(scale_1e9(bid_px_1e9, decimals))),
                    (KEY_BIDDEPTH, Some(bid_sz)),
                    (KEY_OFFER, Some(scale_1e9(ask_px_1e9, decimals))),
                    (KEY_OFFERDEPTH, Some(ask_sz)),
                ]
            }),
            DbnEvent::Trade {
                instrument_id,
                ts_event,
                price_1e9,
                size,
            } => self.publish(instrument_id, ts_event, |decimals| {
                [
                    (KEY_LAST, Some(scale_1e9(price_1e9, decimals))),
                    (KEY_QTY, Some(size)),
                    (KEY_TIME, Some(ts_event.cast_signed())),
                ]
            }),
            DbnEvent::Stat {
                instrument_id,
                ts_event,
                settle_px_1e9,
                open_interest,
            } => self.publish(instrument_id, ts_event, |decimals| {
                let settle = settle_px_1e9.map(|px| scale_1e9(px, decimals));
                [(KEY_SETTLEPRICE, settle), (KEY_OPENPOSITION, open_interest)]
            }),
        }
    }

    /// The first definition of an instrument gives it its path and decimal places.
    fn register(&mut self, dbn_id: u32, dataset: &str, raw_symbol: &str, decimals: u8) {
        if self.by_dbn_id.contains_key(&dbn_id) {
            return;
        }
        let symbol = raw_symbol.trim().to_ascii_uppercase();
        let (source, class, path) = if dataset.to_ascii_uppercase().starts_with("GLBX") {
            let path = format!("CME.FUT.{symbol}");
            (SourceId::DatabentoGlbx, InstrumentClass::Future, path)
        } else {
            let path = format!("US.EQ.{symbol}");
            (SourceId::DatabentoEq, InstrumentClass::Equity, path)
        };
        let local_id = self.next_local_id;
        self.next_local_id = local_id.saturating_add(1);
        if let Some(record) = BusSlot::path_reg(source, local_id, &path, class, now_ns()) {
            self.ring.push(record);
        }
        let instrument = Instrument {
            local_id,
            source,
            class,
            decimals,
            last: [None; MAX_SLOTS],
        };
        self.by_dbn_id.insert(dbn_id, instrument);
    }

    /// Send those of `values`, which gets the decimal places, that are there and have changed.
    fn publish<const N: usize>(
        &mut self,
        dbn_id: u32,
        ts_venue: u64,
        values: impl FnOnce(u8) -> [(KeyId, Option<i64>); N],
    ) {
        let Some(instrument) = self.by_dbn_id.get_mut(&dbn_id) else {
            return;
        };
        let mut changed = Vec::with_capacity(N);
        for (key, value) in values(instrument.decimals) {
            let last = instrument.last.get_mut(usize::from(key));
            if let (Some(value), Some(last)) = (value, last) {
                if last.replace(value) != Some(value) {
                    changed.push((key, value));
                }
            }
        }
        let ts_recv = now_ns();
        for chunk in changed.chunks(MAX_KV_PAIRS_PER_SLOT) {
            self.ring.push(BusSlot::kv_update(
                instrument.source,
                instrument.local_id,
                instrument.class,
                ts_venue,
                ts_recv,
                flags::LAST_IN_TXN,
                chunk,
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_ring::ShmSpscConsumer;
    use hw_types::RecordKind;

    #[test]
    fn databento_scales_1e9_prices_and_maps_cme_paths() {
        assert_eq!(scale_1e9(5_950_250_000_000, 2), 595_025);

        let shm = std::env::temp_dir().join(format!("hw-dbn-test-{}.ring", std::process::id()));
        let mut consumer =
            ShmSpscConsumer::create(&shm, 32, SourceId::DatabentoGlbx as u16).unwrap();
        let prod = ShmSpscProducer::open(&shm).unwrap();
        let mut mapper = DatabentoMapper::new(prod);

        let def: DbnEvent = serde_json::from_str(
            r#"{"schema":"definition","instrument_id":99,"dataset":"GLBX.MDP3","raw_symbol":"ESZ6","decimals":2,"min_price_increment_1e9":250000000}"#,
        )
        .unwrap();
        mapper.on_event(def);

        let mbp: DbnEvent = serde_json::from_str(
            r#"{"schema":"mbp-1","instrument_id":99,"ts_event":1790000000000000000,"bid_px_1e9":5950250000000,"bid_sz":14,"ask_px_1e9":5950500000000,"ask_sz":8}"#,
        )
        .unwrap();
        mapper.on_event(mbp);

        let reg = consumer.pop().unwrap();
        assert_eq!(reg.kind(), RecordKind::PathReg);
        assert_eq!(reg.as_path_reg().unwrap().path_str(), Some("CME.FUT.ESZ6"));
        let _def_kv = consumer.pop().unwrap();
        let mbp_kv = consumer.pop().unwrap().as_kv_update().unwrap();
        assert_eq!(mbp_kv.key_ids[0], KEY_BID);
        assert_eq!(mbp_kv.values[0], 595025);
        assert_eq!(mbp_kv.key_ids[2], KEY_OFFER);
        assert_eq!(mbp_kv.values[2], 595050);

        let _ = std::fs::remove_file(&shm);
    }

    fn event(json: &str) -> DbnEvent {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn sends_only_what_changed_and_only_for_known_instruments() {
        let path = std::env::temp_dir().join(format!("hw-dbn-diff-{}.ring", std::process::id()));
        let mut hub = ShmSpscConsumer::create(&path, 32, 1).unwrap();
        let mut mapper = DatabentoMapper::new(ShmSpscProducer::open(&path).unwrap());
        std::fs::remove_file(&path).unwrap();
        let definition = r#"{"schema":"definition","instrument_id":5,"dataset":"XNAS.ITCH","raw_symbol":" aapl ","decimals":2}"#;
        let trade = r#"{"schema":"trades","instrument_id":5,"ts_event":7,"price_1e9":-1500000000,"size":3}"#;
        mapper.on_event(event(trade));
        assert!(hub.pop().is_none());

        for _ in 0..2 {
            mapper.on_event(event(definition));
            mapper.on_event(event(trade));
        }
        mapper.on_event(event(
            r#"{"schema":"statistics","instrument_id":5,"ts_event":8,"open_interest":4}"#,
        ));
        let path = hub.pop().unwrap().as_path_reg().unwrap();
        assert_eq!(path.path_str(), Some("US.EQ.AAPL"));
        let sent: Vec<Vec<(KeyId, i64)>> = std::iter::from_fn(|| hub.pop())
            .map(|slot| {
                let kv = slot.as_kv_update().unwrap();
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                pairs.take(usize::from(kv.count)).collect()
            })
            .collect();
        assert_eq!(
            sent,
            [
                vec![(KEY_DECIMALS, 2)],
                vec![(KEY_LAST, -150), (KEY_QTY, 3), (KEY_TIME, 7)],
                vec![(KEY_OPENPOSITION, 4)],
            ]
        );
    }
}
