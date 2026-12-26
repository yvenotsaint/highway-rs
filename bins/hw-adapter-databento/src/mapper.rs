#![forbid(unsafe_code)]

//! From Databento's records to records for `hw-core`.

use std::time::Duration;

use ahash::RandomState;
use hashbrown::{HashMap, HashSet};
use hw_crypto::{sanitize_symbol, CryptoShmPublisher};
use hw_ring::ShmSpscProducer;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_MINSTEP, KEY_OFFER, KEY_OFFERDEPTH, KEY_OPENPOSITION,
    KEY_QTY, KEY_SETTLEPRICE, KEY_TIME,
};
use hw_types::{pow10, InstrumentClass, KeyId, SourceId};
use log::warn;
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
        /// Databento's letter for the kind of instrument, such as `F` for a future.
        #[serde(default)]
        instrument_class: Option<char>,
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
        /// Side of the one who took the liquidity: `B`, `A`, or `N` if there is none.
        #[serde(default)]
        side: Option<char>,
        #[serde(default)]
        sequence: u64,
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

/// What Databento sends where there is no price.
const NO_PRICE: i64 = i64::MAX;

/// A price of Databento with `decimals` places. The places after them are cut off.
fn scale_1e9(px_1e9: i64, decimals: u8) -> Option<i64> {
    let divisor = pow10(DBN_DECIMALS.saturating_sub(decimals));
    (px_1e9 != NO_PRICE).then(|| px_1e9.checked_div(divisor).unwrap_or(px_1e9))
}

/// Datasets of US stocks. Those of other markets need paths of their own.
const US_STOCKS: [&str; 7] = ["XNAS", "XNYS", "XASE", "ARCX", "BATS", "DBEQ", "EQUS"];

/// Source, class and first two parts of the path. `None` if the adapter does not know them.
fn market(dataset: &str, class: Option<char>) -> Option<(SourceId, InstrumentClass, &'static str)> {
    let dataset = dataset.to_ascii_uppercase();
    let venue = dataset.split('.').next().unwrap_or_default();
    if venue == "GLBX" {
        let (class, prefix) = match class {
            None | Some('F') => (InstrumentClass::Future, "CME.FUT"),
            Some('C' | 'P') => (InstrumentClass::Option, "CME.OPT"),
            Some('S' | 'T' | 'M') => (InstrumentClass::Unknown, "CME.SPREAD"),
            Some(_) => return None,
        };
        return Some((SourceId::DatabentoGlbx, class, prefix));
    }
    let is_stock = US_STOCKS.contains(&venue) && matches!(class, None | Some('K'));
    is_stock.then_some((SourceId::DatabentoEq, InstrumentClass::Equity, "US.EQ"))
}

#[derive(Clone, Copy)]
struct Instrument {
    local_id: u32,
    decimals: u8,
}

pub(crate) struct DatabentoMapper {
    publisher: CryptoShmPublisher,
    by_dbn_id: HashMap<u32, Instrument, RandomState>,
    /// Datasets and classes that were reported as unknown.
    unknown: HashSet<(String, Option<char>), RandomState>,
}

impl DatabentoMapper {
    /// For events from a file.
    pub(crate) fn new(ring: ShmSpscProducer) -> Self {
        let mut publisher = CryptoShmPublisher::from_shm(ring, SourceId::DatabentoGlbx);
        publisher.offline();
        Self {
            publisher,
            by_dbn_id: HashMap::with_hasher(RandomState::new()),
            unknown: HashSet::with_hasher(RandomState::new()),
        }
    }

    /// Give a sign of life, and wait up to `patience` while the ring is full.
    pub(crate) fn heartbeat(&mut self, patience: Duration) {
        self.publisher.heartbeat();
        self.publisher.flush(patience);
    }

    pub(crate) fn on_event(&mut self, event: DbnEvent) {
        match event {
            DbnEvent::Definition {
                instrument_id,
                dataset,
                raw_symbol,
                decimals,
                min_price_increment_1e9,
                instrument_class,
            } => {
                let step = min_price_increment_1e9
                    .and_then(|step| scale_1e9(step, decimals))
                    .map(|step| (KEY_MINSTEP, step));
                let class = instrument_class;
                self.register(instrument_id, &dataset, class, &raw_symbol, decimals, step);
            }
            DbnEvent::Mbp1 {
                instrument_id,
                ts_event,
                bid_px_1e9,
                bid_sz,
                ask_px_1e9,
                ask_sz,
            } => self.publish(instrument_id, ts_event, |decimals| {
                // An empty side is 0, as in every other adapter.
                let side = |px, size| scale_1e9(px, decimals).map_or((0, 0), |px| (px, size));
                let (bid, bid_size) = side(bid_px_1e9, bid_sz);
                let (ask, ask_size) = side(ask_px_1e9, ask_sz);
                [
                    (KEY_BID, Some(bid)),
                    (KEY_BIDDEPTH, Some(bid_size)),
                    (KEY_OFFER, Some(ask)),
                    (KEY_OFFERDEPTH, Some(ask_size)),
                ]
            }),
            DbnEvent::Trade {
                instrument_id,
                ts_event,
                price_1e9,
                size,
                side,
                sequence,
            } => {
                let Some(instrument) = self.by_dbn_id.get(&instrument_id).copied() else {
                    return;
                };
                let Some(price) = scale_1e9(price_1e9, instrument.decimals) else {
                    return;
                };
                let aggressor = match side {
                    Some('B') => 1,
                    Some('A') => 2,
                    _ => 0,
                };
                let id = instrument.local_id;
                self.publisher
                    .emit_trade(id, ts_event, price, size, sequence, aggressor);
                self.publish(instrument_id, ts_event, |_| {
                    [
                        (KEY_LAST, Some(price)),
                        (KEY_QTY, Some(size)),
                        (KEY_TIME, Some(ts_event.cast_signed())),
                    ]
                });
            }
            DbnEvent::Stat {
                instrument_id,
                ts_event,
                settle_px_1e9,
                open_interest,
            } => self.publish(instrument_id, ts_event, |decimals| {
                let settle = settle_px_1e9.and_then(|px| scale_1e9(px, decimals));
                [(KEY_SETTLEPRICE, settle), (KEY_OPENPOSITION, open_interest)]
            }),
        }
    }

    /// The first definition of an instrument gives it its path and decimal places. Later ones
    /// only change its price step.
    fn register(
        &mut self,
        dbn_id: u32,
        dataset: &str,
        class: Option<char>,
        raw_symbol: &str,
        decimals: u8,
        step: Option<(KeyId, i64)>,
    ) {
        if let Some(known) = self.by_dbn_id.get(&dbn_id) {
            self.publisher
                .emit_kv_diffed(known.local_id, 0, step.as_slice());
            return;
        }
        let Some((source, kind, prefix)) = market(dataset, class) else {
            if self.unknown.insert((dataset.to_owned(), class)) {
                warn!("instruments of class {class:?} in {dataset} are not supported");
            }
            return;
        };
        let path = format!("{prefix}.{}", sanitize_symbol(raw_symbol));
        let local_id =
            self.publisher
                .register_instrument(&path, source, kind, decimals, 0, step.as_slice());
        let instrument = Instrument { local_id, decimals };
        self.by_dbn_id.insert(dbn_id, instrument);
    }

    /// Send those of `values`, which gets the decimal places, that are there and have changed.
    fn publish<const N: usize>(
        &mut self,
        dbn_id: u32,
        ts_venue: u64,
        values: impl FnOnce(u8) -> [(KeyId, Option<i64>); N],
    ) {
        let Some(instrument) = self.by_dbn_id.get(&dbn_id) else {
            return;
        };
        let pairs: Vec<(KeyId, i64)> = values(instrument.decimals)
            .into_iter()
            .filter_map(|(key, value)| Some((key, value?)))
            .collect();
        self.publisher
            .emit_kv_diffed(instrument.local_id, ts_venue, &pairs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_ring::ShmSpscConsumer;
    use hw_types::keys::{KEY_DECIMALS, KEY_QTY_DECIMALS};
    use hw_types::RecordKind;

    #[test]
    fn databento_scales_1e9_prices_and_maps_cme_paths() {
        assert_eq!(scale_1e9(5_950_250_000_000, 2), Some(595_025));
        assert_eq!(scale_1e9(i64::MAX, 2), None);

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
            .filter_map(|slot| {
                let kv = slot.as_kv_update()?;
                let pairs = kv.key_ids.into_iter().zip(kv.values);
                Some(pairs.take(usize::from(kv.count)).collect())
            })
            .collect();
        assert_eq!(
            sent,
            [
                vec![(KEY_DECIMALS, 2), (KEY_QTY_DECIMALS, 0)],
                vec![(KEY_LAST, -150), (KEY_QTY, 3), (KEY_TIME, 7)],
                vec![(KEY_OPENPOSITION, 4)],
            ]
        );
    }

    fn mapper(name: &str) -> (DatabentoMapper, ShmSpscConsumer) {
        let path = std::env::temp_dir().join(format!("hw-dbn-{name}-{}", std::process::id()));
        let hub = ShmSpscConsumer::create(&path, 32, 1).unwrap();
        let mapper = DatabentoMapper::new(ShmSpscProducer::open(&path).unwrap());
        std::fs::remove_file(&path).unwrap();
        (mapper, hub)
    }

    #[test]
    fn a_missing_price_is_an_empty_side_and_no_trade() {
        let (mut mapper, mut hub) = mapper("none");
        mapper.on_event(event(
            r#"{"schema":"definition","instrument_id":5,"dataset":"XNAS.ITCH","raw_symbol":"A","decimals":2}"#,
        ));
        while hub.pop().is_some() {}
        mapper.on_event(event(
            r#"{"schema":"mbp-1","instrument_id":5,"ts_event":1,"bid_px_1e9":9223372036854775807,"bid_sz":0,"ask_px_1e9":1000000000,"ask_sz":4}"#,
        ));
        let kv = hub.pop().unwrap().as_kv_update().unwrap();
        assert_eq!(kv.values[..4], [0, 0, 100, 4]);
        mapper.on_event(event(
            r#"{"schema":"trades","instrument_id":5,"ts_event":1,"price_1e9":9223372036854775807,"size":1}"#,
        ));
        mapper.on_event(event(
            r#"{"schema":"statistics","instrument_id":5,"ts_event":1,"settle_px_1e9":9223372036854775807}"#,
        ));
        assert!(hub.pop().is_none());
    }

    #[test]
    fn every_trade_is_sent_even_if_nothing_changed() {
        let (mut mapper, mut hub) = mapper("trades");
        mapper.on_event(event(
            r#"{"schema":"definition","instrument_id":5,"dataset":"GLBX.MDP3","raw_symbol":"X","decimals":2}"#,
        ));
        while hub.pop().is_some() {}
        let trade = r#"{"schema":"trades","instrument_id":5,"ts_event":1,"price_1e9":1000000000,"size":1,"side":"B","sequence":3}"#;
        mapper.on_event(event(trade));
        mapper.on_event(event(trade));
        let trades: Vec<_> = std::iter::from_fn(|| hub.pop())
            .filter_map(|slot| slot.as_trade())
            .map(|trade| (trade.price, trade.qty, trade.trade_id, trade.aggressor_side))
            .collect();
        assert_eq!(trades, [(100, 1, 3, 1); 2]);
    }

    #[test]
    fn only_known_markets_get_a_path() {
        let prefix = |dataset, class| market(dataset, class).map(|(_, _, prefix)| prefix);
        assert_eq!(prefix("GLBX.MDP3", Some('F')), Some("CME.FUT"));
        assert_eq!(prefix("GLBX.MDP3", Some('P')), Some("CME.OPT"));
        assert_eq!(prefix("GLBX.MDP3", Some('S')), Some("CME.SPREAD"));
        assert_eq!(prefix("ARCX.PILLAR", None), Some("US.EQ"));
        // Options on US stocks and futures of other exchanges used to pass for stocks.
        assert_eq!(prefix("OPRA.PILLAR", None), None);
        assert_eq!(prefix("IFEU.IMPACT", Some('F')), None);
    }
}
