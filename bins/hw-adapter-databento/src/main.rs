#![forbid(unsafe_code)]

//! `hw-adapter-databento` — isolated Databento adapter (`definition`, `mbp-1`,
//! `trades`, `statistics`) pushing SecDef KV records into `/dev/shm/hw-in-databento.ring`.
//!
//! Converts Databento's 1e-9 fixed-point `i64` prices into each instrument's
//! `DECIMALS` scale and diffs unchanged fields per slot.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use anyhow::{bail, Context, Result};
use clap::Parser;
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

const DBN_PRICE_SCALE: i64 = 1_000_000_000;

#[derive(Parser, Debug)]
#[command(name = "hw-adapter-databento", about = "Isolated Databento SecDef KV adapter")]
struct Cli {
    #[arg(long, default_value = "/dev/shm/hw-in-databento.ring")]
    shm_path: PathBuf,
    #[arg(long)]
    replay: Option<PathBuf>,
}

/// Databento record representation (`definition` / `mbp-1` / `trades` / `statistics`).
#[derive(Debug, Deserialize)]
#[serde(tag = "schema")]
pub enum DbnEvent {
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

#[inline]
pub fn scale_1e9(px_1e9: i64, decimals: u8) -> i64 {
    let target = pow10(decimals.min(9));
    let div = DBN_PRICE_SCALE / target;
    px_1e9 / div
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

struct InstState {
    local_id: u32,
    source: SourceId,
    class: InstrumentClass,
    decimals: u8,
    last: [Option<i64>; MAX_SLOTS],
}

pub struct DatabentoMapper {
    ring: ShmSpscProducer,
    by_dbn_id: HashMap<u32, InstState, RandomState>,
    next_local_id: u32,
}

impl DatabentoMapper {
    pub fn new(ring: ShmSpscProducer) -> Self {
        ring.register_adapter(now_ns());
        Self {
            ring,
            by_dbn_id: HashMap::with_hasher(RandomState::new()),
            next_local_id: 1,
        }
    }

    pub fn heartbeat(&self) {
        self.ring.heartbeat(now_ns());
    }

    fn emit_diffed(&mut self, dbn_id: u32, ts_venue: u64, pairs: &[(KeyId, i64)]) -> usize {
        let Some(state) = self.by_dbn_id.get_mut(&dbn_id) else {
            return 0;
        };
        let mut changed = Vec::with_capacity(pairs.len());
        for &(k, v) in pairs {
            let idx = k as usize;
            if idx < MAX_SLOTS && state.last[idx] != Some(v) {
                state.last[idx] = Some(v);
                changed.push((k, v));
            }
        }
        if changed.is_empty() {
            return 0;
        }
        let ts_recv = now_ns();
        let (source, local_id, class) = (state.source, state.local_id, state.class);
        for chunk in changed.chunks(MAX_KV_PAIRS_PER_SLOT) {
            let _ = self.ring.push(BusSlot::kv_update(
                source,
                local_id,
                class,
                ts_venue,
                ts_recv,
                flags::LAST_IN_TXN,
                chunk,
            ));
        }
        changed.len()
    }

    pub fn on_event(&mut self, ev: DbnEvent) {
        match ev {
            DbnEvent::Definition {
                instrument_id,
                dataset,
                raw_symbol,
                decimals,
                min_price_increment_1e9,
            } => {
                let is_glbx = dataset.to_ascii_uppercase().starts_with("GLBX");
                let (source, class, path) = if is_glbx {
                    (
                        SourceId::DatabentoGlbx,
                        InstrumentClass::Future,
                        format!("CME.FUT.{}", raw_symbol.trim().to_ascii_uppercase()),
                    )
                } else {
                    (
                        SourceId::DatabentoEq,
                        InstrumentClass::Equity,
                        format!("US.EQ.{}", raw_symbol.trim().to_ascii_uppercase()),
                    )
                };
                if !self.by_dbn_id.contains_key(&instrument_id) {
                    let local_id = self.next_local_id;
                    self.next_local_id += 1;
                    if let Some(reg) = BusSlot::path_reg(source, local_id, &path, class, now_ns()) {
                        let _ = self.ring.push(reg);
                    }
                    self.by_dbn_id.insert(
                        instrument_id,
                        InstState {
                            local_id,
                            source,
                            class,
                            decimals,
                            last: [None; MAX_SLOTS],
                        },
                    );
                }
                let mut pairs = vec![(KEY_DECIMALS, decimals as i64)];
                if let Some(inc) = min_price_increment_1e9 {
                    pairs.push((KEY_MINSTEP, scale_1e9(inc, decimals)));
                }
                self.emit_diffed(instrument_id, 0, &pairs);
            }
            DbnEvent::Mbp1 {
                instrument_id,
                ts_event,
                bid_px_1e9,
                bid_sz,
                ask_px_1e9,
                ask_sz,
            } => {
                let Some(dec) = self.by_dbn_id.get(&instrument_id).map(|s| s.decimals) else {
                    return;
                };
                let pairs = [
                    (KEY_BID, scale_1e9(bid_px_1e9, dec)),
                    (KEY_BIDDEPTH, bid_sz),
                    (KEY_OFFER, scale_1e9(ask_px_1e9, dec)),
                    (KEY_OFFERDEPTH, ask_sz),
                ];
                self.emit_diffed(instrument_id, ts_event, &pairs);
            }
            DbnEvent::Trade {
                instrument_id,
                ts_event,
                price_1e9,
                size,
            } => {
                let Some(dec) = self.by_dbn_id.get(&instrument_id).map(|s| s.decimals) else {
                    return;
                };
                let pairs = [
                    (KEY_LAST, scale_1e9(price_1e9, dec)),
                    (KEY_QTY, size),
                    (KEY_TIME, ts_event as i64),
                ];
                self.emit_diffed(instrument_id, ts_event, &pairs);
            }
            DbnEvent::Stat {
                instrument_id,
                ts_event,
                settle_px_1e9,
                open_interest,
            } => {
                let Some(dec) = self.by_dbn_id.get(&instrument_id).map(|s| s.decimals) else {
                    return;
                };
                let mut pairs = Vec::with_capacity(2);
                if let Some(s) = settle_px_1e9 {
                    pairs.push((KEY_SETTLEPRICE, scale_1e9(s, dec)));
                }
                if let Some(oi) = open_interest {
                    pairs.push((KEY_OPENPOSITION, oi));
                }
                self.emit_diffed(instrument_id, ts_event, &pairs);
            }
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let ring = ShmSpscProducer::open(&cli.shm_path)
        .with_context(|| format!("open SHM ring {}", cli.shm_path.display()))?;
    let mut mapper = DatabentoMapper::new(ring);

    if let Some(replay) = cli.replay {
        let f = File::open(&replay)?;
        for line in BufReader::new(f).lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let ev: DbnEvent = serde_json::from_str(&line)?;
            mapper.on_event(ev);
            mapper.heartbeat();
        }
        return Ok(());
    }
    bail!("provide `--replay <file.jsonl>` (live DBN stream attaches via databento crate)");
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_ring::ShmSpscConsumer;
    use hw_types::RecordKind;

    #[test]
    fn databento_scales_1e9_prices_and_maps_cme_paths() {
        assert_eq!(scale_1e9(5950_250_000_000, 2), 595025);

        let shm = std::env::temp_dir().join(format!("hw-dbn-test-{}.ring", std::process::id()));
        let mut consumer = ShmSpscConsumer::create(&shm, 32, SourceId::DatabentoGlbx as u16).unwrap();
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
}
