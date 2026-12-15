#![forbid(unsafe_code)]

//! Atomic persistence of `registry.snap` and `lvc.snap` with xxh3 integrity checks.
//!
//! On restore:
//! - Preserves exact `InstrumentId` assignments.
//! - Marks all non-CONTRIB instruments as `STALE` until live adapters reconnect.
//! - Keeps `SourceId::Contrib` paths `ONLINE` (also rehydrated authoritatively from Redis/JS KV).

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;

use bytemuck::{Pod, Zeroable};
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::{InstrumentId, Seq, SourceId, SourceStatus};
use thiserror::Error;
use xxhash_rust::xxh3::xxh3_64;

use crate::lvc::{KvRecord, Lvc};
use crate::registry::{InstrumentRegistry, RegistrySnapshot};

const LVC_SNAP_MAGIC: u64 = 0x4857_4C56_4353_3031; // "HWLVCS01"
const LVC_SNAP_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum SnapshotError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("snapshot magic or version mismatch")]
    BadHeader,
    #[error("snapshot checksum mismatch (expected {expected:#x}, got {actual:#x})")]
    ChecksumMismatch { expected: u64, actual: u64 },
    #[error("registry snapshot parse error: {0}")]
    RegistryFormat(String),
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SnapshotStats {
    pub seq: Seq,
    pub instruments_saved: usize,
    pub bytes_written: usize,
}

#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C)]
struct LvcSnapHeader {
    magic: u64,
    version: u32,
    record_count: u32,
    seq: u64,
    checksum: u64,
}

/// Atomically persist `registry.snap` and `lvc.snap` into `dir`.
pub fn save_snapshot(
    dir: impl AsRef<Path>,
    registry: &InstrumentRegistry,
    lvc: &Lvc,
    seq: Seq,
) -> Result<SnapshotStats, SnapshotError> {
    let dir = dir.as_ref();
    fs::create_dir_all(dir)?;

    // 1. Registry snapshot (TOML, small & human-inspectable).
    let reg_snap = registry.export();
    let reg_toml = toml::to_string(&reg_snap)
        .map_err(|e| SnapshotError::RegistryFormat(e.to_string()))?;
    atomic_write(dir.join("registry.snap"), reg_toml.as_bytes())?;

    // 2. Dense binary LVC snapshot (only populated records).
    let mut records: Vec<KvRecord> = Vec::with_capacity(reg_snap.instruments.len());
    for meta in &reg_snap.instruments {
        if let Some(rec) = lvc.read(meta.id) {
            if rec.populated_mask() != 0 {
                records.push(rec);
            }
        }
    }

    let body_bytes: &[u8] = bytemuck::cast_slice(&records);
    let checksum = xxh3_64(body_bytes);
    let hdr = LvcSnapHeader {
        magic: LVC_SNAP_MAGIC,
        version: LVC_SNAP_VERSION,
        record_count: records.len() as u32,
        seq,
        checksum,
    };

    let mut buf = Vec::with_capacity(std::mem::size_of::<LvcSnapHeader>() + body_bytes.len());
    buf.extend_from_slice(bytemuck::bytes_of(&hdr));
    buf.extend_from_slice(body_bytes);
    atomic_write(dir.join("lvc.snap"), &buf)?;

    Ok(SnapshotStats {
        seq,
        instruments_saved: records.len(),
        bytes_written: buf.len(),
    })
}

/// Restore `registry.snap` and `lvc.snap` from `dir`, if present.
/// Returns `Ok(None)` on a clean cold start when no snapshot files exist.
pub fn load_snapshot(
    dir: impl AsRef<Path>,
    registry: &InstrumentRegistry,
    lvc: &Lvc,
) -> Result<Option<SnapshotStats>, SnapshotError> {
    let dir = dir.as_ref();
    let reg_path = dir.join("registry.snap");
    let lvc_path = dir.join("lvc.snap");
    if !reg_path.exists() || !lvc_path.exists() {
        return Ok(None);
    }

    let reg_str = fs::read_to_string(&reg_path)?;
    let reg_snap: RegistrySnapshot = toml::from_str(&reg_str)
        .map_err(|e| SnapshotError::RegistryFormat(e.to_string()))?;
    registry.import(reg_snap);

    let mut raw = Vec::new();
    File::open(&lvc_path)?.read_to_end(&mut raw)?;
    let hdr_size = std::mem::size_of::<LvcSnapHeader>();
    if raw.len() < hdr_size {
        return Err(SnapshotError::BadHeader);
    }
    let hdr: LvcSnapHeader = *bytemuck::from_bytes(&raw[..hdr_size]);
    if hdr.magic != LVC_SNAP_MAGIC || hdr.version != LVC_SNAP_VERSION {
        return Err(SnapshotError::BadHeader);
    }
    let body = &raw[hdr_size..];
    let expected_body_len = (hdr.record_count as usize) * std::mem::size_of::<KvRecord>();
    if body.len() != expected_body_len {
        return Err(SnapshotError::BadHeader);
    }
    let actual_checksum = xxh3_64(body);
    if actual_checksum != hdr.checksum {
        return Err(SnapshotError::ChecksumMismatch {
            expected: hdr.checksum,
            actual: actual_checksum,
        });
    }

    let records: &[KvRecord] = bytemuck::cast_slice(body);
    for &orig in records {
        let mut rec = orig;
        // Live market feeds must start STALE until the adapter reconnects;
        // CONTRIB paths remain ONLINE.
        if rec.source != SourceId::Contrib as u16 {
            rec.status = SourceStatus::Stale as u8;
            rec.set_slot(KEY_SRC_STATUS, SourceStatus::Stale as i64);
        }
        lvc.restore_record(rec.inst as InstrumentId, rec);
    }

    Ok(Some(SnapshotStats {
        seq: hdr.seq,
        instruments_saved: records.len(),
        bytes_written: raw.len(),
    }))
}

fn atomic_write(path: impl AsRef<Path>, data: &[u8]) -> Result<(), SnapshotError> {
    let path = path.as_ref();
    let tmp = path.with_extension("snap.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::keys::{KEY_BID, KEY_CONTRIB_VALUE};
    use hw_types::{flags, BusSlot, InstrumentClass};

    #[test]
    fn snapshot_persists_lvc_and_marks_market_feeds_stale_but_contrib_online() {
        let dir = std::env::temp_dir().join(format!("hw-snap-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let reg = InstrumentRegistry::new(1024);
        let lvc = Lvc::new(1024);

        let sber = reg
            .get_or_register("MOEX.TQBR.SBER", SourceId::AstsEq, InstrumentClass::Equity)
            .unwrap();
        let curve = reg
            .get_or_register("ACME.CURVE.RUB_OIS", SourceId::Contrib, InstrumentClass::Curve)
            .unwrap();

        let mut s1 = BusSlot::kv_update(
            SourceId::AstsEq,
            sber,
            InstrumentClass::Equity,
            1000,
            1001,
            flags::LAST_IN_TXN,
            &[(KEY_BID, 27725)],
        );
        s1.hdr.seq = 10;
        lvc.apply(&s1);

        let mut s2 = BusSlot::kv_update(
            SourceId::Contrib,
            curve,
            InstrumentClass::Curve,
            1002,
            1003,
            flags::LAST_IN_TXN,
            &[(KEY_CONTRIB_VALUE, 185000)],
        );
        s2.hdr.seq = 11;
        lvc.apply(&s2);

        let saved = save_snapshot(&dir, &reg, &lvc, 11).unwrap();
        assert_eq!(saved.instruments_saved, 2);

        // Cold restart into fresh registry + LVC.
        let reg2 = InstrumentRegistry::new(1024);
        let lvc2 = Lvc::new(1024);
        let loaded = load_snapshot(&dir, &reg2, &lvc2).unwrap().unwrap();
        assert_eq!(loaded.seq, 11);
        assert_eq!(reg2.resolve("MOEX.TQBR.SBER"), Some(sber));
        assert_eq!(reg2.resolve("ACME.CURVE.RUB_OIS"), Some(curve));

        let sber_rec = lvc2.read(sber).unwrap();
        assert_eq!(sber_rec.get_slot(KEY_BID), Some(27725));
        assert_eq!(sber_rec.status, SourceStatus::Stale as u8);

        let curve_rec = lvc2.read(curve).unwrap();
        assert_eq!(curve_rec.get_slot(KEY_CONTRIB_VALUE), Some(185000));
        assert_eq!(curve_rec.status, SourceStatus::Online as u8);

        let _ = fs::remove_dir_all(&dir);
    }
}
