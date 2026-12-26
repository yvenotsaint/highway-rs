#![forbid(unsafe_code)]

//! Atomic persistence of `registry.snap` and `lvc.snap` with xxh3 integrity checks.
//!
//! On restore:
//! - Preserves exact `InstrumentId` assignments.
//! - Marks all non-CONTRIB instruments as `STALE` until live adapters reconnect.
//! - Keeps `SourceId::Contrib` paths `ONLINE` (also rehydrated authoritatively from Redis/JS KV).

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use bytemuck::{Pod, Zeroable};
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::{Seq, SourceId, SourceStatus};
use thiserror::Error;
use xxhash_rust::xxh3::xxh3_64;

use crate::lvc::{KvRecord, Lvc};
use crate::registry::{InstrumentRegistry, RegistrySnapshot};

const LVC_SNAP_MAGIC: u64 = 0x4857_4C56_4353_3031; // "HWLVCS01"
const LVC_SNAP_VERSION: u32 = 1;
const HEADER_LEN: usize = std::mem::size_of::<LvcSnapHeader>();
const RECORD_LEN: usize = std::mem::size_of::<KvRecord>();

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
    let reg_toml =
        toml::to_string(&reg_snap).map_err(|e| SnapshotError::RegistryFormat(e.to_string()))?;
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
    let record_count = u32::try_from(records.len()).map_err(|_| SnapshotError::BadHeader)?;
    let hdr = LvcSnapHeader {
        magic: LVC_SNAP_MAGIC,
        version: LVC_SNAP_VERSION,
        record_count,
        seq,
        checksum,
    };

    let mut buf = Vec::with_capacity(HEADER_LEN.saturating_add(body_bytes.len()));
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
    let reg_snap: RegistrySnapshot =
        toml::from_str(&reg_str).map_err(|e| SnapshotError::RegistryFormat(e.to_string()))?;
    let raw = fs::read(&lvc_path)?;
    let (hdr, records) = parse_lvc_snapshot(&raw)?;
    // Only now: a cold start must not begin with half a snapshot.
    registry.import(reg_snap);
    for bytes in records {
        // Unaligned, because a byte buffer promises no alignment.
        let mut rec: KvRecord = bytemuck::pod_read_unaligned(bytes);
        // Live market feeds must start STALE until the adapter reconnects;
        // CONTRIB paths remain ONLINE.
        if rec.source != SourceId::Contrib.as_u16() {
            let stale = SourceStatus::Stale.as_u8();
            rec.status = stale;
            rec.set_slot(KEY_SRC_STATUS, i64::from(stale));
        }
        lvc.restore_record(rec.inst, rec);
    }

    Ok(Some(SnapshotStats {
        seq: hdr.seq,
        instruments_saved: records.len(),
        bytes_written: raw.len(),
    }))
}

/// Split `lvc.snap` into its header and records after checking size and checksum.
fn parse_lvc_snapshot(raw: &[u8]) -> Result<(LvcSnapHeader, &[[u8; RECORD_LEN]]), SnapshotError> {
    let (head, body) = raw
        .split_first_chunk::<HEADER_LEN>()
        .ok_or(SnapshotError::BadHeader)?;
    let hdr: LvcSnapHeader = bytemuck::pod_read_unaligned(head);
    if hdr.magic != LVC_SNAP_MAGIC || hdr.version != LVC_SNAP_VERSION {
        return Err(SnapshotError::BadHeader);
    }
    let (records, rest) = body.as_chunks::<RECORD_LEN>();
    if !rest.is_empty() || u32::try_from(records.len()) != Ok(hdr.record_count) {
        return Err(SnapshotError::BadHeader);
    }
    let actual = xxh3_64(body);
    if actual != hdr.checksum {
        return Err(SnapshotError::ChecksumMismatch {
            expected: hdr.checksum,
            actual,
        });
    }
    Ok((hdr, records))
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
            .get_or_register(
                "ACME.CURVE.RUB_OIS",
                SourceId::Contrib,
                InstrumentClass::Curve,
            )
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

        // A damaged file leaves everything empty, also the names from the good one.
        let path = dir.join("lvc.snap");
        let mut raw = fs::read(&path).unwrap();
        *raw.last_mut().unwrap() ^= 1;
        fs::write(&path, raw).unwrap();
        let empty = InstrumentRegistry::new(1024);
        assert!(load_snapshot(&dir, &empty, &Lvc::new(1024)).is_err());
        assert_eq!(empty.resolve("MOEX.TQBR.SBER"), None);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn damaged_snapshots_are_rejected() {
        let rec = KvRecord {
            inst: 1,
            ..KvRecord::default()
        };
        let body = bytemuck::bytes_of(&rec);
        let hdr = LvcSnapHeader {
            magic: LVC_SNAP_MAGIC,
            version: LVC_SNAP_VERSION,
            record_count: 1,
            seq: 9,
            checksum: xxh3_64(body),
        };
        let good = [bytemuck::bytes_of(&hdr), body].concat();
        // One byte in front makes the content unaligned.
        let shifted = [&[0], good.as_slice()].concat();
        for raw in [good.as_slice(), &shifted[1..]] {
            let (hdr, records) = parse_lvc_snapshot(raw).unwrap();
            assert_eq!((hdr.seq, records.len()), (9, 1));
        }

        for end in 0..good.len() {
            let result = parse_lvc_snapshot(&good[..end]);
            assert!(matches!(result, Err(SnapshotError::BadHeader)), "{end}");
        }
        let longer = [good.as_slice(), &[0]].concat();
        assert!(parse_lvc_snapshot(&longer).is_err());
        // Magic, version, record count, checksum and body. `seq` is not covered.
        for at in [0, 8, 12, 24, 40, good.len() - 1] {
            let mut bad = good.clone();
            bad[at] ^= 1;
            assert!(parse_lvc_snapshot(&bad).is_err(), "byte {at}");
        }
    }
}
