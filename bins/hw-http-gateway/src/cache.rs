//! The last values received from `hw-core`, by instrument.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use hw_proto::ServerMsg;
use hw_types::keys::{KEY_CONTRIB_ASOF, KEY_DECIMALS, KEY_SEQ, KEY_SRC_STATUS, KEY_UPDATETIME};
use hw_types::{flags, is_private_path, KeyId};
use serde_json::{Map, Value};

use crate::format::{format_utc_ms, format_utc_secs, key_name, scale_value};

/// First id given to a path that `hw-core` has not announced.
const FIRST_LOCAL_ID: u32 = 100_000;

/// Decimal places of a price whose instrument does not say.
const DEFAULT_DECIMALS: u8 = 2;

#[derive(Debug, Default, Clone)]
pub(crate) struct InstEntry {
    path: String,
    pub(crate) seq: u64,
    flags: u8,
    updated_ms: u64,
    pub(crate) values: BTreeMap<KeyId, i64>,
}

impl InstEntry {
    pub(crate) fn decimals(&self) -> u8 {
        self.values
            .get(&KEY_DECIMALS)
            .and_then(|&raw| u8::try_from(raw).ok())
            .unwrap_or(DEFAULT_DECIMALS)
    }

    pub(crate) fn is_stale(&self) -> bool {
        (self.flags & flags::STALE) != 0
    }

    /// When a contributed value was entered, otherwise when `hw-core` last got a value, or
    /// when this program did if `hw-core` does not say.
    ///
    /// `hw-adapter-contrib` sends its stored values again after a restart. Only the time of
    /// entry stays the same then.
    pub(crate) fn as_of(&self) -> String {
        [KEY_CONTRIB_ASOF, KEY_UPDATETIME]
            .iter()
            .filter_map(|key| self.values.get(key))
            .find(|&&time_ns| time_ns > 0)
            .map_or_else(
                || format_utc_ms(self.updated_ms),
                |time_ns| format_utc_secs(time_ns / 1_000_000_000),
            )
    }

    /// Store what `hw-core` sent.
    ///
    /// It sends `UPDATETIME` and `SEQ` only with the stored values at the start of a
    /// subscription and after a gap. A live update has just the keys that changed, so both
    /// are kept up here. A new status alone is no new value.
    fn store(&mut self, pairs: &[(KeyId, i64)]) {
        self.values.extend(pairs.iter().copied());
        if let Some(seq) = self.values.get_mut(&KEY_SEQ) {
            *seq = self.seq.cast_signed();
        }
        let has = |wanted: KeyId| pairs.iter().any(|&(key, _)| key == wanted);
        let is_status = pairs.iter().all(|&(key, _)| key == KEY_SRC_STATUS);
        if is_status && self.updated_ms != 0 {
            return;
        }
        self.updated_ms = now_ms();
        if !has(KEY_UPDATETIME) {
            if let Some(time) = self.values.get_mut(&KEY_UPDATETIME) {
                *time = i64::try_from(self.updated_ms)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1_000_000);
            }
        }
    }

    /// The scaled values of the keys that `wanted` accepts, by key name.
    pub(crate) fn fields(&self, wanted: impl Fn(KeyId) -> bool) -> Map<String, Value> {
        let decimals = self.decimals();
        self.values
            .iter()
            .filter(|(&key, _)| wanted(key))
            .map(|(&key, &raw)| (key_name(key), scale_value(key, raw, decimals)))
            .collect()
    }
}

/// Everything but `PRIV.*`. All users of this program share its login at `hw-core`, so it
/// cannot tell which of them may see the data of an account.
#[derive(Debug, Default)]
pub(crate) struct LvcCache {
    pub(crate) connected: bool,
    by_id: BTreeMap<u32, InstEntry>,
    path_to_id: BTreeMap<String, u32>,
    /// The instruments with a private path, whose values are dropped.
    private: BTreeSet<u32>,
}

impl LvcCache {
    pub(crate) fn path_count(&self) -> usize {
        self.path_to_id.len()
    }

    /// The instrument of an upper-case path.
    pub(crate) fn get(&self, path: &str) -> Option<&InstEntry> {
        self.by_id.get(self.path_to_id.get(path)?)
    }

    /// Every path with its instrument, sorted by path.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &InstEntry)> {
        self.path_to_id
            .iter()
            .filter_map(|(path, id)| Some((path.as_str(), self.by_id.get(id)?)))
    }

    pub(crate) fn apply(&mut self, msg: ServerMsg) {
        match msg {
            ServerMsg::PathInfo { inst, path } => {
                let path = path.to_ascii_uppercase();
                if is_private_path(&path) {
                    self.hide(inst);
                    return;
                }
                self.private.remove(&inst);
                self.forget_renamed(inst, &path);
                self.path_to_id.insert(path.clone(), inst);
                self.by_id.entry(inst).or_default().path = path;
            }
            ServerMsg::KvBatch {
                inst,
                seq,
                flags,
                pairs,
            } => {
                if self.private.contains(&inst) {
                    return;
                }
                let entry = self.by_id.entry(inst).or_default();
                entry.seq = seq;
                entry.flags = flags;
                entry.store(&pairs);
            }
            ServerMsg::LoginAck { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::BookSnap { .. }
            | ServerMsg::BookDelta { .. }
            | ServerMsg::Trade { .. }
            | ServerMsg::Status { .. }
            | ServerMsg::Heartbeat { .. } => {}
        }
    }

    /// A new `hw-core` can give the number of one instrument to another. What is stored for
    /// the number must then not be served under the old path, which may be seen by others.
    fn forget_renamed(&mut self, inst: u32, path: &str) {
        let is_renamed = self
            .by_id
            .get(&inst)
            .is_some_and(|entry| !entry.path.is_empty() && entry.path != path);
        if !is_renamed {
            return;
        }
        if let Some(old) = self.by_id.remove(&inst) {
            if self.path_to_id.get(&old.path) == Some(&inst) {
                self.path_to_id.remove(&old.path);
            }
        }
    }

    /// Drop what is stored for `inst` and what comes for it from now on.
    fn hide(&mut self, inst: u32) {
        if self.private.is_empty() {
            eprintln!("[hw-http-gateway] hw-core sends private data (PRIV.*); it is left out");
        }
        self.private.insert(inst);
        if let Some(entry) = self.by_id.remove(&inst) {
            self.path_to_id.remove(&entry.path);
        }
    }

    /// Store values a user contributed, so that they show before `hw-core` sends them back.
    pub(crate) fn contribute(&mut self, path: &str, pairs: impl Iterator<Item = (KeyId, i64)>) {
        let path = path.trim().to_ascii_uppercase();
        if is_private_path(&path) {
            return;
        }
        let id = match self.path_to_id.get(&path) {
            Some(&known) => known,
            None => {
                let last = self.by_id.keys().next_back().copied().unwrap_or(0);
                let Some(next) = last.checked_add(1) else {
                    return;
                };
                let id = next.max(FIRST_LOCAL_ID);
                self.path_to_id.insert(path.clone(), id);
                id
            }
        };
        let entry = self.by_id.entry(id).or_default();
        entry.path = path;
        entry.updated_ms = now_ms();
        entry.flags = 0;
        entry.values.extend(pairs);
    }
}

/// The cache behind its lock. A panic elsewhere leaves it usable: every update is a set of
/// independent values.
#[derive(Debug, Default)]
pub(crate) struct SharedCache(RwLock<LvcCache>);

impl SharedCache {
    pub(crate) fn read(&self) -> RwLockReadGuard<'_, LvcCache> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, LvcCache> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}
