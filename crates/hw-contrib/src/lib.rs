#![forbid(unsafe_code)]

//! Fast last-value-only persistence and SHM publisher for user-contributed data (`CONTRIB`).
//!
//! Backends:
//! - `RedisContribStore`: stores only the latest contributed record per path in Redis
//!   (`hw:contrib:{path}` + index set `hw:contrib:index`), offloading Postgres completely.
//! - `FileContribStore`: atomic JSON file fallback for local dev/CI without Redis.

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_ring::ShmSpscProducer;
use hw_types::keys::{KEY_CONTRIB_ASOF, KEY_CONTRIB_VERSION};
use hw_types::{
    flags, BusSlot, InstrumentClass, InstrumentPath, KeyId, SourceId, MAX_KV_PAIRS_PER_SLOT,
};
use redis::Commands;
use serde::{Deserialize, Serialize};
use thiserror::Error;

const REDIS_INDEX_KEY: &str = "hw:contrib:index";
const REDIS_PREFIX: &str = "hw:contrib:";

/// How long a full ring may take to get room for one record. `hw-core` empties it within
/// microseconds unless it hangs.
const RING_FULL_LIMIT: Duration = Duration::from_millis(100);

/// How long Redis may take for one request, with the connection it needs. A contribution takes
/// two requests, and `hw-core` calls an adapter without a heartbeat for 3 seconds stale.
const REDIS_TIMEOUT: Duration = Duration::from_secs(1);

/// Requests that may wait for a Redis that does not answer.
const MAX_REDIS_REQUESTS: usize = 16;

#[derive(Debug, Error)]
pub enum ContribError {
    #[error("invalid path: {0}")]
    InvalidPath(#[from] hw_types::PathError),
    #[error("{0} is private account data, which cannot be contributed")]
    PrivatePath(String),
    #[error("store error: {0}")]
    Store(String),
    #[error("SHM ring full while publishing contrib path {0}")]
    RingFull(String),
}

/// Latest user-contributed snapshot for a single path (e.g. `ACME.CURVE.RUB_OIS`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContribRecord {
    pub path: String,
    pub class: u8,
    pub version: u64,
    pub as_of_ns: u64,
    pub updated_by: String,
    /// `(KeyId, i64)` pairs representing the latest contributed values.
    pub pairs: Vec<(KeyId, i64)>,
}

/// What a replay did with the stored records.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Replay {
    /// Number of records sent.
    pub sent: usize,
    /// Paths of the records that were left out, because they are not valid or are private.
    pub skipped: Vec<String>,
}

/// Persistence abstraction storing **only the last contributed value** per path.
pub trait ContribStore: Send + Sync {
    fn put_latest(&self, rec: &ContribRecord) -> Result<(), ContribError>;
    fn get_latest(&self, path: &str) -> Result<Option<ContribRecord>, ContribError>;
    fn list_all(&self) -> Result<Vec<ContribRecord>, ContribError>;
}

/// Redis-backed last-value store (use with Redis AOF `appendonly yes`).
pub struct RedisContribStore {
    client: redis::Client,
    /// Each request holds a clone, so the count says how many there are.
    requests: Arc<()>,
}

fn store_error(e: impl std::fmt::Display) -> ContribError {
    ContribError::Store(e.to_string())
}

impl RedisContribStore {
    pub fn connect(redis_url: &str) -> Result<Self, ContribError> {
        let client = redis::Client::open(redis_url).map_err(store_error)?;
        Ok(Self {
            client,
            requests: Arc::new(()),
        })
    }

    /// Run `request` on a new connection, but wait only `REDIS_TIMEOUT` for the result.
    ///
    /// It has a thread of its own, because the login of the Redis client has no time limit.
    fn with_connection<T: Send + 'static>(
        &self,
        request: impl FnOnce(&mut redis::Connection) -> redis::RedisResult<T> + Send + 'static,
    ) -> Result<T, ContribError> {
        if Arc::strong_count(&self.requests) > MAX_REDIS_REQUESTS {
            return Err(store_error("Redis does not answer"));
        }
        let (client, running) = (self.client.clone(), Arc::clone(&self.requests));
        let (done, result) = mpsc::channel();
        thread::Builder::new()
            .name("redis-request".into())
            .spawn(move || {
                // Fails only if nobody waits any more.
                drop(done.send(run_request(&client, request)));
                drop(running);
            })
            .map_err(store_error)?;
        match result.recv_timeout(REDIS_TIMEOUT) {
            // CANCEL-SAFE: a late result is dropped. A late write is what the caller wanted.
            Ok(answer) => answer.map_err(store_error),
            Err(_) => Err(store_error("Redis does not answer")),
        }
    }
}

fn run_request<T>(
    client: &redis::Client,
    request: impl FnOnce(&mut redis::Connection) -> redis::RedisResult<T>,
) -> redis::RedisResult<T> {
    let mut conn = client.get_connection_with_timeout(REDIS_TIMEOUT)?;
    conn.set_read_timeout(Some(REDIS_TIMEOUT))?;
    conn.set_write_timeout(Some(REDIS_TIMEOUT))?;
    // CANCEL-SAFE: a connection serves one request, so nobody uses it after a timeout.
    request(&mut conn)
}

impl ContribStore for RedisContribStore {
    fn put_latest(&self, rec: &ContribRecord) -> Result<(), ContribError> {
        let path = rec.path.clone();
        let payload = serde_json::to_string(rec).map_err(store_error)?;
        self.with_connection(move |conn| {
            redis::pipe()
                .atomic()
                .set(format!("{REDIS_PREFIX}{path}"), payload)
                .sadd(REDIS_INDEX_KEY, &path)
                .query::<()>(conn)
        })
    }

    fn get_latest(&self, path: &str) -> Result<Option<ContribRecord>, ContribError> {
        let key = format!("{REDIS_PREFIX}{}", path.trim().to_ascii_uppercase());
        let raw: Option<String> = self.with_connection(move |conn| conn.get(&key))?;
        raw.map(|raw| serde_json::from_str(&raw).map_err(store_error))
            .transpose()
    }

    fn list_all(&self) -> Result<Vec<ContribRecord>, ContribError> {
        let records: Vec<Option<String>> = self.with_connection(|conn| {
            let paths: Vec<String> = conn.smembers(REDIS_INDEX_KEY)?;
            if paths.is_empty() {
                return Ok(Vec::new());
            }
            let keys: Vec<String> = paths.iter().map(|p| format!("{REDIS_PREFIX}{p}")).collect();
            conn.mget(&keys)
        })?;
        let parsed = records
            .iter()
            .flatten()
            .filter_map(|raw| serde_json::from_str(raw).ok());
        Ok(parsed.collect())
    }
}

/// Atomic local JSON file store (for dev/CI without a live Redis server).
pub struct FileContribStore {
    path: PathBuf,
    entries: Mutex<BTreeMap<String, ContribRecord>>,
}

impl FileContribStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ContribError> {
        let path = path.as_ref().to_path_buf();
        let entries = if path.exists() {
            let raw = fs::read_to_string(&path).map_err(|e| ContribError::Store(e.to_string()))?;
            serde_json::from_str(&raw).map_err(|e| ContribError::Store(e.to_string()))?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            path,
            entries: Mutex::new(entries),
        })
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, ContribRecord>> {
        // A panic elsewhere cannot leave a half-written entry, so the map stays usable.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn flush(&self, map: &BTreeMap<String, ContribRecord>) -> Result<(), ContribError> {
        let raw =
            serde_json::to_string_pretty(map).map_err(|e| ContribError::Store(e.to_string()))?;
        replace_file(&self.path, raw.as_bytes()).map_err(|e| ContribError::Store(e.to_string()))
    }
}

/// Replace a file in one step. After a power loss it has either the old or the new content.
fn replace_file(path: &Path, content: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().filter(|dir| !dir.as_os_str().is_empty());
    if let Some(dir) = parent {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(content)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, path)?;
    // The new name is on disk only once its directory is. Windows cannot open a directory.
    if cfg!(unix) {
        File::open(parent.unwrap_or(Path::new(".")))?.sync_all()?;
    }
    Ok(())
}

impl ContribStore for FileContribStore {
    fn put_latest(&self, rec: &ContribRecord) -> Result<(), ContribError> {
        let mut entries = self.lock();
        let previous = entries.insert(rec.path.clone(), rec.clone());
        let flushed = self.flush(&entries);
        if flushed.is_err() {
            // The caller is told that nothing was stored.
            match previous {
                Some(previous) => entries.insert(rec.path.clone(), previous),
                None => entries.remove(&rec.path),
            };
        }
        flushed
    }

    fn get_latest(&self, path: &str) -> Result<Option<ContribRecord>, ContribError> {
        let key = path.trim().to_ascii_uppercase();
        Ok(self.lock().get(&key).cloned())
    }

    fn list_all(&self) -> Result<Vec<ContribRecord>, ContribError> {
        Ok(self.lock().values().cloned().collect())
    }
}

/// The path of a value that a user may contribute.
///
/// `hw-core` keeps one record per path, whoever sends it. A contributed value under `PRIV.*`
/// would replace the real balance or position of an account.
fn contributable_path(raw: &str) -> Result<InstrumentPath, ContribError> {
    let path = InstrumentPath::parse(raw)?;
    if path.is_private() {
        return Err(ContribError::PrivatePath(path.as_str().to_owned()));
    }
    Ok(path)
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Bridges `ContribStore` (Redis / File) into `hw-core` over its SHM SPSC ring.
pub struct ContribPublisher<S: ContribStore> {
    store: S,
    ring: ShmSpscProducer,
    path_to_local: HashMap<String, u32, RandomState>,
    next_local_id: u32,
}

impl<S: ContribStore> ContribPublisher<S> {
    pub fn new(store: S, ring: ShmSpscProducer) -> Self {
        ring.register_adapter(now_ns());
        Self {
            store,
            ring,
            path_to_local: HashMap::with_hasher(RandomState::new()),
            next_local_id: 1,
        }
    }

    pub fn heartbeat(&self) {
        self.ring.heartbeat(now_ns());
    }

    /// Whether `hw-core` has restarted. Call [`reattach`](Self::reattach) then.
    #[must_use]
    pub fn hub_restarted(&self) -> bool {
        self.ring.ring_replaced()
    }

    /// Switch to the ring of a restarted `hw-core` and send every stored value again.
    ///
    /// # Errors
    ///
    /// If the store cannot be read or the ring is full.
    pub fn reattach(&mut self, ring: ShmSpscProducer) -> Result<Replay, ContribError> {
        ring.register_adapter(now_ns());
        self.ring = ring;
        self.path_to_local.clear();
        self.next_local_id = 1;
        self.replay_all()
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Replay every stored last contributed value into `hw-core` on startup.
    ///
    /// # Errors
    ///
    /// If the store cannot be read or the ring stays full.
    pub fn replay_all(&mut self) -> Result<Replay, ContribError> {
        let mut replay = Replay::default();
        for rec in self.store.list_all()? {
            // A store that was edited by hand, or written by a version that still took private
            // paths, can have a path that `contribute` refuses.
            if contributable_path(&rec.path).is_ok_and(|path| path.as_str() == rec.path) {
                self.push_to_ring(&rec, flags::SNAPSHOT)?;
                replay.sent = replay.sent.saturating_add(1);
            } else {
                replay.skipped.push(rec.path);
            }
        }
        Ok(replay)
    }

    /// Validate, persist last value to store, and push atomically (`LAST_IN_TXN`) to `hw-core`.
    ///
    /// # Errors
    ///
    /// If the path is invalid or private (`PRIV.*`), the store fails or the ring stays full.
    pub fn contribute(
        &mut self,
        raw_path: &str,
        class: InstrumentClass,
        updated_by: impl Into<String>,
        pairs: Vec<(KeyId, i64)>,
    ) -> Result<ContribRecord, ContribError> {
        let parsed = contributable_path(raw_path)?;
        let path = parsed.as_str().to_string();
        let prev_ver = self
            .store
            .get_latest(&path)?
            .map(|r| r.version)
            .unwrap_or(0);
        let rec = ContribRecord {
            path,
            class: class.as_u8(),
            version: prev_ver.saturating_add(1),
            as_of_ns: now_ns(),
            updated_by: updated_by.into(),
            pairs,
        };
        // Persist last value first before publishing to Highway.
        self.store.put_latest(&rec)?;
        self.push_to_ring(&rec, 0)?;
        Ok(rec)
    }

    fn push_to_ring(&mut self, rec: &ContribRecord, base_flags: u8) -> Result<(), ContribError> {
        let ts = now_ns();
        let local_id = if let Some(&id) = self.path_to_local.get(&rec.path) {
            id
        } else {
            let id = self.next_local_id;
            self.next_local_id = id.saturating_add(1);
            let reg_slot = BusSlot::path_reg(
                SourceId::Contrib,
                id,
                &rec.path,
                InstrumentClass::from_u8(rec.class),
                ts,
            )
            .ok_or_else(|| ContribError::Store("path too long".into()))?;
            self.push(reg_slot, &rec.path)?;
            self.path_to_local.insert(rec.path.clone(), id);
            id
        };

        let mut all_pairs = rec.pairs.clone();
        all_pairs.push((KEY_CONTRIB_VERSION, rec.version.cast_signed()));
        all_pairs.push((KEY_CONTRIB_ASOF, rec.as_of_ns.cast_signed()));

        let mut chunks = all_pairs.chunks(MAX_KV_PAIRS_PER_SLOT).peekable();
        while let Some(chunk) = chunks.next() {
            let f = if chunks.peek().is_none() {
                base_flags | flags::LAST_IN_TXN
            } else {
                base_flags
            };
            let slot = BusSlot::kv_update(
                SourceId::Contrib,
                local_id,
                InstrumentClass::from_u8(rec.class),
                rec.as_of_ns,
                ts,
                f,
                chunk,
            );
            self.push(slot, &rec.path)?;
        }
        Ok(())
    }

    /// Send one record. If the ring is full, wait a moment for `hw-core` to make room.
    fn push(&mut self, slot: BusSlot, path: &str) -> Result<(), ContribError> {
        if self.ring.push(slot) {
            return Ok(());
        }
        let started = Instant::now();
        while started.elapsed() < RING_FULL_LIMIT {
            thread::sleep(Duration::from_millis(1));
            if self.ring.push(slot) {
                return Ok(());
            }
        }
        Err(ContribError::RingFull(path.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_ring::ShmSpscConsumer;
    use hw_types::keys::KEY_CONTRIB_VALUE;
    use hw_types::RecordKind;

    /// What `hw-core` does when it starts: a new ring takes the place of the old one.
    fn new_ring(path: &Path, capacity: usize) -> ShmSpscConsumer {
        let new_path = path.with_extension("new");
        let ring =
            ShmSpscConsumer::create(&new_path, capacity, SourceId::Contrib.as_u16()).unwrap();
        fs::rename(&new_path, path).unwrap();
        ring
    }

    #[test]
    fn contrib_persists_only_last_value_and_replays_on_restart() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store_path = dir.join("contrib.json");
        let shm_path = dir.join("contrib.ring");

        let mut consumer =
            ShmSpscConsumer::create(&shm_path, 32, SourceId::Contrib as u16).unwrap();
        let store = FileContribStore::open(&store_path).unwrap();
        let prod = ShmSpscProducer::open(&shm_path).unwrap();
        let mut pub1 = ContribPublisher::new(store, prod);

        // Two updates to the same path: store retains ONLY version 2 (last value).
        let r1 = pub1
            .contribute(
                "acme.curve.rub_ois",
                InstrumentClass::Curve,
                "trader1",
                vec![(KEY_CONTRIB_VALUE, 180000)],
            )
            .unwrap();
        assert_eq!(r1.version, 1);

        let r2 = pub1
            .contribute(
                "ACME.CURVE.RUB_OIS",
                InstrumentClass::Curve,
                "trader2",
                vec![(KEY_CONTRIB_VALUE, 185000)],
            )
            .unwrap();
        assert_eq!(r2.version, 2);

        // Drain initial ring slots.
        while consumer.pop().is_some() {}

        // Simulate restart: new publisher opens store + ring and replays latest.
        drop(pub1);
        let store2 = FileContribStore::open(&store_path).unwrap();
        let prod2 = ShmSpscProducer::open(&shm_path).unwrap();
        let mut pub2 = ContribPublisher::new(store2, prod2);
        let replayed = pub2.replay_all().unwrap();
        assert_eq!(replayed.sent, 1);

        let s_reg = consumer.pop().expect("PathReg");
        assert_eq!(s_reg.kind(), RecordKind::PathReg);
        let s_kv = consumer.pop().expect("KvUpdate");
        let kv = s_kv.as_kv_update().unwrap();
        assert_eq!(kv.key_ids[0], KEY_CONTRIB_VALUE);
        assert_eq!(kv.values[0], 185000);
        assert_eq!(kv.key_ids[1], KEY_CONTRIB_VERSION);
        assert_eq!(kv.values[1], 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    #[cfg(unix)]
    fn a_restarted_hub_gets_every_value_again() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-restart-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (path, new_path) = (dir.join("ring"), dir.join("ring.new"));
        let _old = ShmSpscConsumer::create(&path, 32, SourceId::Contrib.as_u16()).unwrap();
        let store = FileContribStore::open(dir.join("contrib.json")).unwrap();
        let mut publisher = ContribPublisher::new(store, ShmSpscProducer::open(&path).unwrap());
        let contribute = |publisher: &mut ContribPublisher<_>, name: &str, value| {
            let pairs = vec![(KEY_CONTRIB_VALUE, value)];
            publisher
                .contribute(name, InstrumentClass::Curve, "t", pairs)
                .unwrap();
        };
        contribute(&mut publisher, "ACME.CURVE.A", 1);
        assert!(!publisher.hub_restarted());

        let mut ring = ShmSpscConsumer::create(&new_path, 32, SourceId::Contrib.as_u16()).unwrap();
        fs::rename(&new_path, &path).unwrap();
        // Sent before the restart is noticed, so only the store has it.
        contribute(&mut publisher, "ACME.CURVE.B", 2);
        assert!(publisher.hub_restarted());
        assert_eq!(
            publisher
                .reattach(ShmSpscProducer::open(&path).unwrap())
                .unwrap()
                .sent,
            2
        );
        assert!(!publisher.hub_restarted());

        let mut paths = Vec::new();
        let mut values = Vec::new();
        while let Some(slot) = ring.pop() {
            if let Some(reg) = slot.as_path_reg() {
                paths.push(reg.path_str().unwrap().to_owned());
            } else if let Some(kv) = slot.as_kv_update() {
                values.push(kv.values[0]);
            }
        }
        paths.sort();
        values.sort();
        assert_eq!(paths, ["ACME.CURVE.A", "ACME.CURVE.B"]);
        assert_eq!(values, [1, 2]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_value_that_cannot_be_written_is_not_kept() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-write-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("contrib.json");
        let store = FileContribStore::open(&file).unwrap();
        let record = |path: &str, version| ContribRecord {
            path: path.to_owned(),
            class: InstrumentClass::Curve.as_u8(),
            version,
            as_of_ns: 1,
            updated_by: "t".to_owned(),
            pairs: vec![(KEY_CONTRIB_VALUE, 1)],
        };
        store.put_latest(&record("ACME.CURVE.A", 1)).unwrap();

        // A directory in place of the file makes every write fail.
        fs::remove_file(&file).unwrap();
        fs::create_dir(&file).unwrap();
        assert!(store.put_latest(&record("ACME.CURVE.A", 2)).is_err());
        assert!(store.put_latest(&record("ACME.CURVE.B", 1)).is_err());
        assert_eq!(store.list_all().unwrap(), [record("ACME.CURVE.A", 1)]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_full_ring_is_waited_for_but_not_forever() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-full-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let ring = dir.join("ring");
        let _old_hub = new_ring(&ring, 4);
        let store = FileContribStore::open(dir.join("contrib.json")).unwrap();
        let mut publisher = ContribPublisher::new(store, ShmSpscProducer::open(&ring).unwrap());
        let mut contribute = |name: &str| {
            let pairs = vec![(KEY_CONTRIB_VALUE, 5)];
            publisher.contribute(name, InstrumentClass::Curve, "t", pairs)
        };
        contribute("ACME.CURVE.A").unwrap();
        contribute("ACME.CURVE.B").unwrap();
        // Nobody empties the ring. The value is stored, but the caller learns of the problem.
        let refused = contribute("ACME.CURVE.C");
        assert!(matches!(refused, Err(ContribError::RingFull(path)) if path == "ACME.CURVE.C"));

        // More records than the new ring holds, with a hub that is a little late.
        let mut hub = new_ring(&ring, 4);
        let hub = std::thread::spawn(move || {
            let mut kinds = Vec::new();
            while kinds.len() < 6 {
                std::thread::sleep(Duration::from_millis(2));
                kinds.extend(hub.pop().map(|slot| slot.kind()));
            }
            kinds
        });
        assert_eq!(
            publisher
                .reattach(ShmSpscProducer::open(&ring).unwrap())
                .unwrap()
                .sent,
            3
        );
        let one = [RecordKind::PathReg, RecordKind::KvUpdate];
        assert_eq!(hub.join().unwrap(), [one, one, one].concat());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_stored_record_with_an_invalid_path_is_left_out() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-path-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let ring = dir.join("ring");
        let mut hub = ShmSpscConsumer::create(&ring, 32, SourceId::Contrib as u16).unwrap();
        let store = FileContribStore::open(dir.join("store.json")).unwrap();
        for path in ["ACME.RATE.A", "acme rate", "ACME.RATE.Z"] {
            let rec = ContribRecord {
                path: path.into(),
                class: InstrumentClass::Curve.as_u8(),
                version: 1,
                as_of_ns: 1,
                updated_by: "x".into(),
                pairs: vec![(KEY_CONTRIB_VALUE, 1)],
            };
            store.put_latest(&rec).unwrap();
        }
        let mut publisher = ContribPublisher::new(store, ShmSpscProducer::open(&ring).unwrap());
        let replay = publisher.replay_all().unwrap();
        assert_eq!((replay.sent, replay.skipped), (2, vec!["acme rate".into()]));
        let sent = std::iter::from_fn(|| hub.pop()).count();
        assert_eq!(sent, 4, "a registration and the values of two records");
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn private_paths_are_neither_stored_nor_published() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-private-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let ring = dir.join("ring");
        let mut hub = ShmSpscConsumer::create(&ring, 32, SourceId::Contrib.as_u16()).unwrap();
        let store = FileContribStore::open(dir.join("store.json")).unwrap();
        let mut publisher = ContribPublisher::new(store, ShmSpscProducer::open(&ring).unwrap());
        for path in [
            "PRIV.OWNER1.ACC01.CASH_USD",
            "priv.owner1.acc01.cash_usd",
            " Priv.Owner1.Acc01.Pos_X\n",
            // Read as exchange, board and symbol, but still in the private part of the tree.
            "PRIV.OWNER1.CASH",
        ] {
            let pairs = vec![(KEY_CONTRIB_VALUE, 1)];
            let refused = publisher.contribute(path, InstrumentClass::Curve, "t", pairs);
            assert!(refused.is_err(), "{path:?}: {refused:?}");
        }
        assert_eq!(publisher.store().list_all().unwrap(), []);
        assert!(hub.pop().is_none());

        // `PRIVATE.*` is for contributed values.
        let pairs = vec![(KEY_CONTRIB_VALUE, 1)];
        publisher
            .contribute("PRIVATE.CURVE.A", InstrumentClass::Curve, "t", pairs)
            .unwrap();
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_stored_private_path_is_left_out() {
        let dir = std::env::temp_dir().join(format!("hw-contrib-old-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let ring = dir.join("ring");
        let mut hub = ShmSpscConsumer::create(&ring, 32, SourceId::Contrib.as_u16()).unwrap();
        let store = FileContribStore::open(dir.join("store.json")).unwrap();
        let private = "PRIV.OWNER1.ACC01.CASH_USD";
        for path in ["ACME.RATE.A", private, "priv.owner1.acc01.cash_eur"] {
            let rec = ContribRecord {
                path: path.into(),
                class: InstrumentClass::Curve.as_u8(),
                version: 1,
                as_of_ns: 1,
                updated_by: "x".into(),
                pairs: vec![(KEY_CONTRIB_VALUE, 1)],
            };
            store.put_latest(&rec).unwrap();
        }
        let mut publisher = ContribPublisher::new(store, ShmSpscProducer::open(&ring).unwrap());
        let at_start = publisher.replay_all().unwrap();
        let mut new_hub = new_ring(&ring, 32);
        let after_restart = publisher
            .reattach(ShmSpscProducer::open(&ring).unwrap())
            .unwrap();
        for replay in [at_start, after_restart] {
            assert_eq!(replay.sent, 1);
            assert_eq!(replay.skipped, [private, "priv.owner1.acc01.cash_eur"]);
        }
        for hub in [&mut hub, &mut new_hub] {
            let paths: Vec<_> = std::iter::from_fn(|| hub.pop())
                .filter_map(|slot| Some(slot.as_path_reg()?.path_str()?.to_owned()))
                .collect();
            assert_eq!(paths, ["ACME.RATE.A"]);
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_redis_that_does_not_answer_is_an_error() {
        // It accepts connections, but nobody reads them.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("redis://{}", silent.local_addr().unwrap());
        let store = RedisContribStore::connect(&url).unwrap();
        let started = Instant::now();
        assert!(store.get_latest("ACME.RATE.A").is_err());
        assert!(started.elapsed() < REDIS_TIMEOUT * 3);
    }
}
