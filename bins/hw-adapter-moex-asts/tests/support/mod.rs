//! A whole adapter program between a stand-in for the exchange's library and a stand-in for
//! `hw-core`.

use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use hw_lvc::{KvRecord, Lvc, OrderBook};
use hw_mtesrl_fake::wire::Table;
use hw_mtesrl_fake::{library_path, Scenario};
use hw_ring::ShmSpscConsumer;
use hw_types::keys::{KeyId, KEY_COUNT, KEY_UPDATE_NO};
use hw_types::{BusSlot, InstrumentClass, RecordKind, SourceStatus};

const LIMIT: Duration = Duration::from_secs(20);
const CAPACITY: usize = 1024;
const INSTRUMENTS: usize = 2048;

/// Reads the ring like `hw-core` and keeps the state in the same store.
pub struct Hub {
    path: PathBuf,
    source_id: u16,
    ring: ShmSpscConsumer,
    state: Arc<Lvc>,
    pub ids: HashMap<String, u32>,
    pub classes: HashMap<String, InstrumentClass>,
    /// Marks for the whole source, in order.
    pub marks: Vec<SourceStatus>,
    /// Every record since the last start.
    pub records: Vec<BusSlot>,
}

impl Hub {
    pub fn new(folder: &Path, source_id: u16) -> Self {
        let path = folder.join("in.ring");
        // As `hw-core` does it: the program never sees a half-made ring.
        let new = folder.join("in.ring.new");
        let ring = ShmSpscConsumer::create(&new, CAPACITY, source_id).unwrap();
        fs::rename(new, &path).unwrap();
        Self {
            ring,
            path,
            source_id,
            state: Lvc::new(INSTRUMENTS),
            ids: HashMap::new(),
            classes: HashMap::new(),
            marks: Vec::new(),
            records: Vec::new(),
        }
    }

    /// Start again with nothing, like `hw-core` without its snapshot.
    pub fn restart(&mut self) {
        let folder = self.path.parent().unwrap().to_path_buf();
        *self = Self::new(&folder, self.source_id);
    }

    pub fn drain(&mut self) {
        while let Some(slot) = self.ring.pop() {
            assert_eq!(slot.hdr.source, self.source_id);
            match slot.kind() {
                RecordKind::PathReg => {
                    let reg = slot.as_path_reg().unwrap();
                    let path = reg.path_str().unwrap().to_string();
                    let class = InstrumentClass::from_u8(reg.class);
                    self.classes.insert(path.clone(), class);
                    self.ids.insert(path, slot.hdr.inst);
                }
                RecordKind::Status if slot.as_status().unwrap().scope == 0 => {
                    let status = slot.as_status().unwrap().status;
                    self.marks.push(SourceStatus::from_u8(status));
                }
                _ => {
                    assert!(self.ids.values().any(|id| *id == slot.hdr.inst));
                    self.state.apply(&slot);
                    self.check_account(slot.hdr.inst);
                }
            }
            self.records.push(slot);
        }
    }

    /// When an account is at rest, its record must count exactly the holdings that a client sees
    /// as up to date.
    fn check_account(&self, id: u32) {
        let is_live = |record: &KvRecord| {
            record.populated_mask() != 0
                && record.source_status() != SourceStatus::Stale
                && !record.is_closed()
        };
        let path = self.ids.iter().find(|(_, other)| **other == id);
        let account = path.and_then(|(path, _)| path.strip_suffix("ACCOUNT"));
        let Some((account, record)) = account.zip(self.state.read(id)) else {
            return;
        };
        let number = record.get_slot(KEY_UPDATE_NO).unwrap_or(1);
        if number % 2 == 0 && is_live(&record) {
            let holdings = self
                .ids
                .iter()
                .filter(|(path, other)| path.starts_with(account) && **other != id);
            let live = holdings.filter(|(_, id)| is_live(&self.state.read(**id).unwrap()));
            let live = i64::try_from(live.count()).unwrap();
            assert_eq!(record.get_slot(KEY_COUNT), Some(live), "{account}");
        }
    }

    pub fn value(&self, path: &str, key: KeyId) -> Option<i64> {
        self.state.read(*self.ids.get(path)?)?.get_slot(key)
    }

    pub fn is_stale(&self, path: &str) -> bool {
        let record = self.state.read(self.ids[path]).unwrap();
        record.status == SourceStatus::Stale.as_u8()
    }

    /// `(price, quantity)` of both sides, best first.
    pub fn book(&self, path: &str) -> Option<[Vec<(i64, i64)>; 2]> {
        let book: OrderBook = self.state.read_book(*self.ids.get(path)?)?;
        let side =
            |levels: &[hw_lvc::PriceLevel]| levels.iter().map(|l| (l.price, l.qty)).collect();
        Some([side(book.bid_slice()), side(book.ask_slice())])
    }

    pub fn heartbeat(&self) -> u64 {
        self.ring.last_heartbeat_ns()
    }

    /// Read the ring until `done`.
    pub fn wait(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        let started = Instant::now();
        loop {
            self.drain();
            if done(self) {
                return;
            }
            assert!(
                started.elapsed() < LIMIT,
                "waited in vain for {what}: {:?}",
                self.marks
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// The exchange, `hw-core` and the program between them.
pub struct Stage {
    pub exchange: Scenario,
    pub hub: Hub,
    program: Child,
}

impl Stage {
    /// Start `program` with `config` after the login settings. `prepare` fills the tables.
    pub fn start(
        name: &str,
        program: &str,
        source_id: u16,
        config: &str,
        tables: &[Table],
        prepare: impl Fn(&Scenario),
    ) -> Self {
        let exchange = Scenario::new(name, tables).unwrap();
        prepare(&exchange);
        let folder = exchange.folder().to_path_buf();
        let hub = Hub::new(&folder, source_id);
        let file = folder.join("config.toml");
        fs::write(&file, format!("{}\n{config}", login(&folder))).unwrap();
        let program = Command::new(program)
            .arg("--config")
            .arg(file)
            .arg("--shm-path")
            .arg(folder.join("in.ring"))
            .arg("--source-id")
            .arg(source_id.to_string())
            .env("HW_TEST_PASSWORD", "example")
            .stderr(File::create(folder.join("log.txt")).unwrap())
            .spawn()
            .unwrap();
        Self {
            exchange,
            hub,
            program,
        }
    }

    pub fn log(&self) -> String {
        fs::read_to_string(self.exchange.folder().join("log.txt")).unwrap()
    }

    /// How often the program has made this call.
    pub fn count(&self, call: &str) -> usize {
        let calls = self.exchange.calls().unwrap();
        calls.iter().filter(|c| c.starts_with(call)).count()
    }

    /// Ask the program to end, as a supervisor does, and wait for it.
    #[cfg(unix)]
    pub fn stop(&mut self) {
        let id = self.program.id().to_string();
        assert!(Command::new("kill").arg(id).status().unwrap().success());
        assert!(self.program.wait().unwrap().success(), "{}", self.log());
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if self.program.try_wait().is_ok_and(|ended| ended.is_none()) {
            self.program.kill().unwrap();
            self.program.wait().unwrap();
        }
    }
}

/// Run `program` on a file with rows instead of the exchange, until it ends.
pub fn replay(name: &str, program: &str, config: Option<&str>, lines: &str) -> Hub {
    let folder = std::env::temp_dir().join(format!("hw-asts-{name}-{}", std::process::id()));
    fs::create_dir_all(&folder).unwrap();
    let mut hub = Hub::new(&folder, 100);
    let file = folder.join("rows.jsonl");
    fs::write(&file, lines).unwrap();
    let mut command = Command::new(program);
    command
        .arg("--replay")
        .arg(file)
        .args(["--source-id", "100"]);
    command.arg("--shm-path").arg(folder.join("in.ring"));
    if let Some(config) = config {
        let file = folder.join("config.toml");
        fs::write(&file, config).unwrap();
        command.arg("--config").arg(file);
    }
    assert!(command.status().unwrap().success());
    hub.drain();
    fs::remove_dir_all(folder).unwrap();
    hub
}

fn login(folder: &Path) -> String {
    format!(
        "[session]
        library = '{}'
        user = 'EXAMPLE'
        password_env = 'HW_TEST_PASSWORD'
        refresh_ms = 20
        reconnect_min_ms = 50
        reconnect_max_ms = 200
        params = {{ LOGFOLDER = '{}' }}",
        library_path().unwrap().display(),
        folder.display()
    )
}
