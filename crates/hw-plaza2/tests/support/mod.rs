//! A whole adapter program between a made-up exchange and a stand-in for `hw-core`. Shared by
//! the tests of both programs. All values are invented.

#[path = "../../../hw-cgate/tests/fake/mod.rs"]
pub mod fake;

use std::collections::BTreeMap;
use std::fs::File;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fake::{hex, Script, PATIENCE};
use hw_lvc::{InstrumentRegistry, KvRecord, Lvc};
use hw_plaza2::replay::{encode, scheme, TableSpec};
use hw_ring::ShmSpscConsumer;
use hw_types::keys::{KEY_COUNT, KEY_UPDATE_NO};
use hw_types::{InstrumentClass, KeyId, RecordKind, SourceId, SourceStatus, TradePayload};
use serde_json::{json, Value};

pub const CONTRACTS: &str = "FORTS_REFDATA_REPL";

/// Name and fields of a table: `"name type, name type"`.
pub type Fields<'a> = (&'a str, &'a str);

const KEYS: &str = "replID i8, replRev i8, replAct i8, ";

pub const CONTRACT_TABLES: [Fields<'static>; 4] = [
    (
        "fut_sess_contents",
        "sess_id i4, isin_id i4, short_isin c25, name c75, roundto i4, min_step d16.5, step_price d16.5, \
         lot_volume i4, buy_deposit d16.2, limit_up d16.5, limit_down d16.5, \
         settlement_price_open d16.5, settlement_price d16.5, settlement_price_clr d16.5, \
         last_trade_date t, state i4",
    ),
    (
        "opt_sess_contents",
        "sess_id i4, isin_id i4, short_isin c25, option_series_id i4, put i1, strike d16.5, \
         roundto i4, settlement_price_open d16.5, settlement_price d16.5, \
         settlement_price_clr d16.5, last_trade_date t, state i4",
    ),
    (
        "sess_option_series",
        "sess_id i4, series_id i4, min_step d16.5, step_price d16.5, lot_volume i4",
    ),
    (
        "fut_instruments",
        "isin_id i4, short_isin c25, roundto i4, min_step d16.5, step_price d16.5, \
         lot_volume i4, settlement_price_open d16.5, settlement_price d16.5, last_trade_date t",
    ),
];

/// A future for the table `fut_sess_contents`.
pub fn future(isin_id: i64, session: i64, code: &str) -> Value {
    json!({
        "sess_id": session, "isin_id": isin_id, "short_isin": code, "roundto": 1,
        "min_step": "0.50000", "step_price": "6.25000", "lot_volume": 10,
        "buy_deposit": "1500.25", "limit_up": "110.00000", "limit_down": "90.00000",
        "settlement_price_open": "100.50000", "last_trade_date": "2031-03-20T18:45:00.000",
        "state": 1,
    })
}

/// The exchange's side: what the fake library plays.
pub struct Exchange {
    pub script: Script,
    schemes: BTreeMap<String, hw_cgate::Scheme>,
    marks: usize,
}

impl Exchange {
    pub fn new(name: &str) -> Self {
        Self {
            script: Script::new(name),
            schemes: BTreeMap::new(),
            marks: 0,
        }
    }

    /// Give `stream` these tables from its next opening on.
    pub fn define(&mut self, stream: &str, tables: &[Fields<'_>]) {
        let field = |text: &str| {
            let (name, kind) = text.trim().split_once(' ').unwrap();
            (name.to_owned(), kind.to_owned())
        };
        let table = |(name, fields): &Fields<'_>| TableSpec {
            name: (*name).into(),
            fields: format!("{KEYS}{fields}").split(',').map(field).collect(),
        };
        let specs: Vec<TableSpec> = tables.iter().map(table).collect();
        let scheme = scheme(&specs).unwrap();
        let mut lines = format!("scheme {stream} {}\n", scheme.tables.len());
        for table in &scheme.tables {
            let (name, size, count) = (&table.name, table.size, table.fields.len());
            lines += &format!("table {name} {size} {count}\n");
            for field in &table.fields {
                let (name, kind) = (&field.name, &field.type_code);
                lines += &format!("field {name} {kind} {} {}\n", field.offset, field.size);
            }
        }
        self.script.play(&lines);
        self.schemes.insert(stream.into(), scheme);
    }

    pub fn message(&mut self, stream: &str, kind: &str, data: &[u8]) {
        let line = format!("msg {stream} {kind} {}\n", hex(data));
        self.script.play(&line);
    }

    /// Wait until the program has asked `times` times for `stream`, then open it. Returns
    /// what it asked for.
    pub fn open(&mut self, stream: &str, times: usize) -> String {
        let request = format!("lsn_open {stream} ");
        self.script.wait_for(&request, times);
        self.script.play(&format!("open {stream}\n"));
        let log = self.script.log();
        let requests: Vec<_> = log
            .lines()
            .filter_map(|l| l.strip_prefix(&request))
            .collect();
        requests[times - 1].into()
    }

    pub fn begin(&mut self, stream: &str) {
        self.message(stream, "200", &[]);
    }

    pub fn commit(&mut self, stream: &str) {
        self.message(stream, "210", &[]);
    }

    pub fn online(&mut self, stream: &str) {
        self.message(stream, "1112", &[]);
    }

    pub fn life_number(&mut self, stream: &str, number: u8) {
        self.message(stream, "1110", &[number, 0, 0, 0, 0, 0, 0, 0]);
    }

    /// Rows of `table` below `revision` are gone.
    pub fn clear(&mut self, stream: &str, table: &str, revision: i64) {
        let (index, _) = self.schemes[stream].table(table).unwrap();
        let mut data = u32::try_from(index).unwrap().to_le_bytes().to_vec();
        data.extend(revision.to_le_bytes());
        data.extend([0; 4]);
        self.message(stream, "1111", &data);
    }

    /// The row `id` as of `revision`. `replAct` says whether it is deleted.
    pub fn row(&mut self, stream: &str, table: &str, (id, revision): (i64, i64), values: Value) {
        let Value::Object(mut values) = values else {
            panic!("a row must be an object")
        };
        values.insert("replID".into(), id.into());
        values.insert("replRev".into(), revision.into());
        values.entry("replAct").or_insert(0.into());
        let (index, table) = self.schemes[stream].table(table).unwrap();
        let (nulls, body) = encode(table, &values).unwrap();
        let (nulls, body) = (hex(&nulls), hex(&body));
        self.script
            .play(&format!("row {stream} {index} {revision} {nulls} {body}\n"));
    }

    /// A transaction with these rows of one table.
    pub fn rows(&mut self, stream: &str, table: &str, rows: &[((i64, i64), Value)]) {
        self.begin(stream);
        for (key, values) in rows {
            self.row(stream, table, *key, values.clone());
        }
        self.commit(stream);
    }

    /// Wait until the program has done everything that follows from the script so far.
    pub fn sync(&mut self) {
        // A mark ends its call, so the second one is played in a later call. In between, the
        // program has dealt with the first call.
        for _ in 0..2 {
            self.marks += 1;
            let mark = format!("mark {}.", self.marks);
            self.script.play(&format!("{mark}\n"));
            self.script.wait_for(&mark, 1);
        }
    }
}

/// The part of `hw-core` that reads the ring, with the real store behind it.
pub struct Hub {
    path: PathBuf,
    source_id: u16,
    pub ring: ShmSpscConsumer,
    ids: BTreeMap<u32, u32>,
    pub registry: Arc<InstrumentRegistry>,
    pub lvc: Arc<Lvc>,
    /// States of the whole source, in order.
    pub source_states: Vec<SourceStatus>,
    /// The kinds of holdings that the last full load has vouched for.
    pub complete: u64,
    /// How many records came since the last [`Hub::pump`] with this set to 0.
    pub records: usize,
    /// The trades, with their instruments' paths.
    pub trades: Vec<(String, TradePayload)>,
}

impl Hub {
    pub fn new(path: PathBuf, source_id: u16) -> Self {
        Self {
            ring: ShmSpscConsumer::create(&path, 4096, source_id).unwrap(),
            path,
            source_id,
            ids: BTreeMap::new(),
            registry: InstrumentRegistry::new(1000),
            lvc: Lvc::new(1000),
            source_states: Vec::new(),
            complete: 0,
            records: 0,
            trades: Vec::new(),
        }
    }

    /// A new `hw-core` that knows nothing, with a new ring in place of the old one.
    pub fn restart(&mut self) {
        let path = self.path.clone();
        let next = path.with_extension("next");
        *self = Self::new(next.clone(), self.source_id);
        std::fs::rename(&next, &path).unwrap();
        self.path = path;
    }

    /// Take in everything that is in the ring.
    pub fn pump(&mut self) {
        while let Some(mut slot) = self.ring.pop() {
            self.records += 1;
            assert_eq!(slot.hdr.source, self.source_id);
            if let Some(registration) = slot.as_path_reg() {
                let path = registration.path_str().unwrap();
                let class = InstrumentClass::from_u8(registration.class);
                let id = self
                    .registry
                    .get_or_register(path, SourceId::Unknown, class);
                self.ids.insert(slot.hdr.inst, id.expect(path));
                continue;
            }
            let status = slot.as_status().filter(|status| status.scope == 0);
            if let Some(status) = status {
                if status.status == SourceStatus::ResyncEnd.as_u8() {
                    self.complete = status.detail;
                }
                self.source_states
                    .push(SourceStatus::from_u8(status.status));
                continue;
            }
            slot.hdr.inst = self.ids[&slot.hdr.inst];
            if let Some(names) = slot.as_names() {
                let is_new = self.registry.set_names(slot.hdr.inst, names);
                assert!(is_new, "names are sent only once");
                continue;
            }
            assert_ne!(slot.kind(), RecordKind::Empty);
            if let Some(trade) = slot.as_trade() {
                let meta = self.registry.meta_for(slot.hdr.inst).unwrap();
                self.trades.push((meta.path.to_string(), trade));
            }
            self.lvc.apply(&slot);
            self.check_account(slot.hdr.inst);
        }
    }

    /// When an account is at rest, its record must count exactly the holdings that a client sees
    /// as up to date.
    fn check_account(&self, id: u32) {
        let meta = self.registry.meta_for(id).unwrap();
        let record = self.lvc.read(id).unwrap();
        let is_live = |record: &KvRecord| {
            record.populated_mask() != 0
                && record.source_status() != SourceStatus::Stale
                && !record.is_closed()
        };
        let number = record.get_slot(KEY_UPDATE_NO).unwrap_or(1);
        let Some(account) = meta.path.strip_suffix("ACCOUNT") else {
            return;
        };
        if number % 2 == 0 && is_live(&record) {
            let all = self.registry.match_pattern(&format!("{account}*"));
            let holdings = all.into_iter().filter(|other| *other != id);
            let live = holdings.filter(|id| is_live(&self.lvc.read(*id).unwrap()));
            let live = i64::try_from(live.count()).unwrap();
            assert_eq!(record.get_slot(KEY_COUNT), Some(live), "{}", meta.path);
        }
    }

    /// Take in records until `done`.
    pub fn wait(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        let start = Instant::now();
        loop {
            self.pump();
            if done(self) {
                return;
            }
            assert!(start.elapsed() < PATIENCE, "waited in vain: {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    pub fn value(&self, path: &str, key: KeyId) -> Option<i64> {
        self.lvc.read(self.registry.resolve(path)?)?.get_slot(key)
    }

    /// `None` if nothing is known about `path`.
    pub fn status(&self, path: &str) -> Option<SourceStatus> {
        let record = self.lvc.read(self.registry.resolve(path)?)?;
        Some(SourceStatus::from_u8(record.status))
    }

    pub fn is_online(&self, path: &str) -> bool {
        self.status(path) == Some(SourceStatus::Online)
    }

    pub fn is_stale(&self, path: &str) -> bool {
        self.status(path) == Some(SourceStatus::Stale)
    }
}

/// The adapter as a process of its own.
pub struct Program {
    process: Child,
    log: PathBuf,
}

impl Program {
    /// `config` lacks the library and connection. They are added here.
    pub fn start(binary: &str, exchange: &Exchange, config: &str) -> Self {
        let dir = &exchange.script.dir;
        let library = fake::library().display();
        let environment = exchange.script.settings();
        let config = format!(
            "{config}\n[cgate]\nlibrary = \"{library}\"\nenvironment = \"{environment}\"\n\
             connection = \"p2tcp://127.0.0.1:1;app_name=test\"\n\
             retry_min_ms = 10\nretry_max_ms = 80\n"
        );
        std::fs::write(dir.join("config.toml"), config).unwrap();
        let log = dir.join("stderr");
        let process = Command::new(binary)
            .arg("--config")
            .arg(dir.join("config.toml"))
            .stdin(Stdio::null())
            .stderr(File::create(&log).unwrap())
            .spawn()
            .unwrap();
        Self { process, log }
    }

    pub fn stderr(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// End it as an operator does, and wait. It must end by itself and without an error.
    pub fn stop(mut self) {
        let id = self.process.id().to_string();
        assert!(Command::new("kill").arg(&id).status().unwrap().success());
        let start = Instant::now();
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                assert!(status.success(), "{status}: {}", self.stderr());
                return;
            }
            assert!(start.elapsed() < PATIENCE, "it does not stop");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("--- the program said:\n{}", self.stderr());
        }
        // An error means that it has already ended.
        drop(self.process.kill());
        drop(self.process.wait());
    }
}
