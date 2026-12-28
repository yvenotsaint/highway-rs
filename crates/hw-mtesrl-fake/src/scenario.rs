#![forbid(unsafe_code)]

//! What the stand-in will answer, kept in files so that a test can change it while the
//! program under test runs in another process.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::wire::{self, Row, Table};

pub(crate) const STRUCTURE: &str = "structure";
pub(crate) const CONNECT: &str = "connect-";
pub(crate) const REFRESH: &str = "refresh-";
pub(crate) const TRANSACTION: &str = "transaction-";
/// The password that counts, once a scenario or a change has set it.
pub(crate) const PASSWORD: &str = "password.txt";
pub(crate) const CALLS: &str = "calls.txt";
/// Result code, milliseconds to wait, bytes to cut off.
pub(crate) const HEADER_SIZE: usize = 12;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// The `cdylib` of this crate, as Cargo has built it for the running test.
///
/// # Errors
///
/// `NotFound` when neither of Cargo's layouts of the build folder has it.
pub fn library_path() -> io::Result<PathBuf> {
    find_library(&std::env::current_exe()?)
}

/// Older versions of Cargo keep the library beside the test. Newer ones give each package a
/// folder of its own, `build/<package>/<hash>/<leaf>`, with the same `<leaf>` for both.
fn find_library(test: &Path) -> io::Result<PathBuf> {
    let prefix = std::env::consts::DLL_PREFIX;
    let suffix = std::env::consts::DLL_SUFFIX;
    let name = format!("{prefix}hw_mtesrl_fake{suffix}");
    let missing = || io::Error::new(io::ErrorKind::NotFound, format!("{name} is not built"));
    let folder = test.parent().ok_or_else(missing)?;
    let beside = folder.join(&name);
    if beside.is_file() {
        return Ok(beside);
    }
    let leaf = folder.file_name().ok_or_else(missing)?;
    let build = folder.ancestors().nth(3).ok_or_else(missing)?;
    let mut newest = None;
    let builds = fs::read_dir(build.join(env!("CARGO_PKG_NAME"))).map_err(|_| missing())?;
    for hash in builds {
        let library = hash?.path().join(leaf).join(&name);
        // Other settings leave other builds behind; the last one belongs to this run.
        if let Ok(modified) = library.metadata().and_then(|data| data.modified()) {
            newest = newest.max(Some((modified, library)));
        }
    }
    newest.map(|(_, library)| library).ok_or_else(missing)
}

/// Name of the file that answers the opening of `table` with `params`.
pub(crate) fn open_file(table: &str, params: &str) -> String {
    format!("open-{table}-{}", params.replace(' ', "_"))
}

/// The reply to one refresh.
#[derive(Debug, Clone, Default)]
pub struct Refresh {
    code: i32,
    delay: Duration,
    cut: i32,
    tables: Vec<(String, String, Vec<Row>)>,
}

impl Refresh {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// New rows of a table that was opened with `params`.
    #[must_use]
    pub fn table(mut self, table: &Table, params: &str, rows: &[Row]) -> Self {
        let entry = (table.name.clone(), params.to_string(), rows.to_vec());
        self.tables.push(entry);
        self
    }

    /// Leave out the last `bytes` of the reply.
    #[must_use]
    pub fn cut(mut self, bytes: i32) -> Self {
        self.cut = bytes;
        self
    }

    /// Answer only after this time.
    #[must_use]
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Fail with this code. The connection is lost then.
    #[must_use]
    pub fn fail(mut self, code: i32) -> Self {
        self.code = code;
        self
    }

    fn encode(&self) -> Vec<u8> {
        let delay = i32::try_from(self.delay.as_millis()).unwrap_or(i32::MAX);
        let mut out = header(self.code, delay, self.cut);
        wire::size(&mut out, self.tables.len());
        for (table, params, rows) in &self.tables {
            wire::string(&mut out, table.as_bytes());
            wire::string(&mut out, params.as_bytes());
            wire::string(&mut out, &wire::rows(rows));
        }
        out
    }
}

fn header(code: i32, delay_ms: i32, cut: i32) -> Vec<u8> {
    let mut out = Vec::new();
    for value in [code, delay_ms, cut] {
        wire::int32(&mut out, value);
    }
    out
}

/// A folder with the replies of one server. Dropping it deletes the folder.
#[derive(Debug)]
pub struct Scenario {
    folder: PathBuf,
}

impl Scenario {
    /// A server that knows `tables`. They cannot be opened before [`Self::open`].
    pub fn new(name: &str, tables: &[Table]) -> io::Result<Self> {
        let folder = std::env::temp_dir().join(format!("hw-mtesrl-{name}-{}", std::process::id()));
        fs::create_dir_all(&folder)?;
        let scenario = Self { folder };
        let mut reply = header(0, 0, 0);
        reply.extend(wire::structure(tables));
        scenario.write(STRUCTURE, &reply)?;
        Ok(scenario)
    }

    #[must_use]
    pub fn folder(&self) -> &Path {
        &self.folder
    }

    /// Answer the opening of `table` with these rows, every time.
    pub fn open(&self, table: &Table, params: &str, rows: &[Row]) -> io::Result<()> {
        self.open_raw(table, params, 0, &wire::opened(rows))
    }

    /// Answer the opening of `table` with a code and any bytes.
    pub fn open_raw(&self, table: &Table, params: &str, code: i32, data: &[u8]) -> io::Result<()> {
        let mut reply = header(code, 0, 0);
        reply.extend(data);
        self.write(&open_file(&table.name, params), &reply)
    }

    /// Refuse the next connect that has no answer yet.
    pub fn refuse_connect(&self, code: i32, text: &str) -> io::Result<()> {
        let mut reply = header(code, 0, 0);
        reply.extend(text.as_bytes());
        self.write_next(CONNECT, &reply)
    }

    /// Answer the next refresh that has no answer yet. Without one, nothing has changed.
    pub fn refresh(&self, refresh: &Refresh) -> io::Result<()> {
        self.write_next(REFRESH, &refresh.encode())
    }

    /// Describe the change of the password, and accept only `password` from now on.
    pub fn allow_password_change(&self, tables: &[Table], password: &str) -> io::Result<()> {
        let change = wire::table("CHANGE_PASSWORD", 0)
            .param(wire::char("CURRENTPW", 10))
            .param(wire::char("NEWPW", 10));
        let mut reply = header(0, 0, 0);
        reply.extend(wire::structure_with(tables, &[change]));
        self.write(STRUCTURE, &reply)?;
        self.write(PASSWORD, password.as_bytes())
    }

    /// Fail the next transaction that has no answer yet, and change nothing.
    pub fn refuse_transaction(&self, code: i32, text: &str) -> io::Result<()> {
        let mut reply = header(code, 0, 0);
        reply.extend(text.as_bytes());
        self.write_next(TRANSACTION, &reply)
    }

    /// The password that counts now.
    pub fn password(&self) -> io::Result<String> {
        fs::read_to_string(self.folder.join(PASSWORD))
    }

    /// All calls so far, in order.
    pub fn calls(&self) -> io::Result<Vec<String>> {
        match fs::read_to_string(self.folder.join(CALLS)) {
            Ok(text) => Ok(text.lines().map(str::to_string).collect()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// The files are answered in the order of their numbers.
    fn write_next(&self, prefix: &str, reply: &[u8]) -> io::Result<()> {
        // ORDERING: only the numbers must differ; no other data goes with them.
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        self.write(&format!("{prefix}{number:08}"), reply)
    }

    /// Write the whole file at once, so that the program never sees half of it.
    fn write(&self, name: &str, reply: &[u8]) -> io::Result<()> {
        let draft = self.folder.join("draft");
        fs::write(&draft, reply)?;
        fs::rename(draft, self.folder.join(name))
    }
}

impl Drop for Scenario {
    fn drop(&mut self) {
        // Nothing depends on the folder any more, and the system clears its temporary files.
        drop(fs::remove_dir_all(&self.folder));
    }
}
