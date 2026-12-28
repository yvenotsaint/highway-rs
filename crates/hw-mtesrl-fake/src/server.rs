#![forbid(unsafe_code)]

//! The state behind the C functions: connections and their open tables.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread::{self, ThreadId};
use std::time::Duration;

use crate::scenario::{
    open_file, CALLS, CONNECT, HEADER_SIZE, PASSWORD, REFRESH, STRUCTURE, TRANSACTION,
};
use crate::wire;

const CONFIG: i32 = -1;
const NOT_CONNECTED: i32 = -5;
const TRADING_SYSTEM: i32 = -8;
const REFRESH_STARTED: i32 = -11;
const REFRESH_NOT_STARTED: i32 = -12;
const BAD_HANDLE: i32 = -14;
const REJECTED: i32 = -18;
const WRONG_THREAD: i32 = -33;
/// Written over a reply once it is no longer valid.
const GARBAGE: u8 = 0xDB;

/// Code and data of a reply file.
struct Answer {
    code: i32,
    delay: Duration,
    cut: usize,
    data: Vec<u8>,
}

impl Answer {
    fn read(path: &Path) -> Option<Self> {
        let file = fs::read(path).ok()?;
        let (header, data) = file.split_at_checked(HEADER_SIZE)?;
        let mut header = Input(header);
        Some(Self {
            code: header.int()?,
            delay: Duration::from_millis(u64::try_from(header.int()?).ok()?),
            cut: usize::try_from(header.int()?).ok()?,
            data: data.to_vec(),
        })
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(taken)
    }

    fn int(&mut self) -> Option<i32> {
        Some(i32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn string(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.int()?).ok()?;
        self.take(len)
    }
}

pub(crate) struct Session {
    folder: PathBuf,
    thread: ThreadId,
    lost: bool,
    /// Name and parameters. The position is the handle.
    tables: Vec<Option<(String, String)>>,
    /// Handles and references of the refresh that is being prepared.
    adding: Vec<(usize, i32)>,
    /// The last reply: the length, then the data.
    pub(crate) reply: Vec<u8>,
}

impl Session {
    /// Log in with `params`. The error has the text of the server.
    pub(crate) fn connect(params: &str) -> Result<Self, (i32, String)> {
        let folder = params
            .lines()
            .find_map(|line| line.strip_prefix("LOGFOLDER="))
            .ok_or((CONFIG, "no LOGFOLDER".to_string()))?;
        let folder = PathBuf::from(folder);
        log(&folder, "connect");
        if let Some(refusal) = next_file(&folder, CONNECT) {
            if refusal.code != 0 {
                let text = String::from_utf8_lossy(&refusal.data).into_owned();
                return Err((refusal.code, text));
            }
        }
        let given = params
            .lines()
            .find_map(|line| line.strip_prefix("PASSWORD="));
        if let Ok(expected) = fs::read_to_string(folder.join(PASSWORD)) {
            if given != Some(expected.as_str()) {
                return Err((TRADING_SYSTEM, "(207) Invalid password".into()));
            }
        }
        Ok(Self {
            folder,
            thread: thread::current().id(),
            lost: false,
            tables: Vec::new(),
            adding: Vec::new(),
            reply: Vec::new(),
        })
    }

    pub(crate) fn folder(&self) -> &Path {
        &self.folder
    }

    pub(crate) fn disconnect(&self) -> i32 {
        log(&self.folder, "disconnect");
        self.check_thread()
    }

    pub(crate) fn structure(&mut self) -> i32 {
        self.answer("structure", |session| {
            Answer::read(&session.folder.join(STRUCTURE))
        })
    }

    /// Code and text of the answer to a transaction. The list of calls has no parameters,
    /// because they are passwords.
    pub(crate) fn transaction(&mut self, name: &str, params: &str) -> (i32, String) {
        log(&self.folder, &format!("transaction {name}"));
        let ready = self.check_ready();
        if ready != 0 {
            return (ready, String::new());
        }
        if let Some(refusal) = next_file(&self.folder, TRANSACTION) {
            let text = String::from_utf8_lossy(&refusal.data).into_owned();
            return (refusal.code, text);
        }
        let file = self.folder.join(PASSWORD);
        let Some((current, new)) = params.split_at_checked(10) else {
            return (TRADING_SYSTEM, "wrong length".into());
        };
        let is_known = name == "CHANGE_PASSWORD" && new.len() == 10;
        let is_right = fs::read_to_string(&file).is_ok_and(|text| text == current.trim_end());
        if !is_known || !is_right {
            return (REJECTED, "(208) Wrong current password".into());
        }
        match fs::write(file, new.trim_end()) {
            Ok(()) => (0, "(209) Password changed".into()),
            Err(error) => (TRADING_SYSTEM, error.to_string()),
        }
    }

    /// Whether all rows are wanted at once only shows in the list of calls.
    pub(crate) fn open(&mut self, table: String, params: String, complete: bool) -> i32 {
        let parts = if complete { "" } else { " in parts" };
        let call = format!("open {table} [{params}]{parts}");
        let file = open_file(&table, &params);
        let code = self.answer(&call, |session| Answer::read(&session.folder.join(file)));
        if code < 0 {
            return code;
        }
        self.tables.push(Some((table, params)));
        i32::try_from(self.tables.len().saturating_sub(1)).unwrap_or(BAD_HANDLE)
    }

    pub(crate) fn add(&mut self, handle: i32, reference: i32) -> i32 {
        let code = self.check_thread();
        if code != 0 {
            return code;
        }
        match self.known(handle) {
            Some(index) => {
                self.adding.push((index, reference));
                0
            }
            None => BAD_HANDLE,
        }
    }

    pub(crate) fn refresh(&mut self) -> i32 {
        let adding = std::mem::take(&mut self.adding);
        if adding.is_empty() {
            return REFRESH_NOT_STARTED;
        }
        self.answer("refresh", |session| {
            let nothing = Answer {
                code: 0,
                delay: Duration::ZERO,
                cut: 0,
                data: vec![0; 4],
            };
            let mut answer = next_file(&session.folder, REFRESH).unwrap_or(nothing);
            thread::sleep(answer.delay);
            if answer.code != 0 {
                session.lost = true;
                return Some(answer);
            }
            answer.data = session.with_references(&answer.data, &adding)?;
            let keep = answer.data.len().saturating_sub(answer.cut);
            answer.data.truncate(keep);
            Some(answer)
        })
    }

    pub(crate) fn close(&mut self, handle: i32) -> i32 {
        log(&self.folder, "close");
        let code = self.check_ready();
        if code != 0 {
            return code;
        }
        let index = self.known(handle);
        match index.and_then(|index| self.tables.get_mut(index)) {
            Some(table) => {
                *table = None;
                0
            }
            None => BAD_HANDLE,
        }
    }

    /// Put the references of this refresh into a prepared reply.
    fn with_references(&self, prepared: &[u8], adding: &[(usize, i32)]) -> Option<Vec<u8>> {
        let mut input = Input(prepared);
        let count = input.int()?;
        let mut out = Vec::new();
        wire::int32(&mut out, count);
        for _ in 0..count {
            let table = String::from_utf8_lossy(input.string()?);
            let params = String::from_utf8_lossy(input.string()?);
            let block = input.string()?;
            let reference = adding.iter().find_map(|(index, reference)| {
                let (open, with) = self.tables.get(*index)?.as_ref()?;
                (*open == table && *with == params).then_some(*reference)
            })?;
            wire::int32(&mut out, reference);
            out.extend(block);
        }
        Some(out)
    }

    /// Run one call that has a reply. `None` from `find` is a refusal of the server.
    fn answer(&mut self, call: &str, find: impl FnOnce(&mut Self) -> Option<Answer>) -> i32 {
        log(&self.folder, call);
        let ready = self.check_ready();
        if ready != 0 {
            return ready;
        }
        let answer = find(self).unwrap_or_else(|| Answer {
            code: TRADING_SYSTEM,
            delay: Duration::ZERO,
            cut: 0,
            data: b"the scenario has no such reply".to_vec(),
        });
        self.set_reply(&answer.data);
        answer.code
    }

    fn set_reply(&mut self, data: &[u8]) {
        self.reply.fill(GARBAGE);
        let mut reply = Vec::new();
        wire::string(&mut reply, data);
        // The old memory is kept, so reading it finds the garbage and is not undefined.
        std::mem::swap(&mut self.reply, &mut reply);
        Vec::leak(reply);
    }

    fn known(&self, handle: i32) -> Option<usize> {
        let index = usize::try_from(handle).ok()?;
        self.tables.get(index)?.as_ref().map(|_| index)
    }

    fn check_thread(&self) -> i32 {
        if self.thread != thread::current().id() {
            WRONG_THREAD
        } else if self.lost {
            NOT_CONNECTED
        } else {
            0
        }
    }

    fn check_ready(&self) -> i32 {
        match self.check_thread() {
            0 if !self.adding.is_empty() => REFRESH_STARTED,
            code => code,
        }
    }
}

/// Take the oldest waiting file that starts with `prefix`.
fn next_file(folder: &Path, prefix: &str) -> Option<Answer> {
    let name = fs::read_dir(folder)
        .ok()?
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name.starts_with(prefix))
        .min()?;
    let path = folder.join(name);
    let answer = Answer::read(&path)?;
    fs::remove_file(path).ok()?;
    Some(answer)
}

/// Add a line to the list of calls. A test that misses it fails, so errors need no report.
fn log(folder: &Path, call: &str) {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(folder.join(CALLS));
    if let Ok(mut file) = file {
        drop(writeln!(file, "{call}"));
    }
}
