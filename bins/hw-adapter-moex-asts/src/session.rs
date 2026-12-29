#![forbid(unsafe_code)]

//! The session with the exchange: log in, load all tables, then ask for changes.
//!
//! A session is never repaired. Any error ends it, everything becomes stale, and a new session
//! starts with a full load.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use hw_mtesrl::{
    decode_open, decode_refresh, Connection, Error, Library, Structure, Table, TableHandle,
};
use log::{error, info, warn};
use thiserror::Error as ThisError;

use crate::config::SessionConfig;
use crate::publisher::{Absent, Publisher};
use crate::record::{as_record, Record};
use crate::stop::Stop;

/// Longest time without a heartbeat while waiting.
const SERVICE_INTERVAL: Duration = Duration::from_millis(200);
/// The same while records still wait for room in the ring.
const BUSY_INTERVAL: Duration = Duration::from_millis(1);
/// A reply above this size means that more changes wait, so ask again at once. The exchange's
/// guide gives this limit.
const LARGE_REPLY: usize = 30 * 1024;
/// Tables that bring their rows only at the first opening in a session, says the guide.
const LOADED_ONCE: [&str; 7] = [
    "ORDERS",
    "TRADES",
    "NEGDEALS",
    "ALL_TRADES",
    "POSITIONS",
    "HOLDINGS",
    "RM_INDICATIVE",
];
/// Longest wait between two attempts to repair the same table.
const RELOAD_MAX: Duration = Duration::from_secs(3600);

/// A table to open.
#[derive(Debug, Clone, Default)]
pub struct Request {
    pub table: String,
    /// Opening parameters. Those that are left out mean "all".
    pub params: Vec<(String, String)>,
    /// Columns that the table must have.
    pub columns: Vec<String>,
    /// Let the first rows come in parts, because there may be very many.
    pub in_parts: bool,
}

/// Turns rows into values and books.
pub trait Mapper {
    /// The tables to open, in this order. Always the same ones.
    fn requests(&self) -> &[Request];
    /// What becomes of instruments that a full load no longer has.
    fn absent(&self) -> Absent;
    /// New rows of the table `requests()[request]`. With `replaces` they are all rows of the
    /// table now, unless there are none: then nothing has changed.
    fn apply(
        &mut self,
        request: usize,
        rows: &[&dyn Record],
        replaces: bool,
        publisher: &mut Publisher,
    );
    /// A full load begins: forget all rows.
    fn begin_load(&mut self) {}
    /// All rows that existed at the time of the load have come, also those that came in parts.
    fn caught_up(&mut self) {}
    /// The requests with a row that could not be read, so that something is stale now.
    fn damaged(&self) -> Vec<usize>;
    /// All rows of this damaged table come again now.
    fn begin_reload(&mut self, request: usize, publisher: &mut Publisher);
}

#[derive(Debug, ThisError)]
enum Failure {
    #[error(transparent)]
    Library(#[from] Error),
    /// The server does not have what the configuration asks for.
    #[error("{0}")]
    Setup(String),
    /// A table that a session can load only once has an unreadable value.
    #[error("table {0} must be loaded again, which needs a new session")]
    Damaged(String),
}

impl Failure {
    fn needs_operator(&self) -> bool {
        match self {
            Self::Library(error) => error.needs_operator(),
            Self::Setup(_) => true,
            Self::Damaged(_) => false,
        }
    }
}

/// Send heartbeats and waiting records for this long, or until the program must stop.
pub fn pause(time: Duration, publisher: &mut Publisher, stop: &Stop) {
    let started = Instant::now();
    while !stop.is_set() {
        let done = publisher.service();
        let left = time.saturating_sub(started.elapsed());
        if left.is_zero() {
            return;
        }
        std::thread::sleep(left.min(if done {
            SERVICE_INTERVAL
        } else {
            BUSY_INTERVAL
        }));
    }
}

/// Wait until `hw-core` has made the ring. Returns whether it is open now.
///
/// # Errors
///
/// If another program writes to the ring.
pub fn wait_for_ring(publisher: &mut Publisher, stop: &Stop) -> Result<bool> {
    let mut told = false;
    while !publisher.is_attached() && !stop.is_set() {
        publisher.service();
        if let Some(pid) = publisher.ring_user() {
            bail!(
                "process {pid} already writes to this ring: give each adapter its own --shm-path"
            );
        }
        if !publisher.is_attached() {
            if !told {
                warn!("[ring] waiting for hw-core to create it");
                told = true;
            }
            std::thread::sleep(SERVICE_INTERVAL);
        }
    }
    Ok(publisher.is_attached())
}

/// Run sessions until the program must stop. An error means that no login was tried.
pub fn run(
    config: &SessionConfig,
    mapper: &mut dyn Mapper,
    publisher: &mut Publisher,
    stop: &Stop,
) -> Result<()> {
    let params = config.connect_params()?;
    let library = Library::load(&config.library)?;
    info!("[session] library: {}", library.version());
    if !wait_for_ring(publisher, stop)? {
        return Ok(());
    }
    let mut backoff = Backoff::new(config);
    let mut repairs = Repairs::new(config);
    while !stop.is_set() {
        let started = Instant::now();
        let session = library
            .connect(&params)
            .map_err(Failure::from)
            .and_then(|connection| Session::load(connection, mapper, publisher))
            .and_then(|session| session.follow(&mut repairs, config, mapper, publisher, stop));
        publisher.lost();
        // Send the marks before anything that can block.
        publisher.service();
        let Err(failure) = session else {
            break;
        };
        if failure.needs_operator() {
            error!("[session] {failure}; waiting for a restart by an operator");
            hold(publisher, stop);
            break;
        }
        let wait = backoff.next(started.elapsed());
        warn!(
            "[session] {failure}; next attempt in {} ms",
            wait.as_millis()
        );
        pause(wait, publisher, stop);
    }
    Ok(())
}

/// Stay alive without another login, so that a supervisor does not restart the program into
/// the same refusal again and again until the exchange locks the login.
fn hold(publisher: &mut Publisher, stop: &Stop) {
    while !stop.is_set() {
        pause(Duration::from_secs(60), publisher, stop);
    }
}

/// Growing waits between attempts.
struct Backoff {
    min: Duration,
    max: Duration,
    next: Duration,
}

impl Backoff {
    fn new(config: &SessionConfig) -> Self {
        let min = Duration::from_millis(config.reconnect_min_ms);
        let max = Duration::from_millis(config.reconnect_max_ms).max(min);
        let next = min;
        Self { min, max, next }
    }

    /// The wait after a session that lasted `lasted`. One that lasted longer than the longest
    /// wait counts as good and starts the row again.
    fn next(&mut self, lasted: Duration) -> Duration {
        if lasted > self.max {
            self.next = self.min;
        }
        let wait = self.next;
        self.next = wait.saturating_mul(2).min(self.max);
        wait
    }
}

/// Limits how often a damaged table is loaded again: at once, then after growing waits. If the
/// exchange always sends the same unreadable value, no attempt helps.
struct Repairs {
    min: Duration,
    /// The next attempt for a request, and the wait that led to it.
    next: BTreeMap<usize, (Instant, Duration)>,
}

impl Repairs {
    fn new(config: &SessionConfig) -> Self {
        Self {
            min: Duration::from_millis(config.reload_min_ms),
            next: BTreeMap::new(),
        }
    }

    /// Whether to repair this request now.
    fn is_due(&mut self, request: usize, now: Instant) -> bool {
        let wait = match self.next.get(&request) {
            None => self.min,
            Some((due, _)) if now < *due => return false,
            // It was good for a long time.
            Some((due, _)) if now.saturating_duration_since(*due) > RELOAD_MAX => self.min,
            Some((_, wait)) => wait.saturating_mul(2).min(RELOAD_MAX),
        };
        let due = now.checked_add(wait).unwrap_or(now);
        self.next.insert(request, (due, wait));
        true
    }
}

/// An open table. Its position in [`Session::tables`] is the number of the request.
struct Open {
    table: Table,
    params: String,
    in_parts: bool,
    handle: TableHandle,
}

impl Open {
    /// Open the table of a request and publish its rows.
    fn load(
        connection: &mut Connection,
        structure: &Structure,
        index: usize,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
    ) -> Result<Option<Self>, Failure> {
        let Some(request) = mapper.requests().get(index) else {
            return Ok(None);
        };
        let table = find_table(structure, request)?.clone();
        info!("[session] {}", describe_key(&table));
        let values: Vec<(&str, &str)> = request
            .params
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        let params = table.open_params(&values)?;
        let in_parts = request.in_parts;
        let replaces = table.is_clear_on_update();
        let handle = open(
            connection,
            (&table, &params, in_parts),
            &mut |rows: &[&dyn Record]| mapper.apply(index, rows, replaces, publisher),
        )?;
        Ok(Some(Self {
            table,
            params,
            in_parts,
            handle,
        }))
    }

    /// Close the table and open it again, to get all rows once more.
    fn reload(
        &mut self,
        connection: &mut Connection,
        index: usize,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
    ) -> Result<(), Failure> {
        if LOADED_ONCE.contains(&self.table.name.as_str()) {
            return Err(Failure::Damaged(self.table.name.clone()));
        }
        info!("[session] {}: loading it again", self.table.name);
        connection.close(self.handle)?;
        mapper.begin_reload(index, publisher);
        self.handle = open(
            connection,
            (&self.table, &self.params, self.in_parts),
            &mut |rows: &[&dyn Record]| mapper.apply(index, rows, true, publisher),
        )?;
        Ok(())
    }
}

/// Open a table and hand over its first rows.
fn open(
    connection: &mut Connection,
    (table, params, in_parts): (&Table, &str, bool),
    apply: &mut dyn FnMut(&[&dyn Record]),
) -> Result<TableHandle, Error> {
    let (handle, data) = if in_parts {
        connection.open_in_parts(table, params)?
    } else {
        connection.open(table, params)?
    };
    let rows = decode_open(table, data)?;
    let rows: Vec<&dyn Record> = rows.iter().map(as_record).collect();
    info!("[session] {}: {} rows", table.name, rows.len());
    apply(&rows);
    Ok(handle)
}

/// A session after its full load.
struct Session {
    connection: Connection,
    /// One table per request of the mapper.
    tables: Vec<Open>,
}

impl Session {
    fn load(
        mut connection: Connection,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
    ) -> Result<Self, Failure> {
        info!("[session] logged in");
        let structure = connection.structure()?;
        publisher.begin_load();
        mapper.begin_load();
        let mut tables = Vec::new();
        for index in 0..mapper.requests().len() {
            let open = Open::load(&mut connection, &structure, index, mapper, publisher)?;
            publisher.service();
            if let Some(open) = open {
                if !open.table.is_updateable() {
                    let name = &open.table.name;
                    warn!("[session] {name} is never updated by the exchange");
                }
                tables.push(open);
            }
        }
        publisher.end_load(mapper.absent());
        publisher.service();
        if !tables.iter().any(|open| open.table.is_updateable()) {
            return Err(Failure::Setup("no table can be refreshed".into()));
        }
        Ok(Self { connection, tables })
    }

    /// Ask for changes until the program must stop.
    fn follow(
        mut self,
        repairs: &mut Repairs,
        config: &SessionConfig,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
        stop: &Stop,
    ) -> Result<(), Failure> {
        while !stop.is_set() {
            let size = self.refresh(mapper, publisher)?;
            let wait = if size > LARGE_REPLY {
                Duration::ZERO
            } else {
                mapper.caught_up();
                config.refresh_interval()
            };
            self.repair(repairs, mapper, publisher)?;
            pause(wait, publisher, stop);
        }
        info!("[session] logging out");
        Ok(())
    }

    /// Get and publish the changes. Returns the size of the reply.
    fn refresh(
        &mut self,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
    ) -> Result<usize, Failure> {
        // The reference is the number of the request.
        let handles: Vec<(TableHandle, i32)> = (0..)
            .zip(&self.tables)
            .filter(|(_, open)| open.table.is_updateable())
            .map(|(reference, open)| (open.handle, reference))
            .collect();
        let data = self.connection.refresh(&handles)?;
        let table_of = |reference| {
            let open = self.tables.get(usize::try_from(reference).ok()?);
            open.map(|open| &open.table)
        };
        let updates = decode_refresh(data, table_of).map_err(Error::from)?;
        for update in &updates {
            let Some(table) = table_of(update.reference) else {
                continue;
            };
            let index = usize::try_from(update.reference).unwrap_or(usize::MAX);
            let rows: Vec<&dyn Record> = update.rows.iter().map(as_record).collect();
            mapper.apply(index, &rows, table.is_clear_on_update(), publisher);
        }
        Ok(data.len())
    }

    /// Load the damaged tables again, as far as it is time for that.
    fn repair(
        &mut self,
        repairs: &mut Repairs,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
    ) -> Result<(), Failure> {
        for index in mapper.damaged() {
            let due = repairs.is_due(index, Instant::now());
            if let Some(open) = self.tables.get_mut(index).filter(|_| due) {
                open.reload(&mut self.connection, index, mapper, publisher)?;
                publisher.service();
            }
        }
        Ok(())
    }
}

/// Which columns tell the rows of a table apart. The exchange's guide does not say it for
/// every table.
fn describe_key(table: &Table) -> String {
    let key = table.fields.iter().filter(|field| field.is_key());
    let names: Vec<&str> = key.map(|field| field.name.as_str()).collect();
    if names.is_empty() {
        format!("{}: no key fields", table.name)
    } else {
        format!("{}: key fields {}", table.name, names.join(", "))
    }
}

fn find_table<'a>(structure: &'a Structure, request: &Request) -> Result<&'a Table, Failure> {
    let name = &request.table;
    let table = structure
        .table(name)
        .ok_or_else(|| Failure::Setup(format!("this login has no table {name}")))?;
    let missing = request
        .columns
        .iter()
        .find(|column| table.column(column).is_none());
    match missing {
        Some(column) => {
            let names: Vec<&str> = table.fields.iter().map(|f| f.name.as_str()).collect();
            let names = names.join(", ");
            let problem = format!("table {name} has no column {column}; it has {names}");
            Err(Failure::Setup(problem))
        }
        None => Ok(table),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_double_up_to_a_limit_and_start_again_after_a_good_session() {
        let config = "library = '/x'\nuser = 'D'\nreconnect_min_ms = 10\nreconnect_max_ms = 35";
        let mut backoff = Backoff::new(&toml::from_str(config).unwrap());
        let mut wait = |lasted| backoff.next(Duration::from_millis(lasted)).as_millis();
        assert_eq!([wait(0), wait(5), wait(35), wait(0)], [10, 20, 35, 35]);
        assert_eq!([wait(36), wait(0)], [10, 20]);
    }

    #[test]
    fn a_table_is_repaired_at_once_and_then_less_and_less_often() {
        let config = "library = '/x'\nuser = 'D'\nreload_min_ms = 60000";
        let mut repairs = Repairs::new(&toml::from_str(config).unwrap());
        let start = Instant::now();
        let mut due =
            |request, seconds| repairs.is_due(request, start + Duration::from_secs(seconds));
        assert!(due(1, 0) && !due(1, 59) && due(2, 59));
        assert!(due(1, 60) && !due(1, 179) && due(1, 180));
        // After a long good time it starts again.
        assert!(due(1, 9000) && !due(1, 9059) && due(1, 9060));
    }
}
