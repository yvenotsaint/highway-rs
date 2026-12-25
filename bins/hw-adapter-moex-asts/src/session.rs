#![forbid(unsafe_code)]

//! The session with the exchange: log in, load all tables, then ask for changes.
//!
//! A session is never repaired. Any error ends it, everything becomes stale, and a new session
//! starts with a full load.

use std::time::{Duration, Instant};

use anyhow::Result;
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

/// A table to open.
#[derive(Debug, Clone, Default)]
pub struct Request {
    pub table: String,
    /// Opening parameters. Those that are left out mean "all".
    pub params: Vec<(String, String)>,
    /// Columns that the table must have.
    pub columns: Vec<String>,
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
}

#[derive(Debug, ThisError)]
enum Failure {
    #[error(transparent)]
    Library(#[from] Error),
    /// The server does not have what the configuration asks for.
    #[error("{0}")]
    Setup(String),
}

impl Failure {
    fn needs_operator(&self) -> bool {
        match self {
            Self::Library(error) => error.needs_operator(),
            Self::Setup(_) => true,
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
pub fn wait_for_ring(publisher: &mut Publisher, stop: &Stop) -> bool {
    let mut told = false;
    while !publisher.is_attached() && !stop.is_set() {
        publisher.service();
        if !publisher.is_attached() {
            if !told {
                warn!("[ring] waiting for hw-core to create it");
                told = true;
            }
            std::thread::sleep(SERVICE_INTERVAL);
        }
    }
    publisher.is_attached()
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
    if !wait_for_ring(publisher, stop) {
        return Ok(());
    }
    let mut backoff = Backoff::new(config);
    while !stop.is_set() {
        let started = Instant::now();
        let session = library
            .connect(&params)
            .map_err(Failure::from)
            .and_then(|connection| Session::load(connection, mapper, publisher))
            .and_then(|session| session.follow(config, mapper, publisher, stop));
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

/// A session after its full load.
struct Session {
    connection: Connection,
    /// One table per request of the mapper.
    tables: Vec<Table>,
    /// Tables to refresh. The reference is the number of the request.
    handles: Vec<(TableHandle, i32)>,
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
        let mut handles = Vec::new();
        for index in 0..mapper.requests().len() {
            let Some(request) = mapper.requests().get(index) else {
                continue;
            };
            let table = find_table(&structure, request)?;
            let values: Vec<(&str, &str)> = request
                .params
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect();
            let params = table.open_params(&values)?;
            let (handle, data) = connection.open(table, &params)?;
            let rows = decode_open(table, data).map_err(Error::from)?;
            let rows: Vec<&dyn Record> = rows.iter().map(as_record).collect();
            info!("[session] {}: {} rows", table.name, rows.len());
            mapper.apply(index, &rows, table.is_clear_on_update(), publisher);
            publisher.service();
            if table.is_updateable() {
                handles.push((handle, i32::try_from(index).unwrap_or(i32::MAX)));
            } else {
                warn!("[session] {} is never updated by the exchange", table.name);
            }
            tables.push(table.clone());
        }
        publisher.end_load(mapper.absent());
        publisher.service();
        if handles.is_empty() {
            return Err(Failure::Setup("no table can be refreshed".into()));
        }
        Ok(Self {
            connection,
            tables,
            handles,
        })
    }

    /// Ask for changes until the program must stop.
    fn follow(
        mut self,
        config: &SessionConfig,
        mapper: &mut dyn Mapper,
        publisher: &mut Publisher,
        stop: &Stop,
    ) -> Result<(), Failure> {
        while !stop.is_set() {
            let data = self.connection.refresh(&self.handles)?;
            let table_of = |reference| self.tables.get(usize::try_from(reference).ok()?);
            let updates = decode_refresh(data, table_of).map_err(Error::from)?;
            for update in &updates {
                let Some(table) = table_of(update.reference) else {
                    continue;
                };
                let index = usize::try_from(update.reference).unwrap_or(usize::MAX);
                let rows: Vec<&dyn Record> = update.rows.iter().map(as_record).collect();
                mapper.apply(index, &rows, table.is_clear_on_update(), publisher);
            }
            let wait = if data.len() > LARGE_REPLY {
                Duration::ZERO
            } else {
                config.refresh_interval()
            };
            pause(wait, publisher, stop);
        }
        info!("[session] logging out");
        Ok(())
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
}
