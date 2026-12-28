//! The connection: opening, reading, and starting again after a loss. One thread does it all.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use hw_cgate::{Connection, Environment, Error, Listener, ListenerId, State};
use log::{debug, info, warn};

use crate::config::{CgateConfig, StreamConfig};
use crate::engine::{Engine, Model};

/// How long one call may wait for messages. Heartbeats are sent in between.
const PROCESS_MS: u32 = 20;
const PAUSE: Duration = Duration::from_millis(20);
/// How long a connection or stream may take to open.
const OPEN_LIMIT: Duration = Duration::from_secs(30);
/// The router logs in with the first password of a new login too, but then no stream opens.
const NOT_OPENING: &str = "it does not open; if no stream does, check that the first password of \
     the login has been changed (docs/05-adapters-and-ops.md)";

/// Waits that grow with every try, until something has worked for longer than the longest.
struct Backoff {
    min: Duration,
    max: Duration,
    next: Duration,
    started: Instant,
    retry_at: Instant,
}

impl Backoff {
    fn new(min: Duration, max: Duration) -> Self {
        let now = Instant::now();
        Self {
            min,
            max,
            next: min,
            started: now,
            retry_at: now,
        }
    }

    fn is_due(&self) -> bool {
        Instant::now() >= self.retry_at
    }

    fn start(&mut self) {
        self.started = Instant::now();
    }

    /// Plan the next try. Returns the wait.
    fn failed(&mut self) -> Duration {
        if self.started.elapsed() > self.max {
            self.next = self.min;
        }
        let wait = self.next;
        self.next = wait.saturating_mul(2).min(self.max);
        let now = Instant::now();
        self.retry_at = now.checked_add(wait).unwrap_or(now);
        wait
    }
}

struct Stream {
    settings: String,
    name: String,
    listener: Option<Listener>,
    backoff: Backoff,
}

struct Session<'a, M: Model> {
    config: &'a CgateConfig,
    engine: &'a mut Engine<M>,
    streams: Vec<Stream>,
}

/// Connect and publish until `stop` is set. `streams` are in the order of the engine's.
///
/// # Errors
///
/// If the library cannot be loaded or refuses its settings. A lost connection is no error; it
/// is opened again.
pub fn run<M: Model>(
    config: &CgateConfig,
    streams: &[StreamConfig],
    engine: &mut Engine<M>,
    stop: &AtomicBool,
) -> Result<()> {
    let settings = config.environment_settings();
    let environment =
        Environment::open(&config.library, &settings).context("cannot start the CGate library")?;
    let (min, max) = (config.retry_min(), config.retry_max());
    let stream = |stream: &StreamConfig| Stream {
        settings: stream.settings(),
        name: stream.name.clone(),
        listener: None,
        backoff: Backoff::new(min, max),
    };
    let mut session = Session {
        config,
        engine,
        streams: streams.iter().map(stream).collect(),
    };
    let mut backoff = Backoff::new(min, max);
    while !stop.load(Ordering::Acquire) {
        if !backoff.is_due() {
            std::thread::sleep(PAUSE);
            session.engine.tick();
            continue;
        }
        backoff.start();
        let result = session.connect(&environment, stop);
        session.engine.settle();
        if let Err(error) = result {
            let wait = backoff.failed();
            warn!("the connection is lost: {error}; next try in {wait:?}");
        }
    }
    session.engine.finish();
    info!("stopped");
    Ok(())
}

impl<M: Model> Session<'_, M> {
    /// One connection, from opening it to its end. `Ok` if `stop` was set.
    fn connect(&mut self, environment: &std::rc::Rc<Environment>, stop: &AtomicBool) -> Result<()> {
        let mut connection = environment.connect(&self.config.connection)?;
        connection.open("")?;
        self.engine.connection_is_new();
        for stream in &mut self.streams {
            stream.backoff.retry_at = Instant::now();
        }
        let result = self.read(&mut connection, stop);
        self.close_all(&mut connection);
        result
    }

    fn read(&mut self, connection: &mut Connection, stop: &AtomicBool) -> Result<()> {
        let started = Instant::now();
        while !stop.load(Ordering::Acquire) {
            match connection.state()? {
                State::Active => {
                    for index in 0..self.streams.len() {
                        self.keep_open(connection, index);
                    }
                }
                State::Opening if started.elapsed() < OPEN_LIMIT => {}
                State::Opening => anyhow::bail!("it does not open"),
                State::Closed | State::Error => anyhow::bail!("the library has closed it"),
            }
            connection.process(PROCESS_MS)?;
            self.drain(connection);
            self.engine.settle();
            self.engine.tick();
        }
        Ok(())
    }

    fn drain(&mut self, connection: &mut Connection) {
        connection.drain(|ListenerId(index), event| self.engine.handle(index, event));
    }

    /// Start the stream if it is not running, and close it if it has failed.
    fn keep_open(&mut self, connection: &mut Connection, index: usize) {
        let Some(stream) = self.streams.get_mut(index) else {
            return;
        };
        let Some(listener) = &stream.listener else {
            if stream.backoff.is_due() && !self.engine.is_stopped(index) {
                self.start(connection, index);
            }
            return;
        };
        let is_late = stream.backoff.started.elapsed() > OPEN_LIMIT;
        let problem = match listener.state() {
            _ if !self.engine.is_running(index) => "it is of no use as it is".into(),
            Ok(State::Active) => return,
            Ok(State::Opening) if !is_late => return,
            Ok(State::Opening) => NOT_OPENING.into(),
            Ok(State::Closed) => "it is closed".into(),
            // The library does not say why. A stream that this login may not read looks the
            // same as a failure.
            Ok(State::Error) => {
                "the library reports an error; check that the login may read it".into()
            }
            Err(error) => error.to_string(),
        };
        let wait = stream.backoff.failed();
        let name = stream.name.clone();
        self.close(connection, index);
        if !self.engine.is_stopped(index) {
            warn!("{name}: {problem}; next try in {wait:?}");
        }
    }

    fn start(&mut self, connection: &Connection, index: usize) {
        let Some(stream) = self.streams.get_mut(index) else {
            return;
        };
        stream.backoff.start();
        let settings = self.engine.start(index);
        match open(connection, index, &stream.settings, &settings) {
            Ok(listener) => stream.listener = Some(listener),
            Err(error) => {
                self.engine.lost(index);
                let wait = stream.backoff.failed();
                warn!("{}: {error}; next try in {wait:?}", stream.name);
            }
        }
    }

    /// Close a stream. What it reports while closing still goes to the engine, because that
    /// can be the state to resume from.
    fn close(&mut self, connection: &mut Connection, index: usize) {
        let listener = self.streams.get_mut(index).and_then(|s| s.listener.take());
        if let Some(listener) = listener {
            if let Err(error) = listener.close() {
                // Expected if the exchange has closed it.
                debug!("{error}");
            }
        }
        self.drain(connection);
        self.engine.lost(index);
    }

    fn close_all(&mut self, connection: &mut Connection) {
        for index in 0..self.streams.len() {
            self.close(connection, index);
        }
        if let Err(error) = connection.close() {
            debug!("{error}");
        }
    }
}

fn open(
    connection: &Connection,
    index: usize,
    stream: &str,
    settings: &str,
) -> Result<Listener, Error> {
    let listener = connection.listen(ListenerId(index), stream)?;
    listener.open(settings)?;
    Ok(listener)
}
