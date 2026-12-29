//! What the messages of the streams mean: transactions, loading, online, and what to do when
//! the order of messages shows that rows were lost.

use hw_cgate::{Event, Row, Scheme};
use hw_types::SourceStatus;
use log::{error, info, warn};

use crate::columns::SchemeError;
use crate::publisher::{Publisher, Tick};

/// The rows of an adapter's streams and what it publishes from them. Streams are numbered in
/// the order of the adapter's own list.
pub trait Model {
    /// A decoded row.
    type Change;

    /// The stream is open: find the columns in its scheme.
    ///
    /// # Errors
    ///
    /// If one is missing or has another type.
    fn bind(&mut self, stream: usize, scheme: &Scheme) -> Result<(), SchemeError>;
    /// `None` for a row that is not used.
    fn decode(&self, stream: usize, row: &Row<'_>) -> Option<Self::Change>;
    fn apply(&mut self, change: Self::Change);
    /// Remove the rows of a table with a revision below `revision`.
    ///
    /// The exchange can send removed rows again later, and does not say when it is done.
    /// Returns whether the model would take a row that is still to come for one that is gone.
    /// Then the stream is loaded again, because the end of loading is announced.
    fn clear(&mut self, stream: usize, table: usize, revision: i64) -> bool;
    /// Remove all rows of a stream, because it is loaded from the start.
    fn reset(&mut self, stream: usize);
    /// Whether a stream carries events, of which only those from now on are wanted. Such a
    /// stream is never loaded or resumed: what happens while it is closed is not seen.
    fn is_events(&self, _stream: usize) -> bool {
        false
    }
    /// The kinds of holdings of which every one was published by the last [`Model::publish`] of
    /// everything: the bits of [`hw_types::complete_load`]. `hw-core` closes the others that
    /// it has from earlier runs.
    fn complete_load(&self) -> u64 {
        0
    }
    /// Publish what has changed since the last call, or everything.
    fn publish(&mut self, out: &mut Publisher, everything: bool);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Closed,
    /// Started, but not open or still loading.
    Loading,
    Online,
    /// Unusable until the next connection.
    Stopped,
}

/// A row change of an open transaction, in order.
enum Pending<C> {
    Change(C),
    Clear { table: usize, revision: i64 },
}

struct Stream<C> {
    name: String,
    phase: Phase,
    /// See [`Model::is_events`].
    is_events: bool,
    transaction: Option<Vec<Pending<C>>>,
    life_number: Option<u32>,
    /// Where to go on. Set only while the rows held are exactly the rows of that state.
    resume_from: Option<String>,
}

/// The state of all streams of an adapter, its rows and its output.
pub struct Engine<M: Model> {
    model: M,
    out: Publisher,
    streams: Vec<Stream<M::Change>>,
    /// All usable streams are online, so changes are published.
    live: bool,
    announced_resync: bool,
}

impl<M: Model> Engine<M> {
    pub fn new(model: M, out: Publisher, streams: impl IntoIterator<Item = String>) -> Self {
        let stream = |(index, name)| Stream {
            name,
            phase: Phase::Closed,
            is_events: model.is_events(index),
            transaction: None,
            life_number: None,
            resume_from: None,
        };
        let streams = streams.into_iter().enumerate().map(stream).collect();
        Self {
            model,
            out,
            streams,
            live: false,
            announced_resync: false,
        }
    }

    #[must_use]
    pub fn is_live(&self) -> bool {
        self.live
    }

    /// Whether the stream is of use as it is. If not, it must be closed, and started again
    /// unless it is stopped.
    #[must_use]
    pub fn is_running(&self, stream: usize) -> bool {
        let phase = self.streams.get(stream).map(|stream| stream.phase);
        matches!(phase, Some(Phase::Loading | Phase::Online))
    }

    /// Whether the stream cannot be used with this connection.
    #[must_use]
    pub fn is_stopped(&self, stream: usize) -> bool {
        let phase = self.streams.get(stream).map(|stream| stream.phase);
        phase == Some(Phase::Stopped)
    }

    /// Prepare a stream for opening. Returns how to open it: from where it was, if the rows
    /// allow it, or from an empty state.
    pub fn start(&mut self, index: usize) -> String {
        if !self.announced_resync {
            self.announced_resync = true;
            self.out.status(SourceStatus::ResyncBegin);
        }
        let Some(stream) = self.streams.get_mut(index) else {
            return String::new();
        };
        stream.phase = Phase::Loading;
        stream.transaction = None;
        let state = stream.resume_from.take();
        if stream.is_events {
            info!("{}: opening for new rows only", stream.name);
            stream.life_number = None;
            self.model.reset(index);
            return "mode=online".into();
        }
        if let Some(state) = state {
            info!("{}: resuming", stream.name);
            return format!("mode=snapshot+online;replstate={state}");
        }
        info!("{}: loading", stream.name);
        stream.life_number = None;
        self.model.reset(index);
        "mode=snapshot+online".into()
    }

    /// The stream is no longer open.
    pub fn lost(&mut self, index: usize) {
        if let Some(stream) = self.streams.get_mut(index) {
            stream.transaction = None;
            if stream.phase != Phase::Stopped {
                stream.phase = Phase::Closed;
            }
        }
    }

    /// The connection is new, so a stopped stream gets another chance.
    pub fn connection_is_new(&mut self) {
        for stream in &mut self.streams {
            stream.phase = Phase::Closed;
        }
    }

    /// Take over an event. If the stream can no longer be trusted after it,
    /// [`Engine::is_running`] turns false.
    pub fn handle(&mut self, index: usize, event: Event<'_>) {
        let Some(stream) = self.streams.get_mut(index) else {
            return;
        };
        if matches!(stream.phase, Phase::Closed | Phase::Stopped) {
            // Left over from before.
            return;
        }
        let result = match event {
            Event::Open(scheme) => {
                self.opened(index, &scheme);
                Ok(())
            }
            Event::Close(reason) => {
                info!("{}: closed (reason {reason})", stream.name);
                self.lost(index);
                Ok(())
            }
            Event::Row(row) => {
                stream.resume_from = None;
                match &mut stream.transaction {
                    Some(changes) => {
                        let change = self.model.decode(index, &row);
                        changes.extend(change.map(Pending::Change));
                        Ok(())
                    }
                    None => Err("a row outside a transaction"),
                }
            }
            Event::Commit => self.commit(index),
            Event::ClearDeleted { table, revision } => {
                stream.resume_from = None;
                if let Some(changes) = &mut stream.transaction {
                    changes.push(Pending::Clear { table, revision });
                    Ok(())
                } else {
                    self.clear(index, table, revision)
                }
            }
            Event::Fault(reason) => {
                warn!("{}: {reason}", stream.name);
                Err("an unreadable message")
            }
            Event::Begin
            | Event::Rollback
            | Event::Online
            | Event::LifeNumber { .. }
            | Event::ReplicationState(_) => stream.control(&event),
        };
        if let Err(reason) = result {
            self.distrust(index, reason);
        }
    }

    fn opened(&mut self, index: usize, scheme: &Scheme) {
        let bound = self.model.bind(index, scheme);
        let Err(error) = bound else {
            if let Some(stream) = self.streams.get_mut(index).filter(|s| s.is_events) {
                stream.phase = Phase::Online;
            }
            return;
        };
        if let Some(stream) = self.streams.get_mut(index) {
            error!(
                "{}: stopped, because its scheme does not fit: {error}. All instruments stay \
                 marked STALE. Update the scheme file or this program, or take the stream out \
                 of the config.",
                stream.name
            );
            stream.phase = Phase::Stopped;
            stream.resume_from = None;
        }
        self.model.reset(index);
    }

    fn commit(&mut self, index: usize) -> Result<(), &'static str> {
        let open = self.streams.get_mut(index);
        let changes = open.and_then(|stream| {
            stream.resume_from = None;
            stream.transaction.take()
        });
        for change in changes.ok_or("a commit without a transaction")? {
            match change {
                Pending::Change(change) => self.model.apply(change),
                Pending::Clear { table, revision } => self.clear(index, table, revision)?,
            }
        }
        Ok(())
    }

    fn clear(&mut self, index: usize, table: usize, revision: i64) -> Result<(), &'static str> {
        let is_ambiguous = self.model.clear(index, table, revision);
        let phase = self.streams.get(index).map(|stream| stream.phase);
        // While the stream is loading, nothing is published before its end.
        if is_ambiguous && phase == Some(Phase::Online) {
            return Err("rows were removed and may be sent again");
        }
        Ok(())
    }

    /// Rows may have been lost, so nothing but loading the stream again helps.
    fn distrust(&mut self, index: usize, reason: &str) {
        if let Some(stream) = self.streams.get_mut(index) {
            warn!("{}: {reason}; loading it again", stream.name);
            stream.resume_from = None;
        }
        self.lost(index);
    }

    /// Publish what the events so far have changed, if all usable streams are online.
    /// Otherwise make sure that everything is marked stale.
    pub fn settle(&mut self) {
        let is_usable = |stream: &&Stream<_>| stream.phase != Phase::Stopped;
        let mut usable = self.streams.iter().filter(is_usable).peekable();
        let ready = usable.peek().is_some() && usable.all(|s| s.phase == Phase::Online);
        match (self.live, ready) {
            (true, true) => {
                self.model.publish(&mut self.out, false);
                self.out.end_updates();
            }
            (false, true) => {
                self.live = true;
                self.publish_all();
                info!("online");
            }
            (true, false) => {
                self.live = false;
                self.announced_resync = false;
                self.out.all_stale();
                warn!("not online; all instruments are marked stale");
            }
            (false, false) => {}
        }
    }

    fn publish_all(&mut self) {
        let stopped = self.streams.iter().any(|s| s.phase == Phase::Stopped);
        self.out.set_incomplete(stopped);
        self.out.begin_load();
        self.model.publish(&mut self.out, true);
        let complete = if stopped {
            0
        } else {
            self.model.complete_load()
        };
        self.out.load_end(complete);
        self.out.status(if stopped {
            SourceStatus::Gap
        } else {
            SourceStatus::Online
        });
        // Last, because `hw-core` closes left over holdings at the end of the load.
        self.out.end_updates();
    }

    /// Heartbeat, and everything again if `hw-core` needs it. Call it often.
    pub fn tick(&mut self) {
        if self.out.tick() == Tick::Fine {
            return;
        }
        self.out.status(SourceStatus::ResyncBegin);
        if self.live {
            self.publish_all();
        } else {
            self.out.all_stale();
        }
    }

    /// The program ends: do not leave the data looking alive.
    pub fn finish(&mut self) {
        self.live = false;
        self.out.all_stale();
    }
}

impl<C> Stream<C> {
    /// The events that concern only the state of the stream.
    fn control(&mut self, event: &Event<'_>) -> Result<(), &'static str> {
        match event {
            Event::Begin => {
                self.resume_from = None;
                if self.transaction.replace(Vec::new()).is_some() {
                    return Err("a transaction within a transaction");
                }
            }
            Event::Rollback => {
                self.transaction = None;
            }
            Event::Online => {
                if self.transaction.is_some() {
                    return Err("online within a transaction");
                }
                // A second time without a new start means that rows may be missing in between.
                if self.phase == Phase::Online && !self.is_events {
                    return Err("online for a second time");
                }
                self.phase = Phase::Online;
            }
            Event::LifeNumber { number, keep_rows } => {
                let old = self.life_number.replace(*number);
                if old.is_some_and(|old| old != *number) && !keep_rows {
                    return Err("a new life number");
                }
            }
            Event::ReplicationState(state) => {
                let is_exact = self.phase == Phase::Online && self.transaction.is_none();
                self.resume_from = is_exact.then(|| (*state).into());
            }
            Event::Fault(_)
            | Event::Open(_)
            | Event::Close(_)
            | Event::Commit
            | Event::Row(_)
            | Event::ClearDeleted { .. } => {}
        }
        Ok(())
    }
}
