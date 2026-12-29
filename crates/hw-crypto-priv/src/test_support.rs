//! Stand-ins for `hw-core` and for an exchange, for the tests of the adapters.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::{SinkExt, StreamExt};
use hw_lvc::{KvRecord, Lvc};
use hw_ring::{RingError, ShmSpscConsumer};
use hw_types::{BusSlot, KeyId, Names, RecordKind, SourceStatus};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::task::{JoinHandle, JoinSet};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

use crate::rest::Host;

const LONGEST_REQUEST: usize = 64 * 1024;

/// What a client sees of a holding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    /// Up to date.
    Live(i64),
    /// With the last value, which may be wrong.
    Stale(Option<i64>),
    /// Closed, so all values are 0.
    Closed,
}

/// Reads a ring and keeps the state, both like `hw-core`. It does not close holdings from
/// earlier runs, but notes for which kinds `hw-core` would do it.
pub struct Hub {
    path: PathBuf,
    source_id: u16,
    ring: ShmSpscConsumer,
    state: Arc<Lvc>,
    ids: BTreeMap<String, u32>,
    names: BTreeMap<u32, Names>,
    complete: Option<u64>,
    updates: BTreeMap<u32, usize>,
}

impl Hub {
    /// With an empty ring at a new path.
    ///
    /// # Errors
    /// If the ring cannot be made.
    pub fn new(source_id: u16) -> Result<Self, RingError> {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        // ORDERING: only the number has to be a new one.
        let number = COUNT.fetch_add(1, Ordering::Relaxed);
        let name = format!("hw-crypto-priv-{}-{number}.ring", std::process::id());
        let path = std::env::temp_dir().join(name);
        Ok(Self {
            ring: empty_ring(&path, source_id)?,
            path,
            source_id,
            state: Lvc::new(1024),
            ids: BTreeMap::new(),
            names: BTreeMap::new(),
            complete: None,
            updates: BTreeMap::new(),
        })
    }

    /// Forget everything and make a new ring at the same path, as a restart of `hw-core` does.
    ///
    /// # Errors
    /// If the ring cannot be made.
    pub fn restart(&mut self) -> Result<(), RingError> {
        self.ring = empty_ring(&self.path, self.source_id)?;
        self.state = Lvc::new(1024);
        self.ids.clear();
        self.names.clear();
        self.complete = None;
        self.updates.clear();
        Ok(())
    }

    /// Where the ring is.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Take in everything that was sent.
    pub fn drain(&mut self) {
        while let Some(slot) = self.ring.pop() {
            match slot.kind() {
                RecordKind::PathReg => self.register(&slot),
                RecordKind::NameInfo => {
                    let names = slot.as_names();
                    self.names.extend(names.map(|names| (slot.hdr.inst, names)));
                }
                RecordKind::Status => self.mark(&slot),
                RecordKind::Empty
                | RecordKind::KvUpdate
                | RecordKind::Trade
                | RecordKind::BookDelta => {
                    let count = self.updates.entry(slot.hdr.inst).or_default();
                    *count = count.saturating_add(1);
                    self.state.apply(&slot);
                }
            }
        }
    }

    fn register(&mut self, slot: &BusSlot) {
        let registration = slot.as_path_reg();
        if let Some(path) = registration.as_ref().and_then(|r| r.path_str()) {
            self.ids.insert(path.to_string(), slot.hdr.inst);
        }
    }

    fn mark(&mut self, slot: &BusSlot) {
        let of_source = slot.as_status().filter(|status| status.scope == 0);
        if let Some(status) = of_source {
            let is_end = status.status == SourceStatus::ResyncEnd.as_u8();
            self.complete = is_end.then_some(status.detail);
        }
        self.state.apply(slot);
    }

    /// The bits of the kinds in which `hw-core` would close what is left from earlier runs.
    /// `None` while the adapter is loading or has lost the exchange.
    #[must_use]
    pub fn complete(&self) -> Option<u64> {
        self.complete
    }

    /// How many records with values a path has had.
    #[must_use]
    pub fn updates(&self, path: &str) -> usize {
        let id = self.ids.get(path);
        id.and_then(|id| self.updates.get(id)).copied().unwrap_or(0)
    }

    /// The paths that were registered, without the records about accounts and adapters.
    pub fn holdings(&self) -> impl Iterator<Item = &str> {
        let is_record = |path: &&str| path.ends_with(".ACCOUNT") || path.ends_with(".FEED");
        self.ids
            .keys()
            .map(String::as_str)
            .filter(move |p| !is_record(p))
    }

    /// The value of a path. `None` if the path has never been there.
    #[must_use]
    pub fn see(&self, path: &str, key: KeyId) -> Option<Seen> {
        let record = self.record(path)?;
        let value = record.get_slot(key);
        if record.source != self.source_id && record.populated_mask() != 0 {
            return None;
        }
        Some(if record.source_status() == SourceStatus::Stale {
            Seen::Stale(value)
        } else if record.is_closed() {
            Seen::Closed
        } else {
            Seen::Live(value?)
        })
    }

    /// What the exchange calls it, if the adapter has said so.
    #[must_use]
    pub fn names(&self, path: &str) -> Option<&Names> {
        self.names.get(self.ids.get(path)?)
    }

    fn record(&self, path: &str) -> Option<KvRecord> {
        self.state.read(*self.ids.get(path)?)
    }
}

/// A producer that has the old file open notices that it was replaced.
fn empty_ring(path: &Path, source_id: u16) -> Result<ShmSpscConsumer, RingError> {
    let new = path.with_extension("new");
    let ring = ShmSpscConsumer::create(&new, 1024, source_id)?;
    std::fs::rename(new, path)?;
    Ok(ring)
}

impl Drop for Hub {
    fn drop(&mut self) {
        // Only a file for tests, and the system empties its folder.
        drop(std::fs::remove_file(&self.path));
    }
}

/// A request that has reached the [`FakeExchange`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked {
    /// Such as `GET`.
    pub method: String,
    /// Without the query.
    pub path: String,
    /// Without the `?`, or empty.
    pub query: String,
    /// Names in small letters.
    pub headers: BTreeMap<String, String>,
}

impl Asked {
    fn parse(text: &str) -> Option<Self> {
        let mut lines = text.lines();
        let mut start = lines.next()?.split(' ');
        let (method, address) = (start.next()?, start.next()?);
        let (path, query) = address.split_once('?').unwrap_or((address, ""));
        let headers = lines.filter_map(|line| line.split_once(": "));
        Some(Self {
            method: method.to_string(),
            path: path.to_string(),
            query: query.to_string(),
            headers: headers
                .map(|(name, value)| (name.to_ascii_lowercase(), value.to_string()))
                .collect(),
        })
    }

    /// A header, or an empty text.
    #[must_use]
    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).map_or("", String::as_str)
    }
}

/// What the [`FakeExchange`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    /// The HTTP status.
    pub status: u16,
    /// The body.
    pub body: String,
}

/// An exchange on this computer that answers requests without TLS. It ends when it is dropped.
pub struct FakeExchange {
    address: SocketAddr,
    server: JoinHandle<()>,
}

impl FakeExchange {
    /// `answer` is asked for every request, one after the other.
    ///
    /// # Errors
    /// If there is no free port.
    pub async fn start(
        mut answer: impl FnMut(&Asked) -> Reply + Send + 'static,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // A client that goes away in between does not end the server.
                drop(serve(stream, &mut answer).await);
            }
        });
        Ok(Self { address, server })
    }

    /// For [`Rest::new`](crate::Rest::new).
    #[must_use]
    pub fn host(&self) -> Host {
        Host::Loopback(self.address)
    }
}

impl Drop for FakeExchange {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn serve(mut stream: TcpStream, answer: &mut impl FnMut(&Asked) -> Reply) -> io::Result<()> {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        if request.len() >= LONGEST_REQUEST {
            return Err(io::ErrorKind::InvalidData.into());
        }
        request.push(stream.read_u8().await?);
    }
    let asked = Asked::parse(&String::from_utf8_lossy(&request));
    let reply = answer(&asked.ok_or(io::ErrorKind::InvalidData)?);
    let (status, body) = (reply.status, reply.body);
    let length = body.len();
    let head = format!("HTTP/1.1 {status} -\r\ncontent-length: {length}\r\nconnection: close");
    stream
        .write_all(format!("{head}\r\n\r\n{body}").as_bytes())
        .await
}

/// What a connection of the [`FakeStream`] has to do. `None` ends it.
type Orders = UnboundedReceiver<Option<String>>;
type Connections = Arc<Mutex<Vec<UnboundedSender<Option<String>>>>>;

/// The stream of an exchange on this computer, without TLS. It ends when it is dropped.
pub struct FakeStream {
    address: SocketAddr,
    connections: Connections,
    server: JoinHandle<()>,
}

impl FakeStream {
    /// `answer` gets the number of the connection, from 0, and every text that comes. Its texts
    /// are sent back.
    ///
    /// # Errors
    /// If there is no free port.
    pub async fn start(
        answer: impl FnMut(usize, &str) -> Vec<String> + Send + 'static,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let connections = Connections::default();
        let all = Arc::clone(&connections);
        let answer = Arc::new(Mutex::new(answer));
        let server = tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            while let Ok((stream, _)) = listener.accept().await {
                let (sender, orders) = unbounded_channel();
                let mut senders = all.lock().unwrap_or_else(PoisonError::into_inner);
                let number = senders.len();
                senders.push(sender);
                drop(senders);
                let answer = Arc::clone(&answer);
                let answer = move |text: &str| {
                    let mut answer = answer.lock().unwrap_or_else(PoisonError::into_inner);
                    answer(number, text)
                };
                tasks.spawn(serve_stream(stream, orders, answer));
            }
        });
        Ok(Self {
            address,
            connections,
            server,
        })
    }

    /// Where it is.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// How many connections there were.
    #[must_use]
    pub fn count(&self) -> usize {
        self.connections().len()
    }

    /// Send a text on a connection, if it is still there.
    pub fn send(&self, connection: usize, text: &str) {
        self.order(connection, Some(text.to_string()));
    }

    /// End a connection without a farewell.
    pub fn cut(&self, connection: usize) {
        self.order(connection, None);
    }

    fn order(&self, connection: usize, order: Option<String>) {
        if let Some(sender) = self.connections().get(connection) {
            // It may have ended by itself.
            drop(sender.send(order));
        }
    }

    fn connections(&self) -> std::sync::MutexGuard<'_, Vec<UnboundedSender<Option<String>>>> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for FakeStream {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn serve_stream(
    stream: TcpStream,
    mut orders: Orders,
    mut answer: impl FnMut(&str) -> Vec<String>,
) {
    let Ok(mut socket) = accept_async(stream).await else {
        return;
    };
    loop {
        let texts = tokio::select! {
            // CANCEL-SAFE: `recv` and `next` lose nothing when the other one wins.
            order = orders.recv() => match order {
                Some(Some(text)) => vec![text],
                Some(None) | None => return,
            },
            message = socket.next() => match message {
                Some(Ok(Message::Text(text))) => answer(&text),
                Some(Ok(_)) => Vec::new(),
                Some(Err(_)) | None => return,
            },
        };
        for text in texts {
            if socket.send(Message::Text(text)).await.is_err() {
                return;
            }
        }
    }
}
