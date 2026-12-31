//! The connection to the hub. The only thread that changes the store.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hw_proto::{
    decode_hub_info, decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes,
    peek_frame, ProtoError, ServerMsg,
};
use hw_types::keys::all_keys_mask;
use hw_types::stream_class::CLASS_ALL;
use log::{info, warn};
use thiserror::Error;

use crate::private::HubRun;
use crate::shared::Shared;
use crate::store::{Store, StoreError};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// After this long without a message, the hub is asked for a sign of life. The stop flag is
/// looked at as often.
const QUIET: Duration = Duration::from_millis(500);

/// After this long without a message, the connection counts as dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(5);

/// Sent right behind the subscription. The hub answers in order, so with this answer the state
/// at the start has arrived.
const START_MARK: u64 = 1;
const PING: u64 = 0;

#[derive(Debug, Error)]
enum FeedError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("cannot understand the hub: {0}")]
    Proto(#[from] ProtoError),
    #[error("{0}")]
    Store(#[from] StoreError),
    #[error("the hub refused the token")]
    Refused,
    #[error("the hub closed the connection")]
    Closed,
    #[error("no message for {} seconds", SILENCE_LIMIT.as_secs())]
    Silent,
}

pub(crate) struct Feed {
    pub(crate) addr: String,
    pub(crate) token: String,
}

pub(crate) fn is_set(stop: &AtomicBool) -> bool {
    // ORDERING: a plain stop flag; no other data is published through it.
    stop.load(Ordering::Relaxed)
}

fn now_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| u64::try_from(now.as_nanos()).unwrap_or(u64::MAX))
}

/// Connect to the first address of `addr` that answers.
pub(crate) fn connect(addr: &str, timeout: Duration) -> io::Result<TcpStream> {
    let mut last_error = io::Error::from(io::ErrorKind::AddrNotAvailable);
    for candidate in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&candidate, timeout) {
            // CANCEL-SAFE: a connection that takes too long is closed before anything is sent.
            Ok(stream) => return Ok(stream),
            Err(e) => last_error = e,
        }
    }
    Err(last_error)
}

impl Feed {
    /// Keep the store up to date until `stop` is set.
    pub(crate) fn run(&self, shared: &Shared, stop: &AtomicBool) {
        let mut run_id = None;
        while !is_set(stop) {
            if let Err(e) = self.session(shared, stop, &mut run_id) {
                warn!("hub {}: {e}", self.addr);
                if matches!(e, FeedError::Store(_)) {
                    run_id = None;
                }
            }
            // Once for each outage, however many attempts to connect fail.
            if shared.set_connected(false) {
                shared.store().mark_stale(now_ns());
            }
            let retry = Instant::now();
            while !is_set(stop) && retry.elapsed() < RECONNECT_DELAY {
                thread::sleep(Duration::from_millis(50));
            }
        }
    }

    /// Receive until the connection ends, which is an error, or `stop` is set.
    fn session(
        &self,
        shared: &Shared,
        stop: &AtomicBool,
        run_id: &mut Option<u64>,
    ) -> Result<(), FeedError> {
        let mut stream = connect(&self.addr, CONNECT_TIMEOUT)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(QUIET))?;
        stream.set_write_timeout(Some(SILENCE_LIMIT))?;
        // CANCEL-SAFE: a read that times out took no bytes; a write that does ends the connection.
        let mut out = Vec::with_capacity(256);
        encode_login(&mut out, &self.token, "hw-client-gateway");
        encode_subscribe_classes(&mut out, 1, 0, all_keys_mask(), CLASS_ALL, "*");
        encode_heartbeat(&mut out, START_MARK);
        stream.write_all(&out)?;

        let mut input = Input {
            address: stream.peer_addr()?,
            shared,
            store: shared.store(),
            run_id,
            bytes: Vec::with_capacity(256 * 1024),
        };
        let mut chunk = vec![0_u8; 64 * 1024];
        let mut last_message = Instant::now();
        while !is_set(stop) {
            match stream.read(&mut chunk) {
                Ok(0) => return Err(FeedError::Closed),
                Ok(count) => {
                    last_message = Instant::now();
                    // Always in range: a read returns at most the length of its buffer.
                    input.take(chunk.get(..count).unwrap_or(&chunk))?;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) if !found_nothing(&e) => return Err(e.into()),
                Err(_) if last_message.elapsed() >= SILENCE_LIMIT => return Err(FeedError::Silent),
                Err(_) => {
                    out.clear();
                    encode_heartbeat(&mut out, PING);
                    stream.write_all(&out)?;
                }
            }
        }
        Ok(())
    }
}

/// Systems differ in what a read reports that found nothing in time.
fn found_nothing(error: &io::Error) -> bool {
    let kind = error.kind();
    kind == io::ErrorKind::WouldBlock || kind == io::ErrorKind::TimedOut
}

struct Input<'a> {
    address: SocketAddr,
    shared: &'a Shared,
    store: Arc<Store>,
    run_id: &'a mut Option<u64>,
    /// At most one incomplete frame between two reads, whose size the protocol limits.
    bytes: Vec<u8>,
}

impl Input<'_> {
    /// Store all complete frames.
    fn take(&mut self, more: &[u8]) -> Result<(), FeedError> {
        self.bytes.extend_from_slice(more);
        let bytes = std::mem::take(&mut self.bytes);
        let now = now_ns();
        self.store.books.hear(Instant::now());
        let (mut rest, mut frames) = (bytes.as_slice(), 0_u64);
        loop {
            let (used, _, flags, payload) = match peek_frame(rest) {
                Err(ProtoError::Incomplete) => break,
                frame => frame?,
            };
            let (_, msg) = decode_server_msg(rest)?;
            self.message(flags, payload, &msg, now)?;
            rest = rest.get(used..).unwrap_or_default();
            frames = frames.saturating_add(1);
        }
        let done = bytes.len().saturating_sub(rest.len());
        self.bytes = bytes;
        self.bytes.drain(..done);
        let counters = &self.shared.counters;
        counters.hub_frames.add(frames);
        counters
            .hub_bytes
            .add(u64::try_from(more.len()).unwrap_or(u64::MAX));
        Ok(())
    }

    fn message(
        &mut self,
        flags: u8,
        payload: &[u8],
        msg: &ServerMsg,
        now: u64,
    ) -> Result<(), FeedError> {
        match msg {
            ServerMsg::LoginAck { ok: false, .. } => return Err(FeedError::Refused),
            ServerMsg::LoginAck { ok: true, .. } => {
                self.logged_in(decode_hub_info(payload).map(|hub| hub.run_id));
            }
            ServerMsg::Heartbeat { ts_ns: START_MARK } => {
                info!(
                    "hub connected, {} instruments",
                    self.store.instrument_count()
                );
                self.shared.set_ready(true);
            }
            ServerMsg::SubAck { .. }
            | ServerMsg::KvBatch { .. }
            | ServerMsg::PathInfo { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::BookSnap { .. }
            | ServerMsg::BookDelta { .. }
            | ServerMsg::Trade { .. }
            | ServerMsg::Status { .. }
            | ServerMsg::Heartbeat { .. } => {}
        }
        let applied = self.store.apply(flags, msg, now)?;
        self.shared.counters.count(applied);
        Ok(())
    }

    /// Keep the store only if this is surely the same run of the hub. An older hub does not say.
    fn logged_in(&mut self, run_id: Option<u64>) {
        self.shared.counters.hub_connections.add(1);
        if run_id.is_none() || run_id != *self.run_id {
            self.store = self.shared.replace_store();
        }
        *self.run_id = run_id;
        let address = self.address;
        self.shared.set_hub(run_id.map(|id| HubRun { address, id }));
        self.shared.set_connected(true);
    }
}
