//! The gateway's event loop: accepts clients, reads their frames and flushes their output.

use std::io::{self, Read};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_lvc::{InstrumentRegistry, Lvc};
use hw_ring::{BroadcastReader, BroadcastRing};
use hw_types::InstrumentId;
use log::{debug, info, warn};
use mio::event::Event;
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Registry, Token};
use smallvec::SmallVec;
use socket2::SockRef;

use crate::rbac::RbacPolicy;
use crate::session::{close_limit, Session, Sessions};
use crate::table_index;

const LISTENER_TOKEN: Token = Token(0);

/// Reads of one session in one loop pass, so that a fast sender cannot hold up the others.
const MAX_READS_PER_PASS: usize = 64;

/// The system keeps about this many bytes of a client that its line has not taken. It would keep
/// megabytes, and newer values would have to wait behind them.
const MAX_UNSENT: u32 = 16 * 1024;

/// Tokens of the sessions to close at the end of a loop pass. May hold one twice.
pub(crate) type Closing = SmallVec<[usize; 8]>;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub bind_addr: SocketAddr,
    pub max_sessions: usize,
    pub heartbeat_ms: u32,
    pub rbac: RbacPolicy,
}

/// When the gateway gives up on a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// For a connection without an accepted login.
    pub login: Duration,
    /// For a client that takes none of the output waiting for it.
    pub unread_output: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            login: Duration::from_secs(10),
            unread_output: Duration::from_secs(30),
        }
    }
}

/// Runs a single-threaded `mio` gateway loop (accept + sessions + broadcast fan-out).
pub struct GatewayServer {
    pub(crate) cfg: GatewayConfig,
    pub(crate) lvc: Arc<Lvc>,
    pub(crate) registry: Arc<InstrumentRegistry>,
    pub(crate) reader: BroadcastReader,
    /// Reverse index: `InstrumentId -> list of session tokens`.
    pub(crate) sub_index: Vec<SmallVec<[usize; 4]>>,
    /// How many instruments the patterns of the sessions were compared with.
    pub(crate) known: usize,
    next_token: usize,
    /// Tells clients whether the hub was restarted.
    pub(crate) run_id: u64,
    /// Queued output above which a session is closed.
    close_limit: usize,
    timeouts: Timeouts,
    /// New access rules, if they can change.
    pub(crate) policy_updates: Option<Receiver<RbacPolicy>>,
}

impl GatewayServer {
    pub fn new(
        cfg: GatewayConfig,
        lvc: Arc<Lvc>,
        registry: Arc<InstrumentRegistry>,
        ring: &Arc<BroadcastRing>,
    ) -> Self {
        let cap = lvc.capacity();
        let known = registry.len();
        Self {
            cfg,
            lvc,
            registry,
            reader: ring.reader(),
            sub_index: vec![SmallVec::new(); cap],
            known,
            next_token: 1,
            run_id: wall_clock_ns(),
            close_limit: close_limit(cap),
            timeouts: Timeouts::default(),
            policy_updates: None,
        }
    }

    /// Use other limits than those of [`Timeouts::default`].
    #[must_use]
    pub fn with_timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Take new access rules from `updates` while running. They also apply to the sessions that
    /// are connected.
    #[must_use]
    pub fn with_policy_updates(mut self, updates: Receiver<RbacPolicy>) -> Self {
        self.policy_updates = Some(updates);
        self
    }

    /// Run the gateway until `shutdown` becomes true. Returns the bound address via `on_bound`.
    ///
    /// # Errors
    ///
    /// If the address cannot be bound, or if polling fails.
    pub fn run(
        self,
        shutdown: Arc<AtomicBool>,
        on_bound: Option<Sender<SocketAddr>>,
    ) -> io::Result<()> {
        let listener = std::net::TcpListener::bind(self.cfg.bind_addr)?;
        self.run_on(listener, shutdown, on_bound)
    }

    /// Like [`GatewayServer::run`], on a socket that is already bound.
    ///
    /// # Errors
    ///
    /// If the socket cannot be used, or if polling fails.
    pub fn run_on(
        mut self,
        listener: std::net::TcpListener,
        shutdown: Arc<AtomicBool>,
        on_bound: Option<Sender<SocketAddr>>,
    ) -> io::Result<()> {
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(1024);
        listener.set_nonblocking(true)?;
        let mut listener = TcpListener::from_std(listener);
        let local_addr = listener.local_addr()?;
        info!("hw-gateway listening on {local_addr}");
        if on_bound.is_some_and(|tx| tx.send(local_addr).is_err()) {
            debug!("nobody waits for the bound address");
        }

        poll.registry()
            .register(&mut listener, LISTENER_TOKEN, Interest::READABLE)?;

        let mut sessions: Sessions = HashMap::with_hasher(RandomState::new());

        // ORDERING: a plain stop flag; no other data is published through it.
        while !shutdown.load(Ordering::Relaxed) {
            match poll.poll(&mut events, Some(Duration::from_millis(1))) {
                // A signal: look at the stop flag again.
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                polled => polled?,
            }

            self.serve_pass(&events, &listener, poll.registry(), &mut sessions);
        }
        Ok(())
    }

    /// Handle what one poll reported and what is waiting, and close the sessions that ended.
    fn serve_pass(
        &mut self,
        events: &Events,
        listener: &TcpListener,
        registry: &Registry,
        sessions: &mut Sessions,
    ) {
        let mut closing = Closing::new();
        // Before clients are read and records sent, which both depend on the rules.
        self.apply_policy_update(sessions, &mut closing);
        for event in events {
            if event.token() == LISTENER_TOKEN {
                self.accept_clients(listener, registry, sessions);
            } else {
                self.serve_client(event, sessions, &mut closing);
            }
        }
        self.resume_input(sessions, &mut closing);
        self.drain_ring(sessions);
        self.flush_sessions(sessions, &mut closing);
        for tok in closing {
            self.close_session(tok, registry, sessions);
        }
    }

    fn accept_clients(
        &mut self,
        listener: &TcpListener,
        registry: &Registry,
        sessions: &mut Sessions,
    ) {
        loop {
            match listener.accept() {
                Ok((_, peer)) if sessions.len() >= self.cfg.max_sessions => {
                    warn!("max_sessions reached; rejecting {peer}");
                }
                Ok((stream, peer)) => self.add_session(stream, peer, registry, sessions),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    warn!("accept error: {e}");
                    break;
                }
            }
        }
    }

    fn add_session(
        &mut self,
        mut stream: TcpStream,
        peer: SocketAddr,
        registry: &Registry,
        sessions: &mut Sessions,
    ) {
        if let Err(e) = stream.set_nodelay(true) {
            debug!("TCP_NODELAY not set for {peer}: {e}");
        }
        if let Err(e) = limit_unsent(&stream) {
            warn!("{peer} can get old values if it reads slowly: {e}");
        }
        let tok = self.next_token;
        self.next_token = tok.wrapping_add(1).max(1);
        let interest = Interest::READABLE | Interest::WRITABLE;
        match registry.register(&mut stream, Token(tok), interest) {
            Ok(()) => {
                debug!("client connected session={tok} peer={peer}");
                sessions.insert(tok, Session::new(wire_session_id(tok), stream));
            }
            Err(e) => warn!("cannot poll the connection of {peer}: {e}"),
        }
    }

    fn serve_client(&mut self, event: &Event, sessions: &mut Sessions, closing: &mut Closing) {
        let tok = event.token().0;
        let Some(sess) = sessions.get_mut(&tok) else {
            return;
        };
        if event.is_readable() {
            sess.input_waiting = true;
        }
        if event.is_writable() && sess.flush_socket().is_err() {
            closing.push(tok);
        }
    }

    /// Serve the input of every session that has some, as far as its output has room.
    fn resume_input(&mut self, sessions: &mut Sessions, closing: &mut Closing) {
        for (&tok, sess) in sessions.iter_mut() {
            if sess.input_waiting && !sess.is_closing && !self.serve_input(tok, sess) {
                closing.push(tok);
            }
        }
    }

    /// Read and handle input. Returns `false` if the connection is finished.
    ///
    /// Input is left in the socket while the client does not take its output, which in turn
    /// makes the client wait: its requests cannot pile up here.
    fn serve_input(&mut self, tok: usize, sess: &mut Session) -> bool {
        let mut chunk = [0u8; 4096];
        for _ in 0..MAX_READS_PER_PASS {
            self.process_client_frames(tok, sess);
            if !sess.has_room() {
                return true;
            }
            match sess.stream.read(&mut chunk) {
                Ok(0) => return false,
                // Always in range: a read returns at most the length of its buffer.
                Ok(n) => sess
                    .in_buf
                    .extend_from_slice(chunk.get(..n).unwrap_or(&chunk)),
                Err(e) => {
                    sess.input_waiting = false;
                    return e.kind() == io::ErrorKind::WouldBlock;
                }
            }
        }
        true
    }

    /// Encode conflated state that is due, flush every socket and give up on stuck clients.
    fn flush_sessions(&self, sessions: &mut Sessions, closing: &mut Closing) {
        let now = Instant::now();
        for (&tok, sess) in sessions.iter_mut().filter(|(_, sess)| !sess.is_closing) {
            sess.report_lost_trades();
            sess.flush_dirty(&self.lvc, &self.reader, now);
            if sess.flush_pending().is_err() {
                closing.push(tok);
            }
            let since_logout = now.saturating_duration_since(sess.logged_out_since);
            if !sess.authenticated && since_logout >= self.timeouts.login {
                info!("closing session={tok}: no login in time");
                closing.push(tok);
            }
            let is_stuck = sess.is_stuck(now, self.timeouts.unread_output);
            if is_stuck || sess.pending_bytes() > self.close_limit {
                warn!("closing session={tok}: it does not read its output");
                closing.push(tok);
            }
        }
    }

    fn close_session(&mut self, tok: usize, registry: &Registry, sessions: &mut Sessions) {
        let Some(mut sess) = sessions.remove(&tok) else {
            return;
        };
        if let Err(e) = registry.deregister(&mut sess.stream) {
            debug!("session={tok} was not polled: {e}");
        }
        for &inst in sess.subs.keys() {
            self.unindex(tok, inst);
        }
        debug!("client disconnected session={tok}");
    }

    /// Fan `inst` out to the session behind `tok`.
    pub(crate) fn index(&mut self, tok: usize, inst: InstrumentId) {
        if let Some(list) = self.sub_index.get_mut(table_index(inst)) {
            if !list.contains(&tok) {
                list.push(tok);
            }
        }
    }

    /// Stop the fan-out of `inst` to the session behind `tok`.
    pub(crate) fn unindex(&mut self, tok: usize, inst: InstrumentId) {
        if let Some(list) = self.sub_index.get_mut(table_index(inst)) {
            list.retain(|t| *t != tok);
        }
    }
}

/// What is on its way over a long line does not count, so the line can still be used in full.
#[cfg(target_os = "linux")]
fn limit_unsent(stream: &TcpStream) -> io::Result<()> {
    SockRef::from(stream).set_tcp_notsent_lowat(MAX_UNSENT)
}

/// Other systems are for development. There, what is on its way counts too.
#[cfg(not(target_os = "linux"))]
fn limit_unsent(stream: &TcpStream) -> io::Result<()> {
    let size = usize::try_from(MAX_UNSENT).unwrap_or(usize::MAX);
    SockRef::from(stream).set_send_buffer_size(size)
}

/// The time that adapters stamp their records with.
pub(crate) fn wall_clock_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// The low 32 bits of a token, which is what `LoginAck` has room for.
fn wire_session_id(tok: usize) -> u32 {
    const LOW_BITS: usize = 0xFFFF_FFFF;
    u32::try_from(tok & LOW_BITS).unwrap_or(u32::MAX)
}
