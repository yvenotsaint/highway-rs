#![forbid(unsafe_code)]

//! Thread-per-core `mio` (epoll/kqueue) distribution gateway for Highway.
//!
//! Features:
//! - Key-mask (`u128`) subscription filtering per `(session, instrument)`
//! - Conflation via dirty-key bitsets when throttled or above high watermark
//! - Non-blocking broadcast ring drain with automatic LVC resync on overrun
//! - Bounded per-session output buffers (64 KB initial, 1 MB cap)

pub mod rbac;

pub use rbac::{RbacConfig, RbacMode, RbacPolicy, RoleConfig, SessionAcl, TokenConfig};

use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::{HashMap, HashSet};
use hw_lvc::{InstrumentRegistry, Lvc};
use hw_proto::{
    decode_client_msg, encode_book_delta, encode_book_snap, encode_heartbeat, encode_kv_batch,
    encode_login_ack, encode_path_info, encode_status, encode_sub_ack, encode_trade, ClientMsg,
    ProtoError,
};
use hw_ring::{BroadcastReader, BroadcastRing, ReadOutcome};
use hw_types::keys::{KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_OFFER, KEY_OFFERDEPTH, KEY_QTY, KEY_TIME};
use hw_types::{
    flags, stream_class, InstrumentId, KeyId, RecordKind, SourceId, SourceStatus,
    MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT, MAX_SLOTS,
};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};
use smallvec::SmallVec;
use log::{debug, info, warn};

const LISTENER_TOKEN: Token = Token(0);
const INITIAL_OUT_BUF_CAP: usize = 64 * 1024;
const HIGH_WATERMARK_BYTES: usize = 768 * 1024;
const MAX_OUT_BUF_BYTES: usize = 1024 * 1024;
const MAX_RING_BATCH: usize = 1024;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub bind_addr: SocketAddr,
    pub max_sessions: usize,
    pub heartbeat_ms: u32,
    pub rbac: RbacPolicy,
}

/// Parse an optional virtual order-book route prefix:
/// - `"OB.MOEX.TQBR.LKOH"` -> `Some((None, "MOEX.TQBR.LKOH"))` (use server `book_depth`)
/// - `"OB10.MOEX.TQBR.LKOH"` -> `Some((Some(10), "MOEX.TQBR.LKOH"))`
/// - `"OB20.MOEX.TQBR.*"` -> `Some((Some(20), "MOEX.TQBR.*"))`
/// - `"OB50.MOEX.RFUD.SIH6"` -> `Some((Some(50), "MOEX.RFUD.SIH6"))`
pub fn parse_ob_prefix(pattern: &str) -> Option<(Option<usize>, &str)> {
    let p = pattern.trim();
    let (head, rest) = p.split_once('.')?;
    if head.eq_ignore_ascii_case("OB") {
        return Some((None, rest));
    }
    if head.len() > 2 && head[..2].eq_ignore_ascii_case("OB") {
        if let Ok(depth) = head[2..].parse::<usize>() {
            if (1..=50).contains(&depth) {
                return Some((Some(depth), rest));
            }
        }
    }
    None
}

#[derive(Debug, Clone, Copy, Default)]
struct SubEntry {
    key_mask: u128,
    class_mask: u8,
    /// `0` means use server's `lvc.book_depth()`; `1..=50` clips snapshots and deltas.
    book_depth: u8,
}

struct Session {
    id: u32,
    stream: TcpStream,
    in_buf: Vec<u8>,
    out_buf: Vec<u8>,
    out_head: usize,
    throttle_ms: u32,
    last_flush: Instant,
    authenticated: bool,
    acl: SessionAcl,
    /// `inst -> SubEntry` for this session's subscriptions.
    subs: HashMap<InstrumentId, SubEntry, RandomState>,
    /// Dirty KV keys waiting for conflated flush (throttled or backpressured).
    dirty: HashMap<InstrumentId, u128, RandomState>,
    /// Dirty books waiting for conflated `BookSnap` flush.
    dirty_books: HashSet<InstrumentId, RandomState>,
    /// Pre-allocated scratch buffer for encoding KV pairs without heap allocs.
    scratch_pairs: Vec<(KeyId, i64)>,
}

impl Session {
    fn new(id: u32, stream: TcpStream) -> Self {
        Self {
            id,
            stream,
            in_buf: Vec::with_capacity(4096),
            out_buf: Vec::with_capacity(INITIAL_OUT_BUF_CAP),
            out_head: 0,
            throttle_ms: 0,
            last_flush: Instant::now(),
            authenticated: false,
            acl: SessionAcl::market_only("unauthenticated", false),
            subs: HashMap::with_hasher(RandomState::new()),
            dirty: HashMap::with_hasher(RandomState::new()),
            dirty_books: HashSet::with_hasher(RandomState::new()),
            scratch_pairs: Vec::with_capacity(MAX_SLOTS),
        }
    }

    #[inline]
    fn pending_bytes(&self) -> usize {
        self.out_buf.len().saturating_sub(self.out_head)
    }

    #[inline]
    fn is_conflating(&self) -> bool {
        self.throttle_ms > 0 || self.pending_bytes() >= HIGH_WATERMARK_BYTES
    }

    fn flush_socket(&mut self) -> io::Result<()> {
        while self.out_head < self.out_buf.len() {
            match self.stream.write(&self.out_buf[self.out_head..]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "peer closed write half",
                    ));
                }
                Ok(n) => {
                    self.out_head += n;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        if self.out_head == self.out_buf.len() {
            self.out_buf.clear();
            self.out_head = 0;
        } else if self.out_head > 32 * 1024 {
            self.out_buf.drain(..self.out_head);
            self.out_head = 0;
        }
        Ok(())
    }

    fn send_snapshot_from_lvc(&mut self, lvc: &Lvc, inst: InstrumentId, mask: u128) {
        let Some(rec) = lvc.read(inst) else {
            return;
        };
        let available = rec.populated_mask() & mask;
        if available == 0 {
            return;
        }
        self.scratch_pairs.clear();
        let mut bits = available;
        while bits != 0 {
            let bit = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            if bit < MAX_SLOTS {
                self.scratch_pairs.push((bit as KeyId, rec.slots[bit]));
            }
        }
        if !self.scratch_pairs.is_empty() && self.pending_bytes() < MAX_OUT_BUF_BYTES {
            encode_kv_batch(
                &mut self.out_buf,
                inst,
                rec.seq,
                flags::SNAPSHOT,
                &self.scratch_pairs,
            );
        }
    }

    fn send_book_snapshot_from_lvc(&mut self, lvc: &Lvc, inst: InstrumentId, depth_cap: u8) {
        let Some(book) = lvc.read_book(inst) else {
            return;
        };
        if self.pending_bytes() >= MAX_OUT_BUF_BYTES {
            return;
        }
        let max_d = if depth_cap == 0 {
            lvc.book_depth()
        } else {
            (depth_cap as usize).min(lvc.book_depth())
        };
        let bids: Vec<(i64, i64, u32)> = book
            .bid_slice()
            .iter()
            .take(max_d)
            .map(|l| (l.price, l.qty, l.num_orders))
            .collect();
        let asks: Vec<(i64, i64, u32)> = book
            .ask_slice()
            .iter()
            .take(max_d)
            .map(|l| (l.price, l.qty, l.num_orders))
            .collect();
        encode_book_snap(&mut self.out_buf, inst, book.seq, book.decimals, &bids, &asks);
    }
}

/// Runs a single-threaded `mio` gateway loop (accept + sessions + broadcast fan-out).
pub struct GatewayServer {
    cfg: GatewayConfig,
    lvc: Arc<Lvc>,
    registry: Arc<InstrumentRegistry>,
    reader: BroadcastReader,
    /// Reverse index: `InstrumentId -> list of session tokens`.
    sub_index: Vec<SmallVec<[usize; 4]>>,
}

impl GatewayServer {
    pub fn new(
        cfg: GatewayConfig,
        lvc: Arc<Lvc>,
        registry: Arc<InstrumentRegistry>,
        ring: &Arc<BroadcastRing>,
    ) -> Self {
        let cap = lvc.capacity();
        Self {
            cfg,
            lvc,
            registry,
            reader: ring.reader(),
            sub_index: vec![SmallVec::new(); cap],
        }
    }

    /// Run the gateway until `shutdown` becomes true. Returns the bound address via `on_bound`.
    pub fn run(
        mut self,
        shutdown: Arc<AtomicBool>,
        on_bound: Option<std::sync::mpsc::Sender<SocketAddr>>,
    ) -> io::Result<()> {
        let mut poll = Poll::new()?;
        let mut events = Events::with_capacity(1024);
        let mut listener = TcpListener::bind(self.cfg.bind_addr)?;
        let local_addr = listener.local_addr()?;
        info!("hw-gateway listening on {local_addr}");
        if let Some(tx) = on_bound {
            let _ = tx.send(local_addr);
        }

        poll.registry()
            .register(&mut listener, LISTENER_TOKEN, Interest::READABLE)?;

        let mut sessions: HashMap<usize, Session, RandomState> =
            HashMap::with_hasher(RandomState::new());
        let mut next_token: usize = 1;
        let mut read_scratch = [0u8; 4096];
        let mut pair_scratch: Vec<(KeyId, i64)> = Vec::with_capacity(MAX_KV_PAIRS_PER_SLOT);

        while !shutdown.load(Ordering::Relaxed) {
            poll.poll(&mut events, Some(Duration::from_millis(1)))?;

            // 1. Handle socket readiness (accept / read / write).
            let mut to_close: SmallVec<[usize; 8]> = SmallVec::new();
            for event in &events {
                if event.token() == LISTENER_TOKEN {
                    loop {
                        match listener.accept() {
                            Ok((mut stream, peer)) => {
                                if sessions.len() >= self.cfg.max_sessions {
                                    warn!("max_sessions reached; rejecting {peer}");
                                    drop(stream);
                                    continue;
                                }
                                let _ = stream.set_nodelay(true);
                                let tok = next_token;
                                next_token = next_token.wrapping_add(1).max(1);
                                if poll
                                    .registry()
                                    .register(
                                        &mut stream,
                                        Token(tok),
                                        Interest::READABLE | Interest::WRITABLE,
                                    )
                                    .is_ok()
                                {
                                    debug!("client connected session={tok} peer={peer}");
                                    sessions.insert(tok, Session::new(tok as u32, stream));
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                            Err(e) => {
                                warn!("accept error: {e}");
                                break;
                            }
                        }
                    }
                    continue;
                }

                let tok = event.token().0;
                if let Some(sess) = sessions.get_mut(&tok) {
                    if event.is_readable() {
                        loop {
                            match sess.stream.read(&mut read_scratch) {
                                Ok(0) => {
                                    to_close.push(tok);
                                    break;
                                }
                                Ok(n) => sess.in_buf.extend_from_slice(&read_scratch[..n]),
                                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                                Err(_) => {
                                    to_close.push(tok);
                                    break;
                                }
                            }
                        }
                        self.process_client_frames(tok, sess);
                    }
                    if event.is_writable() && sess.flush_socket().is_err() {
                        to_close.push(tok);
                    }
                }
            }

            // 2. Drain up to MAX_RING_BATCH records from BroadcastRing and fan out.
            for _ in 0..MAX_RING_BATCH {
                match self.reader.try_read() {
                    ReadOutcome::Empty => break,
                    ReadOutcome::Overrun {
                        missed_seq,
                        latest_seq,
                    } => {
                        warn!("gateway broadcast overrun missed={missed_seq} latest={latest_seq}; resyncing");
                        for sess in sessions.values_mut() {
                            encode_status(
                                &mut sess.out_buf,
                                SourceId::System as u16,
                                0,
                                SourceStatus::Gap,
                            );
                            let subs: Vec<(InstrumentId, SubEntry)> =
                                sess.subs.iter().map(|(&i, &e)| (i, e)).collect();
                            for (inst, sub) in subs {
                                if (sub.class_mask & stream_class::CLASS_KV) != 0 {
                                    sess.send_snapshot_from_lvc(&self.lvc, inst, sub.key_mask);
                                }
                                if (sub.class_mask & stream_class::CLASS_BOOK) != 0 {
                                    sess.send_book_snapshot_from_lvc(&self.lvc, inst, sub.book_depth);
                                }
                            }
                        }
                        break;
                    }
                    ReadOutcome::Record(slot) => {
                        if slot.kind() == RecordKind::KvUpdate {
                            let Some(kv) = slot.as_kv_update() else {
                                continue;
                            };
                            let inst = slot.hdr.inst as usize;
                            let Some(subscribers) = self.sub_index.get(inst) else {
                                continue;
                            };
                            if subscribers.is_empty() {
                                continue;
                            }
                            let count = (kv.count as usize).min(MAX_KV_PAIRS_PER_SLOT);
                            let mut changed_mask = 0u128;
                            for i in 0..count {
                                let k = kv.key_ids[i];
                                if (k as usize) < MAX_SLOTS {
                                    changed_mask |= 1u128 << k;
                                }
                            }
                            for &tok in subscribers {
                                let Some(sess) = sessions.get_mut(&tok) else {
                                    continue;
                                };
                                let Some(&sub) = sess.subs.get(&slot.hdr.inst) else {
                                    continue;
                                };
                                if (sub.class_mask & stream_class::CLASS_KV) == 0 {
                                    continue;
                                }
                                let hit = changed_mask & sub.key_mask;
                                if hit == 0 {
                                    continue;
                                }
                                if sess.is_conflating() {
                                    *sess.dirty.entry(slot.hdr.inst).or_insert(0) |= hit;
                                } else {
                                    pair_scratch.clear();
                                    for i in 0..count {
                                        let k = kv.key_ids[i];
                                        if (k as usize) < MAX_SLOTS && (hit & (1u128 << k)) != 0 {
                                            pair_scratch.push((k, kv.values[i]));
                                        }
                                    }
                                    if !pair_scratch.is_empty() {
                                        encode_kv_batch(
                                            &mut sess.out_buf,
                                            slot.hdr.inst,
                                            slot.hdr.seq,
                                            slot.hdr.flags,
                                            &pair_scratch,
                                        );
                                    }
                                }
                            }
                        } else if slot.kind() == RecordKind::BookDelta {
                            let Some(bd) = slot.as_book_delta() else {
                                continue;
                            };
                            let inst = slot.hdr.inst as usize;
                            let Some(subscribers) = self.sub_index.get(inst) else {
                                continue;
                            };
                            if subscribers.is_empty() {
                                continue;
                            }
                            let count = (bd.count as usize).min(MAX_BOOK_OPS_PER_SLOT);
                            let bbo_mask = (1u128 << KEY_BID)
                                | (1u128 << KEY_OFFER)
                                | (1u128 << KEY_BIDDEPTH)
                                | (1u128 << KEY_OFFERDEPTH);
                            for &tok in subscribers {
                                let Some(sess) = sessions.get_mut(&tok) else {
                                    continue;
                                };
                                let Some(&sub) = sess.subs.get(&slot.hdr.inst) else {
                                    continue;
                                };
                                if (sub.class_mask & stream_class::CLASS_BOOK) != 0 {
                                    if sess.is_conflating() {
                                        sess.dirty_books.insert(slot.hdr.inst);
                                    } else if sub.book_depth == 0 {
                                        encode_book_delta(
                                            &mut sess.out_buf,
                                            slot.hdr.inst,
                                            slot.hdr.seq,
                                            bd.rpt_seq,
                                            bd.decimals,
                                            &bd.ops[..count],
                                        );
                                    } else {
                                        let mut clipped = [hw_types::BookLevelOp::default(); MAX_BOOK_OPS_PER_SLOT];
                                        let mut n = 0usize;
                                        for &op in &bd.ops[..count] {
                                            let is_clear = op.action == hw_types::book_action::CLEAR_BOOK
                                                || op.action == hw_types::book_action::CLEAR_SIDE;
                                            if is_clear || op.level == 0xFF || op.level < sub.book_depth {
                                                clipped[n] = op;
                                                n += 1;
                                            }
                                        }
                                        if n > 0 {
                                            encode_book_delta(
                                                &mut sess.out_buf,
                                                slot.hdr.inst,
                                                slot.hdr.seq,
                                                bd.rpt_seq,
                                                bd.decimals,
                                                &clipped[..n],
                                            );
                                        }
                                    }
                                }
                                // Also notify KV-only subscribers when L1 BBO is in their key mask.
                                if (sub.class_mask & stream_class::CLASS_KV) != 0 && (sub.key_mask & bbo_mask) != 0 {
                                    let hit = sub.key_mask & bbo_mask;
                                    if sess.is_conflating() {
                                        *sess.dirty.entry(slot.hdr.inst).or_insert(0) |= hit;
                                    } else {
                                        sess.send_snapshot_from_lvc(&self.lvc, slot.hdr.inst, hit);
                                    }
                                }
                            }
                        } else if slot.kind() == RecordKind::Trade {
                            let Some(tr) = slot.as_trade() else {
                                continue;
                            };
                            let inst = slot.hdr.inst as usize;
                            let Some(subscribers) = self.sub_index.get(inst) else {
                                continue;
                            };
                            if subscribers.is_empty() {
                                continue;
                            }
                            let last_mask = (1u128 << KEY_LAST) | (1u128 << KEY_QTY) | (1u128 << KEY_TIME);
                            for &tok in subscribers {
                                let Some(sess) = sessions.get_mut(&tok) else {
                                    continue;
                                };
                                let Some(&sub) = sess.subs.get(&slot.hdr.inst) else {
                                    continue;
                                };
                                // RELIABLE event class: Trades are NEVER conflated.
                                if (sub.class_mask & stream_class::CLASS_TRADE) != 0 {
                                    if sess.pending_bytes() < MAX_OUT_BUF_BYTES {
                                        encode_trade(
                                            &mut sess.out_buf,
                                            slot.hdr.inst,
                                            slot.hdr.seq,
                                            slot.hdr.ts_venue,
                                            tr.trade_id,
                                            tr.price,
                                            tr.qty,
                                            tr.aggressor_side,
                                            tr.decimals,
                                        );
                                    } else {
                                        encode_status(
                                            &mut sess.out_buf,
                                            slot.hdr.source,
                                            slot.hdr.inst,
                                            SourceStatus::SlowConsumer,
                                        );
                                        encode_status(
                                            &mut sess.out_buf,
                                            slot.hdr.source,
                                            slot.hdr.inst,
                                            SourceStatus::Gap,
                                        );
                                    }
                                }
                                // Sync LAST/QTY/TIME to KV subscribers if requested.
                                if (sub.class_mask & stream_class::CLASS_KV) != 0 && (sub.key_mask & last_mask) != 0 {
                                    let hit = sub.key_mask & last_mask;
                                    if sess.is_conflating() {
                                        *sess.dirty.entry(slot.hdr.inst).or_insert(0) |= hit;
                                    } else {
                                        sess.send_snapshot_from_lvc(&self.lvc, slot.hdr.inst, hit);
                                    }
                                }
                            }
                        } else if slot.kind() == RecordKind::Status {
                            if let Some(st) = slot.as_status() {
                                let status = SourceStatus::from_u8(st.status);
                                for sess in sessions.values_mut() {
                                    if sess.pending_bytes() < MAX_OUT_BUF_BYTES {
                                        encode_status(
                                            &mut sess.out_buf,
                                            slot.hdr.source,
                                            slot.hdr.inst,
                                            status,
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // 3. Drain conflated dirty sets for due sessions and flush sockets.
            let now = Instant::now();
            for (&tok, sess) in sessions.iter_mut() {
                if (!sess.dirty.is_empty() || !sess.dirty_books.is_empty())
                    && sess.pending_bytes() < HIGH_WATERMARK_BYTES
                    && now.duration_since(sess.last_flush)
                        >= Duration::from_millis(sess.throttle_ms as u64)
                {
                    let dirty_items: Vec<(InstrumentId, u128)> = sess.dirty.drain().collect();
                    for (inst, mask) in dirty_items {
                        sess.send_snapshot_from_lvc(&self.lvc, inst, mask);
                    }
                    let dirty_books: Vec<InstrumentId> = sess.dirty_books.drain().collect();
                    for inst in dirty_books {
                        let depth_cap = sess.subs.get(&inst).map(|s| s.book_depth).unwrap_or(0);
                        sess.send_book_snapshot_from_lvc(&self.lvc, inst, depth_cap);
                    }
                    sess.last_flush = now;
                }
                if sess.pending_bytes() > 0 && sess.flush_socket().is_err() {
                    to_close.push(tok);
                }
            }

            // 4. Clean up disconnected sessions.
            for tok in to_close {
                if let Some(mut sess) = sessions.remove(&tok) {
                    let _ = poll.registry().deregister(&mut sess.stream);
                    for inst in sess.subs.keys() {
                        if let Some(list) = self.sub_index.get_mut(*inst as usize) {
                            list.retain(|t| *t != tok);
                        }
                    }
                    debug!("client disconnected session={tok}");
                }
            }
        }
        Ok(())
    }

    fn process_client_frames(&mut self, tok: usize, sess: &mut Session) {
        loop {
            match decode_client_msg(&sess.in_buf) {
                Ok((consumed, msg)) => {
                    sess.in_buf.drain(..consumed);
                    match msg {
                        ClientMsg::Login { token, client_name } => {
                            if let Some(acl) = self.cfg.rbac.authenticate(&token, &client_name) {
                                info!(
                                    "session={} login ok principal={} client={client_name}",
                                    sess.id, acl.principal
                                );
                                sess.acl = acl;
                                sess.authenticated = true;
                                encode_login_ack(&mut sess.out_buf, sess.id, self.cfg.heartbeat_ms, true);
                            } else {
                                warn!("session={} login rejected client={client_name}", sess.id);
                                sess.authenticated = false;
                                encode_login_ack(&mut sess.out_buf, sess.id, self.cfg.heartbeat_ms, false);
                            }
                        }
                        ClientMsg::Subscribe {
                            req_id,
                            throttle_ms,
                            key_mask,
                            class_mask,
                            pattern,
                        } => {
                            sess.throttle_ms = throttle_ms;
                            // Virtual `OB.` / `OB10.` / `OB20.` / `OB50.` prefix routes directly
                            // to `CLASS_BOOK` on the underlying canonical instrument path.
                            let (effective_pat, eff_classes, req_depth) =
                                if let Some((depth_opt, inner)) = parse_ob_prefix(&pattern) {
                                    (
                                        inner,
                                        stream_class::CLASS_BOOK,
                                        depth_opt.unwrap_or(0) as u8,
                                    )
                                } else {
                                    (pattern.as_str(), class_mask, 0u8)
                                };
                            let raw_ids = self.registry.match_pattern(effective_pat);
                            // RBAC filter at SUBSCRIBE: market data is always open; `PRIV.*`
                            // paths require matching `sess.acl` (zero existence leakage &
                            // zero per-tick RBAC overhead during live fan-out).
                            let ids: Vec<InstrumentId> = raw_ids
                                .into_iter()
                                .filter(|&inst| {
                                    self.registry
                                        .meta_for(inst)
                                        .is_some_and(|m| sess.acl.allows_path(&m.path))
                                })
                                .collect();
                            if hw_types::is_private_path(effective_pat) || effective_pat == "*" {
                                info!(
                                    "audit principal={} subscribe={} authorized={}",
                                    sess.acl.principal,
                                    pattern,
                                    ids.len()
                                );
                            }
                            let snap_seq = self.reader.next_seq().saturating_sub(1);
                            encode_sub_ack(&mut sess.out_buf, req_id, ids.len() as u32, snap_seq);
                            for inst in ids {
                                let entry = sess.subs.entry(inst).or_default();
                                if (eff_classes & stream_class::CLASS_KV) != 0 {
                                    entry.key_mask |= key_mask;
                                }
                                entry.class_mask |= eff_classes;
                                if req_depth > 0 {
                                    entry.book_depth = if entry.book_depth == 0 {
                                        req_depth
                                    } else {
                                        entry.book_depth.max(req_depth)
                                    };
                                }
                                let depth_cap = entry.book_depth;
                                if let Some(list) = self.sub_index.get_mut(inst as usize) {
                                    if !list.contains(&tok) {
                                        list.push(tok);
                                    }
                                }
                                if let Some(meta) = self.registry.meta_for(inst) {
                                    encode_path_info(&mut sess.out_buf, inst, &meta.path);
                                }
                                if (eff_classes & stream_class::CLASS_KV) != 0 {
                                    sess.send_snapshot_from_lvc(&self.lvc, inst, key_mask);
                                }
                                if (eff_classes & stream_class::CLASS_BOOK) != 0 {
                                    sess.send_book_snapshot_from_lvc(&self.lvc, inst, depth_cap);
                                }
                            }
                        }
                        ClientMsg::Unsubscribe { .. } => {}
                        ClientMsg::Heartbeat { ts_ns } => {
                            encode_heartbeat(&mut sess.out_buf, ts_ns);
                        }
                    }
                }
                Err(ProtoError::Incomplete) => break,
                Err(_) => {
                    sess.in_buf.clear();
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_virtual_ob_prefixes_and_depths() {
        assert_eq!(
            parse_ob_prefix("OB.MOEX.TQBR.LKOH"),
            Some((None, "MOEX.TQBR.LKOH"))
        );
        assert_eq!(
            parse_ob_prefix("OB10.MOEX.TQBR.*"),
            Some((Some(10), "MOEX.TQBR.*"))
        );
        assert_eq!(
            parse_ob_prefix("ob20.MOEX.RFUD.SIH6"),
            Some((Some(20), "MOEX.RFUD.SIH6"))
        );
        assert_eq!(
            parse_ob_prefix("OB50.MOEX.TQBR.SBER"),
            Some((Some(50), "MOEX.TQBR.SBER"))
        );
        assert_eq!(parse_ob_prefix("MOEX.TQBR.LKOH"), None);
        assert_eq!(parse_ob_prefix("OB99.MOEX.TQBR.LKOH"), None);
    }
}
