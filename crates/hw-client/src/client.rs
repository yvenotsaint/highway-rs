//! The TCP connection and the state kept from its messages.

use std::collections::VecDeque;
use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_lvc::{OrderBook, MAX_BOOK_DEPTH};
use hw_proto::{
    decode_server_msg, encode_heartbeat, encode_login, encode_subscribe, encode_subscribe_classes,
    encode_unsubscribe, ProtoError, ServerMsg,
};
use hw_types::{flags, InstrumentId, KeyId, Names, Seq};

use crate::{ClientError, SnapshotRow, SubSummary};

/// Time the server has to answer a login or a subscribe.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// A snapshot that has started counts as complete after this long without a message.
const SNAPSHOT_QUIET: Duration = Duration::from_millis(200);

/// Synchronous Highway TCP binary client.
pub struct HighwayClient {
    stream: TcpStream,
    in_buf: Vec<u8>,
    out_buf: Vec<u8>,
    read_tmp: [u8; 8192],
    next_req_id: u32,
    pub session_id: u32,
    pub heartbeat_ms: u32,
    paths: HashMap<InstrumentId, String, RandomState>,
    by_path: HashMap<String, InstrumentId, RandomState>,
    names: HashMap<InstrumentId, Names, RandomState>,
    books: HashMap<InstrumentId, OrderBook, RandomState>,
    pending_events: VecDeque<ServerMsg>,
}

/// Strip an optional `OB.` / `OB10.` / `OB20.` / `OB50.` virtual prefix from a path.
fn strip_ob_prefix(path: &str) -> &str {
    let path = path.trim();
    match path.split_once('.') {
        Some((head, rest)) if is_ob_prefix(head) => rest,
        _ => path,
    }
}

fn is_ob_prefix(head: &str) -> bool {
    head.split_at_checked(2).is_some_and(|(ob, depth)| {
        ob.eq_ignore_ascii_case("OB")
            && (depth.is_empty() || depth.parse().is_ok_and(|d: usize| (1..=50).contains(&d)))
    })
}

fn timed_out(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// Whether `deadline` has passed. `None` is too far away to be represented.
fn has_passed(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|at| Instant::now() >= at)
}

impl HighwayClient {
    pub fn connect(addr: &str, token: &str, client_name: &str) -> Result<Self, ClientError> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(ANSWER_TIMEOUT))?;
        // CANCEL-SAFE: bytes read before a timeout stay in `in_buf`.

        let mut client = Self {
            stream,
            in_buf: Vec::with_capacity(16 * 1024),
            out_buf: Vec::with_capacity(4096),
            read_tmp: [0u8; 8192],
            next_req_id: 1,
            session_id: 0,
            heartbeat_ms: 1000,
            paths: HashMap::with_hasher(RandomState::new()),
            by_path: HashMap::with_hasher(RandomState::new()),
            names: HashMap::with_hasher(RandomState::new()),
            books: HashMap::with_hasher(RandomState::new()),
            pending_events: VecDeque::new(),
        };

        encode_login(&mut client.out_buf, token, client_name);
        client.stream.write_all(&client.out_buf)?;

        let accepted = client.wait_for(|msg| {
            let ServerMsg::LoginAck {
                session_id,
                heartbeat_ms,
                ok,
            } = *msg
            else {
                return None;
            };
            Some(ok.then_some((session_id, heartbeat_ms)))
        })?;
        (client.session_id, client.heartbeat_ms) = accepted.ok_or(ClientError::LoginRejected)?;
        Ok(client)
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.stream.set_read_timeout(timeout)
        // CANCEL-SAFE: bytes read before a timeout stay in `in_buf`.
    }

    pub fn path_for(&self, inst: InstrumentId) -> Option<&str> {
        self.paths.get(&inst).map(String::as_str)
    }

    /// What the exchange calls the instrument. Only known after a subscription with
    /// `CLASS_NAMES`, and only if the adapter says it.
    pub fn names_for(&self, inst: InstrumentId) -> Option<&Names> {
        self.names.get(&inst)
    }

    pub fn book_for(&self, inst: InstrumentId) -> Option<&OrderBook> {
        self.books.get(&inst)
    }

    /// Look up the local `OrderBook` by canonical or `OB.`/`OB20.`-prefixed path.
    pub fn book_by_path(&self, path: &str) -> Option<&OrderBook> {
        let canonical = strip_ob_prefix(path);
        let inst = self
            .by_path
            .get(canonical)
            .or_else(|| self.by_path.get(&canonical.to_ascii_uppercase()))?;
        self.books.get(inst)
    }

    /// Resolve a level-addressed field such as `"BID_PX_1"`, `"ASK_QTY_5"`, `"BID_CNT_2"`
    /// on `"OB.MOEX.TQBR.LKOH"` (or `"MOEX.TQBR.LKOH"`).
    pub fn get_book_field(&self, path: &str, field: &str) -> Option<i64> {
        self.book_by_path(path)?.get_field(field)
    }

    pub fn send_heartbeat(&mut self, ts_ns: u64) -> Result<(), ClientError> {
        self.out_buf.clear();
        encode_heartbeat(&mut self.out_buf, ts_ns);
        self.stream.write_all(&self.out_buf)?;
        Ok(())
    }

    pub fn subscribe(
        &mut self,
        pattern: &str,
        key_mask: u128,
        throttle_ms: u32,
    ) -> Result<SubSummary, ClientError> {
        self.request_subscription(|out, req_id| {
            encode_subscribe(out, req_id, throttle_ms, key_mask, pattern);
        })
    }

    /// Subscribe with explicit `class_mask` (`CLASS_KV`, `CLASS_BOOK`, `CLASS_TRADE`,
    /// `CLASS_NAMES`).
    pub fn subscribe_classes(
        &mut self,
        pattern: &str,
        key_mask: u128,
        class_mask: u8,
        throttle_ms: u32,
    ) -> Result<SubSummary, ClientError> {
        self.request_subscription(|out, req_id| {
            encode_subscribe_classes(out, req_id, throttle_ms, key_mask, class_mask, pattern);
        })
    }

    /// End a subscription, by the `req_id` of its [`SubSummary`]. What other subscriptions ask
    /// for goes on, and messages that were already sent still arrive.
    pub fn unsubscribe(&mut self, req_id: u32) -> Result<(), ClientError> {
        self.out_buf.clear();
        encode_unsubscribe(&mut self.out_buf, req_id);
        self.stream.write_all(&self.out_buf)?;
        Ok(())
    }

    /// Send the request that `encode` writes for a new request id, and wait for its ack.
    fn request_subscription(
        &mut self,
        encode: impl FnOnce(&mut Vec<u8>, u32),
    ) -> Result<SubSummary, ClientError> {
        let sent_id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);
        self.out_buf.clear();
        encode(&mut self.out_buf, sent_id);
        self.stream.write_all(&self.out_buf)?;

        self.wait_for(|msg| {
            let ServerMsg::SubAck {
                req_id,
                resolved_count,
                snapshot_seq,
            } = *msg
            else {
                return None;
            };
            (req_id == sent_id).then_some(SubSummary {
                req_id,
                resolved_count,
                snapshot_seq,
            })
        })
    }

    /// Read until `accept` takes a message. The others are kept for `next_event`.
    fn wait_for<T>(&mut self, accept: impl Fn(&ServerMsg) -> Option<T>) -> Result<T, ClientError> {
        let deadline = Instant::now().checked_add(ANSWER_TIMEOUT);
        loop {
            match self.read_next_from_wire() {
                Ok(msg) => match accept(&msg) {
                    Some(answer) => return Ok(answer),
                    None => self.pending_events.push_back(msg),
                },
                Err(ClientError::Io(e)) if timed_out(&e) && !has_passed(deadline) => continue,
                Err(e) => return Err(e),
            }
            // A server that keeps sending other messages must not hold the caller forever.
            if has_passed(deadline) {
                return Err(ClientError::Timeout);
            }
        }
    }

    /// Subscribe and collect the initial `SNAPSHOT` image for all matched instruments.
    pub fn fetch_snapshot(
        &mut self,
        pattern: &str,
        key_mask: u128,
        timeout: Duration,
    ) -> Result<Vec<SnapshotRow>, ClientError> {
        let sub = self.subscribe(pattern, key_mask, 0)?;
        if sub.resolved_count == 0 {
            return Ok(Vec::new());
        }
        let deadline = Instant::now().checked_add(timeout);
        let expected = usize::try_from(sub.resolved_count).unwrap_or(usize::MAX);

        // Setting a timeout can fail once the server has closed the connection. What it sent
        // before that is still readable, and reading a closed connection never waits.
        let callers_timeout = self.stream.read_timeout();
        let shortened = self.stream.set_read_timeout(Some(SNAPSHOT_QUIET)).is_ok();
        // CANCEL-SAFE: bytes read before a timeout stay in `in_buf`.
        let rows = self.collect_snapshot(expected, deadline);
        if let (true, Ok(previous)) = (shortened, callers_timeout) {
            // Fails only on a closed connection, which the next read reports.
            drop(self.set_read_timeout(previous));
            // CANCEL-SAFE: as above.
        }
        rows
    }

    fn collect_snapshot(
        &mut self,
        expected: usize,
        deadline: Option<Instant>,
    ) -> Result<Vec<SnapshotRow>, ClientError> {
        let mut rows: HashMap<InstrumentId, SnapshotRow, RandomState> =
            HashMap::with_hasher(RandomState::new());
        while rows.len() < expected && !has_passed(deadline) {
            match self.next_event() {
                Ok(ServerMsg::KvBatch {
                    inst,
                    seq,
                    flags,
                    pairs,
                }) if (flags & flags::SNAPSHOT) != 0 => {
                    rows.insert(inst, self.snapshot_row(inst, seq, pairs));
                }
                Ok(_) => {}
                Err(ClientError::Io(e)) if timed_out(&e) => {
                    if !rows.is_empty() {
                        break;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(rows.into_values().collect())
    }

    fn snapshot_row(&self, inst: InstrumentId, seq: Seq, pairs: Vec<(KeyId, i64)>) -> SnapshotRow {
        SnapshotRow {
            inst,
            path: self
                .path_for(inst)
                .map_or_else(|| format!("INST.{inst}"), str::to_owned),
            seq,
            fields: pairs.into_iter().collect(),
        }
    }

    /// Read and decode the next `ServerMsg`, updating local `PathInfo` and `OrderBook` state automatically.
    pub fn next_event(&mut self) -> Result<ServerMsg, ClientError> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Ok(ev);
        }
        self.read_next_from_wire()
    }

    fn read_next_from_wire(&mut self) -> Result<ServerMsg, ClientError> {
        loop {
            match decode_server_msg(&self.in_buf) {
                Ok((consumed, msg)) => {
                    self.in_buf.drain(..consumed);
                    self.remember(&msg);
                    return Ok(msg);
                }
                Err(ProtoError::Incomplete) => self.read_more()?,
                Err(e) => return Err(ClientError::Proto(e)),
            }
        }
    }

    fn read_more(&mut self) -> Result<(), ClientError> {
        match self.stream.read(&mut self.read_tmp) {
            Ok(0) => Err(ClientError::Disconnected),
            Ok(count) => {
                // Always in range: a read returns at most the length of its buffer.
                let bytes = self.read_tmp.get(..count).unwrap_or(&self.read_tmp);
                self.in_buf.extend_from_slice(bytes);
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Update the known paths and order books.
    fn remember(&mut self, msg: &ServerMsg) {
        match msg {
            ServerMsg::PathInfo { inst, path } => {
                self.paths.insert(*inst, path.clone());
                self.by_path.insert(path.clone(), *inst);
            }
            ServerMsg::NameInfo { inst, names } => {
                self.names.insert(*inst, names.clone());
            }
            ServerMsg::BookSnap {
                inst,
                seq,
                decimals,
                bids,
                asks,
            } => self
                .book_mut(*inst)
                .apply_snapshot(*inst, *seq, *decimals, bids, asks),
            ServerMsg::BookDelta {
                inst,
                seq,
                rpt_seq,
                decimals,
                ops,
            } => self
                .book_mut(*inst)
                .apply_ops(*inst, *seq, *rpt_seq, *decimals, ops),
            ServerMsg::LoginAck { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::KvBatch { .. }
            | ServerMsg::Trade { .. }
            | ServerMsg::Status { .. }
            | ServerMsg::Heartbeat { .. } => {}
        }
    }

    fn book_mut(&mut self, inst: InstrumentId) -> &mut OrderBook {
        self.books
            .entry(inst)
            .or_insert_with(|| OrderBook::with_max_depth(MAX_BOOK_DEPTH))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_only_order_book_prefixes() {
        for (path, stripped) in [
            ("OB.A.B.C", "A.B.C"),
            (" ob20.A.B.C ", "A.B.C"),
            ("OB50.A", "A"),
            ("OB51.A", "OB51.A"),
            ("OB0.A", "OB0.A"),
            ("OBX.A", "OBX.A"),
            ("O.A", "O.A"),
            ("MOEX.TQBR.SBER", "MOEX.TQBR.SBER"),
            ("OB", "OB"),
            ("", ""),
            // Byte 2 lies inside a character.
            ("a\u{20ac}.X", "a\u{20ac}.X"),
        ] {
            assert_eq!(strip_ob_prefix(path), stripped, "{path:?}");
        }
    }
}
