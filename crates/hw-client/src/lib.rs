#![forbid(unsafe_code)]

//! Rust client SDK for Highway (`hw-core` binary TCP protocol).
//!
//! Provides:
//! - `HighwayClient`: login, `subscribe`, streaming `next_event`, and one-shot `fetch_snapshot`
//! - `SnapshotRow`: decoded per-instrument KV map with path resolution and mark-price helpers

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_lvc::{OrderBook, MAX_BOOK_DEPTH};
use hw_proto::{
    decode_server_msg, encode_heartbeat, encode_login, encode_subscribe,
    encode_subscribe_classes, ProtoError, ServerMsg,
};
use hw_types::keys::{
    KEY_BID, KEY_CLOSEPRICE, KEY_DECIMALS, KEY_LAST, KEY_LCLOSEPRICE, KEY_MARK_PRICE, KEY_OFFER,
    KEY_QTY_DECIMALS, KEY_SETTLEPRICE, KEY_SETTLEPRICE_CLR, KEY_SRC_STATUS, KEY_THEORPRICE,
    KEY_TRADE_SESSION_DATE, KEY_UPDATETIME,
};
use hw_types::{flags, pow10, InstrumentId, KeyId, Seq, SourceStatus};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("protocol error: {0}")]
    Proto(#[from] ProtoError),
    #[error("login rejected by server")]
    LoginRejected,
    #[error("connection closed by peer")]
    Disconnected,
    #[error("timed out waiting for server response")]
    Timeout,
}

#[derive(Debug, Clone)]
pub struct SubSummary {
    pub req_id: u32,
    pub resolved_count: u32,
    pub snapshot_seq: Seq,
}

#[derive(Debug, Clone)]
pub struct SnapshotRow {
    pub inst: InstrumentId,
    pub path: String,
    pub seq: Seq,
    pub fields: HashMap<KeyId, i64, RandomState>,
}

impl SnapshotRow {
    #[inline]
    pub fn get(&self, key: KeyId) -> Option<i64> {
        self.fields.get(&key).copied()
    }

    #[inline]
    pub fn decimals(&self) -> u8 {
        self.get(KEY_DECIMALS).unwrap_or(2).clamp(0, 12) as u8
    }

    #[inline]
    pub fn qty_decimals(&self) -> u8 {
        self.get(KEY_QTY_DECIMALS).unwrap_or(0).clamp(0, 12) as u8
    }

    /// Format a fixed-point `Qty` mantissa as a decimal string using `QTY_DECIMALS`.
    pub fn format_qty(&self, mantissa: i64) -> String {
        let dec = self.qty_decimals();
        if dec == 0 {
            return mantissa.to_string();
        }
        let scale = pow10(dec);
        let sign = if mantissa < 0 { "-" } else { "" };
        let abs = mantissa.unsigned_abs();
        let whole = abs / (scale as u64);
        let frac = abs % (scale as u64);
        format!("{sign}{whole}.{frac:0width$}", width = dec as usize)
    }

    #[inline]
    pub fn status(&self) -> SourceStatus {
        self.get(KEY_SRC_STATUS)
            .map(|v| SourceStatus::from_u8(v as u8))
            .unwrap_or(SourceStatus::Online)
    }

    #[inline]
    pub fn update_time_ns(&self) -> u64 {
        self.get(KEY_UPDATETIME).unwrap_or(0).max(0) as u64
    }

    #[inline]
    pub fn trade_session_date(&self) -> Option<u32> {
        self.get(KEY_TRADE_SESSION_DATE)
            .filter(|&v| v > 0)
            .map(|v| v as u32)
    }

    /// Format a fixed-point `Px` mantissa as a decimal string using `DECIMALS`.
    pub fn format_px(&self, mantissa: i64) -> String {
        let dec = self.decimals();
        if dec == 0 {
            return mantissa.to_string();
        }
        let scale = pow10(dec);
        let sign = if mantissa < 0 { "-" } else { "" };
        let abs = mantissa.unsigned_abs();
        let whole = abs / (scale as u64);
        let frac = abs % (scale as u64);
        format!("{sign}{whole}.{frac:0width$}", width = dec as usize)
    }

    /// Select authoritative EOD closing mark `(mark_type, mantissa)`.
    /// Priority: `CLOSEPRICE` -> `LCLOSEPRICE` -> `SETTLEPRICE` -> `SETTLEPRICE_CLR`
    /// -> `THEORPRICE` -> `LAST` -> `MID(BID, OFFER)`.
    pub fn select_eod_mark(&self) -> Option<(&'static str, i64)> {
        let candidates: &[(&'static str, KeyId)] = &[
            ("CLOSEPRICE", KEY_CLOSEPRICE),
            ("LCLOSEPRICE", KEY_LCLOSEPRICE),
            ("SETTLEPRICE", KEY_SETTLEPRICE),
            ("SETTLEPRICE_CLR", KEY_SETTLEPRICE_CLR),
            ("THEORPRICE", KEY_THEORPRICE),
            ("LAST", KEY_LAST),
        ];
        for &(label, key) in candidates {
            if let Some(v) = self.get(key).filter(|&v| v > 0) {
                return Some((label, v));
            }
        }
        if let (Some(bid), Some(ask)) = (self.get(KEY_BID), self.get(KEY_OFFER)) {
            if bid > 0 && ask > 0 && bid <= ask {
                return Some(("BBO_MID", (bid + ask) / 2));
            }
        }
        None
    }

    /// Select live intraday mark `(mark_type, mantissa)`.
    /// Priority: `MARK_PRICE` -> `THEORPRICE` -> `BBO_MID` -> `LAST` -> `SETTLEPRICE` -> `CLOSEPRICE`.
    pub fn select_intraday_mark(&self) -> Option<(&'static str, i64)> {
        if let Some(v) = self.get(KEY_MARK_PRICE).filter(|&v| v > 0) {
            return Some(("MARK_PRICE", v));
        }
        if let Some(v) = self.get(KEY_THEORPRICE).filter(|&v| v > 0) {
            return Some(("THEORETICAL", v));
        }
        if let (Some(bid), Some(ask)) = (self.get(KEY_BID), self.get(KEY_OFFER)) {
            if bid > 0 && ask > 0 && bid <= ask {
                return Some(("BBO_MID", (bid + ask) / 2));
            }
        }
        for &(label, key) in &[
            ("LAST", KEY_LAST),
            ("SETTLEPRICE", KEY_SETTLEPRICE),
            ("CLOSEPRICE", KEY_CLOSEPRICE),
        ] {
            if let Some(v) = self.get(key).filter(|&v| v > 0) {
                return Some((label, v));
            }
        }
        None
    }
}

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
    books: HashMap<InstrumentId, OrderBook, RandomState>,
    pending_events: VecDeque<ServerMsg>,
}

/// Strip an optional `OB.` / `OB10.` / `OB20.` / `OB50.` virtual prefix from a path.
fn strip_ob_prefix(path: &str) -> &str {
    let p = path.trim();
    if let Some((head, rest)) = p.split_once('.') {
        if head.eq_ignore_ascii_case("OB")
            || (head.len() > 2
                && head[..2].eq_ignore_ascii_case("OB")
                && head[2..].parse::<usize>().is_ok_and(|d| (1..=50).contains(&d)))
        {
            return rest;
        }
    }
    p
}

impl HighwayClient {
    pub fn connect(addr: &str, token: &str, client_name: &str) -> Result<Self, ClientError> {
        let stream = TcpStream::connect(addr)?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));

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
            books: HashMap::with_hasher(RandomState::new()),
            pending_events: VecDeque::new(),
        };

        client.out_buf.clear();
        encode_login(&mut client.out_buf, token, client_name);
        client.stream.write_all(&client.out_buf)?;

        match client.next_event()? {
            ServerMsg::LoginAck {
                session_id,
                heartbeat_ms,
                ok,
            } => {
                if !ok {
                    return Err(ClientError::LoginRejected);
                }
                client.session_id = session_id;
                client.heartbeat_ms = heartbeat_ms;
            }
            _ => return Err(ClientError::LoginRejected),
        }
        Ok(client)
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.stream.set_read_timeout(timeout)
    }

    pub fn path_for(&self, inst: InstrumentId) -> Option<&str> {
        self.paths.get(&inst).map(String::as_str)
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
        let req_id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);
        self.out_buf.clear();
        encode_subscribe(&mut self.out_buf, req_id, throttle_ms, key_mask, pattern);
        self.stream.write_all(&self.out_buf)?;

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.read_next_from_wire() {
                Ok(ServerMsg::SubAck {
                    req_id: ack_id,
                    resolved_count,
                    snapshot_seq,
                }) if ack_id == req_id => {
                    return Ok(SubSummary {
                        req_id: ack_id,
                        resolved_count,
                        snapshot_seq,
                    });
                }
                Ok(other) => self.pending_events.push_back(other),
                Err(ClientError::Io(ref e))
                    if (e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut)
                        && Instant::now() < deadline =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Subscribe with explicit `class_mask` (`CLASS_KV`, `CLASS_BOOK`, `CLASS_TRADE`).
    pub fn subscribe_classes(
        &mut self,
        pattern: &str,
        key_mask: u128,
        class_mask: u8,
        throttle_ms: u32,
    ) -> Result<SubSummary, ClientError> {
        let req_id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);
        self.out_buf.clear();
        encode_subscribe_classes(
            &mut self.out_buf,
            req_id,
            throttle_ms,
            key_mask,
            class_mask,
            pattern,
        );
        self.stream.write_all(&self.out_buf)?;

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match self.read_next_from_wire() {
                Ok(ServerMsg::SubAck {
                    req_id: ack_id,
                    resolved_count,
                    snapshot_seq,
                }) if ack_id == req_id => {
                    return Ok(SubSummary {
                        req_id: ack_id,
                        resolved_count,
                        snapshot_seq,
                    });
                }
                Ok(other) => self.pending_events.push_back(other),
                Err(ClientError::Io(ref e))
                    if (e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut)
                        && Instant::now() < deadline =>
                {
                    continue;
                }
                Err(e) => return Err(e),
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
        let expected = sub.resolved_count as usize;
        let mut rows: HashMap<InstrumentId, SnapshotRow, RandomState> =
            HashMap::with_hasher(RandomState::new());
        let deadline = Instant::now() + timeout;
        let _ = self.stream.set_read_timeout(Some(Duration::from_millis(200)));

        while rows.len() < expected && Instant::now() < deadline {
            match self.next_event() {
                Ok(ServerMsg::PathInfo { inst, path }) => {
                    self.paths.insert(inst, path);
                }
                Ok(ServerMsg::KvBatch {
                    inst,
                    seq,
                    flags: f,
                    pairs,
                }) if (f & flags::SNAPSHOT) != 0 => {
                    let path = self
                        .paths
                        .get(&inst)
                        .cloned()
                        .unwrap_or_else(|| format!("INST.{inst}"));
                    let mut fields = HashMap::with_hasher(RandomState::new());
                    for (k, v) in pairs {
                        fields.insert(k, v);
                    }
                    rows.insert(
                        inst,
                        SnapshotRow {
                            inst,
                            path,
                            seq,
                            fields,
                        },
                    );
                }
                Ok(_) => {}
                Err(ClientError::Io(ref e))
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut =>
                {
                    if !rows.is_empty() {
                        break;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(rows.into_values().collect())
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
                    match &msg {
                        ServerMsg::PathInfo { inst, path } => {
                            self.paths.insert(*inst, path.clone());
                            self.by_path.insert(path.clone(), *inst);
                        }
                        ServerMsg::BookSnap {
                            inst,
                            seq,
                            decimals,
                            bids,
                            asks,
                        } => {
                            let book = self
                                .books
                                .entry(*inst)
                                .or_insert_with(|| OrderBook::with_max_depth(MAX_BOOK_DEPTH));
                            book.apply_snapshot(*inst, *seq, *decimals, bids, asks);
                        }
                        ServerMsg::BookDelta {
                            inst,
                            seq,
                            rpt_seq,
                            decimals,
                            ops,
                        } => {
                            let book = self
                                .books
                                .entry(*inst)
                                .or_insert_with(|| OrderBook::with_max_depth(MAX_BOOK_DEPTH));
                            book.apply_ops(*inst, *seq, *rpt_seq, *decimals, ops);
                        }
                        _ => {}
                    }
                    return Ok(msg);
                }
                Err(ProtoError::Incomplete) => {
                    let n = self.stream.read(&mut self.read_tmp)?;
                    if n == 0 {
                        return Err(ClientError::Disconnected);
                    }
                    self.in_buf.extend_from_slice(&self.read_tmp[..n]);
                }
                Err(e) => return Err(ClientError::Proto(e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eod_and_intraday_mark_selection_respects_priority() {
        let mut fields = HashMap::with_hasher(RandomState::new());
        fields.insert(KEY_DECIMALS, 2);
        fields.insert(KEY_BID, 27720);
        fields.insert(KEY_OFFER, 27730);
        fields.insert(KEY_LAST, 27722);
        fields.insert(KEY_CLOSEPRICE, 27725);
        let row = SnapshotRow {
            inst: 1,
            path: "MOEX.TQBR.SBER".into(),
            seq: 10,
            fields,
        };
        assert_eq!(row.select_eod_mark(), Some(("CLOSEPRICE", 27725)));
        assert_eq!(row.format_px(27725), "277.25");
        assert_eq!(row.select_intraday_mark(), Some(("BBO_MID", 27725)));
    }
}
