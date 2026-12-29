#![forbid(unsafe_code)]

//! Binary wire protocol (`0x01..0x50`) for Highway SecDef-first KV bus.
//!
//! Frame header (6 bytes, little-endian):
//! `+--------+--------+--------+----------------------------+`
//! `| len u32| type u8| flags u8| payload (len - 6 bytes)   |`
//! `+--------+--------+--------+----------------------------+`

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
#![deny(static_mut_refs, unreachable_pub)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

mod decode;

pub use decode::{decode_client_msg, decode_hub_info, decode_server_msg, peek_frame};

use hw_types::{stream_class, BookLevelOp, InstrumentId, KeyId, Names, Seq, SourceStatus, Ts};
use thiserror::Error;

pub const FRAME_HEADER_LEN: usize = 6;
pub const MAX_FRAME_LEN: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MsgType {
    Login = 0x01,
    LoginAck = 0x02,
    Subscribe = 0x10,
    Unsubscribe = 0x11,
    SubAck = 0x12,
    KvBatch = 0x20,
    PathInfo = 0x21,
    BookSnap = 0x22,
    BookDelta = 0x23,
    Trade = 0x24,
    NameInfo = 0x25,
    Status = 0x30,
    Heartbeat = 0x40,
}

impl MsgType {
    const fn code(self) -> u8 {
        match self {
            Self::Login => 0x01,
            Self::LoginAck => 0x02,
            Self::Subscribe => 0x10,
            Self::Unsubscribe => 0x11,
            Self::SubAck => 0x12,
            Self::KvBatch => 0x20,
            Self::PathInfo => 0x21,
            Self::BookSnap => 0x22,
            Self::BookDelta => 0x23,
            Self::Trade => 0x24,
            Self::NameInfo => 0x25,
            Self::Status => 0x30,
            Self::Heartbeat => 0x40,
        }
    }

    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0x01 => Some(Self::Login),
            0x02 => Some(Self::LoginAck),
            0x10 => Some(Self::Subscribe),
            0x11 => Some(Self::Unsubscribe),
            0x12 => Some(Self::SubAck),
            0x20 => Some(Self::KvBatch),
            0x21 => Some(Self::PathInfo),
            0x22 => Some(Self::BookSnap),
            0x23 => Some(Self::BookDelta),
            0x24 => Some(Self::Trade),
            0x25 => Some(Self::NameInfo),
            0x30 => Some(Self::Status),
            0x40 => Some(Self::Heartbeat),
            _ => None,
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtoError {
    #[error("incomplete frame")]
    Incomplete,
    #[error("frame length {0} invalid")]
    InvalidLength(usize),
    #[error("unknown message type 0x{0:02x}")]
    UnknownMsgType(u8),
    #[error("malformed payload")]
    MalformedPayload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientMsg {
    Login {
        token: String,
        client_name: String,
    },
    Subscribe {
        req_id: u32,
        throttle_ms: u32,
        key_mask: u128,
        /// Bitmask of `stream_class::CLASS_*` (0 defaults to `CLASS_KV`).
        class_mask: u8,
        pattern: String,
    },
    Unsubscribe {
        req_id: u32,
    },
    Heartbeat {
        ts_ns: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerMsg {
    LoginAck {
        session_id: u32,
        heartbeat_ms: u32,
        ok: bool,
    },
    SubAck {
        req_id: u32,
        resolved_count: u32,
        snapshot_seq: Seq,
    },
    KvBatch {
        inst: InstrumentId,
        seq: Seq,
        flags: u8,
        pairs: Vec<(KeyId, i64)>,
    },
    PathInfo {
        inst: InstrumentId,
        path: String,
    },
    /// What the exchange calls the instrument. Only for a `Subscribe` with `CLASS_NAMES`.
    NameInfo {
        inst: InstrumentId,
        names: Names,
    },
    BookSnap {
        inst: InstrumentId,
        seq: Seq,
        decimals: u8,
        /// `(price, qty, num_orders)`
        bids: Vec<(i64, i64, u32)>,
        asks: Vec<(i64, i64, u32)>,
    },
    BookDelta {
        inst: InstrumentId,
        seq: Seq,
        rpt_seq: u32,
        decimals: u8,
        ops: Vec<BookLevelOp>,
    },
    Trade {
        inst: InstrumentId,
        seq: Seq,
        ts_venue: Ts,
        trade_id: u64,
        price: i64,
        qty: i64,
        aggressor_side: u8,
        decimals: u8,
    },
    Status {
        source: u16,
        inst: InstrumentId,
        status: SourceStatus,
    },
    Heartbeat {
        ts_ns: u64,
    },
}

/// `FRAME_HEADER_LEN` as the wire's integer type.
const HEADER_LEN: u32 = 6;
const _: () = assert!(FRAME_HEADER_LEN == 6);

#[inline]
fn write_header(buf: &mut Vec<u8>, msg_type: MsgType, flags: u8, payload_len: u32) {
    // Never saturates: the largest payload is four strings of 64 KiB.
    let total = payload_len.saturating_add(HEADER_LEN);
    buf.extend_from_slice(&total.to_le_bytes());
    buf.push(msg_type.code());
    buf.push(flags);
}

/// How many of `items` a frame carries: its count field is one byte, the rest is dropped.
#[inline]
fn frame_count<T>(items: &[T]) -> u8 {
    u8::try_from(items.len()).unwrap_or(u8::MAX)
}

/// Payload size of `fixed` bytes plus `count` items of `item_len` bytes.
#[inline]
fn list_payload_len(fixed: u32, count: u32, item_len: u32) -> u32 {
    count.saturating_mul(item_len).saturating_add(fixed)
}

/// Text whose length fits the wire's `u16` length field.
struct WireStr<'a> {
    len: u16,
    text: &'a str,
}

impl<'a> WireStr<'a> {
    /// Cuts `text` at the last whole character within 65,535 bytes.
    #[inline]
    fn new(text: &'a str) -> Self {
        match u16::try_from(text.len()) {
            Ok(len) => Self { len, text },
            Err(_) => Self::cut(text),
        }
    }

    #[cold]
    fn cut(text: &'a str) -> Self {
        // A character is at most 4 bytes long, so one of these is a boundary.
        let len = (u16::MAX - 3..=u16::MAX)
            .rev()
            .find(|&end| text.is_char_boundary(usize::from(end)))
            .unwrap_or(0);
        let text = text.get(..usize::from(len)).unwrap_or_default();
        Self { len, text }
    }

    /// Payload size of `fixed` bytes plus this text and its length field.
    fn payload_len(&self, fixed: u32) -> u32 {
        list_payload_len(fixed, u32::from(self.len), 1).saturating_add(2)
    }

    fn write(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.len.to_le_bytes());
        buf.extend_from_slice(self.text.as_bytes());
    }
}

pub fn encode_login(buf: &mut Vec<u8>, token: &str, client_name: &str) {
    let token = WireStr::new(token);
    let client_name = WireStr::new(client_name);
    let payload_len = client_name.payload_len(token.payload_len(0));
    write_header(buf, MsgType::Login, 0, payload_len);
    token.write(buf);
    client_name.write(buf);
}

pub fn encode_login_ack(buf: &mut Vec<u8>, session_id: u32, heartbeat_ms: u32, ok: bool) {
    write_header(buf, MsgType::LoginAck, 0, 9);
    buf.extend_from_slice(&session_id.to_le_bytes());
    buf.extend_from_slice(&heartbeat_ms.to_le_bytes());
    buf.push(u8::from(ok));
}

/// What a hub says about itself and the login, behind the fields of a `LoginAck`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HubInfo {
    /// Another number after each start of the hub. Instrument ids may differ between two runs.
    pub run_id: u64,
    /// Whether the token is one of the hub's own list. A hub can also accept unknown ones.
    pub known_token: bool,
}

/// A `LoginAck` with [`HubInfo`]. Decoders that do not know it ignore it.
pub fn encode_login_ack_with_hub(
    buf: &mut Vec<u8>,
    session_id: u32,
    heartbeat_ms: u32,
    ok: bool,
    hub: HubInfo,
) {
    write_header(buf, MsgType::LoginAck, 0, 9 + 9);
    buf.extend_from_slice(&session_id.to_le_bytes());
    buf.extend_from_slice(&heartbeat_ms.to_le_bytes());
    buf.push(u8::from(ok));
    buf.extend_from_slice(&hub.run_id.to_le_bytes());
    buf.push(u8::from(hub.known_token));
}

pub fn encode_subscribe(
    buf: &mut Vec<u8>,
    req_id: u32,
    throttle_ms: u32,
    key_mask: u128,
    pattern: &str,
) {
    encode_subscribe_classes(
        buf,
        req_id,
        throttle_ms,
        key_mask,
        stream_class::CLASS_KV,
        pattern,
    );
}

pub fn encode_subscribe_classes(
    buf: &mut Vec<u8>,
    req_id: u32,
    throttle_ms: u32,
    key_mask: u128,
    class_mask: u8,
    pattern: &str,
) {
    let pattern = WireStr::new(pattern);
    let payload_len = pattern.payload_len(4 + 4 + 16);
    write_header(buf, MsgType::Subscribe, class_mask, payload_len);
    buf.extend_from_slice(&req_id.to_le_bytes());
    buf.extend_from_slice(&throttle_ms.to_le_bytes());
    buf.extend_from_slice(&key_mask.to_le_bytes());
    pattern.write(buf);
}

/// End what the `Subscribe` with this id asked for. There is no answer.
pub fn encode_unsubscribe(buf: &mut Vec<u8>, req_id: u32) {
    write_header(buf, MsgType::Unsubscribe, 0, 4);
    buf.extend_from_slice(&req_id.to_le_bytes());
}

pub fn encode_sub_ack(buf: &mut Vec<u8>, req_id: u32, resolved_count: u32, snapshot_seq: Seq) {
    write_header(buf, MsgType::SubAck, 0, 16);
    buf.extend_from_slice(&req_id.to_le_bytes());
    buf.extend_from_slice(&resolved_count.to_le_bytes());
    buf.extend_from_slice(&snapshot_seq.to_le_bytes());
}

/// Zero-allocation encode of a `KvBatch` directly into a pre-allocated session buffer.
#[inline]
pub fn encode_kv_batch(
    buf: &mut Vec<u8>,
    inst: InstrumentId,
    seq: Seq,
    frame_flags: u8,
    pairs: &[(KeyId, i64)],
) {
    let count = frame_count(pairs);
    let payload_len = list_payload_len(4 + 8 + 1, u32::from(count), 2 + 8);
    write_header(buf, MsgType::KvBatch, frame_flags, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(count);
    for &(k, v) in pairs.iter().take(usize::from(count)) {
        buf.extend_from_slice(&k.to_le_bytes());
        buf.extend_from_slice(&v.to_le_bytes());
    }
}

pub fn encode_path_info(buf: &mut Vec<u8>, inst: InstrumentId, path: &str) {
    let path = WireStr::new(path);
    write_header(buf, MsgType::PathInfo, 0, path.payload_len(4));
    buf.extend_from_slice(&inst.to_le_bytes());
    path.write(buf);
}

pub fn encode_name_info(buf: &mut Vec<u8>, inst: InstrumentId, names: &Names) {
    let texts = [&names.code, &names.name, &names.currency, &names.unit];
    let texts = texts.map(|text| WireStr::new(text));
    let payload_len = texts.iter().fold(4, |len, text| text.payload_len(len));
    write_header(buf, MsgType::NameInfo, 0, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    for text in &texts {
        text.write(buf);
    }
}

pub fn encode_book_snap(
    buf: &mut Vec<u8>,
    inst: InstrumentId,
    seq: Seq,
    decimals: u8,
    bids: &[(i64, i64, u32)],
    asks: &[(i64, i64, u32)],
) {
    let bid_count = frame_count(bids);
    let ask_count = frame_count(asks);
    let level_count = u32::from(bid_count).saturating_add(u32::from(ask_count));
    let payload_len = list_payload_len(4 + 8 + 1 + 1 + 1, level_count, 8 + 8 + 4);
    write_header(
        buf,
        MsgType::BookSnap,
        hw_types::flags::SNAPSHOT,
        payload_len,
    );
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(decimals);
    buf.push(bid_count);
    buf.push(ask_count);
    write_levels(buf, bids, bid_count);
    write_levels(buf, asks, ask_count);
}

fn write_levels(buf: &mut Vec<u8>, levels: &[(i64, i64, u32)], count: u8) {
    for &(px, qty, orders) in levels.iter().take(usize::from(count)) {
        buf.extend_from_slice(&px.to_le_bytes());
        buf.extend_from_slice(&qty.to_le_bytes());
        buf.extend_from_slice(&orders.to_le_bytes());
    }
}

pub fn encode_book_delta(
    buf: &mut Vec<u8>,
    inst: InstrumentId,
    seq: Seq,
    rpt_seq: u32,
    decimals: u8,
    ops: &[BookLevelOp],
) {
    encode_book_delta_flagged(buf, inst, seq, 0, rpt_seq, decimals, ops);
}

/// A `BookDelta` with `hw_types::flags` in the frame header, such as `LAST_IN_TXN` on the last
/// part of an update. [`peek_frame`] returns them.
pub fn encode_book_delta_flagged(
    buf: &mut Vec<u8>,
    inst: InstrumentId,
    seq: Seq,
    frame_flags: u8,
    rpt_seq: u32,
    decimals: u8,
    ops: &[BookLevelOp],
) {
    let count = frame_count(ops);
    let payload_len = list_payload_len(4 + 8 + 4 + 1 + 1, u32::from(count), 8 + 8 + 4 + 3);
    write_header(buf, MsgType::BookDelta, frame_flags, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&rpt_seq.to_le_bytes());
    buf.push(decimals);
    buf.push(count);
    for op in ops.iter().take(usize::from(count)) {
        buf.extend_from_slice(&op.price.to_le_bytes());
        buf.extend_from_slice(&op.qty.to_le_bytes());
        buf.extend_from_slice(&op.num_orders.to_le_bytes());
        buf.push(op.side);
        buf.push(op.action);
        buf.push(op.level);
    }
}

// WAIVER(CR-003): grouping the fields would break this published signature | Approved: yvenotsaint, yvenotsaint | Ticket: PR-9
#[expect(clippy::too_many_arguments)]
pub fn encode_trade(
    buf: &mut Vec<u8>,
    inst: InstrumentId,
    seq: Seq,
    ts_venue: Ts,
    trade_id: u64,
    price: i64,
    qty: i64,
    aggressor_side: u8,
    decimals: u8,
) {
    write_header(buf, MsgType::Trade, 0, 4 + 8 + 8 + 8 + 8 + 8 + 1 + 1);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&ts_venue.to_le_bytes());
    buf.extend_from_slice(&trade_id.to_le_bytes());
    buf.extend_from_slice(&price.to_le_bytes());
    buf.extend_from_slice(&qty.to_le_bytes());
    buf.push(aggressor_side);
    buf.push(decimals);
}

pub fn encode_status(buf: &mut Vec<u8>, source: u16, inst: InstrumentId, status: SourceStatus) {
    write_header(buf, MsgType::Status, 0, 7);
    buf.extend_from_slice(&source.to_le_bytes());
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.push(status.as_u8());
}

pub fn encode_heartbeat(buf: &mut Vec<u8>, ts_ns: u64) {
    write_header(buf, MsgType::Heartbeat, 0, 8);
    buf.extend_from_slice(&ts_ns.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use hw_types::keys::{KEY_BID, KEY_OFFER};

    #[test]
    fn kv_batch_and_subscribe_round_trip() {
        let mut buf = Vec::with_capacity(128);
        let mask = (1u128 << KEY_BID) | (1u128 << KEY_OFFER);
        encode_subscribe(&mut buf, 7, 250, mask, "MOEX.TQBR.SBER");
        let (n, cmsg) = decode_client_msg(&buf).unwrap();
        assert_eq!(n, buf.len());
        assert_eq!(
            cmsg,
            ClientMsg::Subscribe {
                req_id: 7,
                throttle_ms: 250,
                key_mask: mask,
                class_mask: stream_class::CLASS_KV,
                pattern: "MOEX.TQBR.SBER".into()
            }
        );

        buf.clear();
        encode_kv_batch(&mut buf, 42, 99, 1, &[(KEY_BID, 27725), (KEY_OFFER, 27726)]);
        // Compact wire size: 6 (hdr) + 13 (batch hdr) + 20 (2 pairs) = 39 bytes.
        assert_eq!(buf.len(), 39);
        let (n, smsg) = decode_server_msg(&buf).unwrap();
        assert_eq!(n, 39);
        assert_eq!(
            smsg,
            ServerMsg::KvBatch {
                inst: 42,
                seq: 99,
                flags: 1,
                pairs: vec![(KEY_BID, 27725), (KEY_OFFER, 27726)],
            }
        );
    }
}
