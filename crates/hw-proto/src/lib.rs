#![forbid(unsafe_code)]

//! Binary wire protocol (`0x01..0x50`) for Highway SecDef-first KV bus.
//!
//! Frame header (6 bytes, little-endian):
//! `+--------+--------+--------+----------------------------+`
//! `| len u32| type u8| flags u8| payload (len - 6 bytes)   |`
//! `+--------+--------+--------+----------------------------+`

use hw_types::{stream_class, BookLevelOp, InstrumentId, KeyId, Seq, SourceStatus, Ts};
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
    Status = 0x30,
    Heartbeat = 0x40,
}

impl MsgType {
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

#[inline]
fn write_header(buf: &mut Vec<u8>, msg_type: MsgType, flags: u8, payload_len: usize) {
    let total = (FRAME_HEADER_LEN + payload_len) as u32;
    buf.extend_from_slice(&total.to_le_bytes());
    buf.push(msg_type as u8);
    buf.push(flags);
}

pub fn encode_login(buf: &mut Vec<u8>, token: &str, client_name: &str) {
    let payload_len = 2 + token.len() + 2 + client_name.len();
    write_header(buf, MsgType::Login, 0, payload_len);
    buf.extend_from_slice(&(token.len() as u16).to_le_bytes());
    buf.extend_from_slice(token.as_bytes());
    buf.extend_from_slice(&(client_name.len() as u16).to_le_bytes());
    buf.extend_from_slice(client_name.as_bytes());
}

pub fn encode_login_ack(buf: &mut Vec<u8>, session_id: u32, heartbeat_ms: u32, ok: bool) {
    write_header(buf, MsgType::LoginAck, 0, 9);
    buf.extend_from_slice(&session_id.to_le_bytes());
    buf.extend_from_slice(&heartbeat_ms.to_le_bytes());
    buf.push(u8::from(ok));
}

pub fn encode_subscribe(
    buf: &mut Vec<u8>,
    req_id: u32,
    throttle_ms: u32,
    key_mask: u128,
    pattern: &str,
) {
    encode_subscribe_classes(buf, req_id, throttle_ms, key_mask, stream_class::CLASS_KV, pattern);
}

pub fn encode_subscribe_classes(
    buf: &mut Vec<u8>,
    req_id: u32,
    throttle_ms: u32,
    key_mask: u128,
    class_mask: u8,
    pattern: &str,
) {
    let payload_len = 4 + 4 + 16 + 2 + pattern.len();
    write_header(buf, MsgType::Subscribe, class_mask, payload_len);
    buf.extend_from_slice(&req_id.to_le_bytes());
    buf.extend_from_slice(&throttle_ms.to_le_bytes());
    buf.extend_from_slice(&key_mask.to_le_bytes());
    buf.extend_from_slice(&(pattern.len() as u16).to_le_bytes());
    buf.extend_from_slice(pattern.as_bytes());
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
    let n = pairs.len().min(255);
    let payload_len = 4 + 8 + 1 + n * 10;
    write_header(buf, MsgType::KvBatch, frame_flags, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(n as u8);
    for &(k, v) in pairs.iter().take(n) {
        buf.extend_from_slice(&k.to_le_bytes());
        buf.extend_from_slice(&v.to_le_bytes());
    }
}

pub fn encode_path_info(buf: &mut Vec<u8>, inst: InstrumentId, path: &str) {
    let payload_len = 4 + 2 + path.len();
    write_header(buf, MsgType::PathInfo, 0, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&(path.len() as u16).to_le_bytes());
    buf.extend_from_slice(path.as_bytes());
}

pub fn encode_book_snap(
    buf: &mut Vec<u8>,
    inst: InstrumentId,
    seq: Seq,
    decimals: u8,
    bids: &[(i64, i64, u32)],
    asks: &[(i64, i64, u32)],
) {
    let bn = bids.len().min(255);
    let an = asks.len().min(255);
    let payload_len = 4 + 8 + 1 + 1 + 1 + (bn + an) * 20;
    write_header(buf, MsgType::BookSnap, hw_types::flags::SNAPSHOT, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(decimals);
    buf.push(bn as u8);
    buf.push(an as u8);
    for &(px, qty, orders) in bids.iter().take(bn) {
        buf.extend_from_slice(&px.to_le_bytes());
        buf.extend_from_slice(&qty.to_le_bytes());
        buf.extend_from_slice(&orders.to_le_bytes());
    }
    for &(px, qty, orders) in asks.iter().take(an) {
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
    let n = ops.len().min(255);
    let payload_len = 4 + 8 + 4 + 1 + 1 + n * 23;
    write_header(buf, MsgType::BookDelta, 0, payload_len);
    buf.extend_from_slice(&inst.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&rpt_seq.to_le_bytes());
    buf.push(decimals);
    buf.push(n as u8);
    for op in ops.iter().take(n) {
        buf.extend_from_slice(&op.price.to_le_bytes());
        buf.extend_from_slice(&op.qty.to_le_bytes());
        buf.extend_from_slice(&op.num_orders.to_le_bytes());
        buf.push(op.side);
        buf.push(op.action);
        buf.push(op.level);
    }
}

#[allow(clippy::too_many_arguments)]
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
    buf.push(status as u8);
}

pub fn encode_heartbeat(buf: &mut Vec<u8>, ts_ns: u64) {
    write_header(buf, MsgType::Heartbeat, 0, 8);
    buf.extend_from_slice(&ts_ns.to_le_bytes());
}

/// Inspect the next complete frame in `buf`. Returns `(consumed_bytes, msg_type, flags, payload)`.
pub fn peek_frame(buf: &[u8]) -> Result<(usize, MsgType, u8, &[u8]), ProtoError> {
    if buf.len() < FRAME_HEADER_LEN {
        return Err(ProtoError::Incomplete);
    }
    let total_len = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    if !(FRAME_HEADER_LEN..=MAX_FRAME_LEN).contains(&total_len) {
        return Err(ProtoError::InvalidLength(total_len));
    }
    if buf.len() < total_len {
        return Err(ProtoError::Incomplete);
    }
    let msg_type = MsgType::from_u8(buf[4]).ok_or(ProtoError::UnknownMsgType(buf[4]))?;
    let flags = buf[5];
    Ok((total_len, msg_type, flags, &buf[FRAME_HEADER_LEN..total_len]))
}

pub fn decode_client_msg(buf: &[u8]) -> Result<(usize, ClientMsg), ProtoError> {
    let (consumed, msg_type, hdr_flags, p) = peek_frame(buf)?;
    let msg = match msg_type {
        MsgType::Login => {
            if p.len() < 2 {
                return Err(ProtoError::MalformedPayload);
            }
            let tlen = u16::from_le_bytes(p[0..2].try_into().unwrap()) as usize;
            if p.len() < 2 + tlen + 2 {
                return Err(ProtoError::MalformedPayload);
            }
            let token = std::str::from_utf8(&p[2..2 + tlen])
                .map_err(|_| ProtoError::MalformedPayload)?
                .to_string();
            let off = 2 + tlen;
            let clen = u16::from_le_bytes(p[off..off + 2].try_into().unwrap()) as usize;
            if p.len() < off + 2 + clen {
                return Err(ProtoError::MalformedPayload);
            }
            let client_name = std::str::from_utf8(&p[off + 2..off + 2 + clen])
                .map_err(|_| ProtoError::MalformedPayload)?
                .to_string();
            ClientMsg::Login { token, client_name }
        }
        MsgType::Subscribe => {
            if p.len() < 26 {
                return Err(ProtoError::MalformedPayload);
            }
            let req_id = u32::from_le_bytes(p[0..4].try_into().unwrap());
            let throttle_ms = u32::from_le_bytes(p[4..8].try_into().unwrap());
            let key_mask = u128::from_le_bytes(p[8..24].try_into().unwrap());
            let plen = u16::from_le_bytes(p[24..26].try_into().unwrap()) as usize;
            if p.len() < 26 + plen {
                return Err(ProtoError::MalformedPayload);
            }
            let pattern = std::str::from_utf8(&p[26..26 + plen])
                .map_err(|_| ProtoError::MalformedPayload)?
                .to_string();
            let class_mask = if hdr_flags == 0 {
                stream_class::CLASS_KV
            } else {
                hdr_flags
            };
            ClientMsg::Subscribe {
                req_id,
                throttle_ms,
                key_mask,
                class_mask,
                pattern,
            }
        }
        MsgType::Unsubscribe => {
            if p.len() < 4 {
                return Err(ProtoError::MalformedPayload);
            }
            ClientMsg::Unsubscribe {
                req_id: u32::from_le_bytes(p[0..4].try_into().unwrap()),
            }
        }
        MsgType::Heartbeat => {
            if p.len() < 8 {
                return Err(ProtoError::MalformedPayload);
            }
            ClientMsg::Heartbeat {
                ts_ns: u64::from_le_bytes(p[0..8].try_into().unwrap()),
            }
        }
        _ => return Err(ProtoError::MalformedPayload),
    };
    Ok((consumed, msg))
}

pub fn decode_server_msg(buf: &[u8]) -> Result<(usize, ServerMsg), ProtoError> {
    let (consumed, msg_type, flags, p) = peek_frame(buf)?;
    let msg = match msg_type {
        MsgType::LoginAck => {
            if p.len() < 9 {
                return Err(ProtoError::MalformedPayload);
            }
            ServerMsg::LoginAck {
                session_id: u32::from_le_bytes(p[0..4].try_into().unwrap()),
                heartbeat_ms: u32::from_le_bytes(p[4..8].try_into().unwrap()),
                ok: p[8] != 0,
            }
        }
        MsgType::SubAck => {
            if p.len() < 16 {
                return Err(ProtoError::MalformedPayload);
            }
            ServerMsg::SubAck {
                req_id: u32::from_le_bytes(p[0..4].try_into().unwrap()),
                resolved_count: u32::from_le_bytes(p[4..8].try_into().unwrap()),
                snapshot_seq: u64::from_le_bytes(p[8..16].try_into().unwrap()),
            }
        }
        MsgType::KvBatch => {
            if p.len() < 13 {
                return Err(ProtoError::MalformedPayload);
            }
            let inst = u32::from_le_bytes(p[0..4].try_into().unwrap());
            let seq = u64::from_le_bytes(p[4..12].try_into().unwrap());
            let n = p[12] as usize;
            if p.len() < 13 + n * 10 {
                return Err(ProtoError::MalformedPayload);
            }
            let mut pairs = Vec::with_capacity(n);
            let mut off = 13;
            for _ in 0..n {
                let k = u16::from_le_bytes(p[off..off + 2].try_into().unwrap());
                let v = i64::from_le_bytes(p[off + 2..off + 10].try_into().unwrap());
                pairs.push((k, v));
                off += 10;
            }
            ServerMsg::KvBatch {
                inst,
                seq,
                flags,
                pairs,
            }
        }
        MsgType::PathInfo => {
            if p.len() < 6 {
                return Err(ProtoError::MalformedPayload);
            }
            let inst = u32::from_le_bytes(p[0..4].try_into().unwrap());
            let plen = u16::from_le_bytes(p[4..6].try_into().unwrap()) as usize;
            if p.len() < 6 + plen {
                return Err(ProtoError::MalformedPayload);
            }
            let path = std::str::from_utf8(&p[6..6 + plen])
                .map_err(|_| ProtoError::MalformedPayload)?
                .to_string();
            ServerMsg::PathInfo { inst, path }
        }
        MsgType::BookSnap => {
            if p.len() < 15 {
                return Err(ProtoError::MalformedPayload);
            }
            let inst = u32::from_le_bytes(p[0..4].try_into().unwrap());
            let seq = u64::from_le_bytes(p[4..12].try_into().unwrap());
            let decimals = p[12];
            let bn = p[13] as usize;
            let an = p[14] as usize;
            if p.len() < 15 + (bn + an) * 20 {
                return Err(ProtoError::MalformedPayload);
            }
            let mut off = 15;
            let mut bids = Vec::with_capacity(bn);
            for _ in 0..bn {
                let px = i64::from_le_bytes(p[off..off + 8].try_into().unwrap());
                let qty = i64::from_le_bytes(p[off + 8..off + 16].try_into().unwrap());
                let ord = u32::from_le_bytes(p[off + 16..off + 20].try_into().unwrap());
                bids.push((px, qty, ord));
                off += 20;
            }
            let mut asks = Vec::with_capacity(an);
            for _ in 0..an {
                let px = i64::from_le_bytes(p[off..off + 8].try_into().unwrap());
                let qty = i64::from_le_bytes(p[off + 8..off + 16].try_into().unwrap());
                let ord = u32::from_le_bytes(p[off + 16..off + 20].try_into().unwrap());
                asks.push((px, qty, ord));
                off += 20;
            }
            ServerMsg::BookSnap {
                inst,
                seq,
                decimals,
                bids,
                asks,
            }
        }
        MsgType::BookDelta => {
            if p.len() < 18 {
                return Err(ProtoError::MalformedPayload);
            }
            let inst = u32::from_le_bytes(p[0..4].try_into().unwrap());
            let seq = u64::from_le_bytes(p[4..12].try_into().unwrap());
            let rpt_seq = u32::from_le_bytes(p[12..16].try_into().unwrap());
            let decimals = p[16];
            let n = p[17] as usize;
            if p.len() < 18 + n * 23 {
                return Err(ProtoError::MalformedPayload);
            }
            let mut off = 18;
            let mut ops = Vec::with_capacity(n);
            for _ in 0..n {
                ops.push(BookLevelOp {
                    price: i64::from_le_bytes(p[off..off + 8].try_into().unwrap()),
                    qty: i64::from_le_bytes(p[off + 8..off + 16].try_into().unwrap()),
                    num_orders: u32::from_le_bytes(p[off + 16..off + 20].try_into().unwrap()),
                    side: p[off + 20],
                    action: p[off + 21],
                    level: p[off + 22],
                    _pad: 0,
                });
                off += 23;
            }
            ServerMsg::BookDelta {
                inst,
                seq,
                rpt_seq,
                decimals,
                ops,
            }
        }
        MsgType::Trade => {
            if p.len() < 46 {
                return Err(ProtoError::MalformedPayload);
            }
            ServerMsg::Trade {
                inst: u32::from_le_bytes(p[0..4].try_into().unwrap()),
                seq: u64::from_le_bytes(p[4..12].try_into().unwrap()),
                ts_venue: u64::from_le_bytes(p[12..20].try_into().unwrap()),
                trade_id: u64::from_le_bytes(p[20..28].try_into().unwrap()),
                price: i64::from_le_bytes(p[28..36].try_into().unwrap()),
                qty: i64::from_le_bytes(p[36..44].try_into().unwrap()),
                aggressor_side: p[44],
                decimals: p[45],
            }
        }
        MsgType::Status => {
            if p.len() < 7 {
                return Err(ProtoError::MalformedPayload);
            }
            ServerMsg::Status {
                source: u16::from_le_bytes(p[0..2].try_into().unwrap()),
                inst: u32::from_le_bytes(p[2..6].try_into().unwrap()),
                status: SourceStatus::from_u8(p[6]),
            }
        }
        MsgType::Heartbeat => {
            if p.len() < 8 {
                return Err(ProtoError::MalformedPayload);
            }
            ServerMsg::Heartbeat {
                ts_ns: u64::from_le_bytes(p[0..8].try_into().unwrap()),
            }
        }
        _ => return Err(ProtoError::MalformedPayload),
    };
    Ok((consumed, msg))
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
