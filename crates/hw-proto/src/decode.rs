//! Frame decoding. The input comes from the network, so every read is checked.

use hw_types::{stream_class, BookLevelOp, KeyId, Names, SourceStatus};

use crate::{ClientMsg, HubInfo, MsgType, ProtoError, ServerMsg, FRAME_HEADER_LEN, MAX_FRAME_LEN};

/// The unread rest of a frame's payload. Reading past its end is `MalformedPayload`.
struct Payload<'a>(&'a [u8]);

impl<'a> Payload<'a> {
    #[inline]
    fn array<const N: usize>(&mut self) -> Result<[u8; N], ProtoError> {
        let (head, rest) = self
            .0
            .split_first_chunk()
            .ok_or(ProtoError::MalformedPayload)?;
        self.0 = rest;
        Ok(*head)
    }

    #[inline]
    fn u8(&mut self) -> Result<u8, ProtoError> {
        self.array().map(u8::from_le_bytes)
    }

    #[inline]
    fn u16(&mut self) -> Result<u16, ProtoError> {
        self.array().map(u16::from_le_bytes)
    }

    #[inline]
    fn u32(&mut self) -> Result<u32, ProtoError> {
        self.array().map(u32::from_le_bytes)
    }

    #[inline]
    fn u64(&mut self) -> Result<u64, ProtoError> {
        self.array().map(u64::from_le_bytes)
    }

    #[inline]
    fn u128(&mut self) -> Result<u128, ProtoError> {
        self.array().map(u128::from_le_bytes)
    }

    #[inline]
    fn i64(&mut self) -> Result<i64, ProtoError> {
        self.array().map(i64::from_le_bytes)
    }

    /// A `u16` byte count, then that many bytes of UTF-8.
    fn string(&mut self) -> Result<String, ProtoError> {
        let len = usize::from(self.u16()?);
        let (text, rest) = self
            .0
            .split_at_checked(len)
            .ok_or(ProtoError::MalformedPayload)?;
        self.0 = rest;
        std::str::from_utf8(text)
            .map(str::to_owned)
            .map_err(|_| ProtoError::MalformedPayload)
    }

    /// The next `N` bytes as their own payload. With the length known at compile time, the
    /// checks on the fields inside cost nothing.
    #[inline]
    fn record<const N: usize>(&mut self) -> Result<Payload<'a>, ProtoError> {
        let (head, rest) = self
            .0
            .split_first_chunk::<N>()
            .ok_or(ProtoError::MalformedPayload)?;
        self.0 = rest;
        Ok(Payload(head))
    }

    /// `count` items of `N` bytes each.
    #[inline]
    fn list<const N: usize, T>(
        &mut self,
        count: u8,
        read_item: impl Fn(&mut Payload<'a>) -> Result<T, ProtoError>,
    ) -> Result<Vec<T>, ProtoError> {
        let len = usize::from(count).saturating_mul(N);
        let (bytes, rest) = self
            .0
            .split_at_checked(len)
            .ok_or(ProtoError::MalformedPayload)?;
        self.0 = rest;
        let mut items = Vec::with_capacity(usize::from(count));
        for item in bytes.as_chunks::<N>().0 {
            items.push(read_item(&mut Payload(item))?);
        }
        Ok(items)
    }

    #[inline]
    fn kv_pair(&mut self) -> Result<(KeyId, i64), ProtoError> {
        Ok((self.u16()?, self.i64()?))
    }

    #[inline]
    fn book_level(&mut self) -> Result<(i64, i64, u32), ProtoError> {
        Ok((self.i64()?, self.i64()?, self.u32()?))
    }

    #[inline]
    fn book_op(&mut self) -> Result<BookLevelOp, ProtoError> {
        Ok(BookLevelOp {
            price: self.i64()?,
            qty: self.i64()?,
            num_orders: self.u32()?,
            side: self.u8()?,
            action: self.u8()?,
            level: self.u8()?,
            _pad: 0,
        })
    }
}

/// Inspect the next complete frame in `buf`. Returns `(consumed_bytes, msg_type, flags, payload)`.
///
/// # Errors
///
/// `Incomplete` if `buf` ends before the frame does, `InvalidLength` if the length field is
/// below `FRAME_HEADER_LEN` or above `MAX_FRAME_LEN`, `UnknownMsgType` for any other type.
pub fn peek_frame(buf: &[u8]) -> Result<(usize, MsgType, u8, &[u8]), ProtoError> {
    let &[l0, l1, l2, l3, type_code, flags] = buf
        .first_chunk::<FRAME_HEADER_LEN>()
        .ok_or(ProtoError::Incomplete)?;
    // A length that does not fit `usize` is far above the maximum as well.
    let total_len = usize::try_from(u32::from_le_bytes([l0, l1, l2, l3])).unwrap_or(usize::MAX);
    if !(FRAME_HEADER_LEN..=MAX_FRAME_LEN).contains(&total_len) {
        return Err(ProtoError::InvalidLength(total_len));
    }
    let payload = buf
        .get(FRAME_HEADER_LEN..total_len)
        .ok_or(ProtoError::Incomplete)?;
    let msg_type = MsgType::from_u8(type_code).ok_or(ProtoError::UnknownMsgType(type_code))?;
    Ok((total_len, msg_type, flags, payload))
}

/// Decode the next message a client sent. Returns it with the bytes it used.
///
/// Payload bytes after the last known field are ignored.
///
/// # Errors
///
/// Those of [`peek_frame`], and `MalformedPayload` if the payload is too short, holds invalid
/// UTF-8, or belongs to a message only servers send.
pub fn decode_client_msg(buf: &[u8]) -> Result<(usize, ClientMsg), ProtoError> {
    let (consumed, msg_type, flags, bytes) = peek_frame(buf)?;
    let mut p = Payload(bytes);
    let msg = match msg_type {
        MsgType::Login => ClientMsg::Login {
            token: p.string()?,
            client_name: p.string()?,
        },
        MsgType::Subscribe => ClientMsg::Subscribe {
            req_id: p.u32()?,
            throttle_ms: p.u32()?,
            key_mask: p.u128()?,
            class_mask: if flags == 0 {
                stream_class::CLASS_KV
            } else {
                flags
            },
            pattern: p.string()?,
        },
        MsgType::Unsubscribe => ClientMsg::Unsubscribe { req_id: p.u32()? },
        MsgType::Heartbeat => ClientMsg::Heartbeat { ts_ns: p.u64()? },
        MsgType::LoginAck
        | MsgType::SubAck
        | MsgType::KvBatch
        | MsgType::PathInfo
        | MsgType::BookSnap
        | MsgType::BookDelta
        | MsgType::Trade
        | MsgType::NameInfo
        | MsgType::Status => return Err(ProtoError::MalformedPayload),
    };
    Ok((consumed, msg))
}

/// Decode the next message a server sent. Returns it with the bytes it used.
///
/// Payload bytes after the last known field are ignored.
///
/// # Errors
///
/// Those of [`peek_frame`], and `MalformedPayload` if the payload is too short, holds invalid
/// UTF-8, or belongs to a message only clients send.
pub fn decode_server_msg(buf: &[u8]) -> Result<(usize, ServerMsg), ProtoError> {
    let (consumed, msg_type, flags, bytes) = peek_frame(buf)?;
    let mut p = Payload(bytes);
    let msg = match msg_type {
        MsgType::LoginAck => ServerMsg::LoginAck {
            session_id: p.u32()?,
            heartbeat_ms: p.u32()?,
            ok: p.u8()? != 0,
        },
        MsgType::SubAck => ServerMsg::SubAck {
            req_id: p.u32()?,
            resolved_count: p.u32()?,
            snapshot_seq: p.u64()?,
        },
        MsgType::KvBatch => kv_batch(&mut p, flags)?,
        MsgType::PathInfo => ServerMsg::PathInfo {
            inst: p.u32()?,
            path: p.string()?,
        },
        MsgType::NameInfo => ServerMsg::NameInfo {
            inst: p.u32()?,
            names: Names {
                code: p.string()?,
                name: p.string()?,
                currency: p.string()?,
                unit: p.string()?,
            },
        },
        MsgType::BookSnap => book_snap(&mut p)?,
        MsgType::BookDelta => book_delta(&mut p)?,
        MsgType::Trade => trade(&mut p)?,
        MsgType::Status => ServerMsg::Status {
            source: p.u16()?,
            inst: p.u32()?,
            status: SourceStatus::from_u8(p.u8()?),
        },
        MsgType::Heartbeat => ServerMsg::Heartbeat { ts_ns: p.u64()? },
        MsgType::Login | MsgType::Subscribe | MsgType::Unsubscribe => {
            return Err(ProtoError::MalformedPayload)
        }
    };
    Ok((consumed, msg))
}

/// What the hub says about itself in the payload of a `LoginAck`. `None` if it is an older hub.
#[must_use]
pub fn decode_hub_info(login_ack_payload: &[u8]) -> Option<HubInfo> {
    let mut p = Payload(login_ack_payload.get(9..)?);
    Some(HubInfo {
        run_id: p.u64().ok()?,
        known_token: p.u8().ok()? != 0,
    })
}

fn kv_batch(p: &mut Payload<'_>, flags: u8) -> Result<ServerMsg, ProtoError> {
    let mut head = p.record::<13>()?;
    let inst = head.u32()?;
    let seq = head.u64()?;
    let count = head.u8()?;
    Ok(ServerMsg::KvBatch {
        inst,
        seq,
        flags,
        pairs: p.list::<10, _>(count, Payload::kv_pair)?,
    })
}

fn book_snap(p: &mut Payload<'_>) -> Result<ServerMsg, ProtoError> {
    let mut head = p.record::<15>()?;
    let inst = head.u32()?;
    let seq = head.u64()?;
    let decimals = head.u8()?;
    let bid_count = head.u8()?;
    let ask_count = head.u8()?;
    Ok(ServerMsg::BookSnap {
        inst,
        seq,
        decimals,
        bids: p.list::<20, _>(bid_count, Payload::book_level)?,
        asks: p.list::<20, _>(ask_count, Payload::book_level)?,
    })
}

fn book_delta(p: &mut Payload<'_>) -> Result<ServerMsg, ProtoError> {
    let mut head = p.record::<18>()?;
    let inst = head.u32()?;
    let seq = head.u64()?;
    let rpt_seq = head.u32()?;
    let decimals = head.u8()?;
    let count = head.u8()?;
    Ok(ServerMsg::BookDelta {
        inst,
        seq,
        rpt_seq,
        decimals,
        ops: p.list::<23, _>(count, Payload::book_op)?,
    })
}

fn trade(p: &mut Payload<'_>) -> Result<ServerMsg, ProtoError> {
    let mut p = p.record::<46>()?;
    Ok(ServerMsg::Trade {
        inst: p.u32()?,
        seq: p.u64()?,
        ts_venue: p.u64()?,
        trade_id: p.u64()?,
        price: p.i64()?,
        qty: p.i64()?,
        aggressor_side: p.u8()?,
        decimals: p.u8()?,
    })
}
