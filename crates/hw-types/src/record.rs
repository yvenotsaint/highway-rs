#![forbid(unsafe_code)]

//! Fixed-size 128-byte cache-line-aligned bus records (`bytemuck::Pod`).

use bytemuck::{NoUninit, Pod, Zeroable};

use crate::{InstrumentId, KeyId, Names, NamesPayload, Seq, Ts};

/// Maximum `(KeyId, i64)` pairs carried in a single 128-byte `BusSlot`.
pub const MAX_KV_PAIRS_PER_SLOT: usize = 8;

/// Maximum `BookLevelOp` updates carried in a single 128-byte `BusSlot`.
pub const MAX_BOOK_OPS_PER_SLOT: usize = 3;

/// Stream class bitmask carried in `Subscribe` frame header `flags`.
/// `0` defaults to `CLASS_KV` for backward compatibility.
pub mod stream_class {
    pub const CLASS_KV: u8 = 1 << 0;
    pub const CLASS_BOOK: u8 = 1 << 1;
    pub const CLASS_TRADE: u8 = 1 << 2;
    /// What the exchange calls the instruments. Not in `CLASS_ALL`: a client that does not know
    /// the message takes it for an error, so it must ask for it.
    pub const CLASS_NAMES: u8 = 1 << 3;
    /// All classes of market data.
    pub const CLASS_ALL: u8 = CLASS_KV | CLASS_BOOK | CLASS_TRADE;
}

/// Book delta action codes in `BookLevelOp::action`.
pub mod book_action {
    pub const NEW: u8 = 0;
    pub const CHANGE: u8 = 1;
    pub const DELETE: u8 = 2;
    pub const CLEAR_SIDE: u8 = 3;
    pub const CLEAR_BOOK: u8 = 4;
}

/// Bit flags in `Hdr::flags`.
pub mod flags {
    pub const SNAPSHOT: u8 = 1 << 0;
    pub const LAST_IN_TXN: u8 = 1 << 1;
    pub const STALE: u8 = 1 << 2;
    pub const DELETED: u8 = 1 << 3;
}

/// Bits of `StatusPayload::detail` in a `ResyncEnd` for the whole source: the kinds of holdings
/// that the load has brought without a gap. One that it did not mention is gone.
pub mod complete_load {
    /// `PRIV.*.*.POS_*`
    pub const POSITIONS: u64 = 1 << 0;
    /// `PRIV.*.*.CASH_*`
    pub const CASH: u64 = 1 << 1;
    /// `PRIV.*.*.DUE_*`
    pub const DUE: u64 = 1 << 2;
    /// `PRIV.*.*.LIMIT_*`
    pub const LIMITS: u64 = 1 << 3;
}

/// Identifies the producing adapter / source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, NoUninit)]
#[repr(u16)]
pub enum SourceId {
    Unknown = 0,
    AstsEq = 1,
    AstsFx = 2,
    AstsMm = 3,
    Plaza2Fut = 4,
    Plaza2Opt = 5,
    DatabentoGlbx = 6,
    DatabentoEq = 7,
    Contrib = 8,
    System = 9,
    FastAstsFond = 10,
    FastAstsCurr = 11,
    FastSpectraFut = 12,
    FastSpectraOpt = 13,
    /// Options on US stocks.
    DatabentoOpra = 14,
    /// Every other dataset of Databento.
    DatabentoOther = 15,
    BinanceSpot = 20,
    BinanceUsdm = 21,
    BinanceCoinm = 22,
    BinanceOpt = 23,
    BybitSpot = 24,
    BybitLinear = 25,
    BybitInverse = 26,
    BybitOpt = 27,
    HyperliquidPerp = 28,
    HyperliquidSpot = 29,
    OkxSpot = 30,
    OkxDeriv = 31,
    BitgetSpot = 32,
    BitgetFut = 33,
    DeribitDeriv = 34,
    DeribitSpot = 35,
}

impl SourceId {
    /// The code carried on the wire.
    #[inline]
    #[must_use]
    pub fn as_u16(self) -> u16 {
        bytemuck::cast(self)
    }

    #[inline]
    pub const fn from_u16(v: u16) -> Self {
        match v {
            1 => Self::AstsEq,
            2 => Self::AstsFx,
            3 => Self::AstsMm,
            4 => Self::Plaza2Fut,
            5 => Self::Plaza2Opt,
            6 => Self::DatabentoGlbx,
            7 => Self::DatabentoEq,
            8 => Self::Contrib,
            9 => Self::System,
            10 => Self::FastAstsFond,
            11 => Self::FastAstsCurr,
            12 => Self::FastSpectraFut,
            13 => Self::FastSpectraOpt,
            14 => Self::DatabentoOpra,
            15 => Self::DatabentoOther,
            20 => Self::BinanceSpot,
            21 => Self::BinanceUsdm,
            22 => Self::BinanceCoinm,
            23 => Self::BinanceOpt,
            24 => Self::BybitSpot,
            25 => Self::BybitLinear,
            26 => Self::BybitInverse,
            27 => Self::BybitOpt,
            28 => Self::HyperliquidPerp,
            29 => Self::HyperliquidSpot,
            30 => Self::OkxSpot,
            31 => Self::OkxDeriv,
            32 => Self::BitgetSpot,
            33 => Self::BitgetFut,
            34 => Self::DeribitDeriv,
            35 => Self::DeribitSpot,
            _ => Self::Unknown,
        }
    }
}

/// Instrument class / layout identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, NoUninit)]
#[repr(u8)]
pub enum InstrumentClass {
    Unknown = 0,
    Equity = 1,
    Bond = 2,
    Fx = 3,
    Future = 4,
    Option = 5,
    Curve = 6,
    Spot = 7,
    Perpetual = 8,
}

impl InstrumentClass {
    /// The code carried on the wire.
    #[inline]
    #[must_use]
    pub fn as_u8(self) -> u8 {
        bytemuck::cast(self)
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Equity,
            2 => Self::Bond,
            3 => Self::Fx,
            4 => Self::Future,
            5 => Self::Option,
            6 => Self::Curve,
            7 => Self::Spot,
            8 => Self::Perpetual,
            _ => Self::Unknown,
        }
    }
}

/// Discriminator in `Hdr::kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, NoUninit)]
#[repr(u8)]
pub enum RecordKind {
    Empty = 0,
    KvUpdate = 1,
    Status = 2,
    PathReg = 3,
    /// RELIABLE event stream — never conflated.
    Trade = 4,
    /// State stream — aggregated order book level deltas.
    BookDelta = 5,
    /// What the exchange calls an instrument, see [`NamesPayload`].
    NameInfo = 6,
}

impl RecordKind {
    /// The code carried on the wire.
    #[inline]
    #[must_use]
    pub fn as_u8(self) -> u8 {
        bytemuck::cast(self)
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::KvUpdate,
            2 => Self::Status,
            3 => Self::PathReg,
            4 => Self::Trade,
            5 => Self::BookDelta,
            6 => Self::NameInfo,
            _ => Self::Empty,
        }
    }
}

/// Source / instrument health states carried in `KEY_SRC_STATUS` and `StatusPayload`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, NoUninit)]
#[repr(u8)]
pub enum SourceStatus {
    Online = 0,
    Stale = 1,
    ResyncBegin = 2,
    ResyncEnd = 3,
    Gap = 4,
    SlowConsumer = 5,
}

impl SourceStatus {
    /// The code carried on the wire.
    #[inline]
    #[must_use]
    pub fn as_u8(self) -> u8 {
        bytemuck::cast(self)
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Online,
            1 => Self::Stale,
            2 => Self::ResyncBegin,
            3 => Self::ResyncEnd,
            4 => Self::Gap,
            5 => Self::SlowConsumer,
            _ => Self::Stale,
        }
    }
}

/// Common 32-byte record header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct Hdr {
    pub seq: Seq,
    pub ts_venue: Ts,
    pub ts_recv: Ts,
    pub kind: u8,
    pub flags: u8,
    pub source: u16,
    pub inst: InstrumentId,
}

/// 96-byte payload for `RecordKind::KvUpdate` (up to 8 `(KeyId, i64)` pairs).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct KvUpdatePayload {
    pub count: u8,
    pub class: u8,
    pub _pad0: [u8; 6],
    pub key_ids: [KeyId; MAX_KV_PAIRS_PER_SLOT],
    pub values: [i64; MAX_KV_PAIRS_PER_SLOT],
    pub _pad1: [u8; 8],
}

/// 96-byte payload for `RecordKind::Status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct StatusPayload {
    pub status: u8,
    /// 0 = entire source, 1 = single instrument (`hdr.inst`).
    pub scope: u8,
    pub _pad0: [u8; 6],
    pub epoch: u64,
    /// With `ResyncEnd`: see [`complete_load`]. 0 otherwise.
    pub detail: u64,
    pub _pad1: [u64; 9],
}

/// 96-byte payload for `RecordKind::PathReg` (dynamic path registration over SHM).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
#[repr(C)]
pub struct PathRegPayload {
    pub path_len: u8,
    pub class: u8,
    pub _pad0: [u8; 6],
    pub path_bytes: [u8; 64],
    pub _pad1: [u8; 24],
}

impl Default for PathRegPayload {
    fn default() -> Self {
        Self::zeroed()
    }
}

impl PathRegPayload {
    pub fn from_path(path: &str, class: InstrumentClass) -> Option<Self> {
        let bytes = path.as_bytes();
        if bytes.is_empty() {
            return None;
        }
        let mut out = Self::zeroed();
        out.path_len = u8::try_from(bytes.len()).ok()?;
        out.class = class.as_u8();
        // `None` for a path longer than the field.
        out.path_bytes
            .get_mut(..bytes.len())?
            .copy_from_slice(bytes);
        Some(out)
    }

    pub fn path_str(&self) -> Option<&str> {
        // A length beyond the field means the whole field.
        let bytes = self
            .path_bytes
            .get(..usize::from(self.path_len))
            .unwrap_or(&self.path_bytes);
        std::str::from_utf8(bytes).ok()
    }
}

/// 96-byte payload for `RecordKind::Trade` (RELIABLE event, never conflated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct TradePayload {
    pub price: i64,
    pub qty: i64,
    pub trade_id: u64,
    /// 0 = Unknown, 1 = Buy, 2 = Sell.
    pub aggressor_side: u8,
    pub decimals: u8,
    /// Fixed-point decimal places for `qty` (0 = integer lots, e.g. MOEX; 1..=12 for crypto).
    pub qty_decimals: u8,
    pub _pad0: [u8; 5],
    pub _pad1: [u64; 8],
}

/// Single 24-byte order book level operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct BookLevelOp {
    pub price: i64,
    pub qty: i64,
    pub num_orders: u32,
    /// 0 = Bid, 1 = Ask.
    pub side: u8,
    /// See `book_action::*`.
    pub action: u8,
    /// 0-based level hint (or `0xFF` for price-keyed matching).
    pub level: u8,
    pub _pad: u8,
}

/// 96-byte payload for `RecordKind::BookDelta` (up to 3 level operations per 128 B slot).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Pod, Zeroable)]
#[repr(C)]
pub struct BookDeltaPayload {
    pub count: u8,
    pub decimals: u8,
    /// Fixed-point decimal places for level `qty` (0 = integer lots; 1..=12 for crypto).
    pub qty_decimals: u8,
    pub _pad0: u8,
    pub rpt_seq: u32,
    pub _pad1: [u64; 2],
    pub ops: [BookLevelOp; MAX_BOOK_OPS_PER_SLOT],
}

/// Fixed 128-byte, 64-byte-aligned slot used on both SHM SPSC rings and the Broadcast Ring.
#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C, align(64))]
pub struct BusSlot {
    pub hdr: Hdr,
    pub payload: [u8; 96],
}

impl Default for BusSlot {
    fn default() -> Self {
        Self::zeroed()
    }
}

impl std::fmt::Debug for BusSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BusSlot")
            .field("hdr", &self.hdr)
            .finish()
    }
}

impl BusSlot {
    #[inline]
    pub fn kv_update(
        source: SourceId,
        inst: InstrumentId,
        class: InstrumentClass,
        ts_venue: Ts,
        ts_recv: Ts,
        slot_flags: u8,
        pairs: &[(KeyId, i64)],
    ) -> Self {
        let mut payload = KvUpdatePayload::zeroed();
        payload.class = class.as_u8();
        // Pairs beyond the slot's capacity are dropped.
        let slots = payload.key_ids.iter_mut().zip(&mut payload.values);
        for (count, ((key_id, value), &pair)) in (1..).zip(slots.zip(pairs)) {
            (*key_id, *value) = pair;
            payload.count = count;
        }
        Self {
            hdr: Hdr {
                seq: 0,
                ts_venue,
                ts_recv,
                kind: RecordKind::KvUpdate.as_u8(),
                flags: slot_flags,
                source: source.as_u16(),
                inst,
            },
            payload: bytemuck::cast(payload),
        }
    }

    #[inline]
    pub fn status(
        source: SourceId,
        inst: InstrumentId,
        status: SourceStatus,
        scope: u8,
        epoch: u64,
        ts_recv: Ts,
    ) -> Self {
        let payload = StatusPayload {
            status: status.as_u8(),
            scope,
            _pad0: [0; 6],
            epoch,
            detail: 0,
            _pad1: [0; 9],
        };
        Self {
            hdr: Hdr {
                seq: 0,
                ts_venue: ts_recv,
                ts_recv,
                kind: RecordKind::Status.as_u8(),
                flags: flags::LAST_IN_TXN,
                source: source.as_u16(),
                inst,
            },
            payload: bytemuck::cast(payload),
        }
    }

    /// The end of a full load of the whole source. `complete` has the bits of
    /// [`complete_load`].
    #[inline]
    #[must_use]
    pub fn load_end(source: SourceId, complete: u64, epoch: u64, ts_recv: Ts) -> Self {
        let mut slot = Self::status(source, 0, SourceStatus::ResyncEnd, 0, epoch, ts_recv);
        let mut payload: StatusPayload = bytemuck::cast(slot.payload);
        payload.detail = complete;
        slot.payload = bytemuck::cast(payload);
        slot
    }

    #[inline]
    pub fn path_reg(
        source: SourceId,
        inst: InstrumentId,
        path: &str,
        class: InstrumentClass,
        ts_recv: Ts,
    ) -> Option<Self> {
        let payload = PathRegPayload::from_path(path, class)?;
        Some(Self {
            hdr: Hdr {
                seq: 0,
                ts_venue: ts_recv,
                ts_recv,
                kind: RecordKind::PathReg.as_u8(),
                flags: flags::LAST_IN_TXN,
                source: source.as_u16(),
                inst,
            },
            payload: bytemuck::cast(payload),
        })
    }

    #[inline]
    // WAIVER(CR-003): grouping the fields would break this published signature | Approved: yvenotsaint, yvenotsaint | Ticket: PR-8
    #[expect(clippy::too_many_arguments)]
    pub fn trade(
        source: SourceId,
        inst: InstrumentId,
        ts_venue: Ts,
        ts_recv: Ts,
        price: i64,
        qty: i64,
        trade_id: u64,
        aggressor_side: u8,
        decimals: u8,
    ) -> Self {
        Self::trade_scaled(
            source,
            inst,
            ts_venue,
            ts_recv,
            price,
            qty,
            trade_id,
            aggressor_side,
            decimals,
            0,
        )
    }

    #[inline]
    // WAIVER(CR-003): grouping the fields would break this published signature | Approved: yvenotsaint, yvenotsaint | Ticket: PR-8
    #[expect(clippy::too_many_arguments)]
    pub fn trade_scaled(
        source: SourceId,
        inst: InstrumentId,
        ts_venue: Ts,
        ts_recv: Ts,
        price: i64,
        qty: i64,
        trade_id: u64,
        aggressor_side: u8,
        decimals: u8,
        qty_decimals: u8,
    ) -> Self {
        let payload = TradePayload {
            price,
            qty,
            trade_id,
            aggressor_side,
            decimals,
            qty_decimals,
            _pad0: [0; 5],
            _pad1: [0; 8],
        };
        Self {
            hdr: Hdr {
                seq: 0,
                ts_venue,
                ts_recv,
                kind: RecordKind::Trade.as_u8(),
                flags: flags::LAST_IN_TXN,
                source: source.as_u16(),
                inst,
            },
            payload: bytemuck::cast(payload),
        }
    }

    #[inline]
    // WAIVER(CR-003): grouping the fields would break this published signature | Approved: yvenotsaint, yvenotsaint | Ticket: PR-8
    #[expect(clippy::too_many_arguments)]
    pub fn book_delta(
        source: SourceId,
        inst: InstrumentId,
        ts_venue: Ts,
        ts_recv: Ts,
        slot_flags: u8,
        decimals: u8,
        rpt_seq: u32,
        ops: &[BookLevelOp],
    ) -> Self {
        Self::book_delta_scaled(
            source,
            inst,
            ts_venue,
            ts_recv,
            slot_flags,
            decimals,
            0,
            rpt_seq,
            ops,
        )
    }

    #[inline]
    // WAIVER(CR-003): grouping the fields would break this published signature | Approved: yvenotsaint, yvenotsaint | Ticket: PR-8
    #[expect(clippy::too_many_arguments)]
    pub fn book_delta_scaled(
        source: SourceId,
        inst: InstrumentId,
        ts_venue: Ts,
        ts_recv: Ts,
        slot_flags: u8,
        decimals: u8,
        qty_decimals: u8,
        rpt_seq: u32,
        ops: &[BookLevelOp],
    ) -> Self {
        let mut payload = BookDeltaPayload::zeroed();
        payload.decimals = decimals;
        payload.qty_decimals = qty_decimals;
        payload.rpt_seq = rpt_seq;
        // Operations beyond the slot's capacity are dropped.
        for (count, (slot, &op)) in (1..).zip(payload.ops.iter_mut().zip(ops)) {
            *slot = op;
            payload.count = count;
        }
        Self {
            hdr: Hdr {
                seq: 0,
                ts_venue,
                ts_recv,
                kind: RecordKind::BookDelta.as_u8(),
                flags: slot_flags,
                source: source.as_u16(),
                inst,
            },
            payload: bytemuck::cast(payload),
        }
    }

    #[inline]
    pub fn kind(&self) -> RecordKind {
        RecordKind::from_u8(self.hdr.kind)
    }

    #[inline]
    pub fn as_kv_update(&self) -> Option<KvUpdatePayload> {
        if self.kind() == RecordKind::KvUpdate {
            Some(bytemuck::cast(self.payload))
        } else {
            None
        }
    }

    #[inline]
    pub fn as_status(&self) -> Option<StatusPayload> {
        if self.kind() == RecordKind::Status {
            Some(bytemuck::cast(self.payload))
        } else {
            None
        }
    }

    /// `None` if the texts are too long.
    #[must_use]
    pub fn name_info(
        source: SourceId,
        inst: InstrumentId,
        names: &Names,
        ts_recv: Ts,
    ) -> Option<Self> {
        let payload = NamesPayload::new(names)?;
        Some(Self {
            hdr: Hdr {
                seq: 0,
                ts_venue: ts_recv,
                ts_recv,
                kind: RecordKind::NameInfo.as_u8(),
                flags: flags::LAST_IN_TXN,
                source: source.as_u16(),
                inst,
            },
            payload: bytemuck::cast(payload),
        })
    }

    /// `None` also if the record is damaged.
    #[must_use]
    pub fn as_names(&self) -> Option<Names> {
        let payload: NamesPayload = bytemuck::cast(self.payload);
        let is_names = self.kind() == RecordKind::NameInfo;
        is_names.then(|| payload.names()).flatten()
    }

    #[inline]
    pub fn as_path_reg(&self) -> Option<PathRegPayload> {
        if self.kind() == RecordKind::PathReg {
            Some(bytemuck::cast(self.payload))
        } else {
            None
        }
    }

    #[inline]
    pub fn as_trade(&self) -> Option<TradePayload> {
        if self.kind() == RecordKind::Trade {
            Some(bytemuck::cast(self.payload))
        } else {
            None
        }
    }

    #[inline]
    pub fn as_book_delta(&self) -> Option<BookDeltaPayload> {
        if self.kind() == RecordKind::BookDelta {
            Some(bytemuck::cast(self.payload))
        } else {
            None
        }
    }
}

// Compile-time layout guarantees.
const _: () = assert!(std::mem::size_of::<Hdr>() == 32);
const _: () = assert!(std::mem::size_of::<KvUpdatePayload>() == 96);
const _: () = assert!(std::mem::size_of::<StatusPayload>() == 96);
const _: () = assert!(std::mem::size_of::<PathRegPayload>() == 96);
const _: () = assert!(std::mem::size_of::<TradePayload>() == 96);
const _: () = assert!(std::mem::size_of::<BookLevelOp>() == 24);
const _: () = assert!(std::mem::size_of::<BookDeltaPayload>() == 96);
const _: () = assert!(std::mem::size_of::<BusSlot>() == 128);
const _: () = assert!(std::mem::align_of::<BusSlot>() == 64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{KEY_BID, KEY_OFFER};

    #[test]
    fn kv_update_round_trips_zero_copy() {
        let slot = BusSlot::kv_update(
            SourceId::AstsEq,
            42,
            InstrumentClass::Equity,
            1000,
            1005,
            flags::LAST_IN_TXN,
            &[(KEY_BID, 27725), (KEY_OFFER, 27726)],
        );
        assert_eq!(slot.hdr.inst, 42);
        let kv = slot.as_kv_update().unwrap();
        assert_eq!(kv.count, 2);
        assert_eq!(kv.key_ids[0], KEY_BID);
        assert_eq!(kv.values[0], 27725);
        assert_eq!(kv.key_ids[1], KEY_OFFER);
        assert_eq!(kv.values[1], 27726);
    }

    #[test]
    fn slots_hold_what_fits_and_count_it() {
        let pairs: Vec<(KeyId, i64)> = (0..12).map(|i| (i, i64::from(i) * 10)).collect();
        for len in 0..=pairs.len() {
            let class = InstrumentClass::Bond;
            let slot = BusSlot::kv_update(SourceId::Contrib, 1, class, 2, 3, 0, &pairs[..len]);
            let kv = slot.as_kv_update().unwrap();
            let kept = len.min(MAX_KV_PAIRS_PER_SLOT);
            assert_eq!(usize::from(kv.count), kept);
            assert_eq!(kv.class, 2);
            let mut want = [(0, 0); MAX_KV_PAIRS_PER_SLOT];
            want[..kept].copy_from_slice(&pairs[..kept]);
            assert_eq!(kv.key_ids, want.map(|(key_id, _)| key_id));
            assert_eq!(kv.values, want.map(|(_, value)| value));
        }

        let ops: Vec<BookLevelOp> = (1..=5)
            .map(|price| BookLevelOp {
                price,
                ..BookLevelOp::default()
            })
            .collect();
        for len in 0..=ops.len() {
            let slot = BusSlot::book_delta(SourceId::Contrib, 1, 2, 3, 0, 4, 5, &ops[..len]);
            let delta = slot.as_book_delta().unwrap();
            let kept = len.min(MAX_BOOK_OPS_PER_SLOT);
            assert_eq!(usize::from(delta.count), kept);
            let mut want = [BookLevelOp::default(); MAX_BOOK_OPS_PER_SLOT];
            want[..kept].copy_from_slice(&ops[..kept]);
            assert_eq!(delta.ops, want);
        }
    }

    #[test]
    fn path_reg_accepts_1_to_64_bytes_and_survives_a_bad_length() {
        let reg = |path: &str| PathRegPayload::from_path(path, InstrumentClass::Fx);
        for len in [1, 63, 64] {
            let path = "A".repeat(len);
            assert_eq!(reg(&path).unwrap().path_str(), Some(path.as_str()));
        }
        for len in [0, 65, 255, 256, 300] {
            assert!(reg(&"A".repeat(len)).is_none(), "{len}");
        }
        let mut payload = reg(&"A".repeat(64)).unwrap();
        payload.path_len = 255;
        assert_eq!(payload.path_str(), Some("A".repeat(64).as_str()));
    }

    #[test]
    fn enum_codes_match_the_declared_discriminants() {
        for v in 0..=u16::MAX {
            let source = SourceId::from_u16(v);
            assert_eq!(source.as_u16(), source as u16);
            assert!(source.as_u16() == v || source == SourceId::Unknown);
        }
        for v in 0..=u8::MAX {
            let class = InstrumentClass::from_u8(v);
            assert_eq!(class.as_u8(), class as u8);
            assert!(class.as_u8() == v || class == InstrumentClass::Unknown);
            let kind = RecordKind::from_u8(v);
            assert_eq!(kind.as_u8(), kind as u8);
            assert!(kind.as_u8() == v || kind == RecordKind::Empty);
            let status = SourceStatus::from_u8(v);
            assert_eq!(status.as_u8(), status as u8);
            assert!(status.as_u8() == v || status == SourceStatus::Stale);
        }
    }

    /// Regression test for the CR-003 waivers: every positional argument lands in its field.
    #[test]
    fn long_constructors_keep_their_argument_order() {
        let source = SourceId::Contrib;
        let slot = BusSlot::trade_scaled(source, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        let hdr = slot.hdr;
        assert_eq!((hdr.source, hdr.inst), (8, 1));
        assert_eq!((hdr.ts_venue, hdr.ts_recv), (2, 3));
        let t = slot.as_trade().unwrap();
        assert_eq!((t.price, t.qty, t.trade_id), (4, 5, 6));
        assert_eq!((t.aggressor_side, t.decimals, t.qty_decimals), (7, 8, 9));
        let plain = BusSlot::trade(source, 1, 2, 3, 4, 5, 6, 7, 8);
        let scaled = BusSlot::trade_scaled(source, 1, 2, 3, 4, 5, 6, 7, 8, 0);
        assert_eq!(bytemuck::bytes_of(&plain), bytemuck::bytes_of(&scaled));

        let slot = BusSlot::book_delta_scaled(source, 1, 2, 3, 4, 5, 6, 7, &[]);
        let hdr = slot.hdr;
        assert_eq!((hdr.source, hdr.inst), (8, 1));
        assert_eq!((hdr.ts_venue, hdr.ts_recv), (2, 3));
        let d = slot.as_book_delta().unwrap();
        assert_eq!((hdr.flags, d.decimals, d.qty_decimals, d.rpt_seq), (4, 5, 6, 7));
        let plain = BusSlot::book_delta(source, 1, 2, 3, 4, 5, 7, &[]);
        let scaled = BusSlot::book_delta_scaled(source, 1, 2, 3, 4, 5, 0, 7, &[]);
        assert_eq!(bytemuck::bytes_of(&plain), bytemuck::bytes_of(&scaled));
    }
}
