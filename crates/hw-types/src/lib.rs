#![forbid(unsafe_code)]

//! Canonical zero-copy types for Highway (SecDef-first KV model).

pub mod keys;
pub mod path;
pub mod record;

pub use keys::{KeyClass, KeyDef, KeyId, ValueType, KEY_DICT, MAX_SLOTS};
pub use path::{is_private_path, InstrumentPath, PathError};
pub use record::{
    book_action, flags, stream_class, BookDeltaPayload, BookLevelOp, BusSlot, Hdr, InstrumentClass,
    KvUpdatePayload, PathRegPayload, RecordKind, SourceId, SourceStatus, StatusPayload,
    TradePayload, MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT,
};

/// Dense instrument index assigned by `InstrumentRegistry`.
pub type InstrumentId = u32;

/// Global monotonic sequence number assigned exclusively by the sequencer.
pub type Seq = u64;

/// Nanoseconds since Unix epoch.
pub type Ts = u64;

/// Fixed-point price mantissa (scale defined per instrument via `DECIMALS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Px(pub i64);

impl Px {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub fn from_f64_scaled(value: f64, decimals: u8) -> Self {
        let factor = pow10(decimals) as f64;
        Self((value * factor).round() as i64)
    }

    #[inline]
    pub fn to_f64(self, decimals: u8) -> f64 {
        self.0 as f64 / pow10(decimals) as f64
    }
}

/// Fast lookup table for powers of ten (0..=12).
#[inline]
pub const fn pow10(exp: u8) -> i64 {
    const TABLE: [i64; 13] = [
        1,
        10,
        100,
        1_000,
        10_000,
        100_000,
        1_000_000,
        10_000_000,
        100_000_000,
        1_000_000_000,
        10_000_000_000,
        100_000_000_000,
        1_000_000_000_000,
    ];
    if (exp as usize) < TABLE.len() {
        TABLE[exp as usize]
    } else {
        TABLE[TABLE.len() - 1]
    }
}
