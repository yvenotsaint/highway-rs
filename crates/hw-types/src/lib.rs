#![forbid(unsafe_code)]

//! Canonical zero-copy types for Highway (SecDef-first KV model).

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

pub mod keys;
pub mod account;
pub mod names;
pub mod num;
pub mod path;
pub mod record;

pub use keys::{KeyClass, KeyDef, KeyId, ValueType, KEY_DICT, MAX_SLOTS};
pub use names::{Names, NamesPayload};
pub use path::{is_private_path, InstrumentPath, PathError};
pub use record::{
    book_action, complete_load, flags, stream_class, BookDeltaPayload, BookLevelOp, BusSlot, Hdr, InstrumentClass,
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
        let factor = num::f64_from_i64(pow10(decimals));
        Self(num::i64_from_f64_saturating((value * factor).round()))
    }

    #[inline]
    pub fn to_f64(self, decimals: u8) -> f64 {
        num::f64_from_i64(self.0) / num::f64_from_i64(pow10(decimals))
    }
}

/// Powers of ten for exponents 0 to 12. Larger exponents give 10^12.
#[inline]
pub const fn pow10(exp: u8) -> i64 {
    match exp {
        0 => 1,
        1 => 10,
        2 => 100,
        3 => 1_000,
        4 => 10_000,
        5 => 100_000,
        6 => 1_000_000,
        7 => 10_000_000,
        8 => 100_000_000,
        9 => 1_000_000_000,
        10 => 10_000_000_000,
        11 => 100_000_000_000,
        _ => 1_000_000_000_000,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pow10_is_exact_and_stops_at_twelve() {
        for exp in 0..=u8::MAX {
            assert_eq!(pow10(exp), 10_i64.pow(u32::from(exp.min(12))), "{exp}");
        }
    }

    #[test]
    fn px_scales_rounds_and_saturates() {
        assert_eq!(Px::from_f64_scaled(277.255, 2), Px(27_726));
        assert_eq!(Px::from_f64_scaled(-0.015, 2), Px(-2));
        assert_eq!(Px::from_f64_scaled(f64::NAN, 2), Px::ZERO);
        assert_eq!(Px::from_f64_scaled(1e300, 2), Px(i64::MAX));
        assert_eq!(Px(27_725).to_f64(2), 277.25);
    }
}
