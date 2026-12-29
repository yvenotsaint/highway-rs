#![forbid(unsafe_code)]

//! Thread-per-core `mio` (epoll/kqueue) distribution gateway for Highway.
//!
//! Features:
//! - Key-mask (`u128`) subscription filtering per `(session, instrument)`
//! - Conflation via dirty-key bitsets when throttled or above high watermark
//! - Non-blocking broadcast ring drain with automatic LVC resync on overrun
//! - Bounded per-session output buffers (64 KB initial, 1 MB cap)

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

mod access;
mod client;
mod fanout;
pub mod rbac;
mod server;
mod session;

pub use rbac::{
    RbacConfig, RbacConfigError, RbacMode, RbacPolicy, RoleConfig, SessionAcl, TokenConfig,
};
pub use server::{GatewayConfig, GatewayServer, Timeouts};

use hw_types::{InstrumentId, KeyId};

/// Mask bit of a key. A key without a slot has none.
#[inline]
const fn key_bit(key: KeyId) -> u128 {
    if key < 128 {
        1 << key
    } else {
        0
    }
}

// `key_bit` covers exactly the keys with a slot.
const _: () = assert!(hw_types::MAX_SLOTS == 128);

/// An instrument id as an index. One that does not fit `usize` is out of range of every table.
#[inline]
fn table_index(inst: InstrumentId) -> usize {
    usize::try_from(inst).unwrap_or(usize::MAX)
}

/// Parse an optional virtual order-book route prefix:
/// - `"OB.MOEX.TQBR.LKOH"` -> `Some((None, "MOEX.TQBR.LKOH"))` (use server `book_depth`)
/// - `"OB10.MOEX.TQBR.LKOH"` -> `Some((Some(10), "MOEX.TQBR.LKOH"))`
/// - `"OB20.MOEX.TQBR.*"` -> `Some((Some(20), "MOEX.TQBR.*"))`
/// - `"OB50.MOEX.RFUD.SIH6"` -> `Some((Some(50), "MOEX.RFUD.SIH6"))`
pub fn parse_ob_prefix(pattern: &str) -> Option<(Option<usize>, &str)> {
    let (head, rest) = pattern.trim().split_once('.')?;
    // `None` if byte 2 lies inside a multi-byte character, which no prefix has.
    let (prefix, depth) = head.split_at_checked(2)?;
    if !prefix.eq_ignore_ascii_case("OB") {
        return None;
    }
    if depth.is_empty() {
        return Some((None, rest));
    }
    let depth = depth.parse::<usize>().ok()?;
    (1..=50).contains(&depth).then_some((Some(depth), rest))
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

    #[test]
    fn rejects_prefixes_that_only_resemble_an_order_book() {
        // Byte 2 lies inside a multi-byte character in the first three.
        for pattern in [
            "\u{20ac}.MOEX",
            "O\u{e9}5.MOEX",
            "\u{1f600}\u{1f600}.*",
            "OB\u{e9}.MOEX",
            "O.MOEX",
            ".MOEX",
            "OB0.MOEX",
            "OB51.MOEX",
            "OB-5.MOEX",
            "OB99999999999999999999999.MOEX",
            "OB",
            "",
        ] {
            assert_eq!(parse_ob_prefix(pattern), None, "{pattern}");
        }
    }

    #[test]
    fn key_bits_cover_exactly_the_slots() {
        assert_eq!(key_bit(0), 1);
        assert_eq!(key_bit(127), 1 << 127);
        assert_eq!(key_bit(128), 0);
        assert_eq!(key_bit(u16::MAX), 0);
    }
}
