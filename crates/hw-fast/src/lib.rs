#![forbid(unsafe_code)]

//! Pure-Rust, zero-`tokio` FIX/FAST 1.1 decoding library for Highway:
//! - `template`: XML template loader for FIX/FAST 1.1 schemas (e.g. FIX50SP2, SPECTRA, CME)
//! - `codec`: FAST 1.1 stop-bit/PMAP/decimal wire decoder + optional 4-byte UDP preamble
//! - `arbiter`: A/B UDP feed arbitrator + Snapshot/Incremental gap recovery state machine
//! - `sequencer`: puts A/B packets into one order and waits for the other line before a gap
//! - `udp`: non-blocking `mio` multicast receiver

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

pub mod arbiter;
pub mod codec;
pub mod sequencer;
pub mod template;
pub mod udp;

pub use arbiter::{ArbiterAction, FeedArbitrator, RecoveryPhase, RecoveryStateMachine};
pub use codec::{
    decode_moex_preamble, decode_pmap, decode_signed_stop_bit, decode_unsigned_stop_bit,
    scale_decimal, DecodedFastMsg, FastDecoder, FastError, FastValue,
};
pub use sequencer::{FeedSequencer, Offered, Ready, SequencerConfig};
pub use template::{
    parse_templates_xml, FastFieldDef, FastFieldType, FastOperator, FastTemplate, TemplateRegistry,
};
pub use udp::MulticastReceiver;
