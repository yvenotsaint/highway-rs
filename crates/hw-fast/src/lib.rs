#![forbid(unsafe_code)]

//! Pure-Rust, zero-`tokio` FIX/FAST 1.1 decoding library for Highway:
//! - `template`: XML template loader for FIX/FAST 1.1 schemas (e.g. FIX50SP2, SPECTRA, CME)
//! - `codec`: FAST 1.1 stop-bit/PMAP/decimal wire decoder + optional 4-byte UDP preamble
//! - `arbiter`: A/B UDP feed arbitrator + Snapshot/Incremental gap recovery state machine
//! - `udp`: non-blocking `mio` multicast receiver

pub mod arbiter;
pub mod codec;
pub mod template;
pub mod udp;

pub use arbiter::{ArbiterAction, FeedArbitrator, RecoveryPhase, RecoveryStateMachine};
pub use codec::{
    decode_moex_preamble, decode_pmap, decode_signed_stop_bit, decode_unsigned_stop_bit,
    DecodedFastMsg, FastDecoder, FastError, FastValue,
};
pub use template::{
    parse_templates_xml, FastFieldDef, FastFieldType, FastOperator, FastTemplate, TemplateRegistry,
};
pub use udp::MulticastReceiver;
