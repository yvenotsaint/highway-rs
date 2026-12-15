#![forbid(unsafe_code)]

//! Last-Value Cache (Seqlock SoA `KvRecord`), `InstrumentRegistry`, and atomic
//! `lvc.snap` / `registry.snap` restart persistence.

pub mod book;
pub mod lvc;
pub mod registry;
pub mod snapshot;

pub use book::{OrderBook, PriceLevel, DEFAULT_BOOK_DEPTH, MAX_BOOK_DEPTH};
pub use lvc::{KvRecord, Lvc};
pub use registry::{InstrumentMeta, InstrumentRegistry};
pub use snapshot::{load_snapshot, save_snapshot, SnapshotError, SnapshotStats};
