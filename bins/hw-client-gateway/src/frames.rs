//! Frames that are the same for many clients: read and encoded once, then copied.
//!
//! A frame is kept until its instrument changes. The feed changes the store before it publishes
//! the record, so whoever forgets a frame at its record never keeps an old one.

use std::time::Instant;

use ahash::RandomState;
use hashbrown::HashMap;
use hw_lvc::{KvRecord, PriceLevel};
use hw_proto::{encode_book_snap, encode_kv_batch};
use hw_types::{flags, InstrumentId, KeyId, SourceStatus};

use crate::store::Store;

/// Clients choose their keys, so there is no natural limit to the views of an instrument.
const MAX_VIEWS: usize = 64;

/// Beyond this all frames are dropped and made again when they are needed.
pub(crate) const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
struct Values {
    record: Option<Box<KvRecord>>,
    /// By the keys that are in it. At most `MAX_VIEWS`.
    views: Vec<(u128, Vec<u8>)>,
}

#[derive(Default)]
struct Levels {
    /// By depth. At most `MAX_VIEWS`.
    views: Vec<(usize, Vec<u8>)>,
    /// When the book was last found in the middle of an update.
    incomplete_at: Option<Instant>,
}

#[derive(Default)]
struct Entry {
    values: Values,
    book: Levels,
}

#[derive(Default)]
pub(crate) struct Frames {
    by_inst: HashMap<InstrumentId, Entry, RandomState>,
    /// About what the entries take, never less.
    bytes: usize,
}

impl Frames {
    /// The values of `inst` have changed, and its book too if `book` is set.
    pub(crate) fn forget(&mut self, inst: InstrumentId, book: bool) {
        if let Some(entry) = self.by_inst.get_mut(&inst) {
            entry.values = Values::default();
            if book {
                entry.book = Levels::default();
            }
        }
    }

    /// Everything may have changed.
    pub(crate) fn clear(&mut self) {
        self.by_inst.clear();
        self.bytes = 0;
    }

    /// The bytes of all frames.
    #[cfg(test)]
    pub(crate) fn size(&self) -> usize {
        let values = self.by_inst.values().flat_map(|e| &e.values.views);
        let books = self.by_inst.values().flat_map(|e| &e.book.views);
        let sizes = values.map(|v| v.1.len()).chain(books.map(|v| v.1.len()));
        sizes.sum()
    }

    fn count(&mut self, more: usize) {
        self.bytes = self.bytes.saturating_add(more);
        if self.bytes >= MAX_BYTES {
            self.clear();
        }
    }

    /// Append the latest of those `keys` that have a value.
    pub(crate) fn values(
        &mut self,
        batch: &mut Vec<u8>,
        store: &Store,
        inst: InstrumentId,
        keys: u128,
    ) {
        if keys == 0 {
            return;
        }
        let values = &mut self.by_inst.entry(inst).or_default().values;
        if values.record.is_none() {
            values.record = store.lvc.read(inst).map(Box::new);
        }
        let Some(record) = &values.record else {
            return;
        };
        let keys = keys & record.populated_mask();
        if keys == 0 {
            return;
        }
        if let Some((_, frame)) = values.views.iter().find(|(view, _)| *view == keys) {
            batch.extend_from_slice(frame);
            return;
        }
        let frame = values_frame(inst, record, keys);
        batch.extend_from_slice(&frame);
        let more = frame.len().saturating_add(size_of::<KvRecord>());
        remember(&mut values.views, keys, frame);
        self.count(more);
    }

    /// Append the book. `false` if that has to wait for the end of an update.
    pub(crate) fn book(
        &mut self,
        batch: &mut Vec<u8>,
        store: &Store,
        inst: InstrumentId,
        depth: u8,
        now: Instant,
    ) -> bool {
        let depth = match depth {
            0 => store.lvc.book_depth(),
            depth => usize::from(depth),
        };
        if let Some(Entry { book, .. }) = self.by_inst.get(&inst) {
            if book.incomplete_at == Some(now) {
                return false;
            }
            if let Some((_, frame)) = book.views.iter().find(|(view, _)| *view == depth) {
                batch.extend_from_slice(frame);
                return true;
            }
        }
        let Some(book) = store.lvc.read_book(inst) else {
            return true;
        };
        if !store.books.is_whole(inst, book.seq) {
            self.by_inst.entry(inst).or_default().book.incomplete_at = Some(now);
            return false;
        }
        let levels = |side: &[PriceLevel]| -> Vec<_> {
            let side = side.iter().take(depth);
            side.map(|l| (l.price, l.qty, l.num_orders)).collect()
        };
        let (bids, asks) = (levels(book.bid_slice()), levels(book.ask_slice()));
        let mut frame = Vec::new();
        encode_book_snap(&mut frame, inst, book.seq, book.decimals, &bids, &asks);
        batch.extend_from_slice(&frame);
        let more = frame.len();
        let entry = self.by_inst.entry(inst).or_default();
        remember(&mut entry.book.views, depth, frame);
        self.count(more);
        true
    }
}

fn remember<K>(views: &mut Vec<(K, Vec<u8>)>, view: K, frame: Vec<u8>) {
    if views.len() >= MAX_VIEWS {
        views.clear();
    }
    views.push((view, frame));
}

fn values_frame(inst: InstrumentId, record: &KvRecord, keys: u128) -> Vec<u8> {
    let numbered = (0..).zip(&record.slots);
    let pairs: Vec<(KeyId, i64)> = numbered
        .filter(|(key, _)| keys & (1 << key) != 0)
        .map(|(key, &value)| (key, value))
        .collect();
    let stale = if record.source_status() == SourceStatus::Stale {
        flags::STALE
    } else {
        0
    };
    let closed = if record.is_closed() {
        flags::DELETED
    } else {
        0
    };
    let mut frame = Vec::new();
    encode_kv_batch(
        &mut frame,
        inst,
        record.seq,
        flags::SNAPSHOT | stale | closed,
        &pairs,
    );
    frame
}
