//! The last values and books of one run of the hub, and a ring with every change.
//!
//! Instruments keep the numbers the hub gave them. They mean nothing after a restart of the
//! hub, so each run has a store of its own.

use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_gateway::rbac::glob_match;
use hw_lvc::Lvc;
use hw_proto::ServerMsg;
use hw_ring::BroadcastRing;
use hw_types::keys::{KEY_SEQ, KEY_SRC_STATUS, KEY_UPDATETIME};
use hw_types::{
    book_action, flags, is_private_path, BookLevelOp, BusSlot, InstrumentClass, InstrumentId,
    KeyId, RecordKind, SourceId, SourceStatus, MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT,
};
use thiserror::Error;

use crate::books::Books;

/// The wire does not name the source of a value.
const SOURCE: SourceId = SourceId::System;

const BID: u8 = 0;
const OFFER: u8 = 1;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) instruments: usize,
    pub(crate) max_books: usize,
    pub(crate) book_depth: usize,
    /// A power of two.
    pub(crate) ring: usize,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub(crate) enum StoreError {
    /// Going on would show the values of one instrument under the name of another.
    #[error("the hub gave the number {0} to a second instrument")]
    NumberReused(InstrumentId),
}

/// What became of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    Stored,
    /// It has nothing to store.
    Nothing,
    /// The hub could not send everything to this gateway.
    Loss,
    /// It belongs to an instrument that is private or that the hub has not named.
    Unnamed,
    /// The path is private, so nothing of this instrument is kept.
    Private,
    /// The number of the instrument is beyond the capacity.
    NoRoom,
}

/// Paths by instrument number.
// INVARIANT: private paths never get in here, and values without a path are not stored.
#[derive(Default)]
struct Names {
    /// Never longer than the capacity of the store.
    by_id: Vec<Option<Arc<str>>>,
    by_path: HashMap<Arc<str>, InstrumentId, RandomState>,
    count: usize,
}

// INVARIANT: only the feed thread changes it, which `Lvc` and `BroadcastRing` rely on.
pub(crate) struct Store {
    pub(crate) lvc: Arc<Lvc>,
    pub(crate) ring: Arc<BroadcastRing>,
    pub(crate) books: Books,
    names: RwLock<Names>,
}

/// Contributed values can be subject to the same access rules as `PRIV.`.
pub(crate) fn is_protected(path: &str) -> bool {
    let contributed = path.as_bytes().get(..8);
    is_private_path(path) || contributed.is_some_and(|p| p.eq_ignore_ascii_case(b"PRIVATE."))
}

fn index(inst: InstrumentId) -> usize {
    usize::try_from(inst).unwrap_or(usize::MAX)
}

impl Store {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            lvc: Lvc::with_book_config(limits.instruments, limits.book_depth, limits.max_books),
            ring: BroadcastRing::new(limits.ring),
            books: Books::new(limits.instruments),
            names: RwLock::default(),
        }
    }

    /// A panic elsewhere leaves the table usable: each entry is set in one step.
    fn names(&self) -> RwLockReadGuard<'_, Names> {
        self.names.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn path(&self, inst: InstrumentId) -> Option<Arc<str>> {
        self.names().by_id.get(index(inst))?.clone()
    }

    /// The instruments that `pattern`, in upper case, matches.
    pub(crate) fn resolve(&self, pattern: &str) -> Vec<(InstrumentId, Arc<str>)> {
        let names = self.names();
        if !pattern.contains('*') {
            let found = names.by_path.get_key_value(pattern);
            return found
                .map(|(path, &inst)| (inst, Arc::clone(path)))
                .into_iter()
                .collect();
        }
        let named = (0..).zip(&names.by_id);
        named
            .filter_map(|(inst, path)| Some((inst, path.as_ref()?)))
            .filter(|(_, path)| glob_match(pattern, path))
            .map(|(inst, path)| (inst, Arc::clone(path)))
            .collect()
    }

    pub(crate) fn instrument_count(&self) -> usize {
        self.names().count
    }

    /// Store a message of the hub. `frame_flags` are those of its header, and `now` is the time.
    pub(crate) fn apply(
        &self,
        frame_flags: u8,
        msg: &ServerMsg,
        now: u64,
    ) -> Result<Applied, StoreError> {
        let inst = match msg {
            ServerMsg::PathInfo { inst, path } => return self.name(*inst, path, now),
            ServerMsg::Status {
                source,
                inst,
                status,
            } => return Ok(self.status(*source, *inst, *status, now)),
            ServerMsg::KvBatch { inst, .. }
            | ServerMsg::BookSnap { inst, .. }
            | ServerMsg::BookDelta { inst, .. }
            | ServerMsg::Trade { inst, .. } => *inst,
            ServerMsg::LoginAck { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::Heartbeat { .. } => return Ok(Applied::Nothing),
        };
        if self.path(inst).is_none() {
            return Ok(Applied::Unnamed);
        }
        self.apply_data(inst, frame_flags, msg, now);
        Ok(Applied::Stored)
    }

    fn apply_data(&self, inst: InstrumentId, frame_flags: u8, msg: &ServerMsg, now: u64) {
        match msg {
            ServerMsg::KvBatch { pairs, .. } => self.values(inst, frame_flags, pairs, now),
            ServerMsg::BookSnap {
                seq,
                decimals,
                bids,
                asks,
                ..
            } => self.book(inst, *seq, *decimals, bids, asks, now),
            ServerMsg::BookDelta { seq, .. } if self.books.is_old(inst, *seq) => {}
            ServerMsg::BookDelta {
                rpt_seq,
                decimals,
                ops,
                ..
            } => {
                let slot_flags = (frame_flags & !flags::STALE) | self.stale_flag(inst);
                self.book_parts(inst, slot_flags, *decimals, *rpt_seq, ops, now);
            }
            ServerMsg::Trade {
                ts_venue,
                trade_id,
                price,
                qty,
                aggressor_side,
                decimals,
                ..
            } => {
                let mut slot = BusSlot::trade(
                    SOURCE,
                    inst,
                    *ts_venue,
                    now,
                    *price,
                    *qty,
                    *trade_id,
                    *aggressor_side,
                    *decimals,
                );
                slot.hdr.flags |= self.stale_flag(inst);
                self.publish(slot);
            }
            ServerMsg::LoginAck { .. }
            | ServerMsg::SubAck { .. }
            | ServerMsg::PathInfo { .. }
            | ServerMsg::NameInfo { .. }
            | ServerMsg::Status { .. }
            | ServerMsg::Heartbeat { .. } => {}
        }
    }

    fn name(&self, inst: InstrumentId, path: &str, now: u64) -> Result<Applied, StoreError> {
        if is_protected(path) {
            return Ok(Applied::Private);
        }
        let at = index(inst);
        if at >= self.lvc.capacity() {
            return Ok(Applied::NoRoom);
        }
        if let Some(known) = self.path(inst) {
            return if *known == *path {
                Ok(Applied::Nothing)
            } else {
                Err(StoreError::NumberReused(inst))
            };
        }
        let class = InstrumentClass::Unknown;
        let Some(slot) = BusSlot::path_reg(SOURCE, inst, path, class, now) else {
            return Ok(Applied::Nothing);
        };
        self.insert_name(inst, at, path);
        self.ring.publish(slot);
        Ok(Applied::Stored)
    }

    fn insert_name(&self, inst: InstrumentId, at: usize, path: &str) {
        let mut names = self.names.write().unwrap_or_else(PoisonError::into_inner);
        if names.by_id.len() <= at {
            names.by_id.resize(at.saturating_add(1), None);
        }
        let path: Arc<str> = path.into();
        if let Some(entry) = names.by_id.get_mut(at) {
            *entry = Some(Arc::clone(&path));
            names.by_path.insert(path, inst);
            names.count = names.count.saturating_add(1);
        }
    }

    /// The hub says in a value, not here, when an instrument becomes stale or live again.
    fn status(&self, source: u16, inst: InstrumentId, status: SourceStatus, now: u64) -> Applied {
        // The hub resends values and books after a loss, but not trades. It names a loss of
        // trades twice: `SlowConsumer`, then `Gap`.
        if status == SourceStatus::SlowConsumer {
            return Applied::Nothing;
        }
        if inst != 0 && self.path(inst).is_none() {
            return Applied::Unnamed;
        }
        let scope = u8::from(inst != 0);
        let mut slot = BusSlot::status(SOURCE, inst, status, scope, 0, now);
        slot.hdr.source = source;
        self.ring.publish(slot);
        // Clients have to hear of it too, because it concerns their trades.
        if status == SourceStatus::Gap {
            return Applied::Loss;
        }
        Applied::Stored
    }

    fn values(&self, inst: InstrumentId, frame_flags: u8, pairs: &[(KeyId, i64)], now: u64) {
        let updated = pairs.iter().find(|(key, _)| *key == KEY_UPDATETIME);
        let updated = updated.and_then(|&(_, time)| u64::try_from(time).ok());
        let time = updated.unwrap_or(now);
        // The store sets these three from the header.
        let is_own = |key: KeyId| ![KEY_UPDATETIME, KEY_SEQ, KEY_SRC_STATUS].contains(&key);
        let own: Vec<_> = pairs.iter().copied().filter(|p| is_own(p.0)).collect();
        let class = InstrumentClass::Unknown;
        let slot =
            |part: &[_]| BusSlot::kv_update(SOURCE, inst, class, time, time, frame_flags, part);
        if own.is_empty() {
            // Only the status changed.
            self.publish(slot(&[]));
        }
        for part in own.chunks(MAX_KV_PAIRS_PER_SLOT) {
            self.publish(slot(part));
        }
    }

    /// Replace the whole book.
    fn book(
        &self,
        inst: InstrumentId,
        seq: u64,
        decimals: u8,
        bids: &[(i64, i64, u32)],
        asks: &[(i64, i64, u32)],
        now: u64,
    ) {
        self.books.replaced(inst, seq);
        let mut ops = vec![BookLevelOp {
            action: book_action::CLEAR_BOOK,
            ..BookLevelOp::default()
        }];
        for (side, levels) in [(BID, bids), (OFFER, asks)] {
            // Always enough numbers: a frame has at most 255 levels of a side.
            let numbered = (0..=u8::MAX).zip(levels);
            ops.extend(
                numbered.map(|(level, &(price, qty, num_orders))| BookLevelOp {
                    price,
                    qty,
                    num_orders,
                    side,
                    action: book_action::NEW,
                    level,
                    _pad: 0,
                }),
            );
        }
        let slot_flags = flags::SNAPSHOT | flags::LAST_IN_TXN | self.stale_flag(inst);
        self.book_parts(inst, slot_flags, decimals, 0, &ops, now);
    }

    /// Publish `ops` in as many records as they need. Only the last can end the update.
    fn book_parts(
        &self,
        inst: InstrumentId,
        slot_flags: u8,
        decimals: u8,
        rpt_seq: u32,
        ops: &[BookLevelOp],
        now: u64,
    ) {
        let mut parts = ops.chunks(MAX_BOOK_OPS_PER_SLOT).peekable();
        while let Some(part) = parts.next() {
            let part_flags = if parts.peek().is_some() {
                slot_flags & !flags::LAST_IN_TXN
            } else {
                slot_flags
            };
            self.publish(BusSlot::book_delta(
                SOURCE, inst, now, now, part_flags, decimals, rpt_seq, part,
            ));
        }
    }

    /// `STALE` if the instrument is stale. Trades and books do not end that on their own: when
    /// the hub takes them as a sign of life, it says so in a value.
    fn stale_flag(&self, inst: InstrumentId) -> u8 {
        let record = self.lvc.read(inst);
        let is_stale = record.is_some_and(|rec| rec.source_status() == SourceStatus::Stale);
        if is_stale {
            flags::STALE
        } else {
            0
        }
    }

    fn next_seq(&self) -> u64 {
        self.ring.latest_seq().wrapping_add(1)
    }

    /// In this order, so that who reads the record finds its values in the store.
    fn publish(&self, mut slot: BusSlot) {
        slot.hdr.seq = self.next_seq();
        let (inst, is_book) = (slot.hdr.inst, slot.kind() == RecordKind::BookDelta);
        if is_book {
            self.books.begin(inst);
        }
        self.lvc.apply(&slot);
        if is_book && slot.hdr.flags & flags::LAST_IN_TXN != 0 {
            self.books.end(inst, slot.hdr.seq);
        }
        self.ring.publish(slot);
    }

    /// Mark every instrument stale, because the hub is gone. Readers get one record.
    pub(crate) fn mark_stale(&self, now: u64) {
        self.books.cut();
        let (seq, stale) = (self.next_seq(), SourceStatus::Stale);
        let ids: Vec<_> = (0..)
            .zip(&self.names().by_id)
            .filter_map(|(inst, path)| path.as_ref().map(|_| inst))
            .collect();
        for inst in ids {
            self.lvc.set_instrument_status(inst, seq, now, stale);
        }
        self.ring
            .publish(BusSlot::status(SOURCE, 0, stale, 0, 0, now));
    }
}
