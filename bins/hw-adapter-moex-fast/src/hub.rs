//! The ring to `hw-core`, and how everything is sent again after a restart of `hw-core`.
//!
//! A restarted `hw-core` reads a new ring file and does not know this adapter's ids. The
//! exchange does not help quickly: a snapshot of all books takes long, and not every channel
//! has one. The mappers therefore keep what they have sent and send it again from memory.

use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::HashSet;
use hw_ring::ShmSpscProducer;
use hw_types::{
    flags, BookLevelOp, BusSlot, InstrumentClass, KeyId, SourceId, SourceStatus,
    MAX_BOOK_OPS_PER_SLOT, MAX_KV_PAIRS_PER_SLOT,
};

use crate::book::BookUpdate;
use crate::clock::now_ns;
use crate::fields::{scaled, Decimal};
use crate::published::Published;

/// How long to wait for `hw-core` to make room in a full ring before giving up. A running
/// `hw-core` needs far less. Longer would let the multicast sockets overflow.
const FULL_RING_TIMEOUT: Duration = Duration::from_millis(250);
const FULL_RING_PAUSE: Duration = Duration::from_micros(200);

/// The ring stayed full: `hw-core` is not reading it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RingFull;

/// Decimal places of the prices and of the sizes of an instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Decimals {
    pub(crate) price: u8,
    pub(crate) qty: u8,
}

impl Decimals {
    /// Sizes are whole numbers.
    pub(crate) fn of_price(price: u8) -> Self {
        Self { price, qty: 0 }
    }
}

/// The instrument that a record is about.
#[derive(Clone, Copy)]
pub(crate) struct Target {
    pub(crate) local_id: u32,
    pub(crate) class: InstrumentClass,
    pub(crate) decimals: Decimals,
}

/// One trade as the exchange sent it, before its price and size are scaled.
#[derive(Clone, Copy)]
pub(crate) struct Trade {
    pub(crate) px: Decimal,
    pub(crate) qty: Decimal,
    /// 0 if the exchange sent none.
    pub(crate) id: u64,
    /// 1 = buyer, 2 = seller, 0 = not known.
    pub(crate) aggressor: u8,
    pub(crate) ts_venue: u64,
}

impl Trade {
    /// Price and size. `None` if the price does not fit in the scale.
    pub(crate) fn scaled(&self, decimals: Decimals) -> Option<(i64, i64)> {
        let qty = scaled(self.qty, decimals.qty).unwrap_or(0);
        Some((scaled(self.px, decimals.price)?, qty))
    }
}

/// `Trade::aggressor` from `OrderSide`.
pub(crate) fn aggressor(order_side: Option<&str>) -> u8 {
    match order_side {
        Some("1" | "B") => 1,
        Some("2" | "S") => 2,
        Some(_) | None => 0,
    }
}

/// The ring, and whether `hw-core` can follow what is written to it.
///
/// `hw-core` takes an id that it does not know as the number of some other instrument. So once
/// a record is lost, which may have been a registration, nothing more is written until
/// everything has been sent again.
pub(crate) struct HubRing {
    ring: ShmSpscProducer,
    /// All records on a ring have the same source, because `hw-core` marks data as stale by it.
    source: SourceId,
    epoch: u64,
    in_sync: bool,
    /// The clients were told that some data is not complete.
    resyncing: bool,
    /// Either of these is a reason why all records say that their instrument is stale.
    silent: bool,
    disconnected: bool,
    next_local_id: u32,
    /// Instruments that cannot be registered. Kept to report each one only once.
    refused: HashSet<String, RandomState>,
}

impl HubRing {
    pub(crate) fn new(ring: ShmSpscProducer, source: SourceId) -> Self {
        Self {
            epoch: ring.register_adapter(now_ns()),
            ring,
            source,
            in_sync: true,
            resyncing: false,
            silent: false,
            disconnected: false,
            next_local_id: 1,
            refused: HashSet::default(),
        }
    }

    pub(crate) fn source(&self) -> SourceId {
        self.source
    }

    /// Switch to the ring of a restarted `hw-core`, which knows nothing yet.
    pub(crate) fn attach(&mut self, ring: ShmSpscProducer) {
        self.epoch = ring.register_adapter(now_ns());
        self.ring = ring;
        self.in_sync = false;
    }

    pub(crate) fn heartbeat(&self) {
        self.ring.heartbeat(now_ns());
    }

    pub(crate) fn ring_replaced(&self) -> bool {
        self.ring.ring_replaced()
    }

    /// `false` if everything has to be sent again.
    pub(crate) fn in_sync(&self) -> bool {
        self.in_sync
    }

    /// Write a live record. The caller must remember what it says, in case it is lost.
    fn push(&mut self, slot: BusSlot) {
        let slot = self.stamp(slot);
        self.in_sync = self.in_sync && self.ring.push(slot);
    }

    fn stamp(&self, mut slot: BusSlot) -> BusSlot {
        if self.is_stale() {
            slot.hdr.flags |= flags::STALE;
        }
        slot
    }

    fn is_stale(&self) -> bool {
        self.silent || self.disconnected
    }

    /// Whether a channel is silent.
    pub(crate) fn set_silent(&mut self, silent: bool) {
        let was_stale = self.is_stale();
        self.silent = silent;
        self.announce_stale(was_stale);
    }

    /// Whether the exchange says that its feed has no connection to the trading system.
    pub(crate) fn set_disconnected(&mut self, disconnected: bool) {
        let was_stale = self.is_stale();
        self.disconnected = disconnected;
        self.announce_stale(was_stale);
    }

    /// Mark all instruments as stale, or end that. What was lost meanwhile shows as a gap in the
    /// packet numbers, which has marks of its own.
    fn announce_stale(&mut self, was_stale: bool) {
        let stale = self.is_stale();
        if stale == was_stale {
            return;
        }
        let status = if stale {
            SourceStatus::Stale
        } else {
            SourceStatus::Online
        };
        self.push(self.status(status));
        for local_id in 1..self.next_local_id {
            let (source, epoch) = (self.source, self.epoch);
            self.push(BusSlot::status(
                source,
                local_id,
                status,
                1,
                epoch,
                now_ns(),
            ));
        }
    }

    pub(crate) fn push_status(&mut self, status: SourceStatus) {
        match status {
            SourceStatus::ResyncBegin => self.resyncing = true,
            SourceStatus::ResyncEnd => self.resyncing = false,
            SourceStatus::Online
            | SourceStatus::Stale
            | SourceStatus::Gap
            | SourceStatus::SlowConsumer => {}
        }
        self.push(self.status(status));
    }

    /// Tell the clients when all books are correct, and when they are no longer.
    pub(crate) fn announce(&mut self, needs_snapshot: bool) {
        if needs_snapshot != self.resyncing {
            self.push_status(if needs_snapshot {
                SourceStatus::ResyncBegin
            } else {
                SourceStatus::ResyncEnd
            });
        }
    }

    fn status(&self, status: SourceStatus) -> BusSlot {
        BusSlot::status(self.source, 0, status, 0, self.epoch, now_ns())
    }

    /// Register an instrument and return its id. `None` if its path is too long, and then none
    /// of its records may be sent.
    pub(crate) fn register(&mut self, path: &str, class: InstrumentClass) -> Option<u32> {
        let local_id = self.next_local_id;
        let Some(reg) = BusSlot::path_reg(self.source, local_id, path, class, now_ns()) else {
            if self.refused.insert(path.to_string()) {
                eprintln!("[hw-adapter-moex-fast] ignoring {path}: the path is too long");
            }
            return None;
        };
        self.push(reg);
        self.next_local_id = local_id.saturating_add(1);
        Some(local_id)
    }

    /// Whether [`register`](Self::register) has refused this path.
    pub(crate) fn refused(&self, path: &str) -> bool {
        self.refused.contains(path)
    }

    pub(crate) fn push_trade(&mut self, target: Target, trade: &Trade) {
        let Some((price, qty)) = trade.scaled(target.decimals) else {
            return;
        };
        self.push(BusSlot::trade_scaled(
            self.source,
            target.local_id,
            trade.ts_venue,
            now_ns(),
            price,
            qty,
            trade.id,
            trade.aggressor,
            target.decimals.price,
            target.decimals.qty,
        ));
    }

    /// `base` are flags for all records of the update.
    pub(crate) fn push_values(
        &mut self,
        target: Target,
        ts_venue: u64,
        base: u8,
        pairs: &[(KeyId, i64)],
    ) {
        for (chunk, flags) in chunks(pairs, MAX_KV_PAIRS_PER_SLOT, base) {
            self.push(BusSlot::kv_update(
                self.source,
                target.local_id,
                target.class,
                ts_venue,
                now_ns(),
                flags,
                chunk,
            ));
        }
    }

    /// Send values of many instruments at once, waiting for room.
    pub(crate) fn push_all_values(&mut self, target: Target, ts: u64, pairs: &[(KeyId, i64)]) {
        self.in_sync = self.in_sync && self.send_values(target, ts, 0, pairs).is_ok();
    }

    fn send_values(
        &mut self,
        target: Target,
        ts: u64,
        base: u8,
        pairs: &[(KeyId, i64)],
    ) -> Result<(), RingFull> {
        let (source, id, class) = (self.source, target.local_id, target.class);
        for (chunk, f) in chunks(pairs, MAX_KV_PAIRS_PER_SLOT, base) {
            self.push_waiting(BusSlot::kv_update(
                source,
                id,
                class,
                ts,
                now_ns(),
                f,
                chunk,
            ))?;
        }
        Ok(())
    }

    /// `base` are flags for all records of the update.
    pub(crate) fn push_book_changes(&mut self, target: Target, base: u8, update: &BookUpdate<'_>) {
        for (chunk, flags) in chunks(update.ops, MAX_BOOK_OPS_PER_SLOT, base) {
            self.push(self.book_record(target, flags, update, chunk));
        }
    }

    /// Send a complete book, waiting for room, because the books of all instruments can come at
    /// once. The update starts with [`CLEAR`](crate::book::CLEAR).
    pub(crate) fn push_book(&mut self, target: Target, update: &BookUpdate<'_>) {
        self.in_sync = self.in_sync && self.send_book(target, update).is_ok();
    }

    fn send_book(&mut self, target: Target, update: &BookUpdate<'_>) -> Result<(), RingFull> {
        for (chunk, flags) in chunks(update.ops, MAX_BOOK_OPS_PER_SLOT, flags::SNAPSHOT) {
            self.push_waiting(self.book_record(target, flags, update, chunk))?;
        }
        Ok(())
    }

    fn book_record(
        &self,
        target: Target,
        flags: u8,
        update: &BookUpdate<'_>,
        ops: &[BookLevelOp],
    ) -> BusSlot {
        BusSlot::book_delta_scaled(
            self.source,
            target.local_id,
            update.ts_venue,
            now_ns(),
            flags,
            target.decimals.price,
            target.decimals.qty,
            update.rpt_seq,
            ops,
        )
    }

    /// Send all instruments as one snapshot. Trades are not sent again as trades, because
    /// clients would count them twice; the last one is sent as plain values. A resync that a
    /// gap in the feed had started stays open.
    pub(crate) fn resend_all<'a>(
        &mut self,
        instruments: impl Iterator<Item = &'a Published>,
    ) -> Result<(), RingFull> {
        self.in_sync = false;
        // Without waiting: a ring that is full from the start has no reader, which can last.
        if !self.ring.push(self.status(SourceStatus::ResyncBegin)) {
            return Err(RingFull);
        }
        let mut instruments: Vec<_> = instruments.collect();
        instruments.sort_unstable_by_key(|i| i.target().local_id);
        for instrument in instruments {
            self.resend(instrument)?;
        }
        if !self.resyncing {
            self.push_waiting(self.status(SourceStatus::ResyncEnd))?;
        }
        self.in_sync = true;
        Ok(())
    }

    fn resend(&mut self, instrument: &Published) -> Result<(), RingFull> {
        let (source, target, ts) = (self.source, instrument.target(), now_ns());
        let path = instrument.path();
        // Never `None`: the mappers keep only instruments that could be registered.
        let Some(reg) = BusSlot::path_reg(source, target.local_id, path, target.class, ts) else {
            return Ok(());
        };
        self.push_waiting(reg)?;
        self.send_values(target, ts, flags::SNAPSHOT, &instrument.current_values())?;
        let Some((rpt_seq, ops)) = instrument.current_book() else {
            return Ok(());
        };
        let update = BookUpdate {
            ts_venue: ts,
            rpt_seq,
            ops: &ops,
        };
        self.send_book(target, &update)
    }

    /// Push `slot`, waiting for room. All instruments together can be more than the ring holds.
    fn push_waiting(&mut self, slot: BusSlot) -> Result<(), RingFull> {
        let slot = self.stamp(slot);
        if self.ring.push(slot) {
            return Ok(());
        }
        let started = Instant::now();
        while started.elapsed() < FULL_RING_TIMEOUT {
            self.ring.heartbeat(now_ns());
            std::thread::sleep(FULL_RING_PAUSE);
            if self.ring.push(slot) {
                return Ok(());
            }
        }
        Err(RingFull)
    }
}

/// The parts of an update that fit in one record each, with the flags of the record.
fn chunks<T>(items: &[T], size: usize, base: u8) -> impl Iterator<Item = (&[T], u8)> {
    let mut rest = items.chunks(size).peekable();
    std::iter::from_fn(move || {
        let chunk = rest.next()?;
        let is_last = rest.peek().is_none();
        let last = if is_last { flags::LAST_IN_TXN } else { 0 };
        Some((chunk, base | last))
    })
}
