//! What `hw-core` knows about one instrument.

use std::collections::BTreeMap;

use hw_lvc::OrderBook;
use hw_types::keys::{KEY_DECIMALS, KEY_LAST, KEY_QTY, KEY_TIME};
use hw_types::{book_action, flags, BookLevelOp, InstrumentClass, KeyId, MAX_SLOTS};

use crate::book::{BookUpdate, PriceLevel, Side, CLEAR};
use crate::hub::{Decimals, HubRing, Target, TradeRecord};

/// A definition says what was true when its cycle started. A cycle that started this long after
/// a status message includes the message, whatever the delays of the two channels are.
const CYCLE_MARGIN_NS: u64 = 1_000_000_000;

/// Whether the definitions of the cycle that started at `cycle_ns` are newer than a status
/// message from `sent_ns`.
pub(crate) fn is_outdated(sent_ns: u64, cycle_ns: Option<u64>) -> bool {
    cycle_ns.is_some_and(|start| start > sent_ns.saturating_add(CYCLE_MARGIN_NS))
}

/// Whether an update is a part of a full state or a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpdateKind {
    Snapshot,
    Change,
}

impl UpdateKind {
    fn flags(self) -> u8 {
        match self {
            Self::Snapshot => flags::SNAPSHOT,
            Self::Change => 0,
        }
    }
}

/// A registered instrument with everything that was sent of it, to send only what changes and
/// to send all of it again when `hw-core` restarts.
pub(crate) struct Published {
    target: Target,
    path: String,
    /// Last value sent for each key.
    last: Box<[Option<i64>; MAX_SLOTS]>,
    /// When the values were sent that came with a status message, not with a definition.
    status_ns: BTreeMap<KeyId, u64>,
    book: Option<Box<OrderBook>>,
    trade: Option<TradeRecord>,
}

impl Published {
    /// Register an instrument. `None` if its path is too long. Its data must then be ignored.
    pub(crate) fn register(
        ring: &mut HubRing,
        path: &str,
        class: InstrumentClass,
        decimals: Decimals,
    ) -> Option<Self> {
        Some(Self {
            target: Target {
                local_id: ring.register(path, class)?,
                class,
                decimals,
            },
            path: path.to_string(),
            last: Box::new([None; MAX_SLOTS]),
            status_ns: BTreeMap::new(),
            book: None,
            trade: None,
        })
    }

    pub(crate) fn target(&self) -> Target {
        self.target
    }

    pub(crate) fn path(&self) -> &str {
        &self.path
    }

    /// The scale of its prices and sizes.
    pub(crate) fn decimals(&self) -> Decimals {
        self.target.decimals
    }

    /// Whether `hw-core` has a book of this instrument, which can be empty.
    pub(crate) fn has_book(&self) -> bool {
        self.book.is_some()
    }

    /// Send the values that have changed.
    pub(crate) fn send_changed_values(
        &mut self,
        ring: &mut HubRing,
        ts_venue: u64,
        kind: UpdateKind,
        pairs: &[(KeyId, i64)],
    ) {
        let mut changed = Vec::with_capacity(pairs.len());
        for &(key, value) in pairs {
            if self.remember(key, value) {
                changed.push((key, value));
            }
        }
        ring.push_values(self.target, ts_venue, kind.flags(), &changed);
    }

    /// Send the values of a definition from the cycle that started at `cycle_ns`. A status message
    /// is newer than the definitions of its own cycle. Later ones replace it, so the loss of a
    /// status message does not last.
    pub(crate) fn send_definition(
        &mut self,
        ring: &mut HubRing,
        ts_venue: u64,
        cycle_ns: Option<u64>,
        mut pairs: Vec<(KeyId, i64)>,
    ) {
        pairs.retain(|(key, _)| {
            let status_ns = self.status_ns.get(key);
            status_ns.is_none_or(|&sent_ns| is_outdated(sent_ns, cycle_ns))
        });
        self.send_changed_values(ring, ts_venue, UpdateKind::Snapshot, &pairs);
    }

    /// Send the values of a status message from `ts_venue`.
    pub(crate) fn send_status(
        &mut self,
        ring: &mut HubRing,
        ts_venue: u64,
        pairs: &[(KeyId, i64)],
    ) {
        let times = pairs.iter().map(|&(key, _)| (key, ts_venue));
        self.status_ns.extend(times);
        self.send_changed_values(ring, ts_venue, UpdateKind::Change, pairs);
    }

    /// Set the values of a session that is over to 0. Clients never learn that a value is gone.
    pub(crate) fn clear_values(&mut self, ring: &mut HubRing, ts_venue: u64, keys: &[KeyId]) {
        let mut cleared = Vec::with_capacity(keys.len());
        for &key in keys {
            let last = self.last.get_mut(usize::from(key));
            if let Some(value) = last.and_then(Option::as_mut).filter(|value| **value != 0) {
                *value = 0;
                cleared.push((key, 0));
            }
        }
        ring.push_all_values(self.target, ts_venue, &cleared);
    }

    /// Send all of these values, also those that are the same as before.
    pub(crate) fn send_values(
        &mut self,
        ring: &mut HubRing,
        ts_venue: u64,
        pairs: &[(KeyId, i64)],
    ) {
        for &(key, value) in pairs {
            self.remember(key, value);
        }
        ring.push_values(self.target, ts_venue, 0, pairs);
    }

    /// Returns whether the value is new.
    fn remember(&mut self, key: KeyId, value: i64) -> bool {
        self.last
            .get_mut(usize::from(key))
            .is_some_and(|last| last.replace(value) != Some(value))
    }

    /// Send a change of the book, unless there is nothing to change.
    ///
    /// `depth` is the number of levels per side that the feed carries. The exchange does not
    /// say when a level drops out below that, so a deeper book here would keep dead prices.
    pub(crate) fn send_book_changes(
        &mut self,
        ring: &mut HubRing,
        depth: usize,
        kind: UpdateKind,
        update: &BookUpdate<'_>,
    ) {
        if !update.ops.is_empty() {
            self.remember_book(depth, update);
            ring.push_book_changes(self.target, kind.flags(), update);
        }
    }

    /// Send the complete book, waiting for room in the ring. `update` starts with [`CLEAR`].
    /// An empty book that `hw-core` does not have is not sent.
    pub(crate) fn send_book(&mut self, ring: &mut HubRing, depth: usize, update: &BookUpdate<'_>) {
        if update.ops.len() > 1 || self.has_book() {
            self.remember_book(depth, update);
            ring.push_book(self.target, update);
        }
    }

    fn remember_book(&mut self, depth: usize, update: &BookUpdate<'_>) {
        self.book
            .get_or_insert_with(|| Box::new(OrderBook::with_max_depth(depth)))
            .apply_ops(0, 0, update.rpt_seq, self.target.decimals.price, update.ops);
    }

    /// Trades are never left out or merged.
    pub(crate) fn send_trade(&mut self, ring: &mut HubRing, trade: TradeRecord) {
        self.trade = Some(trade);
        ring.push_trade(self.target, &trade);
    }

    /// All values that `hw-core` has, with those that it takes from the last trade.
    pub(crate) fn current_values(&self) -> Vec<(KeyId, i64)> {
        let mut pairs: Vec<(KeyId, i64)> = (0..)
            .zip(self.last.iter())
            .filter_map(|(key, value)| value.map(|v| (key, v)))
            .collect();
        if let Some(trade) = &self.trade {
            // As in `hw-core`, where a trade also sets the decimals that its price is in.
            pairs.retain(|&(key, _)| key != KEY_DECIMALS);
            pairs.extend([
                (KEY_DECIMALS, i64::from(self.target.decimals.price)),
                (KEY_LAST, trade.price),
                (KEY_QTY, trade.qty),
                (KEY_TIME, trade.ts_venue.cast_signed()),
            ]);
        }
        pairs
    }

    /// The `RptSeq` of the book, and what makes it. It clears the book first, because `hw-core`
    /// may have some of it already if a resend is repeated.
    pub(crate) fn current_book(&self) -> Option<(u32, Vec<BookLevelOp>)> {
        let book = self.book.as_deref()?;
        let mut ops = vec![CLEAR];
        for (side, levels) in [
            (Side::Bid, book.bid_slice()),
            (Side::Offer, book.ask_slice()),
        ] {
            ops.extend(levels.iter().map(|level| {
                let level = PriceLevel {
                    price: level.price,
                    qty: level.qty,
                    num_orders: level.num_orders,
                };
                level.op(side, book_action::NEW)
            }));
        }
        Some((book.rpt_seq, ops))
    }
}
