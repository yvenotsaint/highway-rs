//! What `hw-core` knows about one instrument.

use hw_lvc::OrderBook;
use hw_types::keys::{KEY_DECIMALS, KEY_LAST, KEY_QTY, KEY_TIME};
use hw_types::{book_action, flags, BookLevelOp, InstrumentClass, KeyId, MAX_SLOTS};

use crate::book::{BookUpdate, PriceLevel, Side, CLEAR};
use crate::hub::{HubRing, Target, TradeRecord};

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
    book: Option<Box<OrderBook>>,
    trade: Option<TradeRecord>,
}

impl Published {
    /// Register an instrument. `None` if its path is too long. Its data must then be ignored.
    pub(crate) fn register(
        ring: &mut HubRing,
        path: &str,
        class: InstrumentClass,
        decimals: u8,
    ) -> Option<Self> {
        Some(Self {
            target: Target {
                local_id: ring.register(path, class)?,
                class,
                decimals,
            },
            path: path.to_string(),
            last: Box::new([None; MAX_SLOTS]),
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

    /// The scale of its prices.
    pub(crate) fn decimals(&self) -> u8 {
        self.target.decimals
    }

    pub(crate) fn has_value(&self, key: KeyId) -> bool {
        self.last.get(usize::from(key)).is_some_and(Option::is_some)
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

    /// Empty the book, for the levels of a snapshot that follow in further records.
    pub(crate) fn send_book_start(
        &mut self,
        ring: &mut HubRing,
        depth: usize,
        ts_venue: u64,
        rpt_seq: u32,
    ) {
        let update = BookUpdate {
            ts_venue,
            rpt_seq,
            ops: &[CLEAR],
        };
        self.remember_book(depth, &update);
        ring.push_book_start(self.target, &update);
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
            .apply_ops(0, 0, update.rpt_seq, self.target.decimals, update.ops);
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
                (KEY_DECIMALS, i64::from(self.target.decimals)),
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
