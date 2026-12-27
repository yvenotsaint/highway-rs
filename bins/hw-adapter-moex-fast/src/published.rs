//! What `hw-core` knows about one instrument.

use std::collections::BTreeMap;

use hw_lvc::OrderBook;
use hw_types::keys::{KEY_DECIMALS, KEY_LAST, KEY_QTY, KEY_QTY_DECIMALS, KEY_TIME};
use hw_types::{book_action, flags, BookLevelOp, InstrumentClass, KeyId, MAX_SLOTS};

use crate::book::{BookUpdate, PriceLevel, Side, CLEAR};
use crate::fields::scaled;
use crate::hub::{Decimals, HubRing, Target, Trade};
use crate::stat::{Scale, Stat};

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

/// What a definition means for the scale of an instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scaling {
    Same,
    /// The book must be sent again.
    New,
    /// The definition is from before the last change, so nothing in it counts.
    Outdated,
}

/// A registered instrument with everything that was sent of it, to send only what changes and
/// to send all of it again when `hw-core` restarts.
pub(crate) struct Published {
    target: Target,
    path: String,
    /// Last value sent for each key.
    last: Box<[Option<i64>; MAX_SLOTS]>,
    /// The values in the scale of the prices or sizes, as the exchange sent them.
    unscaled: BTreeMap<KeyId, Stat>,
    /// When the definition was sent that the scale comes from.
    scale_ns: u64,
    /// When the values were sent that came with a status message, not with a definition.
    status_ns: BTreeMap<KeyId, u64>,
    book: Option<Box<OrderBook>>,
    trade: Option<Trade>,
}

impl Published {
    /// Register an instrument. `None` if its path is too long. Its data must then be ignored.
    pub(crate) fn register(
        ring: &mut HubRing,
        path: &str,
        class: InstrumentClass,
        decimals: Decimals,
        ts_venue: u64,
    ) -> Option<Self> {
        Some(Self {
            target: Target {
                local_id: ring.register(path, class)?,
                class,
                decimals,
            },
            path: path.to_string(),
            last: Box::new([None; MAX_SLOTS]),
            unscaled: BTreeMap::new(),
            scale_ns: ts_venue,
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

    /// Take the scale of a definition from `ts_venue`, and send every value again that depends on
    /// it. The caller must then send the whole book, which still has the old one.
    pub(crate) fn rescale(
        &mut self,
        ring: &mut HubRing,
        decimals: Decimals,
        ts_venue: u64,
    ) -> Scaling {
        if self.target.decimals == decimals {
            return Scaling::Same;
        }
        // The slower line can still bring a definition from before the change.
        if ts_venue <= self.scale_ns {
            return Scaling::Outdated;
        }
        let old = std::mem::replace(&mut self.target.decimals, decimals);
        self.scale_ns = ts_venue;
        eprintln!(
            "[hw-adapter-moex-fast] {} now has {} decimals in prices and {} in sizes, before {} \
             and {}",
            self.path, decimals.price, decimals.qty, old.price, old.qty
        );
        let mut stats = vec![Stat::whole(KEY_DECIMALS, decimals.price.into())];
        if old.qty != decimals.qty {
            stats.push(Stat::whole(KEY_QTY_DECIMALS, decimals.qty.into()));
        }
        stats.extend(self.unscaled.values());
        let mut pairs = Vec::with_capacity(stats.len().saturating_add(2));
        for stat in stats {
            pairs.extend(self.remember(stat).map(|(pair, _)| pair));
        }
        let trade = self.trade.and_then(|trade| trade.scaled(decimals));
        if let Some((price, qty)) = trade {
            pairs.extend([(KEY_LAST, price), (KEY_QTY, qty)]);
        }
        ring.push_all_values(self.target, ts_venue, &pairs);
        Scaling::New
    }

    /// The published levels of the book in the present scale, after they had `old`.
    pub(crate) fn rescaled_levels(&self, old: Decimals) -> Vec<BookLevelOp> {
        let new = self.target.decimals;
        let convert = |value, from: u8, to| {
            let exponent = i8::try_from(from).unwrap_or(i8::MAX).saturating_neg();
            scaled((value, exponent), to)
        };
        let (_, mut ops) = self.current_book().unwrap_or_default();
        ops.retain_mut(|op| {
            let price = convert(op.price, old.price, new.price);
            let qty = convert(op.qty, old.qty, new.qty);
            op.price = price.unwrap_or(0);
            op.qty = qty.unwrap_or(0);
            price.is_some() && qty.is_some()
        });
        ops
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
        stats: &[Stat],
    ) {
        let mut changed = Vec::with_capacity(stats.len());
        for &stat in stats {
            let pair = self.remember(stat);
            changed.extend(pair.filter(|(_, is_new)| *is_new).map(|(pair, _)| pair));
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
        mut stats: Vec<Stat>,
    ) {
        stats.retain(|stat| {
            let status_ns = self.status_ns.get(&stat.key);
            status_ns.is_none_or(|&sent_ns| is_outdated(sent_ns, cycle_ns))
        });
        self.send_changed_values(ring, ts_venue, UpdateKind::Snapshot, &stats);
    }

    /// Send the values of a status message from `ts_venue`.
    pub(crate) fn send_status(&mut self, ring: &mut HubRing, ts_venue: u64, stats: &[Stat]) {
        let times = stats.iter().map(|stat| (stat.key, ts_venue));
        self.status_ns.extend(times);
        self.send_changed_values(ring, ts_venue, UpdateKind::Change, stats);
    }

    /// Set the values of a session that is over to 0. Clients never learn that a value is gone.
    pub(crate) fn clear_values(&mut self, ring: &mut HubRing, ts_venue: u64, keys: &[KeyId]) {
        let mut cleared = Vec::with_capacity(keys.len());
        for &key in keys {
            let last = self.last.get_mut(usize::from(key));
            if let Some(value) = last.and_then(Option::as_mut).filter(|value| **value != 0) {
                *value = 0;
                cleared.push((key, 0));
                self.unscaled.remove(&key);
            }
        }
        ring.push_all_values(self.target, ts_venue, &cleared);
    }

    /// Send all of these values, also those that are the same as before.
    pub(crate) fn send_values(&mut self, ring: &mut HubRing, ts_venue: u64, stats: &[Stat]) {
        let pairs = stats.iter().filter_map(|&stat| self.remember(stat));
        let pairs: Vec<_> = pairs.map(|(pair, _)| pair).collect();
        ring.push_values(self.target, ts_venue, 0, &pairs);
    }

    /// Returns the scaled value and whether it is new. `None` if it does not fit in the scale.
    fn remember(&mut self, stat: Stat) -> Option<((KeyId, i64), bool)> {
        if matches!(stat.scale, Scale::Price | Scale::Size) {
            self.unscaled.insert(stat.key, stat);
        }
        let (key, value) = stat.scaled(self.target.decimals)?;
        let last = self.last.get_mut(usize::from(key))?;
        Some(((key, value), last.replace(value) != Some(value)))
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
    pub(crate) fn send_trade(&mut self, ring: &mut HubRing, trade: Trade) {
        if trade.scaled(self.target.decimals).is_some() {
            self.trade = Some(trade);
            ring.push_trade(self.target, &trade);
        }
    }

    /// All values that `hw-core` has, with those that it takes from the last trade.
    pub(crate) fn current_values(&self) -> Vec<(KeyId, i64)> {
        let mut pairs: Vec<(KeyId, i64)> = (0..)
            .zip(self.last.iter())
            .filter_map(|(key, value)| value.map(|v| (key, v)))
            .collect();
        let decimals = self.target.decimals;
        let last_trade = self.trade.and_then(|t| Some((t, t.scaled(decimals)?)));
        if let Some((trade, (price, qty))) = last_trade {
            // As in `hw-core`, where a trade also sets the decimals that its price is in.
            pairs.retain(|&(key, _)| key != KEY_DECIMALS);
            pairs.extend([
                (KEY_DECIMALS, i64::from(self.target.decimals.price)),
                (KEY_LAST, price),
                (KEY_QTY, qty),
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
