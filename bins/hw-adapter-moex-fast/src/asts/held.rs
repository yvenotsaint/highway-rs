//! What arrives for an instrument before its definition.

use std::collections::{BTreeMap, VecDeque};

use ahash::RandomState;
use hashbrown::HashMap;
use hw_types::KeyId;

use super::event::{Event, OrderEvent};
use super::order_log::{Incomplete, Order};
use crate::freshness::Freshness;
use crate::hub::Trade;
use crate::published::UpdateKind;
use crate::stat::Stat;

/// Trades held for one instrument. The oldest are given up first.
const MAX_HELD_TRADES: usize = 10_000;

/// An order in an image, with its id.
pub(super) type ImageOrder = (String, Order);

/// What arrived for an instrument before its definition. Only the current state is kept, so this
/// is no larger than the instrument itself, apart from the trades.
///
/// Aggregated levels are not held: their feed is gone.
#[derive(Default)]
pub(super) struct Held {
    pub(super) orders: HashMap<String, Order, RandomState>,
    pub(super) rpt_seq: u32,
    pub(super) trades: VecDeque<Trade>,
    pub(super) stats: BTreeMap<KeyId, Stat>,
    pub(super) freshness: Freshness,
    /// The last trading status, and when it was sent.
    pub(super) status: Option<(i64, u64)>,
    /// The log has a line about the definition without a price precision.
    pub(super) reported: bool,
}

impl Held {
    pub(super) fn hold(
        &mut self,
        event: Event,
        kind: UpdateKind,
        rpt_seq: u32,
    ) -> Result<(), Incomplete> {
        match event {
            Event::Order(order) => return self.hold_order(order, rpt_seq),
            Event::Trade(trade) => {
                if self.trades.len() >= MAX_HELD_TRADES {
                    self.trades.pop_front();
                }
                self.trades.push_back(trade);
            }
            Event::Stats(stats) => {
                if self.freshness.take(kind, rpt_seq) {
                    self.stats.extend(stats.into_iter().map(|s| (s.key, s)));
                }
            }
            Event::Level(_) => {}
        }
        Ok(())
    }

    pub(super) fn hold_order(&mut self, event: OrderEvent, rpt_seq: u32) -> Result<(), Incomplete> {
        self.rpt_seq = rpt_seq;
        let known = self.orders.get(&event.id).copied();
        match event.change.result(known)? {
            Some(order) => self.orders.insert(event.id, order),
            None => self.orders.remove(&event.id),
        };
        Ok(())
    }
}
