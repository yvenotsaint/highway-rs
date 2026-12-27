//! Which statistics are the newest. Changes come on one channel, and all current values on another
//! one, again and again. An image can be older than the changes that have already come.

use crate::published::{is_outdated, UpdateKind};
use crate::recovery::Origin;

/// The newest statistics of one instrument.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Freshness {
    /// `RptSeq` of the last change or image. 0 if there was none.
    rpt_seq: u32,
}

impl Freshness {
    /// Take statistics with this `RptSeq`, which is 0 if the exchange sent none. Returns `false`
    /// if they are older than those that came before.
    pub(crate) fn take(&mut self, kind: UpdateKind, rpt_seq: u32) -> bool {
        let is_old = kind == UpdateKind::Snapshot && rpt_seq < self.rpt_seq;
        if !is_old {
            self.rpt_seq = rpt_seq;
        }
        !is_old
    }
}

/// When the numbers of the statistics started again.
#[derive(Debug, Default)]
pub(crate) struct NumberingStart {
    sent_ns: Option<u64>,
}

impl NumberingStart {
    pub(crate) fn restarted(&mut self, sent_ns: u64) {
        self.sent_ns = self.sent_ns.max(Some(sent_ns));
    }

    /// Whether an image has the present numbers. For a while after a restart the images still
    /// have the old ones, and their numbers would beat those of all new changes.
    pub(crate) fn covers(&self, origin: Origin) -> bool {
        match (self.sent_ns, origin) {
            (Some(sent_ns), Origin::Replay(cycle_ns)) => is_outdated(sent_ns, cycle_ns),
            (
                None | Some(_),
                Origin::Replay(_) | Origin::Direct | Origin::Increments(_) | Origin::Snapshot,
            ) => true,
        }
    }
}
