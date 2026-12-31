//! The trades that wait for one client, apart from its other output.
//!
//! None may be left out while the client can take them all, so there can be many. Values and
//! books must not wait behind them.

use ahash::RandomState;
use hashbrown::HashMap;
use hw_proto::{encode_status, peek_frame};
use hw_types::{InstrumentId, SourceId, SourceStatus};

/// While more than this waits, trades are lost.
pub(crate) const HARD_LIMIT: usize = 1024 * 1024;

/// After a loss there must be this much room again. Otherwise single trades would come between
/// losses, each with its notice.
const ROOM_AFTER_LOSS: usize = HARD_LIMIT / 4;

#[derive(Default)]
pub(crate) struct Trades {
    /// Whole frames of `hw-proto`, in order.
    waiting: Vec<u8>,
    /// How much of `waiting` was taken.
    head: usize,
    /// Instruments with trades that found no room, and their source. The client is told when
    /// there is some.
    lost: HashMap<InstrumentId, u16, RandomState>,
    /// Trades of any instrument may be missing, and there was no room to say so.
    untold_gap: bool,
    /// Whether trades found no room and there is still too little of it.
    is_losing: bool,
}

impl Trades {
    pub(crate) fn len(&self) -> usize {
        self.waiting.len().saturating_sub(self.head)
    }

    /// Queue a trade behind the notices about earlier losses. `others` is what waits apart from
    /// the trades. Returns whether there was room.
    pub(crate) fn push(
        &mut self,
        inst: InstrumentId,
        source: u16,
        frame: &[u8],
        others: usize,
    ) -> bool {
        self.look_for_room(others);
        if self.is_losing {
            self.lost.insert(inst, source);
            return false;
        }
        self.tell_gap();
        if let Some(lost_from) = self.lost.remove(&inst) {
            encode_loss(&mut self.waiting, lost_from, inst);
        }
        self.waiting.extend_from_slice(frame);
        true
    }

    /// Queue the notice that trades of `inst` may be missing, or of any instrument if it is 0.
    pub(crate) fn gap(&mut self, source: u16, inst: InstrumentId, others: usize) {
        self.look_for_room(others);
        if self.is_losing {
            self.untold_gap = true;
        } else {
            encode_status(&mut self.waiting, source, inst, SourceStatus::Gap);
        }
    }

    /// Queue the notices that found no room before, if there is some now.
    pub(crate) fn tell_losses(&mut self, others: usize) {
        self.look_for_room(others);
        if self.is_losing {
            return;
        }
        self.tell_gap();
        for (inst, lost_from) in self.lost.drain() {
            encode_loss(&mut self.waiting, lost_from, inst);
        }
    }

    /// Move the oldest frames to `out`, about `room` bytes of them.
    pub(crate) fn take(&mut self, room: usize, out: &mut Vec<u8>) {
        let waiting = self.waiting.get(self.head..).unwrap_or_default();
        let mut count = 0_usize;
        if waiting.len() <= room {
            count = waiting.len();
        } else {
            while count < room {
                let rest = waiting.get(count..).unwrap_or_default();
                // Only whole frames are in here, so this never fails.
                let Ok((used, ..)) = peek_frame(rest) else {
                    count = waiting.len();
                    break;
                };
                count = count.saturating_add(used);
            }
        }
        out.extend_from_slice(waiting.get(..count).unwrap_or_default());
        self.head = self.head.saturating_add(count);
        if self.head >= self.waiting.len() / 2 {
            self.waiting.drain(..self.head);
            self.head = 0;
        }
    }

    /// Forget the losses of instruments that are not wanted any more.
    pub(crate) fn forget_losses(&mut self, is_wanted: impl Fn(InstrumentId) -> bool) {
        self.lost.retain(|&inst, _| is_wanted(inst));
    }

    /// Drop all that waits.
    pub(crate) fn clear(&mut self) {
        self.waiting.clear();
        self.head = 0;
    }

    /// Give back memory that a burst needed.
    pub(crate) fn shrink(&mut self, keep: usize) {
        self.waiting.shrink_to(keep);
    }

    fn look_for_room(&mut self, others: usize) {
        let limit = if self.is_losing {
            HARD_LIMIT.saturating_sub(ROOM_AFTER_LOSS)
        } else {
            HARD_LIMIT
        };
        self.is_losing = self.len().saturating_add(others) >= limit;
    }

    fn tell_gap(&mut self) {
        if std::mem::take(&mut self.untold_gap) {
            let source = SourceId::System.as_u16();
            encode_status(&mut self.waiting, source, 0, SourceStatus::Gap);
        }
    }
}

fn encode_loss(batch: &mut Vec<u8>, source: u16, inst: InstrumentId) {
    for status in [SourceStatus::SlowConsumer, SourceStatus::Gap] {
        encode_status(batch, source, inst, status);
    }
}
