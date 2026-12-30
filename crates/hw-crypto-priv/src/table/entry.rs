//! What is known of one holding, and which row says more than that.

use hw_types::keys::{KEY_CASH_CURRENT, KEY_POS_CURRENT};
use hw_types::KeyId;
use tokio::time::Instant;

use super::{Corrections, Values};

/// So many loads in a row that were asked after a message must still say otherwise before they
/// count, although their time is older than that of the message.
const OVERRULING: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClosedBy {
    Message,
    Absence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Body {
    /// `None` if the values are not understood.
    Open(Option<Values>),
    Closed(ClosedBy),
}

/// What is known of a holding. A closed one stays, so that a late row cannot bring it back.
pub(super) struct Entry {
    mark: u64,
    /// When the exchange last told of it, also if nothing had changed.
    pub(super) told: Instant,
    /// When its mark or its size last changed. A load asked since then says something about
    /// it, however often it is repeated meanwhile.
    pub(super) changed: Instant,
    /// Whole loads in a row that lack it.
    pub(super) missed: u32,
    /// Loads in a row that are older than a message, and say otherwise.
    older: u32,
    /// Such loads count now, and no message with this mark, until a load or a message shows
    /// this mark or a newer one.
    is_overruled: bool,
    /// Nobody knows whether the values are still true.
    pub(super) is_doubtful: bool,
    pub(super) body: Body,
}

/// Where a row came from.
#[derive(Clone, Copy)]
pub(super) enum Origin {
    Message,
    Load { asked: Instant },
}

impl Entry {
    pub(super) fn new(mark: u64, told: Instant, body: Body) -> Self {
        Self {
            mark,
            told,
            changed: told,
            missed: 0,
            older: 0,
            is_overruled: false,
            is_doubtful: false,
            body,
        }
    }

    pub(super) fn doubt(&mut self) {
        self.is_doubtful = true;
    }

    /// Everything is loaded anew, so what loads have shown before counts no more.
    pub(super) fn forget_looks(&mut self) {
        self.is_doubtful = true;
        self.missed = 0;
        self.older = 0;
        self.is_overruled = false;
    }

    pub(super) fn is_older(&self, mark: Option<u64>) -> bool {
        mark.is_some_and(|mark| mark < self.mark)
    }

    /// Whether loads that lack it have closed it, and `mark` is that of the change before.
    pub(super) fn was_ended_at(&self, mark: Option<u64>) -> bool {
        self.body == Body::Closed(ClosedBy::Absence) && mark == Some(self.mark)
    }

    /// Take a row that was `told` at that time. `None` if it changes nothing.
    pub(super) fn take(
        &mut self,
        mark: Option<u64>,
        told: Instant,
        body: Body,
        origin: Origin,
    ) -> Option<Corrections> {
        let mark = mark.unwrap_or(self.mark);
        match origin {
            // It is there, whatever its time is.
            Origin::Load { .. } => self.missed = 0,
            Origin::Message if mark < self.mark || (self.is_overruled && mark == self.mark) => {
                return None;
            }
            // A repeat says nothing about whether loads that lack it are wrong.
            Origin::Message if mark > self.mark || self.is_other(&body) => {
                self.changed = self.changed.max(told);
                self.missed = 0;
                self.older = 0;
            }
            Origin::Message => {}
        }
        if mark < self.mark {
            return match origin {
                Origin::Load { asked } => self.take_older(asked, body),
                Origin::Message => None,
            };
        }
        if let Origin::Load { .. } = origin {
            self.older = 0;
        }
        // Of the messages with the mark of the overruled one, only loads get this far.
        self.is_overruled = false;
        self.is_doubtful = false;
        let is_unclear = body == Body::Open(None);
        if !is_unclear && !self.can_take(mark, origin) {
            // It says the same, so what is known is still true.
            return Some(Corrections::default());
        }
        let corrections = self.corrections(mark, &body, origin);
        if mark > self.mark || self.is_other(&body) {
            self.changed = self.changed.max(told);
        }
        self.mark = mark;
        self.told = self.told.max(told);
        self.body = body;
        Some(corrections)
    }

    /// A load with an older time than a message. After enough of them in a row the message was
    /// wrong, or its time was. The mark stays, so that a newer message wins again.
    fn take_older(&mut self, asked: Instant, body: Body) -> Option<Corrections> {
        // Of an unclear row nobody knows what it says, and a row without values only says that
        // the holding is listed. An older question says nothing about the message.
        let is_empty = match &body {
            Body::Open(values) => values.as_ref().is_none_or(Vec::is_empty),
            Body::Closed(_) => false,
        };
        if is_empty || asked <= self.changed {
            return None;
        }
        let was_overruled = self.is_overruled;
        if !was_overruled {
            let says_otherwise = self.is_doubtful || self.differs(&body);
            self.older = if says_otherwise {
                self.older.saturating_add(1)
            } else {
                0
            };
            if self.older < OVERRULING {
                return None;
            }
        }
        let mut corrections = self.corrections(self.mark, &body, Origin::Load { asked });
        corrections.same_change = 0;
        corrections.overruled = usize::from(!was_overruled);
        self.older = 0;
        self.is_overruled = true;
        self.is_doubtful = false;
        self.told = asked;
        self.changed = asked;
        // A later load that shows the holding after all takes this back.
        self.body = match body {
            Body::Closed(_) => Body::Closed(ClosedBy::Absence),
            open @ Body::Open(_) => open,
        };
        Some(corrections)
    }

    /// Whether another size, or open instead of closed. Prices do not count.
    fn is_other(&self, body: &Body) -> bool {
        match (&self.body, body) {
            (Body::Closed(_), Body::Closed(_)) | (Body::Open(None), Body::Open(None)) => false,
            (Body::Open(Some(old)), Body::Open(Some(new))) => size_in(old) != size_in(new),
            (Body::Closed(_), Body::Open(_))
            | (Body::Open(_), Body::Closed(_))
            | (Body::Open(None), Body::Open(Some(_)))
            | (Body::Open(Some(_)), Body::Open(None)) => true,
        }
    }

    /// The same, and for totals, which have no size, whether any value differs.
    fn differs(&self, body: &Body) -> bool {
        if let (Body::Open(Some(old)), Body::Open(Some(new))) = (&self.body, body) {
            if size_in(old).is_none() {
                return old != new;
            }
        }
        self.is_other(body)
    }

    /// Whether a row with this mark says more than what is known.
    fn can_take(&self, mark: u64, origin: Origin) -> bool {
        if mark != self.mark {
            return mark > self.mark;
        }
        match (&self.body, origin) {
            (Body::Open(None), _) | (Body::Closed(ClosedBy::Absence), Origin::Load { .. }) => true,
            (Body::Closed(_), Origin::Message) | (Body::Closed(ClosedBy::Message), _) => false,
            (Body::Open(Some(_)), Origin::Message) => true,
            // Prices and profits change without a mark. An answer to an older question can
            // have older ones.
            (Body::Open(Some(_)), Origin::Load { asked }) => asked >= self.told,
        }
    }

    pub(super) fn is_open(&self) -> bool {
        matches!(self.body, Body::Open(_))
    }

    fn size(&self) -> Option<i64> {
        let Body::Open(Some(values)) = &self.body else {
            return None;
        };
        size_in(values)
    }

    /// What a load says that no message has told.
    fn corrections(&self, mark: u64, body: &Body, origin: Origin) -> Corrections {
        let Origin::Load { .. } = origin else {
            return Corrections::default();
        };
        // With a newer mark it was opened again.
        let was_absent = mark == self.mark && self.body == Body::Closed(ClosedBy::Absence);
        let new_size = match body {
            Body::Open(Some(values)) => size_in(values),
            Body::Open(None) | Body::Closed(_) => None,
        };
        let sizes = self.size().zip(new_size);
        let is_resized = sizes.is_some_and(|(old, new)| old != new);
        Corrections {
            sizes: usize::from(is_resized),
            reopened: usize::from(was_absent && matches!(body, Body::Open(_))),
            same_change: usize::from(is_resized && mark == self.mark),
            ..Corrections::default()
        }
    }
}

fn size_in(values: &Values) -> Option<i64> {
    let is_size = |key: KeyId| key == KEY_POS_CURRENT || key == KEY_CASH_CURRENT;
    values.iter().find(|(key, _)| is_size(*key))?.1
}
