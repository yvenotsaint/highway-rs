//! An aggregated SPECTRA book as MOEX addresses it: by level, not by price.
//!
//! A new level moves the ones below it down, and a deleted one moves them up. A level that
//! moves beyond the depth of the channel is gone without a message.

use hw_types::book_action;

use crate::book::Side;
use crate::fields::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Level {
    pub(crate) px: Decimal,
    pub(crate) qty: i64,
    pub(crate) orders: u32,
}

/// One entry of `FO-BOOK-N`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LadderEntry {
    pub(crate) action: u8,
    pub(crate) side: Side,
    /// Counts from 1.
    pub(crate) level: Option<usize>,
    pub(crate) px: Option<Decimal>,
    pub(crate) qty: i64,
    pub(crate) orders: u32,
}

/// The entry does not fit the book, so the book is not the one that MOEX has.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Mismatch;

#[derive(Debug, Default, Clone)]
pub(crate) struct Ladder {
    /// Both sides have the best level first.
    bids: Vec<Level>,
    offers: Vec<Level>,
}

impl Ladder {
    pub(crate) fn side(&self, side: Side) -> &[Level] {
        match side {
            Side::Bid => &self.bids,
            Side::Offer => &self.offers,
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut Vec<Level> {
        match side {
            Side::Bid => &mut self.bids,
            Side::Offer => &mut self.offers,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.bids.clear();
        self.offers.clear();
    }

    /// Change the book as MOEX did.
    pub(crate) fn apply(&mut self, entry: &LadderEntry, depth: usize) -> Result<(), Mismatch> {
        let at = match entry.level {
            Some(level) => level.checked_sub(1).ok_or(Mismatch)?,
            None => return self.apply_by_price(entry, depth),
        };
        let levels = self.side_mut(entry.side);
        match entry.action {
            book_action::NEW if at <= levels.len() => {
                levels.insert(at, new_level(entry)?);
                levels.truncate(depth);
            }
            book_action::CHANGE => {
                let level = levels.get_mut(at).ok_or(Mismatch)?;
                *level = Level {
                    px: entry.px.unwrap_or(level.px),
                    qty: entry.qty,
                    orders: entry.orders,
                };
            }
            book_action::DELETE if at < levels.len() => {
                levels.remove(at);
            }
            _ => return Err(Mismatch),
        }
        Ok(())
    }

    /// For entries without a level, and for books that may have started late.
    pub(crate) fn apply_by_price(
        &mut self,
        entry: &LadderEntry,
        depth: usize,
    ) -> Result<(), Mismatch> {
        let level = new_level(entry)?;
        let levels = self.side_mut(entry.side);
        levels.retain(|l| rank(l.px) != rank(level.px));
        if entry.action != book_action::DELETE {
            let is_better = |l: &Level| entry.side.is_better(&rank(l.px), &rank(level.px));
            let at = levels.partition_point(is_better);
            levels.insert(at, level);
            levels.truncate(depth);
        }
        Ok(())
    }
}

fn new_level(entry: &LadderEntry) -> Result<Level, Mismatch> {
    Ok(Level {
        px: entry.px.ok_or(Mismatch)?,
        qty: entry.qty,
        orders: entry.orders,
    })
}

/// The same number for the same price, whatever its exponent.
fn rank((mantissa, exponent): Decimal) -> i128 {
    let shift = i32::from(exponent).saturating_add(18).clamp(0, 30);
    i128::from(mantissa).saturating_mul(10i128.saturating_pow(shift.unsigned_abs()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(action: u8, level: usize, px: i64) -> LadderEntry {
        LadderEntry {
            action,
            side: Side::Bid,
            level: Some(level),
            px: Some((px, 0)),
            qty: px,
            orders: 1,
        }
    }

    fn prices(ladder: &Ladder) -> Vec<i64> {
        ladder.side(Side::Bid).iter().map(|l| l.px.0).collect()
    }

    #[test]
    fn levels_move_and_fall_off_the_end() {
        let mut ladder = Ladder::default();
        for (level, px) in [(1, 100), (2, 90), (3, 80)] {
            ladder
                .apply(&entry(book_action::NEW, level, px), 3)
                .unwrap();
        }
        ladder.apply(&entry(book_action::NEW, 2, 95), 3).unwrap();
        assert_eq!(prices(&ladder), [100, 95, 90]);
        ladder
            .apply(&entry(book_action::DELETE, 1, 100), 3)
            .unwrap();
        ladder.apply(&entry(book_action::NEW, 3, 80), 3).unwrap();
        assert_eq!(prices(&ladder), [95, 90, 80]);
        ladder.apply(&entry(book_action::CHANGE, 3, 85), 3).unwrap();
        assert_eq!(prices(&ladder), [95, 90, 85]);
    }

    #[test]
    fn an_entry_that_does_not_fit_is_refused() {
        let mut ladder = Ladder::default();
        ladder.apply(&entry(book_action::NEW, 1, 100), 3).unwrap();
        for bad in [
            entry(book_action::NEW, 3, 90),
            entry(book_action::CHANGE, 2, 90),
            entry(book_action::DELETE, 2, 90),
            entry(book_action::NEW, 0, 90),
            entry(9, 1, 90),
        ] {
            assert_eq!(ladder.apply(&bad, 3), Err(Mismatch), "{bad:?}");
        }
        assert_eq!(prices(&ladder), [100]);
    }

    #[test]
    fn prices_are_compared_as_numbers() {
        let ranks = [(-5, 0), (9_301, 0), (93_015, 0), (9_302, 1), (93_021, 0)].map(rank);
        assert!(ranks.is_sorted());
        assert_eq!(rank((9_301, 1)), rank((9_301_000, -2)));
    }
}
