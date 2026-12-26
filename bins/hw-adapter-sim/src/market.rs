#![forbid(unsafe_code)]

//! The made-up market. The same symbols always give the same prices and trades.

use hw_types::{book_action, BookLevelOp, InstrumentClass};

pub(crate) const CLEAR_BOOK: BookLevelOp = BookLevelOp {
    price: 0,
    qty: 0,
    num_orders: 0,
    side: BID,
    action: book_action::CLEAR_BOOK,
    level: 0,
    _pad: 0,
};

const BID: u8 = 0;
const OFFER: u8 = 1;

const BUYER: u8 = 1;
const SELLER: u8 = 2;

pub(crate) struct Instrument {
    pub(crate) local_id: u32,
    pub(crate) path: String,
    pub(crate) class: InstrumentClass,
    pub(crate) decimals: u8,
    pub(crate) tick: i64,
    pub(crate) vol_today: i64,
    pub(crate) num_trades: i64,
    mid_px: i64,
}

pub(crate) struct Trade {
    pub(crate) px: i64,
    pub(crate) qty: i64,
    /// Who started it: 1 for the buyer, 2 for the seller.
    pub(crate) side: u8,
}

/// Fast deterministic xorshift64* PRNG (no external `rand` dependency).
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new() -> Self {
        Self(0xC0FF_EE42_9E37_79B9)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// The instruments of a comma-separated list of paths. An empty entry takes a number too.
pub(crate) fn instruments(paths: &str) -> Vec<Instrument> {
    (1..)
        .zip(paths.split(','))
        .filter(|(_, path)| !path.trim().is_empty())
        .map(|(local_id, path)| Instrument::new(local_id, path.trim().to_ascii_uppercase()))
        .collect()
}

impl Instrument {
    fn new(local_id: u32, path: String) -> Self {
        let (mid_px, tick, class) = if path.contains("BTC") {
            (9_500_000, 10, InstrumentClass::Spot)
        } else if path.contains("ETH") {
            (340_000, 5, InstrumentClass::Spot)
        } else if path.contains("SPOT") {
            (10_000, 1, InstrumentClass::Spot)
        } else {
            let above = i64::from(local_id).saturating_mul(1_000);
            (above.saturating_add(21_500), 1, InstrumentClass::Equity)
        };
        Self {
            local_id,
            path,
            class,
            decimals: 2,
            tick,
            vol_today: 0,
            num_trades: 0,
            mid_px,
        }
    }

    /// Up or down by a tick, or not at all.
    pub(crate) fn move_price(&mut self, rng: &mut Rng, depth: u8) {
        let step = match rng.next_u64() % 3 {
            0 => self.tick.saturating_neg(),
            1 => 0,
            _ => self.tick,
        };
        // So that every bid is above zero.
        let lowest = i64::from(depth).saturating_add(2).saturating_mul(self.tick);
        self.mid_px = self.mid_px.saturating_add(step).max(lowest);
    }

    /// A trade in about every third tick.
    pub(crate) fn next_trade(&mut self, rng: &mut Rng) -> Option<Trade> {
        if rng.next_u64() % 3 != 0 {
            return None;
        }
        let qty = (rng.next_u64() % 25).saturating_add(1).cast_signed();
        let (side, px) = if rng.next_u64() % 2 == 0 {
            (BUYER, self.mid_px.saturating_add(self.tick))
        } else {
            (SELLER, self.mid_px.saturating_sub(self.tick))
        };
        self.vol_today = self.vol_today.saturating_add(qty);
        self.num_trades = self.num_trades.saturating_add(1);
        Some(Trade { px, qty, side })
    }

    /// The best `depth` bids and offers, one tick apart.
    pub(crate) fn levels(&self, depth: u8) -> Vec<BookLevelOp> {
        let level = |level: u8| {
            let number = level.saturating_add(1);
            let offset = i64::from(number).saturating_mul(self.tick);
            let op = |side, price| BookLevelOp {
                price,
                qty: i64::from(level).saturating_mul(5).saturating_add(10),
                num_orders: u32::from(number),
                side,
                action: book_action::NEW,
                level,
                _pad: 0,
            };
            [
                op(BID, self.mid_px.saturating_sub(offset)),
                op(OFFER, self.mid_px.saturating_add(offset)),
            ]
        };
        (0..depth).flat_map(level).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_give_prices_and_numbers() {
        let made = instruments("sim.spot.btc,, SIM.ETH ,SIM.SPOT.X,SIM.EQ.Y");
        let made: Vec<_> = made
            .iter()
            .map(|i| (i.local_id, i.path.as_str(), i.mid_px, i.tick, i.class))
            .collect();
        use InstrumentClass::{Equity, Spot};
        assert_eq!(
            made,
            [
                (1, "SIM.SPOT.BTC", 9_500_000, 10, Spot),
                (3, "SIM.ETH", 340_000, 5, Spot),
                (4, "SIM.SPOT.X", 10_000, 1, Spot),
                (5, "SIM.EQ.Y", 26_500, 1, Equity),
            ]
        );
        assert!(instruments(" ,").is_empty());
    }

    #[test]
    fn a_book_has_both_sides_around_the_price() {
        let inst = &instruments("SIM.ETH")[0];
        let levels = inst.levels(2);
        let levels: Vec<_> = levels
            .iter()
            .map(|op| (op.side, op.level, op.price, op.qty, op.num_orders))
            .collect();
        assert_eq!(
            levels,
            [
                (BID, 0, 339_995, 10, 1),
                (OFFER, 0, 340_005, 10, 1),
                (BID, 1, 339_990, 15, 2),
                (OFFER, 1, 340_010, 15, 2),
            ]
        );
    }

    #[test]
    fn the_market_repeats_itself_and_never_falls_to_zero() {
        let run = || {
            let (mut rng, mut inst) = (Rng::new(), instruments("SIM.SPOT.X").remove(0));
            inst.mid_px = 1;
            let mut trades = Vec::new();
            for _ in 0..10_000 {
                inst.move_price(&mut rng, 20);
                assert!(inst.levels(20).iter().all(|op| op.price > 0));
                trades.extend(inst.next_trade(&mut rng).map(|t| (t.px, t.qty, t.side)));
            }
            assert_eq!(inst.num_trades, i64::try_from(trades.len()).unwrap());
            assert_eq!(inst.vol_today, trades.iter().map(|t| t.1).sum::<i64>());
            trades
        };
        let trades = run();
        assert!((3_000..3_700).contains(&trades.len()));
        assert!(trades.iter().all(|t| (1..=25).contains(&t.1)));
        assert_eq!(trades, run());
    }
}
