//! Who the simulated clients are and what they subscribe to.

use std::time::Duration;

use clap::ValueEnum;
use hw_proto::encode_subscribe_classes;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_NUMTRADES, KEY_OFFER, KEY_OFFERDEPTH, KEY_SRC_STATUS,
    KEY_TIME, KEY_UPDATETIME, KEY_VOLTODAY,
};
use hw_types::stream_class::{CLASS_ALL, CLASS_BOOK, CLASS_KV, CLASS_TRADE};

use crate::Size;

/// Instruments are spread over this many boards, so that rules can name a tenth of them.
pub(crate) const BOARDS: usize = 10;

/// A slow client takes `SLOW_BYTES` in each of these intervals.
pub(crate) const SLOW_INTERVAL: Duration = Duration::from_millis(100);
pub(crate) const SLOW_BYTES: usize = 8 * 1024;

/// What screens and programs ask for, in milliseconds.
const SCREEN_EVERY: u32 = 100;
const PROGRAM_EVERY: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum Mix {
    /// Of 50 clients: 35 screens, 10 traders, 4 programs and a slow one.
    Normal,
    /// Only traders: ten instruments with values, books and trades, as fast as possible.
    Live,
    /// The normal mix, and one of ten clients never reads.
    Stuck,
    /// Clients that log in and ask for nothing.
    Idle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A person: 30 instruments, two books.
    Screen,
    /// Ten instruments with everything.
    Trader,
    /// A program: 50 instruments, values and trades.
    Program,
    /// Everything there is, but it reads slowly.
    Slow,
    /// Everything there is, and it never reads.
    Stuck,
    Idle,
}

/// The board and the path of an instrument.
pub(crate) fn instrument(number: usize) -> String {
    let board = number.checked_rem(BOARDS).unwrap_or(0);
    format!("SIM.B{board}.S{number:05}")
}

/// The private paths of a user begin with this.
pub(crate) fn account(user: usize) -> String {
    format!("PRIV.L{user}.ACC.")
}

/// All instruments of a test.
pub(crate) fn symbols(size: Size) -> Vec<String> {
    let of_user = |user| (0..size.private).map(move |item| format!("{}POS_{item}", account(user)));
    let public = (0..size.instruments).map(instrument);
    public.chain((0..size.users).flat_map(of_user)).collect()
}

/// One subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ask {
    pub(crate) pattern: String,
    pub(crate) every_ms: u32,
    pub(crate) classes: u8,
}

impl Ask {
    /// Patterns here are full paths or have a `*` at the end.
    pub(crate) fn covers(&self, path: &str) -> bool {
        match self.pattern.strip_suffix('*') {
            Some(start) => path.starts_with(start),
            None => self.pattern == path,
        }
    }
}

pub(crate) struct Plan {
    pub(crate) kind: Kind,
    /// The number of the user, if there are users.
    pub(crate) user: Option<usize>,
    /// The frames that subscribe.
    pub(crate) requests: Vec<u8>,
    /// What they ask for. As many `SubAck` frames answer them.
    pub(crate) asks: Vec<Ask>,
    /// Whether it asks for private data.
    pub(crate) is_private: bool,
}

impl Plan {
    /// What client `number` does. The same number always does the same.
    pub(crate) fn new(number: usize, mix: Mix, size: Size, user: Option<usize>) -> Self {
        let kind = kind_of(number, mix);
        let mut requests = Requests::default();
        let mut picks = Picks::new(number, size.instruments);
        match kind {
            Kind::Screen => {
                for (at, path) in picks.take(30).into_iter().enumerate() {
                    let classes = if at < 2 {
                        CLASS_KV | CLASS_BOOK
                    } else {
                        CLASS_KV
                    };
                    requests.add(SCREEN_EVERY, classes, &path);
                }
            }
            Kind::Trader => {
                for path in picks.take(10) {
                    requests.add(PROGRAM_EVERY, CLASS_ALL, &path);
                }
            }
            Kind::Program => {
                for path in picks.take(50) {
                    requests.add(PROGRAM_EVERY, CLASS_KV | CLASS_TRADE, &path);
                }
            }
            Kind::Slow | Kind::Stuck => requests.add(SCREEN_EVERY, CLASS_ALL, "SIM.*"),
            Kind::Idle => {}
        }
        let is_private = size.private > 0;
        if is_private {
            // Every change of all that the user may see. Accounts have no books or trades.
            requests.add(0, CLASS_KV, "PRIV.*");
        }
        Self {
            kind,
            user,
            requests: requests.bytes,
            asks: requests.asks,
            is_private,
        }
    }
}

fn kind_of(number: usize, mix: Mix) -> Kind {
    match (mix, number % 50) {
        (Mix::Idle, _) => Kind::Idle,
        (Mix::Live, _) => Kind::Trader,
        (Mix::Stuck, place) if place % 10 == 9 => Kind::Stuck,
        (Mix::Normal | Mix::Stuck, 0) => Kind::Slow,
        (Mix::Normal | Mix::Stuck, 1..=4) => Kind::Program,
        (Mix::Normal | Mix::Stuck, 5..=14) => Kind::Trader,
        (Mix::Normal | Mix::Stuck, _) => Kind::Screen,
    }
}

#[derive(Default)]
struct Requests {
    bytes: Vec<u8>,
    asks: Vec<Ask>,
}

impl Requests {
    fn add(&mut self, every_ms: u32, classes: u8, pattern: &str) {
        let keys = [
            KEY_BID,
            KEY_OFFER,
            KEY_BIDDEPTH,
            KEY_OFFERDEPTH,
            KEY_LAST,
            KEY_VOLTODAY,
            KEY_NUMTRADES,
            KEY_UPDATETIME,
            KEY_SRC_STATUS,
            // For the age of private changes.
            KEY_TIME,
        ];
        let mask = keys.iter().fold(0_u128, |all, &key| all | (1 << key));
        self.asks.push(Ask {
            pattern: pattern.into(),
            every_ms,
            classes,
        });
        // Never that many requests.
        let id = u32::try_from(self.asks.len()).unwrap_or(u32::MAX);
        encode_subscribe_classes(&mut self.bytes, id, every_ms, mask, classes, pattern);
    }
}

/// Picks instruments of which some are more popular than others.
struct Picks {
    state: u64,
    instruments: usize,
}

impl Picks {
    fn new(client: usize, instruments: usize) -> Self {
        let seed = u64::try_from(client).unwrap_or(0).wrapping_add(1);
        Self {
            state: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15),
            instruments,
        }
    }

    /// From 0 to `below`, lower ones more often.
    fn next(&mut self, below: usize) -> usize {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        let part = usize::try_from(self.state % 1_000).unwrap_or(0);
        let squared = part.saturating_mul(part);
        squared.saturating_mul(below) / 1_000_000
    }

    /// `count` different paths, or all if there are not that many.
    fn take(&mut self, count: usize) -> Vec<String> {
        let mut numbers: Vec<usize> = Vec::new();
        while numbers.len() < count.min(self.instruments) {
            let wished = self.next(self.instruments);
            // The next one that is not taken yet, so that this always ends.
            let free = (0..self.instruments).map(|step| {
                let number = wished.saturating_add(step);
                number.checked_rem(self.instruments).unwrap_or(0)
            });
            numbers.extend(free.into_iter().find(|number| !numbers.contains(number)));
        }
        numbers.into_iter().map(instrument).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn size(instruments: usize, users: usize, private: usize) -> Size {
        Size {
            instruments,
            users,
            private,
        }
    }

    #[test]
    fn the_normal_mix_has_seventy_percent_screens() {
        let count = |kind| {
            (0..500)
                .filter(|&n| kind_of(n, Mix::Normal) == kind)
                .count()
        };
        let kinds = [Kind::Screen, Kind::Trader, Kind::Program, Kind::Slow];
        assert_eq!(kinds.map(count), [350, 100, 40, 10]);
        let stuck = (0..500).filter(|&n| kind_of(n, Mix::Stuck) == Kind::Stuck);
        assert_eq!(stuck.count(), 50);
    }

    #[test]
    fn a_plan_names_different_instruments_and_is_repeatable() {
        for (client, instruments, expected) in [(20, 200, 30), (20, 7, 7), (1, 200, 50)] {
            let size = size(instruments, 0, 0);
            let plan = Plan::new(client, Mix::Normal, size, None);
            assert_eq!(plan.asks.len(), expected);
            let again = Plan::new(client, Mix::Normal, size, None);
            assert_eq!(plan.requests, again.requests);
        }
        let mut paths = Picks::new(3, 100).take(50);
        paths.sort();
        paths.dedup();
        assert_eq!(paths.len(), 50);
    }

    #[test]
    fn instruments_are_spread_over_the_boards() {
        assert_eq!(symbols(size(12, 0, 2))[11], "SIM.B1.S00011");
        let all = symbols(size(1, 2, 2));
        assert_eq!((all.len(), all[4].as_str()), (5, "PRIV.L1.ACC.POS_1"));
        let plan = Plan::new(7, Mix::Idle, size(1, 2, 2), Some(1));
        assert_eq!((plan.asks.len(), plan.is_private), (1, true));
    }
}
