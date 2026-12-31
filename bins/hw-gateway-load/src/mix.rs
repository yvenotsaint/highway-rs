//! Who the simulated clients are and what they subscribe to.

use std::time::Duration;

use clap::ValueEnum;
use hw_proto::encode_subscribe_classes;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_NUMTRADES, KEY_OFFER, KEY_OFFERDEPTH, KEY_SRC_STATUS,
    KEY_UPDATETIME, KEY_VOLTODAY,
};
use hw_types::stream_class::{CLASS_ALL, CLASS_BOOK, CLASS_KV, CLASS_TRADE};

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

/// All instruments of a test.
pub(crate) fn symbols(instruments: usize, _users: usize) -> Vec<String> {
    (0..instruments).map(instrument).collect()
}

pub(crate) struct Plan {
    pub(crate) kind: Kind,
    /// The number of the user, if there are users.
    pub(crate) user: Option<usize>,
    /// The frames that subscribe.
    pub(crate) requests: Vec<u8>,
    /// How many `SubAck` frames answer them.
    pub(crate) request_count: usize,
}

impl Plan {
    /// What client `number` does. The same number always does the same.
    pub(crate) fn new(number: usize, mix: Mix, instruments: usize, user: Option<usize>) -> Self {
        let kind = kind_of(number, mix);
        let mut requests = Requests::default();
        let mut picks = Picks::new(number, instruments);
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
        Self {
            kind,
            user,
            requests: requests.bytes,
            request_count: requests.count,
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
    count: usize,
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
        ];
        let mask = keys.iter().fold(0_u128, |all, &key| all | (1 << key));
        self.count = self.count.saturating_add(1);
        // Never that many requests.
        let id = u32::try_from(self.count).unwrap_or(u32::MAX);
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
            let plan = Plan::new(client, Mix::Normal, instruments, None);
            assert_eq!(plan.request_count, expected);
            let again = Plan::new(client, Mix::Normal, instruments, None);
            assert_eq!(plan.requests, again.requests);
        }
        let mut paths = Picks::new(3, 100).take(50);
        paths.sort();
        paths.dedup();
        assert_eq!(paths.len(), 50);
    }

    #[test]
    fn instruments_are_spread_over_the_boards() {
        assert_eq!(symbols(12, 0)[11], "SIM.B1.S00011");
    }
}
