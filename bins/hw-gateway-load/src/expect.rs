//! What a client should have got, by what it asked for and what the source did.

use hw_types::stream_class::{CLASS_BOOK, CLASS_KV, CLASS_TRADE};

use crate::mix::{Ask, Plan};
use crate::truth::State;
use crate::users::{self, Rules};

/// The gateway sends no more often, unless a user is named in `--fast-for`.
const SHORTEST_MS: u64 = 50;

/// Values, books and trades.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) values: u64,
    pub(crate) books: u64,
    pub(crate) trades: u64,
}

impl Counts {
    const NONE: Self = Self {
        values: 0,
        books: 0,
        trades: 0,
    };
    pub(crate) const VALUES: Self = Self {
        values: 1,
        ..Self::NONE
    };
    pub(crate) const BOOK: Self = Self {
        books: 1,
        ..Self::NONE
    };
    pub(crate) const TRADE: Self = Self {
        trades: 1,
        ..Self::NONE
    };

    pub(crate) fn plus(self, other: Self) -> Self {
        Self {
            values: self.values.saturating_add(other.values),
            books: self.books.saturating_add(other.books),
            trades: self.trades.saturating_add(other.trades),
        }
    }

    /// The parts of `wanted` that are here, in percent. 100 for what nobody wanted.
    pub(crate) fn percent_of(self, wanted: Self) -> [u64; 3] {
        let percent = |got: u64, all: u64| {
            let percent = got.saturating_mul(100).checked_div(all);
            percent.unwrap_or(100)
        };
        [
            percent(self.values, wanted.values),
            percent(self.books, wanted.books),
            percent(self.trades, wanted.trades),
        ]
    }
}

/// A part of the measurement with the same access rules.
pub(crate) struct Part {
    pub(crate) rules: Rules,
    pub(crate) millis: u64,
    /// The hub at its two ends.
    pub(crate) from: State,
    pub(crate) to: State,
}

/// What the source did while the clients were measured.
pub(crate) struct World {
    pub(crate) parts: Vec<Part>,
    /// Changes of each instrument in a second. 0 stands for as many as possible.
    pub(crate) rate: u64,
    /// The hub after the source stopped.
    pub(crate) end: State,
}

impl World {
    /// What a client with this plan should have got, apart from private data.
    pub(crate) fn owed(&self, plan: &Plan) -> Counts {
        let mut owed = Counts::default();
        for part in &self.parts {
            for ask in &plan.asks {
                if !ask.pattern.contains('*') && sees(plan, part.rules, &ask.pattern) {
                    owed = owed.plus(self.of_ask(part, ask));
                }
            }
        }
        owed
    }

    fn of_ask(&self, part: &Part, ask: &Ask) -> Counts {
        let source_ms = 1_000_u64.checked_div(self.rate).unwrap_or(0);
        let every_ms = u64::from(ask.every_ms).max(SHORTEST_MS).max(source_ms);
        let sent = part.millis.checked_div(every_ms).unwrap_or(0);
        let wanted = |class, count| if ask.classes & class == 0 { 0 } else { count };
        Counts {
            values: wanted(CLASS_KV, sent),
            books: wanted(CLASS_BOOK, sent),
            trades: wanted(CLASS_TRADE, part.from.trades_until(&part.to, &ask.pattern)),
        }
    }

    /// The instruments that a client must have in their last state, and whether with the book.
    pub(crate) fn finals<'a>(&'a self, plan: &'a Plan) -> impl Iterator<Item = (&'a str, bool)> {
        let rules = self.parts.last().map_or(Rules::First, |part| part.rules);
        let paths = self.end.0.keys().filter(move |p| sees(plan, rules, p));
        paths.filter_map(|path| {
            let mut asks = plan.asks.iter().filter(|ask| ask.covers(path));
            let first = asks.next()?.classes;
            let classes = asks.fold(first, |all, ask| all | ask.classes);
            Some((path.as_str(), classes & CLASS_BOOK != 0))
        })
    }
}

fn sees(plan: &Plan, rules: Rules, path: &str) -> bool {
    plan.user
        .is_none_or(|user| users::may_see(user, rules, path))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::mix::{self, Mix};
    use crate::Size;

    pub(crate) const SIZE: Size = Size {
        instruments: 20,
        users: 0,
        private: 0,
    };

    /// 10 seconds with 60 trades of each instrument, whose bid is 7 at the end.
    pub(crate) fn world(rules: &[Rules]) -> World {
        let paths = mix::symbols(SIZE);
        let part = |&rules| Part {
            rules,
            millis: 10_000,
            from: State::made(&paths, 100, 5),
            to: State::made(&paths, 160, 6),
        };
        World {
            parts: rules.iter().map(part).collect(),
            rate: 20,
            end: State::made(&paths, 200, 7),
        }
    }

    #[test]
    fn a_client_is_owed_what_it_asked_for_and_may_see() {
        // A trader: ten instruments with everything.
        let plan = |user| Plan::new(5, Mix::Normal, SIZE, user);
        let ten = |values, trades| Counts {
            values,
            books: values,
            trades,
        };
        let world = |rules: &[Rules]| world(rules);
        assert_eq!(
            world(&[Rules::First]).owed(&plan(None)),
            ten(10 * 200, 10 * 60)
        );
        let slower = World {
            rate: 10,
            ..world(&[Rules::First])
        };
        assert_eq!(slower.owed(&plan(None)), ten(10 * 100, 10 * 60));
        // Each user misses one board of ten, and another one after the change.
        let asks = plan(Some(3)).asks;
        let on_board = |board: usize| {
            let board = format!("SIM.B{board}.");
            let here = asks.iter().filter(|a| a.pattern.starts_with(&board));
            u64::try_from(here.count()).unwrap()
        };
        let seen = 20 - on_board(3) - on_board(4);
        let both = world(&[Rules::First, Rules::Second]);
        assert_eq!(both.owed(&plan(Some(3))), ten(seen * 200, seen * 60));
        assert_eq!(
            both.finals(&plan(Some(3))).count(),
            10 - on_board(4) as usize
        );
        assert_eq!(
            both.finals(&Plan::new(0, Mix::Normal, SIZE, None)).count(),
            20
        );
    }

    #[test]
    fn percentages_of_nothing_are_whole() {
        let some = Counts {
            values: 50,
            books: 0,
            trades: 3,
        };
        let wanted = Counts {
            values: 100,
            books: 0,
            trades: 2,
        };
        assert_eq!(some.percent_of(wanted), [50, 100, 150]);
    }
}
