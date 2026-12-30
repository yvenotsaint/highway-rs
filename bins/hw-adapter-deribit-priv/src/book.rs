//! What the answers and messages of the exchange change in the table of an account.
//!
//! Deribit gives no order mark. So every request and every message gets a number in the order
//! in which they happen: an answer to a question that was asked before a message has the lower
//! number, and the table does not let it undo the message.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use hw_crypto_priv::{Corrections, Load, Row, State, Table, Values};
use hw_types::keys::{KEY_CASH_BLOCKED, KEY_CASH_CURRENT};
use tokio::time::Instant;

use crate::holding::{Holding, Part};
use crate::rows::{cross_total, Coin, Family, Found, Positions, Summaries};

/// The one cash item that is always there after a whole load.
const ALWAYS: &str = "USDC";

/// When an answer was asked for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Stamp {
    /// The number of the request.
    pub(crate) mark: u64,
    pub(crate) asked: Instant,
    /// The newest number that there is now.
    pub(crate) newest: u64,
    /// See [`crate::session::Pace::accept_anyway`].
    pub(crate) accept_anyway: Duration,
}

/// What is remembered about one account, besides the table.
#[derive(Default)]
pub(crate) struct Book {
    /// Currencies that were published in this run. They stay, also with 0.
    seen: BTreeSet<String>,
    /// Currencies that are not in the list, but that a question of their own has shown.
    proven: BTreeSet<String>,
    /// Positions that a message has shown with size 0, with its number.
    closing: BTreeMap<Holding, u64>,
    /// The number of the last message about a coin or a total.
    touched: BTreeMap<Holding, u64>,
    /// When the last answer for it was taken as a whole.
    accepted: BTreeMap<Holding, Instant>,
    /// The values of the last message about a coin or a total.
    told: BTreeMap<Holding, Values>,
    /// Coins and totals that a message has left unknown, with its number. Only an answer that
    /// was asked after it can tell.
    unknown: BTreeMap<Holding, u64>,
    /// Currencies whose question has failed: the wait, and when to ask again.
    retries: BTreeMap<String, (Duration, Instant)>,
    /// The margin model of the last answer, for a message that does not name it.
    model: Option<Family>,
    /// The positions of the last answer.
    listed: BTreeSet<Holding>,
}

impl Book {
    /// The connection is gone, and what was only waiting for it.
    pub(crate) fn forget(&mut self) {
        self.proven.clear();
        self.closing.clear();
        self.touched.clear();
        self.accepted.clear();
        self.told.clear();
        self.unknown.clear();
        self.model = None;
        self.listed.clear();
    }

    /// Take the answer of `private/get_positions`.
    pub(crate) fn positions(
        &mut self,
        table: &mut Table<Holding>,
        parsed: Positions,
        at: Stamp,
    ) -> Corrections {
        for note in parsed.notes {
            table.report(note);
        }
        let mut rows = Vec::new();
        let mut listed = BTreeSet::new();
        for position in parsed.rows {
            let holding = Holding::Position(position.contract);
            let state = match position.found {
                Found::Open(values) => State::Open(values),
                Found::Flat(_) => State::Closed,
                Found::Unclear => State::Unclear,
            };
            if state != State::Unclear {
                self.drop_closing(&holding, at.mark);
            }
            listed.insert(holding.clone());
            rows.push(row(holding, at.mark, state));
        }
        if !parsed.is_partial {
            rows.extend(self.gone(&listed, at.mark));
        }
        self.listed = listed;
        let is_whole = !parsed.is_partial;
        let load = Load {
            asked: at.asked,
            rows,
            is_whole,
        };
        table.load(Part::Positions, load)
    }

    fn drop_closing(&mut self, holding: &Holding, mark: u64) {
        if self.closing.get(holding).is_some_and(|flat| *flat < mark) {
            self.closing.remove(holding);
        }
    }

    /// The rows that close what a message has shown flat, and that an answer asked after it lacks.
    fn gone(&mut self, listed: &BTreeSet<Holding>, mark: u64) -> Vec<Row<Holding>> {
        let is_gone =
            |(holding, flat): &(&Holding, &u64)| **flat < mark && !listed.contains(holding);
        let gone: Vec<Holding> = self
            .closing
            .iter()
            .filter(is_gone)
            .map(|(holding, _)| holding.clone())
            .collect();
        gone.into_iter()
            .map(|holding| {
                self.closing.remove(&holding);
                row(holding, mark, State::Closed)
            })
            .collect()
    }

    /// Take the positions of a message. One with size 0 is shown as 0 at once, and closed by
    /// the next answer, because the message has no order mark.
    pub(crate) fn position_message(
        &mut self,
        table: &mut Table<Holding>,
        parsed: Positions,
        mark: u64,
    ) {
        for note in parsed.notes {
            table.report(note);
        }
        for position in parsed.rows {
            let holding = Holding::Position(position.contract);
            let state = match position.found {
                Found::Open(values) => {
                    self.closing.remove(&holding);
                    State::Open(values)
                }
                Found::Flat(values) => {
                    self.closing.insert(holding.clone(), mark);
                    State::Open(values)
                }
                Found::Unclear => State::Unclear,
            };
            table.update(row(holding, mark, state));
        }
    }

    /// Take the balances of one currency from a message.
    pub(crate) fn coin_message(&mut self, table: &mut Table<Holding>, coin: Coin, mark: u64) {
        let coin = match self.model {
            Some(model) => coin.read_as(model),
            None => coin,
        };
        if !self.is_published(&coin) {
            return;
        }
        self.seen.insert(coin.name.clone());
        self.proven.remove(&coin.name);
        // A message never has all the parts of what is blocked.
        let values = coin.values.clone().map(|mut values| {
            values.retain(|(key, _)| *key != KEY_CASH_BLOCKED);
            values
        });
        let holding = Holding::Coin(coin.name.clone());
        self.touch(table, holding, values, mark);
        self.total_message(table, coin, mark);
    }

    fn total_message(&mut self, table: &mut Table<Holding>, coin: Coin, mark: u64) {
        let own = Holding::CoinTotal(coin.name.clone());
        match coin.family {
            Some(Family::Segregated) => {
                self.doubt_since(table, Holding::CrossTotal, mark);
                self.touch(table, own, coin.own_total, mark);
            }
            Some(Family::Cross) => {
                let own_totals = self.seen.iter();
                let own_totals: Vec<Holding> = own_totals
                    .map(|name| Holding::CoinTotal(name.clone()))
                    .collect();
                for total in own_totals {
                    self.doubt_since(table, total, mark);
                }
                if let Some((values, _)) = cross_total(std::slice::from_ref(&coin)) {
                    self.touch(table, Holding::CrossTotal, values, mark);
                }
            }
            None => {
                self.doubt_since(table, Holding::CrossTotal, mark);
                self.doubt_since(table, own, mark);
            }
        }
    }

    /// Publish a coin or total of a message, and remember that it is newer than the answers
    /// that were asked before.
    fn touch(
        &mut self,
        table: &mut Table<Holding>,
        holding: Holding,
        values: Option<Values>,
        mark: u64,
    ) {
        self.touched.insert(holding.clone(), mark);
        self.accepted
            .entry(holding.clone())
            .or_insert_with(Instant::now);
        let state = match values {
            Some(values) => {
                self.unknown.remove(&holding);
                self.told.insert(holding.clone(), values.clone());
                State::Open(values)
            }
            None => {
                self.told.remove(&holding);
                self.unknown.insert(holding.clone(), mark);
                State::Unclear
            }
        };
        table.update(row(holding, mark, state));
    }

    /// A message has changed something of `holding` that it does not tell. Like after any
    /// message, older answers do not count, unless that goes on for too long.
    fn doubt_since(&mut self, table: &mut Table<Holding>, holding: Holding, mark: u64) {
        table.doubt(&holding);
        self.told.remove(&holding);
        self.touched.insert(holding.clone(), mark);
        self.accepted.entry(holding).or_insert_with(Instant::now);
    }

    fn is_unknown_since(&self, holding: &Holding, mark: u64) -> bool {
        self.unknown.get(holding).is_some_and(|since| *since > mark)
    }

    /// Whether a currency that the list lacks is due to be asked for.
    pub(crate) fn may_ask(&self, currency: &str) -> bool {
        let retry = self.retries.get(currency);
        retry.is_none_or(|(_, again)| *again <= Instant::now())
    }

    /// Ask again after twice as long as before, from `first` to `longest`.
    pub(crate) fn proof_failed(&mut self, currency: &str, [first, longest]: [Duration; 2]) {
        let last = self.retries.get(currency);
        let wait = last.map_or(first, |(wait, _)| wait.saturating_mul(2).min(longest));
        let now = Instant::now();
        let again = now.checked_add(wait).unwrap_or(now);
        self.retries.insert(currency.to_string(), (wait, again));
    }

    /// A load of positions has failed. What the one before lacked is stale then.
    pub(crate) fn positions_failed(&self, table: &mut Table<Holding>) {
        if table.is_in_doubt(Part::Positions) {
            for holding in table.missing(Part::Positions, &self.listed) {
                table.doubt(&holding);
            }
        }
    }

    /// Take the answer of `private/get_account_summaries`. Returns the currencies that it lacks:
    /// each one has to be asked for.
    pub(crate) fn balances(
        &mut self,
        table: &mut Table<Holding>,
        parsed: Summaries,
        at: Stamp,
        usdc_places: u8,
    ) -> Vec<String> {
        for note in parsed.notes {
            table.report(note);
        }
        if !parsed.coins.is_empty() {
            self.model = common_family(&parsed.coins);
        }
        let mut rows = self.coin_rows(&parsed.coins, at);
        rows.extend(self.cross_row(table, &parsed.coins, at));
        if rows.is_empty() && !parsed.is_partial && !self.seen.contains(ALWAYS) {
            rows.push(nothing(at.mark, usdc_places));
        }
        let listed: BTreeSet<Holding> = rows.iter().map(|row| row.holding.clone()).collect();
        let missing = table.missing(Part::Balances, &listed);
        // Listed, so that nothing is closed for being absent; older than all, so nothing changes.
        rows.extend(missing.iter().map(|holding| keep(holding.clone())));
        let is_whole = !parsed.is_partial;
        let load = Load {
            asked: at.asked,
            rows,
            is_whole,
        };
        table.load(Part::Balances, load);
        self.doubt_missing(table, missing)
    }

    fn doubt_missing(
        &mut self,
        table: &mut Table<Holding>,
        missing: BTreeSet<Holding>,
    ) -> Vec<String> {
        let mut to_prove = Vec::new();
        for holding in missing {
            match &holding {
                Holding::Coin(name) => {
                    to_prove.push(name.clone());
                    if !self.proven.contains(name) {
                        table.doubt(&holding);
                    }
                }
                // It goes with its coin.
                Holding::CoinTotal(name) if self.proven.contains(name) => {}
                Holding::CoinTotal(_) | Holding::CrossTotal | Holding::Position(_) => {
                    table.doubt(&holding);
                }
            }
        }
        to_prove
    }

    /// The rows of the coins, and of their own totals where the model has those.
    fn coin_rows(&mut self, coins: &[Coin], at: Stamp) -> Vec<Row<Holding>> {
        let family = common_family(coins);
        let mut rows = Vec::new();
        for coin in coins {
            if !self.is_published(coin) {
                continue;
            }
            self.seen.insert(coin.name.clone());
            self.proven.remove(&coin.name);
            self.retries.remove(&coin.name);
            let holding = Holding::Coin(coin.name.clone());
            rows.push(self.cash_row(holding, coin.values.clone(), coin.blocked, at));
            if family == Some(Family::Segregated) {
                let total = Holding::CoinTotal(coin.name.clone());
                rows.push(self.cash_row(total, coin.own_total.clone(), None, at));
            }
        }
        rows
    }

    fn is_published(&self, coin: &Coin) -> bool {
        !coin.is_nothing || coin.name == ALWAYS || self.seen.contains(&coin.name)
    }

    fn cross_row(
        &mut self,
        table: &mut Table<Holding>,
        coins: &[Coin],
        at: Stamp,
    ) -> Option<Row<Holding>> {
        if common_family(coins) != Some(Family::Cross) {
            return None;
        }
        let (values, differs) = cross_total(coins)?;
        if differs {
            table.report("the totals in dollars differ between the currencies".to_string());
        }
        // Any currency that a message has changed can have changed the total.
        if self.touched.values().any(|mark| *mark > at.mark)
            && !self.is_overdue(&Holding::CrossTotal, at.accept_anyway)
        {
            return Some(keep(Holding::CrossTotal));
        }
        Some(self.cash_row(Holding::CrossTotal, values, None, at))
    }

    /// Whether messages have come so often that no answer was taken for too long.
    fn is_overdue(&self, holding: &Holding, longest: Duration) -> bool {
        let accepted = self.accepted.get(holding);
        accepted.is_some_and(|at| at.elapsed() >= longest)
    }

    /// The row of a coin or total in an answer. If a message has changed it since the question,
    /// only `blocked` is taken, which messages do not have, and put together with what the
    /// message has told.
    fn cash_row(
        &mut self,
        holding: Holding,
        values: Option<Values>,
        blocked: Option<i64>,
        at: Stamp,
    ) -> Row<Holding> {
        // Older than what is known, so it changes nothing; and if there is no such holding yet,
        // it is one that nobody knows the values of.
        if self.is_unknown_since(&holding, at.mark) {
            return row(holding, 0, State::Unclear);
        }
        let is_newer = self
            .touched
            .get(&holding)
            .is_some_and(|mark| *mark > at.mark);
        let is_overdue = self.is_overdue(&holding, at.accept_anyway);
        if is_newer && !is_overdue {
            return match self.with_blocked(&holding, blocked) {
                Some(merged) => row(holding, at.newest, State::Open(merged)),
                // Changes nothing, and makes no item with no values.
                None => row(holding, 0, State::Unclear),
            };
        }
        self.accepted.insert(holding.clone(), Instant::now());
        self.unknown.remove(&holding);
        let mark = if is_overdue { at.newest } else { at.mark };
        row(holding, mark, values.map_or(State::Unclear, State::Open))
    }

    /// The values of the last message, with what is blocked from a newer answer.
    fn with_blocked(&mut self, holding: &Holding, blocked: Option<i64>) -> Option<Values> {
        let told = self.told.get_mut(holding)?;
        let blocked = blocked?;
        told.retain(|(key, _)| *key != KEY_CASH_BLOCKED);
        told.push((KEY_CASH_BLOCKED, Some(blocked)));
        Some(told.clone())
    }

    /// Take the answer of `private/get_account_summary` for a currency that the list lacks.
    /// `None` if there is no good answer.
    pub(crate) fn prove(
        &mut self,
        table: &mut Table<Holding>,
        name: &str,
        coin: Option<Coin>,
        mark: u64,
    ) {
        let holding = Holding::Coin(name.to_string());
        let coin = coin.filter(|coin| coin.name == name);
        let Some((coin, values)) = coin.and_then(|c| c.values.clone().map(|v| (c, v))) else {
            self.proven.remove(name);
            table.doubt(&holding);
            table.report(format!("{name} is not in the list and cannot be asked for"));
            return;
        };
        if self.is_unknown_since(&holding, mark) {
            return;
        }
        self.retries.remove(name);
        let total = Holding::CoinTotal(name.to_string());
        if coin.is_empty && name != ALWAYS {
            self.seen.remove(name);
            self.proven.remove(name);
            table.update(row(holding, mark, State::Closed));
            table.update(row(total, mark, State::Closed));
            return;
        }
        self.proven.insert(name.to_string());
        table.update(row(holding, mark, State::Open(values)));
        if let Some(totals) = coin.own_total {
            table.update(row(total, mark, State::Open(totals)));
        }
    }
}

/// The margin model of the account, which the user sets for all of it. A row may lack it; then
/// the others say which it is. `None` if no row has it, if two disagree, or if one is unknown.
/// The total of a coin whose row lacks it is stale all the same.
fn common_family(coins: &[Coin]) -> Option<Family> {
    let family = coins.iter().find_map(|coin| coin.family)?;
    let is_cross = family == Family::Cross;
    let fits = |coin: &Coin| {
        let is_silent = coin.silent.as_ref().is_some_and(|silent| {
            let flag = silent.cross_flag;
            flag.is_none_or(|flag| flag == is_cross)
        });
        coin.family == Some(family) || is_silent
    };
    coins.iter().all(fits).then_some(family)
}

fn row(holding: Holding, mark: u64, state: State) -> Row<Holding> {
    Row {
        holding,
        mark: Some(mark),
        state,
    }
}

/// A row that changes nothing, because it is older than everything.
fn keep(holding: Holding) -> Row<Holding> {
    row(holding, 0, State::Open(Vec::new()))
}

/// An account without any money still shows one item, so that older ones can be closed.
// ASSUMED: an account with an empty list holds nothing, so 0 USDC is true of it.
fn nothing(mark: u64, places: u8) -> Row<Holding> {
    let mut values = crate::rows::decimals(hw_crypto_priv::PLACES, places, places);
    values.push((KEY_CASH_CURRENT, Some(0)));
    row(Holding::Coin(ALWAYS.to_string()), mark, State::Open(values))
}
