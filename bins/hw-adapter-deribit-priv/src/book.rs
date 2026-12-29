//! What the answers and messages of the exchange change in the table of an account.
//!
//! Deribit gives no order mark. So every request and every message gets a number in the order
//! in which they happen: an answer to a question that was asked before a message has the lower
//! number, and the table does not let it undo the message.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use hw_crypto_priv::{Corrections, Load, Row, State, Table, Values};
use hw_types::keys::{
    KEY_AMT_DECIMALS, KEY_CASH_BLOCKED, KEY_CASH_CURRENT, KEY_DECIMALS, KEY_QTY_DECIMALS,
};
use hw_types::KeyId;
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
                table.doubt(&Holding::CrossTotal);
                self.touch(table, own, coin.own_total, mark);
            }
            Some(Family::Cross) => {
                let own_totals = self.seen.iter();
                own_totals.for_each(|name| table.doubt(&Holding::CoinTotal(name.clone())));
                if let Some((values, _)) = cross_total(std::slice::from_ref(&coin)) {
                    self.touch(table, Holding::CrossTotal, values, mark);
                }
            }
            None => {
                table.doubt(&Holding::CrossTotal);
                table.doubt(&own);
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
        let state = values.map_or(State::Unclear, State::Open);
        table.update(row(holding, mark, state));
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
        let mut rows = self.coin_rows(&parsed.coins, at);
        rows.extend(self.cross_row(table, &parsed.coins, at));
        if rows.is_empty() && !parsed.is_partial {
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
            && !self.is_overdue(&Holding::CrossTotal)
        {
            return Some(keep(Holding::CrossTotal));
        }
        Some(self.cash_row(Holding::CrossTotal, values, None, at))
    }

    /// Whether messages have come so often that no answer was taken for too long.
    fn is_overdue(&self, holding: &Holding) -> bool {
        const LONGEST: Duration = Duration::from_secs(60);
        let accepted = self.accepted.get(holding);
        accepted.is_some_and(|at| at.elapsed() >= LONGEST)
    }

    /// The row of a coin or total in an answer. If a message has changed it since the question,
    /// only `blocked` is taken, which messages do not have.
    fn cash_row(
        &mut self,
        holding: Holding,
        values: Option<Values>,
        blocked: Option<i64>,
        at: Stamp,
    ) -> Row<Holding> {
        let is_newer = self
            .touched
            .get(&holding)
            .is_some_and(|mark| *mark > at.mark);
        let is_overdue = self.is_overdue(&holding);
        if is_newer && !is_overdue {
            return match blocked.zip(values) {
                Some((_, values)) => {
                    let values = values.into_iter().filter(|(key, _)| is_blocked_only(*key));
                    row(holding, at.newest, State::Open(values.collect()))
                }
                None => keep(holding),
            };
        }
        self.accepted.insert(holding.clone(), Instant::now());
        let mark = if is_overdue { at.newest } else { at.mark };
        row(holding, mark, values.map_or(State::Unclear, State::Open))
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

/// The margin model of the account. `None` if a row lacks it or two rows disagree.
fn common_family(coins: &[Coin]) -> Option<Family> {
    let first = coins.first()?.family?;
    let all = coins.iter().all(|coin| coin.family == Some(first));
    all.then_some(first)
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

fn is_blocked_only(key: KeyId) -> bool {
    [
        KEY_CASH_BLOCKED,
        KEY_DECIMALS,
        KEY_QTY_DECIMALS,
        KEY_AMT_DECIMALS,
    ]
    .contains(&key)
}

/// An account without any money still shows one item, so that older ones can be closed.
// ASSUMED: an account with an empty list holds nothing, so 0 USDC is true of it.
fn nothing(mark: u64, places: u8) -> Row<Holding> {
    let mut values = crate::rows::decimals(hw_crypto_priv::PLACES, places, places);
    values.push((KEY_CASH_CURRENT, Some(0)));
    row(Holding::Coin(ALWAYS.to_string()), mark, State::Open(values))
}
