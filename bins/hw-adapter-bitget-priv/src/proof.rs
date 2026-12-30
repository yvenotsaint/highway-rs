//! When a holding that a load lacks is really gone.
//!
//! The lists of the exchange have only what is not empty, and nothing says that they have all of
//! it. So a holding that a whole load lacks is stale until it is proven to be gone:
//!
//! - a position, or a coin of the funding account: the exchange is asked for it alone. If it
//!   cannot be asked for, two whole loads in a row lack it;
//! - a coin of the trading account: two whole loads in a row lack it, and it owed nothing. If it
//!   may owe something, the list of loans does not have it.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{Holding as _, Row, State};
use serde_json::Value;

use crate::api::{Api, ApiError, FUNDING, LOANS, POSITIONS};
use crate::holding::{Category, Holding, Part};
use crate::rows::{funding, positions, Listed, Source};

/// Further ones wait for the next load.
const MOST_QUESTIONS: usize = 20;
/// Loads in a row that must lack what cannot be asked for.
const LOOKS: u32 = 2;
/// More than any account holds.
const MOST_REMEMBERED: usize = 20_000;

/// What the job of a load is to prove.
#[derive(Debug, Default)]
pub(crate) struct Question {
    /// The holdings of the part that are open.
    pub(crate) open: BTreeSet<Holding>,
    /// Coins that a load has lacked already, and that may owe something.
    pub(crate) owing: BTreeSet<Holding>,
}

/// What the exchange has answered.
#[derive(Debug, Default)]
pub(crate) struct Proof {
    /// The exchange has no such holding any more.
    pub(crate) gone: BTreeSet<Holding>,
    /// It cannot be asked for alone.
    pub(crate) unaskable: BTreeSet<Holding>,
}

/// Ask for what `listed` lacks. A holding that is there after all is added to it.
pub(crate) async fn prove(
    api: &Api,
    part: Part,
    question: &Question,
    listed: &mut Listed,
) -> Proof {
    let mut proof = Proof::default();
    if !listed.is_whole {
        return proof;
    }
    let found: BTreeSet<&Holding> = listed.rows.iter().map(|row| &row.holding).collect();
    let missing: Vec<Holding> = question
        .open
        .iter()
        .filter(|holding| !found.contains(holding))
        .cloned()
        .collect();
    match part {
        Part::Positions(category) => {
            ask_positions(api, category, &missing, listed, &mut proof).await;
        }
        Part::Funding => ask_funding(api, &missing, listed, &mut proof).await,
        Part::Trading => ask_loans(api, &question.owing, &missing, &mut proof).await,
    }
    proof
}

/// Whether a name can be sent in a query as it is.
fn is_plain(name: &str) -> bool {
    let is_allowed = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    !name.is_empty() && name.bytes().all(is_allowed)
}

async fn ask_positions(
    api: &Api,
    category: Category,
    missing: &[Holding],
    listed: &mut Listed,
    proof: &mut Proof,
) {
    let mut by_symbol: BTreeMap<&str, Vec<&Holding>> = BTreeMap::new();
    for holding in missing {
        if let Holding::Contract { symbol, .. } = holding {
            if is_plain(symbol) {
                by_symbol.entry(symbol).or_default().push(holding);
            } else {
                proof.unaskable.insert(holding.clone());
            }
        }
    }
    for (symbol, holdings) in by_symbol.into_iter().take(MOST_QUESTIONS) {
        let query = format!("category={}&symbol={symbol}", category.name());
        match api.ask(&POSITIONS, &query).await {
            Ok(reply) => {
                let Some(rows) = reply.data.get("list").and_then(Value::as_array) else {
                    continue;
                };
                let answer = api.lookup(|lookup| positions(rows, Source::Load(category), lookup));
                judge_answer(answer, &holdings, listed, proof);
            }
            Err(ApiError::NoSymbol { .. }) => {
                proof.unaskable.extend(holdings.into_iter().cloned());
            }
            Err(problem) => log::debug!("[{}] {problem}", api.name),
        }
    }
}

async fn ask_funding(api: &Api, missing: &[Holding], listed: &mut Listed, proof: &mut Proof) {
    let mut asked = 0_usize;
    for holding in missing {
        let Holding::Funding(coin) = holding else {
            continue;
        };
        if !is_plain(coin) {
            proof.unaskable.insert(holding.clone());
            continue;
        }
        if asked >= MOST_QUESTIONS {
            break;
        }
        asked = asked.saturating_add(1);
        match api.ask(&FUNDING, &format!("coin={coin}")).await {
            Ok(reply) => {
                let Some(rows) = reply.data.as_array() else {
                    continue;
                };
                let answer = api.lookup(|lookup| funding(rows, reply.asked_ms, lookup));
                judge_answer(answer, &[holding], listed, proof);
            }
            Err(problem) => log::debug!("[{}] {problem}", api.name),
        }
    }
}

/// An answer about some holdings. One that it does not have, or has as closed, is gone.
fn judge_answer(answer: Listed, asked: &[&Holding], listed: &mut Listed, proof: &mut Proof) {
    if !answer.is_whole {
        return;
    }
    let mut there = BTreeMap::new();
    for row in answer.rows {
        if row.state != State::Closed {
            there.insert(row.holding.clone(), row);
        }
    }
    for holding in asked {
        match there.remove(*holding) {
            Some(row) => listed.rows.push(row),
            None => {
                proof.gone.insert((*holding).clone());
            }
        }
    }
}

async fn ask_loans(api: &Api, owing: &BTreeSet<Holding>, missing: &[Holding], proof: &mut Proof) {
    if !missing.iter().any(|holding| owing.contains(holding)) {
        return;
    }
    let debts = match api.ask(&LOANS, "").await {
        Ok(reply) => debts(&reply.data),
        Err(problem) => {
            log::debug!("[{}] {problem}", api.name);
            None
        }
    };
    let Some(debts) = debts else {
        return;
    };
    for holding in missing {
        let Holding::Trading(coin) = holding else {
            continue;
        };
        if owing.contains(holding) && !debts.contains(coin) {
            proof.gone.insert(holding.clone());
        }
    }
}

/// The coins that are owed. `None` if the answer is not understood.
fn debts(data: &Value) -> Option<BTreeSet<String>> {
    let coins = data.get("debtCoinList")?.as_array()?;
    let coin = |row: &Value| Some(row.get("coin")?.as_str()?.to_string());
    coins.iter().map(coin).collect()
}

/// What earlier loads have shown of holdings that are missing now.
#[derive(Debug, Default)]
pub(crate) struct Absence {
    /// Whole loads in a row that lack each.
    missed: BTreeMap<Holding, u32>,
    /// Coins that owed nothing in their last list. All others may owe something.
    free: BTreeSet<Holding>,
}

impl Absence {
    /// Remember what a list says about loans.
    pub(crate) fn note_loans(&mut self, loans: &[(Holding, bool)]) {
        for (coin, owes) in loans {
            if *owes || self.free.len() >= MOST_REMEMBERED {
                self.free.remove(coin);
            } else {
                self.free.insert(coin.clone());
            }
        }
    }

    pub(crate) fn question(&self, open: BTreeSet<Holding>) -> Question {
        let is_owing = |coin: &&Holding| {
            matches!(coin, Holding::Trading(_))
                && self.missed.contains_key(*coin)
                && !self.free.contains(*coin)
        };
        let owing = open.iter().filter(is_owing).cloned().collect();
        Question { open, owing }
    }

    /// Everything is loaded anew, so loads are not in a row any more.
    pub(crate) fn forget(&mut self) {
        self.missed.clear();
    }

    /// A load of `part` was whole or not, listed `listed` and lacks `missing`, which are open.
    /// Returns a row for each of those that is not proven to be gone; the others stay out of the
    /// load, which closes them.
    pub(crate) fn judge(
        &mut self,
        part: Part,
        is_whole: bool,
        listed: &[Row<Holding>],
        missing: BTreeSet<Holding>,
        proof: &Proof,
    ) -> Vec<Row<Holding>> {
        if !is_whole {
            self.missed.retain(|holding, _| holding.part() != part);
            return Vec::new();
        }
        for row in listed {
            self.missed.remove(&row.holding);
        }
        let mut unclear = Vec::new();
        for holding in missing {
            let count = self.missed.get(&holding).map_or(1, |n| n.saturating_add(1));
            if self.is_gone(&holding, count, proof) {
                self.missed.remove(&holding);
                continue;
            }
            if self.missed.len() < MOST_REMEMBERED {
                self.missed.insert(holding.clone(), count);
            }
            unclear.push(Row {
                holding,
                mark: None,
                state: State::Unclear,
            });
        }
        unclear
    }

    fn is_gone(&self, holding: &Holding, count: u32, proof: &Proof) -> bool {
        let is_proven = proof.gone.contains(holding);
        match holding {
            Holding::Contract { .. } | Holding::Funding(_) => {
                is_proven || (proof.unaskable.contains(holding) && count >= LOOKS)
            }
            Holding::Trading(_) => count >= LOOKS && (self.free.contains(holding) || is_proven),
            Holding::Total => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn coin(name: &str) -> Holding {
        Holding::Trading(name.into())
    }

    #[test]
    fn a_coin_is_gone_after_two_loads_if_it_owed_nothing() {
        let mut absence = Absence::default();
        absence.note_loans(&[(coin("A"), false), (coin("B"), true)]);
        let missing = BTreeSet::from([coin("A"), coin("B"), coin("C")]);
        let judge = |absence: &mut Absence, proof: &Proof| {
            absence.judge(Part::Trading, true, &[], missing.clone(), proof)
        };
        assert_eq!(judge(&mut absence, &Proof::default()).len(), 3);
        // B and C may owe something.
        assert_eq!(absence.question(missing.clone()).owing.len(), 2);
        assert_eq!(judge(&mut absence, &Proof::default()).len(), 2);
        let proof = Proof {
            gone: BTreeSet::from([coin("B")]),
            ..Proof::default()
        };
        let left = judge(&mut absence, &proof);
        assert!(!left.iter().any(|row| row.holding == coin("B")), "{left:?}");
        // An incomplete load breaks the row.
        absence.judge(Part::Trading, false, &[], missing.clone(), &proof);
        assert_eq!(judge(&mut absence, &Proof::default()).len(), 3);
    }

    #[test]
    fn a_position_needs_its_own_proof() {
        let position = Holding::Contract {
            category: Category::Usdt,
            symbol: "ACMEUSDT".into(),
            slot: hw_crypto_priv::Slot::Net,
            margin: hw_crypto_priv::Margin::Cross,
        };
        let part = position.part();
        let missing = BTreeSet::from([position.clone()]);
        let mut absence = Absence::default();
        for _ in 0..3 {
            let left = absence.judge(part, true, &[], missing.clone(), &Proof::default());
            assert_eq!(left.len(), 1);
        }
        let unaskable = Proof {
            unaskable: missing.clone(),
            ..Proof::default()
        };
        absence.forget();
        assert_eq!(
            absence
                .judge(part, true, &[], missing.clone(), &unaskable)
                .len(),
            1
        );
        assert_eq!(absence.judge(part, true, &[], missing, &unaskable).len(), 0);
    }

    #[test]
    fn only_a_list_of_loans_that_is_understood_counts() {
        let list = json!({"debtCoinList": [{"coin": "ACME", "debt": "1"}]});
        assert_eq!(debts(&list), Some(BTreeSet::from(["ACME".to_string()])));
        assert_eq!(debts(&json!({"debtCoinList": []})), Some(BTreeSet::new()));
        for bad in [
            json!({}),
            json!({"debtCoinList": null}),
            json!({"debtCoinList": [{}]}),
        ] {
            assert_eq!(debts(&bad), None, "{bad}");
        }
        assert!(is_plain("BTCUSD_CM"));
        assert!(!is_plain("$STC") && !is_plain("a&b") && !is_plain(""));
    }
}
