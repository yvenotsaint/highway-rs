//! Simple Earn. It lists positions, several of which can be of one coin, in pages.

use std::collections::{BTreeMap, BTreeSet};

use hw_crypto_priv::{BadNumber, State};
use hw_types::keys::{KEY_CASH_BLOCKED, KEY_CASH_CURRENT};
use serde_json::Value;

use super::{code, list, need, open, Listed, Places};
use crate::holding::{Holding, Part};

/// Pages of one load: far more positions than an account has.
pub(crate) const MAX_PAGES: u32 = 20;

/// The pages of one load.
pub(crate) struct Pages {
    part: Part,
    rows: Vec<Value>,
    /// The total of the first page.
    total: Option<u64>,
    /// Whether every page was understood and told this total.
    is_steady: bool,
    /// The positions that have been listed, where they have a number.
    ids: BTreeSet<String>,
}

impl Pages {
    pub(crate) fn new(part: Part) -> Self {
        Self {
            part,
            rows: Vec::new(),
            total: None,
            is_steady: true,
            ids: BTreeSet::new(),
        }
    }

    /// Take a page. Returns whether another one is wanted.
    pub(crate) fn add(&mut self, body: &Value) -> bool {
        let total = body.get("total").and_then(Value::as_u64);
        let (Some(total), Some(rows)) = (total, list(body, Some("rows"))) else {
            self.is_steady = false;
            return false;
        };
        self.is_steady &= *self.total.get_or_insert(total) == total;
        for row in rows {
            // A position that moves between two pages is listed twice.
            let id = row.get(self.id_name()).map(Value::to_string);
            self.is_steady &= id.is_none_or(|id| self.ids.insert(id));
        }
        self.rows.extend_from_slice(rows);
        !rows.is_empty() && self.count() < total
    }

    fn id_name(&self) -> &'static str {
        if self.part == Part::EarnLocked {
            "positionId"
        } else {
            "productId"
        }
    }

    fn count(&self) -> u64 {
        u64::try_from(self.rows.len()).unwrap_or(u64::MAX)
    }

    /// One holding for each coin: the sum of its positions.
    pub(crate) fn read(&self, places: Places<'_>) -> Listed {
        let tag = if self.part == Part::EarnLocked {
            "amount"
        } else {
            "totalAmount"
        };
        let mut listed = Listed::new(self.part);
        if !self.is_steady || self.total != Some(self.count()) {
            listed.gap("earn: the pages do not fit together; nothing of them is used");
            listed.is_torn = true;
            return listed;
        }
        let mut sums: BTreeMap<&str, Result<i64, BadNumber>> = BTreeMap::new();
        for row in &self.rows {
            let Some(coin) = code(row, "asset") else {
                listed.gap("earn: a position of an unknown coin");
                continue;
            };
            let sum = sums.entry(coin).or_insert(Ok(0));
            let amount = need(row, tag, places(coin));
            *sum = sum.and_then(|sum| sum.checked_add(amount?).ok_or(BadNumber));
        }
        for (coin, sum) in sums {
            let holding = Holding::Coin {
                part: self.part,
                coin: coin.to_string(),
            };
            listed.push(holding, self.state(sum, places(coin)));
        }
        listed
    }

    fn state(&self, sum: Result<i64, BadNumber>, money: u8) -> State {
        let Ok(sum) = sum else {
            return State::Unclear;
        };
        if sum == 0 {
            return State::Closed;
        }
        let mut fields = vec![(KEY_CASH_CURRENT, Ok(Some(sum)))];
        // What is locked for a term cannot be moved.
        if self.part == Part::EarnLocked {
            fields.push((KEY_CASH_BLOCKED, Ok(Some(sum))));
        }
        open(money, fields)
    }
}
