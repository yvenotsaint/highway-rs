//! The record `PRIV.<OWNER>.<ACCOUNT>.ACCOUNT`, which says how far an account can be relied on.
//!
//! An adapter sends it before and after the holdings that change. Its `UPDATE_NO` is odd in
//! between, so a client can tell when all holdings are from one moment.

use crate::is_private_path;

/// The owner of the adapters' own records. No client can have this name.
pub const OPERATOR: &str = "OPS";

/// The values of `STATUS` in the record.
pub mod account_status {
    /// The holdings are being loaded.
    pub const LOADING: i64 = 1;
    /// Every holding is up to date.
    pub const COMPLETE: i64 = 2;
    /// A holding is stale, or could not be published.
    pub const INCOMPLETE: i64 = 3;
}

/// `PRIV.<OWNER>.<ACCOUNT>` of the path of a holding. The adapters' own records are none.
#[must_use]
pub fn account_of(path: &str) -> Option<&str> {
    let (account, item) = path.rsplit_once('.')?;
    let is_holding = is_private_path(path) && account.split('.').count() == 3;
    let is_operators = account.split('.').nth(1) == Some(OPERATOR);
    (is_holding && !is_operators && item != "ACCOUNT").then_some(account)
}

/// The path of the record of an account, from [`account_of`].
#[must_use]
pub fn account_record(account: &str) -> String {
    format!("{account}.ACCOUNT")
}

/// The path of an adapter's own record, for operators.
#[must_use]
pub fn feed_record(source_id: u16) -> String {
    format!("PRIV.{OPERATOR}.SOURCE_{source_id}.FEED")
}

/// What `hw-core` has of a holding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shown {
    /// Up to date.
    Live,
    Stale,
}

/// The holdings and the update number of one account.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountUpdate {
    number: i64,
    is_open: bool,
    live: i64,
    stale: i64,
}

impl AccountUpdate {
    /// Holdings are about to change. Returns the odd number to send before them, or `None` if
    /// an update is open already.
    pub fn begin(&mut self) -> Option<i64> {
        if self.is_open {
            return None;
        }
        self.is_open = true;
        let next = self.number.wrapping_add(1);
        self.number = next | 1;
        Some(self.number)
    }

    /// All holdings have been sent. Returns the even number to send after them, or `None` if
    /// no update is open.
    pub fn end(&mut self) -> Option<i64> {
        if !self.is_open {
            return None;
        }
        self.is_open = false;
        self.number = self.number.wrapping_add(1);
        Some(self.number)
    }

    /// The update cannot be finished. The number stays odd.
    pub fn interrupt(&mut self) {
        self.is_open = false;
    }

    /// `hw-core` has lost everything.
    pub fn forget(&mut self) {
        self.is_open = false;
        self.live = 0;
        self.stale = 0;
    }

    /// A holding was sent. `None` stands for one that `hw-core` does not have, or has as
    /// deleted.
    pub fn recount(&mut self, before: Option<Shown>, after: Option<Shown>) {
        for (shown, change) in [(before, -1), (after, 1)] {
            let count = match shown {
                Some(Shown::Live) => &mut self.live,
                Some(Shown::Stale) => &mut self.stale,
                None => continue,
            };
            *count = count.saturating_add(change);
        }
    }

    /// Holdings that are up to date, also those with an amount of 0.
    #[must_use]
    pub fn live(&self) -> i64 {
        self.live
    }

    #[must_use]
    pub fn has_stale(&self) -> bool {
        self.stale > 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_holdings_belong_to_an_account() {
        assert_eq!(account_of("PRIV.C001.A1.POS_X"), Some("PRIV.C001.A1"));
        let record = account_record("PRIV.C001.A1");
        let feed = feed_record(7);
        for other in ["MOEX.TQBR.X", "PRIV.DESK.CASH", "PRIV", &record, &feed] {
            assert_eq!(account_of(other), None, "{other}");
        }
        assert!(crate::InstrumentPath::parse(&feed_record(u16::MAX)).is_ok());
    }

    #[test]
    fn the_number_is_odd_during_an_update_and_never_goes_back() {
        let mut update = AccountUpdate::default();
        assert_eq!((update.begin(), update.begin()), (Some(1), None));
        assert_eq!((update.end(), update.end()), (Some(2), None));
        assert_eq!(update.begin(), Some(3));
        update.interrupt();
        assert_eq!(update.end(), None);
        assert_eq!((update.begin(), update.end()), (Some(5), Some(6)));
    }

    #[test]
    fn holdings_are_counted_by_what_the_hub_has() {
        let mut update = AccountUpdate::default();
        update.recount(None, Some(Shown::Live));
        update.recount(None, Some(Shown::Live));
        update.recount(Some(Shown::Live), Some(Shown::Stale));
        assert_eq!((update.live(), update.has_stale()), (1, true));
        update.recount(Some(Shown::Stale), None);
        assert_eq!((update.live(), update.has_stale()), (1, false));
        update.forget();
        assert_eq!(update.live(), 0);
    }
}
