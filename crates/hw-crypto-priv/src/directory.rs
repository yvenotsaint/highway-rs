//! Whose account a login reads.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use hw_accounts::{Account, AccountMap, AccountsError, CodeDisplay, CodeType, UnknownCodes};
use thiserror::Error;

use crate::settings::Exchange;

/// Letters of owner and account together. More would leave less than 32 for an item.
const LONGEST_NAMES: usize = 25;

/// Why the accounts file cannot be used.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum DirectoryError {
    /// It cannot be read or has a mistake.
    #[error(transparent)]
    Accounts(#[from] AccountsError),
    /// Another adapter could have the same path.
    #[error("accounts file: the account {name} of {owner} must begin with {mark}")]
    WithoutMark {
        /// The client.
        owner: String,
        /// The account.
        name: String,
        /// How the accounts of this exchange begin.
        mark: &'static str,
    },
    /// Long items would not fit into a path.
    #[error("accounts file: {owner} and {name} together have more than {LONGEST_NAMES} letters")]
    TooLong {
        /// The client.
        owner: String,
        /// The account.
        name: String,
    },
}

/// Why nothing may be published for a login. It must stop.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ClaimError {
    /// The file lacks the account. `shown` is its shortened number, only the first time.
    #[error("the accounts file lacks the account of this key{}", .shown.as_ref()
        .map(|shown| format!(": {shown}")).unwrap_or_default())]
    Unknown {
        /// What may be written into the log.
        shown: Option<String>,
    },
    /// Two logins would write the same paths.
    #[error("the login {other} already reads this account")]
    Taken {
        /// The other login.
        other: String,
    },
    /// The key belonged to another account before.
    #[error("the key of this login now belongs to another account")]
    Changed,
}

/// The accounts of one program, and which login reads which.
///
/// The exchange tells the number of the account for each key. So a key in the wrong place cannot
/// show a client the data of another one.
#[derive(Debug)]
pub struct Directory {
    accounts: AccountMap,
    state: Mutex<State>,
}

struct State {
    /// The number of the account that each login reads.
    claimed: BTreeMap<String, String>,
    unknown: UnknownCodes,
}

/// Without the numbers.
impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State")
            .field("claimed", &self.claimed.len())
            .field("unknown", &self.unknown.count())
            .finish()
    }
}

impl Directory {
    /// Read the accounts file. Its codes are the numbers that the exchange itself gives to its
    /// accounts.
    ///
    /// # Errors
    /// If the file has any mistake, or a name that does not fit the exchange.
    pub fn load(path: &Path, exchange: &Exchange) -> Result<Self, DirectoryError> {
        let accounts = AccountMap::load_clients(path)?;
        for account in accounts.accounts() {
            check(account, exchange.account_mark)?;
        }
        let state = Mutex::new(State {
            claimed: BTreeMap::new(),
            unknown: UnknownCodes::new(CodeDisplay::Shortened),
        });
        Ok(Self { accounts, state })
    }

    /// The account with the number `code`, which the exchange has just told for the key of
    /// `login`. Ask on every connection. The account stays with this login until the program ends.
    ///
    /// # Errors
    /// If nothing may be published. The login must stop then.
    pub fn claim(&self, login: &str, code: &str) -> Result<&Account, ClaimError> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.claimed.get(login).is_some_and(|old| old != code) {
            return Err(ClaimError::Changed);
        }
        let Some(account) = self.accounts.find(CodeType::Client, code) else {
            let shown = state.unknown.record(CodeType::Client, code);
            return Err(ClaimError::Unknown { shown });
        };
        let mut others = state.claimed.iter();
        if let Some((other, _)) = others.find(|(other, taken)| *other != login && *taken == code) {
            let other = other.clone();
            return Err(ClaimError::Taken { other });
        }
        state.claimed.insert(login.to_string(), code.to_string());
        Ok(account)
    }

    /// How many accounts the file lacks, of those that the exchange has told.
    #[must_use]
    pub fn unknown_count(&self) -> usize {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.unknown.count()
    }
}

fn check(account: &Account, mark: &'static str) -> Result<(), DirectoryError> {
    let owner = account.owner().to_string();
    let name = account.name().to_string();
    if name.strip_prefix(mark).is_none_or(str::is_empty) {
        return Err(DirectoryError::WithoutMark { owner, name, mark });
    }
    if owner.len().saturating_add(name.len()) > LONGEST_NAMES {
        return Err(DirectoryError::TooLong { owner, name });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXCHANGE: Exchange = Exchange {
        name: "invented",
        account_mark: "IV_",
        regions: &["global"],
        has_passphrase: false,
        has_ed25519: false,
    };

    fn load(name: &str, accounts: &[(&str, &str, &str)]) -> Result<Directory, DirectoryError> {
        let file = format!("hw-directory-{name}-{}.toml", std::process::id());
        let path = std::env::temp_dir().join(file);
        let entry = |(code, owner, account): &(&str, &str, &str)| {
            format!(
                "[[account]]\ncode = \"{code}\"\nowner = \"{owner}\"\naccount = \"{account}\"\n"
            )
        };
        std::fs::write(&path, accounts.iter().map(entry).collect::<String>()).unwrap();
        let directory = Directory::load(&path, &EXCHANGE);
        std::fs::remove_file(&path).unwrap();
        directory
    }

    #[test]
    fn the_number_from_the_exchange_decides() {
        let accounts = [("700001", "C001", "IV_1"), ("700002", "C002", "iv_1")];
        let directory = load("claim", &accounts).unwrap();
        let first = directory.claim("a1", "700001").unwrap();
        assert_eq!((first.owner(), first.name()), ("C001", "IV_1"));
        // Again after a reconnect.
        assert!(directory.claim("a1", "700001").is_ok());

        let changed = directory.claim("a1", "700002");
        assert_eq!(changed.unwrap_err(), ClaimError::Changed);
        let taken = directory.claim("a2", "700001").unwrap_err();
        assert_eq!(taken, ClaimError::Taken { other: "a1".into() });
        assert_eq!(directory.claim("a2", "700002").unwrap().owner(), "C002");
    }

    #[test]
    fn an_unknown_number_is_counted_and_shown_once_and_short() {
        let directory = load("unknown", &[("700001", "C001", "IV_1")]).unwrap();
        let unknown = directory.claim("a1", "799942").unwrap_err();
        let text = "the accounts file lacks the account of this key";
        assert_eq!(unknown.to_string(), format!("{text}: ***42"));
        let again = directory.claim("a1", "799942").unwrap_err();
        assert_eq!(again.to_string(), text);
        assert_eq!(directory.unknown_count(), 1);
        let shown = format!("{directory:?}");
        assert!(!shown.contains("700001") && !shown.contains("799942"));
        // Not a claim: the right key can still come.
        assert!(directory.claim("a1", "700001").is_ok());
    }

    #[test]
    fn names_must_fit_the_exchange() {
        for bad in ["OK_1", "IV_", "IV1"] {
            let refused = load("mark", &[("1", "C001", bad)]).unwrap_err();
            let is_right = matches!(refused, DirectoryError::WithoutMark { .. });
            assert!(is_right, "{bad}: {refused}");
        }
        let owner = "C00100200300";
        let longest = load("length", &[("1", owner, "IV_1234567890")]).unwrap();
        let account = longest.claim("a1", "1").unwrap();
        assert!(account.path(&"X".repeat(32)).is_ok());
        let refused = load("length", &[("1", owner, "IV_12345678901")]).unwrap_err();
        assert!(matches!(refused, DirectoryError::TooLong { .. }));
        assert!(load("empty", &[]).is_err());
    }
}
