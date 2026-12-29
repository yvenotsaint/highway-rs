//! The file and the accounts in it.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::Path;

use hw_types::account::OPERATOR;
use hw_types::{InstrumentPath, PathError};
use serde::Deserialize;
use toml::Spanned;

use crate::error::AccountsError;

/// What a code of the exchange stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CodeType {
    /// All of a client's holdings, in markets with one code for everything.
    Client,
    /// An account for money.
    Money,
    /// An account for securities.
    Securities,
}

/// What may be published of an account.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    /// Everything.
    #[default]
    Full,
    /// Money and limits, no positions. For a firm's own row, which adds up its clients.
    Limits,
}

/// Where the data of a code appears.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account {
    owner: String,
    name: String,
    scope: Scope,
}

impl Account {
    fn new(entry: &Entry) -> Result<Self, PathError> {
        let account = Self {
            owner: entry.owner.to_ascii_uppercase(),
            name: entry.account.to_ascii_uppercase(),
            scope: entry.scope,
        };
        account.path("A")?;
        Ok(account)
    }

    /// The client that the account belongs to, in upper case.
    #[must_use]
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// The name of the account, in upper case.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// What may be published.
    #[must_use]
    pub fn scope(&self) -> Scope {
        self.scope
    }

    /// The path of one item: `PRIV.<OWNER>.<ACCOUNT>.<ITEM>`.
    ///
    /// # Errors
    ///
    /// If `item` does not fit a path or makes it too long.
    pub fn path(&self, item: &str) -> Result<InstrumentPath, PathError> {
        InstrumentPath::parse(&format!("PRIV.{}.{}.{item}", self.owner, self.name))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    account: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    code: Spanned<String>,
    #[serde(rename = "type")]
    holds: Option<Holds>,
    owner: String,
    account: String,
    #[serde(default)]
    scope: Scope,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Holds {
    Money,
    Securities,
}

impl Entry {
    fn code_type(&self) -> CodeType {
        match self.holds {
            None => CodeType::Client,
            Some(Holds::Money) => CodeType::Money,
            Some(Holds::Securities) => CodeType::Securities,
        }
    }
}

/// The accounts of one login, by the codes of the exchange.
pub struct AccountMap {
    accounts: BTreeMap<CodeType, BTreeMap<String, Account>>,
}

impl AccountMap {
    /// Read the file of a market with one code per client. No entry may have a `type`.
    ///
    /// # Errors
    ///
    /// If the file cannot be read or has any mistake.
    pub fn load_clients(path: &Path) -> Result<Self, AccountsError> {
        Self::parse(&read(path)?, |code_type| match code_type {
            CodeType::Client => None,
            CodeType::Money | CodeType::Securities => Some("an entry without type"),
        })
    }

    /// Read the file of a market where money and securities have codes of their own. Every
    /// entry needs a `type`.
    ///
    /// # Errors
    ///
    /// If the file cannot be read or has any mistake.
    pub fn load_money_and_securities(path: &Path) -> Result<Self, AccountsError> {
        Self::parse(&read(path)?, |code_type| match code_type {
            CodeType::Money | CodeType::Securities => None,
            CodeType::Client => Some("type = \"money\" or type = \"securities\""),
        })
    }

    /// `expected_instead` says what an entry of the wrong type should have.
    fn parse(
        text: &str,
        expected_instead: fn(CodeType) -> Option<&'static str>,
    ) -> Result<Self, AccountsError> {
        let file: File = toml::from_str(text).map_err(|e| AccountsError::Syntax {
            line: line_at(text, e.span().map_or(0, |span| span.start)),
        })?;
        if file.account.is_empty() {
            return Err(AccountsError::Empty);
        }
        let mut accounts: BTreeMap<CodeType, BTreeMap<String, Account>> = BTreeMap::new();
        let mut code_lines = BTreeMap::new();
        let mut name_lines = BTreeMap::new();
        for entry in file.account {
            let line = line_at(text, entry.code.span().start);
            let code_type = entry.code_type();
            let code = entry.code.get_ref();
            if code.is_empty() || code.trim() != code {
                return Err(AccountsError::BadCode { line });
            }
            if let Some(expected) = expected_instead(code_type) {
                return Err(AccountsError::WrongType { line, expected });
            }
            let account = Account::new(&entry).map_err(|_| AccountsError::BadName { line })?;
            if account.owner == OPERATOR {
                return Err(AccountsError::ReservedOwner { line });
            }
            if let Some(first) = code_lines.insert((code_type, code.clone()), line) {
                let second = line;
                return Err(AccountsError::RepeatedCode { first, second });
            }
            // Compared as they appear in paths, where `c001` and `C001` are the same.
            let names = (code_type, account.owner.clone(), account.name.clone());
            if let Some(first) = name_lines.insert(names, line) {
                let second = line;
                return Err(AccountsError::SharedAccount { first, second });
            }
            let same_type = accounts.entry(code_type).or_default();
            same_type.insert(entry.code.into_inner(), account);
        }
        Ok(Self { accounts })
    }

    /// The account of a code, which must be exactly as in the file. `None` means that nothing
    /// may be published for it: see [`UnknownCodes`](crate::UnknownCodes).
    #[must_use]
    pub fn find(&self, code_type: CodeType, code: &str) -> Option<&Account> {
        self.accounts.get(&code_type)?.get(code)
    }

    /// All accounts, for further checks of the file at the start.
    pub fn accounts(&self) -> impl Iterator<Item = &Account> {
        self.accounts.values().flat_map(BTreeMap::values)
    }

    /// The number of codes.
    #[must_use]
    pub fn code_count(&self) -> usize {
        self.accounts.values().map(BTreeMap::len).sum()
    }
}

/// Without the codes, so that they cannot get into a log by accident.
impl fmt::Debug for AccountMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccountMap")
            .field("codes", &self.code_count())
            .finish()
    }
}

fn read(path: &Path) -> Result<String, AccountsError> {
    fs::read_to_string(path).map_err(|source| AccountsError::Read {
        path: path.to_path_buf(),
        source,
    })
}

/// The line, from 1, that has the byte at `offset`.
fn line_at(text: &str, offset: usize) -> usize {
    let before = text.as_bytes().iter().take(offset);
    before
        .filter(|&&byte| byte == b'\n')
        .count()
        .saturating_add(1)
}

#[cfg(test)]
mod tests;
