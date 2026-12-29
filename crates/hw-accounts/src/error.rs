//! What can be wrong with the file.

use std::io;
use std::path::PathBuf;

use hw_types::account::OPERATOR;
use thiserror::Error;

/// Why the file cannot be used. No text contains a code.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AccountsError {
    /// The file is missing or cannot be read.
    #[error("cannot read the accounts file {}", path.display())]
    Read {
        /// The file.
        path: PathBuf,
        /// What the system reports.
        source: io::Error,
    },
    /// The file is not TOML, or a field is missing, unknown or not a text.
    ///
    /// The cause is left out on purpose: the messages of the parser quote the file.
    #[error(
        "accounts file, line {line}: not readable; an [[account]] has the texts code, owner \
         and account, and optionally type (\"money\" or \"securities\") and scope (\"full\" or \
         \"limits\")"
    )]
    Syntax {
        /// Where the parser stopped. 1 if it does not say.
        line: usize,
    },
    /// The file has no account.
    #[error("the accounts file has no [[account]]")]
    Empty,
    /// A code is empty or has spaces around it. The exchange sends no such codes.
    #[error("accounts file, line {line}: the code is empty or has spaces around it")]
    BadCode {
        /// The line of the code.
        line: usize,
    },
    /// The type is missing although this market needs it, or the other way round.
    #[error("accounts file, line {line}: this adapter needs {expected}")]
    WrongType {
        /// The line of the code.
        line: usize,
        /// What the entry should have.
        expected: &'static str,
    },
    /// The names do not fit a path.
    #[error(
        "accounts file, line {line}: owner must have 2 to 12 and account 1 to 16 letters, \
         digits or _"
    )]
    BadName {
        /// The line of the code.
        line: usize,
    },
    /// The owner has the name of the adapters' own records.
    #[error("accounts file, line {line}: the owner {OPERATOR} is reserved for the adapters")]
    ReservedOwner {
        /// The line of the code.
        line: usize,
    },
    /// A code is there twice.
    #[error("accounts file, lines {first} and {second}: the same code twice")]
    RepeatedCode {
        /// The line of the earlier code.
        first: usize,
        /// The line of the later code.
        second: usize,
    },
    /// Two codes would overwrite each other's values.
    #[error("accounts file, lines {first} and {second}: two codes for the same owner and account")]
    SharedAccount {
        /// The line of the earlier code.
        first: usize,
        /// The line of the later code.
        second: usize,
    },
}
