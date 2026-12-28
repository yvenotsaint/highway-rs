#![forbid(unsafe_code)]

//! What can go wrong between this program, the library and the server.

use thiserror::Error;

/// Result codes of the library. Zero and above is success.
pub mod code {
    pub const CONFIG: i32 = -1;
    pub const LOG_FILE: i32 = -3;
    /// The trading system refused. The reply holds its text.
    pub const TRADING_SYSTEM: i32 = -8;
    pub const BAD_ARGUMENT: i32 = -17;
    /// The exchange has rejected a transaction.
    pub const REJECTED: i32 = -18;
    pub const WRONG_VERSION: i32 = -21;
    pub const LOGIN: i32 = -30;
    pub const NOT_IMPLEMENTED: i32 = -34;
    pub const BAD_INTERFACE: i32 = -36;
}

/// The name of the login in [`Error::Call`].
pub(crate) const CONNECT: &str = "connect";

/// Words in a refusal that point to the login itself.
const LOGIN_WORDS: [&str; 4] = ["password", "blocked", "locked", "expired"];

#[derive(Debug, Error)]
pub enum Error {
    #[error("cannot load the library: {0}")]
    Load(String),
    /// A call that the library answered with an error code.
    #[error("{call} failed with code {code}: {text}")]
    Call {
        call: &'static str,
        code: i32,
        text: String,
    },
    #[error("{0} succeeded but gave no valid reply")]
    NoReply(&'static str),
    #[error("an earlier refresh was left half prepared; the connection cannot be used")]
    Unusable,
    #[error("{0}")]
    Params(String),
    #[error(transparent)]
    Decode(#[from] DecodeError),
}

impl Error {
    /// Whether connecting again is of no use, or even harmful, before an operator has changed
    /// something. Repeating a refused login can lock the account.
    #[must_use]
    pub fn needs_operator(&self) -> bool {
        match self {
            Self::Load(_) | Self::Params(_) => true,
            Self::Call { call, code, text } => {
                is_final(*code) || (*call == CONNECT && mentions_login(text))
            }
            Self::NoReply(_) | Self::Unusable | Self::Decode(_) => false,
        }
    }
}

/// Why a password was not, or perhaps not, changed.
#[derive(Debug, Error)]
pub enum PasswordError {
    /// The old password still counts.
    #[error("the password was not changed: {0}")]
    NotChanged(#[source] Error),
    /// The request was sent, but there is no clear answer. Either password may count now.
    #[error("it is not known whether the password was changed: {0}")]
    Unknown(#[source] Error),
}

impl PasswordError {
    /// Sort the result of a request that was sent.
    pub(crate) fn after_sending(error: Error) -> Self {
        let is_refusal = matches!(
            &error,
            Error::Call {
                code: code::TRADING_SYSTEM
                    | code::BAD_ARGUMENT
                    | code::REJECTED
                    | code::NOT_IMPLEMENTED,
                ..
            }
        );
        if is_refusal {
            Self::NotChanged(error)
        } else {
            Self::Unknown(error)
        }
    }
}

fn is_final(code: i32) -> bool {
    matches!(
        code,
        code::CONFIG
            | code::LOG_FILE
            | code::BAD_ARGUMENT
            | code::WRONG_VERSION
            | code::LOGIN
            | code::NOT_IMPLEMENTED
            | code::BAD_INTERFACE
    )
}

fn mentions_login(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    LOGIN_WORDS.iter().any(|word| text.contains(word))
}

/// Readable form of a message of the library or the server, which may be in Windows-1251.
pub(crate) fn readable(message: &[u8]) -> String {
    let text: String = message.iter().map(|byte| character(*byte)).collect();
    text.trim().to_string()
}

fn character(byte: u8) -> char {
    match byte {
        b' '..=b'~' => char::from(byte),
        // The Russian letters without their two special cases.
        0xC0..=0xFF => u32::from(byte)
            .checked_add(0x0350)
            .and_then(char::from_u32)
            .unwrap_or('?'),
        0xA8 => '\u{401}',
        0xB8 => '\u{451}',
        0..=0x1F | 0x7F => ' ',
        _ => '?',
    }
}

/// A reply that does not have the promised form.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("bad reply at byte {offset}: {problem}")]
pub struct DecodeError {
    pub offset: usize,
    pub problem: &'static str,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(code: i32, text: &str) -> bool {
        let text = text.to_string();
        let call = CONNECT;
        Error::Call { call, code, text }.needs_operator()
    }

    #[test]
    fn messages_in_the_russian_code_page_are_readable() {
        assert_eq!(readable(b"(1) \xCD\xE5\xF2\0"), "(1) \u{41d}\u{435}\u{442}");
    }

    #[test]
    fn a_refused_login_is_final_and_a_lost_server_is_not() {
        assert!(refused(code::LOGIN, "login refused"));
        assert!(refused(code::TRADING_SYSTEM, "(207) Invalid PASSWORD"));
        assert!(refused(code::TRADING_SYSTEM, "User is blocked"));
        for lost in [-2, -5, -6, -7, code::TRADING_SYSTEM, -19, -20, -31] {
            assert!(!refused(lost, "not available"), "{lost}");
        }
    }
}
