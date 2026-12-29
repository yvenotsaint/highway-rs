//! Texts that must not get into a log.

use std::fmt;

use serde::Deserialize;
use zeroize::Zeroizing;

/// A key, a secret or a passphrase. It has no `Display`, and is overwritten when dropped.
///
/// Copies that libraries make for themselves, such as the file parser and the HTTP client, are
/// not overwritten.
#[derive(Clone, Deserialize)]
#[serde(from = "String")]
pub struct Secret(Zeroizing<String>);

impl Secret {
    /// The text itself. Only for signing and for the request to the exchange.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether it can be sent as it is. A line break or a space at an end is a mistake of copying.
    pub(crate) fn is_clean(&self) -> bool {
        let text = self.expose();
        let is_printable = |byte: u8| byte == b' ' || byte.is_ascii_graphic();
        !text.is_empty() && text.trim() == text && text.bytes().all(is_printable)
    }
}

impl From<String> for Secret {
    fn from(text: String) -> Self {
        Self(Zeroizing::new(text))
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_nothing_and_mistakes_of_copying_are_found() {
        let secret = |text: &str| Secret::from(text.to_string());
        assert_eq!(format!("{:?}", secret("INVENTED")), "***");
        assert!(secret("INVENTED pass phrase!").is_clean());
        for bad in ["", " A", "A ", "A\n", "A\nB", "A\u{e9}"] {
            assert!(!secret(bad).is_clean(), "{bad:?}");
        }
    }
}
