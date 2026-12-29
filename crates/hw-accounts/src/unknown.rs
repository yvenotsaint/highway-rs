//! Codes that the exchange sends and the file lacks.

use std::collections::BTreeSet;

use crate::accounts::CodeType;

/// How a code appears in the log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CodeDisplay {
    /// Only the last two characters, and none of a short code.
    #[default]
    Shortened,
    /// The whole code. Only for finding out what the file lacks.
    Full,
}

/// Counts the codes that the file lacks. Their data must not be published.
pub struct UnknownCodes {
    display: CodeDisplay,
    seen: BTreeSet<(CodeType, String)>,
}

impl UnknownCodes {
    /// None so far.
    #[must_use]
    pub fn new(display: CodeDisplay) -> Self {
        Self {
            display,
            seen: BTreeSet::new(),
        }
    }

    /// Remember a code. Returns what to write into the log if it is new, so that a code in
    /// thousands of rows is logged once.
    #[must_use]
    pub fn record(&mut self, code_type: CodeType, code: &str) -> Option<String> {
        let is_new = self.seen.insert((code_type, code.to_string()));
        is_new.then(|| match self.display {
            CodeDisplay::Shortened => shorten(code),
            // Escaped, so that spaces and control characters show.
            CodeDisplay::Full => format!("{code:?}"),
        })
    }

    /// The number of different codes.
    #[must_use]
    pub fn count(&self) -> usize {
        self.seen.len()
    }
}

/// The end tells the clients of a firm apart, the start is often the same.
fn shorten(code: &str) -> String {
    const SHOWN: usize = 2;
    const SHORTEST: usize = 5;
    let length = code.chars().count();
    if length < SHORTEST {
        return "***".to_string();
    }
    let end = code.chars().skip(length.saturating_sub(SHOWN));
    format!("***{}", end.collect::<String>().escape_debug())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_code_is_reported_once_and_shortened() {
        let mut unknown = UnknownCodes::new(CodeDisplay::default());
        let mut record = |code_type, code| unknown.record(code_type, code);
        assert_eq!(record(CodeType::Money, "XY-0042").as_deref(), Some("***42"));
        assert_eq!(record(CodeType::Money, "XY-0042"), None);
        assert!(record(CodeType::Securities, "XY-0042").is_some());
        for short in ["", "7", "AB01", "\u{416}\u{416}\u{416}\u{416}"] {
            assert_eq!(record(CodeType::Client, short).as_deref(), Some("***"));
        }
        assert_eq!(
            record(CodeType::Client, "AB00\u{416}\n").as_deref(),
            Some("***\u{416}\\n")
        );
        assert_eq!(unknown.count(), 7);
    }

    #[test]
    fn a_whole_code_shows_only_on_request() {
        let mut unknown = UnknownCodes::new(CodeDisplay::Full);
        let text = unknown.record(CodeType::Client, "ab001 ");
        assert_eq!(text.as_deref(), Some("\"ab001 \""));
    }
}
