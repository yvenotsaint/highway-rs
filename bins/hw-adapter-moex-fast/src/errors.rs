//! Error messages for faults that can repeat with every packet.

use std::fmt::Display;

/// At most one message in this time.
const INTERVAL_NS: u64 = 10_000_000_000;

#[derive(Default)]
pub(crate) struct ErrorLog {
    /// When the last message was written.
    last_ns: Option<u64>,
    suppressed: u64,
}

impl ErrorLog {
    /// The line to write for `error`, or `None` if the last one was too recent. The next line
    /// says how many were left out.
    fn line(&mut self, now_ns: u64, error: impl Display) -> Option<String> {
        let too_recent = |last| now_ns.saturating_sub(last) < INTERVAL_NS;
        if self.last_ns.is_some_and(too_recent) {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.last_ns = Some(now_ns);
        let more = match std::mem::take(&mut self.suppressed) {
            0 => String::new(),
            n => format!(" ({n} more errors since the last message)"),
        };
        Some(format!("[hw-adapter-moex-fast] {error}{more}"))
    }

    pub(crate) fn write(&mut self, now_ns: u64, error: impl Display) {
        if let Some(line) = self.line(now_ns, error) {
            eprintln!("{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_errors_are_counted_and_not_written() {
        let mut log = ErrorLog::default();
        let start = 1_000 * INTERVAL_NS;
        let first = log.line(start, "bad packet").unwrap();
        assert!(first.ends_with("bad packet"));
        for i in 1..=500 {
            assert_eq!(log.line(start + i, "bad packet"), None);
        }
        let later = log.line(start + INTERVAL_NS, "bad packet").unwrap();
        assert!(later.contains("500 more errors"), "{later}");
        assert!(!log
            .line(start + 2 * INTERVAL_NS, "x")
            .unwrap()
            .contains("more"));
    }
}
