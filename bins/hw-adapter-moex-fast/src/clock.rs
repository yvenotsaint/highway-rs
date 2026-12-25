//! The local time.

use std::sync::LazyLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Nanoseconds since 1970, for the records and heartbeats that `hw-core` gets.
pub(crate) fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

static START: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Nanoseconds since the first call, to measure how long something takes. Unlike
/// [`now_ns`], this time does not jump when the clock of the host is set.
pub(crate) fn monotonic_ns() -> u64 {
    u64::try_from(START.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fault in an earlier version: the wait for the other line used the time of day. When the
    /// clock was set back, packets were held for that much longer.
    #[test]
    fn waits_do_not_depend_on_the_time_of_day() {
        let started = monotonic_ns();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let waited = monotonic_ns() - started;
        assert!(waited >= 2_000_000);
        // Not a time since 1970: this process has not run for a year.
        assert!(monotonic_ns() < 31_536_000_000_000_000);
    }
}
