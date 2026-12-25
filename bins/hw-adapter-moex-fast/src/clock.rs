//! The local time.

use std::time::{SystemTime, UNIX_EPOCH};

/// Nanoseconds since 1970, for the records and heartbeats that `hw-core` gets.
pub(crate) fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}
