//! The time of the exchange.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use hw_crypto::now_ns;
use thiserror::Error;
use tokio::time::Instant;

/// The error of a measurement is at most half of this, and the strictest exchange refuses a
/// request that is one second ahead of its own time.
const LONGEST_ROUND_TRIP: Duration = Duration::from_secs(1);
/// 2020 and 2100, in milliseconds. A time in seconds or microseconds is outside.
const PLAUSIBLE_MS: std::ops::Range<u64> = 1_577_836_800_000..4_102_444_800_000;

/// Why there is no time of the exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ClockError {
    /// Nothing has been measured yet.
    #[error("the time of the exchange is not known yet")]
    NotMeasured,
    /// The answer took so long that the time in it says little. The first request of a
    /// connection takes longer, so another one can help.
    #[error("the exchange took {} ms to tell its time", .0.as_millis())]
    TooSlow(Duration),
    /// The number is no time in milliseconds of this century.
    #[error("the exchange sent a time that cannot be right")]
    Implausible,
}

/// The time of the exchange when an answer came.
#[derive(Clone, Copy)]
struct Measured {
    exchange_ms: u64,
    at: Instant,
}

/// The time of the exchange, carried on with a clock that never jumps. So a correction of the
/// computer's own clock does no harm, and is not needed.
#[derive(Default)]
pub struct ExchangeClock {
    last: Mutex<Option<Measured>>,
}

impl ExchangeClock {
    /// Take the time `exchange_ms` from an answer. `sent` and `received` are those of its
    /// [`Answer`](crate::Answer). Returns by how many milliseconds the computer's clock is ahead,
    /// for a warning.
    ///
    /// # Errors
    /// If the measurement is of no use. The one before it stays.
    pub fn set(
        &self,
        exchange_ms: u64,
        sent: Instant,
        received: Instant,
    ) -> Result<i64, ClockError> {
        if !PLAUSIBLE_MS.contains(&exchange_ms) {
            return Err(ClockError::Implausible);
        }
        let round_trip = received.saturating_duration_since(sent);
        if round_trip > LONGEST_ROUND_TRIP {
            return Err(ClockError::TooSlow(round_trip));
        }
        let half = round_trip.checked_div(2).unwrap_or_default();
        let measured = Measured {
            exchange_ms: exchange_ms.saturating_add(milliseconds(half)),
            at: received,
        };
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(measured);
        let own_ms = Duration::from_nanos(now_ns());
        Ok(difference(milliseconds(own_ms), after(measured)))
    }

    /// The time of the exchange in milliseconds since 1970.
    ///
    /// # Errors
    /// Before the first measurement.
    pub fn now_ms(&self) -> Result<u64, ClockError> {
        let last = *self.last.lock().unwrap_or_else(PoisonError::into_inner);
        last.map(after).ok_or(ClockError::NotMeasured)
    }
}

/// The time of the exchange now, if it was `measured`.
fn after(measured: Measured) -> u64 {
    let since = milliseconds(measured.at.elapsed());
    measured.exchange_ms.saturating_add(since)
}

fn milliseconds(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn difference(a: u64, b: u64) -> i64 {
    let size = i64::try_from(a.abs_diff(b)).unwrap_or(i64::MAX);
    if a < b {
        size.saturating_neg()
    } else {
        size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOON: u64 = 1_798_545_600_000;

    fn ms(milliseconds: u64) -> Duration {
        Duration::from_millis(milliseconds)
    }

    #[tokio::test(start_paused = true)]
    async fn the_time_goes_on_from_the_middle_of_the_round_trip() {
        let clock = ExchangeClock::default();
        assert_eq!(clock.now_ms(), Err(ClockError::NotMeasured));
        let sent = Instant::now();
        tokio::time::advance(ms(200)).await;
        clock.set(NOON, sent, Instant::now()).unwrap();
        assert_eq!(clock.now_ms(), Ok(NOON + 100));
        tokio::time::advance(ms(5_000)).await;
        assert_eq!(clock.now_ms(), Ok(NOON + 5_100));
    }

    #[tokio::test(start_paused = true)]
    async fn a_useless_measurement_changes_nothing() {
        let clock = ExchangeClock::default();
        let sent = Instant::now();
        clock.set(NOON, sent, sent).unwrap();
        for wrong in [0, NOON / 1_000, NOON * 1_000] {
            let set = clock.set(wrong, sent, sent);
            assert_eq!(set, Err(ClockError::Implausible), "{wrong}");
        }
        let late = sent + ms(1_001);
        let set = clock.set(NOON + 9_000, sent, late);
        assert_eq!(set, Err(ClockError::TooSlow(ms(1_001))));
        assert_eq!(clock.now_ms(), Ok(NOON));
    }

    #[tokio::test]
    async fn a_wrong_clock_of_the_computer_is_reported_and_not_used() {
        let clock = ExchangeClock::default();
        let now = Instant::now();
        let exchange_ms = now_ns() / 1_000_000 - 10_000;
        let ahead = clock.set(exchange_ms, now, now).unwrap();
        assert!((10_000..11_000).contains(&ahead), "{ahead}");
        assert!(clock.now_ms().unwrap() < exchange_ms + 1_000);
        assert_eq!(difference(3, 5), -2);
    }
}
