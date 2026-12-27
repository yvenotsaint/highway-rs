#![forbid(unsafe_code)]

//! Whether an instrument is traded: one meaning for all exchanges, and what the exchange lists
//! about it while an adapter runs.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use hw_types::keys::KEY_TRADINGSTATUS;
use hw_types::KeyId;
use log::{info, warn};
use tokio::sync::mpsc::{self, UnboundedReceiver};

/// How often an adapter asks for the list of instruments again.
pub const STATUS_INTERVAL: Duration = Duration::from_secs(60);

/// The same for an exchange that tells of a halt in its list only.
pub const FAST_STATUS_INTERVAL: Duration = Duration::from_secs(10);

/// The value of `TRADINGSTATUS`. The numbers are those of the FIX field `SecurityTradingStatus`
/// (326), which `hw-adapter-moex-fast` publishes too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradingStatus {
    /// Halted or restricted for a time: no order is accepted, or only some kinds.
    Halted,
    /// Every kind of order is accepted.
    Trading,
    /// Over for good: it expires, is settled or delivered, or is no longer listed.
    Closed,
    /// The exchange sent a state that the adapter does not know.
    Unknown,
    /// Listed, but trading has not begun.
    PreOpen,
}

impl TradingStatus {
    #[must_use]
    pub const fn code(self) -> i64 {
        match self {
            Self::Halted => 2,
            Self::Trading => 17,
            Self::Closed => 18,
            Self::Unknown => 20,
            Self::PreOpen => 21,
        }
    }

    /// The key and the value to publish.
    #[must_use]
    pub const fn pair(self) -> (KeyId, i64) {
        (KEY_TRADINGSTATUS, self.code())
    }
}

/// An instrument whose status is watched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watched {
    /// As in the list of the exchange.
    pub name: String,
    /// The number under which it is published.
    pub local_id: u32,
    /// What was published for it at the start.
    pub status: TradingStatus,
}

/// The status of every listed instrument by its name.
pub type Statuses = BTreeMap<String, TradingStatus>;

/// What the list says about the published instrument `local_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedStatus {
    pub local_id: u32,
    pub status: TradingStatus,
    /// Since the last answer. If not, a websocket may have said something newer meanwhile.
    pub is_new: bool,
}

/// One answer of the exchange.
pub type ListedStatuses = Vec<ListedStatus>;

/// Ask the exchange again and again, and send its answers. Ends with the receiver.
pub fn watch_statuses<F, A>(
    venue: &'static str,
    every: Duration,
    mut watched: Vec<Watched>,
    ask: F,
) -> UnboundedReceiver<ListedStatuses>
where
    F: Fn() -> A + Send + Sync + 'static,
    A: Future<Output = Result<Statuses>> + Send,
{
    let (sender, receiver) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut missing = Missing::new(every);
        loop {
            let next = async {
                tokio::time::sleep(every).await;
                ask().await
            };
            let answer = tokio::select! {
                // CANCEL-SAFE: the task ends when the answer loses.
                () = sender.closed() => return,
                answer = next => answer,
            };
            match answer {
                Ok(statuses) => {
                    let compared = compare(venue, &mut watched, &mut missing, &statuses);
                    if sender.send(compared).is_err() {
                        return;
                    }
                }
                Err(e) => warn!("[{venue}] no list of instruments: {e:#}"),
            }
        }
    });
    receiver
}

/// The instruments that were not in the last answers. That can be a fault of the exchange, so
/// they are over only when they stay away for [`STATUS_INTERVAL`].
#[derive(Debug)]
pub(crate) struct Missing {
    /// How many answers in a row were without an instrument, by its number.
    answers: BTreeMap<u32, u128>,
    /// So many mean that it is no longer listed.
    enough: u128,
}

impl Missing {
    /// For a list that is asked for `every` so often.
    pub(crate) fn new(every: Duration) -> Self {
        let every = every.as_millis().max(1);
        let intervals = STATUS_INTERVAL.as_millis().div_ceil(every);
        Self {
            answers: BTreeMap::new(),
            enough: intervals.saturating_add(1),
        }
    }

    /// Returns whether the instrument has been away for long enough.
    fn is_over(&mut self, local_id: u32) -> bool {
        let answers = self.answers.entry(local_id).or_default();
        *answers = answers.saturating_add(1);
        *answers >= self.enough
    }

    pub(crate) fn forget(&mut self, local_id: u32) {
        self.answers.remove(&local_id);
    }
}

/// What the list says about `watched`.
pub(crate) fn compare(
    venue: &str,
    watched: &mut [Watched],
    missing: &mut Missing,
    statuses: &Statuses,
) -> ListedStatuses {
    let mut answer = ListedStatuses::new();
    for entry in watched {
        let listed = statuses.get(&entry.name).copied();
        if listed.is_some() {
            missing.forget(entry.local_id);
        }
        if listed.is_none() && !missing.is_over(entry.local_id) {
            continue;
        }
        let status = listed.unwrap_or(TradingStatus::Closed);
        let is_new = status != entry.status;
        if is_new {
            info!("[{venue}] {}: {:?} -> {status:?}", entry.name, entry.status);
            entry.status = status;
        }
        answer.push(ListedStatus {
            local_id: entry.local_id,
            status,
            is_new,
        });
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};
    use TradingStatus::{Closed, Halted, Trading};

    fn watched(names: &[&str]) -> Vec<Watched> {
        let of = |(local_id, name): (u32, &&str)| Watched {
            name: (*name).to_owned(),
            local_id,
            status: Trading,
        };
        (1..).zip(names).map(of).collect()
    }

    fn answer(statuses: &[(&str, TradingStatus)]) -> Statuses {
        let of = |(name, status): &(&str, TradingStatus)| ((*name).to_owned(), *status);
        statuses.iter().map(of).collect()
    }

    #[test]
    fn the_codes_are_those_of_fix() {
        use TradingStatus::{PreOpen, Unknown};
        let codes = [Halted, Trading, Closed, Unknown, PreOpen].map(TradingStatus::code);
        assert_eq!(codes, [2, 17, 18, 20, 21]);
        assert_eq!(Halted.pair(), (KEY_TRADINGSTATUS, 2));
    }

    #[test]
    fn an_instrument_is_closed_once_it_is_missing_twice_in_a_row() {
        let mut watched = watched(&["A", "B"]);
        let mut missing = Missing::new(STATUS_INTERVAL);
        let both = answer(&[("A", Trading), ("B", Trading), ("NEW", Trading)]);
        let only_a = answer(&[("A", Trading)]);
        let mut after = |statuses: &Statuses| {
            let mut answer = compare("test", &mut watched, &mut missing, statuses);
            answer.retain(|listed| listed.is_new);
            let of = |listed: ListedStatus| (listed.local_id, listed.status);
            answer.into_iter().map(of).collect::<Vec<_>>()
        };
        assert_eq!(after(&both), []);
        assert_eq!(after(&only_a), []);
        assert_eq!(after(&both), []);
        assert_eq!(after(&only_a), []);
        assert_eq!(after(&only_a), [(2, Closed)]);
        assert_eq!(after(&only_a), []);
        assert_eq!(after(&both), [(2, Trading)]);
    }

    /// A list that comes more often does not make a fault of the exchange a delisting.
    #[test]
    fn a_missing_instrument_has_a_minute_to_come_back() {
        let mut watched = watched(&["A"]);
        let mut missing = Missing::new(FAST_STATUS_INTERVAL);
        let nothing = Statuses::new();
        for _ in 0..6 {
            let answer = compare("test", &mut watched, &mut missing, &nothing);
            assert_eq!(answer, []);
        }
        let answer = compare("test", &mut watched, &mut missing, &nothing);
        assert_eq!(answer[0].status, Closed);
    }

    #[tokio::test]
    async fn every_answer_says_what_is_new_and_an_error_is_none() {
        let asked = AtomicUsize::new(0);
        let every = Duration::from_millis(1);
        let mut received = watch_statuses("test", every, watched(&["A"]), move || {
            let number = asked.fetch_add(1, Ordering::Relaxed);
            async move {
                anyhow::ensure!(number != 1, "not now");
                let status = if number < 3 { Trading } else { Halted };
                Ok(answer(&[("A", status)]))
            }
        });
        for (status, is_new) in [
            (Trading, false),
            (Trading, false),
            (Halted, true),
            (Halted, false),
        ] {
            let expected = ListedStatus {
                local_id: 1,
                status,
                is_new,
            };
            assert_eq!(received.recv().await, Some(vec![expected]));
        }
    }
}
