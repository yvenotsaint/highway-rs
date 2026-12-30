//! The stream of the spot wallet as the session sees it: when to start it, what it has proved, and
//! what it has lost.

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::time::Instant;

use super::{later, Pace};
use crate::api::listen::Product;
use crate::api::Api;
use crate::stream::{End, News, Stream};

/// What one stream is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Feed {
    Spot,
    Key(Product),
}

pub(super) struct Follow {
    pace: &'static Pace,
    feed: Feed,
    stream: Option<Stream>,
    /// Since when it has been ready.
    ready: Option<Instant>,
    /// When the last load was asked for.
    loaded: Option<Instant>,
    /// When to start the next one, and the wait after that.
    due: Instant,
    wait: Duration,
    /// The key has to be checked again before the next one.
    is_unchecked: bool,
    /// When to load what an event could not tell.
    trigger: Option<Instant>,
    /// When events last caused a load.
    last_event_load: Option<Instant>,
    /// What was last logged, so that it is not repeated.
    ended: Option<End>,
}

impl Follow {
    pub(super) fn new(pace: &'static Pace, feed: Feed) -> Self {
        let [first, ..] = pace.stream_retry;
        Self {
            pace,
            feed,
            stream: None,
            ready: None,
            loaded: None,
            due: Instant::now(),
            wait: first,
            is_unchecked: false,
            trigger: None,
            last_event_load: None,
            ended: None,
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        self.ready.is_some()
    }

    /// Start it if that is due.
    pub(super) fn start(&mut self, api: &Arc<Api>) {
        if self.stream.is_none() && !self.is_unchecked && self.due <= Instant::now() {
            let (api, silence) = (Arc::clone(api), self.pace.silence);
            self.stream = Some(match self.feed {
                Feed::Spot => Stream::start(api, silence),
                Feed::Key(product) => Stream::with_key(api, product, silence, self.pace.renew),
            });
        }
    }

    /// Never ready without a stream.
    pub(super) fn poll_next(&mut self, context: &mut Context<'_>) -> Poll<Option<News>> {
        match &mut self.stream {
            Some(stream) => stream.poll_next(context),
            None => Poll::Pending,
        }
    }

    pub(super) fn ready(&mut self) {
        self.ready = Some(Instant::now());
        self.loaded = None;
    }

    pub(super) fn has_checked(&mut self) {
        self.is_unchecked = false;
    }

    /// Something has changed that only a load can tell, after a moment for the matching event.
    pub(super) fn changed(&mut self) {
        let at = later(Instant::now(), self.pace.settle);
        self.trigger.get_or_insert(at);
    }

    /// Whether it is time to load for a change: not before `bound` has passed since the last
    /// one. An event during that wait stays, so that one load follows at its end.
    pub(super) fn take_trigger(&mut self, bound: Duration) -> bool {
        let now = Instant::now();
        let is_free = |last: Instant| later(last, bound) <= now;
        let is_due =
            self.trigger.is_some_and(|at| at <= now) && self.last_event_load.is_none_or(is_free);
        if is_due {
            self.trigger = None;
            self.last_event_load = Some(now);
        }
        is_due
    }

    /// A load that was asked for at `asked` had other balances than before, or not. Whether the
    /// stream must have lost something: it has followed since before the load before it.
    pub(super) fn has_lost(&mut self, asked: Instant, is_different: bool) -> bool {
        let Some(ready) = self.ready else {
            return false;
        };
        let was_followed = self.loaded.is_some_and(|before| before > ready);
        self.loaded = Some(asked);
        was_followed && is_different
    }

    /// The connection is of no use any more. Returns it if that is news for the log.
    pub(super) fn end(&mut self, end: End) -> Option<End> {
        let lasted = self.ready.take().map(|since| since.elapsed());
        self.stream = None;
        let [first, longest, refused] = self.pace.stream_retry;
        if lasted.is_some_and(|lasted| lasted >= longest) {
            self.wait = first;
            self.ended = None;
        }
        let wait = match &end {
            End::Lost(_) => spread(self.wait),
            End::Refused(_) => refused,
        };
        self.due = later(Instant::now(), wait);
        self.wait = self.wait.saturating_mul(2).min(longest);
        // Binance takes the streams of the spot wallet and the key of the account together.
        self.is_unchecked = self.feed == Feed::Spot;
        let is_news = self.ended.as_ref() != Some(&end);
        self.ended = Some(end.clone());
        is_news.then_some(end)
    }

    /// A check has failed: nothing more is asked of Binance until one succeeds.
    pub(super) fn halt(&mut self) {
        self.stop();
        self.is_unchecked = true;
    }

    /// The key is not trusted, or the account is loaded anew.
    pub(super) fn stop(&mut self) {
        self.stream = None;
        self.ready = None;
        self.trigger = None;
    }
}

/// Above this use of a pool, events cause loads half as often.
const BUSY_POOL_PERCENT: u32 = 50;

/// The least time between two loads that events cause, so that a busy account does not use up a
/// pool. `unit` is that of the futures. The spot stream brings the balances itself.
pub(super) fn event_bound(feed: Feed, unit: Duration, used_percent: u32) -> Duration {
    let units = match feed {
        Feed::Spot => 0,
        Feed::Key(Product::Usdm | Product::Coinm) => 1,
        Feed::Key(Product::Margin | Product::Portfolio) => 2,
        Feed::Key(Product::Options) => 3,
    };
    let crowded = if used_percent > BUSY_POOL_PERCENT {
        2
    } else {
        1
    };
    unit.saturating_mul(units).saturating_mul(crowded)
}

/// Between half of `wait` and all of it. Many logins lose their streams at the same moment.
fn spread(wait: Duration) -> Duration {
    // Every one of these has other keys.
    let random = u32::try_from(RandomState::new().hash_one(0_u8) % 1_000).unwrap_or(0);
    let half = wait.checked_div(2).unwrap_or(wait);
    let part = half.saturating_mul(random).checked_div(1_000);
    half.saturating_add(part.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::PACE;

    #[tokio::test(start_paused = true)]
    async fn the_first_event_loads_at_once_and_one_load_follows_the_wait() {
        let mut follow = Follow::new(&PACE, Feed::Key(Product::Usdm));
        let bound = event_bound(follow.feed, PACE.event_gap, 0);
        follow.changed();
        tokio::time::advance(PACE.settle).await;
        assert!(follow.take_trigger(bound));
        follow.changed();
        follow.changed();
        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(!follow.take_trigger(bound));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(follow.take_trigger(bound));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(!follow.take_trigger(bound));
    }

    #[test]
    fn each_product_has_its_bound_which_a_crowded_pool_doubles() {
        let of = |product, used| event_bound(Feed::Key(product), PACE.event_gap, used).as_secs();
        let all = [
            Product::Usdm,
            Product::Coinm,
            Product::Margin,
            Product::Portfolio,
            Product::Options,
        ];
        assert_eq!(all.map(|product| of(product, 50)), [5, 5, 10, 10, 15]);
        assert_eq!(all.map(|product| of(product, 51)), [10, 10, 20, 20, 30]);
    }
}
