//! The stream of the spot wallet as the session sees it: when to start it, what it has proved, and
//! what it has lost.

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{later, Pace};
use crate::api::Api;
use crate::stream::{End, News, Stream};

pub(super) struct Follow {
    pace: &'static Pace,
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
    /// What was last logged, so that it is not repeated.
    ended: Option<End>,
}

impl Follow {
    pub(super) fn new(pace: &'static Pace) -> Self {
        let [first, ..] = pace.stream_retry;
        Self {
            pace,
            stream: None,
            ready: None,
            loaded: None,
            due: Instant::now(),
            wait: first,
            is_unchecked: false,
            trigger: None,
            ended: None,
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        self.ready.is_some()
    }

    /// Start it if that is due.
    pub(super) fn start(&mut self, api: &Arc<Api>) {
        if self.stream.is_none() && !self.is_unchecked && self.due <= Instant::now() {
            self.stream = Some(Stream::start(Arc::clone(api), self.pace.silence));
        }
    }

    /// Never ends without a stream. It can be cancelled without a loss.
    pub(super) async fn next(&mut self) -> Option<News> {
        match &mut self.stream {
            Some(stream) => stream.next().await,
            None => std::future::pending().await,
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

    /// Whether it is time to load for a change.
    pub(super) fn take_trigger(&mut self) -> bool {
        let is_due = self.trigger.is_some_and(|at| at <= Instant::now());
        if is_due {
            self.trigger = None;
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
        self.is_unchecked = true;
        let is_news = self.ended.as_ref() != Some(&end);
        self.ended = Some(end.clone());
        is_news.then_some(end)
    }

    /// The key is not trusted, or the account is loaded anew.
    pub(super) fn stop(&mut self) {
        self.stream = None;
        self.ready = None;
        self.trigger = None;
    }
}

/// Between half of `wait` and all of it. Many logins lose their streams at the same moment.
fn spread(wait: Duration) -> Duration {
    // Every one of these has other keys.
    let random = u32::try_from(RandomState::new().hash_one(0_u8) % 1_000).unwrap_or(0);
    let half = wait.checked_div(2).unwrap_or(wait);
    let part = half.saturating_mul(random).checked_div(1_000);
    half.saturating_add(part.unwrap_or_default())
}
