//! When a login has a stream: starts it, and starts it again after its end.

use std::collections::BTreeSet;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use log::{info, warn};
use tokio::time::Instant;

use crate::api::{later, Api};
use crate::stream::{End, News, Stream, Topic};

/// Before the stream is tried again.
#[derive(Debug)]
pub(crate) struct Retry {
    pub(crate) first: Duration,
    /// Each wait is twice as long as the one before, up to this.
    pub(crate) longest: Duration,
    /// If Bybit refuses it.
    pub(crate) refused: Duration,
}

pub(crate) struct Link {
    retry: &'static Retry,
    stream: Option<Stream>,
    /// `None` until the stream is ready.
    ready: Option<Instant>,
    due: Instant,
    wait: Duration,
    /// What was last logged, so that it is not repeated.
    end: Option<End>,
}

impl Link {
    pub(crate) fn new(retry: &'static Retry) -> Self {
        Self {
            retry,
            stream: None,
            ready: None,
            due: Instant::now(),
            wait: retry.first,
            end: None,
        }
    }

    /// Start the stream if that is due. Not every site of Bybit has one.
    pub(crate) fn start(&mut self, api: &Arc<Api>, topics: BTreeSet<Topic>) {
        let Some(url) = api.stream_url() else {
            return;
        };
        if self.stream.is_none() && self.due <= Instant::now() {
            self.stream = Some(Stream::start(Arc::clone(api), url, topics));
        }
    }

    /// Never ends without a stream. It can be cancelled without a loss.
    pub(crate) async fn next(&mut self) -> Option<News> {
        match &mut self.stream {
            Some(stream) => stream.next().await,
            None => std::future::pending().await,
        }
    }

    pub(crate) fn begin(&mut self, name: &str) {
        info!("[{name}] follows the stream");
        self.ready = Some(Instant::now());
    }

    /// The stream is of no use any more. Another one begins later.
    pub(crate) fn finish(&mut self, name: &str, end: End) {
        self.stream = None;
        let lasted = self.ready.take().map(|ready| ready.elapsed());
        if lasted.is_some_and(|lasted| lasted >= self.retry.longest) {
            self.wait = self.retry.first;
            self.end = None;
        }
        let wait = match end {
            End::Lost(_) => spread(self.wait),
            End::Refused(_) => self.retry.refused,
        };
        self.due = later(Instant::now(), wait);
        self.wait = self.wait.saturating_mul(2).min(self.retry.longest);
        if self.end != Some(end) {
            warn!("[{name}] no stream: {end}; changes come only with the loads until it is back");
            self.end = Some(end);
        }
    }

    /// The key is not trusted any more.
    pub(crate) fn stop(&mut self) {
        self.stream = None;
        self.ready = None;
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
