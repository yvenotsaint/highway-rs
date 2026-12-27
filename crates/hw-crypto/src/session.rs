#![forbid(unsafe_code)]

//! The part of an adapter that is the same for every exchange: from the websocket to
//! `hw-core`, until the user stops it or `hw-core` restarts.

use std::fs::File;
use std::future::Future;
use std::io::{self, BufRead, BufReader};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use hw_types::SourceStatus;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::{
    run_managed_ws, CryptoShmPublisher, Listed, ListedStatuses, Listing, ManagedWsConfig, Selected,
    WsEvent,
};

pub(crate) const HEARTBEAT: Duration = Duration::from_millis(500);

/// How long a replay waits for `hw-core` to make room in the ring.
pub const REPLAY_PATIENCE: Duration = Duration::from_secs(5);

/// Why a session with `hw-core` ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    Finished,
    /// Start over with a new ring.
    StartOver,
}

/// The messages of one exchange.
pub trait Feed {
    fn publisher(&mut self) -> &mut CryptoShmPublisher;

    /// Forget the order books. A new connection sends them again.
    fn reset_books(&mut self);

    /// What to send after each connect.
    fn subscriptions(&mut self) -> Vec<String>;

    /// Publish a message. Returns what to answer.
    fn on_text(&mut self, text: &str) -> Vec<String>;
}

/// A feed whose instruments come and go.
pub trait SelectingFeed: Feed {
    fn selected(&mut self) -> &mut Selected;

    /// Returns the number under which the instrument is published.
    fn register(&mut self, name: &str, listed: &Listed) -> u32;

    /// Its messages are not for anyone any more.
    fn forget(&mut self, name: &str);

    /// The instruments have changed: what to send, so that the subscriptions follow.
    fn resubscribe(&mut self) -> Vec<String>;
}

/// The result of `work`, or `None` if the user stops the program before.
pub async fn unless_stopped<T>(work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        // CANCEL-SAFE: the program ends when `work` loses.
        _ = tokio::signal::ctrl_c() => None,
        done = work => Some(done),
    }
}

/// Publish what the websocket delivers, and the `statuses` of [`crate::watch_statuses`], until
/// `hw-core` restarts or the user stops it.
pub async fn run_feed(
    feed: &mut impl Feed,
    cfg: ManagedWsConfig,
    statuses: UnboundedReceiver<ListedStatuses>,
) -> Ended {
    run(feed, cfg, statuses, apply_statuses).await
}

fn apply_statuses(feed: &mut impl Feed, answer: ListedStatuses) -> Vec<String> {
    feed.publisher().emit_statuses(&answer);
    Vec::new()
}

/// Like [`run_feed`], with the `listings` of [`Selected::watch_listings`].
pub async fn run_selecting_feed(
    feed: &mut impl SelectingFeed,
    cfg: ManagedWsConfig,
    listings: UnboundedReceiver<Listing>,
) -> Ended {
    run(feed, cfg, listings, apply_listing).await
}

/// Publish what the list of the exchange changes. Returns what to send to the exchange.
pub fn apply_listing(feed: &mut impl SelectingFeed, listing: Listing) -> Vec<String> {
    let update = feed.selected().update(listing);
    feed.publisher().emit_statuses(&update.statuses);
    if update.gone.is_empty() && update.added.is_empty() {
        return Vec::new();
    }
    for gone in update.gone {
        feed.forget(&gone.name);
        feed.publisher().retire(gone.local_id);
    }
    for (name, listed) in update.added {
        let local_id = feed.register(&name, &listed);
        feed.selected().watch(listed.watched(&name, local_id));
    }
    feed.resubscribe()
}

/// Publish until the end. `apply` takes the `answers` to what is asked besides the websocket.
async fn run<F: Feed, T>(
    feed: &mut F,
    cfg: ManagedWsConfig,
    answers: UnboundedReceiver<T>,
    apply: impl Fn(&mut F, T) -> Vec<String>,
) -> Ended {
    let shutdown = Arc::new(AtomicBool::new(false));
    let (event_tx, events) = mpsc::unbounded_channel();
    let (outbound, outbound_rx) = mpsc::unbounded_channel();
    tokio::spawn(run_managed_ws(
        cfg,
        Arc::clone(&shutdown),
        event_tx,
        outbound_rx,
    ));
    let ended = publish(feed, events, answers, apply, &outbound).await;
    // ORDERING: a plain stop flag for the websocket task; no other data goes with it.
    shutdown.store(true, Ordering::Relaxed);
    ended
}

async fn publish<F: Feed, T>(
    feed: &mut F,
    mut events: UnboundedReceiver<WsEvent>,
    mut answers: UnboundedReceiver<T>,
    apply: impl Fn(&mut F, T) -> Vec<String>,
    outbound: &UnboundedSender<String>,
) -> Ended {
    let mut heartbeat = tokio::time::interval(HEARTBEAT);
    loop {
        tokio::select! {
            // CANCEL-SAFE: `ctrl_c`, `tick` and `recv` lose nothing when another branch wins.
            _ = tokio::signal::ctrl_c() => return Ended::Finished,
            _ = heartbeat.tick() => {
                feed.publisher().heartbeat();
                if feed.publisher().must_start_over() {
                    return Ended::StartOver;
                }
            }
            Some(answer) = answers.recv() => send(outbound, apply(feed, answer)),
            event = events.recv() => match event {
                Some(event) => on_event(feed, event, outbound),
                None => return Ended::Finished,
            },
        }
    }
}

fn on_event(feed: &mut impl Feed, event: WsEvent, outbound: &UnboundedSender<String>) {
    match event {
        WsEvent::Connected => {
            reset(feed);
            feed.publisher().connected();
            feed.publisher().emit_status(SourceStatus::ResyncBegin);
            send(outbound, feed.subscriptions());
            feed.publisher().emit_status(SourceStatus::ResyncEnd);
            feed.publisher().emit_status(SourceStatus::Online);
        }
        WsEvent::Text(text) => send(outbound, feed.on_text(&text)),
        WsEvent::Binary(_) => {}
        WsEvent::Disconnected(_) => {
            reset(feed);
            feed.publisher().connection_lost(true);
        }
    }
}

fn reset(feed: &mut impl Feed) {
    feed.reset_books();
    feed.publisher().forget_resyncs();
}

fn send(outbound: &UnboundedSender<String>, requests: Vec<String>) {
    for request in requests {
        // Fails only once the websocket task has ended, which ends the session too.
        drop(outbound.send(request));
    }
}

/// Publish the recorded messages of a file, one per line.
///
/// # Errors
///
/// When the file cannot be opened.
pub fn replay(feed: &mut impl Feed, path: &Path) -> io::Result<()> {
    let file = File::open(path)?;
    feed.publisher().offline();
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if !line.trim().is_empty() {
            // Nobody is there to answer.
            drop(feed.on_text(&line));
            feed.publisher().flush(REPLAY_PATIENCE);
        }
    }
    feed.publisher().heartbeat();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures_util::{SinkExt, StreamExt};
    use hw_types::SourceId;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;

    use crate::PingStrategy;

    /// Answers every message and counts the resets.
    struct Echo {
        publisher: CryptoShmPublisher,
        texts: Vec<String>,
        resets: u32,
    }

    impl Echo {
        fn new() -> Self {
            let source = SourceId::OkxSpot;
            let mut publisher = CryptoShmPublisher::in_memory(source);
            let class = hw_types::InstrumentClass::Spot;
            publisher.register_instrument("OKX.SPOT.A", source, class, 2, 3, &[]);
            Self {
                publisher,
                texts: Vec::new(),
                resets: 0,
            }
        }
    }

    impl Feed for Echo {
        fn publisher(&mut self) -> &mut CryptoShmPublisher {
            &mut self.publisher
        }
        fn reset_books(&mut self) {
            self.resets += 1;
        }
        fn subscriptions(&mut self) -> Vec<String> {
            vec!["a".into(), "b".into()]
        }
        fn on_text(&mut self, text: &str) -> Vec<String> {
            self.texts.push(text.to_owned());
            vec![format!("re: {text}")]
        }
    }

    #[tokio::test]
    async fn subscribes_answers_and_marks_the_state() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let exchange = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut got = Vec::new();
            for _ in 0..2 {
                got.push(socket.next().await.unwrap().unwrap().into_text().unwrap());
            }
            socket.send(Message::Text("hi".into())).await.unwrap();
            got.push(socket.next().await.unwrap().unwrap().into_text().unwrap());
            drop(socket);
            // The second connection shows that the first one's end was seen.
            let (_second, _) = listener.accept().await.unwrap();
            got
        };
        let mut feed = Echo::new();
        let cfg = ManagedWsConfig::new("test", url, PingStrategy::Disabled);
        let got = tokio::select! {
            got = exchange => got,
            _ = run_feed(&mut feed, cfg, mpsc::unbounded_channel().1) => panic!("nobody stopped it"),
            () = tokio::time::sleep(Duration::from_secs(10)) => panic!("too slow"),
        };
        assert_eq!(got, ["a", "b", "re: hi"]);
        assert_eq!(feed.texts, ["hi"]);
        assert_eq!(feed.resets, 2);
        let sent: Vec<_> = feed
            .publisher
            .take_mem_slots()
            .iter()
            .filter_map(|slot| Some((slot.hdr.inst, slot.as_status()?.status)))
            .map(|(inst, status)| (inst, SourceStatus::from_u8(status)))
            .collect();
        use SourceStatus::{Online, ResyncBegin, ResyncEnd, Stale};
        let expected = [
            (0, ResyncBegin),
            (0, ResyncEnd),
            (0, Online),
            (0, Stale),
            (1, Stale),
        ];
        assert_eq!(sent, expected);
    }

    #[test]
    fn replays_the_lines_of_a_file() {
        let path = std::env::temp_dir().join(format!("hw-crypto-replay-{}", std::process::id()));
        std::fs::write(&path, "one\n\n  \ntwo\n").unwrap();
        let mut feed = Echo::new();
        replay(&mut feed, &path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(feed.texts, ["one", "two"]);
        assert!(replay(&mut feed, &path).is_err());
    }

    #[tokio::test]
    async fn work_that_is_not_stopped_has_a_result() {
        assert_eq!(unless_stopped(async { 7 }).await, Some(7));
    }
}
