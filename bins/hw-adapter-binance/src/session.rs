//! Publishes what the exchange sends until `hw-core` restarts or the user stops it.

use std::sync::Arc;
use std::time::Duration;

use hw_crypto::WsEvent;
use hw_types::SourceStatus;
use log::warn;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::task::JoinSet;

use crate::mapper::BinanceMapper;
use crate::rest::{DepthSnapshot, Rest};

/// Wait before a snapshot is fetched again: after an error, and if it was too old.
const RETRY_ERROR: Duration = Duration::from_secs(2);
const RETRY_OLD: Duration = Duration::from_millis(250);

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
pub(crate) enum Ended {
    Finished,
    HubRestarted,
}

/// One websocket.
pub(crate) struct Stream {
    pub(crate) events: UnboundedReceiver<WsEvent>,
    /// Nothing is sent, but the websocket ends once this is gone.
    pub(crate) _outbound: UnboundedSender<String>,
}

pub(crate) struct Streams {
    pub(crate) books: Stream,
    /// Trades and mark prices, if they do not come with the books.
    pub(crate) market: Option<Stream>,
}

type Loaded = (String, reqwest::Result<DepthSnapshot>);

pub(crate) struct Session {
    mapper: BinanceMapper,
    rest: Arc<Rest>,
    symbols: Vec<String>,
    /// Order books on their way. Meanwhile the mapper keeps the changes.
    loads: JoinSet<Loaded>,
    books_up: bool,
    market_up: bool,
}

impl Session {
    pub(crate) fn new(
        mapper: BinanceMapper,
        rest: Rest,
        symbols: Vec<String>,
        streams: &Streams,
    ) -> Self {
        Self {
            mapper,
            rest: Arc::new(rest),
            symbols,
            loads: JoinSet::new(),
            books_up: false,
            market_up: streams.market.is_none(),
        }
    }

    pub(crate) async fn run(mut self, mut streams: Streams) -> Ended {
        let mut heartbeat = tokio::time::interval(Duration::from_millis(500));
        loop {
            tokio::select! {
                // CANCEL-SAFE: no branch loses anything when another one wins.
                _ = tokio::signal::ctrl_c() => return Ended::Finished,
                _ = heartbeat.tick() => {
                    self.mapper.pub_shm.heartbeat();
                    if self.mapper.pub_shm.hub_restarted() {
                        return Ended::HubRestarted;
                    }
                }
                Some(loaded) = self.loads.join_next() => {
                    // A load is never cancelled while the session waits for it.
                    if let Ok((sym, snapshot)) = loaded {
                        self.on_loaded(sym, snapshot);
                    }
                }
                event = streams.books.events.recv() => match event {
                    Some(event) => self.on_books(event),
                    None => return Ended::Finished,
                },
                event = next(streams.market.as_mut()) => match event {
                    Some(event) => self.on_market(event),
                    None => return Ended::Finished,
                },
            }
        }
    }

    fn on_books(&mut self, event: WsEvent) {
        match event {
            WsEvent::Connected => {
                self.books_up = true;
                self.note_connected();
                self.mapper.reset_all_books();
                self.mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
                self.loads = JoinSet::new();
                for sym in self.symbols.clone() {
                    self.load(sym, Duration::ZERO);
                }
            }
            WsEvent::Text(text) => {
                if let Some(sym) = self.mapper.on_ws_text(&text) {
                    self.load(sym, Duration::ZERO);
                }
            }
            WsEvent::Binary(_) => {}
            WsEvent::Disconnected(_) => {
                self.books_up = false;
                self.loads = JoinSet::new();
                self.mapper.reset_all_books();
                self.mapper.pub_shm.connection_lost(true);
            }
        }
    }

    fn on_market(&mut self, event: WsEvent) {
        match event {
            WsEvent::Connected => {
                self.market_up = true;
                self.note_connected();
                self.report_online();
            }
            WsEvent::Text(text) => {
                self.mapper.on_ws_text(&text);
            }
            WsEvent::Binary(_) => {}
            WsEvent::Disconnected(_) => {
                self.market_up = false;
                self.mapper.pub_shm.connection_lost(false);
            }
        }
    }

    /// Fetch the order book of `sym` in the background.
    fn load(&mut self, sym: String, wait: Duration) {
        let rest = Arc::clone(&self.rest);
        self.loads.spawn(async move {
            tokio::time::sleep(wait).await;
            let snapshot = rest.depth_snapshot(&sym).await;
            (sym, snapshot)
        });
    }

    fn on_loaded(&mut self, sym: String, snapshot: reqwest::Result<DepthSnapshot>) {
        match snapshot {
            Ok(DepthSnapshot {
                last_update_id,
                bids,
                asks,
            }) => {
                if !self
                    .mapper
                    .on_rest_snapshot(&sym, last_update_id, &bids, &asks)
                {
                    self.load(sym, RETRY_OLD);
                }
            }
            Err(e) => {
                warn!("[binance] snapshot {sym} failed, asking again: {e}");
                self.load(sym, RETRY_ERROR);
            }
        }
        if self.loads.is_empty() {
            self.mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
            self.report_online();
        }
    }

    fn note_connected(&mut self) {
        if self.books_up && self.market_up {
            self.mapper.pub_shm.connected();
        }
    }

    fn report_online(&mut self) {
        if self.books_up && self.market_up && self.loads.is_empty() {
            self.mapper.pub_shm.emit_status(SourceStatus::Online);
        }
    }
}

/// The next event of a stream. Waits forever without one.
async fn next(stream: Option<&mut Stream>) -> Option<WsEvent> {
    match stream {
        Some(stream) => stream.events.recv().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::product::Product;
    use crate::rest::tests::{exchange, rest};
    use hw_crypto::CryptoShmPublisher;
    use hw_types::RecordKind;

    const CHANGE: &str =
        r#"{"e":"depthUpdate","s":"BTCUSDT","U":11,"u":15,"pu":10,"b":[["5","1"]]}"#;

    fn kinds(session: &mut Session) -> Vec<RecordKind> {
        let slots = session.mapper.pub_shm.take_mem_slots();
        slots.iter().map(|slot| slot.kind()).collect()
    }

    /// Wait for the next order book.
    async fn load(session: &mut Session) {
        let (sym, snapshot) = session.loads.join_next().await.unwrap().unwrap();
        session.on_loaded(sym, snapshot);
    }

    #[tokio::test]
    async fn a_snapshot_is_fetched_until_it_fits() {
        let (base, asked) = exchange(vec![
            (503, ""),
            (200, r#"{"lastUpdateId":9,"bids":[],"asks":[]}"#),
            (200, r#"{"lastUpdateId":12,"bids":[],"asks":[]}"#),
        ])
        .await;
        let product = Product::Usdm;
        let publisher = CryptoShmPublisher::in_memory(product.source_id());
        let mut mapper = BinanceMapper::new(product, 20, publisher);
        mapper.register_symbol("BTCUSDT", 2, 3, None, None);
        let mut session = Session {
            mapper,
            rest: Arc::new(rest(product, base)),
            symbols: vec!["BTCUSDT".into()],
            loads: JoinSet::new(),
            books_up: false,
            market_up: false,
        };
        kinds(&mut session);

        session.on_books(WsEvent::Connected);
        assert_eq!(kinds(&mut session), [RecordKind::Status]);
        session.on_books(WsEvent::Text(CHANGE.into()));
        // An error, and a snapshot that is too old.
        for _ in 0..2 {
            load(&mut session).await;
            assert!(kinds(&mut session).is_empty());
        }
        load(&mut session).await;
        assert!(session.loads.is_empty());
        assert_eq!(asked.lock().unwrap().len(), 3);
        let published = kinds(&mut session);
        assert!(published.contains(&RecordKind::BookDelta));
        assert_eq!(published.last(), Some(&RecordKind::Status));

        // Online once trades and mark prices are connected too.
        session.on_market(WsEvent::Connected);
        assert_eq!(kinds(&mut session), [RecordKind::Status]);

        // Without trades and mark prices the instrument is stale, although its book goes on.
        session.on_market(WsEvent::Disconnected(String::new()));
        assert_eq!(kinds(&mut session), [RecordKind::Status; 2]);
        let mut is_stale_after = |event: WsEvent, market: bool| {
            if market {
                session.on_market(event);
            } else {
                session.on_books(event);
            }
            let slots = session.mapper.pub_shm.take_mem_slots();
            let last = slots.last().unwrap().hdr;
            last.flags & hw_types::flags::STALE != 0
        };
        let change = r#"{"e":"depthUpdate","s":"BTCUSDT","U":16,"u":17,"pu":15,"b":[["5","2"]]}"#;
        assert!(is_stale_after(WsEvent::Text(change.into()), false));
        let trade = r#"{"e":"aggTrade","s":"BTCUSDT","a":1,"p":"5","q":"1"}"#;
        assert!(!is_stale_after(WsEvent::Connected, true));
        assert!(!is_stale_after(WsEvent::Text(trade.into()), true));
    }
}
