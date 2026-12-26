//! Publishes what the exchange sends until `hw-core` restarts or the user stops it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::{ListedStatuses, WsEvent};
use hw_types::SourceStatus;
use log::warn;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::{AbortHandle, Id, JoinSet};

use crate::mapper::BinanceMapper;
use crate::product::Product;
use crate::rest::{DepthSnapshot, Rest};

/// Wait before a snapshot is fetched again: after an error, and if it was too old.
const RETRY_ERROR: Duration = Duration::from_secs(2);
const RETRY_OLD: Duration = Duration::from_millis(250);

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
pub(crate) enum Ended {
    Finished,
    StartOver,
}

/// Symbols that share a connection. The exchange closes a connection that takes its data too
/// slowly, and then only these symbols are loaded again. It allows 300 new connections in five
/// minutes.
pub(crate) const GROUP: usize = 25;

/// Which connection an event comes from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Link {
    /// The number of the group of symbols.
    pub(crate) group: usize,
    /// It has trades and mark prices only, not the books.
    pub(crate) is_market: bool,
}

/// Symbols that share their connections.
struct Group {
    symbols: Vec<String>,
    books_up: bool,
    market_up: bool,
}

impl Group {
    fn is_up(&self) -> bool {
        self.books_up && self.market_up
    }
}

type Loaded = (String, reqwest::Result<DepthSnapshot>);

pub(crate) struct Session {
    mapper: BinanceMapper,
    rest: Arc<Rest>,
    groups: Vec<Group>,
    /// Order books on their way. Meanwhile the mapper keeps the changes.
    loads: JoinSet<Loaded>,
    /// The valid one of the `loads` of each symbol.
    loading: BTreeMap<String, AbortHandle>,
}

impl Session {
    pub(crate) fn new(
        mapper: BinanceMapper,
        rest: Rest,
        product: Product,
        symbols: &[String],
    ) -> Self {
        let groups = symbols.chunks(GROUP).map(|symbols| Group {
            symbols: symbols.to_vec(),
            books_up: false,
            // Only futures in USD have a second connection.
            market_up: product != Product::Usdm,
        });
        Self {
            mapper,
            rest: Arc::new(rest),
            groups: groups.collect(),
            loads: JoinSet::new(),
            loading: BTreeMap::new(),
        }
    }

    pub(crate) async fn run(
        mut self,
        mut events: UnboundedReceiver<(Link, WsEvent)>,
        mut statuses: UnboundedReceiver<ListedStatuses>,
    ) -> Ended {
        let mut heartbeat = tokio::time::interval(Duration::from_millis(500));
        loop {
            tokio::select! {
                // CANCEL-SAFE: no branch loses anything when another one wins.
                _ = tokio::signal::ctrl_c() => return Ended::Finished,
                _ = heartbeat.tick() => {
                    self.mapper.pub_shm.heartbeat();
                    if self.mapper.pub_shm.must_start_over() {
                        return Ended::StartOver;
                    }
                }
                Some(loaded) = self.loads.join_next_with_id() => {
                    // It is an error only if it was cancelled.
                    if let Ok((id, loaded)) = loaded {
                        self.on_loaded(id, loaded);
                    }
                }
                Some(answer) = statuses.recv() => self.mapper.pub_shm.emit_statuses(&answer),
                event = events.recv() => match event {
                    Some((link, event)) => self.on_event(link, event),
                    None => return Ended::Finished,
                },
            }
        }
    }

    fn on_event(&mut self, link: Link, event: WsEvent) {
        match event {
            WsEvent::Connected => self.on_connected(link),
            WsEvent::Text(text) => {
                if let Some(sym) = self.mapper.on_ws_text(&text) {
                    self.load(sym, Duration::ZERO);
                }
            }
            WsEvent::Binary(_) => {}
            WsEvent::Disconnected(_) => self.on_disconnected(link),
        }
    }

    fn on_connected(&mut self, link: Link) {
        let Some(group) = self.groups.get_mut(link.group) else {
            return;
        };
        if link.is_market {
            group.market_up = true;
        } else {
            group.books_up = true;
        }
        if group.is_up() {
            let local_ids = self.mapper.local_ids(&group.symbols);
            self.mapper.pub_shm.connected_for(&local_ids);
        }
        if link.is_market {
            self.report_online();
            return;
        }
        let symbols = group.symbols.clone();
        self.mapper.reset_books(&symbols);
        self.mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
        for sym in symbols {
            self.load(sym, Duration::ZERO);
        }
    }

    fn on_disconnected(&mut self, link: Link) {
        let Some(group) = self.groups.get_mut(link.group) else {
            return;
        };
        let local_ids = if link.is_market {
            group.market_up = false;
            self.mapper.local_ids(&group.symbols)
        } else {
            group.books_up = false;
            for sym in &group.symbols {
                if let Some(load) = self.loading.remove(sym) {
                    load.abort();
                }
            }
            self.mapper.reset_books(&group.symbols)
        };
        if !self.groups.iter().any(Group::is_up) {
            self.mapper.pub_shm.emit_status(SourceStatus::Stale);
        }
        let books_lost = !link.is_market;
        let publisher = &mut self.mapper.pub_shm;
        publisher.connection_lost_for(&local_ids, books_lost);
    }

    /// Fetch the order book of `sym` in the background.
    fn load(&mut self, sym: String, wait: Duration) {
        let rest = Arc::clone(&self.rest);
        let name = sym.clone();
        let load = self.loads.spawn(async move {
            tokio::time::sleep(wait).await;
            let snapshot = rest.depth_snapshot(&sym).await;
            (sym, snapshot)
        });
        if let Some(earlier) = self.loading.insert(name, load) {
            earlier.abort();
        }
    }

    fn on_loaded(&mut self, id: Id, (sym, snapshot): Loaded) {
        if self.loading.get(&sym).map(AbortHandle::id) != Some(id) {
            // From before the connection was lost.
            return;
        }
        self.loading.remove(&sym);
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
        if self.loading.is_empty() {
            self.mapper.pub_shm.emit_status(SourceStatus::ResyncEnd);
            self.report_online();
        }
    }

    fn report_online(&mut self) {
        if self.loading.is_empty() && self.groups.iter().all(Group::is_up) {
            self.mapper.pub_shm.emit_status(SourceStatus::Online);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        let (id, loaded) = session.loads.join_next_with_id().await.unwrap().unwrap();
        session.on_loaded(id, loaded);
    }

    const BOOKS: Link = Link {
        group: 0,
        is_market: false,
    };
    const MARKET: Link = Link {
        group: 0,
        is_market: true,
    };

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
        mapper.register_symbol("BTCUSDT", 2, 3, None, None, false);
        let mut session = Session::new(mapper, rest(product, base), product, &["BTCUSDT".into()]);
        kinds(&mut session);

        session.on_event(BOOKS, WsEvent::Connected);
        assert_eq!(kinds(&mut session), [RecordKind::Status]);
        session.on_event(BOOKS, WsEvent::Text(CHANGE.into()));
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
        session.on_event(MARKET, WsEvent::Connected);
        assert_eq!(kinds(&mut session), [RecordKind::Status]);

        // Without trades and mark prices the instrument is stale, although its book goes on.
        session.on_event(MARKET, WsEvent::Disconnected(String::new()));
        assert_eq!(kinds(&mut session), [RecordKind::Status; 2]);
        let mut is_stale_after = |event: WsEvent, link: Link| {
            session.on_event(link, event);
            let slots = session.mapper.pub_shm.take_mem_slots();
            let last = slots.last().unwrap().hdr;
            last.flags & hw_types::flags::STALE != 0
        };
        let change = r#"{"e":"depthUpdate","s":"BTCUSDT","U":16,"u":17,"pu":15,"b":[["5","2"]]}"#;
        assert!(is_stale_after(WsEvent::Text(change.into()), BOOKS));
        let trade = r#"{"e":"aggTrade","s":"BTCUSDT","a":1,"p":"5","q":"1"}"#;
        assert!(!is_stale_after(WsEvent::Connected, MARKET));
        assert!(!is_stale_after(WsEvent::Text(trade.into()), MARKET));
    }

    /// The symbols are spread over several connections. Losing one says nothing of the others.
    #[tokio::test]
    async fn a_lost_connection_marks_only_its_own_symbols() {
        let (base, _asked) = exchange(Vec::new()).await;
        let product = Product::Spot;
        let publisher = CryptoShmPublisher::in_memory(product.source_id());
        let mut mapper = BinanceMapper::new(product, 20, publisher);
        let symbols: Vec<String> = (0..=GROUP).map(|n| format!("S{n}")).collect();
        for sym in &symbols {
            mapper.register_symbol(sym, 2, 3, None, None, false);
        }
        let mut session = Session::new(mapper, rest(product, base), product, &symbols);
        let last = Link { group: 1, ..BOOKS };
        session.on_event(BOOKS, WsEvent::Connected);
        session.on_event(last, WsEvent::Connected);
        assert_eq!(session.loading.len(), GROUP + 1);

        kinds(&mut session);
        let mut marked_after = |link: Link| {
            session.on_event(link, WsEvent::Disconnected(String::new()));
            let slots = session.mapper.pub_shm.take_mem_slots();
            let ids = slots.iter().map(|slot| slot.hdr.inst).collect::<Vec<_>>();
            (ids, session.loading.len())
        };
        assert_eq!(marked_after(last), (vec![26], GROUP));
        // Now none is left, so the source as a whole (0) is stale too.
        assert_eq!(marked_after(BOOKS), ((0..=25).collect(), 0));
    }
}
