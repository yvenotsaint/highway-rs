//! Publishes what the exchange sends until `hw-core` restarts or the user stops it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use hw_crypto::{ListedStatuses, Listing, Selected, WsEvent};
use hw_types::SourceStatus;
use log::warn;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::{AbortHandle, Id, JoinSet};

use crate::mapper::BinanceMapper;
use crate::rest::{DepthSnapshot, Rest};
use crate::streams::{Link, Streams};

/// Wait before a snapshot is fetched again: after an error, and if it was too old.
const RETRY_ERROR: Duration = Duration::from_secs(2);
const RETRY_OLD: Duration = Duration::from_millis(250);

/// Books that are sent whole need a snapshot only if nothing changes for so long.
const WAIT_FOR_CHANGE: Duration = Duration::from_secs(5);

/// Why a session with `hw-core` ended.
#[derive(PartialEq, Eq)]
pub(crate) enum Ended {
    Finished,
    StartOver,
}

/// Symbols that share a connection. The exchange closes a connection that takes its data too
/// slowly, and then only these symbols are loaded again. It allows 300 new connections in five
/// minutes.
const GROUP: usize = 25;

/// The same for options, which change much less.
const OPTION_GROUP: usize = 100;

/// Symbols that share their connections.
struct Group {
    symbols: Vec<String>,
    /// See [`crate::product::Product::coin_of`]. All symbols of a group have the same one.
    coin: Option<String>,
    /// The group that has the connection for trades and mark prices: this one, or for options
    /// the first one of the coin. The websocket is not compressed, and one for all coins fell
    /// behind until the exchange closed it.
    market: usize,
    books_up: bool,
    market_up: bool,
}

impl Group {
    fn is_up(&self) -> bool {
        self.books_up && self.market_up
    }

    /// The connections that work. The second one is not there for every market.
    fn links(&self, group: usize) -> impl Iterator<Item = Link> {
        let market = self.market;
        let links = [(self.books_up, false), (self.market_up, true)];
        let works = links.into_iter().filter(|(is_up, _)| *is_up);
        works.map(move |(_, is_market)| Link {
            group: if is_market { market } else { group },
            is_market,
        })
    }
}

type Loaded = (String, reqwest::Result<DepthSnapshot>);

pub(crate) struct Session {
    mapper: BinanceMapper,
    rest: Arc<Rest>,
    streams: Streams,
    pub(crate) selected: Selected,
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
        streams: Streams,
        symbols: &[String],
    ) -> Self {
        let mut session = Self {
            mapper,
            rest: Arc::new(rest),
            streams,
            selected: Selected::nothing("binance"),
            groups: Vec::new(),
            loads: JoinSet::new(),
            loading: BTreeMap::new(),
        };
        session.add(symbols);
        session
    }

    /// Publish what the list of the exchange changes.
    pub(crate) fn on_listing(&mut self, listing: Listing) {
        let update = self.selected.update(listing);
        self.mapper.pub_shm.emit_statuses(&update.statuses);
        let gone: Vec<String> = update.gone.iter().map(|w| w.name.clone()).collect();
        self.remove(&gone);
        for watched in update.gone {
            self.mapper.pub_shm.retire(watched.local_id);
        }
        let mut added = Vec::with_capacity(update.added.len());
        for (name, listed) in update.added {
            let local_id = self.mapper.register(&name, &listed);
            self.selected.watch(listed.watched(&name, local_id));
            added.push(name);
        }
        self.add(&added);
    }

    /// Ask for registered symbols.
    fn add(&mut self, symbols: &[String]) {
        let mut by_coin: BTreeMap<Option<&str>, Vec<String>> = BTreeMap::new();
        for sym in symbols {
            let coin = self.streams.coin_of(sym);
            by_coin.entry(coin).or_default().push(sym.clone());
        }
        for (coin, names) in by_coin {
            self.add_of(coin, &names);
        }
    }

    /// Ask for symbols of one coin: on the connections that have room, and then on new ones.
    fn add_of(&mut self, coin: Option<&str>, symbols: &[String]) {
        let mut rest = symbols;
        let size = coin.map_or(GROUP, |_| OPTION_GROUP);
        for number in 0.. {
            if rest.is_empty() {
                return;
            }
            if number == self.groups.len() {
                self.open(number, coin);
            }
            let group = self.groups.get(number);
            let Some(group) = group.filter(|g| g.coin.as_deref() == coin) else {
                continue;
            };
            let room = size.saturating_sub(group.symbols.len()).min(rest.len());
            let (part, later) = rest.split_at(room);
            self.add_to(number, part);
            rest = later;
        }
    }

    /// Connect for the new group `number`.
    fn open(&mut self, number: usize, coin: Option<&str>) {
        let is_same = |group: &&Group| coin.is_some() && group.coin.as_deref() == coin;
        let first = self.groups.iter().find(is_same);
        let first = first.map(|group| (group.market, group.market_up));
        self.streams.open(number, first.is_some());
        let (market, market_up) = first.unwrap_or((number, !self.streams.has_market()));
        self.groups.push(Group {
            symbols: Vec::new(),
            coin: coin.map(str::to_owned),
            market,
            books_up: false,
            market_up,
        });
    }

    fn add_to(&mut self, number: usize, symbols: &[String]) {
        let Some(group) = self.groups.get_mut(number).filter(|_| !symbols.is_empty()) else {
            return;
        };
        group.symbols.extend_from_slice(symbols);
        for link in group.links(number) {
            self.streams.change(link, "SUBSCRIBE", symbols);
        }
        if group.is_up() {
            let local_ids = self.mapper.local_ids(symbols);
            self.mapper.pub_shm.connected_for(&local_ids);
        }
        if group.books_up {
            self.load_first(symbols.to_vec());
        }
    }

    /// End the subscriptions of `symbols`.
    fn remove(&mut self, symbols: &[String]) {
        for (number, group) in self.groups.iter_mut().enumerate() {
            let is_gone = |sym: &mut String| symbols.contains(sym);
            let gone: Vec<String> = group.symbols.extract_if(.., is_gone).collect();
            if !gone.is_empty() {
                for link in group.links(number) {
                    self.streams.change(link, "UNSUBSCRIBE", &gone);
                }
            }
        }
        for sym in symbols {
            self.mapper.forget(sym);
        }
        self.end_loads_of(symbols);
    }

    pub(crate) async fn run(
        mut self,
        mut events: UnboundedReceiver<(Link, WsEvent)>,
        mut statuses: UnboundedReceiver<ListedStatuses>,
        mut listings: UnboundedReceiver<Listing>,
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
                Some(listing) = listings.recv() => self.on_listing(listing),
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
                let received = self.mapper.take_received();
                self.end_loads_of(&received);
                for (name, status) in self.mapper.take_unknown() {
                    self.selected.heard_of(&name, status);
                }
            }
            WsEvent::Binary(_) => {}
            WsEvent::Disconnected(_) => self.on_disconnected(link),
        }
    }

    /// Trades and mark prices come, or their connection is lost. Returns the symbols that need
    /// it.
    fn set_market(&mut self, link: Link, is_up: bool) -> Vec<String> {
        let mut symbols = Vec::new();
        for group in self.groups.iter_mut().filter(|g| g.market == link.group) {
            group.market_up = is_up;
            symbols.extend_from_slice(&group.symbols);
        }
        symbols
    }

    /// Clear the staleness of those groups of `link` that have both connections.
    fn mark_connected(&mut self, link: Link) {
        for (number, group) in self.groups.iter().enumerate() {
            let is_of_link = if link.is_market {
                group.market == link.group
            } else {
                number == link.group
            };
            if is_of_link && group.is_up() {
                let local_ids = self.mapper.local_ids(&group.symbols);
                self.mapper.pub_shm.connected_for(&local_ids);
            }
        }
    }

    fn on_connected(&mut self, link: Link) {
        let symbols = if link.is_market {
            self.set_market(link, true)
        } else {
            let Some(group) = self.groups.get_mut(link.group) else {
                return;
            };
            group.books_up = true;
            group.symbols.clone()
        };
        self.streams.start(link, &symbols);
        self.mark_connected(link);
        if link.is_market || symbols.is_empty() {
            self.report_online();
            return;
        }
        self.mapper.reset_books(&symbols);
        self.mapper.pub_shm.emit_status(SourceStatus::ResyncBegin);
        self.load_first(symbols);
    }

    fn on_disconnected(&mut self, link: Link) {
        let local_ids = if link.is_market {
            let symbols = self.set_market(link, false);
            self.mapper.local_ids(&symbols)
        } else {
            let Some(group) = self.groups.get_mut(link.group) else {
                return;
            };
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

    /// Fetch the order books of `symbols` for the first time.
    fn load_first(&mut self, symbols: Vec<String>) {
        let wait = if self.mapper.has_whole_books {
            WAIT_FOR_CHANGE
        } else {
            Duration::ZERO
        };
        for sym in symbols {
            self.load(sym, wait);
        }
    }

    /// The books of `symbols` are not needed any more.
    fn end_loads_of(&mut self, symbols: &[String]) {
        let loads = symbols.iter().filter_map(|sym| self.loading.remove(sym));
        let ended = loads.map(|load| load.abort()).count();
        if ended > 0 {
            self.finish_loads();
        }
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
        self.finish_loads();
    }

    fn finish_loads(&mut self) {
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
    use crate::product::Product;
    use crate::rest::tests::{exchange, rest};
    use hw_crypto::{CryptoShmPublisher, Listed, Selection, TradingStatus};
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

    /// Its connections fail, so the only events are those of the test.
    fn session(
        product: Product,
        base: &'static str,
        mapper: BinanceMapper,
        symbols: &[String],
    ) -> Session {
        let mut endpoints = product.endpoints(hw_crypto::Network::Testnet);
        endpoints.ws_base = "";
        endpoints.market_ws_base = endpoints.market_ws_base.map(|_| "");
        let streams = Streams::new(product, endpoints).0;
        Session::new(mapper, rest(product, base), streams, symbols)
    }

    #[tokio::test]
    async fn symbols_come_and_go() {
        const BOOK: (u16, &str) = (200, r#"{"lastUpdateId":9,"bids":[["5","1"]],"asks":[]}"#);
        let listing = |names: &[String]| -> Listing {
            let status = TradingStatus::Trading;
            let listed = Listed::new("1", "1").unwrap().with_status(status);
            names.iter().map(|n| (n.clone(), listed.clone())).collect()
        };
        let (base, _asked) = exchange(vec![BOOK; GROUP + 1]).await;
        let product = Product::Usdm;
        let publisher = CryptoShmPublisher::in_memory(product.source_id());
        let mapper = BinanceMapper::new(product, 20, publisher);
        let mut session = session(product, base, mapper, &[]);
        let selection = Selection::new("", "S*", 100).unwrap();
        session.selected = Selected::new("binance", selection);
        let mut names: Vec<String> = (10..9 + GROUP).map(|n| format!("S{n}")).collect();
        session.on_listing(listing(&names));
        assert_eq!((session.groups.len(), session.loading.len()), (1, 0));
        session.on_event(MARKET, WsEvent::Connected);
        session.on_event(BOOKS, WsEvent::Connected);
        assert_eq!(session.loading.len(), GROUP - 1);

        // One finds room on the connections, and one needs new ones.
        let mut books = session.streams.listen(BOOKS);
        let mut market = session.streams.listen(MARKET);
        names.extend(["S50".to_owned(), "S51".to_owned()]);
        session.on_listing(listing(&names));
        assert_eq!(session.groups[1].symbols, ["S51"]);
        let new = r#"{"id":1,"method":"SUBSCRIBE","params":["s50@depth@100ms"]}"#;
        assert_eq!(books.try_recv().unwrap(), new);
        assert!(books.try_recv().is_err());
        assert!(market.try_recv().unwrap().contains("s50@aggTrade"));
        assert!(session.loading.contains_key("S50") && !session.loading.contains_key("S51"));

        // The place of one that is gone is free again.
        let gone = names.remove(0);
        session.on_listing(listing(&names));
        assert!(books.try_recv().is_err());
        names.push("S52".to_owned());
        session.on_listing(listing(&names));
        let end = r#"{"id":1,"method":"UNSUBSCRIBE","params":["s10@depth@100ms"]}"#;
        assert_eq!(books.try_recv().unwrap(), end);
        assert!(books.try_recv().unwrap().contains("s52@depth"));
        assert!(!session.loading.contains_key(&gone));
        assert_eq!(session.groups[0].symbols.last().unwrap(), "S52");
        assert_eq!((session.groups.len(), session.loading.len()), (2, GROUP));
    }

    /// Only the symbol that nobody trades needs a snapshot.
    #[tokio::test]
    async fn a_whole_book_needs_no_snapshot() {
        const MESSAGE: &str = r#"{"e":"depthUpdate","s":"BTCUSDT","U":11,"u":15,"pu":10,"b":[["5","1"]],"a":[["6","2"]]}"#;
        let product = Product::Usdm;
        let publisher = CryptoShmPublisher::in_memory(product.source_id());
        let mut mapper = BinanceMapper::new(product, 20, publisher);
        mapper.has_whole_books = true;
        let symbols = ["BTCUSDT".to_owned(), "QUIET".to_owned()];
        for sym in &symbols {
            mapper.register_symbol(sym, 0, 0, None, None, false);
        }
        let mut session = session(product, "", mapper, &symbols);
        session.on_event(MARKET, WsEvent::Connected);
        session.on_event(BOOKS, WsEvent::Connected);
        assert_eq!(session.loading.len(), 2);
        kinds(&mut session);
        let mut text = |message: &str| {
            session.on_event(BOOKS, WsEvent::Text(message.to_owned()));
            let loading: Vec<String> = session.loading.keys().cloned().collect();
            (loading, kinds(&mut session))
        };
        let quiet = vec!["QUIET".to_owned()];
        assert_eq!(text(MESSAGE), (quiet.clone(), vec![RecordKind::BookDelta]));
        // Nothing has changed, or the message is older than the book.
        let same = MESSAGE.replace("15", "16");
        assert_eq!(text(&same), (quiet.clone(), vec![]));
        assert_eq!(
            text(&MESSAGE.replace("\"1\"", "\"9\"")),
            (quiet.clone(), vec![])
        );
        // No change of a number between two messages is a gap.
        let later = MESSAGE.replace("15", "99").replace("\"1\"", "\"9\"");
        assert_eq!(text(&later), (quiet, vec![RecordKind::BookDelta]));
    }

    #[tokio::test]
    async fn options_of_a_coin_share_the_connection_for_mark_prices() {
        let product = Product::Option;
        let publisher = CryptoShmPublisher::in_memory(product.source_id());
        let mut mapper = BinanceMapper::new(product, 20, publisher);
        mapper.has_whole_books = true;
        let mut symbols: Vec<String> = (0..=OPTION_GROUP).map(|n| format!("B-{n}")).collect();
        symbols.insert(1, "A-1".to_owned());
        for sym in &symbols {
            mapper.register_symbol(sym, 0, 0, None, None, true);
        }
        // The groups 0 for A, 1 and 2 for B.
        let mut session = session(product, "", mapper, &symbols);
        let connections = |session: &Session| -> Vec<(usize, usize)> {
            let groups = session.groups.iter();
            groups.map(|g| (g.symbols.len(), g.market)).collect()
        };
        assert_eq!(connections(&session), [(1, 0), (OPTION_GROUP, 1), (1, 1)]);
        let link = |group, is_market| Link { group, is_market };
        let mut after = |link: Link, event: WsEvent| -> Vec<bool> {
            session.on_event(link, event);
            session.groups.iter().map(Group::is_up).collect()
        };
        let lost = || WsEvent::Disconnected("test".into());
        after(BOOKS, WsEvent::Connected);
        let ready = after(MARKET, WsEvent::Connected);
        assert_eq!(ready, [true, false, false]);
        let ready = after(link(1, true), WsEvent::Connected);
        assert_eq!(ready, [true, false, false]);
        let ready = after(link(2, false), WsEvent::Connected);
        assert_eq!(ready, [true, false, true]);
        let ready = after(link(1, false), WsEvent::Connected);
        assert_eq!(ready, [true, true, true]);
        assert_eq!(after(link(1, true), lost()), [true, false, false]);
        assert_eq!(session.loading.len(), OPTION_GROUP + 2);

        // A new option finds the group of its coin, and its marks come already.
        let mut books = session.streams.listen(BOOKS);
        session
            .mapper
            .register_symbol("A-2", 0, 0, None, None, true);
        session.add(&["A-2".to_owned()]);
        assert_eq!(connections(&session)[0], (2, 0));
        assert!(books.try_recv().unwrap().contains("a-2@depth"));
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
        mapper.register_symbol("BTCUSDT", 2, 3, None, None, false);
        let mut session = session(product, base, mapper, &["BTCUSDT".into()]);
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
        let mut session = session(product, base, mapper, &symbols);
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
