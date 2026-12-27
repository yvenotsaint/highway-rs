//! The connections to the exchange, and what is asked for on them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use hw_crypto::{run_managed_ws, ManagedWsConfig, PingStrategy, WsEvent};
use serde_json::json;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::product::{Endpoints, Product};

const DEPTH: &str = "depth@100ms";
const TRADES: &str = "aggTrade";
const MARK_PRICE: &str = "markPrice@1s";
const STATISTICS: &str = "ticker";

/// The changes of all contracts. Spot has no such stream.
const CONTRACT_INFO: &str = "!contractInfo";

/// Which connection an event comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Link {
    /// The number of the group of symbols.
    pub(crate) group: usize,
    /// It has trades and mark prices only, not the books.
    pub(crate) is_market: bool,
}

/// The connections of all groups. They end with this value.
pub(crate) struct Streams {
    product: Product,
    endpoints: Endpoints,
    shutdown: Arc<AtomicBool>,
    events: UnboundedSender<(Link, WsEvent)>,
    links: BTreeMap<Link, UnboundedSender<String>>,
    /// The levels of [`Product::whole_levels`].
    pub(crate) whole_levels: Option<usize>,
}

impl Drop for Streams {
    fn drop(&mut self) {
        // ORDERING: a plain stop flag for the websocket tasks; no other data goes with it.
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

impl Streams {
    /// Also returns what the connections deliver.
    pub(crate) fn new(
        product: Product,
        endpoints: Endpoints,
    ) -> (Self, UnboundedReceiver<(Link, WsEvent)>) {
        let (events, received) = mpsc::unbounded_channel();
        let streams = Self {
            product,
            endpoints,
            shutdown: Arc::new(AtomicBool::new(false)),
            events,
            links: BTreeMap::new(),
            whole_levels: None,
        };
        (streams, received)
    }

    /// Whether trades and mark prices have a connection of their own.
    pub(crate) fn has_market(&self) -> bool {
        self.endpoints.market_ws_base.is_some()
    }

    /// Connect for a group of symbols, twice if the exchange has another address for trades and
    /// mark prices.
    pub(crate) fn open(&mut self, group: usize) {
        self.connect(group, false, self.endpoints.ws_base);
        if let Some(url) = self.endpoints.market_ws_base {
            self.connect(group, true, url);
        }
    }

    fn connect(&mut self, group: usize, is_market: bool, url: &str) {
        let link = Link { group, is_market };
        let kind = if is_market { "-market" } else { "" };
        let name = format!("binance-{:?}{kind}-{group}", self.product);
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        self.links.insert(link, outbound);
        let config = ManagedWsConfig::new(name, url, PingStrategy::ControlPing);
        let shutdown = Arc::clone(&self.shutdown);
        tokio::spawn(run_managed_ws(config, shutdown, events_tx, outbound_rx));
        let events = self.events.clone();
        tokio::spawn(async move {
            while let Some(event) = events_rx.recv().await {
                // Fails only once the session has ended.
                if events.send((link, event)).is_err() {
                    return;
                }
            }
        });
    }

    /// Ask for everything of a new connection.
    pub(crate) fn start(&self, link: Link, symbols: &[String]) {
        let has_contracts = link.is_market || self.product == Product::Coinm;
        if has_contracts || !symbols.is_empty() {
            let names = self.names(link);
            self.send(link, request("SUBSCRIBE", symbols, &names, has_contracts));
        }
    }

    /// Ask for more symbols on a connection that works, or for fewer.
    pub(crate) fn change(&self, link: Link, method: &str, symbols: &[String]) {
        self.send(link, request(method, symbols, &self.names(link), false));
    }

    fn send(&self, link: Link, request: String) {
        if let Some(outbound) = self.links.get(&link) {
            // Fails only once the websocket task has ended, which ends the session too.
            drop(outbound.send(request));
        }
    }

    fn names(&self, link: Link) -> Vec<&'static str> {
        let depth = match self.whole_levels {
            None => DEPTH,
            Some(5) => "depth5@100ms",
            Some(10) => "depth10@100ms",
            Some(_) => "depth20@100ms",
        };
        match self.product {
            _ if link.is_market => vec![TRADES, MARK_PRICE, STATISTICS],
            Product::Usdm => vec![depth],
            Product::Spot => vec![depth, TRADES, STATISTICS],
            Product::Coinm => vec![depth, TRADES, MARK_PRICE, STATISTICS],
        }
    }

    /// Returns what is sent over `link` from now on.
    #[cfg(test)]
    pub(crate) fn listen(&mut self, link: Link) -> UnboundedReceiver<String> {
        let (outbound, sent) = mpsc::unbounded_channel();
        self.links.insert(link, outbound);
        sent
    }
}

/// The request for these streams of all symbols. In the address there is only room for a few
/// hundred.
fn request(method: &str, symbols: &[String], names: &[&str], has_contracts: bool) -> String {
    let of = |sym: &String| {
        let lower = sym.to_ascii_lowercase();
        names.iter().map(move |name| format!("{lower}@{name}"))
    };
    let mut streams: Vec<String> = symbols.iter().flat_map(of).collect();
    if has_contracts {
        streams.push(CONTRACT_INFO.to_owned());
    }
    json!({"method": method, "params": streams, "id": 1}).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fault in an earlier version: the streams were in the address, which got too long.
    #[test]
    fn the_streams_of_all_symbols_are_in_one_request() {
        let symbols = ["BTCUSDT".to_owned(), "ETHUSDT".to_owned()];
        assert_eq!(
            request("SUBSCRIBE", &symbols, &[DEPTH, TRADES], false),
            r#"{"id":1,"method":"SUBSCRIBE","params":["btcusdt@depth@100ms","btcusdt@aggTrade","ethusdt@depth@100ms","ethusdt@aggTrade"]}"#
        );
        assert_eq!(
            request("SUBSCRIBE", &symbols[..1], &[STATISTICS], true),
            r#"{"id":1,"method":"SUBSCRIBE","params":["btcusdt@ticker","!contractInfo"]}"#
        );
    }
}
