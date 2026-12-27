#![forbid(unsafe_code)]

//! Instruments that share several connections, for an exchange that takes only a few of them on
//! each. If one connection is lost, only its instruments become stale.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use hw_types::SourceStatus;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::session::HEARTBEAT;
use crate::{
    run_managed_ws, Ended, Feed, Listed, ListedStatuses, Listing, ManagedWsConfig, Selected,
    WsEvent,
};

/// A feed for [`Groups`]. Its [`Feed::subscriptions`] are what belongs to no instrument. They
/// are sent on the first connection only.
pub trait GroupedFeed: Feed {
    fn selected(&mut self) -> &mut Selected;

    /// Returns the number under which the instrument is published.
    fn register(&mut self, name: &str, listed: &Listed) -> u32;

    /// Its messages are not for anyone any more.
    fn forget(&mut self, name: &str);

    /// Forget the order books of these instruments. Returns their numbers.
    fn reset_books_of(&mut self, names: &[String]) -> Vec<u32>;

    /// The instruments of a connection change: what to send on it. After a connect, `before` is
    /// empty.
    fn change(&mut self, before: &[String], after: &[String]) -> Vec<String>;

    /// Like [`Feed::on_text`], for a message on the connection of these instruments. An exchange
    /// may send data of others there too.
    fn on_text_of(&mut self, _names: &[String], text: &str) -> Vec<String> {
        self.on_text(text)
    }
}

/// The instruments of one connection.
struct Group {
    names: Vec<String>,
    is_up: bool,
    /// The connection ends with it.
    outbound: UnboundedSender<String>,
}

impl Group {
    fn send(&self, requests: Vec<String>) {
        for request in requests {
            // Fails only once the websocket task has ended, which ends the session too.
            drop(self.outbound.send(request));
        }
    }
}

/// The connections of a feed. They end with this value.
pub struct Groups<F> {
    feed: F,
    config: ManagedWsConfig,
    /// The most instruments on a connection.
    size: usize,
    groups: BTreeMap<usize, Group>,
    /// The number of the next connection. None is used again, so late events find nothing.
    next: usize,
    shutdown: Arc<AtomicBool>,
    events: UnboundedSender<(usize, WsEvent)>,
    received: UnboundedReceiver<(usize, WsEvent)>,
}

impl<F> Drop for Groups<F> {
    fn drop(&mut self) {
        // ORDERING: a plain stop flag for the websocket tasks; no other data goes with it.
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

impl<F: GroupedFeed> Groups<F> {
    /// Connect for the registered instruments `names`, with at most `size` on a connection.
    pub fn new(feed: F, config: ManagedWsConfig, size: usize, names: Vec<String>) -> Self {
        let (events, received) = mpsc::unbounded_channel();
        let mut groups = Self {
            feed,
            config,
            size: size.max(1),
            groups: BTreeMap::new(),
            next: 0,
            shutdown: Arc::new(AtomicBool::new(false)),
            events,
            received,
        };
        // Also without an instrument: it tells of new ones.
        groups.open();
        groups.add(names);
        groups
    }

    /// Publish until `hw-core` restarts or the user stops it, with the `statuses` of
    /// [`crate::watch_statuses`].
    pub async fn run_with_statuses(self, statuses: UnboundedReceiver<ListedStatuses>) -> Ended {
        let apply = |groups: &mut Self, answer| groups.feed.publisher().emit_statuses(&answer);
        self.run(statuses, apply).await
    }

    /// Like [`Groups::run_with_statuses`], with the `listings` of [`Selected::watch_listings`].
    pub async fn run_with_listings(self, listings: UnboundedReceiver<Listing>) -> Ended {
        self.run(listings, Self::on_listing).await
    }

    async fn run<T>(
        mut self,
        mut answers: UnboundedReceiver<T>,
        apply: impl Fn(&mut Self, T),
    ) -> Ended {
        let mut heartbeat = tokio::time::interval(HEARTBEAT);
        loop {
            tokio::select! {
                // CANCEL-SAFE: `ctrl_c`, `tick` and `recv` lose nothing when another branch wins.
                _ = tokio::signal::ctrl_c() => return Ended::Finished,
                _ = heartbeat.tick() => {
                    self.feed.publisher().heartbeat();
                    if self.feed.publisher().must_start_over() {
                        return Ended::StartOver;
                    }
                }
                Some(answer) = answers.recv() => apply(&mut self, answer),
                Some((number, event)) = self.received.recv() => self.on_event(number, event),
            }
        }
    }

    /// How many instruments are published.
    #[must_use]
    pub fn count(&self) -> usize {
        self.groups.values().map(|group| group.names.len()).sum()
    }

    /// Publish what the list of the exchange changes. The first list may come before the
    /// connections work.
    pub fn on_listing(&mut self, listing: Listing) {
        let update = self.feed.selected().update(listing);
        self.feed.publisher().emit_statuses(&update.statuses);
        let gone: Vec<String> = update.gone.iter().map(|w| w.name.clone()).collect();
        self.remove(&gone);
        for watched in update.gone {
            self.feed.forget(&watched.name);
            self.feed.publisher().retire(watched.local_id);
        }
        let mut added = Vec::with_capacity(update.added.len());
        for (name, listed) in update.added {
            let local_id = self.feed.register(&name, &listed);
            self.feed.selected().watch(listed.watched(&name, local_id));
            added.push(name);
        }
        self.add(added);
        self.close_empty();
    }

    /// Ask for more instruments: on the connections that have room, and then on new ones.
    fn add(&mut self, names: Vec<String>) {
        let known: Vec<usize> = self.groups.keys().copied().collect();
        let mut rest = names;
        for number in known {
            rest = self.fill(number, rest);
        }
        while !rest.is_empty() {
            let number = self.open();
            rest = self.fill(number, rest);
        }
    }

    /// Returns the names for which there is no room.
    fn fill(&mut self, number: usize, mut names: Vec<String>) -> Vec<String> {
        let Some(group) = self.groups.get_mut(&number) else {
            return names;
        };
        let room = self.size.saturating_sub(group.names.len());
        let rest = names.split_off(room.min(names.len()));
        if names.is_empty() {
            return rest;
        }
        let before = group.names.clone();
        group.names.extend_from_slice(&names);
        if group.is_up {
            let local_ids = self.feed.reset_books_of(&names);
            self.feed.publisher().connected_for(&local_ids);
            group.send(self.feed.change(&before, &group.names));
        }
        rest
    }

    /// End the subscriptions of `names`.
    fn remove(&mut self, names: &[String]) {
        for group in self.groups.values_mut() {
            let before = group.names.clone();
            group.names.retain(|name| !names.contains(name));
            if group.is_up && group.names.len() != before.len() {
                group.send(self.feed.change(&before, &group.names));
            }
        }
    }

    /// End the connections that have nothing left, but not the first one.
    fn close_empty(&mut self) {
        let was_up = self.all_up();
        self.groups
            .retain(|number, group| *number == 0 || !group.names.is_empty());
        if !was_up {
            self.report_online();
        }
    }

    /// Returns the number of a new connection.
    fn open(&mut self) -> usize {
        let number = self.next;
        self.next = number.saturating_add(1);
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let mut config = self.config.clone();
        config.name = format!("{}-{number}", config.name);
        let shutdown = Arc::clone(&self.shutdown);
        tokio::spawn(run_managed_ws(config, shutdown, events_tx, outbound_rx));
        let events = self.events.clone();
        tokio::spawn(async move {
            while let Some(event) = events_rx.recv().await {
                // Fails only once the session has ended.
                if events.send((number, event)).is_err() {
                    return;
                }
            }
        });
        let group = Group {
            names: Vec::new(),
            is_up: false,
            outbound,
        };
        self.groups.insert(number, group);
        number
    }

    fn on_event(&mut self, number: usize, event: WsEvent) {
        match event {
            WsEvent::Connected => self.on_connected(number),
            WsEvent::Text(text) => {
                // Without a group, the connection has just been given up.
                if let Some(group) = self.groups.get(&number) {
                    group.send(self.feed.on_text_of(&group.names, &text));
                }
            }
            WsEvent::Binary(_) => {}
            WsEvent::Disconnected(_) => self.on_disconnected(number),
        }
    }

    fn on_connected(&mut self, number: usize) {
        let Some(group) = self.groups.get_mut(&number) else {
            return;
        };
        group.is_up = true;
        let local_ids = self.feed.reset_books_of(&group.names);
        self.feed.publisher().connected_for(&local_ids);
        self.feed.publisher().emit_status(SourceStatus::ResyncBegin);
        if number == 0 {
            group.send(self.feed.subscriptions());
        }
        if !group.names.is_empty() {
            group.send(self.feed.change(&[], &group.names));
        }
        self.feed.publisher().emit_status(SourceStatus::ResyncEnd);
        self.report_online();
    }

    fn on_disconnected(&mut self, number: usize) {
        let Some(group) = self.groups.get_mut(&number) else {
            return;
        };
        group.is_up = false;
        let local_ids = self.feed.reset_books_of(&group.names);
        if !self.groups.values().any(|g| g.is_up) {
            self.feed.publisher().emit_status(SourceStatus::Stale);
        }
        self.feed.publisher().connection_lost_for(&local_ids, true);
    }

    fn all_up(&self) -> bool {
        self.groups.values().all(|group| group.is_up)
    }

    fn report_online(&mut self) {
        if self.all_up() {
            self.feed.publisher().emit_status(SourceStatus::Online);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{changed_topics, CryptoShmPublisher, PingStrategy, Selection, TradingStatus};
    use hw_types::{BookLevelOp, InstrumentClass, RecordKind, SourceId};

    const PLAIN: Listed = Listed {
        px_decimals: 2,
        qty_decimals: 2,
        refs: Vec::new(),
        is_dated: false,
        status: TradingStatus::Trading,
    };

    struct Fake {
        shm: CryptoShmPublisher,
        selected: Selected,
        ids: BTreeMap<String, u32>,
    }

    impl Feed for Fake {
        fn publisher(&mut self) -> &mut CryptoShmPublisher {
            &mut self.shm
        }

        fn reset_books(&mut self) {}

        fn subscriptions(&mut self) -> Vec<String> {
            vec!["common".into()]
        }

        /// The message is the name of an instrument, whose book is then there.
        fn on_text(&mut self, text: &str) -> Vec<String> {
            let op = BookLevelOp::default();
            self.shm.emit_book_ops(self.ids[text], 1, 1, &[op]);
            vec![format!("answer {text}")]
        }
    }

    impl GroupedFeed for Fake {
        fn selected(&mut self) -> &mut Selected {
            &mut self.selected
        }

        fn register(&mut self, name: &str, _: &Listed) -> u32 {
            let class = InstrumentClass::Perpetual;
            let source = SourceId::BitgetFut;
            let id = self.shm.register_instrument(name, source, class, 2, 2, &[]);
            self.ids.insert(name.into(), id);
            id
        }

        fn forget(&mut self, name: &str) {
            self.ids.remove(name);
        }

        fn reset_books_of(&mut self, names: &[String]) -> Vec<u32> {
            names.iter().map(|name| self.ids[name]).collect()
        }

        fn change(&mut self, before: &[String], after: &[String]) -> Vec<String> {
            let (new, ended) = changed_topics(before, after);
            let of = |(sign, names): (&str, Vec<String>)| format!("{sign}{}", names.join(","));
            let changes = [("-", ended), ("+", new)].into_iter();
            changes
                .filter(|(_, names)| !names.is_empty())
                .map(of)
                .collect()
        }
    }

    /// Nothing listens at the address, so all events come from the tests.
    fn groups() -> Groups<Fake> {
        let selection = Selection::new("", "*", 100).unwrap();
        let feed = Fake {
            shm: CryptoShmPublisher::in_memory(SourceId::BitgetFut),
            selected: Selected::new("fake", selection),
            ids: BTreeMap::new(),
        };
        let config = ManagedWsConfig::new("fake", "ws://127.0.0.1:1", PingStrategy::Disabled);
        Groups::new(feed, config, 2, Vec::new())
    }

    fn list(groups: &mut Groups<Fake>, names: &[&str]) {
        let of = |name: &&str| ((*name).to_owned(), PLAIN);
        groups.on_listing(names.iter().map(of).collect());
    }

    /// The connection works. Returns what is sent over it.
    fn connect(groups: &mut Groups<Fake>, number: usize) -> UnboundedReceiver<String> {
        let (outbound, sent) = mpsc::unbounded_channel();
        groups.groups.get_mut(&number).unwrap().outbound = outbound;
        groups.on_event(number, WsEvent::Connected);
        sent
    }

    fn all(sent: &mut UnboundedReceiver<String>) -> Vec<String> {
        std::iter::from_fn(|| sent.try_recv().ok()).collect()
    }

    fn split(groups: &Groups<Fake>) -> Vec<(usize, String)> {
        let of = |(number, group): (&usize, &Group)| (*number, group.names.join(","));
        groups.groups.iter().map(of).collect()
    }

    /// The status marks since the last call: the number of the instrument, 0 for the source.
    fn marks(groups: &mut Groups<Fake>) -> Vec<(u32, u8)> {
        let slots = groups.feed.shm.take_mem_slots();
        let marks = slots.iter().filter(|s| s.kind() == RecordKind::Status);
        let of = |s: &hw_types::BusSlot| (s.hdr.inst, s.as_status().unwrap().status);
        marks.map(of).filter(|(_, s)| !is_resync(*s)).collect()
    }

    fn is_resync(status: u8) -> bool {
        [SourceStatus::ResyncBegin, SourceStatus::ResyncEnd]
            .contains(&SourceStatus::from_u8(status))
    }

    #[tokio::test]
    async fn instruments_are_spread_over_connections() {
        let mut groups = groups();
        assert_eq!(split(&groups), [(0, String::new())]);
        list(&mut groups, &["A", "B", "C", "D", "E"]);
        let expected = [(0, "A,B"), (1, "C,D"), (2, "E")].map(|(n, s)| (n, s.to_owned()));
        assert_eq!(split(&groups), expected);
        assert_eq!(groups.count(), 5);

        let mut first = connect(&mut groups, 0);
        let mut last = connect(&mut groups, 2);
        assert_eq!(all(&mut first), ["common", "+A,B"]);
        assert_eq!(all(&mut last), ["+E"]);

        // One finds room on a connection, and the other needs a new one.
        list(&mut groups, &["A", "B", "C", "D", "E", "F", "G"]);
        assert_eq!(all(&mut last), ["+F"]);
        assert!(all(&mut first).is_empty());
        assert_eq!(split(&groups)[3], (3, "G".into()));
        groups.on_event(2, WsEvent::Text("F".into()));
        assert_eq!(all(&mut last), ["answer F"]);
        assert!(all(&mut first).is_empty());
    }

    #[tokio::test]
    async fn a_lost_connection_makes_only_its_instruments_stale() {
        let online = SourceStatus::Online.as_u8();
        let stale = SourceStatus::Stale.as_u8();
        let mut groups = groups();
        list(&mut groups, &["A", "B", "C"]);
        let _first = connect(&mut groups, 0);
        assert_eq!(marks(&mut groups), []);
        let _second = connect(&mut groups, 1);
        assert_eq!(marks(&mut groups), [(0, online)]);
        for name in ["A", "B", "C"] {
            groups.on_event(1, WsEvent::Text(name.into()));
        }
        marks(&mut groups);

        groups.on_event(1, WsEvent::Disconnected("test".into()));
        assert_eq!(marks(&mut groups), [(3, stale)]);
        groups.on_event(0, WsEvent::Disconnected("test".into()));
        assert_eq!(marks(&mut groups), [(0, stale), (1, stale), (2, stale)]);
        groups.on_event(1, WsEvent::Connected);
        assert_eq!(marks(&mut groups), []);
        groups.on_event(0, WsEvent::Connected);
        assert_eq!(marks(&mut groups), [(0, online)]);
    }

    #[tokio::test]
    async fn an_empty_connection_ends_but_not_the_first() {
        let mut groups = groups();
        list(&mut groups, &["A", "B", "C", "D"]);
        let mut first = connect(&mut groups, 0);
        let mut second = connect(&mut groups, 1);
        all(&mut first);
        // Not listed twice in a row.
        list(&mut groups, &["C"]);
        list(&mut groups, &["C"]);
        assert_eq!(all(&mut first), ["-A,B"]);
        assert_eq!(split(&groups), [(0, String::new()), (1, "C".into())]);
        list(&mut groups, &["E"]);
        list(&mut groups, &["E"]);
        assert_eq!(all(&mut first), ["+E"]);
        assert_eq!(all(&mut second), ["+C,D", "-D", "-C"]);
        assert!(second.is_closed());
        assert_eq!(split(&groups), [(0, "E".into())]);
        // Its last event comes late.
        groups.on_event(1, WsEvent::Disconnected("test".into()));
        list(&mut groups, &["E", "F", "G"]);
        assert_eq!(split(&groups), [(0, "E,F".into()), (2, "G".into())]);
    }
}
