#![forbid(unsafe_code)]

//! Instruments chosen by a pattern, which come and go while an adapter runs.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use log::{info, warn};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::Notify;

use crate::listing::{Listed, Listing};
use crate::parse_names;
use crate::status::{
    compare, ListedStatuses, Missing, Statuses, TradingStatus, Watched, STATUS_INTERVAL,
};

/// The least time between two requests for the list.
const MIN_INTERVAL: Duration = Duration::from_secs(5);

/// Which instruments of an exchange to publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    names: Vec<String>,
    patterns: Vec<String>,
    max: usize,
    with_halted: bool,
}

impl Selection {
    /// Fixed `names` and `patterns`, both comma-separated, and at most `max` instruments.
    /// A `*` in a pattern stands for any characters.
    ///
    /// # Errors
    ///
    /// Without a pattern, or if `max` has no room for the names and one instrument more.
    pub fn new(names: &str, patterns: &str, max: usize) -> Result<Self> {
        Self::from_lists(parse_names(names), parse_names(patterns), max)
    }

    /// Like [`Selection::new`], for an exchange whose names also have lower-case letters.
    ///
    /// # Errors
    ///
    /// The same as those of [`Selection::new`].
    pub fn from_lists(names: Vec<String>, patterns: Vec<String>, max: usize) -> Result<Self> {
        if patterns.is_empty() {
            bail!("--select must contain at least one pattern");
        }
        if max <= names.len() {
            bail!("--max-instruments {max} leaves no room for --select");
        }
        Ok(Self {
            names,
            patterns,
            max,
            with_halted: true,
        })
    }

    /// The patterns choose a halted instrument only once it is traded, for an exchange that
    /// never takes ended instruments off its list. Those chosen before stay.
    #[must_use]
    pub fn without_halted(mut self) -> Self {
        self.with_halted = false;
        self
    }

    /// Names and patterns, to find out which lists to ask for.
    #[must_use]
    pub fn terms(&self) -> Vec<String> {
        self.names.iter().chain(&self.patterns).cloned().collect()
    }

    fn chooses(&self, name: &str, status: TradingStatus) -> bool {
        let is_match = |pattern: &String| matches_pattern(pattern, name);
        let by_pattern = self.with_halted || status != TradingStatus::Halted;
        status != TradingStatus::Closed
            && (self.names.iter().any(|fixed| fixed == name)
                || (by_pattern && self.patterns.iter().any(is_match)))
    }
}

/// Whether `name` is `pattern`, in which every `*` stands for any characters.
#[must_use]
pub fn matches_pattern(pattern: &str, name: &str) -> bool {
    let Some((start, rest)) = pattern.split_once('*') else {
        return pattern == name;
    };
    let Some(mut name) = name.strip_prefix(start) else {
        return false;
    };
    let (middle, end) = rest.rsplit_once('*').unwrap_or(("", rest));
    for part in middle.split('*') {
        // The first place is the best one: it leaves the most for the other parts.
        let Some((_, after)) = name.split_once(part) else {
            return false;
        };
        name = after;
    }
    name.ends_with(end)
}

/// What an answer of the exchange means for a [`Selected`].
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Update {
    pub statuses: ListedStatuses,
    /// Over, or no longer listed. They are not watched any more.
    pub gone: Vec<Watched>,
    /// To register, and then to [`Selected::watch`].
    pub added: Vec<(String, Listed)>,
}

/// The instruments that a [`Selection`] has chosen so far.
#[derive(Debug)]
pub struct Selected {
    venue: &'static str,
    selection: Selection,
    watched: Vec<Watched>,
    missing: Missing,
    left_out: usize,
    ask_now: Arc<Notify>,
}

impl Selected {
    #[must_use]
    pub fn new(venue: &'static str, selection: Selection) -> Self {
        Self {
            venue,
            selection,
            watched: Vec::new(),
            missing: Missing::new(STATUS_INTERVAL),
            left_out: 0,
            ask_now: Arc::new(Notify::new()),
        }
    }

    /// For an adapter with fixed names only: it chooses nothing.
    #[must_use]
    pub fn nothing(venue: &'static str) -> Self {
        let selection = Selection {
            names: Vec::new(),
            patterns: Vec::new(),
            max: 0,
            with_halted: true,
        };
        Self::new(venue, selection)
    }

    /// The names of the instruments, in the order in which they came.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.watched.iter().map(|w| w.name.clone()).collect()
    }

    pub fn watch(&mut self, watched: Watched) {
        self.watched.push(watched);
    }

    /// Compare the instruments with the list of the exchange.
    pub fn update(&mut self, listing: Listing) -> Update {
        let of = |(name, listed): (&String, &Listed)| (name.clone(), listed.status);
        let listed: Statuses = listing.iter().map(of).collect();
        let statuses = compare(self.venue, &mut self.watched, &mut self.missing, &listed);
        // Also those that were missing for too long.
        let ended = |w: &mut Watched| w.status == TradingStatus::Closed;
        let gone: Vec<Watched> = self.watched.extract_if(.., ended).collect();
        for watched in &gone {
            self.missing.forget(watched.local_id);
        }
        Update {
            added: self.choose(listing),
            statuses,
            gone,
        }
    }

    /// New instruments: first the fixed names, then the others by name, while there is room.
    fn choose(&mut self, listing: Listing) -> Vec<(String, Listed)> {
        let known: BTreeSet<&str> = self.watched.iter().map(|w| w.name.as_str()).collect();
        let is_new = |(name, listed): &(String, Listed)| {
            !known.contains(name.as_str()) && self.selection.chooses(name, listed.status)
        };
        let mut found: Vec<_> = listing.into_iter().filter(is_new).collect();
        // Stable, so the others stay in the order of their names.
        found.sort_by_key(|(name, _)| !self.selection.names.contains(name));
        let room = self.selection.max.saturating_sub(self.watched.len());
        let rest = found.split_off(room.min(found.len()));
        if rest.len() != self.left_out {
            self.left_out = rest.len();
            self.report_left_out(&rest);
        }
        for (name, _) in found.iter().filter(|_| !self.watched.is_empty()) {
            info!("[{}] {name} is new", self.venue);
        }
        found
    }

    fn report_left_out(&self, rest: &[(String, Listed)]) {
        let (venue, max) = (self.venue, self.selection.max);
        match rest.first() {
            Some((name, _)) => warn!(
                "[{venue}] --max-instruments {max} is reached: {} are left out, such as {name}",
                rest.len()
            ),
            None => info!("[{venue}] all selected instruments are published"),
        }
    }

    /// The exchange has named an instrument over the websocket. If it is a new one, the list is
    /// asked for at once.
    pub fn heard_of(&self, name: &str, status: TradingStatus) {
        let is_full = self.watched.len() >= self.selection.max;
        if !is_full
            && self.selection.chooses(name, status)
            && !self.watched.iter().any(|w| w.name == name)
        {
            self.ask_now.notify_one();
        }
    }

    /// Ask the exchange for its list `every` so often, and when it names a new instrument.
    /// Ends with the receiver.
    pub fn watch_listings<F, A>(&mut self, every: Duration, ask: F) -> UnboundedReceiver<Listing>
    where
        F: Fn() -> A + Send + Sync + 'static,
        A: Future<Output = Result<Listing>> + Send,
    {
        self.missing = Missing::new(every);
        let (sender, receiver) = mpsc::unbounded_channel();
        let (venue, ask_now) = (self.venue, Arc::clone(&self.ask_now));
        tokio::spawn(async move {
            let least = MIN_INTERVAL.min(every);
            loop {
                let next = async {
                    tokio::time::sleep(least).await;
                    // CANCEL-SAFE: a notice that comes too late is answered by the next list.
                    drop(
                        tokio::time::timeout(every.saturating_sub(least), ask_now.notified()).await,
                    );
                    ask().await
                };
                let answer = tokio::select! {
                    // CANCEL-SAFE: the task ends when the answer loses.
                    () = sender.closed() => return,
                    answer = next => answer,
                };
                match answer {
                    Ok(listing) => {
                        if sender.send(listing).is_err() {
                            return;
                        }
                    }
                    Err(e) => warn!("[{venue}] no list of instruments: {e:#}"),
                }
            }
        });
        receiver
    }
}

/// What to subscribe to and what to end, to get from the topics `before` to `after`.
#[must_use]
pub fn changed_topics<T: Clone + ToString>(before: &[T], after: &[T]) -> (Vec<T>, Vec<T>) {
    let without = |all: &[T], known: &[T]| {
        let known: BTreeSet<String> = known.iter().map(T::to_string).collect();
        let is_new = |topic: &&T| !known.contains(&topic.to_string());
        all.iter().filter(is_new).cloned().collect::<Vec<T>>()
    };
    (without(after, before), without(before, after))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};

    fn listing(names: &[&str]) -> Listing {
        let listed = Listed::new("1", "1").unwrap();
        let of = |name: &&str| {
            let listed = listed.clone().with_status(TradingStatus::Trading);
            ((*name).to_owned(), listed)
        };
        names.iter().map(of).collect()
    }

    /// Take over an update as an adapter does. Returns what is new and what is gone.
    fn follow(selected: &mut Selected, names: &[&str]) -> (Vec<String>, Vec<String>) {
        let update = selected.update(listing(names));
        let mut added = Vec::new();
        for (name, listed) in update.added {
            // Any number that is not used yet.
            let local_id = u32::try_from(name.len() * 1000 + selected.names().len()).unwrap();
            selected.watch(listed.watched(&name, local_id));
            added.push(name);
        }
        (added, update.gone.into_iter().map(|w| w.name).collect())
    }

    #[test]
    fn a_star_stands_for_any_characters() {
        for (pattern, name, expected) in [
            ("BTC-*", "BTC-27MAR27", true),
            ("BTC-*", "BTC_USDC", false),
            ("*", "X", true),
            ("BTC-*-C", "BTC-27MAR27-50000-C", true),
            ("BTC-*-C", "BTC-27MAR27-50000-P", false),
            ("*27*50*", "BTC-27MAR27-50000-P", true),
            ("*50*27", "BTC-27MAR27-50000-P", false),
            ("AB*BA", "ABA", false),
            ("AB*BA", "ABBA", true),
            ("BTC", "BTC", true),
            ("BTC", "BTCX", false),
            ("A**B", "AXB", true),
        ] {
            assert_eq!(matches_pattern(pattern, name), expected, "{pattern} {name}");
        }
    }

    #[test]
    fn a_selection_needs_a_pattern_and_room() {
        assert!(Selection::new("A", " , ", 5).is_err());
        assert!(Selection::new("A,B", "C*", 2).is_err());
        let selection = Selection::new("a", "b*", 2).unwrap();
        assert_eq!(selection.terms(), ["A", "B*"]);
    }

    #[test]
    fn instruments_come_and_go() {
        let selection = Selection::new("Z", "B*", 3).unwrap();
        let mut selected = Selected::new("test", selection);
        let names = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
        // The fixed name comes first, and there is room for two more.
        let first = follow(&mut selected, &["A", "B1", "B22", "B333", "Z"]);
        assert_eq!(first, (names(&["Z", "B1", "B22"]), vec![]));
        // One answer without it can be a fault of the exchange.
        let others = ["B22", "B333", "Z"];
        assert_eq!(follow(&mut selected, &others), (vec![], vec![]));
        assert_eq!(
            follow(&mut selected, &others),
            (names(&["B333"]), names(&["B1"]))
        );
        assert_eq!(selected.names(), ["Z", "B22", "B333"]);
        assert_eq!(follow(&mut selected, &others), (vec![], vec![]));
    }

    #[test]
    fn what_is_over_is_not_chosen() {
        let selection = Selection::new("", "*", 3).unwrap();
        let mut selected = Selected::new("test", selection);
        let mut listing = listing(&["A", "B"]);
        listing.get_mut("A").unwrap().status = TradingStatus::Closed;
        let added = selected.update(listing).added;
        assert_eq!(
            added.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            ["B"]
        );
    }

    #[test]
    fn what_ends_makes_room_at_once() {
        let mut selected = Selected::new("test", Selection::new("", "*", 1).unwrap());
        follow(&mut selected, &["A", "BB"]);
        let mut listing = listing(&["A", "BB"]);
        listing.get_mut("A").unwrap().status = TradingStatus::Closed;
        let update = selected.update(listing);
        assert_eq!(update.statuses[0].status, TradingStatus::Closed);
        assert_eq!(update.gone[0].name, "A");
        assert_eq!(update.added[0].0, "BB");
    }

    #[test]
    fn halted_instruments_can_be_left_out_until_they_are_traded() {
        let selection = Selection::new("A", "*", 3).unwrap().without_halted();
        let mut selected = Selected::new("test", selection);
        let mut halted = listing(&["A", "BB"]);
        for listed in halted.values_mut() {
            listed.status = TradingStatus::Halted;
        }
        // The user has named A.
        let added = selected.update(halted.clone()).added;
        assert_eq!((added.len(), added[0].0.as_str()), (1, "A"));
        let traded = follow(&mut selected, &["A", "BB"]).0;
        assert_eq!(traded, ["A", "BB"]);
        // A halt does not end it.
        let update = selected.update(halted);
        assert_eq!((update.gone.len(), update.added.len()), (0, 0));
    }

    #[tokio::test]
    async fn a_new_name_makes_it_ask_at_once() {
        let mut selected = Selected::new("test", Selection::new("", "B*", 2).unwrap());
        follow(&mut selected, &["B1"]);
        let asked = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&asked);
        tokio::time::pause();
        let mut listings = selected.watch_listings(Duration::from_secs(3600), move || {
            count.fetch_add(1, Ordering::Relaxed);
            async { Ok(Listing::new()) }
        });
        // None of these is a new one.
        selected.heard_of("A", TradingStatus::Trading);
        selected.heard_of("B1", TradingStatus::Trading);
        selected.heard_of("B2", TradingStatus::Closed);
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(asked.load(Ordering::Relaxed), 0);
        selected.heard_of("B2", TradingStatus::PreOpen);
        let soon = tokio::time::timeout(Duration::from_secs(1), listings.recv());
        assert!(soon.await.unwrap().is_some());
    }

    #[test]
    fn only_changed_topics_are_sent() {
        let (new, ended) = changed_topics(&["a", "b"], &["b", "c"]);
        assert_eq!((new, ended), (vec!["c"], vec!["a"]));
    }
}
