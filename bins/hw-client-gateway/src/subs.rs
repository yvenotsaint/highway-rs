//! What one client has subscribed to, and what of it has changed since it was last sent.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::hash_map::Entry;
use hashbrown::HashMap;
use hw_gateway::parse_ob_prefix;
use hw_gateway::rbac::glob_match;
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::stream_class::{CLASS_BOOK, CLASS_KV, CLASS_TRADE};
use hw_types::InstrumentId;

pub(crate) const MAX_INTERVAL: Duration = Duration::from_secs(60);

/// How often values and books are sent.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Intervals {
    /// If a client names none.
    pub(crate) usual: Duration,
    /// The shortest that a client gets.
    pub(crate) shortest: Duration,
    /// The shortest for the users that may have fast data.
    pub(crate) fast: Duration,
}

impl Intervals {
    /// What a client gets that asks for `throttle_ms`.
    pub(crate) fn grant(&self, throttle_ms: u32, is_fast: bool) -> Duration {
        let shortest = if is_fast { self.fast } else { self.shortest };
        match throttle_ms {
            0 => self.usual,
            ms => Duration::from_millis(ms.into())
                .max(shortest)
                .min(MAX_INTERVAL),
        }
    }
}

pub(crate) const MAX_INSTRUMENTS: usize = 2_000;
pub(crate) const MAX_REQUESTS: usize = 1_000;

/// Bytes of one pattern. A path has at most 64.
pub(crate) const MAX_PATTERN_BYTES: usize = 256;

/// Bytes of all patterns of a client.
pub(crate) const MAX_PATTERNS_BYTES: usize = 64 * 1024;

/// What a request asks for on each instrument it matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wanted {
    keys: u128,
    classes: u8,
    /// `0` means all levels.
    pub(crate) depth: u8,
    every: Duration,
}

impl Wanted {
    fn wants(self, class: u8) -> bool {
        self.classes & class != 0
    }

    /// The keys to send as values.
    pub(crate) fn values(self) -> u128 {
        if self.wants(CLASS_KV) {
            self.keys
        } else {
            0
        }
    }

    /// Those of `changes` that are asked for.
    fn of(self, changes: Changes) -> Changes {
        Changes {
            keys: changes.keys & self.values(),
            book: changes.book && self.wants(CLASS_BOOK),
        }
    }

    pub(crate) fn wants_trades(self) -> bool {
        self.wants(CLASS_TRADE)
    }

    /// Whether the value that says whether the instrument is stale is asked for.
    pub(crate) fn wants_status(self) -> bool {
        self.values() & (1 << KEY_SRC_STATUS) != 0
    }

    /// What two requests ask for together.
    fn merged(self, other: Self) -> Self {
        let depth = match (self.wants(CLASS_BOOK), other.wants(CLASS_BOOK)) {
            (true, false) => self.depth,
            (false, _) => other.depth,
            (true, true) if self.depth == 0 || other.depth == 0 => 0,
            (true, true) => self.depth.max(other.depth),
        };
        Self {
            keys: self.values() | other.values(),
            classes: self.classes | other.classes,
            depth,
            every: self.every.min(other.every),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Request {
    id: u32,
    /// In upper case, without the prefix for order books.
    pub(crate) pattern: Arc<str>,
    wanted: Wanted,
}

impl Request {
    /// `pattern` can have a prefix for order books, such as `OB10.`, as at the hub.
    pub(crate) fn new(id: u32, every: Duration, keys: u128, classes: u8, pattern: &str) -> Self {
        let mut wanted = Wanted {
            keys,
            classes,
            depth: 0,
            every,
        };
        let mut path = pattern;
        if let Some((depth, rest)) = parse_ob_prefix(pattern) {
            path = rest;
            wanted.classes = CLASS_BOOK;
            // Always fits: a prefix names at most 50 levels.
            wanted.depth = u8::try_from(depth.unwrap_or(0)).unwrap_or(u8::MAX);
        }
        Self {
            id,
            pattern: path.trim().to_ascii_uppercase().into(),
            wanted,
        }
    }

    pub(crate) fn is_wildcard(&self) -> bool {
        self.pattern.contains('*')
    }

    fn matches(&self, path: &str) -> bool {
        *self.pattern == *path || (self.is_wildcard() && glob_match(&self.pattern, path))
    }
}

/// What of an instrument has changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Changes {
    pub(crate) keys: u128,
    pub(crate) book: bool,
}

impl Changes {
    fn is_none(self) -> bool {
        self.keys == 0 && !self.book
    }
}

/// What became of changes that were offered to the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sent {
    All,
    /// All but the book, which is in the middle of an update.
    NotBook,
    /// Nothing, and nothing else fits either.
    NoRoom,
}

/// Changes of an instrument that were not sent yet.
struct Pending {
    changes: Changes,
    /// Whether the interval is over.
    is_due: bool,
}

/// The instruments of an interval.
struct Group {
    every: Duration,
    next: Instant,
    /// Those that changed and wait for `next`.
    waiting: Vec<InstrumentId>,
}

struct Known {
    path: Arc<str>,
    wanted: Wanted,
    /// Whether it is in `Subscriptions::held`.
    is_held: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SubsError {
    TooManyInstruments,
    TooManyRequests,
}

#[derive(Default)]
pub(crate) struct Subscriptions {
    /// At most `MAX_REQUESTS`.
    requests: Vec<Request>,
    /// What the requests ask for together, by full paths and by patterns with a wildcard.
    exact: HashMap<Arc<str>, Wanted, RandomState>,
    wide: HashMap<Arc<str>, Wanted, RandomState>,
    /// At most `MAX_INSTRUMENTS`.
    by_inst: HashMap<InstrumentId, Known, RandomState>,
    /// At most one for each request.
    groups: Vec<Group>,
    // INVARIANT: every instrument in here is once in `due` or in one `waiting`, by `is_due`.
    changed: HashMap<InstrumentId, Pending, RandomState>,
    /// Those whose turn has come, of all intervals. What finds no room keeps its place, so
    /// that every instrument is sent at some time, however much changes.
    due: VecDeque<InstrumentId>,
    /// Books that wait for the end of an update. They are tried every time, apart from the
    /// others, which keep their intervals.
    held: Vec<InstrumentId>,
}

impl Subscriptions {
    pub(crate) fn get(&self, inst: InstrumentId) -> Option<Wanted> {
        self.by_inst.get(&inst).map(|known| known.wanted)
    }

    pub(crate) fn instruments(&self) -> impl Iterator<Item = InstrumentId> + '_ {
        self.by_inst.keys().copied()
    }

    /// The length of all patterns.
    pub(crate) fn pattern_bytes(&self) -> usize {
        let lengths = self.requests.iter().map(|r| r.pattern.len());
        lengths.fold(0, usize::saturating_add)
    }

    pub(crate) fn wants_trades(&self) -> bool {
        self.requests.iter().any(|r| r.wanted.wants_trades())
    }

    /// Add `request`, which matches `found` now. Returns the instruments that are new for
    /// this client. After an error nothing has changed.
    pub(crate) fn add(
        &mut self,
        request: Request,
        found: &[(InstrumentId, Arc<str>)],
        now: Instant,
    ) -> Result<Vec<InstrumentId>, SubsError> {
        if self.requests.len() >= MAX_REQUESTS {
            return Err(SubsError::TooManyRequests);
        }
        let is_new = |inst: &InstrumentId| !self.by_inst.contains_key(inst);
        let new: Vec<_> = found.iter().map(|f| f.0).filter(is_new).collect();
        if self.by_inst.len().saturating_add(new.len()) > MAX_INSTRUMENTS {
            return Err(SubsError::TooManyInstruments);
        }
        // The interval of an instrument is always that of a request, so its group exists.
        self.start_group(request.wanted.every, now);
        for (inst, path) in found {
            self.want(*inst, path, request.wanted, now);
        }
        // Those that need not wait any more.
        let (groups, changed) = (&mut self.groups, &self.changed);
        for group in groups {
            let waits =
                |inst: &InstrumentId| changed.get(inst).is_some_and(|pending| !pending.is_due);
            group.waiting.retain(waits);
        }
        self.ask(&request);
        self.requests.push(request);
        Ok(new)
    }

    /// An instrument has been registered. Returns whether it is new for this client.
    pub(crate) fn registered(
        &mut self,
        inst: InstrumentId,
        path: &Arc<str>,
        now: Instant,
    ) -> Result<bool, SubsError> {
        if self.by_inst.contains_key(&inst) {
            return Ok(false);
        }
        let Some(wanted) = self.wanted_for(path) else {
            return Ok(false);
        };
        if self.by_inst.len() >= MAX_INSTRUMENTS {
            return Err(SubsError::TooManyInstruments);
        }
        self.want(inst, path, wanted, now);
        Ok(true)
    }

    /// Enter a request in the tables by pattern.
    fn ask(&mut self, request: &Request) {
        let table = if request.is_wildcard() {
            &mut self.wide
        } else {
            &mut self.exact
        };
        let pattern = Arc::clone(&request.pattern);
        let wanted = table.entry(pattern).or_insert(request.wanted);
        *wanted = wanted.merged(request.wanted);
    }

    /// What all requests ask for on `path` together.
    pub(crate) fn wanted_for(&self, path: &str) -> Option<Wanted> {
        let hits = self.wide.iter().filter(|(p, _)| glob_match(p, path));
        let hits = hits.map(|(_, wanted)| *wanted);
        hits.chain(self.exact.get(path).copied())
            .reduce(Wanted::merged)
    }

    fn want(&mut self, inst: InstrumentId, path: &Arc<str>, wanted: Wanted, now: Instant) {
        let known = match self.by_inst.entry(inst) {
            Entry::Occupied(entry) => {
                let known = entry.into_mut();
                known.wanted = known.wanted.merged(wanted);
                known
            }
            Entry::Vacant(entry) => entry.insert(Known {
                path: Arc::clone(path),
                wanted,
                is_held: false,
            }),
        };
        let total = known.wanted;
        self.start_group(total.every, now);
        let changes = Changes {
            keys: total.values(),
            book: total.wants(CLASS_BOOK),
        };
        if changes.is_none() {
            return;
        }
        // The values at the start need not wait for the interval.
        let pending = self.changed.entry(inst).or_insert(Pending {
            changes,
            is_due: false,
        });
        pending.changes = changes;
        if !std::mem::replace(&mut pending.is_due, true) {
            self.due.push_back(inst);
        }
    }

    /// End all requests with this id. Returns the instruments that nothing asks for any more.
    pub(crate) fn remove(&mut self, id: u32) -> Vec<InstrumentId> {
        let (gone, left) = std::mem::take(&mut self.requests)
            .into_iter()
            .partition::<Vec<_>, _>(|r| r.id == id);
        self.exact.clear();
        self.wide.clear();
        for request in &left {
            self.ask(request);
        }
        self.requests = left;
        let concerned = self.by_inst.iter();
        let concerned = concerned.filter(|(_, known)| gone.iter().any(|r| r.matches(&known.path)));
        let concerned: Vec<_> = concerned
            .map(|(&inst, known)| (inst, self.wanted_for(&known.path)))
            .collect();
        let mut ended = Vec::new();
        for (inst, wanted) in concerned {
            if let (Some(wanted), Some(known)) = (wanted, self.by_inst.get_mut(&inst)) {
                known.wanted = wanted;
            } else {
                self.by_inst.remove(&inst);
                ended.push(inst);
            }
        }
        self.forget_unwanted();
        let is_used = |every| self.requests.iter().any(|r| r.wanted.every == every);
        self.groups
            .retain(|g| !g.waiting.is_empty() || is_used(g.every));
        ended
    }

    /// Forget the instruments whose path `is_shown` refuses, but not the requests. Returns
    /// them by number, with what was asked of each.
    pub(crate) fn hide(&mut self, is_shown: impl Fn(&str) -> bool) -> Vec<(InstrumentId, Wanted)> {
        let hidden = self.by_inst.iter();
        let hidden = hidden.filter(|(_, known)| !is_shown(&known.path));
        let mut hidden: Vec<_> = hidden.map(|(&inst, known)| (inst, known.wanted)).collect();
        hidden.sort_unstable_by_key(|&(inst, _)| inst);
        for (inst, _) in &hidden {
            self.by_inst.remove(inst);
        }
        self.forget_unwanted();
        hidden
    }

    /// Forget the changes of instruments that are gone from `by_inst`.
    fn forget_unwanted(&mut self) {
        let is_known = |inst: &InstrumentId| self.by_inst.contains_key(inst);
        self.changed.retain(|inst, _| is_known(inst));
        self.due.retain(is_known);
        self.held.retain(is_known);
        for group in &mut self.groups {
            group.waiting.retain(is_known);
        }
    }

    /// Make sure that there is a group for this interval.
    fn start_group(&mut self, every: Duration, now: Instant) {
        if !self.groups.iter().any(|g| g.every == every) {
            self.groups.push(Group {
                every,
                next: now.checked_add(every).unwrap_or(now),
                waiting: Vec::new(),
            });
        }
    }

    /// Note that values or the book of `inst` changed, as far as the client wants them.
    pub(crate) fn mark(&mut self, inst: InstrumentId, keys: u128, book: bool) {
        let Some(wanted) = self.get(inst) else {
            return;
        };
        let more = wanted.of(Changes { keys, book });
        if more.is_none() {
            return;
        }
        match self.changed.entry(inst) {
            Entry::Occupied(mut entry) => {
                let changes = &mut entry.get_mut().changes;
                changes.keys |= more.keys;
                changes.book |= more.book;
            }
            Entry::Vacant(entry) => {
                let mut groups = self.groups.iter_mut();
                let Some(group) = groups.find(|g| g.every == wanted.every) else {
                    return;
                };
                group.waiting.push(inst);
                entry.insert(Pending {
                    changes: more,
                    is_due: false,
                });
            }
        }
    }

    /// The entries of all lists of instruments that wait.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        let waiting = self.groups.iter().map(|g| g.waiting.len());
        waiting.sum::<usize>() + self.due.len() + self.held.len()
    }

    /// Note that everything may have changed.
    pub(crate) fn mark_all(&mut self, keys: u128, book: bool) {
        let all: Vec<_> = self.instruments().collect();
        for inst in all {
            self.mark(inst, keys, book);
        }
    }

    /// Offer the changes that are due to `send`, first come first served. What it does not take
    /// is offered again the next time.
    pub(crate) fn send_due(
        &mut self,
        now: Instant,
        mut send: impl FnMut(InstrumentId, Wanted, Changes) -> Sent,
    ) {
        self.end_intervals(now);
        self.send_held(&mut send);
        while let Some(inst) = self.due.pop_front() {
            let pending = self.changed.get(&inst);
            let (Some(known), Some(pending)) = (self.by_inst.get_mut(&inst), pending) else {
                continue;
            };
            let mut changes = known.wanted.of(pending.changes);
            // Otherwise `send_held` does it.
            changes.book &= !known.is_held;
            let sent = if changes.is_none() {
                Sent::All
            } else {
                send(inst, known.wanted, changes)
            };
            match sent {
                Sent::All => {}
                Sent::NotBook => {
                    known.is_held = true;
                    self.held.push(inst);
                }
                Sent::NoRoom => {
                    self.due.push_front(inst);
                    return;
                }
            }
            self.changed.remove(&inst);
        }
    }

    /// Whether something is due that found no room.
    pub(crate) fn is_waiting(&self) -> bool {
        !self.due.is_empty()
    }

    /// Let those take their turn whose interval is over. The next one starts now, whatever
    /// becomes of them.
    fn end_intervals(&mut self, now: Instant) {
        for group in &mut self.groups {
            if group.next > now || group.waiting.is_empty() {
                continue;
            }
            group.next = now.checked_add(group.every).unwrap_or(now);
            for inst in group.waiting.drain(..) {
                if let Some(pending) = self.changed.get_mut(&inst) {
                    pending.is_due = true;
                    self.due.push_back(inst);
                }
            }
        }
    }

    fn send_held(&mut self, send: &mut impl FnMut(InstrumentId, Wanted, Changes) -> Sent) {
        let by_inst = &mut self.by_inst;
        self.held.retain(|&inst| {
            let Some(known) = by_inst.get_mut(&inst) else {
                return false;
            };
            let book = known.wanted.of(Changes {
                keys: 0,
                book: true,
            });
            known.is_held = !book.is_none() && send(inst, known.wanted, book) != Sent::All;
            known.is_held
        });
    }
}
