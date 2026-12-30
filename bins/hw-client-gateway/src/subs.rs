//! What one client has subscribed to, and what of it has changed since it was last sent.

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
    pub(crate) pattern: String,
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
            pattern: path.trim().to_ascii_uppercase(),
            wanted,
        }
    }

    pub(crate) fn is_wildcard(&self) -> bool {
        self.pattern.contains('*')
    }

    fn matches(&self, path: &str) -> bool {
        self.pattern == path || (self.is_wildcard() && glob_match(&self.pattern, path))
    }
}

/// What of an instrument has changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Changes {
    pub(crate) keys: u128,
    pub(crate) book: bool,
}

/// Changes that are sent in the same interval.
struct Group {
    every: Duration,
    next: Instant,
    changed: HashMap<InstrumentId, Changes, RandomState>,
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
    /// At most `MAX_INSTRUMENTS`.
    by_inst: HashMap<InstrumentId, (Arc<str>, Wanted), RandomState>,
    /// At most one for each request.
    groups: Vec<Group>,
}

impl Subscriptions {
    pub(crate) fn get(&self, inst: InstrumentId) -> Option<Wanted> {
        self.by_inst.get(&inst).map(|(_, wanted)| *wanted)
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

    /// What all requests ask for on `path` together.
    fn wanted_for(&self, path: &str) -> Option<Wanted> {
        let hits = self.requests.iter();
        let hits = hits.filter(|r| r.matches(path));
        hits.map(|r| r.wanted).reduce(Wanted::merged)
    }

    fn want(&mut self, inst: InstrumentId, path: &Arc<str>, wanted: Wanted, now: Instant) {
        let total = match self.by_inst.entry(inst) {
            Entry::Occupied(mut entry) => {
                let known = &mut entry.get_mut().1;
                *known = known.merged(wanted);
                *known
            }
            Entry::Vacant(entry) => entry.insert((Arc::clone(path), wanted)).1,
        };
        // The values at the start need not wait for the interval.
        self.start_group(total.every, now);
        self.mark(inst, u128::MAX, true);
    }

    /// End all requests with this id. Returns the instruments that nothing asks for any more.
    pub(crate) fn remove(&mut self, id: u32) -> Vec<InstrumentId> {
        let (gone, left) = std::mem::take(&mut self.requests)
            .into_iter()
            .partition::<Vec<_>, _>(|r| r.id == id);
        self.requests = left;
        let concerned = self.by_inst.iter();
        let concerned = concerned.filter(|(_, (path, _))| gone.iter().any(|r| r.matches(path)));
        let concerned: Vec<_> = concerned
            .map(|(&inst, (path, _))| (inst, Arc::clone(path)))
            .collect();
        let mut ended = Vec::new();
        for (inst, path) in concerned {
            if let Some(wanted) = self.wanted_for(&path) {
                self.by_inst.insert(inst, (path, wanted));
            } else {
                self.by_inst.remove(&inst);
                ended.push(inst);
            }
        }
        for group in &mut self.groups {
            group
                .changed
                .retain(|inst, _| self.by_inst.contains_key(inst));
        }
        let is_used = |every| self.requests.iter().any(|r| r.wanted.every == every);
        self.groups
            .retain(|g| !g.changed.is_empty() || is_used(g.every));
        ended
    }

    /// Forget the instruments whose path `is_shown` refuses, but not the requests. Returns
    /// them by number, with what was asked of each.
    pub(crate) fn hide(&mut self, is_shown: impl Fn(&str) -> bool) -> Vec<(InstrumentId, Wanted)> {
        let hidden = self.by_inst.iter();
        let hidden = hidden.filter(|(_, (path, _))| !is_shown(path));
        let mut hidden: Vec<_> = hidden.map(|(&inst, &(_, wanted))| (inst, wanted)).collect();
        hidden.sort_unstable_by_key(|&(inst, _)| inst);
        for (inst, _) in &hidden {
            self.by_inst.remove(inst);
        }
        for group in &mut self.groups {
            group
                .changed
                .retain(|inst, _| self.by_inst.contains_key(inst));
        }
        hidden
    }

    /// Let the changes with this interval be sent now.
    fn start_group(&mut self, every: Duration, now: Instant) {
        if let Some(group) = self.groups.iter_mut().find(|g| g.every == every) {
            group.next = now;
        } else {
            self.groups.push(Group {
                every,
                next: now,
                changed: HashMap::with_hasher(RandomState::new()),
            });
        }
    }

    /// Note that values or the book of `inst` changed, as far as the client wants them.
    pub(crate) fn mark(&mut self, inst: InstrumentId, keys: u128, book: bool) {
        let Some(wanted) = self.get(inst) else {
            return;
        };
        let (keys, book) = (keys & wanted.values(), book && wanted.wants(CLASS_BOOK));
        if keys == 0 && !book {
            return;
        }
        let Some(group) = self.groups.iter_mut().find(|g| g.every == wanted.every) else {
            return;
        };
        let changes = group.changed.entry(inst).or_insert(Changes {
            keys: 0,
            book: false,
        });
        changes.keys |= keys;
        changes.book |= book;
    }

    /// Note that everything may have changed.
    pub(crate) fn mark_all(&mut self, keys: u128, book: bool) {
        let all: Vec<_> = self.instruments().collect();
        for inst in all {
            self.mark(inst, keys, book);
        }
    }

    /// Send the changes that are due. `send` returns what it could not send yet, which is
    /// offered again the next time.
    pub(crate) fn send_due(
        &mut self,
        now: Instant,
        mut send: impl FnMut(InstrumentId, Wanted, Changes) -> Option<Changes>,
    ) {
        for group in &mut self.groups {
            if group.next > now || group.changed.is_empty() {
                continue;
            }
            group.changed.retain(|&inst, changes| {
                let Some(&(_, wanted)) = self.by_inst.get(&inst) else {
                    return false;
                };
                let rest = send(inst, wanted, *changes);
                rest.is_some_and(|rest| {
                    *changes = rest;
                    true
                })
            });
            if group.changed.is_empty() {
                group.next = now.checked_add(group.every).unwrap_or(now);
            }
        }
    }
}
