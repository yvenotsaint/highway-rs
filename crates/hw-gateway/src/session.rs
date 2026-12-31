//! One client connection: its subscriptions, its buffers and what is waiting to be sent.

use std::io::{self, Write};
use std::time::{Duration, Instant};

use ahash::RandomState;
use hashbrown::{HashMap, HashSet};
use hw_lvc::book::PriceLevel;
use hw_lvc::{KvRecord, Lvc};
use hw_proto::{encode_book_snap, encode_kv_batch, encode_status};
use hw_ring::BroadcastReader;
use hw_types::names::MAX_NAMES_LEN;
use hw_types::path::MAX_PATH_LEN;
use hw_types::{flags, stream_class, InstrumentId, KeyId, Seq, SourceStatus, MAX_SLOTS};
use log::warn;
use mio::net::TcpStream;
use smallvec::SmallVec;

use crate::rbac::{Credential, SessionAcl};
use crate::server::wall_clock_ns;

const INITIAL_OUT_BUF_CAP: usize = 64 * 1024;
const HIGH_WATERMARK_BYTES: usize = 768 * 1024;
const MAX_OUT_BUF_BYTES: usize = 1024 * 1024;

/// A client that leaves this much after every write for `BEHIND_AFTER` is behind. It gets only the
/// latest values until it has caught up, or it would read ever older ones. A client that keeps up
/// takes a burst sooner.
const BEHIND_BYTES: usize = 64 * 1024;
const BEHIND_AFTER: Duration = Duration::from_millis(250);

/// Reads of a stored record whose number the ring does not have yet. It mostly follows at once.
const MAX_MERGE_READS: usize = 3;

/// Requests per instrument that a session can end one by one. A client that subscribes again
/// and again must not make the list grow.
const MAX_REQUESTS_PER_INSTRUMENT: usize = 8;

/// Patterns that a session has remembered for instruments that come later. Beyond it, a pattern
/// only covers what is registered when it arrives.
const MAX_PATTERNS: usize = 4096;

/// Size of the largest `PathInfo` frame: header, instrument id, length field and path.
const MAX_PATH_INFO_BYTES: usize = 6 + 4 + 2 + MAX_PATH_LEN;

/// Size of the largest `NameInfo` frame: header, instrument id, four length fields and texts.
const MAX_NAME_INFO_BYTES: usize = 6 + 4 + 4 * 2 + MAX_NAMES_LEN;

/// Queued output above which a session is closed, for a gateway of `instruments` instruments.
///
/// Requests alone never get a session here: they wait while `MAX_OUT_BUF_BYTES` are
/// queued, so they add at most one `Subscribe` to that, which names each instrument once.
/// An instrument that is registered later adds its path and names once. The rest is room for
/// notices that concern the whole session, and for names that change, which is rare.
pub(crate) fn close_limit(instruments: usize) -> usize {
    instruments
        .saturating_mul(MAX_PATH_INFO_BYTES + MAX_NAME_INFO_BYTES)
        .saturating_add(2 * MAX_OUT_BUF_BYTES)
}

/// Something that a client gets at its next turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Waiting {
    Values(InstrumentId),
    Book(InstrumentId),
}

/// Sessions by their poll token.
pub(crate) type Sessions = HashMap<usize, Session, RandomState>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SubEntry {
    pub(crate) key_mask: u128,
    pub(crate) class_mask: u8,
    /// `0` means use server's `lvc.book_depth()`; `1..=50` clips snapshots and deltas.
    pub(crate) book_depth: u8,
}

impl SubEntry {
    #[inline]
    pub(crate) fn wants(self, class: u8) -> bool {
        (self.class_mask & class) != 0
    }

    /// What two subscriptions of the same instrument ask for together.
    fn merged(self, other: Self) -> Self {
        let has_book = |sub: Self| sub.wants(stream_class::CLASS_BOOK);
        let book_depth = match (has_book(self), has_book(other)) {
            (true, false) => self.book_depth,
            (false, _) => other.book_depth,
            // Without a depth means all levels.
            (true, true) if self.book_depth == 0 || other.book_depth == 0 => 0,
            (true, true) => self.book_depth.max(other.book_depth),
        };
        Self {
            key_mask: self.key_mask | other.key_mask,
            class_mask: self.class_mask | other.class_mask,
            book_depth,
        }
    }
}

/// What an accepted login was, to check it again when the rules change.
pub(crate) struct Login {
    pub(crate) token: Credential,
    pub(crate) client_name: String,
}

/// A pattern that a session has subscribed to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pattern {
    pub(crate) req_id: u32,
    /// In upper case, without the prefix for order books.
    pub(crate) text: String,
    pub(crate) wanted: SubEntry,
    /// How many instruments were registered when it was resolved.
    pub(crate) known: usize,
}

pub(crate) struct Session {
    pub(crate) id: u32,
    pub(crate) stream: TcpStream,
    pub(crate) in_buf: Vec<u8>,
    /// Input may be waiting that no readiness event will announce again.
    pub(crate) input_waiting: bool,
    pub(crate) out_buf: Vec<u8>,
    out_head: usize,
    pub(crate) throttle_ms: u32,
    last_flush: Instant,
    /// Whether the client took output since [`Session::is_stuck`] last looked.
    took_output: bool,
    /// Since when every write has left `BEHIND_BYTES` or more, and whether that is too long.
    behind_since: Option<Instant>,
    /// Bytes that the system has taken, and how many it has to take before values that wait have
    /// their turn while the client is behind.
    written: u64,
    turn_at: u64,
    /// What there was no room for at the last turn, so that the next one begins there.
    next_turn: Option<Waiting>,
    is_behind: bool,
    last_progress: Instant,
    /// When it connected, or when a later login was rejected.
    pub(crate) logged_out_since: Instant,
    pub(crate) authenticated: bool,
    pub(crate) acl: SessionAcl,
    /// `None` while not logged in.
    pub(crate) login: Option<Login>,
    /// The connection ends with this loop pass, and nothing more is read or written.
    pub(crate) is_closing: bool,
    pub(crate) patterns: Vec<Pattern>,
    requests: HashMap<InstrumentId, Requests, RandomState>,
    /// `inst -> SubEntry` for this session's subscriptions: its `requests` together.
    pub(crate) subs: HashMap<InstrumentId, SubEntry, RandomState>,
    /// Dirty KV keys waiting for conflated flush (throttled or backpressured).
    dirty: HashMap<InstrumentId, u128, RandomState>,
    /// The keys of the last conflated values of an instrument and the number of their record. The
    /// stored values are ahead of the ring, which can still have older ones of these keys.
    merged: HashMap<InstrumentId, (Seq, u128), RandomState>,
    /// The largest number in `merged`.
    merged_until: Seq,
    books: BookQueue,
    /// Instruments with trades that found no room, and their sources. The client is told once
    /// there is room, so a client that does not read does not make the output grow.
    lost_trades: HashMap<InstrumentId, u16, RandomState>,
    /// Pre-allocated scratch buffer for encoding KV pairs without heap allocs.
    scratch_pairs: Vec<(KeyId, i64)>,
}

/// The books of a session that wait, and those that are ahead of the ring.
#[derive(Default)]
struct BookQueue {
    /// Waiting for the conflated flush.
    due: HashSet<InstrumentId, RandomState>,
    /// Those that were due in the middle of an update. They are sent as soon as they are whole.
    held: HashSet<InstrumentId, RandomState>,
    /// The number of the last record in a book that was sent whole. The stored book is ahead of
    /// the ring, so parts that it has already can still come from there.
    sent: HashMap<InstrumentId, Seq, RandomState>,
}

impl BookQueue {
    fn forget(&mut self, inst: InstrumentId) {
        self.due.remove(&inst);
        self.held.remove(&inst);
        self.sent.remove(&inst);
    }
}

/// What each request, by its id, asks for on an instrument. Without an id it cannot be ended on
/// its own any more.
type Requests = SmallVec<[(Option<u32>, SubEntry); 1]>;

impl Session {
    pub(crate) fn new(id: u32, stream: TcpStream) -> Self {
        let now = Instant::now();
        Self {
            id,
            stream,
            in_buf: Vec::with_capacity(4096),
            input_waiting: false,
            out_buf: Vec::with_capacity(INITIAL_OUT_BUF_CAP),
            out_head: 0,
            throttle_ms: 0,
            last_flush: now,
            took_output: false,
            behind_since: None,
            written: 0,
            turn_at: 0,
            next_turn: None,
            is_behind: false,
            last_progress: now,
            logged_out_since: now,
            authenticated: false,
            acl: SessionAcl::market_only("unauthenticated", false),
            login: None,
            is_closing: false,
            patterns: Vec::new(),
            requests: HashMap::with_hasher(RandomState::new()),
            subs: HashMap::with_hasher(RandomState::new()),
            dirty: HashMap::with_hasher(RandomState::new()),
            merged: HashMap::with_hasher(RandomState::new()),
            merged_until: 0,
            books: BookQueue::default(),
            lost_trades: HashMap::with_hasher(RandomState::new()),
            scratch_pairs: Vec::with_capacity(MAX_SLOTS),
        }
    }

    #[inline]
    pub(crate) fn pending_bytes(&self) -> usize {
        self.out_buf.len().saturating_sub(self.out_head)
    }

    #[inline]
    pub(crate) fn has_room(&self) -> bool {
        self.pending_bytes() < MAX_OUT_BUF_BYTES
    }

    /// Whether what is queued has to go first, so that values wait and only the latest are sent.
    #[inline]
    fn is_full(&self) -> bool {
        self.is_behind || self.pending_bytes() >= HIGH_WATERMARK_BYTES
    }

    /// Whether there is room for a trade, or for the notice that one was lost. Values and books
    /// that wait need some too.
    #[inline]
    pub(crate) fn has_room_for_trade(&self) -> bool {
        let no_book_waits = self.books.due.is_empty() && self.books.held.is_empty();
        let nothing_waits = self.dirty.is_empty() && no_book_waits;
        self.pending_bytes() < HIGH_WATERMARK_BYTES || (nothing_waits && self.has_room())
    }

    /// Whether values that wait can be sent. While the client is behind, all that was queued at
    /// their last turn has to go first. Waiting for less would be for ever if there are more
    /// trades than the client reads.
    fn has_turn(&self) -> bool {
        !self.is_full() || (self.is_behind && self.written >= self.turn_at && self.has_room())
    }

    fn end_turn(&mut self) {
        let pending = u64::try_from(self.pending_bytes()).unwrap_or(u64::MAX);
        self.turn_at = self.written.saturating_add(pending);
    }

    /// Whether values wait for [`Self::flush_dirty`]. As long as one waits all others do too, so
    /// that a newer value of another instrument does not overtake it.
    #[inline]
    pub(crate) fn is_conflating(&self) -> bool {
        self.throttle_ms > 0 || self.is_full() || !self.dirty.is_empty()
    }

    /// Keep `pattern` for instruments that are registered later.
    pub(crate) fn remember_pattern(&mut self, pattern: Pattern) {
        let is_same = |p: &&mut Pattern| {
            (p.req_id, &p.text, p.wanted) == (pattern.req_id, &pattern.text, pattern.wanted)
        };
        if let Some(earlier) = self.patterns.iter_mut().find(is_same) {
            earlier.known = pattern.known;
        } else if self.patterns.len() < MAX_PATTERNS {
            self.patterns.push(pattern);
        } else {
            warn!(
                "session={} has {MAX_PATTERNS} patterns; new instruments of {} will not be sent",
                self.id, pattern.text
            );
        }
    }

    /// Subscribe to `inst`, the instrument number `number`, for every pattern that `matches` and
    /// was resolved before it was registered. Returns the whole subscription, if there is one.
    pub(crate) fn add_new(
        &mut self,
        inst: InstrumentId,
        number: usize,
        matches: impl Fn(&Pattern) -> bool,
    ) -> Option<SubEntry> {
        let hits = self
            .patterns
            .iter()
            .filter(|p| p.known < number && matches(p));
        let hits: Vec<_> = hits.map(|p| (p.req_id, p.wanted)).collect();
        let add = |_, (req_id, wanted)| Some(self.add_sub(inst, req_id, wanted));
        hits.into_iter().fold(None, add)
    }

    /// Add what request `req_id` asks for. Returns the whole subscription of `inst`.
    pub(crate) fn add_sub(
        &mut self,
        inst: InstrumentId,
        req_id: u32,
        wanted: SubEntry,
    ) -> SubEntry {
        let requests = self.requests.entry(inst).or_default();
        if requests.len() >= MAX_REQUESTS_PER_INSTRUMENT {
            // The two oldest become one.
            let (_, oldest) = requests.remove(0);
            if let Some((id, next)) = requests.first_mut() {
                (*id, *next) = (None, next.merged(oldest));
            }
        }
        match requests.iter_mut().find(|(id, _)| *id == Some(req_id)) {
            Some((_, earlier)) => *earlier = earlier.merged(wanted),
            None => requests.push((Some(req_id), wanted)),
        }
        let entry = self.subs.entry(inst).or_default();
        *entry = entry.merged(wanted);
        *entry
    }

    /// End what request `req_id` asked for. Returns the instruments that no other request of
    /// this session wants.
    pub(crate) fn end_request(&mut self, req_id: u32) -> Vec<InstrumentId> {
        self.patterns.retain(|pattern| pattern.req_id != req_id);
        let mut ended = Vec::new();
        for (&inst, requests) in &mut self.requests {
            let before = requests.len();
            requests.retain(|(id, _)| *id != Some(req_id));
            if requests.len() == before {
                continue;
            }
            if requests.is_empty() {
                ended.push(inst);
                continue;
            }
            let rest = requests
                .iter()
                .fold(SubEntry::default(), |all, (_, sub)| all.merged(*sub));
            self.subs.insert(inst, rest);
            if let Some(mask) = self.dirty.get_mut(&inst) {
                *mask &= rest.key_mask;
            }
            if let Some((_, keys)) = self.merged.get_mut(&inst) {
                *keys &= rest.key_mask;
            }
            if !rest.wants(stream_class::CLASS_BOOK) {
                self.books.forget(inst);
            }
        }
        for &inst in &ended {
            self.remove_sub(inst);
        }
        ended
    }

    /// End the subscription of `inst` and forget what is waiting to be sent for it.
    pub(crate) fn remove_sub(&mut self, inst: InstrumentId) {
        self.requests.remove(&inst);
        self.subs.remove(&inst);
        self.dirty.remove(&inst);
        self.books.forget(inst);
        self.merged.remove(&inst);
        self.lost_trades.remove(&inst);
    }

    /// Whether the part `seq` of an update of a book is to be sent now. Not if the client has it
    /// already, or gets it with a whole book that waits or has to wait now.
    #[inline]
    pub(crate) fn takes_book_part(&mut self, inst: InstrumentId, seq: Seq) -> bool {
        if !self.books.sent.is_empty() {
            if self.books.sent.get(&inst).is_some_and(|sent| seq <= *sent) {
                return false;
            }
            self.books.sent.remove(&inst);
        }
        if self.books.held.contains(&inst) || self.books.due.contains(&inst) {
            return false;
        }
        let is_direct = !self.is_conflating();
        if !is_direct {
            self.books.due.insert(inst);
        }
        is_direct
    }

    /// Forget everything that could still be read or sent, before the connection is closed.
    /// Returns the instruments that were subscribed.
    #[cold]
    pub(crate) fn shut(&mut self) -> Vec<InstrumentId> {
        self.is_closing = true;
        self.authenticated = false;
        self.login = None;
        self.input_waiting = false;
        self.in_buf.clear();
        self.out_buf.clear();
        self.out_head = 0;
        self.patterns.clear();
        let subscribed: Vec<InstrumentId> = self.subs.keys().copied().collect();
        for &inst in &subscribed {
            self.remove_sub(inst);
        }
        subscribed
    }

    /// Queue `mask` for the next conflated flush.
    #[inline]
    pub(crate) fn mark_dirty(&mut self, inst: InstrumentId, mask: u128) {
        *self.dirty.entry(inst).or_insert(0) |= mask;
    }

    /// Those keys of `hit` that the client does not have yet from a record after `seq`.
    #[inline]
    pub(crate) fn new_keys(&mut self, inst: InstrumentId, seq: Seq, hit: u128) -> u128 {
        if self.merged.is_empty() {
            return hit;
        }
        if seq > self.merged_until {
            self.merged.clear();
            return hit;
        }
        match self.merged.get(&inst) {
            Some(&(sent, keys)) if seq <= sent => hit & !keys,
            Some(_) => {
                self.merged.remove(&inst);
                hit
            }
            None => hit,
        }
    }

    /// Send the stored values of `mask`, after which no older ones may come.
    fn send_merged(&mut self, lvc: &Lvc, ring: &BroadcastReader, inst: InstrumentId, mask: u128) {
        let read = || {
            let newest = ring.latest_seq();
            lvc.read(inst).map(|rec| (rec.seq <= newest, rec))
        };
        let Some((mut is_published, mut rec)) = read() else {
            return;
        };
        for _ in 1..MAX_MERGE_READS {
            if is_published {
                break;
            }
            let Some(again) = read() else {
                return;
            };
            (is_published, rec) = again;
        }
        if !is_published {
            // Of an earlier run of the hub, whose numbers mean nothing now. The ring has no older
            // record of it, and to compare new ones with its number would drop them. If it is
            // only not published yet, an older value can come once more before it.
            self.merged.remove(&inst);
            return self.send_values(&rec, inst, mask);
        }
        self.merged_until = self.merged_until.max(rec.seq);
        // With those of the time before, or one number could not tell for all of them.
        let mask = mask | self.merged.get(&inst).map_or(0, |(_, keys)| *keys);
        self.merged.insert(inst, (rec.seq, mask));
        self.send_values(&rec, inst, mask);
    }

    /// Send the stored values of `mask` now, or with the next conflated flush.
    #[inline]
    pub(crate) fn sync_keys(&mut self, lvc: &Lvc, inst: InstrumentId, mask: u128) {
        if self.is_conflating() {
            self.mark_dirty(inst, mask);
        } else {
            self.send_snapshot_from_lvc(lvc, inst, mask);
        }
    }

    /// Write queued output until the socket would block.
    pub(crate) fn flush_socket(&mut self) -> io::Result<()> {
        while let Some(pending) = self.out_buf.get(self.out_head..).filter(|p| !p.is_empty()) {
            match self.stream.write(pending) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "peer closed write half",
                    ));
                }
                Ok(n) => {
                    self.out_head = self.out_head.saturating_add(n);
                    let taken = u64::try_from(n).unwrap_or(u64::MAX);
                    self.written = self.written.saturating_add(taken);
                    self.took_output = true;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        if self.pending_bytes() == 0 {
            self.out_buf.clear();
            self.out_head = 0;
        }
        if self.out_head > 32 * 1024 {
            self.out_buf.drain(..self.out_head);
            self.out_head = 0;
        }
        self.note_rest();
        Ok(())
    }

    /// Note what a write has left.
    fn note_rest(&mut self) {
        if self.pending_bytes() < BEHIND_BYTES {
            (self.behind_since, self.is_behind) = (None, false);
            return;
        }
        let now = Instant::now();
        let since = *self.behind_since.get_or_insert(now);
        let is_behind = now.saturating_duration_since(since) >= BEHIND_AFTER;
        if is_behind && !self.is_behind {
            self.end_turn();
        }
        self.is_behind = is_behind;
    }

    /// Flush the socket if anything is queued.
    pub(crate) fn flush_pending(&mut self) -> io::Result<()> {
        if self.pending_bytes() == 0 {
            return Ok(());
        }
        self.flush_socket()
    }

    /// Whether output has waited for `limit` and the client took none of it. To be asked in
    /// every loop pass, after flushing.
    pub(crate) fn is_stuck(&mut self, now: Instant, limit: Duration) -> bool {
        if std::mem::take(&mut self.took_output) || self.pending_bytes() == 0 {
            self.last_progress = now;
        }
        now.saturating_duration_since(self.last_progress) >= limit
    }

    /// Remember that a trade of `inst` found no room.
    #[cold]
    pub(crate) fn note_lost_trade(&mut self, inst: InstrumentId, source: u16) {
        self.lost_trades.insert(inst, source);
    }

    /// Tell the client about lost trades of `inst`, which must come before its next trade.
    #[inline]
    pub(crate) fn report_lost_trade(&mut self, inst: InstrumentId) {
        if self.lost_trades.is_empty() {
            return;
        }
        if let Some(source) = self.lost_trades.remove(&inst) {
            self.encode_loss(inst, source);
        }
    }

    /// Tell the client about all lost trades, as far as there is room.
    pub(crate) fn report_lost_trades(&mut self) {
        if self.lost_trades.is_empty() || !self.has_room_for_trade() {
            return;
        }
        let mut lost = std::mem::take(&mut self.lost_trades);
        lost.retain(|&inst, &mut source| {
            let has_room = self.has_room_for_trade();
            if has_room {
                self.encode_loss(inst, source);
            }
            !has_room
        });
        self.lost_trades = lost;
    }

    fn encode_loss(&mut self, inst: InstrumentId, source: u16) {
        for status in [SourceStatus::SlowConsumer, SourceStatus::Gap] {
            encode_status(&mut self.out_buf, source, inst, status);
        }
    }

    /// Encode everything marked dirty if the throttle interval has passed and there is room.
    pub(crate) fn flush_dirty(&mut self, lvc: &Lvc, ring: &BroadcastReader, now: Instant) {
        let has_turn = self.has_turn();
        if has_turn {
            self.flush_held_books(lvc);
        }
        let nothing_dirty = self.dirty.is_empty() && self.books.due.is_empty();
        let interval = Duration::from_millis(u64::from(self.throttle_ms));
        if nothing_dirty || !has_turn || now.duration_since(self.last_flush) < interval {
            return;
        }
        let values = self.dirty.keys().map(|&inst| Waiting::Values(inst));
        let books = self.books.due.iter().map(|&inst| Waiting::Book(inst));
        let mut waiting: Vec<Waiting> = values.chain(books).collect();
        if let Some(next) = self.next_turn.take() {
            // Always the same order would leave out the same ones each time.
            waiting.sort_unstable_by_key(|&item| (item < next, item));
        }
        for item in waiting {
            if !self.has_room() {
                self.next_turn = Some(item);
                break;
            }
            self.send_waiting(lvc, ring, item);
        }
        self.end_turn();
        self.last_flush = now;
    }

    fn send_waiting(&mut self, lvc: &Lvc, ring: &BroadcastReader, item: Waiting) {
        match item {
            Waiting::Values(inst) => {
                let mask = self.dirty.remove(&inst).unwrap_or(0);
                let wanted = self.subs.get(&inst).map_or(0, |sub| sub.key_mask);
                self.send_merged(lvc, ring, inst, mask & wanted);
            }
            Waiting::Book(inst) => {
                self.books.due.remove(&inst);
                let depth_cap = self.subs.get(&inst).map_or(0, |s| s.book_depth);
                self.send_book_snapshot_from_lvc(lvc, inst, depth_cap);
            }
        }
    }

    /// Try the books again that were in the middle of an update.
    fn flush_held_books(&mut self, lvc: &Lvc) {
        if self.books.held.is_empty() {
            return;
        }
        let held: Vec<InstrumentId> = self.books.held.drain().collect();
        for inst in held {
            let depth_cap = self.subs.get(&inst).map_or(0, |s| s.book_depth);
            self.send_book_snapshot_from_lvc(lvc, inst, depth_cap);
        }
    }

    /// Send the stored values of `mask`. Without room they follow once there is some.
    pub(crate) fn send_snapshot_from_lvc(&mut self, lvc: &Lvc, inst: InstrumentId, mask: u128) {
        if let Some(rec) = lvc.read(inst) {
            self.send_values(&rec, inst, mask);
        }
    }

    fn send_values(&mut self, rec: &KvRecord, inst: InstrumentId, mask: u128) {
        let mut bits = rec.populated_mask() & mask;
        if bits == 0 {
            return;
        }
        if !self.has_room() {
            self.mark_dirty(inst, bits);
            return;
        }
        self.scratch_pairs.clear();
        while bits != 0 {
            let bit = bits.trailing_zeros();
            bits &= bits.wrapping_sub(1);
            // Always `Ok` and `Some`: a set bit is below 128, the number of slots.
            if let Ok(key) = KeyId::try_from(bit) {
                if let Some(&value) = rec.slots.get(usize::from(key)) {
                    self.scratch_pairs.push((key, value));
                }
            }
        }
        let stale = if rec.source_status() == SourceStatus::Stale {
            flags::STALE
        } else {
            0
        };
        let closed = if rec.is_closed() { flags::DELETED } else { 0 };
        encode_kv_batch(
            &mut self.out_buf,
            inst,
            rec.seq,
            flags::SNAPSHOT | stale | closed,
            &self.scratch_pairs,
        );
    }

    /// Send the stored book. Without room it follows once there is some, and in the middle of an
    /// update when that has ended.
    pub(crate) fn send_book_snapshot_from_lvc(
        &mut self,
        lvc: &Lvc,
        inst: InstrumentId,
        depth_cap: u8,
    ) {
        let Some(book) = lvc.read_book(inst) else {
            return;
        };
        if !self.has_room() {
            self.books.due.insert(inst);
            return;
        }
        if book.open_since != 0 && !book.is_whole(wall_clock_ns()) {
            self.books.held.insert(inst);
            return;
        }
        self.books.sent.insert(inst, book.seq);
        let depth = if depth_cap == 0 {
            lvc.book_depth()
        } else {
            usize::from(depth_cap).min(lvc.book_depth())
        };
        let bids = wire_levels(book.bid_slice(), depth);
        let asks = wire_levels(book.ask_slice(), depth);
        encode_book_snap(
            &mut self.out_buf,
            inst,
            book.seq,
            book.decimals,
            &bids,
            &asks,
        );
    }
}

/// The first `depth` levels as `(price, qty, num_orders)`.
fn wire_levels(levels: &[PriceLevel], depth: usize) -> Vec<(i64, i64, u32)> {
    levels
        .iter()
        .take(depth)
        .map(|l| (l.price, l.qty, l.num_orders))
        .collect()
}

#[cfg(test)]
mod tests {
    use hw_ring::BroadcastRing;
    use hw_types::keys::{KEY_BID, KEY_LAST};
    use hw_types::{BusSlot, InstrumentClass, SourceId};

    use super::*;

    /// A session that asks for all values of `instruments`.
    fn session(instruments: std::ops::RangeInclusive<InstrumentId>) -> Session {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_nonblocking(true).unwrap();
        let mut session = Session::new(1, TcpStream::from_std(client));
        let all = SubEntry {
            key_mask: u128::MAX,
            class_mask: stream_class::CLASS_KV,
            book_depth: 0,
        };
        session.subs.extend(instruments.map(|inst| (inst, all)));
        session
    }

    #[test]
    fn a_newer_value_does_not_overtake_one_that_waits_for_room() {
        let mut session = session(1..=1);
        let lvc = Lvc::new(4);
        let reader = BroadcastRing::new(8).reader();
        let class = InstrumentClass::Unknown;
        let value = BusSlot::kv_update(SourceId::System, 1, class, 1, 2, 0, &[(KEY_LAST, 5)]);
        lvc.apply(&value);
        assert!(!session.is_conflating());

        // The client reads too slowly, and a value has to wait.
        session.out_buf = vec![0; HIGH_WATERMARK_BYTES];
        assert!(session.is_conflating());
        session.mark_dirty(1, 1 << KEY_LAST);
        session.flush_dirty(&lvc, &reader, Instant::now());

        // Then it reads everything, but the value has not been sent yet.
        session.out_buf.clear();
        assert!(session.is_conflating());
        session.flush_dirty(&lvc, &reader, Instant::now());
        assert!(!session.out_buf.is_empty());
        assert!(!session.is_conflating());
    }

    /// A fault in an earlier version: older values that were still in the ring came after merged
    /// ones.
    #[test]
    fn older_records_do_not_follow_merged_values() {
        let mut session = session(1..=1);
        let (last, bid) = (1 << KEY_LAST, 1 << KEY_BID);
        let (lvc, ring) = (Lvc::new(4), BroadcastRing::new(8));
        let reader = ring.reader();
        let store = |seq, key| {
            let class = InstrumentClass::Unknown;
            let mut slot = BusSlot::kv_update(SourceId::System, 1, class, 1, 2, 0, &[(key, 5)]);
            slot.hdr.seq = seq;
            lvc.apply(&slot);
            while ring.latest_seq() < seq {
                ring.publish(slot);
            }
        };
        store(10, KEY_LAST);
        assert_eq!(session.new_keys(1, 10, last), last, "nothing was merged");
        session.mark_dirty(1, last);
        session.flush_dirty(&lvc, &reader, Instant::now());
        // The client has no bid from that record.
        assert_eq!(session.new_keys(1, 9, last | bid), bid);
        store(20, KEY_BID);
        session.mark_dirty(1, bid);
        session.flush_dirty(&lvc, &reader, Instant::now());
        assert_eq!(session.new_keys(1, 20, last | bid), 0);
        assert_eq!(session.new_keys(1, 21, last | bid), last | bid);
        assert!(session.merged.is_empty(), "the ring has caught up");
    }

    /// A fault in an earlier version: a hub that starts again numbers from 1, but what it has
    /// stored keeps the large numbers of the run before, and new values were dropped.
    #[test]
    fn numbers_of_an_earlier_run_do_not_hold_back_new_values() {
        let mut session = session(1..=1);
        let lvc = Lvc::new(4);
        let class = InstrumentClass::Unknown;
        let mut old = BusSlot::kv_update(SourceId::System, 1, class, 1, 2, 0, &[(KEY_LAST, 5)]);
        old.hdr.seq = 5_000_000;
        lvc.apply(&old);
        session.mark_dirty(1, 1 << KEY_LAST);
        let reader = BroadcastRing::new(8).reader();
        session.flush_dirty(&lvc, &reader, Instant::now());
        assert!(!session.out_buf.is_empty(), "the old value is sent");
        assert_eq!(session.new_keys(1, 1, 1 << KEY_LAST), 1 << KEY_LAST);
    }

    /// More waits than there is room for at once. Returns how much of it never came in `turns`
    /// turns, before each of which `queued` bytes of trades wait already.
    fn never_sent(is_behind: bool, queued: usize, turns: usize) -> usize {
        const COUNT: InstrumentId = 40_000;
        let lvc = Lvc::new(40_001);
        let class = InstrumentClass::Unknown;
        for inst in 1..=COUNT {
            let pairs = [(KEY_LAST, 5), (KEY_BID, 4)];
            let source = SourceId::System;
            lvc.apply(&BusSlot::kv_update(source, inst, class, 1, 2, 0, &pairs));
        }
        let level = hw_types::BookLevelOp::default();
        let last = flags::LAST_IN_TXN;
        lvc.apply(&BusSlot::book_delta(
            SourceId::System,
            1,
            1,
            2,
            last,
            2,
            1,
            &[level],
        ));
        let reader = BroadcastRing::new(8).reader();
        let mut session = session(1..=COUNT);
        session.is_behind = is_behind;
        let mut missing: std::collections::BTreeSet<_> = (1..=COUNT)
            .map(Waiting::Values)
            .chain([Waiting::Book(1)])
            .collect();
        for _ in 0..turns {
            for inst in 1..=COUNT {
                session.mark_dirty(inst, 1 << KEY_LAST | 1 << KEY_BID);
            }
            session.books.due.insert(1);
            session.out_buf = vec![0; queued];
            session.flush_dirty(&lvc, &reader, Instant::now());
            let sent = session.out_buf.split_off(queued);
            let mut rest = sent.as_slice();
            while !rest.is_empty() {
                let (used, msg) = hw_proto::decode_server_msg(rest).unwrap();
                match msg {
                    hw_proto::ServerMsg::KvBatch { inst, .. } => {
                        missing.remove(&Waiting::Values(inst))
                    }
                    hw_proto::ServerMsg::BookSnap { inst, .. } => {
                        missing.remove(&Waiting::Book(inst))
                    }
                    other => panic!("unexpected {other:?}"),
                };
                rest = &rest[used..];
            }
            session.out_buf.clear();
            if is_behind {
                // What was queued before has not gone yet.
                session.flush_dirty(&lvc, &reader, Instant::now());
                assert!(session.out_buf.is_empty());
                session.written = session.turn_at;
            }
        }
        missing.len()
    }

    #[test]
    fn everything_has_its_turn_while_the_client_is_behind() {
        assert_eq!(never_sent(true, HIGH_WATERMARK_BYTES, 9), 0);
    }

    #[test]
    fn everything_has_its_turn_if_the_client_reads_all() {
        assert_eq!(never_sent(false, 0, 4), 0);
    }

    #[test]
    fn trades_and_their_notices_leave_room_for_what_waits() {
        let mut session = session(1..=1);
        session.out_buf = vec![0; HIGH_WATERMARK_BYTES];
        assert!(session.has_room_for_trade());
        session.mark_dirty(1, 1 << KEY_LAST);
        assert!(!session.has_room_for_trade());
        session.note_lost_trade(1, 1);
        session.report_lost_trades();
        assert_eq!(session.pending_bytes(), HIGH_WATERMARK_BYTES);
        session.out_buf.clear();
        session.report_lost_trades();
        assert!(session.lost_trades.is_empty() && !session.out_buf.is_empty());
    }

    /// What is not subscribed any more is not sent, whatever is noted for it.
    #[test]
    fn a_value_goes_only_to_a_subscriber() {
        let lvc = Lvc::new(4);
        let class = InstrumentClass::Unknown;
        lvc.apply(&BusSlot::kv_update(
            SourceId::System,
            2,
            class,
            1,
            2,
            0,
            &[(KEY_LAST, 5)],
        ));
        let mut session = session(1..=1);
        session.mark_dirty(2, 1 << KEY_LAST);
        let reader = BroadcastRing::new(8).reader();
        session.flush_dirty(&lvc, &reader, Instant::now());
        assert!(session.out_buf.is_empty());
    }
}
