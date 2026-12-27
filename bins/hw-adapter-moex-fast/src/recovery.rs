//! Which books are correct, and how an incorrect one becomes correct again.
//!
//! A book is correct only while every increment since a known state was applied. After a late
//! start or a lost packet it waits for an image from the snapshot channel. Its increments are
//! queued until then: the image says which of them it includes.

use std::collections::VecDeque;
use std::fmt::Display;
use std::hash::Hash;

use ahash::RandomState;
use hashbrown::{HashMap, HashSet};

use crate::clock::monotonic_ns;
use crate::errors::ErrorLog;

/// Increments kept for one waiting book. The oldest are given up first, and the book then
/// needs an image that includes them. The number is an estimate with room for a busy share: at
/// the highest rate that MOEX configures for a book channel (20,480 kbit/s, about 74,000 changes
/// per second), it lasts for 7 s if all changes are of this one book. `load_tests.rs` measures
/// how long it takes to apply them.
pub(crate) const MAX_QUEUED: usize = 524_288;

/// Where a message comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A channel that is not recovered: messages are taken as they come.
    Direct,
    /// A channel that repeats the definitions. The cycle that the message belongs to started at
    /// this time, in nanoseconds since 1970. `None` if that is not known.
    Replay(Option<u64>),
    /// Packet `seq` of the recovered book channel.
    Increments(u32),
    /// The snapshot channel of the recovered book channel.
    Snapshot,
}

/// What happened on the recovered book channel or its snapshot channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Signal {
    /// The next increment packet, before its messages.
    Packet(u32),
    /// Increment packets up to this one are lost, or could not be read.
    Loss(u32),
    /// The exchange started its numbers again. Nothing from before is valid.
    NewSession,
    /// The next image is the first one of a cycle.
    CycleStart,
    /// Images of the running cycle are lost.
    CycleBroken,
    /// All images of the running cycle have been sent.
    CycleEnd,
}

/// An increment that waits for an image.
#[derive(Debug)]
pub(crate) struct Queued<E> {
    seq: u32,
    /// 0 if the exchange sent none.
    pub(crate) rpt_seq: u32,
    pub(crate) entry: E,
}

/// What to do with an increment.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step<E> {
    Apply(E),
    /// Queued, or already in the image.
    Nothing,
}

/// The head of a snapshot message.
#[derive(Debug, Clone)]
pub(crate) struct ImageHead<K> {
    pub(crate) key: K,
    /// `LastMsgSeqNumProcessed`: the image includes the increment packets up to this one. In
    /// ASTS it is the last packet with this instrument, so it can be much older than the image.
    pub(crate) last_seq: u32,
    /// `RptSeq` of the last increment in the image.
    pub(crate) rpt_seq: u32,
}

/// A complete image that is newer than everything lost, and the increments to apply after it.
#[derive(Debug)]
pub(crate) struct Image<K, I, E> {
    pub(crate) head: ImageHead<K>,
    pub(crate) items: Vec<I>,
    pub(crate) queue: Vec<Queued<E>>,
}

/// A book that was empty when the snapshot channel sent all others, and the increments since.
#[derive(Debug)]
pub(crate) struct EmptyBook<K, E> {
    pub(crate) key: K,
    pub(crate) queue: Vec<Queued<E>>,
}

struct Book<E> {
    /// `RptSeq` of the last applied increment. 0 if it is not known.
    rpt_seq: u32,
    /// `RptSeq` and `LastMsgSeqNumProcessed` of the image that the book began with.
    image_rpt_seq: u32,
    image_seq: u32,
    waiting: Option<Waiting<E>>,
}

impl<E> Book<E> {
    fn empty() -> Self {
        Self {
            rpt_seq: 0,
            image_rpt_seq: 0,
            image_seq: 0,
            waiting: None,
        }
    }

    fn waiting(floor: u32) -> Self {
        Self {
            waiting: Some(Waiting::new(floor)),
            ..Self::empty()
        }
    }
}

struct Waiting<E> {
    /// The image must include the packets up to this one.
    floor: u32,
    queue: VecDeque<Queued<E>>,
}

impl<E> Waiting<E> {
    fn new(floor: u32) -> Self {
        Self {
            floor,
            queue: VecDeque::new(),
        }
    }

    /// Keep an increment. If there are too many, the oldest one goes and the image must include
    /// it. Returns its packet number.
    fn push(&mut self, queued: Queued<E>) -> Option<u32> {
        let mut dropped = None;
        if self.queue.len() >= MAX_QUEUED {
            dropped = self.queue.pop_front().map(|oldest| oldest.seq);
            self.floor = self.floor.max(dropped.unwrap_or(0));
        }
        self.queue.push_back(queued);
        dropped
    }
}

/// The part of an instrument's image that has arrived.
enum Assembly<K, I> {
    /// Fragments are missing, so the next one can be in the middle of an image.
    Lost,
    /// The next fragment is the first one of an image.
    Between,
    Within(ImageHead<K>, Vec<I>),
    /// In an image of this book, which does not wait for it.
    Unwanted(K),
}

struct Cycle<K> {
    /// No image of the cycle is older than this increment packet.
    since: u32,
    /// The newest increment packet when the cycle started.
    newest: u32,
    keys: HashSet<K, RandomState>,
}

/// The state of all books of one channel. `E` is an increment, `I` an item of an image.
pub(crate) struct Recovery<K, E, I> {
    /// The exchange numbers the increments of a book without holes, so a hole is a loss.
    contiguous: bool,
    /// `LastMsgSeqNumProcessed` counts the packets of the whole channel, not of one book.
    channel_wide: bool,
    /// A message says that a cycle is over, so images that are missing at its end are noticed.
    /// Without one, a book must be missing in two cycles to count as empty.
    end_is_sure: bool,
    books: HashMap<K, Book<E>, RandomState>,
    /// How many of `books` wait.
    waiting: usize,
    /// Increment packets up to this one are lost. `None` before the first packet.
    floor: Option<u32>,
    newest: u32,
    /// A book that is not in `books` is empty, not unknown.
    complete: bool,
    /// Images still have the numbers of the last session.
    old_session: bool,
    cycle: Option<Cycle<K>>,
    /// The last whole cycle that is newer than everything lost. Not used if the `end_is_sure`.
    previous: Option<Cycle<K>>,
    assembly: Assembly<K, I>,
    /// The next image is not older than this increment packet, whatever its own number is.
    /// Not used if that number is `channel_wide`.
    proven: u32,
    /// The newest increment packet when the last cycle started.
    last_start: u32,
    drops: ErrorLog,
}

impl<K> ImageHead<K> {
    /// Of a book for which the exchange sent no image, because it was empty.
    pub(crate) fn none(key: K) -> Self {
        Self {
            key,
            last_seq: 0,
            rpt_seq: 0,
        }
    }
}

impl<K: Hash + Eq + Clone + Display, E, I> Recovery<K, E, I> {
    /// `RptSeq` also counts changes that are not sent on the order log.
    pub(crate) fn asts() -> Self {
        Self::new(false, false, false)
    }

    pub(crate) fn spectra() -> Self {
        Self::new(true, true, true)
    }

    fn new(contiguous: bool, channel_wide: bool, end_is_sure: bool) -> Self {
        Self {
            contiguous,
            channel_wide,
            end_is_sure,
            books: HashMap::default(),
            waiting: 0,
            floor: None,
            newest: 0,
            complete: false,
            old_session: false,
            cycle: None,
            previous: None,
            assembly: Assembly::Lost,
            proven: 0,
            last_start: 0,
            drops: ErrorLog::default(),
        }
    }

    /// Every book is correct.
    pub(crate) fn synced(&self) -> bool {
        self.complete && self.waiting == 0
    }

    /// Take what happened on the channels. Returns the books that waited and turned out to be
    /// empty, see [`cycle_end`](Self::cycle_end).
    pub(crate) fn on_signal(&mut self, signal: Signal) -> Vec<EmptyBook<K, E>> {
        match signal {
            Signal::Packet(seq) => self.packet(seq),
            Signal::Loss(seq) => self.loss(seq),
            Signal::NewSession => self.new_session(),
            Signal::CycleStart => self.cycle_start(),
            Signal::CycleBroken => self.cycle_broken(),
            Signal::CycleEnd => return self.cycle_end(),
        }
        Vec::new()
    }

    /// Whether increments of this book are applied at once.
    pub(crate) fn is_live(&self, key: &K) -> bool {
        let book = self.books.get(key);
        book.map_or(self.complete, |book| book.waiting.is_none())
    }

    /// The next increment packet, before its entries.
    pub(crate) fn packet(&mut self, seq: u32) {
        self.newest = seq;
        self.floor.get_or_insert(seq.saturating_sub(1));
    }

    /// Increment packets up to `seq` are lost. Books whose image already includes them are
    /// not affected.
    fn loss(&mut self, seq: u32) {
        let floor = self.floor.map_or(seq, |floor| floor.max(seq));
        self.floor = Some(floor);
        self.newest = self.newest.max(seq);
        self.complete = false;
        self.cycle = None;
        self.previous = None;
        for book in self.books.values_mut() {
            if book.waiting.is_some() || book.image_seq < floor {
                book.waiting = Some(Waiting::new(floor));
            }
        }
        self.waiting = self.books.values().filter(|b| b.waiting.is_some()).count();
    }

    /// The numbers start again. Every book is unknown until an image of the new session.
    fn new_session(&mut self) {
        *self = Self {
            old_session: true,
            ..Self::new(self.contiguous, self.channel_wide, self.end_is_sure)
        };
    }

    /// Replace the state of one book.
    fn set(&mut self, key: &K, book: Book<E>) {
        let waits = book.waiting.is_some();
        let old = match self.books.get_mut(key) {
            Some(known) => Some(std::mem::replace(known, book)),
            None => self.books.insert(key.clone(), book),
        };
        if old.is_some_and(|old| old.waiting.is_some()) {
            self.waiting = self.waiting.saturating_sub(1);
        }
        if waits {
            self.waiting = self.waiting.saturating_add(1);
        }
    }

    /// A book that was not seen before is empty if all others are known, and else it waits.
    fn ensure_known(&mut self, key: &K) {
        if !self.books.contains_key(key) {
            let book = if self.complete {
                Book::empty()
            } else {
                Book::waiting(self.floor.unwrap_or(0))
            };
            self.set(key, book);
        }
    }

    /// Take an increment. `rpt_seq` is 0 if the exchange sent none.
    pub(crate) fn increment(&mut self, key: &K, seq: u32, rpt_seq: u32, entry: E) -> Step<E> {
        self.ensure_known(key);
        let Some(book) = self.books.get_mut(key) else {
            return Step::Nothing;
        };
        let follows = book.rpt_seq != 0 && rpt_seq == book.rpt_seq.wrapping_add(1);
        let is_after_hole =
            self.contiguous && book.rpt_seq != 0 && rpt_seq > book.rpt_seq && !follows;
        let queued = Queued {
            seq,
            rpt_seq,
            entry,
        };
        match &mut book.waiting {
            // The next number proves that the lost packets had nothing for this book.
            Some(wait) if follows && wait.queue.is_empty() => {
                book.waiting = None;
                self.waiting = self.waiting.saturating_sub(1);
            }
            Some(wait) => {
                if let Some(dropped) = wait.push(queued) {
                    report_dropped(&mut self.drops, key, dropped);
                }
                return Step::Nothing;
            }
            None if in_image(seq, rpt_seq, book.image_seq, book.image_rpt_seq) => {
                return Step::Nothing;
            }
            None if is_after_hole => {
                let mut wait = Waiting::new(seq.saturating_sub(1));
                wait.queue.push_back(queued);
                book.waiting = Some(wait);
                self.waiting = self.waiting.saturating_add(1);
                return Step::Nothing;
            }
            None => {}
        }
        if rpt_seq != 0 {
            book.rpt_seq = rpt_seq;
        }
        Step::Apply(queued.entry)
    }

    /// The content of this book is wrong. It needs an image that includes all packets so far,
    /// because none of its increments are kept.
    pub(crate) fn distrust(&mut self, key: &K) {
        self.set(key, Book::waiting(self.newest));
    }

    /// The exchange says that this book is empty now, which is as good as an image.
    pub(crate) fn emptied(&mut self, key: &K, seq: u32, rpt_seq: u32) -> bool {
        if let Some(book) = self.books.get(key).filter(|b| b.waiting.is_none()) {
            if in_image(seq, rpt_seq, book.image_seq, book.image_rpt_seq) {
                return false;
            }
        }
        let book = Book {
            rpt_seq,
            ..Book::empty()
        };
        self.set(key, book);
        true
    }

    /// The exchange says that all of these books are empty now. `all` if there are no others.
    pub(crate) fn emptied_where(&mut self, all: bool, of: impl Fn(&K) -> bool) {
        for (_, book) in self.books.iter_mut().filter(|(key, _)| of(key)) {
            *book = Book::empty();
        }
        self.waiting = self.books.values().filter(|b| b.waiting.is_some()).count();
        self.complete |= all;
    }

    /// Images are coming from the first one on.
    fn cycle_start(&mut self) {
        self.old_session = false;
        self.assembly = Assembly::Between;
        // An image can wait before it is sent, but not for a whole cycle.
        self.proven = self.proven.max(self.last_start);
        self.last_start = self.newest;
        self.cycle = self.floor.map(|_| Cycle {
            since: if self.channel_wide {
                self.newest
            } else {
                self.proven
            },
            newest: self.newest,
            keys: HashSet::default(),
        });
    }

    /// Snapshot messages are missing.
    fn cycle_broken(&mut self) {
        self.assembly = Assembly::Lost;
        self.cycle = None;
    }

    /// A cycle is over. Returns the books that waited but had no image: the exchange sends
    /// none for an empty book. Their queued increments are to be applied to an empty book.
    fn cycle_end(&mut self) -> Vec<EmptyBook<K, E>> {
        let in_image = matches!(self.assembly, Assembly::Within(..) | Assembly::Unwanted(_));
        self.assembly = Assembly::Between;
        let Some(cycle) = self.cycle.take().filter(|_| !in_image) else {
            return Vec::new();
        };
        if self.floor.is_none_or(|floor| floor > cycle.since) {
            return Vec::new();
        }
        let Some(proof) = self.proof(cycle) else {
            return Vec::new();
        };
        self.complete = true;
        let mut empty = Vec::new();
        for (key, book) in &mut self.books {
            let Some(wait) = &mut book.waiting else {
                continue;
            };
            if wait.floor > proof.since || proof.keys.contains(key) {
                continue;
            }
            wait.queue.retain(|q| q.seq > proof.since);
            if self.contiguous && has_hole(&wait.queue, None) {
                continue;
            }
            let queue = Vec::from(std::mem::take(&mut wait.queue));
            self.waiting = self.waiting.saturating_sub(1);
            *book = Book {
                rpt_seq: queue.last().map_or(0, |q| q.rpt_seq),
                ..Book::empty()
            };
            empty.push(EmptyBook {
                key: key.clone(),
                queue,
            });
        }
        empty
    }

    /// What shows which books are empty after this whole cycle. `None` if it needs another one.
    ///
    /// The last images of a cycle can be lost without a sign of it, but not every time. So a book
    /// must be missing in two cycles, and one of them says so rightly. It is not known which one,
    /// so the increments since the earlier one count: the later ones of them repair the rest.
    fn proof(&mut self, cycle: Cycle<K>) -> Option<Cycle<K>> {
        if self.end_is_sure {
            return Some(cycle);
        }
        let keys = cycle.keys.clone();
        let previous = self.previous.replace(Cycle { keys, ..cycle })?;
        let mut proof = Cycle {
            since: previous.since,
            newest: previous.newest,
            keys: cycle.keys,
        };
        proof.keys.extend(previous.keys);
        Some(proof)
    }

    /// Take a snapshot message. `first` is `None` if the message does not say whether it is
    /// the first one of an image. Returns the image once it is complete, if its book waits for it.
    pub(crate) fn fragment(
        &mut self,
        head: ImageHead<K>,
        first: Option<bool>,
        last: bool,
        items: impl FnOnce() -> Vec<I>,
    ) -> Option<Image<K, I, E>> {
        let starts = first.unwrap_or(matches!(self.assembly, Assembly::Between));
        if !self.follows(&head.key, starts) {
            // Something is missing although no packet is.
            self.cycle = None;
            if !starts {
                self.assembly = Assembly::Lost;
            }
        }
        if starts {
            self.start_image(head);
        }
        if matches!(self.assembly, Assembly::Lost) {
            // The end of an image shows where the next one begins.
            if last {
                self.assembly = Assembly::Between;
            }
            return None;
        }
        if let Assembly::Within(_, all) = &mut self.assembly {
            all.extend(items());
        }
        if !last {
            return None;
        }
        match std::mem::replace(&mut self.assembly, Assembly::Between) {
            Assembly::Within(first_head, all) => self.adopt(first_head, all),
            Assembly::Lost | Assembly::Between | Assembly::Unwanted(_) => None,
        }
    }

    /// Whether a fragment of this book can come next.
    fn follows(&self, key: &K, starts: bool) -> bool {
        match &self.assembly {
            Assembly::Lost => true,
            Assembly::Between => starts,
            Assembly::Within(ImageHead { key: open, .. }, _) | Assembly::Unwanted(open) => {
                !starts && open == key
            }
        }
    }

    fn start_image(&mut self, head: ImageHead<K>) {
        if !self.old_session {
            // Images are made one after the other.
            self.proven = self.proven.max(head.last_seq.min(self.newest));
        }
        if let Some(cycle) = &mut self.cycle {
            if self.channel_wide {
                cycle.since = cycle.since.min(head.last_seq);
            } else if cycle.keys.is_empty() {
                cycle.since = cycle.since.max(head.last_seq.min(cycle.newest));
            } else {
                // Only the first image says when the cycle was made.
            }
            cycle.keys.insert(head.key.clone());
        }
        self.assembly = if self.wanted(&head) {
            Assembly::Within(head, Vec::new())
        } else {
            Assembly::Unwanted(head.key)
        };
    }

    fn wanted(&self, head: &ImageHead<K>) -> bool {
        let Some(floor) = self.floor.filter(|_| !self.old_session) else {
            return false;
        };
        let includes = if self.channel_wide {
            head.last_seq
        } else {
            head.last_seq.max(self.proven)
        };
        match self.books.get(&head.key) {
            Some(book) => book.waiting.as_ref().is_some_and(|w| w.floor <= includes),
            None => !self.complete && floor <= includes,
        }
    }

    fn adopt(&mut self, head: ImageHead<K>, items: Vec<I>) -> Option<Image<K, I, E>> {
        // Packets can be lost while the image arrives.
        if !self.wanted(&head) {
            return None;
        }
        self.ensure_known(&head.key);
        let book = self.books.get_mut(&head.key)?;
        let queue = &mut book.waiting.as_mut()?.queue;
        queue.retain(|q| !in_image(q.seq, q.rpt_seq, head.last_seq, head.rpt_seq));
        if self.contiguous && has_hole(queue, Some(head.rpt_seq)) {
            // A later image includes what is missing here.
            return None;
        }
        let queue = Vec::from(std::mem::take(queue));
        *book = Book {
            rpt_seq: queue.last().map_or(head.rpt_seq, |q| q.rpt_seq),
            image_rpt_seq: head.rpt_seq,
            image_seq: head.last_seq,
            waiting: None,
        };
        self.waiting = self.waiting.saturating_sub(1);
        Some(Image { head, items, queue })
    }
}

fn report_dropped(log: &mut ErrorLog, key: &impl Display, packet: u32) {
    log.write(
        monotonic_ns(),
        format_args!(
            "{key}: more than {MAX_QUEUED} increments wait for an image; \
             packet {packet} is given up"
        ),
    );
}

/// `RptSeq` counts the changes of one book, so it decides. Packet numbers are only for
/// entries without one.
fn in_image(seq: u32, rpt_seq: u32, image_seq: u32, image_rpt_seq: u32) -> bool {
    if rpt_seq != 0 && image_rpt_seq != 0 {
        rpt_seq <= image_rpt_seq
    } else {
        seq <= image_seq
    }
}

/// Whether an increment is missing in the queue, or between `after` and its first one.
fn has_hole<E>(queue: &VecDeque<Queued<E>>, after: Option<u32>) -> bool {
    let first = after.into_iter();
    let numbers = first.chain(queue.iter().map(|q| q.rpt_seq));
    numbers
        .clone()
        .zip(numbers.skip(1))
        .any(|(a, b)| b != a.wrapping_add(1))
}
