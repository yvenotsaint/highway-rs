#![forbid(unsafe_code)]

//! Puts the packets of redundant A/B lines into one order and gives the other line
//! time to fill a hole before it is reported as a gap.

use std::cmp::Ordering;
use std::collections::BTreeMap;

/// Settings of a [`FeedSequencer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequencerConfig {
    /// How long to wait for a missing packet, from the arrival of the first packet after it.
    pub gap_wait_ns: u64,
    /// Packets kept while waiting. The wait ends early when there are this many.
    pub max_held: usize,
    /// A packet with a used number, sent this much later than the newest one, starts a
    /// new numbering. `None`: only [`FeedSequencer::restart_at`] does.
    pub restart_after_ns: Option<u64>,
}

impl Default for SequencerConfig {
    fn default() -> Self {
        Self {
            gap_wait_ns: 5_000_000,
            max_held: 1024,
            restart_after_ns: None,
        }
    }
}

/// What to do with a packet given to [`FeedSequencer::offer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offered {
    /// The next packet in order: process it now, then call [`FeedSequencer::next_ready`].
    Process,
    /// Ahead of a hole. A copy is kept for [`FeedSequencer::next_ready`].
    Held,
    /// The other line was faster, or the packet came after its gap was reported: ignore it.
    Duplicate,
    /// The sender started a new numbering: process the packet now as the first one of it.
    /// Packets held from the old numbering are gone.
    Restart,
}

/// What [`FeedSequencer::next_ready`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ready {
    /// Packets `expected..got` came on no line in time.
    Gap { expected: u32, got: u32 },
    /// The next packet in order.
    Packet { seq: u32, packet: Vec<u8> },
}

#[derive(Debug)]
struct HeldPacket {
    sent_ns: u64,
    arrived_ns: u64,
    packet: Vec<u8>,
}

/// Orders the packets of all lines of one channel by sequence number.
///
/// Unlike [`crate::FeedArbitrator`], it does not report a gap at once: packets after the
/// hole are held for [`SequencerConfig::gap_wait_ns`], and the slower line can still fill it.
///
/// All times are nanoseconds. `sent_ns` is the time in the packet and is only compared
/// with other `sent_ns`; `now_ns` is the local clock.
#[derive(Debug, Default)]
pub struct FeedSequencer {
    config: SequencerConfig,
    next: Option<u32>,
    newest_sent_ns: u64,
    /// Send time of the packet that started this numbering. Packets ahead that are not
    /// newer belong to the numbering before it.
    numbering_sent_ns: Option<u64>,
    held: BTreeMap<u32, HeldPacket>,
    duplicates: u64,
    gaps: u64,
}

impl FeedSequencer {
    pub fn new(config: SequencerConfig) -> Self {
        Self {
            config,
            ..Self::default()
        }
    }

    /// Forget the numbering and every held packet. The next packet is taken as it comes.
    pub fn reset(&mut self) {
        self.next = None;
        self.newest_sent_ns = 0;
        self.numbering_sent_ns = None;
        self.held.clear();
    }

    /// Continue with `next_seq`, as a message sent at `sent_ns` orders. Held packets stay
    /// if they were sent later and are not before `next_seq`.
    pub fn restart_at(&mut self, next_seq: u32, sent_ns: u64) {
        self.next = Some(next_seq);
        self.newest_sent_ns = sent_ns;
        self.numbering_sent_ns = Some(sent_ns);
        self.held
            .retain(|seq, held| *seq >= next_seq && held.sent_ns > sent_ns);
    }

    /// Take a packet from any line.
    pub fn offer(&mut self, seq: u32, sent_ns: u64, packet: &[u8], now_ns: u64) -> Offered {
        let Some(next) = self.next else {
            self.accept(seq, sent_ns);
            return Offered::Process;
        };
        if self.numbering_sent_ns.is_some_and(|start| sent_ns < start) {
            return self.duplicate();
        }
        match seq.cmp(&next) {
            Ordering::Equal => {
                self.held.remove(&seq);
                self.accept(seq, sent_ns);
                Offered::Process
            }
            Ordering::Less if self.starts_new_numbering(sent_ns) => {
                self.held.clear();
                self.numbering_sent_ns = Some(sent_ns);
                self.accept(seq, sent_ns);
                Offered::Restart
            }
            Ordering::Less => self.duplicate(),
            Ordering::Greater => {
                let old = self.numbering_sent_ns == Some(sent_ns);
                if old || self.held.contains_key(&seq) {
                    return self.duplicate();
                }
                self.held.insert(
                    seq,
                    HeldPacket {
                        sent_ns,
                        arrived_ns: now_ns,
                        packet: packet.to_vec(),
                    },
                );
                Offered::Held
            }
        }
    }

    /// The next held packet in order, or a gap whose wait is over. Call it until it returns
    /// `None`, after every processed packet and also when no packet comes.
    pub fn next_ready(&mut self, now_ns: u64) -> Option<Ready> {
        let next = self.next?;
        let got = *self.held.keys().next()?;
        if got > next {
            if self.held.len() < self.config.max_held && now_ns < self.wait_until_ns()? {
                return None;
            }
            self.gaps = self.gaps.saturating_add(1);
            self.next = Some(got);
            return Some(Ready::Gap {
                expected: next,
                got,
            });
        }
        let (seq, held) = self.held.pop_first()?;
        self.accept(seq, held.sent_ns);
        Some(Ready::Packet {
            seq,
            packet: held.packet,
        })
    }

    /// When the wait for the missing packet ends. `None` while nothing is missing.
    pub fn wait_until_ns(&self) -> Option<u64> {
        self.held
            .values()
            .map(|held| held.arrived_ns)
            .min()
            .map(|first| first.saturating_add(self.config.gap_wait_ns))
    }

    pub fn duplicates(&self) -> u64 {
        self.duplicates
    }

    pub fn gaps(&self) -> u64 {
        self.gaps
    }

    fn accept(&mut self, seq: u32, sent_ns: u64) {
        self.next = Some(seq.wrapping_add(1));
        self.newest_sent_ns = self.newest_sent_ns.max(sent_ns);
    }

    fn duplicate(&mut self) -> Offered {
        self.duplicates = self.duplicates.saturating_add(1);
        Offered::Duplicate
    }

    fn starts_new_numbering(&self, sent_ns: u64) -> bool {
        self.config.restart_after_ns.is_some_and(|after| {
            sent_ns > self.newest_sent_ns && sent_ns.saturating_sub(self.newest_sent_ns) >= after
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: u64 = 100;

    fn sequencer() -> FeedSequencer {
        FeedSequencer::new(SequencerConfig {
            gap_wait_ns: WAIT,
            max_held: 4,
            restart_after_ns: Some(1_000),
        })
    }

    fn packet(seq: u32, body: &[u8]) -> Option<Ready> {
        Some(Ready::Packet {
            seq,
            packet: body.to_vec(),
        })
    }

    fn gap(expected: u32, got: u32) -> Option<Ready> {
        Some(Ready::Gap { expected, got })
    }

    #[test]
    fn the_other_line_fills_a_hole_in_time() {
        let mut seq = sequencer();
        assert_eq!(seq.offer(10, 10, b"a", 0), Offered::Process);
        assert_eq!(seq.offer(10, 10, b"a", 1), Offered::Duplicate);
        assert_eq!(seq.offer(12, 12, b"c", 2), Offered::Held);
        assert_eq!(seq.offer(12, 12, b"c", 3), Offered::Duplicate);
        assert_eq!(seq.next_ready(2 + WAIT - 1), None);

        assert_eq!(seq.offer(11, 11, b"b", 50), Offered::Process);
        assert_eq!(seq.next_ready(50), packet(12, b"c"));
        assert_eq!(seq.next_ready(50), None);
        assert_eq!(seq.gaps(), 0);
        assert_eq!(seq.offer(13, 13, b"d", 51), Offered::Process);
    }

    #[test]
    fn a_hole_that_stays_is_a_gap_after_the_wait() {
        let mut seq = sequencer();
        seq.offer(10, 10, b"a", 0);
        seq.offer(13, 13, b"d", 5);
        seq.offer(15, 15, b"f", 60);
        assert_eq!(seq.wait_until_ns(), Some(5 + WAIT));
        assert_eq!(seq.next_ready(5 + WAIT), gap(11, 13));
        assert_eq!(seq.next_ready(5 + WAIT), packet(13, b"d"));
        // The second hole has its own wait.
        assert_eq!(seq.next_ready(5 + WAIT), None);
        assert_eq!(seq.offer(12, 12, b"c", 110), Offered::Duplicate);
        assert_eq!(seq.next_ready(60 + WAIT), gap(14, 15));
        assert_eq!(seq.next_ready(60 + WAIT), packet(15, b"f"));
        assert_eq!(seq.next_ready(60 + WAIT), None);
        assert_eq!(seq.gaps(), 2);
        assert_eq!(seq.wait_until_ns(), None);
    }

    #[test]
    fn a_full_store_ends_the_wait() {
        let mut seq = sequencer();
        seq.offer(1, 1, b"", 0);
        for number in 3..6 {
            seq.offer(number, 3, b"", 0);
        }
        assert_eq!(seq.next_ready(0), None);
        seq.offer(6, 3, b"", 0);
        assert_eq!(seq.next_ready(0), gap(2, 3));
    }

    #[test]
    fn numbers_that_start_again_are_not_duplicates() {
        let mut seq = sequencer();
        seq.offer(500, 5_000, b"", 0);
        seq.offer(502, 5_002, b"", 0);
        assert_eq!(seq.offer(1, 5_999, b"", 0), Offered::Duplicate);
        assert_eq!(seq.offer(1, 9_000, b"", 0), Offered::Restart);
        assert_eq!(seq.next_ready(WAIT), None);
        // The slower line still sends the old numbering.
        assert_eq!(seq.offer(501, 5_001, b"", 0), Offered::Duplicate);
        assert_eq!(seq.offer(1, 9_000, b"", 0), Offered::Duplicate);
        assert_eq!(seq.offer(2, 9_001, b"", 0), Offered::Process);
    }

    #[test]
    fn a_reset_message_sets_the_next_number() {
        let mut seq = sequencer();
        seq.offer(500, 5_000, b"reset", 0);
        seq.offer(502, 5_002, b"old", 0);
        seq.offer(503, 5_100, b"new", 0);
        seq.restart_at(502, 5_050);
        // The same reset message on the slower line, and an older packet with the next number.
        assert_eq!(seq.offer(500, 5_050, b"reset", 0), Offered::Duplicate);
        assert_eq!(seq.offer(502, 5_002, b"old", 0), Offered::Duplicate);
        assert_eq!(seq.offer(600, 5_050, b"reset", 0), Offered::Duplicate);
        assert_eq!(seq.offer(502, 5_050, b"first", 0), Offered::Process);
        assert_eq!(seq.next_ready(0), packet(503, b"new"));
    }

    #[test]
    fn a_reset_sequencer_starts_with_any_packet() {
        let mut seq = sequencer();
        seq.offer(500, 5_000, b"", 0);
        seq.offer(502, 5_002, b"", 0);
        seq.reset();
        assert_eq!(seq.next_ready(WAIT), None);
        assert_eq!(seq.offer(7, 1, b"", 0), Offered::Process);
    }
}
