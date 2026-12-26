#![forbid(unsafe_code)]

//! A/B UDP multicast feed arbitration (`MsgSeqNum` dedup) and Snapshot + Incremental
//! gap recovery state machine.

use std::cmp::Ordering;
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArbiterAction {
    /// Next expected packet in order — process immediately.
    Process(u32),
    /// Duplicate packet from redundant line (A/B) — ignore.
    Duplicate,
    /// Sequence gap detected (`expected..got`) — trigger snapshot recovery.
    Gap { expected: u32, got: u32 },
}

/// First-packet-wins A/B feed arbitrator keyed by `MsgSeqNum`.
#[derive(Debug, Default)]
pub struct FeedArbitrator {
    next_expected: Option<u32>,
    duplicates: u64,
    gaps: u64,
}

impl FeedArbitrator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset(&mut self) {
        self.next_expected = None;
    }

    pub fn reset_to(&mut self, next_seq: u32) {
        self.next_expected = Some(next_seq);
    }

    #[inline]
    pub fn observe(&mut self, seq: u32) -> ArbiterAction {
        let Some(exp) = self.next_expected else {
            self.next_expected = Some(seq.wrapping_add(1));
            return ArbiterAction::Process(seq);
        };
        match seq.cmp(&exp) {
            Ordering::Equal => {
                self.next_expected = Some(seq.wrapping_add(1));
                ArbiterAction::Process(seq)
            }
            Ordering::Less => {
                self.duplicates = self.duplicates.saturating_add(1);
                ArbiterAction::Duplicate
            }
            Ordering::Greater => {
                self.gaps = self.gaps.saturating_add(1);
                self.next_expected = Some(seq.wrapping_add(1));
                ArbiterAction::Gap {
                    expected: exp,
                    got: seq,
                }
            }
        }
    }

    pub fn duplicates(&self) -> u64 {
        self.duplicates
    }

    pub fn gaps(&self) -> u64 {
        self.gaps
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryPhase {
    WaitIdf,
    WaitSnapshot,
    Online,
}

/// Buffers live incremental packets while a Snapshot channel replays, then drains
/// only buffered incrementals with `seq > last_msg_seq_num_processed`.
pub struct RecoveryStateMachine<T> {
    phase: RecoveryPhase,
    buffer: VecDeque<(u32, T)>,
    max_buffer: usize,
    /// The newest packet that did not fit into the buffer.
    newest_lost: Option<u32>,
}

impl<T> RecoveryStateMachine<T> {
    pub fn new(max_buffer: usize) -> Self {
        Self {
            phase: RecoveryPhase::WaitIdf,
            buffer: VecDeque::with_capacity(max_buffer.min(4096)),
            max_buffer,
            newest_lost: None,
        }
    }

    #[inline]
    pub fn phase(&self) -> RecoveryPhase {
        self.phase
    }

    pub fn on_idf_complete(&mut self) {
        if self.phase == RecoveryPhase::WaitIdf {
            self.phase = RecoveryPhase::WaitSnapshot;
        }
    }

    pub fn on_gap(&mut self) {
        self.phase = RecoveryPhase::WaitSnapshot;
        self.buffer.clear();
        self.newest_lost = None;
    }

    /// Push a live incremental packet. Returns `Some(item)` immediately when `Online`,
    /// or buffers it while waiting for a snapshot.
    pub fn on_incremental(&mut self, seq: u32, item: T) -> Option<T> {
        if self.phase == RecoveryPhase::Online {
            return Some(item);
        }
        self.buffer.push_back((seq, item));
        if self.buffer.len() > self.max_buffer {
            // The oldest is the one the snapshot most likely has.
            let oldest = self.buffer.pop_front().map(|(lost, _)| lost);
            self.newest_lost = self.newest_lost.max(oldest);
        }
        None
    }

    /// Complete snapshot at `last_seq_processed`, returning all buffered incrementals
    /// strictly newer than `last_seq_processed` and transitioning to `Online`.
    ///
    /// If the buffer was too small for all of those, the phase stays `WaitSnapshot` and
    /// nothing is returned: only a newer snapshot closes the gap.
    pub fn on_snapshot_complete(&mut self, last_seq_processed: u32) -> Vec<T> {
        if self.newest_lost.is_some_and(|lost| lost > last_seq_processed) {
            self.phase = RecoveryPhase::WaitSnapshot;
            return Vec::new();
        }
        self.newest_lost = None;
        self.phase = RecoveryPhase::Online;
        let mut replay = Vec::new();
        while let Some((seq, item)) = self.buffer.pop_front() {
            if seq > last_seq_processed {
                replay.push(item);
            }
        }
        replay
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ab_arbitrator_dedups_and_recovery_replays_post_snapshot_incrementals() {
        let mut arb = FeedArbitrator::new();
        assert_eq!(arb.observe(10), ArbiterAction::Process(10));
        assert_eq!(arb.observe(10), ArbiterAction::Duplicate); // B-line duplicate
        assert_eq!(arb.observe(11), ArbiterAction::Process(11));
        assert_eq!(
            arb.observe(14),
            ArbiterAction::Gap {
                expected: 12,
                got: 14
            }
        );

        let mut rec = RecoveryStateMachine::new(64);
        rec.on_idf_complete();
        assert_eq!(rec.phase(), RecoveryPhase::WaitSnapshot);
        assert!(rec.on_incremental(100, "old").is_none());
        assert!(rec.on_incremental(102, "new1").is_none());
        assert!(rec.on_incremental(103, "new2").is_none());

        let drained = rec.on_snapshot_complete(101);
        assert_eq!(rec.phase(), RecoveryPhase::Online);
        assert_eq!(drained, vec!["new1", "new2"]);
        assert_eq!(rec.on_incremental(104, "live"), Some("live"));
    }
    #[test]
    fn a_buffer_that_was_too_small_does_not_pass_for_a_recovery() {
        let mut rec = RecoveryStateMachine::new(2);
        rec.on_idf_complete();
        for seq in 10..14 {
            assert!(rec.on_incremental(seq, seq).is_none());
        }
        // 10 and 11 are lost, and this snapshot ends before 11.
        assert!(rec.on_snapshot_complete(10).is_empty());
        assert_eq!(rec.phase(), RecoveryPhase::WaitSnapshot);
        assert_eq!(rec.on_snapshot_complete(11), [12, 13]);
        assert_eq!(rec.phase(), RecoveryPhase::Online);

        // A new gap starts with an empty buffer.
        rec.on_gap();
        assert!(rec.on_incremental(20, 20).is_none());
        assert_eq!(rec.on_snapshot_complete(5), [20]);
    }
}
