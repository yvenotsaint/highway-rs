//! From datagrams to messages in the right order. Every MOEX channel numbers its packets on its
//! own, and its A and B lines carry the same packets.

use std::collections::VecDeque;

use hw_fast::{
    decode_moex_preamble, DecodedFastMsg, FastDecoder, FeedSequencer, Offered, Ready,
    SequencerConfig,
};

use crate::errors::ErrorLog;
use crate::fields::{number, sending_time_ns};
use crate::header::{has_template_id, Header, SEQUENCE_RESET};
use crate::mapper::{Mapper, SNAPSHOTS};
use crate::recovery::{Origin, Signal};

/// How long the other line has to deliver a missing packet.
pub(crate) const GAP_WAIT_NS: u64 = 5_000_000;
/// Used packet numbers this long after the newest packet are a new numbering.
const RESTART_AFTER_NS: u64 = 1_000_000_000;
/// The SPECTRA message of a channel that has nothing to send.
const HEARTBEAT: u32 = 6;
/// Reset messages to remember. `FO-TRADES` sends two at a time, and each line sends them.
const MAX_RESETS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    /// The same definitions or statistics in a loop.
    Replay,
    /// Book increments that the snapshot channel completes.
    Book,
    Snapshot,
    Other,
}

/// One channel, which both of its lines feed.
pub(crate) struct Channel {
    name: String,
    role: Role,
    sequencer: FeedSequencer,
    /// SPECTRA leaves out the template id if it is the same as in the packet before.
    template: Option<u32>,
    /// No packet is missing since `template`.
    template_is_sure: bool,
    last_seq: u32,
    /// Handled reset messages: number, new number and time.
    resets: VecDeque<(u32, u32, u64)>,
    /// Without recovery, a new numbering empties the books that came from this channel.
    fed_books: bool,
    /// A new numbering ends the statistics that came from this channel.
    fed_statistics: bool,
    /// When the last new numbering started.
    restarted_ns: Option<u64>,
    /// When the running cycle of a replay channel started.
    cycle_ns: Option<u64>,
    /// When the last packet came from one of the lines.
    heard_ns: Option<u64>,
    /// The log says that the channel is silent.
    silence_logged: bool,
    errors: ErrorLog,
}

impl Channel {
    pub(crate) fn new(name: &str, role: Role) -> Self {
        let restart_after_ns = match role {
            // One cycle can follow directly on the other.
            Role::Snapshot => 0,
            Role::Replay | Role::Book | Role::Other => RESTART_AFTER_NS,
        };
        Self {
            name: name.to_string(),
            role,
            sequencer: FeedSequencer::new(SequencerConfig {
                gap_wait_ns: GAP_WAIT_NS,
                restart_after_ns: Some(restart_after_ns),
                ..SequencerConfig::default()
            }),
            template: None,
            template_is_sure: false,
            last_seq: 0,
            resets: VecDeque::new(),
            fed_books: false,
            fed_statistics: false,
            restarted_ns: None,
            cycle_ns: None,
            heard_ns: None,
            silence_logged: false,
            errors: ErrorLog::default(),
        }
    }

    /// `sent_ns` is the time of the message.
    fn origin(&self, seq: u32, sent_ns: Option<u64>) -> Origin {
        match self.role {
            Role::Book => Origin::Increments(seq),
            Role::Snapshot => Origin::Snapshot,
            // A packet of the cycle before can come after the first one of this cycle.
            Role::Replay => Origin::Replay(self.cycle_ns.filter(|_| sent_ns >= self.cycle_ns)),
            Role::Other => Origin::Direct,
        }
    }

    /// Take a packet from one of the lines.
    pub(crate) fn receive(
        &mut self,
        pkt: &[u8],
        now_ns: u64,
        decoder: &mut FastDecoder,
        mapper: &mut Mapper,
    ) {
        let (seq, body) = match decode_moex_preamble(pkt) {
            Ok(parts) => parts,
            Err(e) => {
                self.errors
                    .write(now_ns, format_args!("{}: {e}", self.name));
                return;
            }
        };
        self.heard_ns = Some(now_ns);
        if self.role == Role::Replay {
            // Both lines and all cycles come here, so the packet before can be another one.
            self.template_is_sure &= seq == self.last_seq.wrapping_add(1);
            self.process(seq, body, now_ns, decoder, mapper);
            return;
        }
        let head = Header::read(body);
        let sent_ns = head.sent_ns.unwrap_or(0);
        // Increments that follow the reset are held or dropped until it is handled, and it can
        // itself be ahead of a hole. On a snapshot channel it says that all images were sent.
        if let (Some(new_seq), Role::Book | Role::Other) = (head.new_seq, self.role) {
            // The other line's copy can come after packets with another template.
            if self.reset(seq, new_seq, sent_ns, mapper) {
                self.template = Some(SEQUENCE_RESET);
                self.template_is_sure = true;
            }
            self.release(0, decoder, mapper);
            return;
        }
        let was_waiting = self.sequencer.wait_until_ns().is_some();
        match self.sequencer.offer(seq, sent_ns, body, now_ns) {
            Offered::Duplicate => return,
            Offered::Held => {}
            Offered::Process => self.process(seq, body, now_ns, decoder, mapper),
            Offered::Restart => {
                self.restarted(seq, sent_ns, !was_waiting, mapper);
                self.process(seq, body, now_ns, decoder, mapper);
            }
        }
        // Only what is in order: the sockets can still have the missing packet.
        self.release(0, decoder, mapper);
    }

    /// Process held packets that are in order now, and give up holes whose wait is over.
    pub(crate) fn release(&mut self, now_ns: u64, decoder: &mut FastDecoder, mapper: &mut Mapper) {
        while let Some(ready) = self.sequencer.next_ready(now_ns) {
            match ready {
                Ready::Gap { got, .. } => {
                    self.template_is_sure = false;
                    self.lost(got.wrapping_sub(1), mapper);
                }
                Ready::Packet { seq, packet } => {
                    self.process(seq, &packet, now_ns, decoder, mapper);
                }
            }
        }
    }

    /// Packets up to `seq` are lost.
    fn lost(&mut self, seq: u32, mapper: &mut Mapper) {
        match self.role {
            Role::Book => mapper.on_signal(Signal::Loss(seq)),
            Role::Snapshot => mapper.on_signal(Signal::CycleBroken),
            Role::Other => mapper.on_other_gap(),
            Role::Replay => {}
        }
    }

    /// The numbers started again without a message, now with packet `seq`.
    fn restarted(&mut self, seq: u32, sent_ns: u64, is_complete: bool, mapper: &mut Mapper) {
        self.template_is_sure = false;
        match self.role {
            // ASTS starts every cycle at 1. SPECTRA sends a reset message before that, so there
            // the end of the cycle is missing.
            Role::Snapshot if is_complete && seq == 1 && !mapper.resets_by_message() => {
                mapper.on_signal(Signal::CycleEnd);
            }
            Role::Snapshot => mapper.on_signal(Signal::CycleBroken),
            Role::Book | Role::Other | Role::Replay => {
                self.new_session(sent_ns, mapper);
                if seq != 1 {
                    self.lost(seq.wrapping_sub(1), mapper);
                }
            }
        }
    }

    fn new_session(&mut self, sent_ns: u64, mapper: &mut Mapper) {
        self.restarted_ns = Some(sent_ns);
        if self.fed_statistics {
            mapper.restart_statistics(sent_ns);
        }
        if self.role == Role::Book {
            mapper.on_signal(Signal::NewSession);
        } else if self.fed_books && !mapper.recovers_books() {
            mapper.clear_books();
        } else {
            // This channel has no books, or the snapshot channel looks after them.
        }
    }

    /// Handle message `seq`, which sets the next packet number to `new_seq`. Returns whether it
    /// is new, not the other line's copy.
    fn reset(&mut self, seq: u32, new_seq: u32, sent_ns: u64, mapper: &mut Mapper) -> bool {
        let reset = (seq, new_seq, sent_ns);
        if self.resets.contains(&reset) {
            return false;
        }
        if self.resets.len() >= MAX_RESETS {
            self.resets.pop_front();
        }
        self.resets.push_back(reset);
        self.sequencer.restart_at(new_seq, sent_ns);
        match self.role {
            Role::Snapshot => mapper.on_signal(Signal::CycleEnd),
            Role::Book | Role::Other | Role::Replay => self.new_session(sent_ns, mapper),
        }
        true
    }

    /// Decode a packet and hand over its messages. Packets come here in order.
    fn process(
        &mut self,
        seq: u32,
        body: &[u8],
        now_ns: u64,
        decoder: &mut FastDecoder,
        mapper: &mut Mapper,
    ) {
        self.last_seq = seq;
        match self.role {
            Role::Book => mapper.on_signal(Signal::Packet(seq)),
            Role::Snapshot if seq == 1 => mapper.on_signal(Signal::CycleStart),
            Role::Snapshot | Role::Replay | Role::Other => {}
        }
        if !has_template_id(body) && !self.template_is_sure {
            self.guess_template(body, decoder, mapper);
        }
        decoder.reset_with_template(self.template);
        let mut rest = body;
        while !rest.is_empty() {
            match decoder.decode_message(rest) {
                Ok((msg, consumed)) => {
                    self.on_message(seq, &msg, mapper);
                    rest = rest.get(consumed..).unwrap_or_default();
                }
                Err(e) => {
                    let name = &self.name;
                    self.errors
                        .write(now_ns, format_args!("{name}: packet {seq}: {e}"));
                    self.lost(seq, mapper);
                    break;
                }
            }
        }
        if let Some(template) = decoder.last_template() {
            self.template_is_sure |= has_template_id(body);
            self.template = Some(template);
        }
    }

    fn on_message(&mut self, seq: u32, msg: &DecodedFastMsg, mapper: &mut Mapper) {
        let sent_ns = msg.get_uint("SendingTime").and_then(sending_time_ns);
        let is_reset = msg.template_id == SEQUENCE_RESET && mapper.resets_by_message();
        // SPECTRA starts a cycle with a reset, and ASTS with packet 1.
        if is_reset || (seq == 1 && !mapper.resets_by_message()) {
            self.cycle_ns = self.cycle_ns.max(sent_ns);
        }
        if !is_reset {
            if !self.fed_statistics && mapper.changes_statistics(msg) {
                self.fed_statistics = true;
                // Those of the images can be from the numbering before.
                if let Some(restarted_ns) = self.restarted_ns {
                    mapper.restart_statistics(restarted_ns);
                }
            }
            let content = mapper.on_message(msg, self.origin(seq, sent_ns));
            self.fed_books |= content.books;
            if content.restart {
                self.new_session(sent_ns.unwrap_or(0), mapper);
            }
            return;
        }
        if let (Some(new_seq), true) = (number(msg, "NewSeqNo"), self.role != Role::Replay) {
            self.reset(seq, new_seq, sent_ns.unwrap_or(0), mapper);
        }
    }

    /// After a late start or a loss, the last template id is not known. The channel can carry
    /// only a few templates, and only the right one fits the packet to the last byte.
    fn guess_template(&mut self, body: &[u8], decoder: &mut FastDecoder, mapper: &Mapper) {
        let Some(usual) = mapper.usual_template(self.role) else {
            return;
        };
        let known = [
            self.template,
            Some(usual),
            // Statistics in a loop.
            Some(SNAPSHOTS),
            Some(HEARTBEAT),
            Some(SEQUENCE_RESET),
        ];
        let fits = |template: &u32| {
            decoder.reset_with_template(Some(*template));
            matches!(decoder.decode_message(body), Ok((_, consumed)) if consumed == body.len())
        };
        self.template = known.into_iter().flatten().find(fits);
        self.template_is_sure = self.template.is_some();
    }

    /// Whether nothing came for longer than `limit_ns`, not even a heartbeat, or nothing has
    /// come yet. Writes to the log when that begins and ends.
    pub(crate) fn is_silent(&mut self, now_ns: u64, limit_ns: u64) -> bool {
        // The clock starts with the program.
        let is_late = now_ns.saturating_sub(self.heard_ns.unwrap_or(0)) > limit_ns;
        if is_late != self.silence_logged {
            self.silence_logged = is_late;
            let (name, secs) = (&self.name, limit_ns / 1_000_000_000);
            if is_late {
                eprintln!(
                    "[hw-adapter-moex-fast] {name}: nothing for {secs} s; all instruments are STALE"
                );
            } else {
                eprintln!("[hw-adapter-moex-fast] {name}: receiving again");
            }
        }
        is_late || self.heard_ns.is_none()
    }

    pub(crate) fn role(&self) -> Role {
        self.role
    }

    /// Whether a hole waits for the other line.
    pub(crate) fn is_waiting(&self) -> bool {
        self.sequencer.wait_until_ns().is_some()
    }

    /// The lines were left. What comes after the next join does not follow on this.
    pub(crate) fn leave(&mut self, mapper: &mut Mapper) {
        self.sequencer.reset();
        self.template_is_sure = false;
        mapper.on_signal(Signal::CycleBroken);
    }

    /// Take only the number of a packet.
    #[cfg(test)]
    pub(crate) fn offer(&mut self, seq: u32) -> Offered {
        self.sequencer.offer(seq, 0, &[], 0)
    }
}
