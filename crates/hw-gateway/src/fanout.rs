//! Fan-out of broadcast ring records to the subscribed sessions.
//!
//! The per-record functions are `inline(always)`: with plain `inline` each record costs about
//! 10% more, because the compiler leaves calls in the drain loop.

use hw_proto::{
    encode_book_delta_flagged, encode_kv_batch, encode_name_info, encode_status, encode_trade,
};
use hw_ring::ReadOutcome;
use hw_types::keys::{
    KEY_BID, KEY_BIDDEPTH, KEY_LAST, KEY_OFFER, KEY_OFFERDEPTH, KEY_QTY, KEY_SRC_STATUS, KEY_TIME,
};
use hw_types::{
    book_action, stream_class, BookDeltaPayload, BookLevelOp, BusSlot, Hdr, InstrumentId, KeyId,
    KvUpdatePayload, RecordKind, SourceId, SourceStatus, TradePayload, MAX_BOOK_OPS_PER_SLOT,
    MAX_KV_PAIRS_PER_SLOT,
};
use log::warn;

use crate::server::GatewayServer;
use crate::session::{Session, Sessions, SubEntry};
use crate::{key_bit, table_index};

const MAX_RING_BATCH: usize = 1024;

/// Keys a book delta may change.
const BBO_MASK: u128 =
    key_bit(KEY_BID) | key_bit(KEY_OFFER) | key_bit(KEY_BIDDEPTH) | key_bit(KEY_OFFERDEPTH);

/// Keys a trade changes.
const LAST_MASK: u128 = key_bit(KEY_LAST) | key_bit(KEY_QTY) | key_bit(KEY_TIME);

const STATUS_MASK: u128 = key_bit(KEY_SRC_STATUS);

impl GatewayServer {
    /// Fan out up to `MAX_RING_BATCH` records.
    #[inline(always)]
    pub(crate) fn drain_ring(&mut self, sessions: &mut Sessions) {
        for _ in 0..MAX_RING_BATCH {
            match self.reader.try_read() {
                ReadOutcome::Empty => break,
                ReadOutcome::Overrun {
                    missed_seq,
                    latest_seq,
                } => {
                    warn!("gateway broadcast overrun missed={missed_seq} latest={latest_seq}; resyncing");
                    self.resync(sessions);
                    break;
                }
                ReadOutcome::Record(slot) => self.fan_out(&slot, sessions),
            }
        }
    }

    /// Tell every logged-in session about the gap and resend the stored state it subscribed to.
    #[cold]
    fn resync(&mut self, sessions: &mut Sessions) {
        // The gap may have hidden a registration.
        self.add_new_instruments(sessions);
        for sess in sessions.values_mut().filter(|s| s.authenticated) {
            let system = SourceId::System.as_u16();
            encode_status(&mut sess.out_buf, system, 0, SourceStatus::Gap);
            let subs: Vec<(InstrumentId, SubEntry)> =
                sess.subs.iter().map(|(&i, &e)| (i, e)).collect();
            for (inst, sub) in subs {
                if sub.wants(stream_class::CLASS_NAMES) {
                    self.send_names(sess, inst);
                }
                if sub.wants(stream_class::CLASS_KV) {
                    sess.send_snapshot_from_lvc(&self.lvc, inst, sub.key_mask);
                }
                if sub.wants(stream_class::CLASS_BOOK) {
                    sess.send_book_snapshot_from_lvc(&self.lvc, inst, sub.book_depth);
                }
            }
        }
    }

    #[inline(always)]
    fn fan_out(&mut self, slot: &BusSlot, sessions: &mut Sessions) {
        match slot.kind() {
            RecordKind::KvUpdate => self.fan_out_kv(slot, sessions),
            RecordKind::BookDelta => self.fan_out_book(slot, sessions),
            RecordKind::Trade => self.fan_out_trade(slot, sessions),
            RecordKind::Status => self.fan_out_status(slot, sessions),
            RecordKind::PathReg => self.add_new_instruments(sessions),
            RecordKind::NameInfo => self.fan_out_names(slot, sessions),
            RecordKind::Empty => {}
        }
    }

    /// Tokens of the sessions subscribed to `inst`.
    #[inline(always)]
    fn subscribers(&self, inst: InstrumentId) -> &[usize] {
        self.sub_index
            .get(table_index(inst))
            .map_or(&[], |tokens| tokens.as_slice())
    }

    #[inline(always)]
    fn fan_out_kv(&self, slot: &BusSlot, sessions: &mut Sessions) {
        let subscribers = self.subscribers(slot.hdr.inst);
        if subscribers.is_empty() {
            return;
        }
        let Some(kv) = slot.as_kv_update() else {
            return;
        };
        let changed = kv_pairs(&kv).fold(0, |mask, (key, _)| mask | key_bit(key));
        for tok in subscribers {
            let Some((sess, sub)) = subscribed(sessions, *tok, slot.hdr.inst) else {
                continue;
            };
            let hit = changed & sub.key_mask;
            if hit == 0 || !sub.wants(stream_class::CLASS_KV) {
                continue;
            }
            let hit = sess.new_keys(slot.hdr.inst, slot.hdr.seq, hit);
            if hit == 0 {
                continue;
            }
            if sess.is_conflating() {
                sess.mark_dirty(slot.hdr.inst, hit);
            } else {
                send_kv(sess, &slot.hdr, &kv, hit);
            }
        }
    }

    #[inline(always)]
    fn fan_out_book(&self, slot: &BusSlot, sessions: &mut Sessions) {
        let inst = slot.hdr.inst;
        let subscribers = self.subscribers(inst);
        if subscribers.is_empty() {
            return;
        }
        let Some(delta) = slot.as_book_delta() else {
            return;
        };
        for tok in subscribers {
            let Some((sess, sub)) = subscribed(sessions, *tok, inst) else {
                continue;
            };
            if sub.wants(stream_class::CLASS_BOOK) && sess.takes_book_part(inst, slot.hdr.seq) {
                send_book_delta(sess, &slot.hdr, &delta, sub.book_depth);
            }
            // Also notify KV-only subscribers when L1 BBO is in their key mask.
            let hit = sub.key_mask & BBO_MASK;
            if hit != 0 && sub.wants(stream_class::CLASS_KV) {
                sess.sync_keys(&self.lvc, inst, hit);
            }
        }
    }

    #[inline(always)]
    fn fan_out_trade(&self, slot: &BusSlot, sessions: &mut Sessions) {
        let inst = slot.hdr.inst;
        let subscribers = self.subscribers(inst);
        if subscribers.is_empty() {
            return;
        }
        let Some(trade) = slot.as_trade() else {
            return;
        };
        for tok in subscribers {
            let Some((sess, sub)) = subscribed(sessions, *tok, inst) else {
                continue;
            };
            // RELIABLE event class: Trades are NEVER conflated.
            if sub.wants(stream_class::CLASS_TRADE) {
                send_trade(sess, &slot.hdr, &trade);
            }
            // Sync LAST/QTY/TIME to KV subscribers if requested.
            let hit = sub.key_mask & LAST_MASK;
            if hit != 0 && sub.wants(stream_class::CLASS_KV) {
                sess.sync_keys(&self.lvc, inst, hit);
            }
        }
    }

    /// Names that an adapter no longer has arrive as empty texts.
    #[cold]
    fn fan_out_names(&self, slot: &BusSlot, sessions: &mut Sessions) {
        let Some(names) = slot.as_names() else {
            return;
        };
        for tok in self.subscribers(slot.hdr.inst) {
            let Some((sess, sub)) = subscribed(sessions, *tok, slot.hdr.inst) else {
                continue;
            };
            if sub.wants(stream_class::CLASS_NAMES) {
                encode_name_info(&mut sess.out_buf, slot.hdr.inst, &names);
            }
        }
    }

    /// A status also changes the value of `SRC_STATUS`.
    #[cold]
    fn fan_out_status(&self, slot: &BusSlot, sessions: &mut Sessions) {
        let Some(payload) = slot.as_status() else {
            return;
        };
        let (source, inst) = (slot.hdr.source, slot.hdr.inst);
        let status = SourceStatus::from_u8(payload.status);
        if inst != 0 {
            for tok in self.subscribers(inst) {
                let Some((sess, sub)) = subscribed(sessions, *tok, inst) else {
                    continue;
                };
                if sub.wants_status() {
                    sess.sync_keys(&self.lvc, inst, STATUS_MASK);
                }
                if sess.has_room() {
                    encode_status(&mut sess.out_buf, source, inst, status);
                }
            }
            return;
        }
        for sess in sessions.values_mut().filter(|s| s.authenticated) {
            if status == SourceStatus::Stale {
                self.sync_stale(sess);
            }
            if sess.has_room() && self.may_hear_of(sess, source) {
                encode_status(&mut sess.out_buf, source, 0, status);
            }
        }
    }

    /// Whether a session may learn of the status of a whole source. With a view it learns only
    /// of sources that feed something it subscribes to, so that hidden ones stay unknown.
    fn may_hear_of(&self, sess: &Session, source: u16) -> bool {
        // The record first: it has source ids that the registry knows as unknown only, and
        // reading it does not allocate.
        !sess.acl.has_view()
            || source == SourceId::System.as_u16()
            || sess
                .subs
                .keys()
                .any(|&inst| self.lvc.read(inst).is_some_and(|rec| rec.source == source))
            || sess.subs.keys().any(|&inst| {
                self.registry
                    .meta_for(inst)
                    .is_some_and(|meta| meta.source == source)
            })
    }

    /// Tell a session which of its instruments are stale now.
    fn sync_stale(&self, sess: &mut Session) {
        let wanted = sess.subs.iter().filter(|(_, sub)| sub.wants_status());
        let online = SourceStatus::Online;
        let stale: Vec<InstrumentId> = wanted
            .map(|(&inst, _)| inst)
            .filter(|&inst| {
                self.lvc
                    .read(inst)
                    .is_some_and(|rec| rec.source_status() != online)
            })
            .collect();
        for inst in stale {
            sess.sync_keys(&self.lvc, inst, STATUS_MASK);
        }
    }
}

impl SubEntry {
    pub(crate) fn wants_status(self) -> bool {
        self.key_mask & STATUS_MASK != 0 && self.wants(stream_class::CLASS_KV)
    }
}

/// The session behind `tok` and its subscription of `inst`.
#[inline(always)]
fn subscribed(
    sessions: &mut Sessions,
    tok: usize,
    inst: InstrumentId,
) -> Option<(&mut Session, SubEntry)> {
    let sess = sessions.get_mut(&tok)?;
    let sub = *sess.subs.get(&inst)?;
    Some((sess, sub))
}

/// The pairs `kv` carries. A count beyond the arrays means all of them.
#[inline(always)]
fn kv_pairs(kv: &KvUpdatePayload) -> impl Iterator<Item = (KeyId, i64)> + '_ {
    kv.key_ids
        .iter()
        .copied()
        .zip(kv.values.iter().copied())
        .take(usize::from(kv.count))
}

#[inline(always)]
fn send_kv(sess: &mut Session, hdr: &Hdr, kv: &KvUpdatePayload, hit: u128) {
    let mut hits = [(0, 0); MAX_KV_PAIRS_PER_SLOT];
    let mut count = 0_usize;
    for (key, value) in kv_pairs(kv) {
        if (hit & key_bit(key)) != 0 {
            if let Some(dst) = hits.get_mut(count) {
                *dst = (key, value);
                count = count.saturating_add(1);
            }
        }
    }
    let pairs = hits.get(..count).unwrap_or(&hits);
    encode_kv_batch(&mut sess.out_buf, hdr.inst, hdr.seq, hdr.flags, pairs);
}

/// Send the operations within `depth` levels; a `depth` of 0 means all of them.
#[inline(always)]
fn send_book_delta(sess: &mut Session, hdr: &Hdr, delta: &BookDeltaPayload, depth: u8) {
    // A count beyond the array means all of it.
    let ops = delta
        .ops
        .get(..usize::from(delta.count))
        .unwrap_or(&delta.ops);
    let mut clipped = [BookLevelOp::default(); MAX_BOOK_OPS_PER_SLOT];
    let ops = if depth == 0 {
        ops
    } else {
        let mut kept = 0_usize;
        let in_depth = ops.iter().filter(|op| is_within_depth(op, depth));
        for (dst, op) in clipped.iter_mut().zip(in_depth) {
            *dst = *op;
            kept = kept.saturating_add(1);
        }
        if kept == 0 {
            return;
        }
        clipped.get(..kept).unwrap_or(&clipped)
    };
    encode_book_delta_flagged(
        &mut sess.out_buf,
        hdr.inst,
        hdr.seq,
        hdr.flags,
        delta.rpt_seq,
        delta.decimals,
        ops,
    );
}

/// Clears and price-keyed operations concern every depth.
#[inline]
fn is_within_depth(op: &BookLevelOp, depth: u8) -> bool {
    op.action == book_action::CLEAR_BOOK
        || op.action == book_action::CLEAR_SIDE
        || op.level == 0xFF
        || op.level < depth
}

#[inline(always)]
fn send_trade(sess: &mut Session, hdr: &Hdr, trade: &TradePayload) {
    if sess.has_room_for_trade() {
        sess.report_lost_trade(hdr.inst);
        encode_trade(
            &mut sess.out_buf,
            hdr.inst,
            hdr.seq,
            hdr.ts_venue,
            trade.trade_id,
            trade.price,
            trade.qty,
            trade.aggressor_side,
            trade.decimals,
        );
    } else {
        sess.note_lost_trade(hdr.inst, hdr.source);
    }
}
