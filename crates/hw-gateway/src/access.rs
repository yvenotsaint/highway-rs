//! Applying new access rules to the sessions that are connected.

use std::rc::Rc;

use hw_access::Differences;
use hw_lvc::{InstrumentMeta, InstrumentRegistry};
use hw_proto::{encode_kv_batch, encode_status};
use hw_types::keys::KEY_SRC_STATUS;
use hw_types::{flags, InstrumentId, SourceStatus};
use log::info;

use crate::client::pattern_covers;
use crate::rbac::{RbacPolicy, SessionAcl};
use crate::server::{Closing, GatewayServer};
use crate::session::{Pattern, Session, Sessions, SubEntry};

/// What new rules did to one session.
enum Outcome {
    Unchanged,
    Changed { removed: usize, added: usize },
    Close(&'static str),
}

/// The instruments that changes of rights newly show, found once for each pair of rights.
#[derive(Default)]
struct Gains {
    pairs: Vec<Gain>,
    /// The instruments that a change can concern at all. A change of one group is the same for
    /// all its members, also if each has rules of their own.
    concerned: Vec<(Differences, Rc<[InstrumentMeta]>)>,
}

struct Gain {
    old: SessionAcl,
    new: SessionAcl,
    instruments: Rc<[InstrumentMeta]>,
}

impl Gains {
    /// Those of the first `known` instruments that `new` shows and `old` does not.
    fn between(
        &mut self,
        old: &SessionAcl,
        new: &SessionAcl,
        registry: &InstrumentRegistry,
        known: usize,
    ) -> Rc<[InstrumentMeta]> {
        let found = self
            .pairs
            .iter()
            .find(|gain| gain.old.same_rights(old) && gain.new.same_rights(new));
        if let Some(gain) = found {
            return Rc::clone(&gain.instruments);
        }
        let instruments: Rc<[InstrumentMeta]> = self
            .concerned_by(old.differences(new), registry, known)
            .iter()
            .filter(|meta| new.allows_path(&meta.path) && !old.allows_path(&meta.path))
            .cloned()
            .collect();
        self.pairs.push(Gain {
            old: old.clone(),
            new: new.clone(),
            instruments: Rc::clone(&instruments),
        });
        instruments
    }

    fn concerned_by(
        &mut self,
        differences: Differences,
        registry: &InstrumentRegistry,
        known: usize,
    ) -> Rc<[InstrumentMeta]> {
        let found = self.concerned.iter().find(|(d, _)| *d == differences);
        if let Some((_, instruments)) = found {
            return Rc::clone(instruments);
        }
        // Ids start at 1.
        let instruments: Rc<[InstrumentMeta]> = (1..=known)
            .filter_map(|number| InstrumentId::try_from(number).ok())
            .filter_map(|inst| registry.meta_for(inst))
            .filter(|meta| differences.may_concern(&meta.path))
            .collect();
        self.concerned.push((differences, Rc::clone(&instruments)));
        instruments
    }
}

impl GatewayServer {
    /// Apply the newest of the rules that wait, if any.
    pub(crate) fn apply_policy_update(&mut self, sessions: &mut Sessions, closing: &mut Closing) {
        let Some(updates) = &self.policy_updates else {
            return;
        };
        // An error is also a sender that is gone: there are no more changes then.
        let Ok(first) = updates.try_recv() else {
            return;
        };
        let newest = updates.try_iter().last().unwrap_or(first);
        self.apply_policy(newest, sessions, closing);
    }

    #[cold]
    fn apply_policy(&mut self, policy: RbacPolicy, sessions: &mut Sessions, closing: &mut Closing) {
        // Still under the old rules. Afterwards `known` covers all that is registered, so each
        // instrument is found either as gained below or as new later, never both.
        self.add_new_instruments(sessions);
        self.cfg.rbac = policy;
        let mut gains = Gains::default();
        let mut changed = 0_usize;
        for (&tok, sess) in sessions.iter_mut() {
            match self.reassess(tok, sess, &mut gains) {
                Outcome::Unchanged => continue,
                Outcome::Changed { removed, added } => info!(
                    "audit access changed session={} principal={} removed={removed} added={added}",
                    sess.id, sess.acl.principal
                ),
                Outcome::Close(reason) => {
                    for inst in sess.shut() {
                        self.unindex(tok, inst);
                    }
                    closing.push(tok);
                    info!(
                        "audit access changed session={} principal={} closed: {reason}",
                        sess.id, sess.acl.principal
                    );
                }
            }
            changed = changed.saturating_add(1);
        }
        info!("audit access rules changed sessions={changed}");
    }

    /// Log the session in again and bring its subscriptions in line.
    fn reassess(&mut self, tok: usize, sess: &mut Session, gains: &mut Gains) -> Outcome {
        let Some(login) = &sess.login else {
            return Outcome::Unchanged;
        };
        let Some(acl) = self.cfg.rbac.login(&login.token, &login.client_name) else {
            return Outcome::Close("login refused");
        };
        if acl == sess.acl {
            return Outcome::Unchanged;
        }
        let old = std::mem::replace(&mut sess.acl, acl);
        let removed = self.remove_hidden(tok, sess);
        if !removed.is_empty() {
            // Output that waits may hold what is hidden now.
            if sess.flush_pending().is_err() || sess.pending_bytes() > 0 {
                return Outcome::Close("older output waits");
            }
            self.send_stale(sess, &removed);
        }
        let gained = gains.between(&old, &sess.acl, &self.registry, self.known);
        Outcome::Changed {
            removed: removed.len(),
            added: self.add_gained(tok, sess, &gained),
        }
    }

    /// End the subscriptions that the rights of the session no longer cover.
    fn remove_hidden(&mut self, tok: usize, sess: &mut Session) -> Vec<(InstrumentId, SubEntry)> {
        let is_hidden = |inst: InstrumentId| {
            !self
                .registry
                .meta_for(inst)
                .is_some_and(|meta| sess.acl.allows_path(&meta.path))
        };
        let mut hidden: Vec<(InstrumentId, SubEntry)> = sess
            .subs
            .iter()
            .filter(|(&inst, _)| is_hidden(inst))
            .map(|(&inst, &sub)| (inst, sub))
            .collect();
        hidden.sort_unstable_by_key(|&(inst, _)| inst);
        for &(inst, _) in &hidden {
            sess.remove_sub(inst);
            self.unindex(tok, inst);
        }
        hidden
    }

    /// The last word about instruments that the client loses: without it, their last values
    /// would look live.
    fn send_stale(&self, sess: &mut Session, removed: &[(InstrumentId, SubEntry)]) {
        let stale = SourceStatus::Stale;
        let value = [(KEY_SRC_STATUS, i64::from(stale.as_u8()))];
        for &(inst, sub) in removed {
            let Some(meta) = self.registry.meta_for(inst) else {
                continue;
            };
            if sub.wants_status() {
                let seq = self.snapshot_seq();
                encode_kv_batch(&mut sess.out_buf, inst, seq, flags::STALE, &value);
            }
            encode_status(&mut sess.out_buf, meta.source, inst, stale);
        }
    }

    /// Add the instruments that the session's patterns name and it could not read before.
    /// Returns how many.
    fn add_gained(&mut self, tok: usize, sess: &mut Session, gained: &[InstrumentMeta]) -> usize {
        let mut added = 0_usize;
        for meta in gained {
            if sess.subs.contains_key(&meta.id) {
                continue;
            }
            let matches = |pattern: &Pattern| pattern_covers(&self.registry, meta, pattern);
            // `MAX` takes every pattern, also one that was resolved after the instrument was
            // registered: it was hidden then.
            let Some(wanted) = sess.add_new(meta.id, usize::MAX, matches) else {
                continue;
            };
            self.index(tok, meta.id);
            self.send_start(sess, meta.id, wanted);
            added = added.saturating_add(1);
        }
        added
    }
}
