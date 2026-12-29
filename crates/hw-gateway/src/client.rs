//! Handling of the frames clients send.

use std::time::Instant;

use hw_lvc::{InstrumentMeta, InstrumentRegistry};
use hw_proto::{
    decode_client_msg, encode_heartbeat, encode_login_ack_with_hub, encode_name_info,
    encode_path_info, encode_sub_ack, ClientMsg, HubInfo, ProtoError,
};
use hw_types::{is_private_path, stream_class, InstrumentId};
use log::{debug, info, warn};

use crate::rbac::Credential;
use crate::server::GatewayServer;
use crate::session::{Login, Pattern, Session, Sessions, SubEntry};
use crate::{parse_ob_prefix, table_index};

/// What a `Subscribe` asks for on each instrument its pattern matches.
#[derive(Clone, Copy)]
struct Request {
    id: u32,
    key_mask: u128,
    class_mask: u8,
    /// `0` if the client named no depth.
    book_depth: u8,
}

impl Request {
    /// What it asks for on one instrument.
    fn entry(self) -> SubEntry {
        let wants_kv = (self.class_mask & stream_class::CLASS_KV) != 0;
        SubEntry {
            key_mask: if wants_kv { self.key_mask } else { 0 },
            class_mask: self.class_mask,
            book_depth: self.book_depth,
        }
    }
}

/// Whether `pattern` names the instrument of `meta`.
pub(crate) fn pattern_covers(
    registry: &InstrumentRegistry,
    meta: &InstrumentMeta,
    pattern: &Pattern,
) -> bool {
    match pattern.text.strip_suffix('*') {
        Some(prefix) => meta.path.starts_with(prefix),
        // The alias of an instrument is registered together with it.
        None => registry.resolve(&pattern.text) == Some(meta.id),
    }
}

impl GatewayServer {
    /// Handle the complete frames in the session's input buffer while its output has room.
    pub(crate) fn process_client_frames(&mut self, tok: usize, sess: &mut Session) {
        while sess.has_room() {
            match decode_client_msg(&sess.in_buf) {
                Ok((consumed, msg)) => {
                    sess.in_buf.drain(..consumed);
                    self.handle_client_msg(tok, sess, msg);
                }
                Err(ProtoError::Incomplete) => break,
                Err(_) => {
                    sess.in_buf.clear();
                    break;
                }
            }
        }
    }

    fn handle_client_msg(&mut self, tok: usize, sess: &mut Session, msg: ClientMsg) {
        match msg {
            ClientMsg::Login { token, client_name } => self.login(tok, sess, &token, &client_name),
            ClientMsg::Subscribe {
                req_id,
                throttle_ms,
                key_mask,
                class_mask,
                pattern,
            } => {
                if !sess.authenticated {
                    self.refuse_subscribe(sess, req_id);
                    return;
                }
                sess.throttle_ms = throttle_ms;
                let request = Request {
                    id: req_id,
                    key_mask,
                    class_mask,
                    book_depth: 0,
                };
                self.subscribe(tok, sess, &pattern, request);
            }
            ClientMsg::Unsubscribe { req_id } => {
                for inst in sess.end_request(req_id) {
                    self.unindex(tok, inst);
                }
            }
            ClientMsg::Heartbeat { ts_ns } => encode_heartbeat(&mut sess.out_buf, ts_ns),
        }
    }

    /// Answer as for a pattern that matches nothing: clients may send `Subscribe` right behind
    /// `Login`, without waiting to learn that it was rejected.
    fn refuse_subscribe(&self, sess: &mut Session, req_id: u32) {
        debug!("session={} subscribe refused: not logged in", sess.id);
        encode_sub_ack(&mut sess.out_buf, req_id, 0, self.snapshot_seq());
    }

    /// The last ring record that is part of the snapshots sent now.
    pub(crate) fn snapshot_seq(&self) -> u64 {
        self.reader.next_seq().saturating_sub(1)
    }

    fn login(&mut self, tok: usize, sess: &mut Session, token: &str, client_name: &str) {
        let credential = Credential::of(token);
        let acl = self.cfg.rbac.login(&credential, client_name);
        let accepted = acl.is_some();
        if let Some(acl) = acl {
            info!(
                "session={} login ok principal={} client={client_name}",
                sess.id, acl.principal
            );
            sess.acl = acl;
        } else {
            warn!("session={} login rejected client={client_name}", sess.id);
        }
        if sess.authenticated && !accepted {
            sess.logged_out_since = Instant::now();
        }
        sess.authenticated = accepted;
        sess.login = accepted.then(|| Login {
            token: credential,
            client_name: client_name.to_owned(),
        });
        if !accepted {
            sess.patterns.clear();
        }
        self.drop_unauthorized_subs(tok, sess);
        let hub = HubInfo {
            run_id: self.run_id,
            known_token: self.cfg.rbac.knows_token(token),
        };
        encode_login_ack_with_hub(
            &mut sess.out_buf,
            sess.id,
            self.cfg.heartbeat_ms,
            accepted,
            hub,
        );
    }

    /// End the subscriptions that the last login does not cover: all of them if it was rejected.
    fn drop_unauthorized_subs(&mut self, tok: usize, sess: &mut Session) {
        let mut dropped = Vec::new();
        for &inst in sess.subs.keys() {
            let allowed = sess.authenticated
                && self
                    .registry
                    .meta_for(inst)
                    .is_some_and(|m| sess.acl.allows_path(&m.path));
            if !allowed {
                dropped.push(inst);
            }
        }
        for inst in dropped {
            sess.remove_sub(inst);
            self.unindex(tok, inst);
        }
    }

    fn subscribe(&mut self, tok: usize, sess: &mut Session, pattern: &str, mut request: Request) {
        // Virtual `OB.` / `OB10.` / `OB20.` / `OB50.` prefix routes directly
        // to `CLASS_BOOK` on the underlying canonical instrument path.
        let mut path_pattern = pattern;
        if let Some((depth, inner)) = parse_ob_prefix(pattern) {
            path_pattern = inner;
            request.class_mask = stream_class::CLASS_BOOK;
            // Always fits: a prefix names at most 50 levels.
            request.book_depth = u8::try_from(depth.unwrap_or(0)).unwrap_or(u8::MAX);
        }
        // Read first: an instrument that is registered meanwhile may be sent twice, but not never.
        let known = self.registry.len();
        let ids = self.authorized_instruments(sess, path_pattern);
        if is_private_path(path_pattern) || path_pattern == "*" {
            info!(
                "audit principal={} subscribe={} authorized={}",
                sess.acl.principal,
                pattern,
                ids.len()
            );
        }
        let snap_seq = self.snapshot_seq();
        // Always fits: instrument ids are `u32`.
        let resolved = u32::try_from(ids.len()).unwrap_or(u32::MAX);
        encode_sub_ack(&mut sess.out_buf, request.id, resolved, snap_seq);
        for inst in ids {
            self.subscribe_instrument(tok, sess, inst, request);
        }
        sess.remember_pattern(Pattern {
            req_id: request.id,
            text: path_pattern.trim().to_ascii_uppercase(),
            wanted: request.entry(),
            known,
        });
    }

    /// Add the instruments that were registered since the last call to the subscriptions whose
    /// pattern matches them.
    #[cold]
    pub(crate) fn add_new_instruments(&mut self, sessions: &mut Sessions) {
        let registered = self.registry.len();
        while self.known < registered {
            self.known = self.known.saturating_add(1);
            // Ids start at 1, so the id is the number of instruments up to it.
            let Some(meta) = InstrumentId::try_from(self.known)
                .ok()
                .and_then(|inst| self.registry.meta_for(inst))
            else {
                continue;
            };
            let matches = |pattern: &Pattern| pattern_covers(&self.registry, &meta, pattern);
            let mut added = Vec::new();
            for (&tok, sess) in sessions.iter_mut() {
                if sess.authenticated && sess.acl.allows_path(&meta.path) {
                    let wanted = sess.add_new(meta.id, self.known, matches);
                    if let Some(wanted) = wanted {
                        added.push(tok);
                        self.send_start(sess, meta.id, wanted);
                    }
                }
            }
            if let Some(list) = self.sub_index.get_mut(table_index(meta.id)) {
                added.retain(|tok| !list.contains(tok));
                list.extend(added);
            }
        }
    }

    /// The instruments `pattern` matches that the session may read.
    ///
    /// RBAC filter at SUBSCRIBE: market data is always open; `PRIV.*` paths require matching
    /// `sess.acl` (zero existence leakage & zero per-tick RBAC overhead during live fan-out).
    fn authorized_instruments(&self, sess: &Session, pattern: &str) -> Vec<InstrumentId> {
        let mut ids = self.registry.match_pattern(pattern);
        ids.retain(|&inst| {
            self.registry
                .meta_for(inst)
                .is_some_and(|m| sess.acl.allows_path(&m.path))
        });
        ids
    }

    /// Add `request` to the session's subscription of `inst` and send its path and snapshots.
    fn subscribe_instrument(
        &mut self,
        tok: usize,
        sess: &mut Session,
        inst: InstrumentId,
        request: Request,
    ) {
        let mut wanted = request.entry();
        wanted.book_depth = sess.add_sub(inst, request.id, wanted).book_depth;

        self.index(tok, inst);
        self.send_start(sess, inst, wanted);
    }

    /// Send the path of `inst`, its names and its stored state, as far as `wanted`.
    pub(crate) fn send_start(&self, sess: &mut Session, inst: InstrumentId, wanted: SubEntry) {
        if let Some(meta) = self.registry.meta_for(inst) {
            encode_path_info(&mut sess.out_buf, inst, &meta.path);
        }
        if wanted.wants(stream_class::CLASS_NAMES) {
            self.send_names(sess, inst);
        }
        if wanted.wants(stream_class::CLASS_KV) {
            sess.send_snapshot_from_lvc(&self.lvc, inst, wanted.key_mask);
        }
        if wanted.wants(stream_class::CLASS_BOOK) {
            sess.send_book_snapshot_from_lvc(&self.lvc, inst, wanted.book_depth);
        }
    }
    /// Send what the exchange calls `inst`, if that is known.
    pub(crate) fn send_names(&self, sess: &mut Session, inst: InstrumentId) {
        if let Some(names) = self.registry.names_for(inst) {
            encode_name_info(&mut sess.out_buf, inst, &names);
        }
    }
}
