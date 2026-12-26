//! Handling of the frames clients send.

use hw_proto::{
    decode_client_msg, encode_heartbeat, encode_login_ack, encode_path_info, encode_sub_ack,
    ClientMsg, ProtoError,
};
use hw_types::{is_private_path, stream_class, InstrumentId};
use log::{debug, info, warn};

use crate::server::GatewayServer;
use crate::session::{Session, SubEntry};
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
    fn snapshot_seq(&self) -> u64 {
        self.reader.next_seq().saturating_sub(1)
    }

    fn login(&mut self, tok: usize, sess: &mut Session, token: &str, client_name: &str) {
        let acl = self.cfg.rbac.authenticate(token, client_name);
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
        sess.authenticated = accepted;
        self.drop_unauthorized_subs(tok, sess);
        encode_login_ack(&mut sess.out_buf, sess.id, self.cfg.heartbeat_ms, accepted);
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
        let wants_kv = (request.class_mask & stream_class::CLASS_KV) != 0;
        let wanted = SubEntry {
            key_mask: if wants_kv { request.key_mask } else { 0 },
            class_mask: request.class_mask,
            book_depth: request.book_depth,
        };
        let depth_cap = sess.add_sub(inst, request.id, wanted).book_depth;

        if let Some(list) = self.sub_index.get_mut(table_index(inst)) {
            if !list.contains(&tok) {
                list.push(tok);
            }
        }
        if let Some(meta) = self.registry.meta_for(inst) {
            encode_path_info(&mut sess.out_buf, inst, &meta.path);
        }
        if wants_kv {
            sess.send_snapshot_from_lvc(&self.lvc, inst, request.key_mask);
        }
        if (request.class_mask & stream_class::CLASS_BOOK) != 0 {
            sess.send_book_snapshot_from_lvc(&self.lvc, inst, depth_cap);
        }
    }
}
