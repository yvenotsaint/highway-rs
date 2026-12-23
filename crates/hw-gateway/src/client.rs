//! Handling of the frames clients send.

use hw_proto::{
    decode_client_msg, encode_heartbeat, encode_login_ack, encode_path_info, encode_sub_ack,
    ClientMsg, ProtoError,
};
use hw_types::{is_private_path, stream_class, InstrumentId};
use log::{info, warn};

use crate::server::GatewayServer;
use crate::session::Session;
use crate::{parse_ob_prefix, table_index};

/// What a `Subscribe` asks for on each instrument its pattern matches.
#[derive(Clone, Copy)]
struct Request {
    key_mask: u128,
    class_mask: u8,
    /// `0` if the client named no depth.
    book_depth: u8,
}

impl GatewayServer {
    /// Handle every complete frame in the session's input buffer.
    pub(crate) fn process_client_frames(&mut self, tok: usize, sess: &mut Session) {
        loop {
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
            ClientMsg::Login { token, client_name } => self.login(sess, &token, &client_name),
            ClientMsg::Subscribe {
                req_id,
                throttle_ms,
                key_mask,
                class_mask,
                pattern,
            } => {
                sess.throttle_ms = throttle_ms;
                let request = Request {
                    key_mask,
                    class_mask,
                    book_depth: 0,
                };
                self.subscribe(tok, sess, req_id, &pattern, request);
            }
            ClientMsg::Unsubscribe { .. } => {}
            ClientMsg::Heartbeat { ts_ns } => encode_heartbeat(&mut sess.out_buf, ts_ns),
        }
    }

    fn login(&self, sess: &mut Session, token: &str, client_name: &str) {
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
        encode_login_ack(&mut sess.out_buf, sess.id, self.cfg.heartbeat_ms, accepted);
    }

    fn subscribe(
        &mut self,
        tok: usize,
        sess: &mut Session,
        req_id: u32,
        pattern: &str,
        mut request: Request,
    ) {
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
        let snap_seq = self.reader.next_seq().saturating_sub(1);
        // Always fits: instrument ids are `u32`.
        let resolved = u32::try_from(ids.len()).unwrap_or(u32::MAX);
        encode_sub_ack(&mut sess.out_buf, req_id, resolved, snap_seq);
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
        let entry = sess.subs.entry(inst).or_default();
        if wants_kv {
            entry.key_mask |= request.key_mask;
        }
        entry.class_mask |= request.class_mask;
        entry.book_depth = entry.book_depth.max(request.book_depth);
        let depth_cap = entry.book_depth;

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
