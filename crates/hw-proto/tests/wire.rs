//! The wire format byte by byte, and what the decoders do with malformed input.

use hw_proto::*;
use hw_types::{BookLevelOp, Names, SourceStatus};

const OP: BookLevelOp = BookLevelOp {
    price: 1,
    qty: 2,
    num_orders: 3,
    side: 1,
    action: 2,
    level: 5,
    _pad: 0,
};

fn encoded(encode: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut buf = Vec::new();
    encode(&mut buf);
    buf
}

fn client_frames() -> Vec<Vec<u8>> {
    vec![
        encoded(|b| encode_login(b, "tok", "app")),
        encoded(|b| encode_subscribe_classes(b, 7, 250, 3, 7, "MOEX.*")),
        frame(0x11, &7_u32.to_le_bytes()),
        encoded(|b| encode_heartbeat(b, 9)),
    ]
}

fn names() -> Names {
    Names {
        code: "A.1".into(),
        name: "\u{416}".into(),
        currency: String::new(),
        unit: "lot".into(),
    }
}

fn server_frames() -> Vec<Vec<u8>> {
    vec![
        encoded(|b| encode_login_ack(b, 1, 2, true)),
        encoded(|b| encode_sub_ack(b, 1, 2, 3)),
        encoded(|b| encode_kv_batch(b, 1, 2, 0, &[(3, 4), (5, 6)])),
        encoded(|b| encode_path_info(b, 1, "A.B.C")),
        encoded(|b| encode_book_snap(b, 1, 2, 3, &[(4, 5, 6)], &[(7, 8, 9), (1, 2, 3)])),
        encoded(|b| encode_book_delta(b, 1, 2, 3, 4, &[OP, OP])),
        encoded(|b| encode_trade(b, 1, 2, 3, 4, 5, 6, 1, 2)),
        encoded(|b| encode_name_info(b, 1, &names())),
        encoded(|b| encode_status(b, 1, 2, SourceStatus::Gap)),
        encoded(|b| encode_heartbeat(b, 9)),
    ]
}

/// A frame with a correct length field around any payload.
fn frame(msg_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut buf = u32::try_from(payload.len() + FRAME_HEADER_LEN)
        .unwrap()
        .to_le_bytes()
        .to_vec();
    buf.extend([msg_type, 0]);
    buf.extend(payload);
    buf
}

/// Every defect a valid frame can get by being cut or extended.
fn check_cuts<M: PartialEq + std::fmt::Debug>(
    whole: &[u8],
    decode: impl Fn(&[u8]) -> Result<(usize, M), ProtoError>,
) {
    let (used, msg) = decode(whole).unwrap();
    assert_eq!(used, whole.len());
    for end in 0..whole.len() {
        assert_eq!(decode(&whole[..end]), Err(ProtoError::Incomplete), "{end}");
    }
    let (msg_type, payload) = (whole[4], &whole[FRAME_HEADER_LEN..]);
    for end in 0..payload.len() {
        let short = frame(msg_type, &payload[..end]);
        assert_eq!(decode(&short), Err(ProtoError::MalformedPayload), "{end}");
    }
    // Later protocol versions may append fields, and the next frame may follow.
    let mut longer = frame(msg_type, &[payload, &[0xFF; 3]].concat());
    longer[5] = whole[5];
    assert_eq!(decode(&longer), Ok((longer.len(), msg)));
    let two = [whole, whole].concat();
    assert_eq!(decode(&two).unwrap().0, whole.len());
}

#[test]
fn cut_and_extended_frames() {
    for whole in client_frames() {
        check_cuts(&whole, decode_client_msg);
    }
    for whole in server_frames() {
        check_cuts(&whole, decode_server_msg);
    }
}

#[test]
fn frame_bytes_are_pinned() {
    assert_eq!(
        encoded(|b| encode_login(b, "tk", "a")),
        [13, 0, 0, 0, 0x01, 0, 2, 0, b't', b'k', 1, 0, b'a']
    );
    assert_eq!(
        encoded(|b| encode_kv_batch(b, 1, 2, 9, &[(0x0403, -1)])),
        [
            &[29, 0, 0, 0, 0x20, 9, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 3, 4][..],
            &[0xFF; 8]
        ]
        .concat()
    );
    assert_eq!(
        encoded(|b| encode_status(b, 0x0102, 3, SourceStatus::Gap)),
        [13, 0, 0, 0, 0x30, 0, 2, 1, 3, 0, 0, 0, 4]
    );
    assert_eq!(
        encoded(|b| encode_name_info(b, 1, &names())),
        [
            26, 0, 0, 0, 0x25, 0, 1, 0, 0, 0, 3, 0, b'A', b'.', b'1', 2, 0, 0xD0, 0x96, 0, 0, 3, 0,
            b'l', b'o', b't'
        ]
    );
    let headers: Vec<(u8, usize)> = client_frames()
        .iter()
        .chain(&server_frames())
        .map(|f| (f[4], f.len()))
        .collect();
    assert_eq!(
        headers,
        [
            (0x01, 16),
            (0x10, 38),
            (0x11, 10),
            (0x40, 14),
            (0x02, 15),
            (0x12, 22),
            (0x20, 39),
            (0x21, 17),
            (0x22, 81),
            (0x23, 70),
            (0x24, 52),
            (0x25, 26),
            (0x30, 13),
            (0x40, 14)
        ]
    );
}

#[test]
fn additions_reach_new_clients_and_do_not_disturb_old_ones() {
    let hub = HubInfo {
        run_id: 0x0102,
        known_token: true,
    };
    let old = encoded(|b| encode_login_ack(b, 1, 2, true));
    let new = encoded(|b| encode_login_ack_with_hub(b, 1, 2, true, hub));
    assert_eq!(new[FRAME_HEADER_LEN + 9..], [2, 1, 0, 0, 0, 0, 0, 0, 1]);
    let message = |frame: &[u8]| decode_server_msg(frame).unwrap().1;
    assert_eq!(message(&old), message(&new));
    let info = |frame: &[u8]| decode_hub_info(peek_frame(frame).unwrap().3);
    assert_eq!((info(&old), info(&new)), (None, Some(hub)));
    for cut in 1..=9 {
        assert_eq!(
            decode_hub_info(&new[FRAME_HEADER_LEN..new.len() - cut]),
            None
        );
    }

    let plain = encoded(|b| encode_book_delta(b, 1, 2, 3, 4, &[OP]));
    let last = encoded(|b| encode_book_delta_flagged(b, 1, 2, 2, 3, 4, &[OP]));
    let flags = |frame: &[u8]| peek_frame(frame).unwrap().2;
    assert_eq!((flags(&plain), flags(&last)), (0, 2));
    assert_eq!(message(&plain), message(&last));
}

/// Regression test for the CR-003 waiver: every positional argument lands in its field.
#[test]
fn encode_trade_keeps_its_argument_order() {
    let buf = encoded(|b| encode_trade(b, 1, 2, 3, 4, 5, 6, 7, 8));
    assert_eq!(
        decode_server_msg(&buf).unwrap().1,
        ServerMsg::Trade {
            inst: 1,
            seq: 2,
            ts_venue: 3,
            trade_id: 4,
            price: 5,
            qty: 6,
            aggressor_side: 7,
            decimals: 8,
        }
    );
}

#[test]
fn bad_headers() {
    for len in [0, 5, MAX_FRAME_LEN + 1, 0xFFFF_FFFF] {
        let mut buf = encoded(|b| encode_heartbeat(b, 9));
        buf[..4].copy_from_slice(&u32::try_from(len).unwrap().to_le_bytes());
        assert_eq!(peek_frame(&buf), Err(ProtoError::InvalidLength(len)));
    }
    for msg_type in 0..=u8::MAX {
        let known = MsgType::from_u8(msg_type).is_some();
        let got = peek_frame(&frame(msg_type, &[])).map(|(_, t, _, _)| t);
        assert_eq!(got.is_ok(), known);
        assert!(known || got == Err(ProtoError::UnknownMsgType(msg_type)));
    }
}

#[test]
fn length_fields_beyond_the_payload_and_bad_utf8() {
    for payload in [
        &[0xFF, 0xFF, b'a', b'a'][..],       // token longer than the payload
        &[1, 0, b'a', 0xFF, 0xFF, b'a'][..], // client name longer than the payload
        &[1, 0, 0x80, 0, 0][..],             // token is not UTF-8
        &[0, 0, 1, 0, 0xC3][..],             // client name ends inside a character
    ] {
        assert_eq!(
            decode_client_msg(&frame(0x01, payload)),
            Err(ProtoError::MalformedPayload)
        );
    }
    // Lists that claim 255 entries.
    for (msg_type, count_at, len) in [
        (0x20, 12, 13),
        (0x22, 13, 15),
        (0x22, 14, 15),
        (0x23, 17, 18),
    ] {
        let mut payload = vec![0; len];
        payload[count_at] = 255;
        assert_eq!(
            decode_server_msg(&frame(msg_type, &payload)),
            Err(ProtoError::MalformedPayload)
        );
    }
}

#[test]
fn messages_of_the_other_side_are_rejected() {
    for f in client_frames().iter().filter(|f| f[4] != 0x40) {
        assert_eq!(decode_server_msg(f), Err(ProtoError::MalformedPayload));
    }
    for f in server_frames().iter().filter(|f| f[4] != 0x40) {
        assert_eq!(decode_client_msg(f), Err(ProtoError::MalformedPayload));
    }
}

#[test]
fn corrupted_frames_never_panic() {
    let mut x = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = move |below: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        usize::try_from(x % u64::try_from(below).unwrap()).unwrap()
    };
    let frames = [client_frames(), server_frames()].concat();
    for _ in 0..50_000 {
        let mut buf = frames[random(frames.len())].clone();
        for _ in 0..=random(4) {
            let at = random(buf.len());
            buf[at] = u8::try_from(random(256)).unwrap();
        }
        buf.truncate(random(buf.len() + 1));
        for used in [
            decode_client_msg(&buf).map(|(used, _)| used),
            decode_server_msg(&buf).map(|(used, _)| used),
        ]
        .into_iter()
        .flatten()
        {
            assert!((FRAME_HEADER_LEN..=buf.len()).contains(&used));
        }
    }
}

#[test]
fn oversized_input_still_gives_a_valid_frame() {
    // The last whole character ends at byte 65,534.
    let text = "\u{e9}".repeat(40_000);
    let buf = encoded(|b| encode_login(b, &text, "app"));
    let (used, msg) = decode_client_msg(&buf).unwrap();
    assert_eq!(used, buf.len());
    assert_eq!(
        msg,
        ClientMsg::Login {
            token: "\u{e9}".repeat(32_767),
            client_name: "app".into(),
        }
    );

    let levels = [(1, 2, 3); 300];
    let buf = encoded(|b| encode_book_snap(b, 1, 2, 3, &levels, &levels));
    let (used, msg) = decode_server_msg(&buf).unwrap();
    assert_eq!(used, buf.len());
    assert!(matches!(msg, ServerMsg::BookSnap { bids, asks, .. }
        if bids == levels[..255] && asks == levels[..255]));
}
