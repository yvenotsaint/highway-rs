//! The client against scripted servers, good and bad.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use hw_client::{ClientError, HighwayClient};
use hw_proto::{
    decode_client_msg, encode_book_delta, encode_book_snap, encode_heartbeat, encode_kv_batch,
    encode_login_ack, encode_path_info, encode_status, encode_sub_ack, ClientMsg, ProtoError,
    ServerMsg, MAX_FRAME_LEN,
};
use hw_types::keys::{KEY_BID, KEY_LAST};
use hw_types::{book_action, flags, BookLevelOp, SourceStatus};

const PATH: &str = "MOEX.TQBR.SBER";

/// The server's end of a connection.
struct Peer {
    stream: TcpStream,
    input: Vec<u8>,
}

impl Peer {
    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("client reads");
    }

    fn receive(&mut self) -> ClientMsg {
        loop {
            match decode_client_msg(&self.input) {
                Ok((consumed, msg)) => {
                    self.input.drain(..consumed);
                    return msg;
                }
                Err(ProtoError::Incomplete) => {}
                Err(e) => panic!("{e}"),
            }
            let mut chunk = [0; 1024];
            let count = self.stream.read(&mut chunk).expect("request");
            assert!(count > 0, "client left");
            self.input.extend_from_slice(&chunk[..count]);
        }
    }

    fn accept_login(&mut self) {
        assert!(matches!(self.receive(), ClientMsg::Login { .. }));
        self.send(&frames(|out| encode_login_ack(out, 7, 250, true)));
    }

    fn receive_subscribe(&mut self) -> u32 {
        match self.receive() {
            ClientMsg::Subscribe { req_id, .. } => req_id,
            other => panic!("{other:?}"),
        }
    }

    /// Keep the connection open until the client closes it.
    fn wait_for_close(&mut self) {
        while matches!(self.stream.read(&mut [0; 256]), Ok(count) if count > 0) {}
    }
}

fn frames(encode: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut out = Vec::new();
    encode(&mut out);
    out
}

/// Run one script per expected connection.
fn serve<const N: usize>(scripts: [fn(&mut Peer); N]) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    thread::spawn(move || {
        for script in scripts {
            let (stream, _) = listener.accept().expect("client");
            let input = Vec::new();
            script(&mut Peer { stream, input });
        }
    });
    addr
}

fn connect(addr: SocketAddr) -> Result<HighwayClient, ClientError> {
    HighwayClient::connect(&addr.to_string(), "token", "test")
}

fn timed_out<T>(result: &Result<T, ClientError>) -> bool {
    matches!(result, Err(ClientError::Io(e))
        if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut))
}

/// A connection closed with unread input may be reported as reset.
fn is_closed<T>(result: &Result<T, ClientError>) -> bool {
    match result {
        Err(ClientError::Disconnected) => true,
        Err(ClientError::Io(e)) => !timed_out(result) && e.kind() != ErrorKind::Interrupted,
        _ => false,
    }
}

#[test]
fn login_keeps_the_session_and_earlier_messages() {
    let addr = serve([|peer| {
        // A gateway may report a source before it has read the login.
        peer.send(&frames(|out| encode_status(out, 8, 0, SourceStatus::Stale)));
        peer.accept_login();
        peer.wait_for_close();
    }]);
    let mut client = connect(addr).expect("accepted");
    assert_eq!((client.session_id, client.heartbeat_ms), (7, 250));
    let first = client.next_event().expect("kept");
    assert!(matches!(first, ServerMsg::Status { source: 8, .. }));
}

#[test]
fn a_rejected_login_is_an_error() {
    let addr = serve([|peer| {
        peer.receive();
        peer.send(&frames(|out| encode_login_ack(out, 0, 250, false)));
        // The client must not ask for anything after this.
        assert_eq!(peer.stream.read(&mut [0; 16]).expect("closed"), 0);
    }]);
    assert!(matches!(connect(addr), Err(ClientError::LoginRejected)));
}

#[test]
fn a_login_without_an_answer_fails() {
    let closed = serve([|peer| {
        peer.receive();
    }]);
    assert!(is_closed(&connect(closed)));

    let started = Instant::now();
    let silent = serve([Peer::wait_for_close]);
    assert!(timed_out(&connect(silent)));
    assert!(started.elapsed() < Duration::from_secs(9));

    let nobody = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("address")
    };
    assert!(is_closed(&connect(nobody)));
}

#[test]
fn malformed_input_is_an_error_every_time() {
    fn after_login(bytes: Vec<u8>) -> (ClientError, ClientError) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("address");
        thread::spawn(move || {
            let (stream, _) = listener.accept().expect("client");
            let input = Vec::new();
            let mut peer = Peer { stream, input };
            peer.accept_login();
            peer.send(&bytes);
            peer.wait_for_close();
        });
        let mut client = connect(addr).expect("accepted");
        let mut next = || client.next_event().expect_err("malformed");
        (next(), next())
    }
    let above_limit = u32::try_from(MAX_FRAME_LEN + 1).expect("small");
    let mut long_list = frames(|out| encode_kv_batch(out, 1, 1, 0, &[(KEY_BID, 1)]));
    // The number of pairs follows the header, the instrument and the sequence number.
    long_list[6 + 12] = 200;
    let mut not_utf8 = frames(|out| encode_path_info(out, 1, PATH));
    *not_utf8.last_mut().expect("path") = 0xff;
    let cases = [
        (vec![0; 6], ProtoError::InvalidLength(0)),
        (vec![0xff; 6], ProtoError::InvalidLength(0xffff_ffff)),
        (
            [&above_limit.to_le_bytes()[..], &[0x20, 0]].concat(),
            ProtoError::InvalidLength(MAX_FRAME_LEN + 1),
        ),
        (vec![6, 0, 0, 0, 0xee, 0], ProtoError::UnknownMsgType(0xee)),
        (long_list, ProtoError::MalformedPayload),
        (not_utf8, ProtoError::MalformedPayload),
    ];
    for (bytes, expected) in cases {
        let (first, second) = after_login(bytes);
        for error in [first, second] {
            assert!(
                matches!(&error, ClientError::Proto(e) if e.to_string() == expected.to_string()),
                "{error} instead of {expected}"
            );
        }
    }
}

#[test]
fn a_message_may_arrive_in_pieces_and_after_a_pause() {
    let addr = serve([|peer| {
        peer.accept_login();
        let all = frames(|out| {
            encode_path_info(out, 1, PATH);
            encode_kv_batch(out, 1, 5, 0, &[(KEY_BID, 9)]);
        });
        let (start, rest) = all.split_at(all.len() - 4);
        for byte in start {
            peer.send(&[*byte]);
        }
        // Stop inside the second message until the client says that it has timed out.
        peer.receive();
        peer.send(rest);
        peer.wait_for_close();
    }]);
    let mut client = connect(addr).expect("accepted");
    client
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("timeout");
    // CANCEL-SAFE: this test checks that no input is lost.
    let path = client.next_event().expect("path");
    assert!(matches!(path, ServerMsg::PathInfo { inst: 1, .. }));
    assert!(timed_out(&client.next_event()));
    assert!(timed_out(&client.next_event()));
    client.send_heartbeat(1).expect("sent");
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("timeout");
    // CANCEL-SAFE: a timeout fails the test.
    let kv = client.next_event().expect("rest");
    assert!(matches!(kv, ServerMsg::KvBatch { seq: 5, .. }));
}

#[test]
fn a_large_message_is_read_whole() {
    let addr = serve([|peer| {
        peer.accept_login();
        let path = "x".repeat(60_000);
        peer.send(&frames(|out| encode_path_info(out, 1, &path)));
        peer.wait_for_close();
    }]);
    let mut client = connect(addr).expect("accepted");
    client.next_event().expect("path");
    assert_eq!(client.path_for(1).map(str::len), Some(60_000));
}

#[test]
fn a_server_that_leaves_mid_message_can_be_reconnected() {
    let addr = serve([
        |peer| {
            peer.accept_login();
            let mut out = Vec::new();
            encode_path_info(&mut out, 1, PATH);
            encode_book_snap(&mut out, 1, 3, 2, &[(100, 5, 1)], &[(101, 6, 1)]);
            encode_kv_batch(&mut out, 1, 4, 0, &[(KEY_BID, 100)]);
            peer.send(&out[..out.len() - 3]);
        },
        |peer| {
            peer.accept_login();
            // Other ids than before the reconnect.
            peer.send(&frames(|out| {
                encode_path_info(out, 1, "OKX.PERP.BTC");
                encode_path_info(out, 2, PATH);
                let op = BookLevelOp {
                    price: 200,
                    qty: 1,
                    num_orders: 1,
                    side: 0,
                    action: book_action::NEW,
                    level: 0,
                    _pad: 0,
                };
                encode_book_delta(out, 2, 1, 1, 2, &[op]);
            }));
            peer.wait_for_close();
        },
    ]);
    let mut client = connect(addr).expect("accepted");
    client.next_event().expect("path");
    client.next_event().expect("book");
    for _ in 0..2 {
        assert!(is_closed(&client.next_event()));
    }
    // What was received stays readable.
    assert_eq!(
        client.get_book_field("OB.moex.tqbr.sber", "BID_PX_1"),
        Some(100)
    );
    assert!(client.book_by_path("a\u{20ac}.X").is_none());

    client = connect(addr).expect("accepted again");
    assert_eq!(client.get_book_field(PATH, "BID_PX_1"), None);
    for _ in 0..3 {
        client.next_event().expect("message");
    }
    assert_eq!(client.path_for(1), Some("OKX.PERP.BTC"));
    assert_eq!(client.get_book_field(PATH, "BID_PX_1"), Some(200));
    assert_eq!(client.get_book_field(PATH, "ASK_PX_1"), None);
}

#[test]
fn subscribe_waits_for_its_own_ack_and_keeps_the_rest() {
    let addr = serve([|peer| {
        peer.accept_login();
        for expected in 1..=2 {
            let req_id = peer.receive_subscribe();
            assert_eq!(req_id, expected);
            peer.send(&frames(|out| {
                encode_heartbeat(out, u64::from(req_id));
                encode_sub_ack(out, req_id + 100, 9, 9);
                encode_sub_ack(out, req_id, 3, 11);
            }));
        }
        peer.wait_for_close();
    }]);
    let mut client = connect(addr).expect("accepted");
    let ack = client.subscribe("*", 1, 0).expect("ack");
    assert_eq!(
        (ack.req_id, ack.resolved_count, ack.snapshot_seq),
        (1, 3, 11)
    );
    assert_eq!(
        client.subscribe_classes("*", 1, 1, 0).expect("ack").req_id,
        2
    );
    for (heartbeat, other_ack) in [(1, 101), (2, 102)] {
        let event = client.next_event().expect("kept");
        assert!(matches!(event, ServerMsg::Heartbeat { ts_ns } if ts_ns == heartbeat));
        let event = client.next_event().expect("kept");
        assert!(matches!(event, ServerMsg::SubAck { req_id, .. } if req_id == other_ack));
    }
}

#[test]
fn subscribe_gives_up_on_a_server_that_never_answers() {
    let addr = serve([|peer| {
        peer.accept_login();
        // Enough messages that no read ever times out.
        let heartbeat = frames(|out| encode_heartbeat(out, 1));
        while peer.stream.write_all(&heartbeat).is_ok() {
            thread::sleep(Duration::from_millis(20));
        }
    }]);
    let mut client = connect(addr).expect("accepted");
    let started = Instant::now();
    let result = client.subscribe("*", 1, 0);
    assert!(matches!(result, Err(ClientError::Timeout)));
    assert!(started.elapsed() < Duration::from_secs(8));
}

#[test]
fn a_snapshot_survives_the_server_closing_after_it() {
    let addr = serve([|peer| {
        peer.accept_login();
        let req_id = peer.receive_subscribe();
        peer.send(&frames(|out| {
            encode_sub_ack(out, req_id, 2, 1);
            encode_path_info(out, 1, PATH);
            // An update is not part of the snapshot.
            encode_kv_batch(out, 1, 1, 0, &[(KEY_LAST, 1)]);
            encode_kv_batch(out, 1, 1, flags::SNAPSHOT, &[(KEY_BID, 5), (KEY_LAST, 6)]);
            encode_kv_batch(out, 2, 1, flags::SNAPSHOT, &[(KEY_BID, 7)]);
        }));
    }]);
    let mut client = connect(addr).expect("accepted");
    let mut rows = client
        .fetch_snapshot("*", 1, Duration::from_secs(5))
        .expect("snapshot");
    rows.sort_by_key(|row| row.inst);
    let seen: Vec<_> = rows
        .iter()
        .map(|row| (row.path.as_str(), row.get(KEY_BID), row.get(KEY_LAST)))
        .collect();
    assert_eq!(seen, [(PATH, Some(5), Some(6)), ("INST.2", Some(7), None)]);
}

#[test]
fn fetching_a_snapshot_keeps_the_callers_time_limit() {
    let addr = serve([|peer| {
        peer.accept_login();
        let req_id = peer.receive_subscribe();
        // The second instrument has no values, so nothing is sent for it.
        peer.send(&frames(|out| {
            encode_sub_ack(out, req_id, 2, 1);
            encode_kv_batch(out, 1, 1, flags::SNAPSHOT, &[(KEY_BID, 5)]);
        }));
        peer.receive();
        thread::sleep(Duration::from_millis(600));
        peer.send(&frames(|out| encode_heartbeat(out, 1)));
        peer.wait_for_close();
    }]);
    let mut client = connect(addr).expect("accepted");
    let rows = client
        .fetch_snapshot("*", 1, Duration::MAX)
        .expect("snapshot");
    assert_eq!(rows.len(), 1);
    client.send_heartbeat(1).expect("sent");
    // Longer than the pause that ends a snapshot, shorter than the usual timeout.
    assert!(matches!(
        client.next_event(),
        Ok(ServerMsg::Heartbeat { .. })
    ));
}
