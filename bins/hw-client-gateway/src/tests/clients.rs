//! Real websocket clients against the program and a real gateway of the hub.

use hw_proto::{
    decode_server_msg, encode_heartbeat, encode_login, encode_subscribe_classes, encode_unsubscribe,
};
use hw_types::keys::{KEY_BID, KEY_LAST, KEY_SRC_STATUS};
use hw_types::stream_class::{CLASS_ALL, CLASS_BOOK, CLASS_KV, CLASS_TRADE};
use tungstenite::client::IntoClientRequest;
use tungstenite::handshake::client::Response;
use tungstenite::http::HeaderValue;
use tungstenite::{Error, Message, WebSocket};

use super::*;

const ONE: &str = "TEST.BOARD.ONE";
const TWO: &str = "TEST.BOARD.TWO";
const PRIVATE: &str = "PRIV.DESK.ACC.CASH";

/// A test that waits this long has failed, even if other messages keep coming.
const PATIENCE: Duration = Duration::from_secs(20);

pub(super) struct Ws {
    socket: WebSocket<TcpStream>,
    /// Messages of the last websocket message that were not asked for yet.
    waiting: std::collections::VecDeque<ServerMsg>,
}

fn try_connect(
    program: &Program,
    headers: &[(&'static str, &str)],
) -> Result<(WebSocket<TcpStream>, Response), Box<Error>> {
    connect_to(program.clients, headers)
}

fn connect_to(
    address: SocketAddr,
    headers: &[(&'static str, &str)],
) -> Result<(WebSocket<TcpStream>, Response), Box<Error>> {
    let stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    // CANCEL-SAFE: a test that waits this long has failed.
    let mut request = format!("ws://{address}/v2/stream")
        .into_client_request()
        .unwrap();
    let mut add = |name, value: &str| {
        let value = HeaderValue::from_str(value).unwrap();
        request.headers_mut().insert(name, value);
    };
    add("Sec-WebSocket-Protocol", "highway.v1");
    for (name, value) in headers {
        add(name, value);
    }
    tungstenite::client(request, stream).map_err(|e| match e {
        tungstenite::HandshakeError::Failure(e) => Box::new(e),
        tungstenite::HandshakeError::Interrupted(_) => panic!("timeout"),
    })
}

impl Ws {
    pub(super) fn connect(program: &Program) -> Self {
        Self::at(program.clients)
    }

    pub(super) fn at(address: SocketAddr) -> Self {
        let (socket, _) = connect_to(address, &[]).unwrap();
        let waiting = std::collections::VecDeque::new();
        Self { socket, waiting }
    }

    fn logged_in(program: &Program) -> Self {
        let mut ws = Self::connect(program);
        ws.login("public");
        assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: true, .. }));
        ws
    }

    pub(super) fn send(&mut self, encode: impl FnOnce(&mut Vec<u8>)) {
        let mut bytes = Vec::new();
        encode(&mut bytes);
        self.socket.send(Message::Binary(bytes)).unwrap();
    }

    pub(super) fn send_message(&mut self, message: Message) {
        self.socket.send(message).unwrap();
    }

    pub(super) fn login(&mut self, token: &str) {
        self.send(|b| encode_login(b, token, "test"));
    }

    pub(super) fn subscribe(&mut self, id: u32, classes: u8, pattern: &str) -> u32 {
        self.send(|b| encode_subscribe_classes(b, id, 50, u128::MAX, classes, pattern));
        loop {
            if let ServerMsg::SubAck {
                req_id,
                resolved_count,
                ..
            } = self.next()
            {
                assert_eq!(req_id, id);
                return resolved_count;
            }
        }
    }

    pub(super) fn next(&mut self) -> ServerMsg {
        let deadline = Instant::now() + PATIENCE;
        while self.waiting.is_empty() {
            assert!(Instant::now() < deadline, "no message came");
            let Message::Binary(bytes) = self.socket.read().unwrap() else {
                continue;
            };
            let mut rest = bytes.as_slice();
            while !rest.is_empty() {
                let (used, msg) = decode_server_msg(rest).unwrap();
                rest = &rest[used..];
                self.waiting.push_back(msg);
            }
        }
        self.waiting.pop_front().unwrap()
    }

    /// Wait for a message for which `pick` returns something.
    pub(super) fn find<T>(&mut self, pick: impl Fn(&ServerMsg) -> Option<T>) -> T {
        let deadline = Instant::now() + PATIENCE;
        loop {
            assert!(Instant::now() < deadline, "it never came");
            if let Some(found) = pick(&self.next()) {
                return found;
            }
        }
    }

    pub(super) fn wait_for_value(&mut self, inst: InstrumentId, key: u16, value: i64) {
        self.find(|msg| match msg {
            ServerMsg::KvBatch { inst: i, pairs, .. } => {
                (*i == inst && pairs.contains(&(key, value))).then_some(())
            }
            _ => None,
        });
    }

    /// The code with which the gateway ends the connection.
    pub(super) fn close_code(&mut self) -> u16 {
        loop {
            match self.socket.read() {
                Ok(Message::Close(Some(frame))) => return frame.code.into(),
                Ok(_) => {}
                Err(e) => panic!("ended without a reason: {e}"),
            }
        }
    }
}

fn started(paths: &[&str]) -> (Hub, Program) {
    let hub = Hub::start("127.0.0.1:0", paths);
    let program = Program::start(hub.addr, "public");
    wait_for("ready", || program.shared.is_ready());
    (hub, program)
}

fn trade(hub: &Hub, id: u64) {
    hub.publish(BusSlot::trade(SourceId::System, 1, 5, 6, 100, 1, id, 1, 2));
}

#[test]
fn a_client_gets_values_books_and_trades() {
    let (hub, program) = started(&[ONE, TWO]);
    hub.value(ONE, KEY_BID, 41);
    wait_for("value", || program.value(1, KEY_BID) == Some(41));
    let mut ws = Ws::logged_in(&program);
    assert_eq!(ws.subscribe(1, CLASS_ALL, "test.board.one"), 1);
    assert!(matches!(ws.next(), ServerMsg::PathInfo { inst: 1, path } if path == ONE));
    ws.wait_for_value(1, KEY_BID, 41);
    hub.value(TWO, KEY_BID, 1);
    hub.value(ONE, KEY_BID, 42);
    ws.wait_for_value(1, KEY_BID, 42);

    for id in 0..3 {
        trade(&hub, id);
    }
    let trade_id = |msg: &ServerMsg| match msg {
        ServerMsg::Trade { trade_id, .. } => Some(*trade_id),
        _ => None,
    };
    assert_eq!([(); 3].map(|()| ws.find(trade_id)), [0, 1, 2]);

    // An update of a book in two parts comes as one book.
    for (part, slot_flags) in [(0, 0), (1, flags::LAST_IN_TXN)] {
        let ops = [level(book_action::NEW, part, 100 - i64::from(part))];
        let source = SourceId::System;
        hub.publish(BusSlot::book_delta(source, 1, 5, 6, slot_flags, 2, 1, &ops));
    }
    let bids = ws.find(|msg| match msg {
        ServerMsg::BookSnap { bids, .. } => Some(bids.clone()),
        _ => None,
    });
    assert_eq!(bids, [(100, 1, 1), (99, 1, 1)]);

    ws.send(|b| encode_unsubscribe(b, 1));
    ws.send(|b| encode_heartbeat(b, 7));
    ws.find(|msg| matches!(msg, ServerMsg::Heartbeat { ts_ns: 7 }).then_some(()));
    trade(&hub, 9);
    hub.value(ONE, KEY_LAST, 5);
    wait_for("value", || program.value(1, KEY_LAST) == Some(5));
    std::thread::sleep(Duration::from_millis(100));
    ws.send(|b| encode_heartbeat(b, 8));
    assert_eq!(ws.next(), ServerMsg::Heartbeat { ts_ns: 8 });
}

#[test]
fn a_book_that_changed_long_ago_is_still_not_sent_in_the_middle_of_an_update() {
    let (hub, program) = started(&[ONE]);
    let mut ws = Ws::logged_in(&program);
    ws.send(|b| encode_subscribe_classes(b, 1, 300, u128::MAX, CLASS_BOOK, ONE));
    let part = |place: u8, price, slot_flags| {
        let ops = [level(book_action::NEW, place, price)];
        let slot = BusSlot::book_delta(SourceId::System, 1, 5, 6, slot_flags, 2, 1, &ops);
        hub.publish(slot);
    };
    let prices = |msg: &ServerMsg| match msg {
        ServerMsg::BookSnap { bids, .. } => Some(bids.iter().map(|b| b.0).collect::<Vec<_>>()),
        _ => None,
    };
    part(0, 100, flags::LAST_IN_TXN);
    assert_eq!(ws.find(prices), [100]);
    // The first change waits for the interval, and the interval ends within the second.
    part(0, 101, flags::LAST_IN_TXN);
    std::thread::sleep(Duration::from_millis(200));
    part(0, 102, 0);
    std::thread::sleep(Duration::from_millis(200));
    part(1, 99, flags::LAST_IN_TXN);
    let mut book = ws.find(prices);
    if book == [101, 100] {
        // This computer was so slow that the interval ended before the update began.
        book = ws.find(prices);
    }
    assert_eq!(book, [102, 101, 100, 99]);
}

#[test]
fn a_pattern_covers_later_instruments_but_never_private_ones() {
    let hub = Hub::start("127.0.0.1:0", &[ONE, PRIVATE]);
    // This token of the gateway could read the private data.
    let program = Program::start(hub.addr, "all");
    wait_for("ready", || program.shared.is_ready());
    let mut ws = Ws::connect(&program);
    ws.login("all");
    ws.next();
    assert_eq!(ws.subscribe(1, CLASS_KV, "*"), 1);
    for pattern in ["PRIV.*", PRIVATE, "priv.desk.acc.cash"] {
        assert_eq!(ws.subscribe(2, CLASS_ALL, pattern), 0, "{pattern}");
    }
    hub.value(PRIVATE, KEY_BID, 99);
    hub.value(TWO, KEY_BID, 3);
    let mut seen = Vec::new();
    loop {
        match ws.next() {
            ServerMsg::PathInfo { path, .. } => seen.push(path),
            ServerMsg::KvBatch { inst, pairs, .. } => {
                assert_ne!(inst, 2);
                if inst == 3 && pairs.contains(&(KEY_BID, 3)) {
                    break;
                }
            }
            _ => {}
        }
    }
    // `subscribe` has skipped the first path.
    assert_eq!(seen, [TWO]);
}

#[test]
fn only_tokens_the_hub_knows_get_in() {
    let (hub, program) = started(&[ONE]);
    for token in ["", "wrong"] {
        let mut ws = Ws::connect(&program);
        ws.login(token);
        assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: false, .. }));
        assert_eq!(ws.close_code(), 4001);
    }
    // Nothing is served before the login, and there is only one.
    let mut early = Ws::connect(&program);
    early.send(|b| encode_subscribe_classes(b, 1, 0, 1, CLASS_KV, "*"));
    assert_eq!(early.close_code(), 4002);
    let mut twice = Ws::logged_in(&program);
    twice.login("public");
    assert_eq!(twice.close_code(), 4002);

    let bearer = [("Authorization", "Bearer public")];
    let (socket, response) = try_connect(&program, &bearer).unwrap();
    assert_eq!(response.headers()["sec-websocket-protocol"], "highway.v1");
    let mut ws = Ws {
        socket,
        waiting: std::collections::VecDeque::new(),
    };
    assert!(matches!(ws.next(), ServerMsg::LoginAck { ok: true, .. }));

    drop(hub);
    let mut late = Ws::connect(&program);
    late.login("public");
    assert!(matches!(late.next(), ServerMsg::LoginAck { ok: false, .. }));
    assert_eq!(late.close_code(), 4013);
}

#[test]
fn a_silent_connection_is_closed() {
    let (_hub, program) = started(&[ONE]);
    let mut silent = TcpStream::connect(program.clients).unwrap();
    let mut ws = Ws::connect(&program);
    let begun = Instant::now();
    assert_eq!(ws.close_code(), 4002);
    assert_eq!(silent.read(&mut [0; 1]).unwrap(), 0);
    assert!(begun.elapsed() >= Duration::from_secs(4));
}

#[test]
fn foreign_pages_and_too_many_clients_are_refused() {
    let hub = Hub::start("127.0.0.1:0", &[ONE]);
    let settings = Settings {
        max_per_address: 2,
        allow_anonymous: true,
        ..settings()
    };
    let program = Program::with(hub.addr, "public", settings);
    wait_for("ready", || program.shared.is_ready());
    let refused = |headers: &[(&'static str, &str)]| match try_connect(&program, headers) {
        Err(e) => match *e {
            Error::Http(response) => response.status().as_u16(),
            other => panic!("not refused by an answer: {other}"),
        },
        Ok(_) => panic!("not refused"),
    };
    assert_eq!(refused(&[("Origin", "https://evil.example")]), 403);
    wait_for("its place", || program.shared.places.total() == 0);
    let (page, _) = try_connect(&program, &[("Origin", "https://desk.example")]).unwrap();
    // Without a check at the hub.
    let mut second = Ws::connect(&program);
    second.login("anything");
    assert!(matches!(
        second.next(),
        ServerMsg::LoginAck { ok: true, .. }
    ));
    wait_for("both", || program.shared.places.total() == 2);
    assert!(try_connect(&program, &[]).is_err());
    drop(page);
    wait_for("a free place", || try_connect(&program, &[]).is_ok());
}

#[test]
fn clients_are_told_when_the_hub_goes_and_comes_back() {
    let (hub, program) = started(&[ONE, TWO]);
    hub.value(ONE, KEY_BID, 1);
    let mut ws = Ws::logged_in(&program);
    ws.subscribe(1, CLASS_KV, ONE);
    ws.wait_for_value(1, KEY_BID, 1);
    let addr = hub.addr;
    drop(hub);
    ws.wait_for_value(1, KEY_SRC_STATUS, 1);
    // Numbers of instruments can differ now, so clients have to begin again.
    let hub = Hub::start(&addr.to_string(), &[TWO, ONE]);
    assert_eq!(ws.close_code(), 4012);
    wait_for("ready again", || program.shared.is_ready());
    hub.value(ONE, KEY_BID, 2);
    let mut again = Ws::logged_in(&program);
    again.subscribe(1, CLASS_KV, ONE);
    again.wait_for_value(2, KEY_BID, 2);
}

#[test]
fn a_client_that_does_not_read_is_closed_and_disturbs_nobody() {
    let (hub, program) = started(&[ONE]);
    let mut stuck = Ws::logged_in(&program);
    stuck.subscribe(1, CLASS_TRADE, ONE);
    let mut healthy = Ws::logged_in(&program);
    healthy.subscribe(1, CLASS_KV, ONE);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut id = 0;
    while program.shared.counters.closed_by_gateway.get() == 0 {
        assert!(Instant::now() < deadline, "still connected");
        for _ in 0..200 {
            trade(&hub, id);
            id += 1;
        }
        hub.value(ONE, KEY_BID, id as i64);
        healthy.wait_for_value(1, KEY_BID, id as i64);
    }
    assert!(program.shared.counters.lost_trades.get() > 0);
    wait_for("its end", || program.shared.places.total() == 1);
}

#[test]
fn lost_trades_are_told_before_the_next_trade() {
    let (hub, program) = started(&[ONE]);
    let mut slow = Ws::logged_in(&program);
    slow.subscribe(1, CLASS_TRADE | CLASS_BOOK, ONE);
    let mut id = 0;
    wait_for("a loss", || {
        for _ in 0..500 {
            trade(&hub, id);
            id += 1;
        }
        program.shared.counters.lost_trades.get() > 0
    });
    let (mut expected, mut gap) = (0, false);
    let mut losses = 0;
    let last = loop {
        match slow.next() {
            ServerMsg::Trade { trade_id, .. } => {
                assert_eq!(
                    trade_id != expected,
                    gap,
                    "trade {trade_id}, expected {expected}"
                );
                expected = trade_id + 1;
                losses += u64::from(gap);
                gap = false;
                if losses > 0 {
                    break trade_id;
                }
            }
            ServerMsg::Status {
                status: SourceStatus::Gap,
                ..
            } => {
                gap = true;
                trade(&hub, id);
            }
            _ => {}
        }
    };
    assert!(last <= id);
}

#[test]
fn clients_are_told_that_the_program_ends() {
    let (_hub, program) = started(&[ONE]);
    let mut ws = Ws::logged_in(&program);
    drop(program);
    assert_eq!(ws.close_code(), 1001);
}
