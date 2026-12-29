//! The websocket protocol, subscriptions and books on their own.

use std::sync::Arc;
use std::time::{Duration, Instant};

use hw_types::stream_class::{CLASS_BOOK, CLASS_KV};
use hw_types::{flags, BookLevelOp, BusSlot, SourceId};

use super::INTERVALS;
use crate::books::Books;
use crate::subs::{Changes, Request, SubsError, Subscriptions, MAX_INSTRUMENTS, MAX_REQUESTS};
use crate::wire::{
    handshake, CloseReason, Decoder, Input, Output, Refusal, RequestLimit, MAX_HEAD_BYTES,
    MAX_MESSAGE_BYTES,
};

fn head(change: impl Fn(&str) -> Option<String>) -> Vec<u8> {
    let lines = [
        "GET /v2/stream HTTP/1.1",
        "Host: x",
        "Upgrade: websocket",
        "Connection: keep-alive, Upgrade",
        "Sec-WebSocket-Version: 13",
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
        "Sec-WebSocket-Protocol: other, highway.v1",
    ];
    let lines: String = lines
        .iter()
        .filter_map(|line| change(line))
        .map(|line| line + "\r\n")
        .collect();
    (lines + "\r\n").into_bytes()
}

fn replaced(from: &'static str, to: &'static str) -> Vec<u8> {
    head(move |line| Some(line.replace(from, to)))
}

fn without(name: &'static str) -> Vec<u8> {
    head(move |line| (!line.starts_with(name)).then(|| line.into()))
}

#[test]
fn handshakes_are_accepted_or_refused_with_a_reason() {
    let origins = ["https://desk.example".to_string()];
    let whole = replaced("", "");
    let done = handshake(&whole, &origins).unwrap().unwrap();
    assert_eq!((done.used, done.token), (whole.len(), None));
    // The example of RFC 6455.
    let accept = "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n";
    assert!(done.response.contains(accept));
    for end in 0..whole.len() {
        assert_eq!(handshake(&whole[..end], &origins), Ok(None), "{end}");
    }
    let refused = |bytes: Vec<u8>| handshake(&bytes, &origins).unwrap_err();
    assert_eq!(refused(replaced("/v2/stream", "/")), Refusal::Path);
    assert_eq!(refused(replaced("GET", "POST")), Refusal::NotWebsocket);
    assert_eq!(refused(replaced("13", "8")), Refusal::NotWebsocket);
    assert_eq!(refused(without("Upgrade")), Refusal::NotWebsocket);
    assert_eq!(refused(without("Sec-WebSocket-Key")), Refusal::Malformed);
    assert_eq!(
        refused(without("Sec-WebSocket-Protocol")),
        Refusal::Malformed
    );
    assert_eq!(
        refused(b"\x16\x03\x01 not http\r\n\r\n".to_vec()),
        Refusal::Malformed
    );
    let long = "GET /v2/stream HTTP/1.1\r\nX: ".to_string() + &"a".repeat(MAX_HEAD_BYTES);
    assert_eq!(refused(long.into_bytes()), Refusal::TooLarge);
}

#[test]
fn only_listed_web_pages_may_connect() {
    let origins = ["https://desk.example".to_string()];
    let from = |line| handshake(&replaced("Host: x", line), &origins);
    assert!(from("Origin: https://desk.example").is_ok());
    for other in [
        "https://evil.example",
        "https://desk.example.evil",
        "null",
        "",
    ] {
        let line: &'static str = format!("Origin: {other}").leak();
        let refused = Refusal::Origin(other.to_string());
        assert_eq!(from(line).unwrap_err(), refused, "{other}");
    }
    // What is logged is short and cannot write lines or colours of its own.
    let long: &'static str = format!("Origin: \u{e9}{}", "x".repeat(500)).leak();
    let Err(Refusal::Origin(shown)) = from(long) else {
        panic!("not refused");
    };
    assert_eq!(shown, format!(r"\xc3\xa9{}", "x".repeat(198)));
    let done = from("Authorization: Bearer abc").unwrap().unwrap();
    assert_eq!(done.token.as_deref(), Some("abc"));
}

/// A frame of a client.
fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
    let mask = [1_u8, 2, 3, 4];
    let mut bytes = vec![first];
    match payload.len() {
        n @ 0..=125 => bytes.push(0x80 | n as u8),
        n @ 126..=0xFFFF => {
            bytes.push(0x80 | 126);
            bytes.extend((n as u16).to_be_bytes());
        }
        n => {
            bytes.push(0x80 | 127);
            bytes.extend((n as u64).to_be_bytes());
        }
    }
    bytes.extend(mask);
    bytes.extend(payload.iter().zip(mask.iter().cycle()).map(|(b, m)| b ^ m));
    bytes
}

#[test]
fn messages_arrive_whole_however_they_are_cut() {
    let long = vec![7_u8; 70_00];
    let stream = [
        frame(0x82, b"one"),
        frame(0x02, b"tw"),
        // A control frame may come between the parts of a message.
        frame(0x89, b"ping"),
        frame(0x80, b"o"),
        frame(0x82, &long),
        frame(0x8A, b""),
        frame(0x88, &[3, 232]),
    ]
    .concat();
    let expected = [
        Input::Message(b"one".to_vec()),
        Input::Ping(b"ping".to_vec()),
        Input::Message(b"two".to_vec()),
        Input::Message(long),
        Input::Pong,
        Input::Close,
    ];
    for size in [1, 2, 7, stream.len()] {
        let (mut decoder, mut bytes, mut got) = (Decoder::default(), Vec::new(), Vec::new());
        for part in stream.chunks(size) {
            bytes.extend_from_slice(part);
            while let Some(input) = decoder.next(&mut bytes).unwrap() {
                got.push(input);
            }
        }
        assert_eq!(got, expected, "cut into {size}");
        assert!(bytes.is_empty());
    }
}

#[test]
fn frames_against_the_rules_are_refused() {
    let refused = |mut bytes: Vec<u8>| {
        let mut decoder = Decoder::default();
        loop {
            match decoder.next(&mut bytes) {
                Ok(Some(_)) => {}
                Ok(None) => panic!("accepted"),
                Err(reason) => return reason,
            }
        }
    };
    let protocol = CloseReason::Protocol;
    assert_eq!(refused(vec![0x82, 1, b'x']), protocol, "no mask");
    assert_eq!(refused(frame(0xC2, b"x")), protocol, "reserved bit");
    assert_eq!(refused(frame(0x83, b"x")), protocol, "unknown kind");
    assert_eq!(refused(frame(0x80, b"x")), protocol, "part of nothing");
    assert_eq!(refused(frame(0x09, b"x")), protocol, "ping in parts");
    assert_eq!(refused(frame(0x89, &[0; 126])), protocol, "long ping");
    let two_starts = [frame(0x02, b"x"), frame(0x82, b"y")].concat();
    assert_eq!(refused(two_starts), protocol, "two starts");
    assert_eq!(refused(frame(0x81, b"text")), CloseReason::NotBinary);
    // Refused from its header alone, before the rest is stored.
    let huge = [&[0x82, 0xFF][..], &u64::MAX.to_be_bytes(), &[0; 4]].concat();
    assert_eq!(refused(huge), CloseReason::TooBig);
    let half = vec![0; MAX_MESSAGE_BYTES / 2 + 1];
    let parts = [frame(0x02, &half), frame(0x80, &half)].concat();
    assert_eq!(refused(parts), CloseReason::TooBig);
}

/// Whatever comes in, the decoders return.
#[test]
fn random_bytes_do_no_harm() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let valid = [frame(0x82, b"abc"), frame(0x89, b"x")].concat();
    for _ in 0..100_000 {
        let mut bytes = valid.clone();
        for _ in 0..random() % 4 {
            let at = random() as usize % bytes.len();
            bytes[at] = random() as u8;
        }
        bytes.truncate(random() as usize % (bytes.len() + 1));
        let before = bytes.len();
        let mut decoder = Decoder::default();
        while let Ok(Some(_)) = decoder.next(&mut bytes) {}
        assert!(bytes.len() <= before);
        assert!(handshake(&bytes, &[]).is_ok_and(|h| h.is_none()) || !bytes.is_empty());
    }
}

/// Takes `room` bytes at a time and then blocks once.
struct Narrow {
    room: usize,
    blocked: bool,
    taken: Vec<u8>,
}

impl std::io::Write for Narrow {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.blocked = !self.blocked;
        if self.blocked {
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
        let count = bytes.len().min(self.room);
        self.taken.extend_from_slice(&bytes[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn output_survives_a_slow_connection() {
    let mut output = Output::default();
    let mut expected = Vec::new();
    for size in [1_usize, 125, 126, 65_535, 65_536, 200_000] {
        output.batch.extend(vec![size as u8; size]);
        output.seal();
        expected.push(0x82);
        match size {
            0..=125 => expected.push(size as u8),
            126..=65_535 => {
                expected.push(126);
                expected.extend((size as u16).to_be_bytes());
            }
            _ => {
                expected.push(127);
                expected.extend((size as u64).to_be_bytes());
            }
        }
        expected.extend(vec![size as u8; size]);
    }
    output.close(CloseReason::TooSlow);
    expected.extend([0x88, 2 + 23, 0x0F, 0xA8]);
    expected.extend(b"output not read in time");
    assert_eq!(output.pending(), expected.len());
    let mut stream = Narrow {
        room: 50_000,
        blocked: false,
        taken: Vec::new(),
    };
    while output.pending() > 0 {
        output.write_to(&mut stream).unwrap();
    }
    assert!(stream.taken == expected);
}

#[test]
fn requests_are_limited_and_come_back_with_time() {
    let start = Instant::now();
    let mut limit = RequestLimit::new(start);
    assert!((0..500).all(|_| limit.take(1, start)));
    assert!(!limit.take(1, start));
    let later = start + Duration::from_secs(1);
    assert!(limit.take(40, later));
    assert!(!limit.take(40, later));
}

fn request(id: u32, throttle_ms: u32, keys: u128, classes: u8, pattern: &str) -> Request {
    let every = INTERVALS.grant(throttle_ms, false);
    Request::new(id, every, keys, classes, pattern)
}

fn due(subs: &mut Subscriptions, now: Instant) -> Vec<(u32, u128, bool)> {
    let mut sent = Vec::new();
    subs.send_due(now, |inst, wanted, changes| {
        sent.push((inst, changes.keys & wanted.values(), changes.book));
        None
    });
    sent.sort_unstable();
    sent
}

#[test]
fn changes_are_merged_and_sent_in_their_interval() {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let mut subs = Subscriptions::default();
    let path: Arc<str> = "TEST.BOARD.ONE".into();
    let found = [(1, Arc::clone(&path))];
    let values = request(1, 0, 0b0110, CLASS_KV, "test.board.one");
    assert_eq!(subs.add(values, &found, start), Ok(vec![1]));
    assert_eq!(due(&mut subs, start), [(1, 0b0110, false)]);
    subs.mark(1, 0b1000, true);
    assert_eq!(due(&mut subs, at(200)), [], "nothing that is wanted");
    subs.mark(1, 0b0010, false);
    subs.mark(1, 0b0100, false);
    subs.mark(2, 0b0100, false);
    assert_eq!(due(&mut subs, at(99)), []);
    assert_eq!(due(&mut subs, at(100)), [(1, 0b0110, false)]);
    assert_eq!(due(&mut subs, at(300)), []);

    // A second request adds a book and makes it faster. Its end restores the first one.
    let book = request(2, 1, 0, CLASS_KV, "OB10.TEST.BOARD.*");
    assert_eq!(subs.add(book, &found, at(300)), Ok(vec![]));
    assert_eq!(subs.get(1).unwrap().depth, 10);
    assert_eq!(due(&mut subs, at(300)), [(1, 0b0110, true)]);
    subs.mark(1, 0b0010, true);
    assert_eq!(due(&mut subs, at(349)), []);
    assert_eq!(due(&mut subs, at(350)), [(1, 0b0010, true)]);
    assert_eq!(subs.remove(2), []);
    subs.mark(1, 0b0010, true);
    assert_eq!(due(&mut subs, at(1_000)), [(1, 0b0010, false)]);
    assert_eq!(subs.remove(1), [1]);
    assert!(subs.get(1).is_none());
    assert_eq!(subs.registered(1, &path, at(1_000)), Ok(false));
}

#[test]
fn what_cannot_be_sent_is_offered_again() {
    let start = Instant::now();
    let mut subs = Subscriptions::default();
    let found = [(1, "TEST.BOARD.ONE".into())];
    let wanted = request(1, 0, 1, CLASS_KV | CLASS_BOOK, "TEST.BOARD.ONE");
    subs.add(wanted, &found, start).unwrap();
    let left = |_, _, changes| Some(Changes { keys: 0, ..changes });
    subs.send_due(start, left);
    assert_eq!(due(&mut subs, start), [(1, 0, true)]);
}

#[test]
fn a_client_cannot_ask_for_too_much() {
    let now = Instant::now();
    let instruments = |count: usize| -> Vec<(u32, Arc<str>)> {
        (1..=count as u32)
            .map(|i| (i, "TEST.BOARD.X".into()))
            .collect()
    };
    let mut subs = Subscriptions::default();
    let wide = |id| request(id, 0, 1, CLASS_KV, "TEST.*");
    let too_many = instruments(MAX_INSTRUMENTS + 1);
    assert_eq!(
        subs.add(wide(1), &too_many, now),
        Err(SubsError::TooManyInstruments)
    );
    assert_eq!(subs.instruments().count(), 0);
    subs.add(wide(1), &instruments(MAX_INSTRUMENTS), now)
        .unwrap();
    let one_more = subs.registered(9_999, &"TEST.BOARD.NEW".into(), now);
    assert_eq!(one_more, Err(SubsError::TooManyInstruments));

    let mut requests = Subscriptions::default();
    for id in 0..MAX_REQUESTS as u32 {
        requests.add(wide(id), &[], now).unwrap();
    }
    assert_eq!(
        requests.add(wide(0), &[], now),
        Err(SubsError::TooManyRequests)
    );
}

#[test]
fn a_book_is_complete_only_after_the_last_part_of_its_update() {
    let mut books = Books::new(8, 10);
    let now = Instant::now();
    let part = |seq, slot_flags| {
        let op = BookLevelOp::default();
        let mut slot = BusSlot::book_delta(SourceId::System, 1, 0, 0, slot_flags, 0, 0, &[op]);
        slot.hdr.seq = seq;
        slot.hdr
    };
    assert!(books.is_complete(1, 9, now), "nothing is known of it");
    assert!(
        !books.is_complete(1, 11, now),
        "its record has not been seen"
    );
    books.see(&part(11, 0), true, now);
    assert!(!books.is_complete(1, 11, now));
    books.see(&part(12, flags::LAST_IN_TXN), true, now);
    assert!(books.is_complete(1, 12, now));
    assert!(
        !books.is_complete(1, 13, now),
        "the feed is already further"
    );
    // An adapter that never marks the last part is waited for once, not for each update.
    let later = now + Duration::from_millis(500);
    books.see(&part(13, 0), true, now);
    books.see(&part(14, 0), true, later - Duration::from_millis(1));
    assert!(!books.is_complete(1, 14, later - Duration::from_millis(1)));
    assert!(books.is_complete(1, 14, later));
    books.see(&part(15, 0), true, later);
    assert!(books.is_complete(1, 15, later));
    books.skip_to(50);
    assert!(books.is_complete(1, 50, now));
}
