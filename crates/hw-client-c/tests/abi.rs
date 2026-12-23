//! The C functions, called as a C program would, against scripted servers.

use std::ffi::{c_void, CStr, CString};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::ptr;
use std::thread;
use std::time::{Duration, Instant};

use hw_client_c::{
    hw_connect, hw_disconnect, hw_get_book_field, hw_lookup_key, hw_poll_next, hw_subscribe,
    HwClientHandle, HwKvCallback,
};
use hw_proto::{
    decode_client_msg, encode_book_snap, encode_heartbeat, encode_kv_batch, encode_login_ack,
    encode_path_info, encode_sub_ack, ClientMsg, ProtoError,
};
use hw_types::keys::all_keys_mask;

const PATH: &str = "MOEX.TQBR.SBER";
const NOT_UTF8: &CStr = c"\xff";

fn receive(stream: &mut TcpStream) -> ClientMsg {
    let mut input = Vec::new();
    loop {
        match decode_client_msg(&input) {
            Ok((consumed, msg)) => {
                assert_eq!(consumed, input.len(), "one request at a time");
                return msg;
            }
            Err(ProtoError::Incomplete) => {}
            Err(e) => panic!("{e}"),
        }
        let mut chunk = [0; 256];
        let count = stream.read(&mut chunk).expect("request");
        assert!(count > 0, "client left");
        input.extend_from_slice(&chunk[..count]);
    }
}

fn send(stream: &mut TcpStream, encode: impl FnOnce(&mut Vec<u8>)) {
    let mut out = Vec::new();
    encode(&mut out);
    stream.write_all(&out).expect("client reads");
}

/// Keep the connection open until the client closes it.
fn wait_for_close(stream: &mut TcpStream) {
    while matches!(stream.read(&mut [0; 256]), Ok(count) if count > 0) {}
}

/// Answer one login with `ok`, then run `script`.
fn serve(ok: bool, script: impl FnOnce(&mut TcpStream) + Send + 'static) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("client");
        assert!(matches!(receive(&mut stream), ClientMsg::Login { .. }));
        send(&mut stream, |out| encode_login_ack(out, 1, 1000, ok));
        script(&mut stream);
    });
    addr
}

fn connect(addr: SocketAddr) -> *mut HwClientHandle {
    let addr = CString::new(addr.to_string()).expect("no NUL");
    // SAFETY: all three strings live to the end of the call.
    unsafe { hw_connect(addr.as_ptr(), c"token".as_ptr(), c"test".as_ptr()) }
}

fn subscribe(handle: *mut HwClientHandle, pattern: &CStr, mask_lo: u64, mask_hi: u64) -> i32 {
    // SAFETY: callers pass null or an open handle.
    unsafe { hw_subscribe(handle, pattern.as_ptr(), mask_lo, mask_hi, 0) }
}

fn poll(handle: *mut HwClientHandle, cb: Option<HwKvCallback>, user_data: *mut c_void) -> i32 {
    // SAFETY: callers pass null or an open handle, and the data that `cb` expects.
    unsafe { hw_poll_next(handle, cb, user_data) }
}

/// Poll until something other than "nothing yet" happens.
fn poll_event(handle: *mut HwClientHandle) -> i32 {
    (0..100)
        .map(|_| poll(handle, None, ptr::null_mut()))
        .find(|&code| code != 0)
        .expect("an event")
}

fn book_field(handle: *mut HwClientHandle, path: &CStr, field: &CStr) -> (i32, i64) {
    let mut value = -77;
    // SAFETY: callers pass null or an open handle. The rest lives to the end of the call.
    let code = unsafe { hw_get_book_field(handle, path.as_ptr(), field.as_ptr(), &mut value) };
    (code, value)
}

fn disconnect(handle: *mut HwClientHandle) {
    // SAFETY: callers do not use the handle again.
    unsafe { hw_disconnect(handle) }
}

#[test]
fn null_and_non_utf8_arguments_are_errors() {
    let text = c"127.0.0.1:1".as_ptr();
    for bad in [ptr::null(), NOT_UTF8.as_ptr()] {
        for (addr, token, name) in [(bad, text, text), (text, bad, text), (text, text, bad)] {
            // SAFETY: each is null or a string literal.
            assert!(unsafe { hw_connect(addr, token, name) }.is_null());
        }
        // SAFETY: null or a string literal.
        assert_eq!(unsafe { hw_lookup_key(bad) }, -1);
    }
    assert_eq!(subscribe(ptr::null_mut(), c"*", 0, 0), -1);
    assert_eq!(poll(ptr::null_mut(), None, ptr::null_mut()), -1);
    assert_eq!(book_field(ptr::null_mut(), c"A", c"B"), (-1, -77));
    disconnect(ptr::null_mut());
}

#[test]
fn bad_arguments_leave_an_open_handle_usable() {
    let addr = serve(true, |stream| {
        assert!(matches!(receive(stream), ClientMsg::Subscribe { .. }));
        send(stream, |out| encode_sub_ack(out, 1, 3, 0));
        wait_for_close(stream);
    });
    let handle = connect(addr);
    assert!(!handle.is_null());
    let (text, mut value) = (c"A".as_ptr(), -77);
    for bad in [ptr::null(), NOT_UTF8.as_ptr()] {
        // SAFETY: an open handle, and null or string literals.
        assert_eq!(unsafe { hw_subscribe(handle, bad, 0, 0, 0) }, -1);
        for (path, field) in [(bad, text), (text, bad)] {
            // SAFETY: as above.
            let code = unsafe { hw_get_book_field(handle, path, field, &mut value) };
            assert_eq!((code, value), (-1, -77));
        }
    }
    // SAFETY: as above.
    let code = unsafe { hw_get_book_field(handle, text, text, ptr::null_mut()) };
    assert_eq!(code, -1);
    assert_eq!(subscribe(handle, c"*", 0, 0), 3);
    disconnect(handle);
}

#[test]
fn a_rejected_login_gives_no_handle() {
    assert!(connect(serve(false, wait_for_close)).is_null());
}

#[test]
fn subscribe_sends_the_mask_and_returns_the_count() {
    let addr = serve(true, |stream| {
        let masks = [all_keys_mask(), 5 | (9 << 64), 1 << 64];
        // The last count does not fit a C `int32_t`.
        for ((expected, count), id) in masks.into_iter().zip([0, 7, u32::MAX]).zip(1..) {
            match receive(stream) {
                ClientMsg::Subscribe {
                    req_id,
                    key_mask,
                    pattern,
                    ..
                } => {
                    assert_eq!((req_id, key_mask, pattern.as_str()), (id, expected, "*"));
                }
                other => panic!("{other:?}"),
            }
            send(stream, |out| encode_sub_ack(out, id, count, 0));
        }
    });
    let handle = connect(addr);
    assert_eq!(subscribe(handle, c"*", 0, 0), 0);
    assert_eq!(subscribe(handle, c"*", 5, 9), 7);
    assert_eq!(subscribe(handle, c"*", 0, 1), i32::MAX);
    // The server has left.
    assert_eq!(subscribe(handle, c"*", 0, 0), -1);
    disconnect(handle);
}

/// What the callback was given, and the handle it may use.
struct Seen {
    handle: *mut HwClientHandle,
    pairs: Vec<(u32, u64, u16, i64)>,
    book: (i32, i64),
}

extern "C" fn record(user_data: *mut c_void, inst: u32, seq: u64, key: u16, value: i64) {
    // SAFETY: the test passes a `Seen` that nothing else uses during the poll.
    let seen = unsafe { &mut *user_data.cast::<Seen>() };
    seen.pairs.push((inst, seq, key, value));
    // Would never return if the poll still held the lock.
    seen.book = book_field(seen.handle, c"OB.moex.tqbr.sber", c"BID_PX_1");
}

extern "C" fn close(user_data: *mut c_void, _: u32, _: u64, _: u16, _: i64) {
    disconnect(user_data.cast());
}

#[test]
fn poll_reports_each_kind_of_message() {
    let addr = serve(true, |stream| {
        send(stream, |out| {
            encode_path_info(out, 1, PATH);
            encode_book_snap(out, 1, 3, 2, &[(100, 5, 1)], &[]);
            encode_kv_batch(out, 1, 4, 0, &[(0, -5), (9, i64::MAX)]);
            encode_kv_batch(out, 1, 5, 0, &[(0, 1)]);
            encode_kv_batch(out, 1, 6, 0, &[(0, 1)]);
        });
        // Until the client has seen a poll time out.
        assert!(matches!(receive(stream), ClientMsg::Subscribe { .. }));
        send(stream, |out| {
            encode_sub_ack(out, 1, 1, 0);
            encode_heartbeat(out, 1);
            encode_kv_batch(out, 1, 7, 0, &[(0, 1)]);
        });
    });
    let handle = connect(addr);
    assert_eq!(poll(handle, None, ptr::null_mut()), 0);
    assert_eq!(poll_event(handle), 2);
    assert_eq!(book_field(handle, c"MOEX.TQBR.SBER", c"BID_QTY_1"), (1, 5));
    assert_eq!(book_field(handle, c"MOEX.TQBR.SBER", c"ASK_PX_1"), (0, -77));
    assert_eq!(
        book_field(handle, c"a\xe2\x82\xac.X", c"BID_PX_1"),
        (0, -77)
    );

    let mut seen = Seen {
        handle,
        pairs: Vec::new(),
        book: (0, 0),
    };
    let user_data = ptr::from_mut(&mut seen).cast();
    assert_eq!(poll(handle, Some(record), user_data), 1);
    assert_eq!(seen.pairs, [(1, 4, 0, -5), (1, 4, 9, i64::MAX)]);
    assert_eq!(seen.book, (1, 100));
    assert_eq!(poll(handle, None, ptr::null_mut()), 1);
    assert_eq!(poll(handle, None, ptr::null_mut()), 1);

    let started = Instant::now();
    assert_eq!(poll(handle, None, ptr::null_mut()), 0);
    assert!(started.elapsed() < Duration::from_secs(4), "a short wait");
    assert_eq!(subscribe(handle, c"*", 0, 0), 1);
    assert_eq!(poll_event(handle), 1);
    for _ in 0..2 {
        assert_eq!(poll_event(handle), -1, "the server has left");
    }
    disconnect(handle);
}

#[test]
fn the_callback_may_close_the_handle() {
    let addr = serve(true, |stream| {
        send(stream, |out| encode_kv_batch(out, 1, 4, 0, &[(0, 5)]));
        wait_for_close(stream);
    });
    let handle = connect(addr);
    assert_eq!(poll(handle, Some(close), handle.cast()), 1);
}

/// A C program gives the plain pointer to its threads.
#[derive(Clone, Copy)]
struct Shared(*mut HwClientHandle);
// SAFETY: the library allows sharing a handle, and the tests close it after the threads end.
unsafe impl Send for Shared {}

impl Shared {
    fn handle(self) -> *mut HwClientHandle {
        self.0
    }
}

#[test]
fn threads_can_share_a_handle() {
    const ROUNDS: u32 = 20;
    let addr = serve(true, |stream| {
        send(stream, |out| encode_path_info(out, 1, PATH));
        for id in 1..=ROUNDS {
            assert!(matches!(receive(stream), ClientMsg::Subscribe { .. }));
            send(stream, |out| {
                encode_sub_ack(out, id, id, 0);
                encode_book_snap(out, 1, 3, 2, &[(i64::from(id), 5, 1)], &[]);
            });
        }
        wait_for_close(stream);
    });
    let shared = Shared(connect(addr));
    let reader = thread::spawn(move || {
        while book_field(shared.handle(), c"MOEX.TQBR.SBER", c"BID_PX_1").1 != i64::from(ROUNDS) {
            assert!(poll(shared.handle(), None, ptr::null_mut()) >= 0);
            thread::sleep(Duration::from_millis(1));
        }
    });
    for id in 1..=ROUNDS {
        let count = subscribe(shared.handle(), c"*", 0, 0);
        assert_eq!(u32::try_from(count), Ok(id));
    }
    reader.join().expect("reader");
    disconnect(shared.handle());
}

#[test]
fn a_thread_that_polls_leaves_others_their_turn() {
    let shared = Shared(connect(serve(true, wait_for_close)));
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let poller = thread::spawn(move || {
        while stopped.try_recv().is_err() {
            assert_eq!(poll(shared.handle(), None, ptr::null_mut()), 0);
        }
    });
    let started = Instant::now();
    for _ in 0..10 {
        // Let the poller take the lock again.
        thread::sleep(Duration::from_millis(5));
        assert_eq!(book_field(shared.handle(), c"A", c"B").0, 0);
    }
    // Each read waits for at most one poll of 50 ms.
    assert!(started.elapsed() < Duration::from_secs(3));
    stop.send(()).expect("poller");
    poller.join().expect("poller");
    disconnect(shared.handle());
}
