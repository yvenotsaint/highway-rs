//! The unsafe code against functions written here, so that Miri can run it. The same code
//! against a loaded library is in `tests/fake_library.rs`.

use std::mem::offset_of;
use std::ptr::null;

use super::*;
use crate::scheme::Kind;

#[test]
fn structures_have_the_layout_of_the_64_bit_library() {
    assert_eq!(offset_of!(RawMessage, data_size), 8);
    assert_eq!(offset_of!(RawMessage, data), 16);
    assert_eq!(size_of::<RawMessage>(), 32);
    assert_eq!(offset_of!(RawStreamData, table_index), 32);
    assert_eq!(offset_of!(RawStreamData, table_name), 48);
    assert_eq!(offset_of!(RawStreamData, revision), 56);
    assert_eq!(offset_of!(RawStreamData, null_count), 64);
    assert_eq!(offset_of!(RawStreamData, nulls), 72);
    assert_eq!(offset_of!(RawScheme, table_count), 8);
    assert_eq!(offset_of!(RawScheme, first_table), 16);
    assert_eq!(offset_of!(RawTable, first_field), 24);
    assert_eq!(offset_of!(RawTable, name), 40);
    assert_eq!(offset_of!(RawField, type_code), 32);
    assert_eq!(offset_of!(RawField, offset), 48);
}

/// What the functions below have been asked to do, and the listener they serve.
#[derive(Default)]
struct Stub {
    callback: Option<(Callback, *mut c_void)>,
    log: Vec<&'static str>,
    refuse_listener: bool,
    refuse_destroy: bool,
}

thread_local! {
    static STUB: RefCell<Stub> = RefCell::default();
    static SCHEME: Cell<*const RawScheme> = const { Cell::new(null()) };
}

fn log(call: &'static str) -> u32 {
    STUB.with_borrow_mut(|stub| stub.log.push(call));
    OK
}

/// Any address will do as a handle: only these functions look at it.
static HANDLE: u8 = 0;

fn handle() -> Handle {
    (&raw const HANDLE).cast_mut().cast()
}

unsafe extern "C" fn env_open(_: *const c_char) -> u32 {
    log("env_open")
}
unsafe extern "C" fn env_close() -> u32 {
    log("env_close")
}
unsafe extern "C" fn conn_new(_: *const c_char, out: *mut Handle) -> u32 {
    // SAFETY: the caller passes a valid place for the result.
    unsafe { out.write(handle()) };
    log("conn_new")
}
unsafe extern "C" fn open(_: Handle, _: *const c_char) -> u32 {
    OK
}
unsafe extern "C" fn close(_: Handle) -> u32 {
    OK
}
unsafe extern "C" fn conn_destroy(_: Handle) -> u32 {
    log("conn_destroy")
}
unsafe extern "C" fn getstate(_: Handle, out: *mut u32) -> u32 {
    // SAFETY: the caller passes a valid place for the result.
    unsafe { out.write(3) };
    OK
}
unsafe extern "C" fn conn_process(_: Handle, _: u32, _: *mut c_void) -> u32 {
    TIMED_OUT
}
unsafe extern "C" fn lsn_new(
    _: Handle,
    _: *const c_char,
    callback: Callback,
    context: *mut c_void,
    out: *mut Handle,
) -> u32 {
    STUB.with_borrow_mut(|stub| {
        if stub.refuse_listener {
            return INTERNAL;
        }
        stub.callback = Some((callback, context));
        // SAFETY: the caller passes a valid place for the result.
        unsafe { out.write(handle()) };
        OK
    })
}
unsafe extern "C" fn lsn_destroy(_: Handle) -> u32 {
    log("lsn_destroy");
    STUB.with_borrow(|stub| if stub.refuse_destroy { INTERNAL } else { OK })
}
unsafe extern "C" fn lsn_getscheme(_: Handle, out: *mut *const RawScheme) -> u32 {
    // SAFETY: the caller passes a valid place for the result.
    unsafe { out.write(SCHEME.get()) };
    OK
}
/// The mantissa in 8 bytes, then the scale.
unsafe extern "C" fn bcd_get(bytes: *const c_void, mantissa: *mut i64, scale: *mut i8) -> u32 {
    // SAFETY: the caller passes a buffer of `DECIMAL_BUFFER` bytes.
    let bytes = unsafe { bytes.cast::<[u8; 9]>().read() };
    let (number, rest) = bytes.split_at(8);
    // SAFETY: the caller passes a valid place for the result.
    unsafe { mantissa.write(i64::from_le_bytes(number.try_into().unwrap())) };
    // SAFETY: the caller passes a valid place for the result.
    unsafe { scale.write(rest[0].cast_signed()) };
    OK
}

const API: Api = Api {
    env_open,
    env_close,
    conn_new,
    conn_open: open,
    conn_close: close,
    conn_destroy,
    conn_getstate: getstate,
    conn_process,
    lsn_new,
    lsn_open: open,
    lsn_close: close,
    lsn_destroy,
    lsn_getstate: getstate,
    lsn_getscheme,
    bcd_get,
};

/// The environment is one per process, so the tests take turns.
static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn with_listener(test: impl FnOnce(&mut Connection)) {
    let _turn = TURN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    STUB.set(Stub::default());
    let environment = Environment::with_api(API, "").unwrap();
    let mut connection = environment.connect("").unwrap();
    let listener = connection.listen(ListenerId(7), "").unwrap();
    test(&mut connection);
    drop(listener);
}

/// Hand a message to the callback, as the library does.
fn send(message: *const RawMessage) -> u32 {
    let (callback, context) = STUB.with_borrow(|stub| stub.callback).unwrap();
    // SAFETY: the context is alive and the message is null or valid.
    unsafe { callback(null_mut(), null_mut(), message, context) }
}

fn message(kind: u32, data: &[u8]) -> RawMessage {
    RawMessage {
        kind,
        data_size: data.len(),
        data: data.as_ptr().cast(),
        owner_id: 0,
    }
}

fn send_control(kind: u32, data: &[u8]) {
    assert_eq!(send(&message(kind, data)), OK);
}

fn row(table_index: usize, body: &[u8], nulls: &[u8]) -> RawStreamData {
    RawStreamData {
        message: message(MSG_STREAM_DATA, body),
        table_index,
        table_id: 0,
        table_name: null(),
        revision: 42,
        null_count: nulls.len(),
        nulls: nulls.as_ptr(),
    }
}

fn send_row(row: &RawStreamData) {
    assert_eq!(send((&raw const *row).cast()), OK);
}

/// A scheme with one table: `id i4` at 0 and `price d16.5` at 4.
fn with_scheme(
    change: impl FnOnce(&mut RawScheme, &mut RawTable, &mut RawField),
    then: impl FnOnce(),
) {
    let mut second = RawField {
        next: null(),
        id: 2,
        name: c"price".as_ptr(),
        description: null(),
        type_code: c"d16.5".as_ptr(),
        size: 11,
        offset: 4,
    };
    let mut table = RawTable {
        next: null(),
        size: 15,
        field_count: 2,
        first_field: null(),
        id: 1,
        name: c"quotes".as_ptr(),
    };
    let mut scheme = RawScheme {
        kind: BINARY_SCHEME,
        features: 0,
        table_count: 1,
        first_table: null(),
    };
    change(&mut scheme, &mut table, &mut second);
    let first = RawField {
        next: &raw const second,
        id: 1,
        name: c"id".as_ptr(),
        description: null(),
        type_code: c"i4".as_ptr(),
        size: 4,
        offset: 0,
    };
    table.first_field = &raw const first;
    scheme.first_table = &raw const table;
    SCHEME.set(&raw const scheme);
    then();
    SCHEME.set(null());
}

/// The events so far, in words.
fn received(connection: &mut Connection) -> Vec<String> {
    let mut events = Vec::new();
    connection.drain(|id, event| {
        assert_eq!(id, ListenerId(7));
        events.push(match event {
            Event::Row(row) => {
                let fields = &row.table().fields;
                format!(
                    "row {} {:?} {:?}",
                    row.revision(),
                    row.integer(&fields[0]),
                    row.decimal(&fields[1]).map(|d| (d.mantissa, d.scale))
                )
            }
            Event::Open(scheme) => format!("open {}", scheme.tables[0].name),
            Event::Fault(reason) => format!("fault: {reason}"),
            other => format!("{other:?}"),
        });
    });
    events
}

fn quote_body() -> Vec<u8> {
    let mut body = 5_i32.to_le_bytes().to_vec();
    body.extend(12_345_i64.to_le_bytes());
    body.extend([2, 0, 0]);
    body
}

#[test]
fn rows_are_copied_and_read_by_the_reported_scheme() {
    with_listener(|connection| {
        with_scheme(
            |_, _, _| (),
            || {
                send_control(MSG_OPEN, &[]);
                send_control(MSG_BEGIN, &[]);
                let mut body = quote_body();
                send_row(&row(0, &body, &[0, 0]));
                // The library reuses its buffer.
                body.fill(0xFF);
                drop(body);
                send_row(&row(0, &quote_body(), &[1, 1]));
                send_control(MSG_COMMIT, &[]);
            },
        );
        assert_eq!(
            received(connection),
            [
                "open quotes",
                "Begin",
                "row 42 Some(5) Some((12345, 2))",
                "row 42 None None",
                "Commit"
            ]
        );
        assert!(received(connection).is_empty());
    });
}

#[test]
fn control_messages_are_decoded() {
    with_listener(|connection| {
        send_control(MSG_LIFE_NUMBER, &[9, 0, 0, 0, 0, 0, 0, 0]);
        send_control(MSG_LIFE_NUMBER, &[10, 0, 0, 0, 1, 0, 0, 0]);
        send_control(MSG_LIFE_NUMBER, &[11, 0, 0, 0, 3, 0, 0, 0]);
        let mut clear = vec![2, 0, 0, 0];
        clear.extend(i64::MAX.to_le_bytes());
        clear.extend([0; 4]);
        send_control(MSG_CLEAR_DELETED, &clear);
        send_control(MSG_ROLLBACK, &[]);
        send_control(MSG_ONLINE, &[]);
        send_control(MSG_REPLICATION_STATE, b"lifenum=9;rev=1\0");
        send_control(MSG_CLOSE, &[2, 0, 0, 0]);
        send_control(0x102, &[]);
        assert_eq!(
            received(connection),
            [
                "LifeNumber { number: 9, keep_rows: false }",
                "LifeNumber { number: 10, keep_rows: true }",
                "LifeNumber { number: 11, keep_rows: false }",
                "ClearDeleted { table: 2, revision: 9223372036854775807 }",
                "Rollback",
                "Online",
                "ReplicationState(\"lifenum=9;rev=1\")",
                "Close(2)",
            ]
        );
    });
}

#[test]
fn damaged_messages_are_faults() {
    with_listener(|connection| {
        assert_eq!(send(null()), OK);
        send_row(&row(0, &quote_body(), &[]));
        with_scheme(|_, _, _| (), || send_control(MSG_OPEN, &[]));
        send_row(&row(1, &quote_body(), &[]));
        send_row(&row(0, &quote_body()[..14], &[]));
        send_row(&row(0, &quote_body(), &[0]));
        let body = quote_body();
        let mut no_nulls = row(0, &body, &[0, 0]);
        no_nulls.nulls = null();
        send_row(&no_nulls);
        let mut no_data = row(0, &body, &[]);
        no_data.message.data = null();
        send_row(&no_data);
        no_data.message.data_size = usize::MAX;
        send_row(&no_data);
        send_control(MSG_CLEAR_DELETED, &[1; 16]);
        send_control(MSG_CLEAR_DELETED, &[0; 11]);
        send_control(MSG_LIFE_NUMBER, &[0; 7]);
        send_control(MSG_REPLICATION_STATE, &[0xFF, 0]);
        let events = received(connection);
        assert_eq!(events[2], "open quotes");
        let faults = events.iter().filter(|event| event.starts_with("fault: "));
        assert_eq!((events.len(), faults.count()), (13, 12), "{events:?}");
    });
}

#[test]
fn damaged_schemes_are_faults() {
    type Damage = fn(&mut RawScheme, &mut RawTable, &mut RawField);
    let damages: [Damage; 11] = [
        |scheme, _, _| scheme.kind = 2,
        |scheme, _, _| scheme.table_count = 2,
        |scheme, _, _| scheme.table_count = usize::MAX,
        |_, table, _| table.field_count = 3,
        |_, table, _| table.field_count = usize::MAX,
        |_, table, _| table.name = null(),
        |_, table, _| table.size = usize::MAX,
        |_, _, field| field.offset = 5,
        |_, _, field| field.offset = usize::MAX,
        |_, _, field| field.type_code = null(),
        |_, _, field| field.name = c"\xff".as_ptr(),
    ];
    with_listener(|connection| {
        for (number, damage) in damages.into_iter().enumerate() {
            with_scheme(damage, || send_control(MSG_OPEN, &[]));
            let events = received(connection);
            assert!(events[0].starts_with("fault: "), "{number}: {events:?}");
        }
        // No scheme at all.
        send_control(MSG_OPEN, &[]);
        assert_eq!(received(connection), ["fault: the library gives no scheme"]);
    });
}

#[test]
fn a_panic_in_the_callback_becomes_a_fault() {
    with_listener(|connection| {
        let inbox = Rc::clone(&connection.inbox);
        let borrowed = inbox.queue.borrow_mut();
        assert_eq!(send(&message(MSG_BEGIN, &[])), INTERNAL);
        drop(borrowed);
        assert_eq!(received(connection), ["fault: the message handler failed"]);
    });
}

#[test]
fn everything_is_released_once_and_in_order() {
    let _turn = TURN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    STUB.set(Stub::default());
    let environment = Environment::with_api(API, "").unwrap();
    assert!(matches!(
        Environment::with_api(API, ""),
        Err(Error::EnvironmentInUse)
    ));
    let connection = environment.connect("").unwrap();
    let listener = connection.listen(ListenerId(1), "").unwrap();
    assert_eq!(listener.state().unwrap(), State::Active);
    assert_eq!(connection.state().unwrap(), State::Active);
    assert_eq!(connection.process(1).unwrap(), Processed::Idle);
    // Dropped in the wrong order on purpose.
    drop(environment);
    drop(connection);
    drop(listener);
    let log = STUB.with_borrow(|stub| stub.log.clone());
    assert_eq!(
        log,
        [
            "env_open",
            "conn_new",
            "lsn_destroy",
            "conn_destroy",
            "env_close"
        ]
    );
    drop(Environment::with_api(API, "").unwrap());
}

#[test]
fn refused_listeners_and_failed_releases_are_handled() {
    let _turn = TURN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    STUB.set(Stub {
        refuse_listener: true,
        ..Stub::default()
    });
    let environment = Environment::with_api(API, "").unwrap();
    let connection = environment.connect("").unwrap();
    assert!(connection.listen(ListenerId(1), "").is_err());
    assert!(environment.connect("a\0b").is_err());

    STUB.with_borrow_mut(|stub| (stub.refuse_listener, stub.refuse_destroy) = (false, true));
    let listener = connection.listen(ListenerId(1), "").unwrap();
    drop(listener);
    // The library still has the listener, so its context must still be there.
    assert_eq!(send(&message(MSG_BEGIN, &[])), OK);
    // Only the test knows that no more messages come.
    let (_, context) = STUB.with_borrow(|stub| stub.callback).unwrap();
    // SAFETY: the listener is gone and left the context to this test.
    drop(unsafe { Box::from_raw(context.cast::<Context>()) });
}

#[test]
fn decimals_of_any_length_stay_within_the_buffer() {
    let _turn = TURN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let environment = Environment::with_api(API, "").unwrap();
    assert_eq!(environment.decimal(&[0; 65]), None);
    let mut bytes = 7_i64.to_le_bytes().to_vec();
    assert_eq!(environment.decimal(&bytes).unwrap().mantissa, 7);
    // A negative scale is not a decimal we know.
    bytes.push(0xFF);
    assert_eq!(environment.decimal(&bytes), None);
}

#[test]
fn the_reported_types_are_known() {
    with_listener(|connection| {
        with_scheme(|_, _, _| (), || send_control(MSG_OPEN, &[]));
        connection.drain(|_, event| {
            let Event::Open(scheme) = event else { panic!() };
            let (index, table) = scheme.table("quotes").unwrap();
            assert_eq!((index, table.size), (0, 15));
            let kinds: Vec<_> = table.fields.iter().map(Field::kind).collect();
            assert_eq!(kinds, [Some(Kind::Signed), Some(Kind::Decimal)]);
        });
    });
}
