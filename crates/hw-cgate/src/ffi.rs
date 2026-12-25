//! Everything `unsafe`: loading the library, calling it, and its callback.
//!
//! The declarations are written for this crate and cover only what it uses. Structures of the
//! library are read through pointers to their first fields, so the rest is not declared.

use std::cell::{Cell, RefCell};
use std::ffi::{c_char, c_void, CString};
use std::marker::PhantomData;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::ptr::{null_mut, NonNull};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};

use libloading::{Library, Symbol};

use crate::error::{Error, INTERNAL, OK, TIMED_OUT};
use crate::event::{Event, ListenerId, Queue, Stored};
use crate::row::{Decimal, Decimals};
use crate::scheme::{Field, Scheme, Table};
use crate::{Processed, State};

type Handle = *mut c_void;
type Callback = unsafe extern "C" fn(Handle, Handle, *const RawMessage, *mut c_void) -> u32;
type OpenFn = unsafe extern "C" fn(Handle, *const c_char) -> u32;
type HandleFn = unsafe extern "C" fn(Handle) -> u32;
type StateFn = unsafe extern "C" fn(Handle, *mut u32) -> u32;
type ListenFn =
    unsafe extern "C" fn(Handle, *const c_char, Callback, *mut c_void, *mut Handle) -> u32;

const MSG_OPEN: u32 = 0x100;
const MSG_CLOSE: u32 = 0x101;
const MSG_STREAM_DATA: u32 = 0x120;
const MSG_BEGIN: u32 = 0x200;
const MSG_COMMIT: u32 = 0x210;
const MSG_ROLLBACK: u32 = 0x220;
const MSG_LIFE_NUMBER: u32 = 0x1110;
const MSG_CLEAR_DELETED: u32 = 0x1111;
const MSG_ONLINE: u32 = 0x1112;
const MSG_REPLICATION_STATE: u32 = 0x1115;

/// The flag of a life number that leaves the rows valid.
const KEEP_ROWS: u32 = 1;
const BINARY_SCHEME: u32 = 1;

// Beyond these a structure is taken for damaged, so a wrong pointer or count cannot make us
// read without end.
const MAX_TABLES: usize = 4096;
const MAX_FIELDS: usize = 4096;
const MAX_NAME: usize = 256;
const MAX_ROW: usize = 1 << 20;
const MAX_STATE: usize = 1 << 16;

/// More than any decimal field takes.
const DECIMAL_BUFFER: usize = 64;

// INVARIANT: matches the start of every message of the library. `data` is null or points to
// `data_size` bytes that are valid during the callback.
#[repr(C)]
#[derive(Clone, Copy)]
struct RawMessage {
    kind: u32,
    data_size: usize,
    data: *const c_void,
    owner_id: i64,
}

// INVARIANT: matches the start of a message of kind `MSG_STREAM_DATA`. `nulls` is null or
// points to `null_count` bytes that are valid during the callback.
#[repr(C)]
#[derive(Clone, Copy)]
struct RawStreamData {
    message: RawMessage,
    table_index: usize,
    table_id: u32,
    table_name: *const c_char,
    revision: i64,
    null_count: usize,
    nulls: *const u8,
}

// INVARIANT: matches the start of the library's scheme description.
#[repr(C)]
#[derive(Clone, Copy)]
struct RawScheme {
    kind: u32,
    features: u32,
    table_count: usize,
    first_table: *const RawTable,
}

// INVARIANT: matches the start of the library's table description, a linked list.
#[repr(C)]
#[derive(Clone, Copy)]
struct RawTable {
    next: *const RawTable,
    size: usize,
    field_count: usize,
    first_field: *const RawField,
    id: u32,
    name: *const c_char,
}

// INVARIANT: matches the start of the library's field description, a linked list.
#[repr(C)]
#[derive(Clone, Copy)]
struct RawField {
    next: *const RawField,
    id: u32,
    name: *const c_char,
    description: *const c_char,
    type_code: *const c_char,
    size: usize,
    offset: usize,
}

// INVARIANT: every field is the library's function of that name, with this signature, and
// stays loaded for the rest of the process.
#[derive(Clone, Copy)]
struct Api {
    env_open: unsafe extern "C" fn(*const c_char) -> u32,
    env_close: unsafe extern "C" fn() -> u32,
    conn_new: unsafe extern "C" fn(*const c_char, *mut Handle) -> u32,
    conn_open: OpenFn,
    conn_close: HandleFn,
    conn_destroy: HandleFn,
    conn_getstate: StateFn,
    conn_process: unsafe extern "C" fn(Handle, u32, *mut c_void) -> u32,
    lsn_new: ListenFn,
    lsn_open: OpenFn,
    lsn_close: HandleFn,
    lsn_destroy: HandleFn,
    lsn_getstate: StateFn,
    lsn_getscheme: unsafe extern "C" fn(Handle, *mut *const RawScheme) -> u32,
    bcd_get: unsafe extern "C" fn(*const c_void, *mut i64, *mut i8) -> u32,
}

/// The function `name` of the library.
///
/// # Safety
///
/// `T` must be the type of that function.
unsafe fn symbol<T: Copy>(library: &'static Library, name: &'static str) -> Result<T, Error> {
    // SAFETY: `T` is the type of the function by this function's contract.
    let found: Result<Symbol<'_, T>, _> = unsafe { library.get(name.as_bytes()) };
    match found {
        Ok(function) => Ok(*function),
        Err(source) => Err(Error::Symbol { name, source }),
    }
}

macro_rules! function {
    ($library:expr, $name:literal) => {
        // SAFETY: the field of `Api` this goes to has the signature of the function `$name`.
        unsafe { symbol($library, $name) }?
    };
}

impl Api {
    fn load(path: &Path) -> Result<Self, Error> {
        // SAFETY: loading runs the library's start-up code. The path comes from the operator,
        // who vouches for the library.
        let loaded = unsafe { Library::new(path) };
        let library = loaded.map_err(|source| Error::Load {
            path: path.into(),
            source,
        })?;
        // Never unloaded: the library may have threads that outlive its environment.
        let library: &'static Library = Box::leak(Box::new(library));
        Ok(Self {
            env_open: function!(library, "cg_env_open"),
            env_close: function!(library, "cg_env_close"),
            conn_new: function!(library, "cg_conn_new"),
            conn_open: function!(library, "cg_conn_open"),
            conn_close: function!(library, "cg_conn_close"),
            conn_destroy: function!(library, "cg_conn_destroy"),
            conn_getstate: function!(library, "cg_conn_getstate"),
            conn_process: function!(library, "cg_conn_process"),
            lsn_new: function!(library, "cg_lsn_new"),
            lsn_open: function!(library, "cg_lsn_open"),
            lsn_close: function!(library, "cg_lsn_close"),
            lsn_destroy: function!(library, "cg_lsn_destroy"),
            lsn_getstate: function!(library, "cg_lsn_getstate"),
            lsn_getscheme: function!(library, "cg_lsn_getscheme"),
            bcd_get: function!(library, "cg_bcd_get"),
        })
    }
}

fn check(function: &'static str, code: u32) -> Result<(), Error> {
    if code == OK {
        Ok(())
    } else {
        Err(Error::Call { function, code })
    }
}

fn c_string(function: &'static str, settings: &str) -> Result<CString, Error> {
    CString::new(settings).map_err(|_| Error::Settings { function })
}

fn state(function: &'static str, code: u32, raw: u32) -> Result<State, Error> {
    check(function, code)?;
    match raw {
        0 => Ok(State::Closed),
        1 => Ok(State::Error),
        2 => Ok(State::Opening),
        3 => Ok(State::Active),
        unknown => Err(Error::UnknownState(unknown)),
    }
}

/// Whether this process has an open environment. The library allows one.
static IN_USE: AtomicBool = AtomicBool::new(false);

/// The library, loaded and initialised. Closed when the last connection is gone.
// `PhantomData` keeps the type on the thread that opened it.
// INVARIANT: the library's environment is open, by this value alone, until `Drop`.
pub struct Environment {
    api: Api,
    one_thread: PhantomData<*mut ()>,
}

impl std::fmt::Debug for Environment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Environment").finish_non_exhaustive()
    }
}

impl Environment {
    /// Load the library at `library` and open its environment with `settings`.
    ///
    /// # Errors
    ///
    /// If the library cannot be loaded, lacks a function or refuses the settings, or if this
    /// process already has an open environment.
    pub fn open(library: &Path, settings: &str) -> Result<Rc<Self>, Error> {
        Self::with_api(Api::load(library)?, settings)
    }

    fn with_api(api: Api, settings: &str) -> Result<Rc<Self>, Error> {
        let settings = c_string("cg_env_open", settings)?;
        if IN_USE.swap(true, Ordering::AcqRel) {
            return Err(Error::EnvironmentInUse);
        }
        // SAFETY: a valid C string, and no environment is open (`IN_USE`).
        let code = unsafe { (api.env_open)(settings.as_ptr()) };
        if let Err(error) = check("cg_env_open", code) {
            IN_USE.store(false, Ordering::Release);
            return Err(error);
        }
        Ok(Rc::new(Self {
            api,
            one_thread: PhantomData,
        }))
    }

    /// A connection with `settings`, not yet open.
    ///
    /// # Errors
    ///
    /// If the library refuses the settings.
    pub fn connect(self: &Rc<Self>, settings: &str) -> Result<Connection, Error> {
        const FUNCTION: &str = "cg_conn_new";
        let settings = c_string(FUNCTION, settings)?;
        let mut raw: Handle = null_mut();
        // SAFETY: a valid C string and a valid place for the handle; the environment is open.
        let code = unsafe { (self.api.conn_new)(settings.as_ptr(), &raw mut raw) };
        check(FUNCTION, code)?;
        let raw = NonNull::new(raw).ok_or(Error::NullHandle { function: FUNCTION })?;
        Ok(Connection {
            handle: Rc::new(ConnectionHandle {
                raw,
                environment: Rc::clone(self),
            }),
            inbox: Rc::default(),
        })
    }
}

impl Drop for Environment {
    fn drop(&mut self) {
        // SAFETY: this value opened the environment, and every connection has been destroyed,
        // because each holds an `Rc` of this value.
        unsafe { (self.api.env_close)() };
        IN_USE.store(false, Ordering::Release);
    }
}

impl Decimals for Environment {
    fn decimal(&self, bytes: &[u8]) -> Option<Decimal> {
        // The library finds the length in the first bytes. The zeros behind a damaged field
        // keep it from reading beyond the buffer.
        let mut buffer = [0_u8; DECIMAL_BUFFER];
        buffer.get_mut(..bytes.len())?.copy_from_slice(bytes);
        let mut mantissa = 0;
        let mut scale = 0;
        // SAFETY: the buffer is larger than any packed decimal, and both results are valid
        // places.
        let code = unsafe {
            (self.api.bcd_get)(buffer.as_ptr().cast(), &raw mut mantissa, &raw mut scale)
        };
        let scale = u8::try_from(scale).ok()?;
        (code == OK).then_some(Decimal { mantissa, scale })
    }
}

// `Drop` runs after every listener is gone, because each holds an `Rc` of this value.
// INVARIANT: `raw` came from `cg_conn_new` and is destroyed only by `Drop`.
struct ConnectionHandle {
    raw: NonNull<c_void>,
    environment: Rc<Environment>,
}

impl ConnectionHandle {
    fn api(&self) -> &Api {
        &self.environment.api
    }
}

impl Drop for ConnectionHandle {
    fn drop(&mut self) {
        // SAFETY: the handle is alive. Closing a closed connection is only an error code.
        unsafe { (self.api().conn_close)(self.raw.as_ptr()) };
        // SAFETY: the handle is alive, has no listeners any more and is not used again.
        unsafe { (self.api().conn_destroy)(self.raw.as_ptr()) };
    }
}

/// What the callbacks of one connection have received.
// INVARIANT: `queue` is never borrowed while a function of the library runs, because a
// callback borrows it.
#[derive(Default)]
struct Inbox {
    queue: RefCell<Queue>,
    /// The listener whose callback panicked.
    panicked: Cell<Option<ListenerId>>,
}

/// A connection to the exchange's router program.
// INVARIANT: `handle` is alive; see `ConnectionHandle`.
pub struct Connection {
    handle: Rc<ConnectionHandle>,
    inbox: Rc<Inbox>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection").finish_non_exhaustive()
    }
}

impl Connection {
    fn raw(&self) -> Handle {
        self.handle.raw.as_ptr()
    }

    /// Start to open. Whether it worked shows in [`Connection::state`] later.
    ///
    /// # Errors
    ///
    /// If the library refuses.
    pub fn open(&self, settings: &str) -> Result<(), Error> {
        let settings = c_string("cg_conn_open", settings)?;
        // SAFETY: the handle is alive and the settings are a valid C string.
        let code = unsafe { (self.handle.api().conn_open)(self.raw(), settings.as_ptr()) };
        check("cg_conn_open", code)
    }

    /// # Errors
    ///
    /// If the library refuses, for example because the connection is not open.
    pub fn close(&self) -> Result<(), Error> {
        // SAFETY: the handle is alive.
        let code = unsafe { (self.handle.api().conn_close)(self.raw()) };
        check("cg_conn_close", code)
    }

    /// # Errors
    ///
    /// If the library cannot tell.
    pub fn state(&self) -> Result<State, Error> {
        let mut raw = 0;
        // SAFETY: the handle is alive and `raw` is a valid place.
        let code = unsafe { (self.handle.api().conn_getstate)(self.raw(), &raw mut raw) };
        state("cg_conn_getstate", code, raw)
    }

    /// Let the library work for up to `timeout_ms`. What it received is then ready for
    /// [`Connection::drain`].
    ///
    /// # Errors
    ///
    /// If the connection is no longer usable.
    pub fn process(&self, timeout_ms: u32) -> Result<Processed, Error> {
        // SAFETY: the handle is alive, the last argument must be null, and no borrow of the
        // inbox is held here.
        let code = unsafe { (self.handle.api().conn_process)(self.raw(), timeout_ms, null_mut()) };
        if code == TIMED_OUT {
            return Ok(Processed::Idle);
        }
        check("cg_conn_process", code)?;
        Ok(Processed::Handled)
    }

    /// Pass on, in order, what the listeners have received since the last call.
    ///
    /// `handle` may open and close listeners. What they receive meanwhile comes with the next
    /// call.
    pub fn drain(&mut self, handle: impl FnMut(ListenerId, Event<'_>)) {
        let mut handle = handle;
        // Taken out, so that nothing is borrowed while `handle` runs.
        let mut queue = self.inbox.queue.take();
        queue.for_each(&*self.handle.environment, &mut handle);
        queue.clear();
        let mut current = self.inbox.queue.borrow_mut();
        if current.is_empty() {
            // Keep the memory for the next round.
            *current = queue;
        }
        drop(current);
        if let Some(listener) = self.inbox.panicked.take() {
            handle(listener, Event::Fault("the message handler failed"));
        }
    }

    /// A listener for the stream in `settings`, not yet open.
    ///
    /// # Errors
    ///
    /// If the library refuses the settings.
    pub fn listen(&self, id: ListenerId, settings: &str) -> Result<Listener, Error> {
        const FUNCTION: &str = "cg_lsn_new";
        let settings = c_string(FUNCTION, settings)?;
        let context = Box::into_raw(Box::new(Context {
            id,
            get_scheme: self.handle.api().lsn_getscheme,
            scheme: RefCell::default(),
            inbox: Rc::clone(&self.inbox),
        }));
        let mut raw: Handle = null_mut();
        // SAFETY: the connection is alive, the settings are a valid C string, `on_message`
        // has the callback's signature, and `context` stays alive until the listener is
        // destroyed.
        let code = unsafe {
            (self.handle.api().lsn_new)(
                self.raw(),
                settings.as_ptr(),
                on_message,
                context.cast(),
                &raw mut raw,
            )
        };
        let created = check(FUNCTION, code)
            .and_then(|()| NonNull::new(raw).ok_or(Error::NullHandle { function: FUNCTION }));
        match created {
            Ok(listener) => Ok(Listener {
                raw: listener,
                context,
                connection: Rc::clone(&self.handle),
            }),
            Err(error) => {
                // SAFETY: `context` came from `Box::into_raw` above, and there is no listener
                // that could use it.
                drop(unsafe { Box::from_raw(context) });
                Err(error)
            }
        }
    }
}

/// A subscription to one stream.
// `raw` came from `cg_lsn_new` and `context` from `Box::into_raw`.
// INVARIANT: both pointers live until `Drop`, and the connection lives longer.
pub struct Listener {
    raw: NonNull<c_void>,
    context: *mut Context,
    connection: Rc<ConnectionHandle>,
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Listener").finish_non_exhaustive()
    }
}

impl Listener {
    /// Start to open. [`Event::Open`] follows if it worked.
    ///
    /// # Errors
    ///
    /// If the library refuses.
    pub fn open(&self, settings: &str) -> Result<(), Error> {
        let settings = c_string("cg_lsn_open", settings)?;
        let function = self.connection.api().lsn_open;
        // SAFETY: the handle is alive and the settings are a valid C string.
        let code = unsafe { function(self.raw.as_ptr(), settings.as_ptr()) };
        check("cg_lsn_open", code)
    }

    /// # Errors
    ///
    /// If the library refuses, for example because the listener is not open.
    pub fn close(&self) -> Result<(), Error> {
        // SAFETY: the handle is alive.
        let code = unsafe { (self.connection.api().lsn_close)(self.raw.as_ptr()) };
        check("cg_lsn_close", code)
    }

    /// # Errors
    ///
    /// If the library cannot tell.
    pub fn state(&self) -> Result<State, Error> {
        let mut raw = 0;
        let function = self.connection.api().lsn_getstate;
        // SAFETY: the handle is alive and `raw` is a valid place.
        let code = unsafe { function(self.raw.as_ptr(), &raw mut raw) };
        state("cg_lsn_getstate", code, raw)
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let api = self.connection.api();
        // SAFETY: the handle is alive. Closing a closed listener is only an error code.
        unsafe { (api.lsn_close)(self.raw.as_ptr()) };
        // SAFETY: the handle is alive and not used again.
        let code = unsafe { (api.lsn_destroy)(self.raw.as_ptr()) };
        // If the library did not destroy it, a callback may still come. Then the context is
        // left alone; that costs a few bytes.
        if code == OK {
            // SAFETY: `context` came from `Box::into_raw`, and with the listener gone nothing
            // else points to it.
            drop(unsafe { Box::from_raw(self.context) });
        }
    }
}

/// What the callback of one listener needs.
// The callback uses it only through `&`, and only on the thread that owns the connection.
// INVARIANT: lives from before `cg_lsn_new` until after `cg_lsn_destroy`.
struct Context {
    id: ListenerId,
    get_scheme: unsafe extern "C" fn(Handle, *mut *const RawScheme) -> u32,
    scheme: RefCell<Option<Rc<Scheme>>>,
    inbox: Rc<Inbox>,
}

/// Called by the library, from within `cg_conn_process` and the open and close functions.
///
/// # Safety
///
/// `message` must be null or a message of the library that is valid during the call, and
/// `context` the pointer that was given to `cg_lsn_new` with this function.
unsafe extern "C" fn on_message(
    _connection: Handle,
    listener: Handle,
    message: *const RawMessage,
    context: *mut c_void,
) -> u32 {
    // SAFETY: a context stays alive as long as its listener, and is only used through `&`.
    let Some(context) = (unsafe { context.cast::<Context>().as_ref() }) else {
        return INTERNAL;
    };
    let received = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: the contract of this function.
        let stored = unsafe { context.read(listener, message) };
        if let Some(stored) = stored.unwrap_or_else(|reason| Some(Stored::Fault(reason.into()))) {
            context.inbox.queue.borrow_mut().push(context.id, stored);
        }
    }));
    if received.is_err() {
        context.inbox.panicked.set(Some(context.id));
        return INTERNAL;
    }
    OK
}

impl Context {
    /// Copy a message. `None` for one that is of no use here.
    ///
    /// # Safety
    ///
    /// `message` must be null or a valid message of the library.
    unsafe fn read(
        &self,
        listener: Handle,
        message: *const RawMessage,
    ) -> Result<Option<Stored>, &'static str> {
        // SAFETY: null or valid by the contract; every message starts with this structure.
        let header = unsafe { copy(message) }.ok_or("a message without a header")?;
        let stored = match header.kind {
            MSG_OPEN => {
                // SAFETY: the library passed its own listener, which is open now.
                let scheme = Rc::new(unsafe { read_scheme(self.get_scheme, listener) }?);
                self.scheme.replace(Some(Rc::clone(&scheme)));
                Stored::Open(scheme)
            }
            MSG_CLOSE => {
                self.scheme.replace(None);
                // SAFETY: `header` is of a valid message.
                let reason = unsafe { body(&header, 4) }.and_then(|bytes| le_u32(bytes, 0));
                Stored::Close(reason.unwrap_or(0))
            }
            MSG_BEGIN => Stored::Begin,
            MSG_COMMIT => Stored::Commit,
            MSG_ROLLBACK => Stored::Rollback,
            MSG_ONLINE => Stored::Online,
            // SAFETY: a message of this kind starts with `RawStreamData`.
            MSG_STREAM_DATA => unsafe { self.read_row(message.cast()) }?,
            MSG_LIFE_NUMBER | MSG_CLEAR_DELETED | MSG_REPLICATION_STATE => {
                // SAFETY: `header` is of a valid message.
                let bytes = unsafe { body(&header, MAX_STATE) };
                self.read_control(header.kind, bytes.ok_or("a control message without data")?)?
            }
            _ => return Ok(None),
        };
        Ok(Some(stored))
    }

    /// # Safety
    ///
    /// `message` must be null or a valid message of kind `MSG_STREAM_DATA`.
    unsafe fn read_row(&self, message: *const RawStreamData) -> Result<Stored, &'static str> {
        // SAFETY: the contract of this function.
        let row = unsafe { copy(message) }.ok_or("a row without a header")?;
        let scheme = self.scheme.borrow().clone();
        let scheme = scheme.ok_or("a row before the stream was open")?;
        let table = scheme.tables.get(row.table_index);
        let table = table.ok_or("a row of an unknown table")?;
        // SAFETY: part of a valid message.
        let bytes = unsafe { body(&row.message, MAX_ROW) }.ok_or("a row without data")?;
        if bytes.len() < table.size {
            return Err("a row shorter than its table's rows");
        }
        // SAFETY: `nulls` is null or points to `null_count` bytes during the callback.
        let nulls = unsafe { slice(row.nulls, row.null_count, MAX_FIELDS) };
        let nulls = nulls.ok_or("a row with damaged NULL marks")?;
        if !nulls.is_empty() && nulls.len() < table.fields.len() {
            return Err("a row with too few NULL marks");
        }
        let mut queue = self.inbox.queue.borrow_mut();
        let nulls = queue.store(nulls);
        let body = queue.store(bytes);
        Ok(Stored::Row {
            scheme,
            table: row.table_index,
            revision: row.revision,
            nulls,
            body,
        })
    }

    fn read_control(&self, kind: u32, bytes: &[u8]) -> Result<Stored, &'static str> {
        match kind {
            MSG_LIFE_NUMBER => {
                let number = le_u32(bytes, 0).ok_or("a short life number message")?;
                let flags = le_u32(bytes, 4).ok_or("a short life number message")?;
                Ok(Stored::LifeNumber {
                    number,
                    // A flag we do not know could mean anything, so the rows count as void.
                    keep_rows: flags == KEEP_ROWS,
                })
            }
            MSG_CLEAR_DELETED => {
                let table = le_u32(bytes, 0).and_then(|index| usize::try_from(index).ok());
                let table = table.ok_or("a short clear message")?;
                let revision: Option<[u8; 8]> =
                    bytes.get(4..12).and_then(|bytes| bytes.try_into().ok());
                let revision = i64::from_le_bytes(revision.ok_or("a short clear message")?);
                let scheme = self.scheme.borrow();
                if scheme.as_ref().is_some_and(|s| table >= s.tables.len()) {
                    return Err("a clear message for an unknown table");
                }
                Ok(Stored::ClearDeleted { table, revision })
            }
            _ => {
                let text = bytes.split(|byte| *byte == 0).next().unwrap_or_default();
                let state = std::str::from_utf8(text)
                    .ok()
                    .filter(|text| !text.is_empty());
                let state = state.ok_or("an unreadable replication state")?;
                Ok(Stored::ReplicationState(state.into()))
            }
        }
    }
}

fn le_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let bytes = bytes.get(offset..)?.get(..4)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

/// Copy what `pointer` points to. `None` if it is null or not aligned.
///
/// # Safety
///
/// Otherwise it must point to a valid `T`.
unsafe fn copy<T: Copy>(pointer: *const T) -> Option<T> {
    if pointer.is_null() || !pointer.is_aligned() {
        return None;
    }
    // SAFETY: not null and aligned (checked), and valid by the contract.
    Some(unsafe { pointer.read() })
}

/// The bytes at `start`. `None` if there are more than `max` or the pointer is null.
///
/// # Safety
///
/// If not null, `start` must point to `len` bytes that do not change for `'a`.
unsafe fn slice<'a>(start: *const u8, len: usize, max: usize) -> Option<&'a [u8]> {
    if len == 0 {
        return Some(&[]);
    }
    if start.is_null() || len > max {
        return None;
    }
    // SAFETY: not null, bounded (checked) and valid by the contract; bytes need no alignment.
    Some(unsafe { std::slice::from_raw_parts(start, len) })
}

/// The data of a message.
///
/// # Safety
///
/// `message` must come from a valid message, and `'a` must end with the callback.
unsafe fn body<'a>(message: &RawMessage, max: usize) -> Option<&'a [u8]> {
    // SAFETY: a valid message has `data_size` bytes at `data` during the callback.
    unsafe { slice(message.data.cast(), message.data_size, max) }
}

/// Copy a C string of up to `MAX_NAME` bytes.
///
/// # Safety
///
/// `start` must be null or point to a NUL-terminated string.
unsafe fn text(start: *const c_char) -> Option<String> {
    let mut bytes = Vec::new();
    while bytes.len() < MAX_NAME {
        let next = start.cast::<u8>().wrapping_add(bytes.len());
        // SAFETY: null, or within the string: no byte before was its NUL.
        match unsafe { copy(next) }? {
            0 => return String::from_utf8(bytes).ok(),
            byte => bytes.push(byte),
        }
    }
    None
}

/// Copy the scheme of an open listener.
///
/// # Safety
///
/// `get_scheme` must be the library's function and `listener` one of its open listeners.
unsafe fn read_scheme(
    get_scheme: unsafe extern "C" fn(Handle, *mut *const RawScheme) -> u32,
    listener: Handle,
) -> Result<Scheme, &'static str> {
    let mut raw = std::ptr::null();
    // SAFETY: the contract of this function, and `raw` is a valid place.
    if unsafe { get_scheme(listener, &raw mut raw) } != OK {
        return Err("the library gives no scheme");
    }
    // SAFETY: null or the library's description, which lives as long as the listener is open.
    let scheme = unsafe { copy(raw) }.ok_or("the library gives no scheme")?;
    if scheme.kind != BINARY_SCHEME || scheme.table_count > MAX_TABLES {
        return Err("a scheme of an unknown kind");
    }
    let mut tables = Vec::with_capacity(scheme.table_count);
    let mut next = scheme.first_table;
    for _ in 0..scheme.table_count {
        // SAFETY: the list has `table_count` entries.
        let table = unsafe { copy(next) }.ok_or("a scheme with a missing table")?;
        next = table.next;
        // SAFETY: an entry of the library's list.
        tables.push(unsafe { read_table(&table) }?);
    }
    Ok(Scheme { tables })
}

/// # Safety
///
/// `table` must be a valid table description of the library.
unsafe fn read_table(table: &RawTable) -> Result<Table, &'static str> {
    if table.field_count > MAX_FIELDS || table.size > MAX_ROW {
        return Err("a scheme with a table that is too large");
    }
    // SAFETY: the name is null or a C string.
    let name = unsafe { text(table.name) }.ok_or("a scheme with a table without a name")?;
    let mut fields = Vec::with_capacity(table.field_count);
    let mut next = table.first_field;
    for index in 0..table.field_count {
        // SAFETY: the list has `field_count` entries.
        let field = unsafe { copy(next) }.ok_or("a scheme with a missing field")?;
        next = field.next;
        let end = field.offset.checked_add(field.size);
        if end.is_none_or(|end| end > table.size) {
            return Err("a scheme with a field outside its table");
        }
        // SAFETY: the name is null or a C string.
        let field_name = unsafe { text(field.name) };
        // SAFETY: the type is null or a C string.
        let type_code = unsafe { text(field.type_code) };
        fields.push(Field {
            name: field_name.ok_or("a scheme with a field without a name")?,
            type_code: type_code.ok_or("a scheme with a field without a type")?,
            index,
            offset: field.offset,
            size: field.size,
        });
    }
    Ok(Table {
        name,
        size: table.size,
        fields,
    })
}

#[cfg(test)]
mod tests;
