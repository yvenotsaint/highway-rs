//! The C functions. Each one only turns pointers into Rust values and calls the session.

use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, CStr};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::server::Session;

const INVALID_CONNECTION: i32 = -4;
const TRADING_SYSTEM: i32 = -8;
const BAD_POINTER: i32 = -17;
const ERROR_TEXT_SIZE: usize = 256;

static NEXT_ID: AtomicI32 = AtomicI32::new(1);
static SESSIONS: Mutex<BTreeMap<i32, Session>> = Mutex::new(BTreeMap::new());

fn sessions() -> MutexGuard<'static, BTreeMap<i32, Session>> {
    SESSIONS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Run `call` on session `id` without holding the lock, so that a slow reply blocks only
/// its own connection.
fn with_session(id: i32, call: impl FnOnce(&mut Session) -> i32) -> i32 {
    let Some(mut session) = sessions().remove(&id) else {
        return INVALID_CONNECTION;
    };
    let code = call(&mut session);
    sessions().insert(id, session);
    code
}

/// # Safety
///
/// `text` is null or a text that ends with a NUL.
unsafe fn copy(text: *const c_char) -> Option<String> {
    if text.is_null() {
        return None;
    }
    // SAFETY: not null, and the caller guarantees the rest.
    let text = unsafe { CStr::from_ptr(text) };
    Some(text.to_string_lossy().into_owned())
}

/// Copy at most 256 bytes to the caller.
///
/// # Safety
///
/// `out` has room for 256 bytes.
unsafe fn write_text(out: *mut c_char, text: String) {
    let mut bytes = text.into_bytes();
    bytes.truncate(ERROR_TEXT_SIZE.saturating_sub(1));
    bytes.push(0);
    // SAFETY: at most 256 bytes, for which the caller has room.
    unsafe { out.cast::<u8>().copy_from(bytes.as_ptr(), bytes.len()) };
}

/// Give the caller the session's reply.
///
/// # Safety
///
/// `out` is null or writable.
unsafe fn give(session: &mut Session, out: *mut *mut u8) {
    if !out.is_null() {
        // SAFETY: not null, and the caller guarantees the rest.
        unsafe { out.write(session.reply.as_mut_ptr()) };
    }
}

/// # Safety
///
/// `params` ends with a NUL and `error` has room for 256 bytes.
#[export_name = "MTEConnect"]
unsafe extern "system" fn connect(params: *const c_char, error: *mut c_char) -> i32 {
    // SAFETY: the caller guarantees it.
    let Some(params) = (unsafe { copy(params) }) else {
        return BAD_POINTER;
    };
    let result = Session::connect(&params).and_then(|session| {
        let mut all = sessions();
        // A login allows one session.
        if all.values().any(|other| other.folder() == session.folder()) {
            return Err((TRADING_SYSTEM, "the user is already connected".into()));
        }
        // ORDERING: only the ids must differ; the lock orders everything else.
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        all.insert(id, session);
        Ok(id)
    });
    match result {
        Ok(id) => id,
        Err((code, text)) => {
            // SAFETY: the caller guarantees it.
            unsafe { write_text(error, text) };
            code
        }
    }
}

#[export_name = "MTEDisconnect"]
extern "system" fn disconnect(id: i32) -> i32 {
    let session = sessions().remove(&id);
    session.map_or(INVALID_CONNECTION, |session| session.disconnect())
}

/// # Safety
///
/// `out` is null or writable.
#[export_name = "MTEStructureEx"]
unsafe extern "system" fn structure(id: i32, _version: i32, out: *mut *mut u8) -> i32 {
    with_session(id, |session| {
        let code = session.structure();
        // SAFETY: the caller guarantees it.
        unsafe { give(session, out) };
        code
    })
}

/// # Safety
///
/// `table` and `params` end with a NUL, and `out` is null or writable.
#[export_name = "MTEOpenTable"]
unsafe extern "system" fn open_table(
    id: i32,
    table: *const c_char,
    params: *const c_char,
    complete: c_int,
    out: *mut *mut u8,
) -> i32 {
    // SAFETY: the caller guarantees it.
    let table = unsafe { copy(table) };
    // SAFETY: the caller guarantees it.
    let params = unsafe { copy(params) };
    let (Some(table), Some(params)) = (table, params) else {
        return BAD_POINTER;
    };
    with_session(id, |session| {
        let code = session.open(table, params, complete != 0);
        // SAFETY: the caller guarantees it.
        unsafe { give(session, out) };
        code
    })
}

/// # Safety
///
/// `name` and `params` end with a NUL, and `error` has room for 256 bytes.
#[export_name = "MTEExecTrans"]
unsafe extern "system" fn transaction(
    id: i32,
    name: *const c_char,
    params: *const c_char,
    error: *mut c_char,
) -> i32 {
    // SAFETY: the caller guarantees it.
    let name = unsafe { copy(name) };
    // SAFETY: the caller guarantees it.
    let params = unsafe { copy(params) };
    let (Some(name), Some(params)) = (name, params) else {
        return BAD_POINTER;
    };
    with_session(id, |session| {
        let (code, text) = session.transaction(&name, &params);
        // SAFETY: the caller guarantees it.
        unsafe { write_text(error, text) };
        code
    })
}

#[export_name = "MTEAddTable"]
extern "system" fn add_table(id: i32, table: i32, reference: i32) -> i32 {
    with_session(id, |session| session.add(table, reference))
}

/// # Safety
///
/// `out` is null or writable.
#[export_name = "MTERefresh"]
unsafe extern "system" fn refresh(id: i32, out: *mut *mut u8) -> i32 {
    with_session(id, |session| {
        let code = session.refresh();
        // SAFETY: the caller guarantees it.
        unsafe { give(session, out) };
        code
    })
}

#[export_name = "MTECloseTable"]
extern "system" fn close_table(id: i32, table: i32) -> i32 {
    with_session(id, |session| session.close(table))
}

#[export_name = "MTEErrorMsgEx"]
extern "system" fn error_text(_code: i32, _language: *const c_char) -> *const c_char {
    c"example error".as_ptr()
}

#[export_name = "MTEGetVersion"]
extern "system" fn version() -> *const c_char {
    c"stand-in 1.0".as_ptr()
}
