//! C ABI (`cdylib`) over `hw-client` for C++, .NET 8 (P/Invoke), and Excel RTD (`=hwGet`).
//!
//! Handles may be used from several threads at once, except that `hw_disconnect` must be the
//! last use. While one call waits for the server, other calls on that handle wait their turn.

// CR-RUST-STD lock: zero findings, so production code may never regress. Kept here
// rather than in Cargo.toml because that table would bind the test targets too.
// `unsafe` is allowed only in the modules listed in `.unsafe-allowlist`.
#![deny(
    static_mut_refs,
    unreachable_pub,
    unsafe_op_in_unsafe_fn,
    clippy::missing_safety_doc
)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::as_conversions,
        clippy::await_holding_lock,
        clippy::cognitive_complexity,
        clippy::else_if_without_else,
        clippy::expect_used,
        clippy::float_cmp,
        clippy::host_endian_bytes,
        clippy::indexing_slicing,
        clippy::iter_over_hash_type,
        clippy::large_futures,
        clippy::large_stack_arrays,
        clippy::let_underscore_future,
        clippy::let_underscore_must_use,
        clippy::mem_forget,
        clippy::multiple_unsafe_ops_per_block,
        clippy::panic,
        clippy::shadow_unrelated,
        clippy::todo,
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::undocumented_unsafe_blocks,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::wildcard_imports,
    )
)]

use std::ffi::{c_char, c_int, c_void, CStr};
use std::io::ErrorKind;
use std::ptr;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use hw_client::{ClientError, HighwayClient};
use hw_proto::ServerMsg;
use hw_types::keys::{all_keys_mask, lookup_key};

/// How long `hw_poll_next` waits for the server to send something. It is short because the poll holds the handle's lock,
/// which Excel's UI thread needs for `hw_subscribe` and `hw_get_book_field`.
const POLL_TIMEOUT: Duration = Duration::from_millis(50);

/// Thread-safe opaque client handle returned by `hw_connect`.
// Only `hw_disconnect` frees a handle. Until then only shared references to it exist.
// INVARIANT: every handle comes from `Box::into_raw` in `hw_connect`.
pub struct HwClientHandle {
    /// Held while waiting for `inner`, so that callers take turns. Without it, a thread that
    /// polls in a loop takes `inner` again before a waiting thread wakes up.
    turn: Mutex<()>,
    inner: Mutex<HighwayClient>,
}

/// C callers share a handle between threads without the compiler checking it.
const _: () = {
    const fn assert_shareable<T: Send + Sync>() {}
    assert_shareable::<HwClientHandle>();
};

/// Callback invoked for each `(key_id, value)` pair in a received `KvBatch`.
pub type HwKvCallback =
    extern "C" fn(user_data: *mut c_void, inst_id: u32, seq: u64, key_id: u16, value: i64);

/// Borrow a C string. `None` if it is null or not UTF-8.
///
/// # Safety
///
/// `text` must be null or point to a NUL-terminated string that stays valid and unchanged
/// for `'a`.
unsafe fn read_text<'a>(text: *const c_char) -> Option<&'a str> {
    if text.is_null() {
        return None;
    }
    // SAFETY: not null, so the caller guarantees a terminated string that is valid for `'a`.
    let text = unsafe { CStr::from_ptr(text) };
    text.to_str().ok()
}

/// Lock a handle's client. `None` if the handle is null.
///
/// # Safety
///
/// `handle` must be null or come from `hw_connect`, and must not be freed during `'a`.
unsafe fn lock_client<'a>(handle: *const HwClientHandle) -> Option<MutexGuard<'a, HighwayClient>> {
    // SAFETY: a non-null handle points to a live `HwClientHandle`, by the caller's guarantee,
    // and is only ever shared, by the type's invariant.
    let handle = unsafe { handle.as_ref() }?;
    let _turn = handle.turn.lock().ok()?;
    handle.inner.lock().ok()
}

/// Look up a canonical `KeyId` by ASCII name (e.g. `"BID"`, `"OFFER"`).
/// Returns `-1` if unknown or null.
///
/// # Safety
///
/// `name` must be null or point to a NUL-terminated string that nothing changes during the call.
#[no_mangle]
pub unsafe extern "C" fn hw_lookup_key(name: *const c_char) -> c_int {
    // SAFETY: the caller guarantees a valid string for the length of this call.
    let name = unsafe { read_text(name) };
    name.and_then(lookup_key).map_or(-1, c_int::from)
}

/// Connect and authenticate to `hw-core` at `addr` (e.g. `"127.0.0.1:7400"`).
/// Returns NULL on error.
///
/// # Safety
///
/// `addr`, `token` and `client_name` must each be null or point to a NUL-terminated string
/// that nothing changes during the call.
#[no_mangle]
pub unsafe extern "C" fn hw_connect(
    addr: *const c_char,
    token: *const c_char,
    client_name: *const c_char,
) -> *mut HwClientHandle {
    // SAFETY: the caller guarantees a valid string for the length of this call.
    let addr = unsafe { read_text(addr) };
    // SAFETY: as for `addr`.
    let token = unsafe { read_text(token) };
    // SAFETY: as for `addr`.
    let client_name = unsafe { read_text(client_name) };
    let (Some(addr), Some(token), Some(client_name)) = (addr, token, client_name) else {
        return ptr::null_mut();
    };
    let Ok(client) = HighwayClient::connect(addr, token, client_name) else {
        return ptr::null_mut();
    };
    // Fails only on a closed connection, which never makes a poll wait.
    drop(client.set_read_timeout(Some(POLL_TIMEOUT)));
    // CANCEL-SAFE: the client keeps the bytes it read before a timeout.
    Box::into_raw(Box::new(HwClientHandle {
        turn: Mutex::new(()),
        inner: Mutex::new(client),
    }))
}

/// Close and free a client handle.
///
/// # Safety
///
/// `handle` must be null or come from `hw_connect`. No other call may be using it, and it must
/// not be used again. A callback of `hw_poll_next` may close the handle it was called for, if
/// no other thread is using it.
#[no_mangle]
pub unsafe extern "C" fn hw_disconnect(handle: *mut HwClientHandle) {
    if !handle.is_null() {
        // SAFETY: `hw_connect` made it with `Box::into_raw`, and the caller guarantees that this
        // is its last use.
        drop(unsafe { Box::from_raw(handle) });
    }
}

/// Subscribe to `pattern` (`EXCHANGE.BOARD.SYMBOL`, `MOEX.TQBR.*`, or `*`) with a
/// 128-bit key mask (`mask_lo`, `mask_hi`; pass `0, 0` for all keys) and `throttle_ms`.
/// Returns resolved instrument count (>= 0) or `-1` on error. Instruments that are registered
/// later and match `pattern` are covered too, and not counted.
///
/// # Safety
///
/// `handle` must be null or come from `hw_connect`, and must not be closed during the call.
/// `pattern` must be null or point to a NUL-terminated string that nothing changes during the
/// call.
#[no_mangle]
pub unsafe extern "C" fn hw_subscribe(
    handle: *mut HwClientHandle,
    pattern: *const c_char,
    mask_lo: u64,
    mask_hi: u64,
    throttle_ms: u32,
) -> c_int {
    // SAFETY: the caller guarantees a valid string for the length of this call.
    let Some(pattern) = (unsafe { read_text(pattern) }) else {
        return -1;
    };
    // SAFETY: the caller guarantees a live handle for the length of this call.
    let Some(mut client) = (unsafe { lock_client(handle) }) else {
        return -1;
    };
    let mask = match (u128::from(mask_hi) << 64) | u128::from(mask_lo) {
        0 => all_keys_mask(),
        mask => mask,
    };
    client
        .subscribe(pattern, mask, throttle_ms)
        .map_or(-1, |ack| {
            c_int::try_from(ack.resolved_count).unwrap_or(c_int::MAX)
        })
}

/// Poll the next message from the socket and dispatch `KvBatch` pairs to `cb`.
/// Returns `1` on KV frame, `2` on OrderBook update (`BookSnap`/`BookDelta`),
/// `0` on other frames, `-1` on disconnect/error.
///
/// `cb` runs on the calling thread, without the handle's lock, so it may use the handle.
///
/// # Safety
///
/// `handle` must be null or come from `hw_connect`, and only `cb` may close it during the call.
/// `cb` must be null or a function of type `HwKvCallback` that accepts `user_data`.
#[no_mangle]
pub unsafe extern "C" fn hw_poll_next(
    handle: *mut HwClientHandle,
    cb: Option<HwKvCallback>,
    user_data: *mut c_void,
) -> c_int {
    // Unlock before `cb` runs: it may use the handle, or close it.
    let event = {
        // SAFETY: the caller guarantees a live handle until `cb` runs.
        let Some(mut client) = (unsafe { lock_client(handle) }) else {
            return -1;
        };
        client.next_event()
    };
    match event {
        Ok(ServerMsg::KvBatch {
            inst, seq, pairs, ..
        }) => {
            if let Some(cb) = cb {
                for (key, value) in pairs {
                    cb(user_data, inst, seq, key, value);
                }
            }
            1
        }
        Ok(ServerMsg::BookSnap { .. } | ServerMsg::BookDelta { .. }) => 2,
        Ok(_) => 0,
        Err(ClientError::Io(e))
            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
        {
            0
        }
        Err(_) => -1,
    }
}

/// Read a level-addressed field from the client's local OrderBook cache, supporting
/// `"OB.MOEX.TQBR.LKOH"` / `"OB20.MOEX.TQBR.LKOH"` / `"MOEX.TQBR.LKOH"` and fields
/// `"BID_PX_1..50"`, `"BID_QTY_1..50"`, `"BID_CNT_1..50"`, `"ASK_PX_1..50"`,
/// `"ASK_QTY_1..50"`, `"ASK_CNT_1..50"`, `"DECIMALS"`, `"BID_LEVELS"`, `"ASK_LEVELS"`.
/// Returns `1` if populated (writing `*out_val`), `0` if not present, `-1` on invalid args.
///
/// # Safety
///
/// `handle` must be null or come from `hw_connect`, and must not be closed during the call.
/// `path` and `field` must each be null or point to a NUL-terminated string that nothing changes
/// during the call. `out_val` must be null or valid for writing an aligned `int64_t`.
#[no_mangle]
pub unsafe extern "C" fn hw_get_book_field(
    handle: *mut HwClientHandle,
    path: *const c_char,
    field: *const c_char,
    out_val: *mut i64,
) -> c_int {
    // SAFETY: the caller guarantees a valid string for the length of this call.
    let path = unsafe { read_text(path) };
    // SAFETY: as for `path`.
    let field = unsafe { read_text(field) };
    let (Some(path), Some(field), false) = (path, field, out_val.is_null()) else {
        return -1;
    };
    // SAFETY: the caller guarantees a live handle for the length of this call.
    let Some(client) = (unsafe { lock_client(handle) }) else {
        return -1;
    };
    let Some(value) = client.get_book_field(path, field) else {
        return 0;
    };
    // SAFETY: not null, so the caller guarantees that it is aligned and valid for writing.
    unsafe { out_val.write(value) };
    1
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    #[test]
    fn c_abi_lookup_key_works() {
        let bid = CString::new("BID").unwrap();
        let ask = CString::new("ASK").unwrap();
        let bad = CString::new("NO_SUCH_KEY").unwrap();
        unsafe {
            assert_eq!(hw_lookup_key(bid.as_ptr()), 0);
            assert_eq!(hw_lookup_key(ask.as_ptr()), 1);
            assert_eq!(hw_lookup_key(bad.as_ptr()), -1);
            assert_eq!(hw_lookup_key(ptr::null()), -1);
        }
    }
}
