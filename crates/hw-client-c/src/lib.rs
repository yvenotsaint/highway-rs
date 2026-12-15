//! C ABI (`cdylib`) over `hw-client` for C++, .NET 8 (P/Invoke), and Excel RTD (`=hwGet`).

use std::ffi::{c_char, c_int, CStr};
use std::io;
use std::ptr;
use std::sync::Mutex;
use std::time::Duration;

use hw_client::{ClientError, HighwayClient};
use hw_proto::ServerMsg;
use hw_types::keys::{all_keys_mask, lookup_key};

/// Thread-safe opaque client handle returned by `hw_connect`.
pub struct HwClientHandle {
    inner: Mutex<HighwayClient>,
}

/// Callback invoked for each `(key_id, value)` pair in a received `KvBatch`.
pub type HwKvCallback = extern "C" fn(
    user_data: *mut std::ffi::c_void,
    inst_id: u32,
    seq: u64,
    key_id: u16,
    value: i64,
);

/// Look up a canonical `KeyId` by ASCII name (e.g. `"BID"`, `"OFFER"`).
/// Returns `-1` if unknown or null.
#[no_mangle]
pub unsafe extern "C" fn hw_lookup_key(name: *const c_char) -> c_int {
    if name.is_null() {
        return -1;
    }
    let Ok(s) = CStr::from_ptr(name).to_str() else {
        return -1;
    };
    lookup_key(s).map(|id| id as c_int).unwrap_or(-1)
}

/// Connect and authenticate to `hw-core` at `addr` (e.g. `"127.0.0.1:7400"`).
/// Returns NULL on error.
#[no_mangle]
pub unsafe extern "C" fn hw_connect(
    addr: *const c_char,
    token: *const c_char,
    client_name: *const c_char,
) -> *mut HwClientHandle {
    if addr.is_null() || token.is_null() || client_name.is_null() {
        return ptr::null_mut();
    }
    let (Ok(a), Ok(t), Ok(c)) = (
        CStr::from_ptr(addr).to_str(),
        CStr::from_ptr(token).to_str(),
        CStr::from_ptr(client_name).to_str(),
    ) else {
        return ptr::null_mut();
    };
    match HighwayClient::connect(a, t, c) {
        Ok(inner) => {
            // Short read timeout so background `hw_poll_next` yields the mutex
            // promptly when Excel's UI thread calls `hw_subscribe` or `hw_get_book_field`.
            let _ = inner.set_read_timeout(Some(Duration::from_millis(50)));
            Box::into_raw(Box::new(HwClientHandle {
                inner: Mutex::new(inner),
            }))
        }
        Err(_) => ptr::null_mut(),
    }
}

/// Close and free a client handle.
#[no_mangle]
pub unsafe extern "C" fn hw_disconnect(handle: *mut HwClientHandle) {
    if !handle.is_null() {
        drop(Box::from_raw(handle));
    }
}

/// Subscribe to `pattern` (`EXCHANGE.BOARD.SYMBOL`, `MOEX.TQBR.*`, or `*`) with a
/// 128-bit key mask (`mask_lo`, `mask_hi`; pass `0, 0` for all keys) and `throttle_ms`.
/// Returns resolved instrument count (>= 0) or `-1` on error.
#[no_mangle]
pub unsafe extern "C" fn hw_subscribe(
    handle: *mut HwClientHandle,
    pattern: *const c_char,
    mask_lo: u64,
    mask_hi: u64,
    throttle_ms: u32,
) -> c_int {
    if handle.is_null() || pattern.is_null() {
        return -1;
    }
    let Ok(pat) = CStr::from_ptr(pattern).to_str() else {
        return -1;
    };
    let mask = if mask_lo == 0 && mask_hi == 0 {
        all_keys_mask()
    } else {
        (mask_lo as u128) | ((mask_hi as u128) << 64)
    };
    let Ok(mut guard) = (*handle).inner.lock() else {
        return -1;
    };
    match guard.subscribe(pat, mask, throttle_ms) {
        Ok(ack) => ack.resolved_count as c_int,
        Err(_) => -1,
    }
}

/// Poll the next message from the socket and dispatch `KvBatch` pairs to `cb`.
/// Returns `1` on KV frame, `2` on OrderBook update (`BookSnap`/`BookDelta`),
/// `0` on other frames, `-1` on disconnect/error.
#[no_mangle]
pub unsafe extern "C" fn hw_poll_next(
    handle: *mut HwClientHandle,
    cb: Option<HwKvCallback>,
    user_data: *mut std::ffi::c_void,
) -> c_int {
    if handle.is_null() {
        return -1;
    }
    let Ok(mut guard) = (*handle).inner.lock() else {
        return -1;
    };
    match guard.next_event() {
        Ok(ServerMsg::KvBatch {
            inst, seq, pairs, ..
        }) => {
            drop(guard);
            if let Some(f) = cb {
                for (k, v) in pairs {
                    f(user_data, inst, seq, k, v);
                }
            }
            1
        }
        Ok(ServerMsg::BookSnap { .. } | ServerMsg::BookDelta { .. }) => 2,
        Ok(_) => 0,
        Err(ClientError::Io(ref e))
            if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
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
#[no_mangle]
pub unsafe extern "C" fn hw_get_book_field(
    handle: *mut HwClientHandle,
    path: *const c_char,
    field: *const c_char,
    out_val: *mut i64,
) -> c_int {
    if handle.is_null() || path.is_null() || field.is_null() || out_val.is_null() {
        return -1;
    }
    let (Ok(p), Ok(f)) = (CStr::from_ptr(path).to_str(), CStr::from_ptr(field).to_str()) else {
        return -1;
    };
    let Ok(guard) = (*handle).inner.lock() else {
        return -1;
    };
    match guard.get_book_field(p, f) {
        Some(v) => {
            *out_val = v;
            1
        }
        None => 0,
    }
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
