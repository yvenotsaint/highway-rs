// .NET 8 / ExcelDna P/Invoke bridge to `libhw_client_c` (`=hwGet`, `=hwGetRef`, `=hwContrib`).
using System;
using System.Collections.Concurrent;
using System.Net.Http;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Threading;

namespace Highway.Excel
{
    public sealed class HighwayClient : IDisposable
    {
        private const string NativeLib = "hw_client_c";

        [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
        private delegate void HwKvCallback(IntPtr userData, uint instId, ulong seq, ushort keyId, long value);

        [DllImport(NativeLib, CallingConvention = CallingConvention.Cdecl)]
        private static extern int hw_lookup_key([MarshalAs(UnmanagedType.LPUTF8Str)] string name);

        /// Owns the native handle. The runtime frees it only after every native call that uses it
        /// has returned, whichever thread made the call.
        private sealed class ClientHandle : SafeHandle
        {
            public ClientHandle() : base(IntPtr.Zero, ownsHandle: true) { }

            public override bool IsInvalid => handle == IntPtr.Zero;

            protected override bool ReleaseHandle()
            {
                hw_disconnect(handle);
                return true;
            }
        }

        [DllImport(NativeLib, CallingConvention = CallingConvention.Cdecl)]
        private static extern ClientHandle hw_connect(
            [MarshalAs(UnmanagedType.LPUTF8Str)] string addr,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string token,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string clientName);

        [DllImport(NativeLib, CallingConvention = CallingConvention.Cdecl)]
        private static extern void hw_disconnect(IntPtr handle);

        [DllImport(NativeLib, CallingConvention = CallingConvention.Cdecl)]
        private static extern int hw_subscribe(
            ClientHandle handle,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string pattern,
            ulong maskLo,
            ulong maskHi,
            uint throttleMs);

        [DllImport(NativeLib, CallingConvention = CallingConvention.Cdecl)]
        private static extern int hw_poll_next(ClientHandle handle, HwKvCallback cb, IntPtr userData);

        [DllImport(NativeLib, CallingConvention = CallingConvention.Cdecl)]
        private static extern int hw_get_book_field(
            ClientHandle handle,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string path,
            [MarshalAs(UnmanagedType.LPUTF8Str)] string field,
            out long outVal);

        private readonly ClientHandle _handle;
        private readonly HwKvCallback _cbPin;
        private readonly ConcurrentDictionary<(uint InstId, ushort KeyId), long> _cache = new();
        private readonly ConcurrentDictionary<(string Path, string Key), long> _lastContributed = new();
        private readonly HttpClient _http = new();
        private readonly string _contribUrl;
        private readonly string _token;
        private volatile bool _running;
        private Thread? _pumpThread;

        public event Action<uint, ushort, long>? OnValueUpdated;
        public event Action? OnBookUpdated;

        public HighwayClient(string highwayAddr, string token, string contribBaseUrl = "http://127.0.0.1:7480")
        {
            _contribUrl = contribBaseUrl.TrimEnd('/');
            _token = token ?? string.Empty;
            if (!string.IsNullOrWhiteSpace(_token))
            {
                _http.DefaultRequestHeaders.Authorization =
                    new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", _token);
            }
            _cbPin = OnNativeKv;
            _handle = hw_connect(highwayAddr, _token, "hw-excel-rtd");
            if (_handle.IsInvalid)
                throw new InvalidOperationException($"Failed to connect to Highway at {highwayAddr}");
            _running = true;
            _pumpThread = new Thread(PumpLoop) { IsBackground = true, Name = "hw-rtd-pump" };
            _pumpThread.Start();
        }

        public static int LookupKey(string keyName) => hw_lookup_key(keyName);

        /// Subscribe to `(path, key)` with default 250 ms Excel RTD throttle.
        /// Supports both SecDef KV paths (`MOEX.TQBR.SBER`, `"BID"`) and virtual
        /// OrderBook paths (`OB.MOEX.TQBR.LKOH` / `OB20.MOEX.TQBR.LKOH`, `"BID_PX_1"`).
        public int Subscribe(string path, string keyName, uint throttleMs = 250)
        {
            if (IsObPath(path))
            {
                return SubscribeNative(path, 0UL, 0UL, throttleMs);
            }
            int kid = hw_lookup_key(keyName);
            if (kid < 0) return -1;
            ulong lo = kid < 64 ? (1UL << kid) : 0UL;
            ulong hi = kid >= 64 ? (1UL << (kid - 64)) : 0UL;
            return SubscribeNative(path, lo, hi, throttleMs);
        }

        private int SubscribeNative(string path, ulong lo, ulong hi, uint throttleMs)
        {
            try
            {
                return hw_subscribe(_handle, path, lo, hi, throttleMs);
            }
            catch (ObjectDisposedException)
            {
                return -1;
            }
        }

        private static bool IsObPath(string path)
        {
            var dot = path.IndexOf('.');
            if (dot < 2) return false;
            var head = path.AsSpan(0, dot);
            if (head.Equals("OB", StringComparison.OrdinalIgnoreCase)) return true;
            return head.Length > 2
                && head.Slice(0, 2).Equals("OB", StringComparison.OrdinalIgnoreCase)
                && int.TryParse(head.Slice(2), out int d) && d >= 1 && d <= 50;
        }

        /// Read a level-addressed OrderBook field (`BID_PX_1..50`, `ASK_QTY_1..50`, etc.)
        /// from the native client's local OrderBook cache.
        public bool TryGetBookField(string path, string field, out long value)
        {
            try
            {
                return hw_get_book_field(_handle, path, field, out value) == 1;
            }
            catch (ObjectDisposedException)
            {
                value = 0;
                return false;
            }
        }

        /// Backing call for `=HW_CONTRIB(path, value)` or `=HW_CONTRIB(path, key, value)`.
        /// Fires immediately when the user hits Enter in Excel (or when a referenced cell changes)
        /// and pushes the fixed-point scale-4 value to `POST /v1/contrib`.
        public string ContributeOnEnter(string path, object valueOrKey, object? maybeValue = null, string author = "excel")
        {
            var cleanPath = (path ?? string.Empty).Trim().ToUpperInvariant();
            if (string.IsNullOrEmpty(cleanPath)) return string.Empty;

            string keyName = "VALUE";
            object rawObj = valueOrKey;
            if (maybeValue is not null && !string.IsNullOrWhiteSpace(maybeValue.ToString()))
            {
                keyName = (valueOrKey?.ToString() ?? "VALUE").Trim().ToUpperInvariant();
                rawObj = maybeValue;
            }
            // Excel passes numbers. In the culture of the system they could get a decimal comma.
            var text = Convert.ToString(rawObj, System.Globalization.CultureInfo.InvariantCulture);
            if (!double.TryParse(text, System.Globalization.NumberStyles.Float,
                    System.Globalization.CultureInfo.InvariantCulture, out double num) || !double.IsFinite(num))
            {
                return $"#ERR: non-numeric value '{rawObj}'";
            }

            long scaled = (long)Math.Round(num * 10_000.0, MidpointRounding.AwayFromZero);
            var ok = Contribute(cleanPath, keyName, scaled, author);
            if (!ok) return $"#ERR: contrib POST failed for {cleanPath}";
            _lastContributed[(cleanPath, keyName)] = scaled;
            return $"OK: {num} ({keyName}) @ {DateTime.UtcNow:HH:mm:ss}Z";
        }

        /// Backing call for `=hwContrib(path, key, value)` via `hw-adapter-contrib` or `hw-http-gateway`.
        public bool Contribute(string path, string keyName, long scaledValue, string author = "excel")
        {
            var payload = JsonSerializer.Serialize(new
            {
                path = path.Trim().ToUpperInvariant(),
                updated_by = author,
                values = new System.Collections.Generic.Dictionary<string, long> { [keyName.Trim().ToUpperInvariant()] = scaledValue }
            });
            using var content = new StringContent(payload, Encoding.UTF8, "application/json");
            var resp = _http.PostAsync($"{_contribUrl}/v1/contrib", content).GetAwaiter().GetResult();
            return resp.IsSuccessStatusCode;
        }

        public bool TryGetLatest(uint instId, ushort keyId, out long value) =>
            _cache.TryGetValue((instId, keyId), out value);

        private void OnNativeKv(IntPtr _, uint instId, ulong seq, ushort keyId, long value)
        {
            _cache[(instId, keyId)] = value;
            OnValueUpdated?.Invoke(instId, keyId, value);
        }

        private void PumpLoop()
        {
            while (_running)
            {
                int rc;
                try
                {
                    rc = hw_poll_next(_handle, _cbPin, IntPtr.Zero);
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                if (rc < 0) break;
                if (rc == 2) OnBookUpdated?.Invoke();
            }
        }

        public void Dispose()
        {
            _running = false;
            _pumpThread?.Join(TimeSpan.FromSeconds(1));
            // Calls still running keep the connection open until they return.
            _handle.Dispose();
            _http.Dispose();
        }
    }
}
