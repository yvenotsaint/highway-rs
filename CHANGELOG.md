# Changelog

## Unreleased

- **Values stayed `ONLINE` when an exchange connection was lost.** Now they are `STALE`:
  - `hw-adapter-binance`, `hw-adapter-bybit`, `hw-adapter-okx`, `hw-adapter-bitget`, `hw-adapter-deribit` and `hw-adapter-hyperliquid` mark every instrument when a websocket is lost. It is `ONLINE` again once its order book has arrived.
  - `hw-adapter-moex-fast` marks every instrument when a channel is silent for `silence_timeout_sec` (75 by default).
  - `hw-core` marks all instruments of an adapter that stops, also those with another source id than its ring, such as Deribit spot.
  - Subscribers of `SRC_STATUS` get every change of it. Before, it came only with a snapshot.
- **Changed:** a `Status` frame about one instrument goes only to the sessions that subscribe to it. The flag `STALE` of a `KvBatch` is set for stale values, so the HTTP gateway reports them as stale.
- **Changed in the library:** `CryptoShmPublisher::from_shm` starts with stale instruments. Call `connected()`, `connection_lost()` or `offline()`. `heartbeat()` needs `&mut self`. `Listed` has the new field `is_dated`.
- More fixes in the crypto adapters:
  - Binance order books lost levels when the price moved away from the 100 levels loaded at the start. Now 1000 are loaded, and the book is loaded again before levels are missing.
  - Binance: long lists of symbols never connected. Now the adapter opens one connection for every 25 symbols, and two for `usdm`. If one is lost, only its symbols are stale. Loading the books takes a minute for about 90 of them.
  - Bybit: one symbol that the exchange no longer knows took up to 15 others with it.
  - Bitget `demo`, the default, sent live prices. It now uses the demo market. Bybit `demo` could not connect. It now gets the live market data, because Bybit has none for the demo.
  - OKX futures of the X-Perp kind have a funding rate.
  - Hyperliquid: a side of the best quote that is gone becomes 0.
  - Bitget with more than 333 symbols and Hyperliquid with more than 250 coins end with an error. Before, the rest was left out, by Hyperliquid without a word.
- **Changed values:**
  - `NEXT_FUNDING_TS` of OKX is the next funding. It was the one after that.
  - `DELTA`, `GAMMA`, `VEGA` and `THETA` of OKX options are in dollars, as from Deribit and Bybit. They were in the coin.
  - Futures with an end date on Binance, Bybit and Bitget have the class `Future`, not `Perpetual`.
  - **Changed paths:** other letters than A to Z in a symbol become `U` and their Unicode number, for example `U5E01`. They were left out, so different instruments could share one path.
  - Restart `hw-core` without its old snapshot after this upgrade, because it keeps the old values, classes and paths.
- New program `hw-adapter-moex-fast`: instruments, books and trades from the FAST multicast of the Moscow Exchange (equities, currency, derivatives), with recovery from the snapshot channels. **It has never run on a live feed.** See `docs/05-adapters-and-ops.md`.
- New `DISCLAIMER.md` and `NOTICE`: what the project does not cover, in particular the software and market data of exchanges. `LICENSE-APACHE` now has the full text of the licence. The licences are still MIT or Apache-2.0.
- New adapters for the MOEX ASTS Bridge: `hw-adapter-moex-asts` (instruments, statistics, trading status, order books) and `hw-adapter-moex-asts-priv` (cash and positions, read only), with the library wrapper `hw-mtesrl`. They need the exchange's client library and were not run against MOEX.
- New: `hw-adapter-moex-plaza2` and `hw-adapter-moex-plaza2-priv` read the MOEX derivatives market over Plaza2 (CGate), with the new crates `hw-cgate` and `hw-plaza2`. The CGate library is loaded at run time and is not included. **Not run against MOEX**: all tests use a stand-in library. See `docs/05-adapters-and-ops.md`.
- Fixes in `hw-adapter-okx`, `hw-adapter-bybit`, `hw-adapter-bitget` and `hw-adapter-deribit`:
  - **OKX options had wrong prices**: 0.0013 was sent as 0, because the adapter could not get their decimal places and used 2.
  - If an exchange does not answer, the adapters no longer guess decimal places. They ask again after 1, 2, 4 and up to 30 seconds and publish nothing until then. An instrument that is not listed is left out with a warning. If none is listed, the adapter ends with an error.
  - Bybit options have `MARK_IV`, `BID_IV` and `ASK_IV`. Options on other coins than BTC have `STRIKE`, `OPTIONTYPE`, `MINSTEP` and `LOTSIZE`, and `DECIMALS` for the finer step of cheap options.
  - OKX spot and swaps no longer have `OPTIONTYPE`. They were marked as put options.
  - Bitget instruments have `MINSTEP` and `LOTSIZE`.
  - After a gap in one order book, OKX, Bitget and Deribit send `RESYNC_END` and `ONLINE` once it is whole again.
- **Changed values:** `MARK_IV`, `BID_IV` and `ASK_IV` of Deribit are fractions, as from OKX and Bybit: 0.7876 instead of 78.76. Clients that divide them by 100 must stop doing so.
- **Upgrading** these four adapters: some instruments have other `DECIMALS` and `QTY_DECIMALS` than before, and `hw-core` keeps old values such as `LAST` and `OPTIONTYPE` in its snapshot. Restart `hw-core` without its old snapshot.
- New in `hw-crypto`: `Feed`, `run_feed` and `replay` run the part of an adapter that is the same for every exchange. `fields` reads the JSON fields of exchanges. `hw-adapter-okx`, `hw-adapter-bybit`, `hw-adapter-bitget` and `hw-adapter-deribit` use them and send the same records as before.
- `hw-adapter-okx` connects to port 443. OKX will soon close port 8443. **Check that your firewall allows it.**
- `hw-adapter-okx`: the index price of `BTC-USD` no longer reaches instruments on `BTC-USDT`. Futures such as `BTC-USD_UM-270129` now have an index price.
- `hw-adapter-bitget` notices a missing order book update and loads the book again. Bitget no longer sends the checksum that was used for this, but the number of the previous update.

## 0.3.2

Adds a packet sequencer to the FAST library and fixes two faults in contributed values. Upgrade if you use `hw-contrib` or `hw-adapter-contrib`, or if you read redundant FAST lines. `hw-core`, `hw-tap`, the gateways, the clients and the exchange adapters have no changes besides the version number.

### New functions

All in `hw-fast` (#27):

- `FeedSequencer`: puts the packets of two redundant lines into one order. `FeedArbitrator` reports a gap at once, so a packet that then comes on the slower line is dropped as a duplicate, and a loss on one line becomes a loss on both. `FeedSequencer` first waits for the other line, by default up to 5 ms or 1024 packets. It also notices when the sender starts its numbers again.
- `FastDecoder::reset_with_template` and `FastDecoder::last_template`: for senders that leave out the template id when it is the same as in the datagram before. Such a datagram gave `UnknownTemplate(0)`.

`FeedArbitrator`, `RecoveryStateMachine` and `FastDecoder::reset` work as before.

### Fixes

All in `hw-contrib` (#28):

- **A value that could not be stored was still served.** If the file store could not write its file, the caller got an error, but later reads returned the value. The store now goes back to the previous value.
- **A full ring refused a value at once**, so sending all stored values again could fail although `hw-core` was reading. Each record now gets up to 100 ms for `hw-core` to make room.

### Behaviour changes

Nothing in the public API was removed or changed. One result differs:

- `contribute`, `replay_all` and `reattach` in `hw-contrib` can block for up to 100 ms per record while the ring is full. If `hw-core` does not read at all, they return the error after the first 100 ms.

### Upgrading

Upgrade and restart `hw-adapter-contrib`. `hw-core` 0.3.0 and later can stay. To use `FeedSequencer`, replace `FeedArbitrator` in your own adapter; `docs/05-adapters-and-ops.md` describes both.

**Not tested:** `FeedSequencer` on a live feed. The 5 ms are an estimate, not a measured delay between two lines, and the cost of holding packets was not measured. The Redis store of `hw-contrib` did not change and was not run against a server.

### Known problems

- The file store of `hw-contrib` does not force its data to disk, so a power loss can lose or damage the file.
- The Redis store of `hw-contrib` has no time limits. If the Redis host stops answering, `hw-adapter-contrib` hangs.
- One stored value with an invalid path stops `replay_all`. This needs a store that was edited by hand.
- The known problems listed under 0.3.1 remain.

### Pull requests

- #27 `hw-fast`: `FeedSequencer`, and the template id of the datagram before
- #28 `hw-contrib`: brought to the coding standard, with tests

## 0.3.1

Fixes the FAST decoder and order books from the exchange adapters. Upgrade if you use `hw-fast`, `hw-crypto` or one of the exchange adapters. `hw-core`, `hw-tap`, the gateways and the clients have no changes besides the version number.

### Fixes

**FAST decoder (`hw-fast`)**, all #24
- **Messages with a sequence could be read wrongly from its first item on.** The decoder read a presence map in front of every item. FAST has one there only if a field of the item needs it. Groups had the same fault.
- Unicode strings were read as ASCII with stop bits. They are UTF-8 with a length.
- Constant fields: an optional one uses a bit of the presence map, a mandatory one does not.
- The length of an optional sequence can be absent.
- A copy field after an absent value could repeat an older value. It is now absent.
- One operator for a whole decimal, and the increment operator on `int32` and `int64`, now work.

**Exchange adapters (`hw-crypto`)**, all #25
- **Order book levels could be missing in `hw-core`.** When one update deleted several visible levels, only one of the levels that moved up was sent. The others stayed missing until they changed or a new snapshot came.
- If the ring to `hw-core` was full, the registration of an instrument was never sent again, and a value not until it changed. Both are now sent with the next record of the instrument.
- `1e2147483647` was read as 0 and is now refused. A step size with 256 or more decimals gave a wrong number of decimals.
- A ping interval of zero no longer panics.

### Behaviour changes

Nothing in the public API was removed or changed. These results differ:

- `hw-fast` returns `FastError::Truncated` for a sequence that announces more items than there are bytes left. This also refuses a sequence whose items hold only constants, because such items take no bytes.
- An update from an exchange adapter that deletes several levels can produce more book operations than before.
- The exchange adapters send nothing for an instrument whose path is empty or too long. `hw-core` ignored those records already. A full ring is now logged.

### Upgrading

Upgrade and restart the exchange adapters. `hw-core` 0.3.0 can stay. If you worked around the old FAST decoder, for example with a presence map byte in your own test messages, remove that.

**Not tested:** the FAST decoder on a live feed, and FAST sequences without presence maps against recorded messages. Those were tested with messages written from the rules. The presence map rule comes from quotes of the FAST 1.1 specification, not from its full text. The exchange adapters ran against test and demo exchanges only.

### Known problems

- Book updates and trades of the exchange adapters that find the ring full are still lost. A lost book update can leave the book wrong until the next snapshot.
- `hw-fast` does not support the tail operator, operators on byte vectors, or delta on strings.
- The known problems listed under 0.3.0 remain.

### Pull requests

- #24 `hw-fast`: presence maps and absent values as in FAST 1.1
- #25 `hw-crypto`: brought to the coding standard, with tests

## 0.3.0

Fixes data reaching the wrong instruments. Upgrade if you run `hw-core`. **Upgrade the adapters first, then `hw-core`** (see Upgrading).

Why 0.3.0: no public function was removed or changed, but adapters now have a new duty. An adapter that does not follow it stops delivering data when `hw-core` restarts.

### Fixes

- **After a restart of `hw-core`, a running adapter could write to the wrong instruments.** `hw-core` reused the ring file, so the adapter kept sending ids that the new process did not know, and those were taken as other instruments. In a test, prices of one simulated instrument were published under another. Every start now makes a new ring file, and the adapters notice it and start over by themselves. (#22)
- **An instrument that `hw-core` refused could overwrite another one.** This happened when its path was invalid or the registry was full. Its records are now ignored, with a warning. (#21)
- An adapter could make `hw-core` allocate up to 16 GB by registering a very large id. Ids must now be below 16,777,216. (#21)
- Adapters no longer see a half-written ring file while `hw-core` starts. (#22)

### New functions

- `hw_ring::ShmSpscProducer::ring_replaced`: whether `hw-core` has made a new ring at this path
- `hw_crypto::CryptoShmPublisher::hub_restarted` and `hw_contrib::ContribPublisher::hub_restarted`: the same for the publishers
- `hw_contrib::ContribPublisher::reattach`: switch to the new ring and send every stored value again

### Behaviour changes

- The exchange adapters, `hw-adapter-contrib` and `hw-adapter-sim` start over when `hw-core` restarts. The exchange adapters connect to the exchange again to get complete order books.
- If an adapter registers an id again with a path that is refused, the id no longer keeps its earlier instrument.
- `hw-core` must be allowed to create and rename files in the ring directory. A new ring file keeps the group and mode of the old one.

### Upgrading

1. **Your own adapters:** check `ring_replaced()` after each heartbeat. When it returns `true`, open the ring again, register every instrument again and send all current values and complete books. The adapter guide (`docs/05-adapters-and-ops.md`) has the steps. Without this check, restart the adapter after every restart of `hw-core`.
2. Upgrade and restart the adapters.
3. Upgrade and restart `hw-core`. Adapters on 0.3.0 connect to it by themselves.

What happens to a running adapter when `hw-core` restarts (two simulators, macOS):

| `hw-core` after the restart | Adapters on 0.2.1 | Adapters on 0.3.0 |
|---|---|---|
| 0.3.0 | no data until the adapter restarts | recover by themselves |
| 0.2.1 | data on wrong instruments | data on wrong instruments |

So if you go back to `hw-core` 0.2.1, restart every adapter right after it.

Clients can be upgraded at any time. The wire format, the shared memory layout, the snapshot files and the configuration did not change, and `hw-tap` 0.2.1 and 0.3.0 gave the same results.

**Not tested:** restarts on Linux with real adapters (only the automatic tests ran there), and speed on x86-64. On Apple Silicon there was no measurable difference. The new check works on Unix only.

### Known problems

- If the client gateway fails, for example because its port is in use, `hw-core` logs a warning and keeps running without serving clients.
- The known problems listed under 0.2.0 remain, except that `hw-core` no longer resets a ring file that adapters have open.

### Pull requests

- #21 `hw-core`: brought to the coding standard, with tests
- #22 New ring file for each start of `hw-core`

## 0.2.1

Fixes for the Rust, C and Excel clients. Upgrade if you use any of them. `hw-core`, the gateways and the adapters have no changes besides the version number.

### Fixes

**Excel and .NET client**
- **Closing the client could crash the program, and with it Excel.** `Dispose` freed the connection while another thread could still be using it. (#19)
- **Excel could freeze while the server was quiet.** This is the lock problem described under the C library, which this client uses. (#18)

**C library**
- **A thread that polled in a loop could keep other threads waiting for a very long time.** Callers of a handle now take turns. While another thread polled a quiet server, `hw_get_book_field` took a median of 8.5 seconds and at worst 57 seconds. It now takes 45 ms, and 59 ms at worst (macOS, 20 calls; not measured on Linux or Windows). (#18)
- `hw_get_book_field` could stop the program on some paths with non-ASCII characters, for example `a€.X`. (#17)
- `hw_subscribe` returned a negative number, which means an error, if the server reported more than 2,147,483,647 instruments. It now returns 2,147,483,647. (#18)

**Rust client** (all #17). The first and the last three also affect the C library.
- `book_by_path` and `get_book_field` panicked on the paths described above.
- `fetch_snapshot` panicked on a very long `timeout` such as `Duration::MAX`, and left the connection with a 200 ms read timeout. It now restores the caller's.
- The bid/offer middle overflowed for prices near the `i64` limit.
- `subscribe` never returned if the server kept sending other messages but no ack. It now fails with `ClientError::Timeout` after 5 seconds.
- `connect` reported a rejected login if any other message arrived before the login answer. It now keeps that message and waits for the answer.
- A read interrupted by a signal was returned as an error.

### Behaviour changes

Nothing in the public API, the C header or the wire format was removed or changed. These results differ:

- `subscribe` can now time out if more than 5 seconds of unread messages are queued before its ack.
- A server that sends other messages but never answers the login now causes a timeout after about 5 seconds, not an immediate `LoginRejected`.
- `connect` fails if the socket options cannot be set.
- `SnapshotRow::trade_session_date` returns `None` for a value above `u32::MAX`, not a wrong date.
- Closing the Excel client while a `Subscribe` waits for the server closes the connection when that call returns, up to about 5 seconds later.

### Upgrading

Replace the native library and `HighwayClient.cs` together. Each also works with the 0.2.0 version of the other, but then only its own fixes apply. The release files contain no Windows library: build it with `cargo build --release -p hw-client-c`.

Clients and servers can be upgraded in any order. The 0.2.0 and 0.2.1 C libraries both received values and complete order books from a 0.2.0 and a 0.2.1 `hw-core` (macOS, open mode). They also gave the same results for 6,000 random server streams.

`hw_poll_next` takes about 7 to 11 ns longer than before, on a base of about 120 ns (Apple Silicon). Not measured on x86-64.

**Not tested:** the Excel client in Excel, on Windows or on .NET 8. It was tested on macOS with .NET 10.

The known problems listed under 0.2.0 remain.

### Pull requests

- #17 `hw-client`, #18 `hw-client-c`: brought to the coding standard, with tests against faulty servers
- #19 Excel client closing

## 0.2.0

A security and correctness release. Upgrade if you run `hw-core` where untrusted clients can connect, or decode FAST from a network feed.

Why 0.2.0: `hw_ring::SeqLock<T>` now needs `T: bytemuck::Pod` instead of `T: Copy`, which can break code that compiled against 0.1.0. Some behaviour changes on purpose too, above all the login requirement. Under semver, a breaking change in a 0.x library raises the middle number.

### Security and crash fixes

Release builds of this workspace abort on a panic, so each crash below stops the whole process.

- **Malformed FAST packets could crash the decoder.** A byte vector length near 2^64 or a huge sequence count caused a panic or a very large allocation. Both now return an error. (#11)
- **A malformed request could stop `hw-http-gateway`,** with or without a token. This program is new since 0.1.0, so only builds from `main` had the crash. (#15)
- **A client that did not read its output could use unbounded gateway memory.** Its queue is now limited, and the client is disconnected if it goes over. (#14)
- **The gateway served clients that were not logged in.** It never checked the result of a login, so a client that skipped it or was rejected could still subscribe. `PRIV.*` paths were already refused without a login; `PRIVATE.*` paths were not. (#13)
- **A `Subscribe` pattern with certain non-ASCII characters could stop the gateway,** and with it `hw-core`, without a login. (#12)
- **A damaged shared-memory ring header could cause access outside the mapping.** Opening such a file now fails. (#4)
- **`SeqLock` and `BroadcastRing` had a data race** when a read overlapped a write, which is undefined behaviour in Rust. No wrong value is known to have come from it. (#7)
- `is_private_path` no longer panics on some non-ASCII paths. (#8)

### New

- `hw-http-gateway`: last values and the catalog over HTTP/JSON, a contribution endpoint and a web explorer.
- A Google Sheets client and a Windows explorer for Excel. Contributions from Excel.
- `GET /v1/lvc` in `hw-adapter-contrib`.
- `hw-types`: a `num` module with checked number conversions, and `as_u8()` or `as_u16()` on the wire enums.

### Upgrade steps

**Clients of the TCP gateway**
1. Send `Login` before `Subscribe`, also in open mode, where any token is accepted. Otherwise the answer is a `SubAck` with 0 instruments and no data follows. The Rust, C, .NET and `hw-tap` clients already do this.
2. Read your output. A client that lets more than 2 MB plus 76 bytes per instrument of capacity pile up is disconnected. While 1 MB is queued, its further requests wait.
3. A rejected login now ends the session's subscriptions, and so does a second login for paths it has no rights to.

**Rust code**
1. Use `SeqLock<T>` only with a `T` that is `bytemuck::Pod` and whose size is a multiple of 8 bytes. Nothing else in the public API was removed or changed.
2. Expect stricter results from `hw-fast`:

| Input | 0.1.0 | 0.2.0 |
|---|---|---|
| Byte vector length near 2^64 | panic | `Truncated` |
| Huge sequence count | panic or a very large allocation | `Truncated` |
| Template id above `u32` | cut down, could match another template | `UnknownTemplate(u32::MAX)` |
| Decimal exponent outside `i8` | wrapped, so 254 became -2 | `Truncated` |
| Presence map longer than 64 bits | first bits lost | all bits read |
| `get_decimal` on an unsigned value above `i64::MAX` | negative number | `None` |
| Templates nested more than 16 deep | accepted | `Malformed` |

3. `hw-proto` cuts a token, client name, pattern or path over 65,535 bytes at the last whole character. Before, the frame was malformed.

**Users of `hw-http-gateway` built from `main`**
1. Send the token exactly, as `Authorization: Bearer <token>`, as the bare header value, or as `?token=`. Before, any `Authorization` value containing the token was accepted.
2. Send `Content-Length` with every `POST`. Without it, or with a chunked body, the answer is 411.
3. Keep a request under 32 KiB (else 413) and send it within 10 seconds (else 408). A response must be read within 30 seconds, and at most 256 connections are served at once.

### Running 0.1.0 and 0.2.0 together

The wire format, shared-memory layout, snapshot files and C header are unchanged, so programs can be upgraded one at a time and in any order.

| Combination | Result |
|---|---|
| 0.1.0 client with a 0.2.0 gateway | Works, if it logs in. Tested with `hw-tap` and the C library |
| 0.2.0 client with a 0.1.0 gateway | Works. Tested with `hw-tap`, the C library and `hw-http-gateway` |
| 0.1.0 adapter with a 0.2.0 `hw-core` on one ring, and the reverse | Works. Tested with `hw-adapter-sim` |
| 0.1.0 snapshot with a 0.2.0 `hw-core`, and the reverse | Works. Both versions restore the same values and write identical files |

Tested on macOS (Apple Silicon) with release builds in open mode. In each of the four pairings of `hw-core` and adapter, a 0.1.0 and a 0.2.0 `hw-tap` received the same content for all of the more than 43,000 updates they shared.

**Not tested:** mixed versions on Linux, with access rules (`rbac`) on, with the exchange adapters, with order books read through the C library, or with the .NET, Excel, Google Sheets and TypeScript clients.

### Speed on x86-64

0.1.0 against `main` just before #15, which only changed `hw-http-gateway`. Median of 9 runs on GitHub Linux runners: AMD EPYC 7763 and Intel Xeon 6975P-C. Measuring 0.1.0 twice differed by under 1% in most rows. It reached 7.5% for "shm between two threads", 9.7% for "broadcast between two threads", 7.6% for "encode book snapshot" and 9.4% for "decode i64", all on Intel. A second AMD runner agreed with the first, except for "match 2000 paths" (-7.7% there). Gateway rows are CPU time per record. `hw-http-gateway` is not included.

**Slower**

| Operation | AMD, ns | Change | Intel, ns | Change |
|---|---:|---:|---:|---:|
| types: Px from and to f64 | 3.59 to 6.37 | +77.3% | 2.56 to 4.85 | +89.9% |
| proto: decode book snapshot, 40 levels | 81.92 to 118.14 | +44.2% | 55.10 to 68.22 | +23.8% |
| fast: decode presence map | 2.48 to 3.10 | +24.7% | 1.76 to 1.94 | +10.0% |
| proto: decode book delta | 25.96 to 28.49 | +9.8% | 20.08 to 21.54 | +7.2% |
| proto: decode subscribe | 24.91 to 26.55 | +6.6% | 19.31 to 19.93 | +3.2% |

**Faster**

| Operation | AMD, ns | Change | Intel, ns | Change |
|---|---:|---:|---:|---:|
| ring: seqlock write 128 B | 8.38 to 2.48 | -70.4% | 6.72 to 2.07 | -69.2% |
| ring: broadcast between two threads | 122.09 to 38.43 | -68.5% | 166.51 to 52.57 | -68.4% |
| ring: broadcast publish + read | 68.52 to 23.05 | -66.4% | 40.36 to 14.58 | -63.9% |
| lvc: apply book delta | 606.07 to 280.37 | -53.7% | 237.00 to 183.21 | -22.7% |
| lvc: read book | 178.60 to 120.01 | -32.8% | 127.49 to 74.12 | -41.9% |
| lvc: apply kv | 146.96 to 83.06 | -43.5% | 66.97 to 54.24 | -19.0% |
| ring: seqlock read 128 B | 4.26 to 2.48 | -41.8% | 2.58 to 2.06 | -19.9% |
| lvc: apply trade | 135.26 to 72.51 | -46.4% | 57.52 to 50.52 | -12.2% |
| gateway: kv conflated, 4 sessions | 155.85 to 104.63 | -32.9% | 106.35 to 83.49 | -21.5% |
| gateway: kv, 4 sessions | 306.83 to 236.09 | -23.1% | 168.47 to 129.24 | -23.3% |
| gateway: trade, 4 sessions | 250.78 to 196.91 | -21.5% | 137.46 to 105.26 | -23.4% |
| fast: decode message, 10 entries | 7527.57 to 6014.07 | -20.1% | 5970.45 to 4595.74 | -23.0% |
| gateway: book, 4 sessions | 320.98 to 263.68 | -17.9% | 180.21 to 137.97 | -23.4% |
| ring: broadcast publish | 10.73 to 9.71 | -9.5% | 10.54 to 7.97 | -24.4% |
| lvc: read record | 61.04 to 52.69 | -13.7% | 40.11 to 34.32 | -14.4% |

**About the same, within noise, or different on the two machines**

| Operation | AMD, ns | Change | Intel, ns | Change |
|---|---:|---:|---:|---:|
| lvc: match 2000 paths | 7603.61 to 8227.98 | +8.2% | 3364.05 to 3359.98 | -0.1% |
| ring: shm between two threads | 53.69 to 53.14 | -1.0% | 44.90 to 48.78 | +8.6% |
| ring: shm push + pop | 68.30 to 69.25 | +1.4% | 36.82 to 36.82 | +0.0% |
| types: build a kv slot | 4.35 to 4.35 | +0.0% | 2.83 to 2.84 | +0.1% |
| types: read a kv slot | 4.65 to 4.65 | +0.1% | 2.58 to 2.58 | -0.0% |
| lvc: resolve a path | 44.33 to 45.08 | +1.7% | 39.27 to 39.57 | +0.8% |
| proto: encode kv batch | 21.99 to 21.99 | +0.0% | 9.28 to 9.28 | +0.0% |
| proto: decode kv batch | 26.42 to 26.16 | -1.0% | 19.07 to 18.97 | -0.5% |
| proto: encode book delta | 28.78 to 28.48 | -1.1% | 13.38 to 13.13 | -1.9% |
| proto: encode book snapshot, 40 levels | 215.40 to 216.94 | +0.7% | 77.82 to 79.62 | +2.3% |
| proto: encode trade | 18.91 to 18.91 | +0.0% | 8.51 to 8.51 | +0.0% |
| fast: decode u64 | 5.70 to 5.80 | +1.8% | 4.16 to 3.21 | -22.7% |
| fast: decode i64 | 2.64 to 2.79 | +5.7% | 2.77 to 1.94 | -30.2% |

On Apple Silicon, updating the last-value store is 40 to 70% slower than in 0.1.0 (for example 82 to 126 ns for a key-value update), because of the data race fix in #7. On x86-64 it is faster.

### Known problems

Not fixed in this release:

- **FAST gap recovery can report success after losing data.** `RecoveryStateMachine` drops packets once its buffer is full and still goes `Online` after the snapshot.
- **A damaged `lvc.snap` still replaces the registry.** `load_snapshot` returns an error, but by then the registry has been taken from `registry.snap`.
- **`hw-http-gateway` is open by default.** It listens on all interfaces without a token and allows any web origin, so a web page someone opens could read and contribute values. Set `--api-token`, or bind it to a local address.
- **`hw-adapter-contrib` can lose a request body** that arrives in a second packet.
- `hw-core` saves no snapshot when a signal stops it, so values since the last timed snapshot are lost.
- Starting snapshots are skipped without a notice while a client has 1 MB queued.
- `Unsubscribe` is ignored, and `throttle_ms` applies to the whole session.
- A signal that interrupts the gateway's poll ends the gateway.
- `hw-http-gateway` keeps reporting `connected: true` if `hw-core` goes silent without closing the connection. Its explorer page sends no token, so it shows nothing when one is set.
- `ShmSpscConsumer::create` resets a ring file that adapters may still have open, which can crash them. Nothing enforces one producer and one consumer per ring.
- `hw-fast`: integers over 64 bits lose their high bits, `get_scaled_px` is wrong for scales above 10^12, `<increment>` is ignored on signed fields, unicode strings are decoded like ASCII, and hand-built templates have no nesting limit.

### Pull requests

- #2 Lint limits that can only go down
- #3, #4, #5, #6, #7 `hw-ring`: unsafe code reviewed, tested with Miri and loom, data race removed
- #8 `hw-types`, #9 `hw-proto`, #10 `hw-lvc`, #11 `hw-fast`, #12 `hw-gateway`, #15 `hw-http-gateway`: brought to the coding standard, with tests for malformed input
- #13 Login required before data
- #14 Limit on output queued for a client

The items under "New" were committed directly.

## 0.1.0

First public release.
