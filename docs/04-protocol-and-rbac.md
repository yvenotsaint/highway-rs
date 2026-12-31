# Chapter 4: Binary Protocol, Conflation & RBAC

## Binary Wire Protocol (`hw-proto`)

Every TCP frame starts with a 6-byte little-endian header:

```
+----------+---------+----------+-----------------------------+
| len: u32 | type:u8 | flags:u8 | payload (len - 6 bytes)     |
+----------+---------+----------+-----------------------------+
```

- **Client frames:** `Login (0x01)`, `Subscribe (0x10)`, `Unsubscribe (0x11)`, `Heartbeat (0x40)`
- **Server frames:** `LoginAck (0x02)`, `SubAck (0x12)`, `KvBatch (0x20)`, `PathInfo (0x21)`, `BookSnap (0x22)`, `BookDelta (0x23)`, `Trade (0x24)`, `NameInfo (0x25)`, `Status (0x30)`, `Heartbeat (0x40)`

**Status of an instrument.** The value `SRC_STATUS` (key 34) says whether the values of an instrument are live: 0 is `ONLINE`, 1 is `STALE`. Subscribe to this key to hear of every change. A `KvBatch` with the flag `STALE` (4) carries values that are stale. A `Status` frame with an instrument goes only to the sessions that subscribe to it. One with instrument 0 is about a whole source and goes to every session; with an access file (below) only to those that may hear of the source.

**Instruments that come later.** A `Subscribe` also covers instruments that are registered after it, for a pattern such as `BYBIT.OPT.*` as well as for a full name that does not exist yet. The session then gets a `PathInfo` for the new instrument, its stored values if there are any, and from then on its data. There is no second `SubAck`, whose count is that of the moment of the `Subscribe`. So a `PathInfo` can arrive at any time. A session can have 4,096 different subscriptions of this kind; any further ones cover only what exists when they arrive, and the log of `hw-core` says so.

**Names of the exchange.** A path holds only some characters, so it cannot show every code exactly. A `NameInfo` does: after the `u32` number of the instrument it has four texts, each a `u16` length and UTF-8, namely `code`, `name`, `currency` and `unit`. An empty text is one that the adapter does not know, or that does not apply. The name is cut if all four together are longer than 92 bytes; the other three never are. Rules:

- **Only a `Subscribe` with the bit `CLASS_NAMES` (8) in its flags gets it.** Clients that do not know the message would take it for an error. The bit is not in `CLASS_ALL` (7), and older hubs ignore it.
- It comes behind the `PathInfo`, before the values, and again when something changes. It can come twice; the last one holds. Nothing comes for an instrument without names.
- The access rules are those of the path.
- **For a list of holdings, subscribe to `PRIV.*` with `CLASS_NAMES` alone.** The `SubAck` says how many there are, and each has a `PathInfo` and, if known, a `NameInfo`.
- The adapters for account data send names, the others do not yet. `hw-core` keeps them in `registry.snap`. The websocket gateway passes them on only for private paths.
- `hw-tap --names` prints them. In the Rust client it is `subscribe_classes` with `CLASS_NAMES`, then `names_for`.

**All holdings of an account from one moment.** An adapter changes `UPDATE_NO` of `PRIV.<OWNER>.<ACCOUNT>.ACCOUNT` to an odd number before it sends the first change of an update, and to an even one after the last. What you have of the account is from one moment if all of this holds:

- `UPDATE_NO` is even, and the record is not `STALE`.
- No holding of the account has a `KvBatch` with a higher `seq` than the last `KvBatch` of the record.
- That last `KvBatch` of the record came without the flag `SNAPSHOT`, or its `seq` is not above the `snapshot_seq` of your `SubAck`.
- You have as many holdings that are neither `STALE` nor `DELETED` as `COUNT` says. Fewer means that some are still on their way, or that `hw-core` has refused them.

If one of them does not hold, wait for the next message. After a `Gap`, or after another `Subscribe` that covers the account, start again with a new connection. This works only with one subscription that covers the whole account with all keys and `CLASS_KV`, and with `throttle_ms` 0: a client with a throttle gets the values in another order. A client that reads too slowly does too, or gets about 768 KB at once, and then the third rule tells it to wait. A websocket client can use the same rules, see "Private data" under "Websockets". The HTTP gateway does not pass on what is needed for this.

`UPDATE_NO` can begin again at 1 when the adapter restarts. Use it only to see whether it is even.

**Restarts of the hub.** Behind its documented fields, a `LoginAck` has a `u64` that is another number after each start of `hw-core`, and one byte that is 1 if the token is in the hub's list. Numbers of instruments can differ between two runs. Hubs before this addition do not send these 9 bytes. `decode_hub_info` reads them.

**Books in parts.** The flags of a `BookDelta` are those of the record: `SNAPSHOT` (1), `LAST_IN_TXN` (2) on the last part of an update, and `STALE` (4). A book is complete only after the last part. Not every adapter marks it. A subscription with a depth, such as `OB10.`, gets no frame for a part that lies wholly below that depth, so it can miss the mark. Older hubs always send 0. A `BookSnap` waits for the last part of an update, or once for about half a second if the adapter does not mark it. Two rare cases remain: if an adapter ends, or pauses for more than half a second, in the middle of an update, a `BookSnap` can lack levels, and the parts that follow complete it, or with `throttle_ms` a later `BookSnap`; and if the clock of the computer is set back during an update that is not marked, the book waits for that long too. Hubs before 0.8.0 could send one too early after a loss or with `throttle_ms`.

**Ending a subscription.** `Unsubscribe` names the `req_id` of a `Subscribe` and ends what that request asked for. There is no answer, and frames that were already queued still arrive. What other requests of the session ask for goes on. A client that asks for the same instrument more than 8 times can end only the last 7 requests one by one.

A session must log in before it can subscribe. Until a `Login` is accepted, every `Subscribe` gets a `SubAck` with a resolved count of 0 and the session receives no data or `Status` frames. A client may send `Subscribe` right behind `Login` without waiting for the `LoginAck`. A later `Login` on the same connection replaces the access rights: subscriptions the new login does not cover end, and a rejected one ends them all.

## Per-Key Filtering & Dirty-Bitset Conflation (`hw-gateway`)

- Each `Subscribe` carries a `u128` `key_mask`, a `class_mask` (`CLASS_KV`, `CLASS_BOOK`, `CLASS_TRADE`, `CLASS_NAMES`), and `throttle_ms`. The last `throttle_ms` holds for the whole session.
- Live fan-out filters fields in a single bitwise AND (`changed_mask & sub.key_mask`).
- If `throttle_ms > 0`, if for 250 ms every write has left 64 KB or more that the client did not take, or if a session's output buffer exceeds `HIGH_WATERMARK_BYTES` (768 KB, capped at 1 MB), state updates (`KvUpdate`, `BookDelta`) are folded into per-session dirty bitsets and flushed from the LVC on the next interval. For a client that is behind, they are flushed when it has taken all that was queued at the last flush, also if trades have filled the queue since. While values or books wait, trades stop at 768 KB, so that there is room for them. If there is not room for all, the next flush begins with what was left out.
- The system keeps little for a client that reads slowly (about 16 KB more than what is on its way), so a new value does not wait behind megabytes of old ones. A client that keeps up gets every change.
- If there is no room for the starting values of a subscription, they follow once there is.
- A client that does not read is slowed down, then disconnected. While 1 MB of output is queued for a session, the gateway leaves its further requests unread. If the queue grows past 2 MB plus 186 bytes per instrument of capacity, it closes the connection. It also closes it when output has waited for 30 seconds and the client took none of it.
- A connection without an accepted `Login` is closed after 10 seconds. The time starts again when a later login of a session is rejected.
- `CLASS_TRADE` events are **never conflated**; trades that find no room are lost. Once there is room, and before the next trade of the instrument, the client gets one `SlowConsumer` and one `Gap` status frame for it, however many trades it missed.

## Websockets (`hw-client-gateway`)

`ws://<host>:7492/v2/stream` with the subprotocol `highway.v1`. The protocol is new and may still change. Each binary message holds one or more of the frames above, whole. Differences from TCP:

- **Login:** a `Login` frame first, within 5 seconds, or the header `Authorization: Bearer <token>`. Never put a token into the address. A web page may only connect if the gateway was started with its origin in `--allow-origin`. Browsers only tell the page that the connection failed; the log of the gateway names the refused origin.
- **Values and books** come at an interval that `throttle_ms` sets for each subscription: 50 ms to 60 s, and 100 ms for 0. Users that the operator names with `--fast-for`, such as programs, can go down to 5 ms. The operator can change these numbers; a shorter wish is raised to the shortest allowed, without an error. Only the latest state is sent. To a client that takes less than that, the instruments go in turn, so each one comes at some time with its latest state. Books always come whole, as `BookSnap`, and not in the middle of an update, apart from the two rare cases under "Books in parts". If an adapter does not mark the end of its updates, the first book waits for about half a second. A book that a lost connection to `hw-core` cut in the middle waits until `hw-core` sends it again.
- **`hw-core` is away:** the client gets one `Status` `STALE` with instrument 0 for each outage, also one that logs in during it, and `SRC_STATUS` of its instruments becomes 1. A `KvBatch` of an instrument that no longer exists has the flag `DELETED` (8), as at `hw-core`.
- **Trades** are all sent, within the next 5 ms. After a loss, a `Status` with `Gap` comes before the next trade; its instrument is 0 if any may be concerned. A client that takes less than all trades also loses some in favour of its values and books, which then get half of its line. Private data and public data take turns in the same way.
- **Private paths** match nothing, whatever an access file says, unless the operator allows them. See "Private data" below.
- **Pings:** answer those of the gateway, as browsers do by themselves. After 60 seconds without any message it closes the connection.
- **Limits:** 2,000 instruments and 1,000 subscriptions for each client; 500 frames at once and 50 a second over time, where a pattern with `*` counts as 51 and an `Unsubscribe` as 11; messages up to 64 KB; patterns up to 256 bytes, and 64 KB for all of a client together; tokens up to 4 KB. After 20 failed logins of one address in a minute (an IPv6 address counts by its first 64 bits), its further logins are refused with 4015, also good ones, for up to a minute. The operator can change that number. With `[anonymous]` in the access file an unknown token still logs in as an anonymous client, but counts as a failed login too; a client without any token does not count and is not refused.
- **Without an access file** the gateway asks `hw-core` about each token again: the first time 30 to 90 seconds after the login, then about every 60. A client whose token `hw-core` no longer knows is closed with 4001. So a withdrawal can take up to 90 seconds here, and longer while `hw-core` is slow or full. If `hw-core` does not answer, the client stays. With an access file, a change of the file is followed instead.

**Private data.** With `--private-data` the gateway connects each client that subscribes to a pattern beginning with `PRIV.` or `PRIVATE.` to `hw-core`, with the client's own token. `hw-core` decides what that token may see, as for a TCP client. If the gateway has an access file, a path must be allowed there too.

- `*` never includes private data. Ask for `PRIV.*`. Clients let in by `[anonymous]` get none.
- With an access file, the count in a `SubAck` leaves out what that file hides, as for public data.
- One user, or one token without an access file, can have 20 connections with private data at the same time. One more is closed with 4011. The operator can change that number.
- The other frames are those of `hw-core`, unchanged and in the same order, with `NameInfo` for `CLASS_NAMES`, the `ACCOUNT` records and `PRIV.OPS.*`. `throttle_ms` goes to `hw-core` as you give it, and there the last one holds for all private subscriptions of the client. 0 sends every change.
- Private frames have the sequence numbers of `hw-core`, the others those of the gateway. Compare them only with others of their kind.
- **All holdings of an account from one moment:** the rules above hold here too, with the same conditions: one subscription that covers the whole account, all keys, `CLASS_KV`, `throttle_ms` 0, and the `SubAck` of that subscription. If they do not hold for a moment, wait; after a `Gap` or a new connection, start again. Nothing is promised across two accounts, or between private and public data. `HighwaySocket` does not show sequence numbers, so it cannot check this.
- When a right ends, the client gets the last word `STALE` and nothing more of the path. If output still waits for it then, the connection is closed with 4014 instead.
- When a right begins, the data follows by itself, or the connection is closed with 4014 and the client has it after connecting again.
- If the connection to `hw-core` fails, or `hw-core` is full or refuses the token, the client is closed with 4013, and also if the gateway has no connection left for private data. More than 2,000 private instruments give 4009.

For browsers and Node there is `HighwaySocket` in `clients/web-ts/highwayClient.ts`, one file without dependencies. It logs in, keeps to the limits, and after a lost connection connects and subscribes again:

```ts
const highway = new HighwaySocket({ url: "wss://host/v2/stream", token: getToken });
const sub = highway.subscribe(
  { pattern: "MOEX.TQBR.SBER", keys: [KEYS.BID, KEYS.OFFER], book: 10, trades: true },
  {
    onValues: (i) => show(formatScaledPx(i.values.get(KEYS.BID) ?? 0n, i.decimals)),
    onBook: (i, book) => draw(book),
    onTrade: (i, trade) => add(trade),
    onStale: (i) => grey(i.stale), // the data may be old
    onGap: () => reload(), // trades may be missing
  },
);
```

When the gateway closes a connection it says why:

| Code | Reason |
|---|---|
| 1001 | The gateway is shutting down |
| 1002, 1003, 1009 | Malformed, not binary, too big (a message, a pattern or a token) |
| 4001 | The token was refused |
| 4002 | No login in time, a request before it, or a second one |
| 4007 | No message for 60 seconds |
| 4008 | The client took none of its waiting output for 10 seconds |
| 4009, 4010 | Too many instruments, too many requests |
| 4011 | This user has too many connections with private data. Close one of them |
| 4012 | `hw-core` was restarted. Instrument numbers may differ, so connect and subscribe again, after a random wait of a few seconds |
| 4013 | `hw-core` cannot be asked, or has no room. Try again later |
| 4014 | The access file changed and output was still waiting, or private data has to start again. Connect and subscribe again, at once |
| 4015 | Too many failed logins from this address. Try again after a minute |

**Access file.** With `--access-file FILE` (not together with `--allow-anonymous`), the gateway reads the file of "Access file" below itself. It decides each login from it at once, without asking `hw-core`, and each client sees only what its user sees. A hidden path is answered like one that does not exist, and counts and limits leave it out. The gateway does not start with a faulty file. Later it reads the file every 250 ms; a faulty or missing file is logged once and the rules before it stay in force. Give the gateway's own token for `hw-core` a user who sees all market data.

What a client notices when the file changes:

- A right that is taken away ends the values, books and trades of the instrument. The client gets one last `KvBatch` with the flag `STALE` and `SRC_STATUS = 1`, if it asked for that key, and one `Status` with `STALE`.
- If output still waits for the client then, the connection is closed with 4014 instead. If the gateway is in the middle of a message, the connection just ends, without a code.
- A user who is removed or disabled is closed with 4001.
- If the token of a client with private data now belongs to another user, or to nobody but `[anonymous]`, the connection is closed with 4014.
- A right that is given applies to earlier subscriptions: a `PathInfo` and the stored state follow, without a new `Subscribe`. These instruments count against the limit of 2,000.
- A `Status` with instrument 0 reaches such a client only from source 9, the hub itself, so it does not hear of a gap that another source reports as a whole. Its instruments still turn stale by their values.

`/metrics` then has `hw_client_gateway_access_file_ok` (0 while the file cannot be used) and `hw_client_gateway_access_changes_total`. Sequence numbers in frames are shared by all clients, so gaps in them hint at hidden activity, but never show which path it is. See "What a client can still infer" below.

## Zero-Per-Tick Path RBAC (`hw-gateway::rbac`)

- Market-data paths (`EXCHANGE.BOARD.SYMBOL`) remain open with zero per-tick authorization overhead.
- Private paths (`PRIV.<ENTITY>.<ACCOUNT>.<ITEM>`) are checked once at `SUBSCRIBE` against SHA-256-hashed bearer tokens and role `allow` / `deny` glob rules (explicit denies win), and for an instrument that comes later once when it is registered.
- `hw-core` does not start if a token is empty or missing, if a `token_sha256` is not 64 hexadecimal digits, if two tokens are the same, or if a token has a role that does not exist. It reads `[rbac]` only at its start.
- Only account feeds write private paths. `hw-adapter-contrib` refuses a contributed value under `PRIV.*` with `400`, also through `hw-http-gateway`, and at its start leaves out stored ones. Contributed values may use `PRIVATE.*`, which `scope_contrib_reads` protects.
- Unauthorized paths are silently excluded from `SubAck`, `PathInfo`, and the reverse subscription index, so a session is never told their names, and nothing is checked for each tick. It is not hidden that something exists: see "What a client can still infer" below.
- All of the above is `[rbac]`, in which market data is open to every session. An access file replaces it.

## Access file (`hw-access`)

With `access_file` under `[rbac]`, one file says who sees which topics, market data included:

```toml
[rbac]
mode = "enforced"
access_file = "/etc/highway/access.toml"
```

`hw-core` does not start if the file is faulty, or if `roles`, `tokens`, `mode = "open"`, `scope_contrib_reads = true` or `allow_anonymous_market_data = false` are set as well. A relative path is relative to the working directory. `deploy/access.example.toml` shows the format: `version`, `default` (`"show"` or `"hide"`), users and groups with `show` and `hide` lists, `[anonymous]` for unknown tokens (without it they are refused) and admins. A topic is a whole path or a parent ending in `*`.

**Which rule wins.** First the user's own rules, the most specific that fits. If none fits, the rules of all their groups together, the most specific. If two disagree on the same topic, it is hidden. If nothing fits, `default` holds. `PRIV.*` and `PRIVATE.*` are hidden unless a rule names them: `show = ["*"]` does not include them, `hide = ["*"]` does.

**Changes.** `hw-core` reads the file every 250 ms and takes a change that two reads in a row find, so it applies within about half a second, also to connected clients. A faulty or missing file is logged once, and the rules before it stay in force. **So deleting the file or breaking it takes no right away: a user who was removed keeps everything until the file is right again.** Look at the log or the metric after every change. The programs warn, at their start and at each change, if others than its owner can write the file, because whoever writes it can give themselves every right.

What a client notices:

- A right that is taken away ends the values, books, trades and status of the instrument. The client gets one last `KvBatch` with the flag `STALE` and `SRC_STATUS = 1`, if it subscribes to that key, and one `Status` with `STALE`. Nothing follows.
- If older output still waits for the client, the connection is closed instead. It connects again and gets its new view.
- A user who is removed or disabled is disconnected.
- A right that is given applies to earlier subscriptions: the client gets a `PathInfo` and the stored state, without a new `Subscribe` or `SubAck`.
- A hidden path is answered like one that does not exist.
- The `known_token` byte of `LoginAck` is 1 only for a user who may see all market data.

`hw-client-gateway` applies the file itself if started with `--access-file` (see "Websockets"). Without it, it asks the hub and so accepts only a user who sees all market data. `hw-http-gateway` also applies it with `--access-file`. Without that it does not ask: whoever holds its `--api-token` sees all that it serves, so do not give it to a restricted user.

**What a client can still infer.** Instrument numbers and sequence numbers are shared by all sessions of a hub, with and without an access file. So gaps in the instrument numbers show about how many hidden instruments there are and when a new one appears, and jumps in the sequence numbers show how much hidden activity there is and when. They never show which path it is, or a value. A session with a stale instrument may get its `SRC_STATUS` again when another source goes stale.
