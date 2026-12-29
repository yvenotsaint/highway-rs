# Chapter 4: Binary Protocol, Conflation & RBAC

## Binary Wire Protocol (`hw-proto`)

Every TCP frame starts with a 6-byte little-endian header:

```
+----------+---------+----------+-----------------------------+
| len: u32 | type:u8 | flags:u8 | payload (len - 6 bytes)     |
+----------+---------+----------+-----------------------------+
```

- **Client frames:** `Login (0x01)`, `Subscribe (0x10)`, `Unsubscribe (0x11)`, `Heartbeat (0x40)`
- **Server frames:** `LoginAck (0x02)`, `SubAck (0x12)`, `KvBatch (0x20)`, `PathInfo (0x21)`, `BookSnap (0x22)`, `BookDelta (0x23)`, `Trade (0x24)`, `Status (0x30)`, `Heartbeat (0x40)`

**Status of an instrument.** The value `SRC_STATUS` (key 34) says whether the values of an instrument are live: 0 is `ONLINE`, 1 is `STALE`. Subscribe to this key to hear of every change. A `KvBatch` with the flag `STALE` (4) carries values that are stale. A `Status` frame with an instrument goes only to the sessions that subscribe to it. One with instrument 0 is about a whole source and goes to every session.

**Instruments that come later.** A `Subscribe` also covers instruments that are registered after it, for a pattern such as `BYBIT.OPT.*` as well as for a full name that does not exist yet. The session then gets a `PathInfo` for the new instrument, its stored values if there are any, and from then on its data. There is no second `SubAck`, whose count is that of the moment of the `Subscribe`. So a `PathInfo` can arrive at any time. A session can have 4,096 different subscriptions of this kind; any further ones cover only what exists when they arrive, and the log of `hw-core` says so.

**Restarts of the hub.** Behind its documented fields, a `LoginAck` has a `u64` that is another number after each start of `hw-core`, and one byte that is 1 if the token is in the hub's list. Numbers of instruments can differ between two runs. Hubs before this addition do not send these 9 bytes. `decode_hub_info` reads them.

**Books in parts.** The flags of a `BookDelta` are those of the record: `SNAPSHOT` (1), `LAST_IN_TXN` (2) on the last part of an update, and `STALE` (4). A book is complete only after the last part. Not every adapter marks it. A subscription with a depth, such as `OB10.`, gets no frame for a part that lies wholly below that depth, so it can miss the mark. Older hubs always send 0.

**Ending a subscription.** `Unsubscribe` names the `req_id` of a `Subscribe` and ends what that request asked for. There is no answer, and frames that were already queued still arrive. What other requests of the session ask for goes on. A client that asks for the same instrument more than 8 times can end only the last 7 requests one by one.

A session must log in before it can subscribe. Until a `Login` is accepted, every `Subscribe` gets a `SubAck` with a resolved count of 0 and the session receives no data or `Status` frames. A client may send `Subscribe` right behind `Login` without waiting for the `LoginAck`. A later `Login` on the same connection replaces the access rights: subscriptions the new login does not cover end, and a rejected one ends them all.

## Per-Key Filtering & Dirty-Bitset Conflation (`hw-gateway`)

- Each `Subscribe` carries a `u128` `key_mask`, a `class_mask` (`CLASS_KV`, `CLASS_BOOK`, `CLASS_TRADE`), and `throttle_ms`. The last `throttle_ms` holds for the whole session.
- Live fan-out filters fields in a single bitwise AND (`changed_mask & sub.key_mask`).
- If `throttle_ms > 0` or a session's output buffer exceeds `HIGH_WATERMARK_BYTES` (768 KB, capped at 1 MB), state updates (`KvUpdate`, `BookDelta`) are folded into per-session dirty bitsets and flushed from the LVC on the next interval.
- If there is no room for the starting values of a subscription, they follow once there is.
- A client that does not read is slowed down, then disconnected. While 1 MB of output is queued for a session, the gateway leaves its further requests unread. If the queue grows past 2 MB plus 76 bytes per instrument of capacity, it closes the connection. It also closes it when output has waited for 30 seconds and the client took none of it.
- A connection without an accepted `Login` is closed after 10 seconds. The time starts again when a later login of a session is rejected.
- `CLASS_TRADE` events are **never conflated**; trades that find no room are lost. Once there is room, and before the next trade of the instrument, the client gets one `SlowConsumer` and one `Gap` status frame for it, however many trades it missed.

## Zero-Per-Tick Path RBAC (`hw-gateway::rbac`)

- Market-data paths (`EXCHANGE.BOARD.SYMBOL`) remain open with zero per-tick authorization overhead.
- Private paths (`PRIV.<ENTITY>.<ACCOUNT>.<ITEM>`) are checked once at `SUBSCRIBE` against SHA-256-hashed bearer tokens and role `allow` / `deny` glob rules (explicit denies win), and for an instrument that comes later once when it is registered.
- `hw-core` does not start if a token is empty or missing, if a `token_sha256` is not 64 hexadecimal digits, or if a token has a role that does not exist.
- Only account feeds write private paths. `hw-adapter-contrib` refuses a contributed value under `PRIV.*` with `400`, also through `hw-http-gateway`, and at its start leaves out stored ones. Contributed values may use `PRIVATE.*`, which `scope_contrib_reads` protects.
- Unauthorized paths are silently excluded from `SubAck`, `PathInfo`, and the reverse subscription index — ensuring zero existence leakage and zero hot-path overhead.
