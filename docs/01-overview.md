# Chapter 1: Why Highway?

`highway-rs` is a purpose-built, zero-allocation real-time market-data and private-data bus in Rust. It replaces general-purpose stores like Redis Pub/Sub on the low-latency streaming hot path.

## Highway vs. Simple Redis

| Dimension | Simple Redis (Pub/Sub + Hashes) | `highway-rs` |
|---|---|---|
| **Record layout** | Heap-allocated strings, RESP text framing, JSON/Hash serialization | Fixed 128 B cache-line-aligned `BusSlot` (`bytemuck::Pod`), integer `InstrumentId` + `KeyId` (`0..127`), fixed-point `i64`, 39 B binary `KvBatch` |
| **Ingest IPC** | TCP sockets on Redis's single-threaded command loop | File-backed POSIX SHM SPSC rings with Release/Acquire atomics (zero syscalls/copies) |
| **Fan-out & slow clients** | Fire-and-forget Pub/Sub; slow clients bloat output buffers or get killed | `SeqLock<KvRecord>` LVC + Disruptor `BroadcastRing` + per-session `u128` key-mask filtering and dirty-bitset conflation |
| **Snapshot + stream** | Racy `HGETALL` + `SUBSCRIBE` (gaps/duplicates) | Atomic `SubAck { snapshot_seq }` + LVC snapshot + sequenced deltas + automatic overrun resync |
| **Stream semantics** | All messages treated identically | Conflatable state (`KvUpdate`, `BookDelta` + native 50-level L2 `OrderBook`) vs. reliable unconflated `Trade` events |
| **Staleness & restarts** | RDB/AOF silently serves stale keys unless consumers coordinate TTLs | Adapter heartbeat timeouts (>3 s) & `xxh3` warm-start snapshots automatically mark live feeds `STALE` |
| **Access control** | Coarse key-prefix ACLs | Zero-per-tick-cost `PRIV.<ENTITY>.<ACCOUNT>.<ITEM>` RBAC checked once at `SUBSCRIBE`; hidden paths are not named |

## Where Redis Still Fits

Highway uses Redis where Redis shines: `hw-contrib` optionally persists low-frequency user-contributed curves and marks in `RedisContribStore` (with AOF), offloading relational databases while feeding updates into `hw-core` over SHM. Contributed values cannot use the paths of account data (`PRIV.*`).
