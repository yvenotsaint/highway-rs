# Chapter 3: Data Model & Lock-Free Internals

## Fixed 128-Byte `BusSlot`

All records traversing SHM SPSC rings and the internal `BroadcastRing` are fixed 128-byte, 64-byte-aligned `BusSlot` structs (`#[repr(C, align(64))]`, `bytemuck::Pod`):

- **32-byte `Hdr`:** `seq: u64`, `ts_venue: u64`, `ts_recv: u64`, `kind: u8`, `flags: u8`, `source: u16`, `inst: u32`
- **96-byte payload union:**
  - `KvUpdatePayload`: up to 8 `(KeyId, i64)` pairs
  - `BookDeltaPayload`: up to 3 `BookLevelOp` updates (24 B each)
  - `TradePayload`: unconflated execution (`price`, `qty`, `trade_id`, `aggressor_side`, `decimals`, `qty_decimals`)
  - `PathRegPayload`: dynamic canonical path registration (`EXCHANGE.BOARD.SYMBOL` or `PRIV.<ENTITY>.<ACCOUNT>.<ITEM>`)
  - `StatusPayload`: source or instrument health (`Online`, `Stale`, `ResyncBegin`, `ResyncEnd`, `Gap`, `SlowConsumer`)

## POSIX SHM SPSC Rings (`hw-ring::shm_spsc`)

Each isolated adapter process writes into its own memory-mapped ring file owned by `hw-core`:

- **Cache line 0:** static header (`magic`, `capacity`, `source_id`)
- **Cache line 1:** producer-owned (`tail`, `epoch`, `last_heartbeat_ns`, `drop_count`, `adapter_pid`)
- **Cache line 2:** consumer-owned (`head`)
- **Bytes 192..:** `capacity` contiguous 128-byte `BusSlot` records

## Seqlock LVC & Native L2 Order Books (`hw-lvc`)

- `Lvc` pre-allocates a dense `Box<[SeqLock<KvRecord>]>` indexed directly by `InstrumentId`.
- Each `KvRecord` holds 128 `i64` slots with a 128-bit `populated_mask` so snapshots emit only populated fields.
- L2 `OrderBook`s (up to 50 levels per side) live in a lazy, bounded slab (`OnceLock<Box<SeqLock<OrderBook>>>`), consuming only 4 bytes per instrument without a book. Applying a `BookDelta` automatically syncs L1 BBO (`KEY_BID`, `KEY_OFFER`, `KEY_BIDDEPTH`, `KEY_OFFERDEPTH`) into `KvRecord`.
- A book side without levels gives a price and a size of 0, for example after the last bid is deleted. Check the size: 0 can be a real price, but no level has a size of 0. A side that has had no value yet is absent. A record that adds levels, or is full, but has no `LAST_IN_TXN` flag does not empty a side yet, because more levels may follow.

## Non-Blocking `BroadcastRing`

The sequencer publishes sequenced slots into a Disruptor-style ring where each slot carries an odd/even sequence stamp. Readers verify `stamp == seq * 2` before and after volatile copies; if a slow reader is lapped, it receives `ReadOutcome::Overrun` and resyncs atomically from the LVC.
