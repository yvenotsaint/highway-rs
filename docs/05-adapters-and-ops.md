# Chapter 5: Writing Custom Adapters & Production Ops

## Writing an Isolated Adapter

See `bins/hw-adapter-sim/src/main.rs` for a complete zero-`tokio` reference implementation:

1. Declare an `[[adapters]]` ring entry in `hw-core`'s TOML config (pick any custom `source_id` in `100..=65535`).
2. Attach with `ShmSpscProducer::open(&shm_path)` and call `register_adapter(now_ns())`.
3. Emit `BusSlot::path_reg(...)` for each instrument using an adapter-local ID (`hw-core` remaps it to a canonical global `InstrumentId` in O(1)). IDs start at 1 and must be below 16,777,216. If a path is refused, `hw-core` logs a warning and ignores the records with that ID.
4. Push `BusSlot::kv_update`, `BusSlot::book_delta`, or `BusSlot::trade` records and call `prod.heartbeat(now_ns())` at least once per second. Set `LAST_IN_TXN` on the last book record of every update.
5. After each heartbeat, check `prod.ring_replaced()`. It returns `true` once `hw-core` has restarted, because every start makes a new ring file. Then open the path again, call `register_adapter`, register every instrument again and send all current values and complete books. Until you do, `hw-core` does not receive your records. (Unix only: on other systems it always returns `false`.)

## Using `hw-fast` for FIX/FAST 1.1 Feeds

`hw-fast` provides a pure-Rust, zero-`tokio` FAST 1.1 XML template loader (`parse_templates_xml`), stop-bit/PMAP/decimal decoder (`FastDecoder`), A/B UDP feed arbitrator + gap recovery state machine (`FeedArbitrator`, `RecoveryStateMachine`), and `mio` multicast receiver (`MulticastReceiver`), including optional 4-byte UDP preamble decoding (`decode_moex_preamble`).

`FeedArbitrator` reports a gap at once, so a packet that then comes on the slower line is a duplicate. `FeedSequencer` first holds the packets after the hole for a short time (`gap_wait_ns`) and returns all packets in order. It also notices when the sender starts its numbers again.

Some senders leave out the template id when it is the same as in the datagram before. Decode the datagrams of each channel in order and pass `last_template()` of one to `reset_with_template()` for the next.

## Production Operations

- **VM vs. Bare-Metal:** Set `idle_strategy = "spin_then_yield"` on VMs and `"busy_spin"` with isolated CPU cores and `/dev/shm` rings on bare metal.
- **Atomic Warm-Start Snapshots:** `hw-core` periodically writes `registry.snap` (TOML) and `lvc.snap` (binary + `xxh3_64` checksum). On restart, exact `InstrumentId`s are preserved and live feeds start marked `STALE` until their adapters reconnect.
- **Restarting `hw-core`:** The adapters in this repository notice it within about a second and start over by themselves. An adapter without the `ring_replaced()` check must be restarted after `hw-core`. The ring directory must allow `hw-core` to create and rename files.
- **Liveness Watchdog:** If an adapter's SHM heartbeat stalls for >3 s, `hw-core` automatically marks all of that source's instruments `STALE` and broadcasts a `Status` frame to connected sessions.
