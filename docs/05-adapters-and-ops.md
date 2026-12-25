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

## MOEX FAST Feeds (`hw-adapter-moex-fast`)

`hw-adapter-moex-fast` reads the UDP multicast of the Moscow Exchange. One process serves one market: `--market asts-fond` (equities and bonds), `asts-curr` (currency) or `spectra-forts` (derivatives).

**It has never run on a live feed.** All tests use packets that the tests encode themselves, by the templates of MOEX and its user guides. Compare its books with another source before you rely on them.

What you need is a market data connection to the exchange, a ring in `hw-core` and the templates. MOEX owns the templates, so they are not in this repository:

```bash
scripts/get-moex-fast-templates.sh /etc/highway/moex-fast
cargo run --release -p hw-core -- --config deploy/highway.moex-fast.toml
cargo run --release -p hw-adapter-moex-fast -- --market asts-fond --config deploy/moex-fast-asts-fond.toml
```

`deploy/moex-fast-asts-fond.toml`, `moex-fast-asts-curr.toml` and `moex-fast-spectra-forts.toml` are examples with the groups that MOEX publishes. Compare them with the current files of MOEX, and set `iface` to the address of the interface that receives each line. The adapter joins a group from any source. It cannot make source-specific joins, so these have to be set up in the network.

- **Published:** instruments as `MOEX.<BOARD>.<SYMBOL>` (`MOEX.TQBR.SBER`, `MOEX.RFUD.SIH7`), their definitions and trading status, books, and each trade by itself. ASTS books are added up from the order log (`OLR`), SPECTRA books come from `FO-BOOK-N`. Statistics and index values are understood, but the example configs do not have their feeds.
- **Lines A and B:** two feeds whose names differ only in `_A` and `_B` are one channel (or set `channel`). The other line has 5 ms to deliver a missing packet.
- **Recovery:** with `snapshot_of = "<book channel>"` on the snapshot lines, books are published only once they are correct. After a late start or a loss the adapter joins the snapshot channel, and leaves it when all books are correct. `RESYNC_BEGIN` and `RESYNC_END` tell clients about it. Without snapshot lines, a book lacks everything from before the start.
- **`replay = true`** is for the definition feeds, which send the same messages in a loop.
- **`book_depth`:** for the ASTS order log the `book_depth` of `hw-core`, for `FO-BOOK-20` 20.

Known limits:

- An instrument is published once its definition with a price precision has arrived. If a later definition has another precision, the old one stays until a restart.
- During a recovery `hw-core` shows the last published book.
- ASTS recovery assumes that the images of the books come one after the other and that none is left out of a cycle. This was not checked on real packets.
- If the last packets of an ASTS snapshot cycle are lost on both lines, the adapter cannot notice it, and can take a book that was in them for empty.
- A SPECTRA change that is split over several messages is published in parts. The full order log of SPECTRA (`ORDERS-LOG`) is not supported.
- The 5 ms and the number of changes kept during a recovery are estimates, there was no load test, and how long a full recovery takes is not known.

## Running the MOEX ASTS Bridge Adapters

> **Not run against MOEX.** Both programs were only tested with a stand-in for the exchange's library. Try them with a test login of the exchange first.

`hw-adapter-moex-asts` publishes instruments, statistics, trading status and order books as `MOEX.<BOARD>.<CODE>`. `hw-adapter-moex-asts-priv` publishes cash and positions as `PRIV.<ENTITY>.<ACCOUNT>.CASH_<CURRENCY>_<SETTLE>` and `PRIV.<ENTITY>.<ACCOUNT>.POS_<CODE>_<SETTLE>`. Neither can send orders.

1. Get the client library (`libmtesrl.so`) and a login from the exchange. The library is not part of this repository. It is loaded when the program starts, so you can build without it.
2. Copy `deploy/hw-adapter-moex-asts.example.toml` or `deploy/hw-adapter-moex-asts-priv.example.toml` and fill in your values. The password comes from an environment variable or a file.
3. Declare an `[[adapters]]` ring for each program in the configuration of `hw-core`, and start the program with `--config`, `--shm-path` and the same `--source-id`.

What to know when you run them:

- **One session per login.** A second program with the same login can end the session of the first. Give each program a login of its own.
- **Lost connection.** All instruments become stale. The program connects again after 1 s, then 2 s, up to 60 s, and loads everything again.
- **Refused login, or a missing table or column.** The program does not try again, because repeated wrong logins can lock the account. It stays up, logs the reason and waits for you to restart it.
- **Unreadable value.** Only that instrument becomes stale, until the exchange sends it as a whole again.
- **Status columns.** `STATUS`, `TRADINGSTATUS` and `TRADINGSESSION` are the ASCII code of the exchange's letter, for example 84 for `T`.
- **Deleted holdings.** Cash or a position that the exchange no longer lists becomes 0 and carries the `DELETED` flag.

`--replay <file>` publishes rows from a JSONL file instead of connecting, for tests:

```json
{"table":"SECURITIES","rows":[{"SECBOARD":"EXMP","SECCODE":"DEMO","DECIMALS":2,"LAST":"10.50"}]}
```

`hw-mtesrl` is the safe Rust wrapper around the library, if you want to read other tables.

## Terms of the Exchanges

You need your own agreements with an exchange, and its terms decide what you may do with its software and its data. For example, the Moscow Exchange treats automatic processing for algorithmic trading or risk management as non-display use, which needs an agreement of its own; see [its page on market data](https://www.moex.com/s3503) for the rules in force. See also `DISCLAIMER.md` in the repository.

## Production Operations

- **VM vs. Bare-Metal:** Set `idle_strategy = "spin_then_yield"` on VMs and `"busy_spin"` with isolated CPU cores and `/dev/shm` rings on bare metal.
- **Atomic Warm-Start Snapshots:** `hw-core` periodically writes `registry.snap` (TOML) and `lvc.snap` (binary + `xxh3_64` checksum). On restart, exact `InstrumentId`s are preserved and live feeds start marked `STALE` until their adapters reconnect.
- **Restarting `hw-core`:** The adapters in this repository notice it within about a second and start over by themselves. An adapter without the `ring_replaced()` check must be restarted after `hw-core`. The ring directory must allow `hw-core` to create and rename files.
- **Liveness Watchdog:** If an adapter's SHM heartbeat stalls for >3 s, `hw-core` automatically marks all of that source's instruments `STALE` and broadcasts a `Status` frame to connected sessions.
