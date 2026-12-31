# highway-rs

A lock-free, zero-allocation real-time market-data and private-data distribution bus in pure Rust.

`highway-rs` replaces Redis Pub/Sub / hash polling on the trading hot path with isolated POSIX shared-memory SPSC rings, a single-writer Seqlock Last-Value Cache (LVC), a Disruptor-style non-blocking Broadcast Ring, and a thread-per-core `mio` (epoll/kqueue) binary TCP gateway with per-key bitmask filtering, server-side conflation, native L2 order books, and zero-per-tick RBAC.

## Architecture

```
  Isolated Venue Adapters             hw-core Hub (Zero-Alloc Hot Path)             Clients
 ┌────────────────────────┐       ┌────────────────────────────────────────┐      ┌───────────────┐
 │ hw-adapter-binance     │──SHM──▶                                        │      │ Rust SDK      │
 │ hw-adapter-bybit       │──SHM──▶  Single-Writer    ┌──────────────────┐ │ TCP  │ C FFI (.so)   │
 │ hw-adapter-hyperliquid │──SHM──▶  Sequencer   ───▶ │ SeqLock LVC + L2 │─┼─────▶│ Excel RTD     │
 │ hw-adapter-okx/bitget  │──SHM──▶  (128B slots)     │ BroadcastRing    │ │ bin  │ TypeScript    │
 │ hw-adapter-deribit     │──SHM──▶                   └────────┬─────────┘ │      │ hw-tap CLI    │
 │ hw-adapter-databento   │──SHM──▶                            ▼           │      └───────────────┘
 │ hw-adapter-sim/contrib │──SHM──▶                   mio Gateway + RBAC   │
 └────────────────────────┘       └────────────────────────────────────────┘
```

## Key Architectural Principles

- **128-Byte Cache-Line-Aligned `BusSlot` (`hw-types`):** Fixed-size `bytemuck::Pod` records with dense integer `InstrumentId` (`u32`), `KeyId` (`u16` in `0..128`), and fixed-point `i64` values — zero heap allocations on the hot path.
- **Zero-Async Hot Path (`scripts/check-hw-boundaries.sh`):** Core crates (`hw-types`, `hw-ring`, `hw-lvc`, `hw-proto`, `hw-gateway`, `hw-client`, `hw-fast`) have zero dependencies on `tokio`, `reqwest`, `redis`, or `serde_json`. `#![forbid(unsafe_code)]` is enforced everywhere except `hw-ring`, `hw-client-c` FFI, `hw-cgate` FFI and `hw-mtesrl` FFI.
- **Per-Key `u128` Bitmask Filtering & Dirty-Bitset Conflation (`hw-gateway`):** Each client subscribes with a `u128` key mask and `throttle_ms` (e.g., `0 ms` for algos, `250 ms` for Excel RTD). Slow or throttled clients automatically conflate state updates via dirty bitsets without blocking fast consumers or bloating memory.
- **Differentiated Stream Semantics & Native L2 Books (`hw-lvc`):** State (`KvUpdate`, `BookDelta`) is safely conflatable with automatic L1 BBO sync and depth-clipped virtual routes (`OB10.*`, `OB20.*`). Trades (`CLASS_TRADE`) are reliable events — never conflated, with explicit `SlowConsumer` + `Gap` notifications on overflow.
- **Atomic Snapshot + Live Stream & Staleness Propagation:** Subscribing returns `SubAck { snapshot_seq }` plus an atomic LVC snapshot followed by sequenced deltas. Adapter heartbeat timeouts (>3 s) and warm-start `xxh3` snapshot restores automatically mark live feeds `STALE` until adapters reconnect.
- **Zero-Per-Tick Path RBAC (`hw-gateway/rbac`):** Public market data stays open while `PRIV.<ENTITY>.<ACCOUNT>.<ITEM>` paths are authorized once at `SUBSCRIBE` against SHA-256-hashed bearer tokens and role allow/deny globs. Hidden paths are not named to a client.

## Workspace Crates & Binaries

### Library Crates

| Crate | Scope |
|---|---|
| `hw-types` | 128 B `BusSlot`, canonical `EXCHANGE.BOARD.SYMBOL` & `PRIV.*` paths, `KeyId` dictionary, `SourceId` |
| `hw-ring` | File-backed POSIX SHM SPSC ring, `SeqLock<T>`, Disruptor-style `BroadcastRing` |
| `hw-lvc` | Dense Seqlock LVC, lazy 50-level `OrderBook` slab, `InstrumentRegistry`, atomic `xxh3` snapshots |
| `hw-proto` | Compact binary wire protocol (`0x01..0x50`; 39 bytes for a 2-key `KvBatch`) |
| `hw-gateway` | `mio` (epoll/kqueue) TCP gateway, `u128` key-mask fan-out, dirty-bitset conflation, RBAC |
| `hw-client` | Pure-Rust blocking/polling client SDK with local L2 book cache |
| `hw-client-c` | C ABI (`include/highway.h`) for C/C++/Python/.NET/Excel RTD |
| `hw-fast` | Pure-Rust, zero-`tokio` FIX/FAST 1.1 XML template loader, decoder, A/B feed arbiter, `mio` UDP multicast |
| `hw-contrib` | User-contributed last-value persistence (`FileContribStore` + `RedisContribStore`) & SHM publisher |
| `hw-publisher` | Keeps the latest state of every instrument and sends `hw-core` what it lacks, also after a restart. For adapters with whole states |
| `hw-access` | Who sees which topics: users, groups and rules in one file, `access.toml` |
| `hw-accounts` | Reads the file that says which client and account a code of the exchange belongs to. For adapters whose login sees many clients |
| `hw-crypto` | Shared crypto exchange WS/REST book synchronization & fixed-point decimal engine |
| `hw-crypto-priv` | For adapters that read crypto accounts with a key: key files, signing, the time of the exchange, one limit for all requests, and the table of holdings. Can only send `GET` |
| `hw-cgate` | Safe, read-only wrapper around the MOEX CGate library, which is loaded at run time and not included |
| `hw-plaza2` | What the two MOEX Plaza2 adapters share: tables, transactions, reconnect, ring output, file replay |
| `hw-mtesrl` | Safe wrapper around the MOEX ASTS Bridge library, which is loaded at run time and not included. Reads tables and changes the login's password; cannot send orders |

### Standalone Binaries & Adapters

| Binary | Role |
|---|---|
| `hw-core` | Core hub daemon (SHM ingest → sequencer → Seqlock LVC + BroadcastRing → `mio` gateway + snapshotter) |
| `hw-access-admin` | Creates and changes `access.toml`: users, groups, rules and tokens |
| `hw-tap` | Live binary stream CLI inspector |
| `hw-client-gateway` | Serves the public data of `hw-core` to many clients over websockets |
| `hw-gateway-load` | Load test for `hw-client-gateway` with simulated clients, see `scripts/load-gateway.sh` |
| `hw-eod-marks` | End-of-day LVC closing-mark dumper |
| `hw-adapter-sim` | Deterministic synthetic market-data & L2 book reference adapter (offline quickstart / load gen) |
| `hw-adapter-contrib` | HTTP-to-SHM user-contribution reference adapter |
| `hw-adapter-binance` | Binance Spot / USD-M / COIN-M / options public market-data adapter |
| `hw-adapter-binance-priv` | Balances and positions of Binance accounts, read only. Needs a key for each account that can only read |
| `hw-adapter-bybit` | Bybit Spot / Linear / Inverse / Options public adapter |
| `hw-adapter-bybit-priv` | Balances and positions of Bybit accounts, read only. Needs a key for each account that can only read |
| `hw-adapter-hyperliquid` | Hyperliquid Perp / Spot public adapter |
| `hw-adapter-hyperliquid-priv` | Balances and positions of a Hyperliquid account, read only. Needs the address, no key |
| `hw-adapter-okx-priv` | Balances and positions of OKX accounts, read only. Needs a key for each account that can only read |
| `hw-adapter-okx` | OKX Spot / Swap / Derivatives public adapter |
| `hw-adapter-bitget` | Bitget Spot / Futures public adapter |
| `hw-adapter-bitget-priv` | Balances and positions of Bitget unified accounts, read only. Needs a key for each account that can only read |
| `hw-adapter-deribit` | Deribit Derivatives / Options public adapter |
| `hw-adapter-deribit-priv` | Balances and positions of Deribit accounts, read only. Needs a key for each account that can only read |
| `hw-adapter-databento` | Databento: definitions, order books, trades, statistics and the trading status of any dataset, live or from DBN files. Tested only with a made-up gateway, never on a live feed |
| `hw-adapter-moex-fast` | MOEX FAST multicast adapter: equities, currency, derivatives (never run on a live feed) |
| `hw-adapter-moex-plaza2` | MOEX futures and options over Plaza2 (CGate): instruments, statistics, books. Not yet run against MOEX |
| `hw-adapter-moex-plaza2-priv` | MOEX money and positions over Plaza2 (CGate), read only. Not yet run against MOEX |
| `hw-adapter-moex-asts` | MOEX equities, bonds and currency over the ASTS Bridge: instruments, statistics, books. Not yet run against MOEX |
| `hw-adapter-moex-asts-priv` | MOEX cash and positions over the ASTS Bridge, read only. Not yet run against MOEX |
| `hw-moex-asts-password` | Changes the password of an ASTS Bridge login, which MOEX demands before its first use. Has not changed a real password yet |

### Client Bindings

- **C / C++:** [`crates/hw-client-c/include/highway.h`](crates/hw-client-c/include/highway.h)
- **.NET / Excel RTD:** [`clients/excel/HighwayClient.cs`](clients/excel/HighwayClient.cs)
- **TypeScript / Web:** [`clients/web-ts/highwayClient.ts`](clients/web-ts/highwayClient.ts), over the websockets of `hw-client-gateway`

## Quick Start (60 Seconds, Zero External Dependencies)

Run `hw-core`, the synthetic feed simulator `hw-adapter-sim`, and `hw-tap` in three terminals:

```bash
# Terminal 1 — Start the Highway core hub
cargo run --release -p hw-core -- --config deploy/highway.example.toml

# Terminal 2 — Start the synthetic L2 book & trade simulator
cargo run --release -p hw-adapter-sim -- --shm /tmp/highway-sim/hw-in-sim.ring --rate-hz 10

# Terminal 3 — Inspect live binary updates
cargo run --release -p hw-tap -- --addr 127.0.0.1:7400 --pattern "SIM.*" --keys BID,OFFER,LAST,QTY
```

Or run with Docker Compose:

```bash
docker compose up --build
```

## Verification & Benchmarks

Measured on Apple Silicon (`cargo bench -p hw-ring --bench ring_bench && cargo bench -p hw-lvc --bench lvc_bench`, Criterion 0.5):

| Benchmark | Mean Latency | Throughput |
|---|---:|---:|
| `seqlock_read_128b` | **6.03 ns** | ~166M ops/s |
| `seqlock_write_128b` | **9.58 ns** | ~104M ops/s |
| `broadcast_publish_and_read_128b` | **71.0 ns** | ~14.1M ops/s |
| `lvc_apply_kv_2pairs` | **84.0 ns** | ~11.9M ops/s |
| `lvc_read_kv_record` (full 128-slot `KvRecord`) | **99.7 ns** | ~10.0M ops/s |
| `lvc_apply_book_delta_and_bbo_sync` (L2 book + L1 BBO sync) | **297.8 ns** | ~3.36M ops/s |

```bash
# Hot-path dependency boundary guard
./scripts/check-hw-boundaries.sh

# Full workspace test suite (unit + end-to-end SHM -> gateway -> RBAC + snapshot restore)
cargo test --workspace

# Criterion micro-benchmarks (SeqLock, BroadcastRing, LVC + OrderBook)
cargo bench -p hw-ring --bench ring_bench
cargo bench -p hw-lvc --bench lvc_bench
```

## Documentation

- **Online Guide (mdBook):** [`yvenotsaint.github.io/highway-rs`](https://yvenotsaint.github.io/highway-rs/) (source in [`docs/SUMMARY.md`](docs/SUMMARY.md)).
- **API Reference (`rustdoc`):** [`yvenotsaint.github.io/highway-rs/api/hw_types/`](https://yvenotsaint.github.io/highway-rs/api/hw_types/).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

The licence covers only the code in this repository, not the software or market data of any exchange. The project is independent of all exchanges, comes without warranty and is not financial advice. Read the [disclaimer](DISCLAIMER.md) before you connect to an exchange.
